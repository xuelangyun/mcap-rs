use anyhow::{anyhow, Context};
use memmap2::MmapOptions;
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    path::Path,
};

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicDuration {
    pub channel_id: u16,
    pub topic: String,
    pub schema_name: String,
    pub first_frame_ns: u64,
    pub end_frame_ns: u64,
    pub duration_ns: u64,
    pub frame_count: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct TimeRange {
    min: u64,
    max: u64,
    count: u64,
    has_time: bool,
}

impl TimeRange {
    fn include(&mut self, timestamp: u64) {
        if !self.has_time {
            self.min = timestamp;
            self.max = timestamp;
            self.has_time = true;
        } else {
            self.min = self.min.min(timestamp);
            self.max = self.max.max(timestamp);
        }
    }

    fn merge(&mut self, other: TimeRange) {
        if !other.has_time {
            return;
        }
        if !self.has_time {
            *self = other;
            return;
        }
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        self.count = self.count.saturating_add(other.count);
    }
}

const MAGIC: &[u8; 8] = b"\x89MCAP0\r\n";
const FOOTER_RECORD_LEN: usize = 29;
const TAIL_LEN: usize = FOOTER_RECORD_LEN + MAGIC.len();
const MIN_FILE_SIZE: usize = MAGIC.len() + TAIL_LEN;
const MAX_SUMMARY_SIZE: u64 = 512 * 1024 * 1024;
const MAX_INDEX_BATCH_GAP: u64 = 256 * 1024;
const MAX_INDEX_BATCH_SIZE: u64 = 8 * 1024 * 1024;
const MAX_MESSAGE_INDEX_SIZE: u64 = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct IndexTask {
    offset: u64,
    channel_id: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct IndexBatch {
    start: u64,
    end: u64,
    first_task: usize,
    end_task: usize,
}

fn plan_index_batches(tasks: &[IndexTask], bytes: &[u8]) -> anyhow::Result<Vec<IndexBatch>> {
    let mut batches = Vec::new();
    let mut i = 0;

    while i < tasks.len() {
        let start = tasks[i].offset;
        if start < MAGIC.len() as u64 {
            return Err(anyhow!("MessageIndex 偏移非法: {start}"));
        }
        let mut j = i + 1;

        while j < tasks.len() {
            let previous = tasks[j - 1].offset;
            let current = tasks[j].offset;
            if current <= previous || current - previous > MAX_INDEX_BATCH_GAP
                || current - start > MAX_INDEX_BATCH_SIZE
            {
                break;
            }
            j += 1;
        }

        let last_offset = tasks[j - 1].offset;
        let last = usize::try_from(last_offset).context("MessageIndex 偏移超出平台范围")?;
        let header_end = last.checked_add(9).ok_or_else(|| anyhow!("MessageIndex 偏移溢出"))?;
        let header = bytes.get(last..header_end)
            .ok_or_else(|| anyhow!("MessageIndex 记录头越界: {last_offset}"))?;
        if header[0] != 0x07 {
            return Err(anyhow!("偏移 {last_offset} 处不是 MessageIndex 记录"));
        }
        let record_len = u64::from_le_bytes(header[1..9].try_into().unwrap());
        if record_len < 6 || record_len > MAX_MESSAGE_INDEX_SIZE {
            return Err(anyhow!("MessageIndex 长度异常: {record_len}"));
        }
        let end = last_offset
            .checked_add(9)
            .and_then(|v| v.checked_add(record_len))
            .ok_or_else(|| anyhow!("MessageIndex 结束偏移溢出"))?;

        // If the last record makes the span exceed 8 MiB, keep this task
        // separate; the next iteration will plan the remaining records.
        if end - start > MAX_INDEX_BATCH_SIZE && j - i > 1 {
            j = i + 1;
        }
        let actual_last = tasks[j - 1].offset;
        let actual = usize::try_from(actual_last).context("MessageIndex 偏移超出平台范围")?;
        let actual_header_end = actual.checked_add(9).ok_or_else(|| anyhow!("MessageIndex 偏移溢出"))?;
        let actual_header = bytes.get(actual..actual_header_end)
            .ok_or_else(|| anyhow!("MessageIndex 记录头越界: {actual_last}"))?;
        let actual_len = u64::from_le_bytes(actual_header[1..9].try_into().unwrap());
        if actual_header[0] != 0x07 || actual_len < 6 || actual_len > MAX_MESSAGE_INDEX_SIZE {
            return Err(anyhow!("MessageIndex 记录头无效: {actual_last}"));
        }
        let batch_end = actual_last.checked_add(9)
            .and_then(|v| v.checked_add(actual_len))
            .ok_or_else(|| anyhow!("MessageIndex 结束偏移溢出"))?;
        let data_end = bytes.len().checked_sub(TAIL_LEN)
            .ok_or_else(|| anyhow!("MCAP 文件尾部长度异常"))? as u64;
        if batch_end > data_end {
            return Err(anyhow!("MessageIndex 越过 Footer 边界: {actual_last}"));
        }
        if batch_end - start > MAX_INDEX_BATCH_SIZE && j - i > 1 {
            return Err(anyhow!("MessageIndex 批次超过 8 MiB"));
        }

        batches.push(IndexBatch {
            start,
            end: batch_end,
            first_task: i,
            end_task: j,
        });
        i = j;
    }

    Ok(batches)
}

fn parse_index_record(
    bytes: &[u8],
    expected_channel_id: u16,
    range: &mut TimeRange,
) -> anyhow::Result<()> {
    if bytes.len() < 9 || bytes[0] != 0x07 {
        return Err(anyhow!("MessageIndex 记录头异常"));
    }
    let record_len = u64::from_le_bytes(bytes[1..9].try_into().unwrap());
    if record_len < 6 || record_len > MAX_MESSAGE_INDEX_SIZE
        || record_len > (bytes.len() - 9) as u64
    {
        return Err(anyhow!("MessageIndex 记录长度异常: {record_len}"));
    }

    let body = &bytes[9..9 + record_len as usize];
    let channel_id = u16::from_le_bytes(body[0..2].try_into().unwrap());
    // Go 版行为：不属于目标 Channel 的索引记录直接跳过。
    if channel_id != expected_channel_id {
        return Ok(());
    }

    let entries_len = u32::from_le_bytes(body[2..6].try_into().unwrap()) as usize;
    if entries_len > body.len() - 6 {
        return Err(anyhow!("MessageIndex 数组长度越界: {entries_len}"));
    }

    // 每条索引先在局部变量中计算 min/max，最后一次性合并到 Channel 统计，
    // 避免对每个 frame 都执行 TimeRange 状态分支。
    let mut entries = body[6..6 + entries_len].chunks_exact(16);
    let Some(first) = entries.next() else {
        return Ok(());
    };
    let first_timestamp = u64::from_le_bytes(first[0..8].try_into().unwrap());
    let (mut min, mut max) = (first_timestamp, first_timestamp);
    let mut count = 1u64;
    for entry in entries {
        let timestamp = u64::from_le_bytes(entry[0..8].try_into().unwrap());
        min = min.min(timestamp);
        max = max.max(timestamp);
        count += 1;
    }

    range.merge(TimeRange {
        min,
        max,
        count,
        has_time: true,
    });
    Ok(())
}

#[derive(Clone, Copy, Default)]
struct ChunkSelection {
    fallback: TimeRange,
    has_valid_offset: bool,
    min_start: u64,
    first_end_bound: u64,
    max_end: u64,
    last_start_bound: u64,
}

struct VideoChannel {
    topic: String,
    schema_name: String,
}

pub struct FileStats {
    pub file_size: u64,
    pub global_start_ns: u64,
    pub global_end_ns: u64,
    pub global_duration_ns: u64,
    pub total_messages: u64,
    pub video_topics: Vec<TopicDuration>,
}


/// Validate the MCAP header, Footer and Summary bounds using the same limits as Go.
fn validate_file_envelope(bytes: &[u8]) -> anyhow::Result<()> {
    if bytes.len() < MIN_FILE_SIZE {
        return Err(anyhow!("MCAP 文件结构损坏: 文件过小({} bytes)", bytes.len()));
    }
    if bytes.get(..MAGIC.len()) != Some(MAGIC.as_slice()) {
        return Err(anyhow!("无效的 MCAP 文件头魔数"));
    }
    let tail_start = bytes.len() - TAIL_LEN;
    let tail = &bytes[tail_start..];
    if tail.get(FOOTER_RECORD_LEN..) != Some(MAGIC.as_slice()) {
        return Err(anyhow!("无效的 MCAP 文件尾魔数"));
    }
    if tail[0] != 0x02 || u64::from_le_bytes(tail[1..9].try_into().unwrap()) != 20 {
        return Err(anyhow!("MCAP Footer 记录格式异常"));
    }
    let summary_start = u64::from_le_bytes(tail[9..17].try_into().unwrap());
    let summary_offset_start = u64::from_le_bytes(tail[17..25].try_into().unwrap());
    if summary_start == 0 {
        return Err(anyhow!("MCAP 缺少 Summary 索引段"));
    }
    let footer_offset = tail_start as u64;
    let summary_end = if summary_offset_start > summary_start
        && summary_offset_start <= footer_offset {
        summary_offset_start
    } else {
        footer_offset
    };
    if summary_start < MAGIC.len() as u64 || summary_end <= summary_start
        || summary_end > footer_offset {
        return Err(anyhow!("MCAP Summary 偏移非法({summary_start}..{summary_end})"));
    }
    let summary_len = summary_end - summary_start;
    if summary_len > MAX_SUMMARY_SIZE {
        return Err(anyhow!("MCAP Summary 体积过大({summary_len} bytes)"));
    }
    Ok(())
}

/// Read the MCAP summary and only visit MessageIndex records for video channels.
///
/// The file is memory-mapped rather than copied into a Vec. SummaryReader seeks to
/// the summary section, and the index reader touches only selected MessageIndex ranges.
/// This leaves page caching and read-ahead to the operating system.
pub fn inspect(path: &Path) -> anyhow::Result<FileStats> {
    let file = File::open(path).with_context(|| format!("打开 MCAP 文件失败: {}", path.display()))?;
    let file_len = file.metadata()?.len();
    if file_len < MIN_FILE_SIZE as u64 {
        return Err(anyhow!("MCAP 文件结构损坏: 文件过小({file_len} bytes)"));
    }
    let mmap = unsafe { MmapOptions::new().map(&file) }
        .with_context(|| format!("映射 MCAP 文件失败: {}", path.display()))?;
    validate_file_envelope(&mmap)?;

    let summary = mcap::read::Summary::read(&mmap)?
        .ok_or_else(|| anyhow!("MCAP 文件缺少 Summary，无法进行索引扫描"))?;

    let (global_start_ns, global_end_ns, global_duration_ns, total_messages) = summary
        .stats
        .as_ref()
        .map(|stats| (
            stats.message_start_time,
            stats.message_end_time,
            stats.message_end_time.saturating_sub(stats.message_start_time),
            stats.message_count,
        ))
        .unwrap_or_default();

    let mut video_channels = BTreeMap::<u16, VideoChannel>::new();
    for (channel_id, channel) in &summary.channels {
        let schema_name = channel
            .schema
            .as_ref()
            .map(|schema| schema.name.clone())
            .unwrap_or_default();
        if is_video_channel(&channel.topic, &schema_name) {
            video_channels.insert(
                *channel_id,
                VideoChannel {
                    topic: channel.topic.clone(),
                    schema_name,
                },
            );
        }
    }

    if video_channels.is_empty() {
        return Ok(FileStats {
            file_size: file_len,
            global_start_ns,
            global_end_ns,
            global_duration_ns,
            total_messages,
            video_topics: Vec::new(),
        });
    }

    // Visit ChunkIndex once to build per-video-channel boundary metadata.
    // This replaces the previous O(video_channels * chunk_indexes) filtering
    // and avoids temporary refs/valid Vec allocations for every channel.
    let mut selections: HashMap<u16, ChunkSelection> = video_channels
        .keys()
        .map(|channel_id| (*channel_id, ChunkSelection::default()))
        .collect();

    for chunk in &summary.chunk_indexes {
        for (&channel_id, &offset) in &chunk.message_index_offsets {
            let Some(selection) = selections.get_mut(&channel_id) else {
                continue;
            };

            selection.fallback.include(chunk.message_start_time);
            selection.fallback.include(chunk.message_end_time);
            if offset == 0 {
                continue;
            }

            if !selection.has_valid_offset {
                selection.has_valid_offset = true;
                selection.min_start = chunk.message_start_time;
                selection.first_end_bound = chunk.message_end_time;
                selection.max_end = chunk.message_end_time;
                selection.last_start_bound = chunk.message_start_time;
            } else {
                if chunk.message_start_time < selection.min_start {
                    selection.min_start = chunk.message_start_time;
                    selection.first_end_bound = chunk.message_end_time;
                }
                if chunk.message_end_time > selection.max_end {
                    selection.max_end = chunk.message_end_time;
                    selection.last_start_bound = chunk.message_start_time;
                }
            }
        }
    }

    // Revisit the ChunkIndex sequence once to emit only first/last boundary-
    // overlapping MessageIndex records, preserving the Go candidate-selection rule.
    let mut tasks = Vec::<IndexTask>::with_capacity(summary.chunk_indexes.len());
    for chunk in &summary.chunk_indexes {
        for (&channel_id, &offset) in &chunk.message_index_offsets {
            if offset == 0 {
                continue;
            }
            let Some(selection) = selections.get(&channel_id) else {
                continue;
            };
            if selection.has_valid_offset
                && (chunk.message_start_time <= selection.first_end_bound
                    || chunk.message_end_time >= selection.last_start_bound)
            {
                tasks.push(IndexTask { offset, channel_id });
            }
        }
    }

    // Go also de-duplicates offsets globally. Sorting first makes equal offsets adjacent.
    tasks.sort_unstable_by_key(|task| task.offset);
    tasks.dedup_by_key(|task| task.offset);
    let batches = plan_index_batches(&tasks, &mmap)?;

    let mut ranges = HashMap::<u16, TimeRange>::new();
    for batch in batches {
        let start = usize::try_from(batch.start).context("批次起始偏移超出平台范围")?;
        let end = usize::try_from(batch.end).context("批次结束偏移超出平台范围")?;
        let bytes = mmap.get(start..end)
            .ok_or_else(|| anyhow!("MessageIndex 批次越界: {}..{}", batch.start, batch.end))?;

        for task in &tasks[batch.first_task..batch.end_task] {
            let relative = usize::try_from(task.offset - batch.start)
                .context("MessageIndex 相对偏移超出平台范围")?;
            let range = ranges.entry(task.channel_id).or_default();
            parse_index_record(&bytes[relative..], task.channel_id, range)
                .with_context(|| format!("解析 MessageIndex 失败，offset={}", task.offset))?;
        }
    }

    let mut video_topics = Vec::with_capacity(video_channels.len());
    for (channel_id, channel) in video_channels {
        let mut range = ranges.remove(&channel_id).unwrap_or_default();
        if !range.has_time {
            if let Some(selection) = selections.get(&channel_id) {
                if selection.fallback.has_time {
                    range = selection.fallback;
                }
            }
        }

        let frame_count = summary
            .stats
            .as_ref()
            .and_then(|stats| stats.channel_message_counts.get(&channel_id).copied())
            .filter(|count| *count > 0)
            .unwrap_or(range.count);

        video_topics.push(TopicDuration {
            channel_id,
            topic: channel.topic,
            schema_name: channel.schema_name,
            first_frame_ns: if range.has_time { range.min } else { 0 },
            end_frame_ns: if range.has_time { range.max } else { 0 },
            duration_ns: if range.has_time {
                range.max.saturating_sub(range.min)
            } else {
                0
            },
            frame_count,
        });
    }

    // Keep the same stable topic ordering as the Go implementation.
    video_topics.sort_by(|a, b| a.topic.cmp(&b.topic));

    Ok(FileStats {
        file_size: file_len,
        global_start_ns,
        global_end_ns,
        global_duration_ns,
        total_messages,
        video_topics,
    })
}

fn is_video_channel(topic: &str, schema_name: &str) -> bool {
    let topic = topic.to_ascii_lowercase();
    if topic.contains("video") {
        return true;
    }

    let schema = schema_name.to_ascii_lowercase();
    schema.contains("compressedvideo")
        || schema.contains("compressedimage")
        || schema.contains("sensor_msgs/msg/image")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index_record(channel_id: u16, timestamps: &[u64]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&channel_id.to_le_bytes());
        body.extend_from_slice(&((timestamps.len() * 16) as u32).to_le_bytes());
        for (i, timestamp) in timestamps.iter().enumerate() {
            body.extend_from_slice(&timestamp.to_le_bytes());
            body.extend_from_slice(&((i as u64) * 100).to_le_bytes());
        }
        let mut record = vec![0x07];
        record.extend_from_slice(&(body.len() as u64).to_le_bytes());
        record.extend_from_slice(&body);
        record
    }

    fn add_mcap_envelope(mut bytes: Vec<u8>) -> Vec<u8> {
        let mut head = MAGIC.to_vec();
        head.append(&mut bytes);
        let mut footer = vec![0x02];
        footer.extend_from_slice(&20u64.to_le_bytes());
        footer.extend_from_slice(&8u64.to_le_bytes());
        footer.extend_from_slice(&0u64.to_le_bytes());
        footer.extend_from_slice(&0u32.to_le_bytes());
        footer.extend_from_slice(MAGIC);
        head.extend_from_slice(&footer);
        head
    }

    #[test]
    fn index_batches_merge_nearby_offsets() {
        let first = index_record(1, &[100, 200]);
        let second = index_record(1, &[300, 500]);
        let second_offset = 8 + first.len() as u64 + 32;
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&first);
        bytes.resize(second_offset as usize, 0);
        bytes.extend_from_slice(&second);
        let bytes = add_mcap_envelope(bytes[MAGIC.len()..].to_vec());
        let tasks = [
            IndexTask { offset: 8, channel_id: 1 },
            IndexTask { offset: second_offset, channel_id: 1 },
        ];
        let batches = plan_index_batches(&tasks, &bytes).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].first_task, 0);
        assert_eq!(batches[0].end_task, 2);
    }

    #[test]
    fn index_batch_rejects_non_message_index_opcode() {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&[0x03, 0, 0, 0, 0, 0, 0, 0, 0]);
        let bytes = add_mcap_envelope(bytes[MAGIC.len()..].to_vec());
        let tasks = [IndexTask { offset: 8, channel_id: 1 }];
        assert!(plan_index_batches(&tasks, &bytes).is_err());
    }

    #[test]
    fn index_batch_rejects_oversized_message_index_record() {
        let mut bytes = MAGIC.to_vec();
        bytes.push(0x07);
        bytes.extend_from_slice(&(MAX_MESSAGE_INDEX_SIZE + 1).to_le_bytes());
        let bytes = add_mcap_envelope(bytes[MAGIC.len()..].to_vec());
        let tasks = [IndexTask { offset: 8, channel_id: 1 }];
        assert!(plan_index_batches(&tasks, &bytes).is_err());
    }

    #[test]
    fn index_batches_split_when_gap_is_too_large() {
        let first = index_record(1, &[100]);
        let second_offset = 8 + MAX_INDEX_BATCH_GAP + first.len() as u64 + 1;
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&first);
        bytes.resize(second_offset as usize, 0);
        bytes.extend_from_slice(&index_record(1, &[200]));
        let bytes = add_mcap_envelope(bytes[MAGIC.len()..].to_vec());
        let tasks = [
            IndexTask { offset: 8, channel_id: 1 },
            IndexTask { offset: second_offset, channel_id: 1 },
        ];
        let batches = plan_index_batches(&tasks, &bytes).unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].end_task, 1);
        assert_eq!(batches[1].first_task, 1);
    }

    #[test]
    fn parse_index_collects_exact_min_max_and_count() {
        let record = index_record(7, &[900, 100, 500]);
        let mut range = TimeRange::default();
        parse_index_record(&record, 7, &mut range).unwrap();
        assert_eq!(range.min, 100);
        assert_eq!(range.max, 900);
        assert_eq!(range.count, 3);
    }

    #[test]
    fn mismatched_channel_is_ignored_like_go() {
        let record = index_record(8, &[100, 200]);
        let mut range = TimeRange::default();
        parse_index_record(&record, 7, &mut range).unwrap();
        assert!(!range.has_time);
        assert_eq!(range.count, 0);
    }

    #[test]
    fn trailing_partial_index_entry_is_ignored_like_go() {
        let mut record = index_record(7, &[100]);
        record[9 + 2..9 + 6].copy_from_slice(&17u32.to_le_bytes());
        record[1..9].copy_from_slice(&23u64.to_le_bytes());
        record.push(0xaa);
        let mut range = TimeRange::default();
        parse_index_record(&record, 7, &mut range).unwrap();
        assert_eq!(range.count, 1);
        assert_eq!(range.min, 100);
    }

    #[test]
    fn file_envelope_checks_magic_footer_and_summary() {
        let mut bytes = add_mcap_envelope(vec![0x01, 0, 0, 0]);
        assert!(validate_file_envelope(&bytes).is_ok());
        bytes[0] = 0;
        assert!(validate_file_envelope(&bytes).is_err());
    }


    fn append_record(file: &mut Vec<u8>, opcode: u8, body: &[u8]) -> u64 {
        let offset = file.len() as u64;
        file.push(opcode);
        file.extend_from_slice(&(body.len() as u64).to_le_bytes());
        file.extend_from_slice(body);
        offset
    }

    fn append_string(body: &mut Vec<u8>, value: &str) {
        body.extend_from_slice(&(value.len() as u32).to_le_bytes());
        body.extend_from_slice(value.as_bytes());
    }

    fn synthetic_video_mcap() -> Vec<u8> {
        let mut file = MAGIC.to_vec();
        let index_offset = file.len() as u64;

        let mut index = Vec::new();
        index.extend_from_slice(&1u16.to_le_bytes());
        index.extend_from_slice(&32u32.to_le_bytes());
        index.extend_from_slice(&100u64.to_le_bytes());
        index.extend_from_slice(&0u64.to_le_bytes());
        index.extend_from_slice(&200u64.to_le_bytes());
        index.extend_from_slice(&100u64.to_le_bytes());
        append_record(&mut file, 0x07, &index);

        let summary_start = file.len() as u64;

        let mut schema = Vec::new();
        schema.extend_from_slice(&1u16.to_le_bytes());
        append_string(&mut schema, "sensor_msgs/msg/CompressedImage");
        append_string(&mut schema, "protobuf");
        append_string(&mut schema, "");
        append_record(&mut file, 0x03, &schema);

        let mut channel = Vec::new();
        channel.extend_from_slice(&1u16.to_le_bytes());
        channel.extend_from_slice(&1u16.to_le_bytes());
        append_string(&mut channel, "/cam_head_f/stereo_color_l/video");
        append_string(&mut channel, "protobuf");
        channel.extend_from_slice(&0u32.to_le_bytes());
        append_record(&mut file, 0x04, &channel);

        let mut chunk_index = Vec::new();
        chunk_index.extend_from_slice(&100u64.to_le_bytes());
        chunk_index.extend_from_slice(&200u64.to_le_bytes());
        chunk_index.extend_from_slice(&0u64.to_le_bytes());
        chunk_index.extend_from_slice(&0u64.to_le_bytes());
        chunk_index.extend_from_slice(&10u32.to_le_bytes());
        chunk_index.extend_from_slice(&1u16.to_le_bytes());
        chunk_index.extend_from_slice(&index_offset.to_le_bytes());
        // MCAP ChunkIndex tail: message_index_length, compression, compressed_size,
        // uncompressed_size. The Go parser only needs the offsets map above.
        chunk_index.extend_from_slice(&41u64.to_le_bytes());
        chunk_index.extend_from_slice(&0u32.to_le_bytes());
        chunk_index.extend_from_slice(&100u64.to_le_bytes());
        chunk_index.extend_from_slice(&100u64.to_le_bytes());
        append_record(&mut file, 0x08, &chunk_index);

        let mut statistics = Vec::new();
        statistics.extend_from_slice(&2u64.to_le_bytes());
        statistics.extend_from_slice(&1u16.to_le_bytes());
        statistics.extend_from_slice(&1u32.to_le_bytes());
        statistics.extend_from_slice(&0u32.to_le_bytes());
        statistics.extend_from_slice(&0u32.to_le_bytes());
        statistics.extend_from_slice(&0u32.to_le_bytes());
        statistics.extend_from_slice(&100u64.to_le_bytes());
        statistics.extend_from_slice(&200u64.to_le_bytes());
        statistics.extend_from_slice(&10u32.to_le_bytes());
        statistics.extend_from_slice(&1u16.to_le_bytes());
        statistics.extend_from_slice(&2u64.to_le_bytes());
        append_record(&mut file, 0x0B, &statistics);

        let summary_offset_start = file.len() as u64;
        let mut footer = Vec::new();
        footer.extend_from_slice(&summary_start.to_le_bytes());
        footer.extend_from_slice(&summary_offset_start.to_le_bytes());
        footer.extend_from_slice(&0u32.to_le_bytes());
        append_record(&mut file, 0x02, &footer);
        file.extend_from_slice(MAGIC);
        file
    }

    fn synthetic_multi_chunk_mcap() -> Vec<u8> {
        let mut file = MAGIC.to_vec();
        let chunks: [(u16, &[u64]); 4] = [
            (1, &[2_000_000_000, 6_000_000_000]),
            (1, &[1_000_000_000, 9_500_000_000]),
            (2, &[500_000_000, 20_000_000_000]),
            (3, &[3_000_000_000]),
        ];
        let mut written = Vec::with_capacity(chunks.len());
        for (channel_id, timestamps) in chunks {
            let offset = file.len() as u64;
            let record = index_record(channel_id, timestamps);
            let body_len = record.len() - 9;
            file.extend_from_slice(&record);
            let min = *timestamps.iter().min().unwrap();
            let max = *timestamps.iter().max().unwrap();
            written.push((channel_id, min, max, offset, (body_len + 9) as u64));
        }

        let summary_start = file.len() as u64;
        let mut schema = Vec::new();
        schema.extend_from_slice(&1u16.to_le_bytes());
        append_string(&mut schema, "galbot.sensor_proto.CompressedImage");
        append_string(&mut schema, "protobuf");
        append_string(&mut schema, "");
        append_record(&mut file, 0x03, &schema);

        let mut schema = Vec::new();
        schema.extend_from_slice(&2u16.to_le_bytes());
        append_string(&mut schema, "galbot.core_proto.StringValue");
        append_string(&mut schema, "protobuf");
        append_string(&mut schema, "");
        append_record(&mut file, 0x03, &schema);

        for (channel_id, schema_id, topic) in [
            (1u16, 1u16, "/cam_head_f/stereo_color_l/video"),
            (2u16, 2u16, "/cam_head_f/meta_data/params"),
            (3u16, 1u16, "/cam_arm_l/color/video"),
        ] {
            let mut channel = Vec::new();
            channel.extend_from_slice(&channel_id.to_le_bytes());
            channel.extend_from_slice(&schema_id.to_le_bytes());
            append_string(&mut channel, topic);
            append_string(&mut channel, "protobuf");
            channel.extend_from_slice(&0u32.to_le_bytes());
            append_record(&mut file, 0x04, &channel);
        }

        for (channel_id, start, end, offset, index_length) in &written {
            let mut chunk_index = Vec::new();
            chunk_index.extend_from_slice(&start.to_le_bytes());
            chunk_index.extend_from_slice(&end.to_le_bytes());
            chunk_index.extend_from_slice(&0u64.to_le_bytes());
            chunk_index.extend_from_slice(&0u64.to_le_bytes());
            chunk_index.extend_from_slice(&10u32.to_le_bytes());
            chunk_index.extend_from_slice(&channel_id.to_le_bytes());
            chunk_index.extend_from_slice(&offset.to_le_bytes());
            chunk_index.extend_from_slice(&index_length.to_le_bytes());
            chunk_index.extend_from_slice(&0u32.to_le_bytes());
            chunk_index.extend_from_slice(&0u64.to_le_bytes());
            chunk_index.extend_from_slice(&0u64.to_le_bytes());
            append_record(&mut file, 0x08, &chunk_index);
        }

        let mut statistics = Vec::new();
        statistics.extend_from_slice(&7u64.to_le_bytes());
        statistics.extend_from_slice(&2u16.to_le_bytes());
        statistics.extend_from_slice(&3u32.to_le_bytes());
        statistics.extend_from_slice(&0u32.to_le_bytes());
        statistics.extend_from_slice(&0u32.to_le_bytes());
        statistics.extend_from_slice(&(written.len() as u32).to_le_bytes());
        statistics.extend_from_slice(&500_000_000u64.to_le_bytes());
        statistics.extend_from_slice(&20_000_000_000u64.to_le_bytes());
        statistics.extend_from_slice(&30u32.to_le_bytes());
        for (channel_id, count) in [(1u16, 4u64), (2u16, 2u64), (3u16, 1u64)] {
            statistics.extend_from_slice(&channel_id.to_le_bytes());
            statistics.extend_from_slice(&count.to_le_bytes());
        }
        append_record(&mut file, 0x0B, &statistics);

        let summary_offset_start = file.len() as u64;
        let mut footer = Vec::new();
        footer.extend_from_slice(&summary_start.to_le_bytes());
        footer.extend_from_slice(&summary_offset_start.to_le_bytes());
        footer.extend_from_slice(&0u32.to_le_bytes());
        append_record(&mut file, 0x02, &footer);
        file.extend_from_slice(MAGIC);
        file
    }

    #[test]
    fn inspect_matches_go_overlapping_multi_chunk_and_mixed_topics() {
        let path = std::env::temp_dir().join(format!(
            "mcap-rs-multi-chunk-fixture-{}.mcap",
            std::process::id()
        ));
        std::fs::write(&path, synthetic_multi_chunk_mcap()).unwrap();
        let result = inspect(&path).unwrap();
        let _ = std::fs::remove_file(&path);

        assert_eq!(result.total_messages, 7);
        assert_eq!(result.global_start_ns, 500_000_000);
        assert_eq!(result.global_end_ns, 20_000_000_000);
        assert_eq!(result.global_duration_ns, 19_500_000_000);
        assert_eq!(result.video_topics.len(), 2);

        let arm = &result.video_topics[0];
        assert_eq!(arm.topic, "/cam_arm_l/color/video");
        assert_eq!(arm.first_frame_ns, 3_000_000_000);
        assert_eq!(arm.end_frame_ns, 3_000_000_000);
        assert_eq!(arm.duration_ns, 0);
        assert_eq!(arm.frame_count, 1);

        let head = &result.video_topics[1];
        assert_eq!(head.topic, "/cam_head_f/stereo_color_l/video");
        assert_eq!(head.first_frame_ns, 1_000_000_000);
        assert_eq!(head.end_frame_ns, 9_500_000_000);
        assert_eq!(head.duration_ns, 8_500_000_000);
        assert_eq!(head.frame_count, 4);
    }

    #[test]
    fn inspect_matches_go_style_synthetic_mcap() {
        let path = std::env::temp_dir().join(format!(
            "mcap-rs-fixture-{}.mcap",
            std::process::id()
        ));
        std::fs::write(&path, synthetic_video_mcap()).unwrap();
        let result = inspect(&path).unwrap();
        let _ = std::fs::remove_file(&path);

        assert_eq!(result.global_duration_ns, 100);
        assert_eq!(result.video_topics.len(), 1);
        let topic = &result.video_topics[0];
        assert_eq!(topic.topic, "/cam_head_f/stereo_color_l/video");
        assert_eq!(topic.first_frame_ns, 100);
        assert_eq!(topic.end_frame_ns, 200);
        assert_eq!(topic.duration_ns, 100);
        assert_eq!(topic.frame_count, 2);
    }

    #[test]
    fn video_topic_detection_matches_go_rules() {
        assert!(is_video_channel("/cam_arm_l/color/video", ""));
        assert!(is_video_channel("/camera/image", "sensor_msgs/msg/Image"));
        assert!(is_video_channel("/compressed", "CompressedImage"));
        assert!(!is_video_channel("/cam_arm_l/meta", "std_msgs/String"));
    }

    #[test]
    fn inspect_uses_chunk_time_fallback_when_message_index_offset_is_zero() {
        let mut bytes = synthetic_video_mcap();
        let footer_offset = bytes.len() - TAIL_LEN;
        let summary_start = u64::from_le_bytes(
            bytes[footer_offset + 9..footer_offset + 17].try_into().unwrap(),
        ) as usize;

        let mut pos = summary_start;
        let mut patched = false;
        while pos < footer_offset {
            assert!(pos + 9 <= footer_offset, "truncated synthetic Summary record");
            let opcode = bytes[pos];
            let record_len = u64::from_le_bytes(bytes[pos + 1..pos + 9].try_into().unwrap()) as usize;
            let body_start = pos + 9;
            let body_end = body_start + record_len;
            assert!(body_end <= footer_offset, "synthetic Summary record exceeds Footer");
            if opcode == 0x08 {
                assert!(record_len >= 46, "ChunkIndex body is too short");
                let map_len = u32::from_le_bytes(
                    bytes[body_start + 32..body_start + 36].try_into().unwrap(),
                ) as usize;
                assert!(map_len >= 10, "ChunkIndex has no channel offset");
                // ChunkIndex channel map: u16 channel ID followed by u64 MessageIndex offset.
                bytes[body_start + 38..body_start + 46].copy_from_slice(&0u64.to_le_bytes());
                patched = true;
                break;
            }
            pos = body_end;
        }
        assert!(patched, "synthetic fixture must contain a ChunkIndex");

        let path = std::env::temp_dir().join(format!(
            "mcap-rs-zero-index-fallback-{}.mcap",
            std::process::id()
        ));
        std::fs::write(&path, bytes).unwrap();
        let result = inspect(&path).unwrap();
        let _ = std::fs::remove_file(&path);

        assert_eq!(result.video_topics.len(), 1);
        let topic = &result.video_topics[0];
        assert_eq!(topic.first_frame_ns, 100);
        assert_eq!(topic.end_frame_ns, 200);
        assert_eq!(topic.duration_ns, 100);
        assert_eq!(topic.frame_count, 2);
    }


    #[test]
    fn inspect_rejects_missing_summary_and_invalid_magic_like_go() {
        let dir = std::env::temp_dir().join(format!(
            "mcap-rs-envelope-errors-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let no_summary = dir.join("nosum.FIN.mcap");
        let mut bytes = add_mcap_envelope(Vec::new());
        let footer_offset = bytes.len() - TAIL_LEN;
        bytes[footer_offset + 9..footer_offset + 17].copy_from_slice(&0u64.to_le_bytes());
        std::fs::write(&no_summary, bytes).unwrap();
        let error = inspect(&no_summary).err().expect("missing Summary must fail").to_string();
        assert!(error.contains("缺少 Summary"), "unexpected error: {error}");

        let bad_magic = dir.join("bad.FIN.mcap");
        std::fs::write(&bad_magic, vec![b'A'; 64]).unwrap();
        let error = inspect(&bad_magic).err().expect("invalid magic must fail").to_string();
        assert!(error.contains("魔数"), "unexpected error: {error}");

        let _ = std::fs::remove_dir_all(&dir);
    }

}
