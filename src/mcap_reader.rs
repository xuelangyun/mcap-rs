use anyhow::{anyhow, Context};
use memmap2::MmapOptions;
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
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

#[derive(Default)]
struct TimeRange {
    min: u64,
    max: u64,
    count: u64,
    has_time: bool,
}

impl TimeRange {
    fn add(&mut self, timestamp: u64) {
        if !self.has_time {
            self.min = timestamp;
            self.max = timestamp;
            self.has_time = true;
        } else {
            self.min = self.min.min(timestamp);
            self.max = self.max.max(timestamp);
        }
        self.count += 1;
    }

    fn merge(&mut self, other: &Self) {
        if !other.has_time {
            return;
        }
        if !self.has_time {
            self.min = other.min;
            self.max = other.max;
            self.has_time = true;
        } else {
            self.min = self.min.min(other.min);
            self.max = self.max.max(other.max);
        }
        self.count += other.count;
    }
}

struct VideoChannel {
    topic: String,
    schema_name: String,
}

pub struct FileStats {
    pub global_duration_ns: u64,
    pub video_topics: Vec<TopicDuration>,
}

/// Read the MCAP summary and only visit MessageIndex records for video channels.
///
/// The file is memory-mapped rather than copied into a Vec. SummaryReader seeks to
/// the summary section, and the index reader touches only selected MessageIndex ranges.
/// This leaves page caching and read-ahead to the operating system.
pub fn inspect(path: &Path) -> anyhow::Result<FileStats> {
    let file = File::open(path).with_context(|| format!("打开 MCAP 文件失败: {}", path.display()))?;
    let mmap = unsafe { MmapOptions::new().map(&file) }
        .with_context(|| format!("映射 MCAP 文件失败: {}", path.display()))?;

    let summary = mcap::read::Summary::read(&mmap)?
        .ok_or_else(|| anyhow!("MCAP 文件缺少 Summary，无法进行索引扫描"))?;

    let global_duration_ns = summary
        .stats
        .as_ref()
        .map(|stats| stats.message_end_time.saturating_sub(stats.message_start_time))
        .unwrap_or(0);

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
            global_duration_ns,
            video_topics: Vec::new(),
        });
    }

    // Select only the first/last boundary-overlapping MessageIndex records per
    // video channel. Keep offsets sorted so the mapped-file access remains ordered.
    let mut tasks = Vec::<(u64, u16)>::new();
    let mut fallback_ranges = HashMap::<u16, TimeRange>::new();

    for channel_id in video_channels.keys().copied() {
        let refs: Vec<(u64, u64, u64, u64)> = summary
            .chunk_indexes
            .iter()
            .filter_map(|chunk| {
                chunk.message_index_offsets.get(&channel_id).map(|offset| {
                    (
                        *offset,
                        chunk.message_start_time,
                        chunk.message_end_time,
                        chunk.chunk_start_offset,
                    )
                })
            })
            .collect();

        let valid: Vec<(u64, u64, u64)> = refs
            .iter()
            .filter(|(offset, _, _, _)| *offset > 0)
            .map(|(offset, start, end, _)| (*offset, *start, *end))
            .collect();

        if valid.is_empty() {
            let mut fallback = TimeRange::default();
            for (_, start, end, _) in refs {
                fallback.add(start);
                fallback.add(end);
            }
            if fallback.has_time {
                fallback_ranges.insert(channel_id, fallback);
            }
            continue;
        }

        let mut first = valid[0];
        let mut last = valid[0];
        for item in valid.iter().copied().skip(1) {
            if item.1 < first.1 {
                first = item;
            }
            if item.2 > last.2 {
                last = item;
            }
        }

        for (offset, start, end) in valid {
            if start <= first.2 || end >= last.1 {
                tasks.push((offset, channel_id));
            }
        }
    }

    tasks.sort_unstable_by_key(|task| task.0);
    tasks.dedup();

    let mut ranges = HashMap::<u16, TimeRange>::new();
    for (offset, expected_channel_id) in tasks {
        let offset = usize::try_from(offset).context("MessageIndex 偏移超出平台范围")?;
        if offset >= mmap.len() {
            return Err(anyhow!("MessageIndex 偏移越界: {offset}"));
        }

        let mut reader = mcap::read::LinearReader::sans_magic(&mmap[offset..]);
        let record = reader
            .next()
            .ok_or_else(|| anyhow!("MessageIndex 记录为空，偏移: {offset}"))??;
        let index = match record {
            mcap::records::Record::MessageIndex(index) => index,
            _ => return Err(anyhow!("偏移 {offset} 处不是 MessageIndex 记录")),
        };

        if index.channel_id != expected_channel_id {
            return Err(anyhow!(
                "MessageIndex channel 不匹配: expected={}, actual={}",
                expected_channel_id,
                index.channel_id
            ));
        }

        let range = ranges.entry(expected_channel_id).or_default();
        for entry in index.records {
            range.add(entry.log_time);
        }
    }

    let mut video_topics = Vec::with_capacity(video_channels.len());
    for (channel_id, channel) in video_channels {
        let mut range = ranges.remove(&channel_id).unwrap_or_default();
        if !range.has_time {
            if let Some(fallback) = fallback_ranges.remove(&channel_id) {
                range = fallback;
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
        global_duration_ns,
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
