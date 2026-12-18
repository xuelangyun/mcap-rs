use anyhow::{bail, Context, Result};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

const MAGIC: &[u8; 8] = b"\x89MCAP0\r\n";
const FOOTER_SIZE: u64 = 37;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordingTiming {
    pub start_ns: u64,
    pub end_ns: u64,
    pub source: &'static str,
}

fn read_at(file: &mut File, offset: u64, length: usize) -> Result<Vec<u8>> {
    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = vec![0; length];
    file.read_exact(&mut bytes).context("MCAP 文件被截断")?;
    Ok(bytes)
}

fn record_header(file: &mut File, offset: u64, limit: u64) -> Result<(u8, u64, u64)> {
    if limit.saturating_sub(offset) < 9 {
        bail!("MCAP 记录头被截断");
    }
    let header = read_at(file, offset, 9)?;
    let len = u64::from_le_bytes(header[1..9].try_into()?);
    let payload = offset + 9;
    if payload.checked_add(len).is_none_or(|end| end > limit) {
        bail!("MCAP 记录长度无效");
    }
    Ok((header[0], payload, len))
}

fn add_bounds(bounds: &mut Option<(u64, u64)>, start: u64, end: u64) -> Result<()> {
    if end < start {
        bail!("MCAP 记录结束时间早于开始时间");
    }
    *bounds = Some(match *bounds {
        Some((old_start, old_end)) => (old_start.min(start), old_end.max(end)),
        None => (start, end),
    });
    Ok(())
}

fn scan_summary(file: &mut File, start: u64, limit: u64) -> Result<(Option<(u64, u64)>, Option<(u64, u64)>)> {
    let mut offset = start;
    let mut statistics = None;
    let mut chunk_bounds = None;
    while offset < limit {
        let (op, payload, len) = record_header(file, offset, limit)?;
        match op {
            11 => {
                if len < 46 { bail!("MCAP Statistics 记录损坏"); }
                let body = read_at(file, payload, 42)?;
                if u64::from_le_bytes(body[0..8].try_into()?) > 0 {
                    let first = u64::from_le_bytes(body[26..34].try_into()?);
                    let last = u64::from_le_bytes(body[34..42].try_into()?);
                    if last < first { bail!("MCAP 记录结束时间早于开始时间"); }
                    statistics = Some((first, last));
                }
            }
            8 => {
                if len < 36 { bail!("MCAP ChunkIndex 记录损坏"); }
                let body = read_at(file, payload, 16)?;
                add_bounds(
                    &mut chunk_bounds,
                    u64::from_le_bytes(body[0..8].try_into()?),
                    u64::from_le_bytes(body[8..16].try_into()?),
                )?;
            }
            _ => {}
        }
        offset += 9 + len;
    }
    Ok((statistics, chunk_bounds))
}

fn scan_data(file: &mut File, start: u64, limit: u64) -> Result<Option<(u64, u64)>> {
    let mut offset = start;
    let mut bounds = None;
    while offset < limit {
        let (op, payload, len) = record_header(file, offset, limit)?;
        if op == 15 { break; }
        match op {
            5 => {
                if len < 22 { bail!("MCAP Message 记录损坏"); }
                let body = read_at(file, payload, 22)?;
                let log_time = u64::from_le_bytes(body[6..14].try_into()?);
                add_bounds(&mut bounds, log_time, log_time)?;
            }
            6 => {
                if len < 40 { bail!("MCAP Chunk 记录损坏"); }
                let body = read_at(file, payload, 16)?;
                add_bounds(
                    &mut bounds,
                    u64::from_le_bytes(body[0..8].try_into()?),
                    u64::from_le_bytes(body[8..16].try_into()?),
                )?;
            }
            _ => {}
        }
        offset += 9 + len;
    }
    Ok(bounds)
}

pub fn read_recording_timing(path: &Path) -> Result<RecordingTiming> {
    let mut file = File::open(path).with_context(|| format!("打开 MCAP 文件失败: {}", path.display()))?;
    let size = file.metadata()?.len();
    if size < FOOTER_SIZE + 8 { bail!("文件不是有效 MCAP"); }
    if read_at(&mut file, 0, 8)? != MAGIC { bail!("文件不是有效 MCAP"); }

    let footer = read_at(&mut file, size - FOOTER_SIZE, FOOTER_SIZE as usize)?;
    if footer[0] != 2
        || u64::from_le_bytes(footer[1..9].try_into()?) != 20
        || &footer[29..37] != MAGIC
    {
        bail!("MCAP 缺少有效 Footer，可能尚未写入完成");
    }
    let summary_start = u64::from_le_bytes(footer[9..17].try_into()?);
    let data_limit = size - FOOTER_SIZE;
    if summary_start != 0 && (summary_start < 8 || summary_start >= data_limit) {
        bail!("MCAP 索引地址无效");
    }

    let mut selected = None;
    if summary_start != 0 {
        let (statistics, chunk_bounds) = scan_summary(&mut file, summary_start, data_limit)?;
        if let Some((start_ns, end_ns)) = statistics {
            selected = Some(RecordingTiming { start_ns, end_ns, source: "statistics" });
        } else if let Some((start_ns, end_ns)) = chunk_bounds {
            selected = Some(RecordingTiming { start_ns, end_ns, source: "chunk-index" });
        }
    }

    if selected.is_none() || summary_start == 0 {
        let limit = if summary_start == 0 { data_limit } else { summary_start };
        if let Some((start_ns, end_ns)) = scan_data(&mut file, 8, limit)? {
            selected = Some(RecordingTiming { start_ns, end_ns, source: "data-records" });
        }
    }
    selected.ok_or_else(|| anyhow::anyhow!("MCAP 没有消息时间，无法填写真实采集起止时间"))
}


#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    fn record(op: u8, payload: &[u8]) -> Vec<u8> {
        let mut bytes = vec![op];
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend_from_slice(payload);
        bytes
    }

    fn make_file(data_records: &[u8], summary_records: &[u8], summary_start: u64) -> NamedTempFile {
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(MAGIC).unwrap();
        file.write_all(data_records).unwrap();
        if !summary_records.is_empty() {
            file.write_all(summary_records).unwrap();
        }
        let mut footer = Vec::with_capacity(FOOTER_SIZE as usize);
        footer.push(2);
        footer.extend_from_slice(&20u64.to_le_bytes());
        footer.extend_from_slice(&summary_start.to_le_bytes());
        footer.extend_from_slice(&0u64.to_le_bytes());
        footer.extend_from_slice(&0u32.to_le_bytes());
        footer.extend_from_slice(MAGIC);
        assert_eq!(footer.len(), FOOTER_SIZE as usize);
        file.write_all(&footer).unwrap();
        file.flush().unwrap();
        file
    }

    #[test]
    fn reads_statistics_timing_and_prefers_it_over_chunk_index() {
        let mut statistics = vec![0u8; 46];
        statistics[0..8].copy_from_slice(&1u64.to_le_bytes());
        // Keep these offsets aligned with the Go implementation's MCAP Inspector parser.
        statistics[26..34].copy_from_slice(&1_700_000_000_000_000_000u64.to_le_bytes());
        statistics[34..42].copy_from_slice(&1_700_000_005_500_000_000u64.to_le_bytes());

        let mut chunk_index = vec![0u8; 36];
        chunk_index[32..36].copy_from_slice(&0u32.to_le_bytes());
        chunk_index[0..8].copy_from_slice(&10u64.to_le_bytes());
        chunk_index[8..16].copy_from_slice(&20u64.to_le_bytes());

        let mut summary = record(8, &chunk_index);
        summary.extend(record(11, &statistics));
        let file = make_file(&[], &summary, 8);
        let timing = read_recording_timing(file.path()).unwrap();

        assert_eq!(timing.start_ns, 1_700_000_000_000_000_000);
        assert_eq!(timing.end_ns, 1_700_000_005_500_000_000);
        assert_eq!(timing.source, "statistics");
    }

    #[test]
    fn falls_back_to_chunk_index_bounds() {
        let mut first = vec![0u8; 36];
        first[32..36].copy_from_slice(&0u32.to_le_bytes());
        first[0..8].copy_from_slice(&100u64.to_le_bytes());
        first[8..16].copy_from_slice(&200u64.to_le_bytes());
        let mut second = vec![0u8; 36];
        second[32..36].copy_from_slice(&0u32.to_le_bytes());
        second[0..8].copy_from_slice(&50u64.to_le_bytes());
        second[8..16].copy_from_slice(&250u64.to_le_bytes());
        let mut summary = record(8, &first);
        summary.extend(record(8, &second));

        let file = make_file(&[], &summary, 8);
        let timing = read_recording_timing(file.path()).unwrap();
        assert_eq!((timing.start_ns, timing.end_ns), (50, 250));
        assert_eq!(timing.source, "chunk-index");
    }

    #[test]
    fn falls_back_to_message_records_when_summary_is_absent() {
        let mut message = vec![0u8; 22];
        message[6..14].copy_from_slice(&123_456u64.to_le_bytes());
        let mut later_message = vec![0u8; 22];
        later_message[6..14].copy_from_slice(&789_012u64.to_le_bytes());
        let mut records = record(5, &message);
        records.extend(record(5, &later_message));
        records.extend(record(15, &[]));

        let file = make_file(&records, &[], 0);
        let timing = read_recording_timing(file.path()).unwrap();
        assert_eq!((timing.start_ns, timing.end_ns), (123_456, 789_012));
        assert_eq!(timing.source, "data-records");
    }

    #[test]
    fn rejects_truncated_chunk_index_record() {
        // ChunkIndex requires 36 fixed bytes before its channel-offset map length
        // and entries. A 32-byte body contains only the timestamps and chunk offsets.
        let mut chunk_index = vec![0u8; 32];
        chunk_index[0..8].copy_from_slice(&100u64.to_le_bytes());
        chunk_index[8..16].copy_from_slice(&200u64.to_le_bytes());
        let summary = record(8, &chunk_index);
        let file = make_file(&[], &summary, 8);

        assert!(read_recording_timing(file.path()).is_err());
    }

    #[test]
    fn rejects_invalid_footer() {
        let file = make_file(&[], &[], 0);
        let mut bytes = std::fs::read(file.path()).unwrap();
        let footer_start = bytes.len() - FOOTER_SIZE as usize;
        bytes[footer_start] = 0;
        std::fs::write(file.path(), bytes).unwrap();
        assert!(read_recording_timing(file.path()).is_err());
    }
}
