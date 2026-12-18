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
                if len < 32 { bail!("MCAP ChunkIndex 记录损坏"); }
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
