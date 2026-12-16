use serde_json::{json, Value};
use chrono::{Local, TimeZone, Timelike};
use std::{fs, path::Path};

fn read_json(path: &Path, errors: &mut Vec<String>) -> Option<Value> {
    match fs::read_to_string(path) {
        Ok(raw) => match serde_json::from_str::<Value>(&raw) {
            Ok(value) => Some(value),
            Err(error) => {
                errors.push(format!("解析 {} 失败: {error}", path.file_name().unwrap_or_default().to_string_lossy()));
                None
            }
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => {
            errors.push(format!("读取 {} 失败: {error}", path.file_name().unwrap_or_default().to_string_lossy()));
            None
        }
    }
}

fn marker(path: &Path, warnings: &mut Vec<String>) -> bool {
    match fs::metadata(path) {
        Ok(metadata) => {
            if !metadata.is_file() {
                warnings.push(format!("{} 不是普通文件", path.file_name().unwrap_or_default().to_string_lossy()));
            } else if metadata.len() > 0 {
                warnings.push(format!("{} 非空", path.file_name().unwrap_or_default().to_string_lossy()));
            }
            true
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            warnings.push(format!("检查 {} 失败: {error}", path.file_name().unwrap_or_default().to_string_lossy()));
            false
        }
    }
}

/// Reads the QC markers and metadata files without making them prerequisites for MCAP scanning.
/// Original JSON objects are retained so later statistics features can consume fields without
/// losing fields introduced by newer data collection clients.
pub fn inspect(directory: &Path) -> Value {
    let mut errors = Vec::new();
    let mut warnings = Vec::new();
    let pass = marker(&directory.join(".qc_pass"), &mut warnings);
    let fail = marker(&directory.join(".qc_fail"), &mut warnings);
    let record = read_json(&directory.join("qc_record.json"), &mut errors);
    let meta = read_json(&directory.join("meta.json"), &mut errors);
    let receipt = read_json(&directory.join(".qc_upload.json"), &mut errors);
    let is_in_fail_dir = directory.ancestors().any(|path| {
        path.file_name().is_some_and(|name| name.to_string_lossy().eq_ignore_ascii_case("fail_data"))
    });
    let record_status = record.as_ref()
        .and_then(|v| v.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let (status, source) = if is_in_fail_dir && fail {
        ("fail", "fail_dir+.qc_fail")
    } else if is_in_fail_dir {
        ("fail", "fail_dir")
    } else if fail {
        ("fail", ".qc_fail")
    } else if pass {
        ("pass", ".qc_pass")
    } else if matches!(record_status.as_str(), "pass" | "fail" | "pending") {
        (record_status.as_str(), "qc_record")
    } else {
        ("pending", "default_pending")
    };
    if pass && fail {
        warnings.push("同时存在 .qc_pass 与 .qc_fail，按不合格优先处理".into());
    }
    let qc_start_ns = record.as_ref().and_then(|v| v.get("start_time_ns"))
        .map(|v| match v { Value::String(s) => s.clone(), other => other.to_string() })
        .unwrap_or_default();
    let upload_status = receipt.as_ref()
        .and_then(|v| v.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let upload_id = receipt.as_ref()
        .and_then(|v| v.get("uploadId"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let upload_prefix = receipt.as_ref()
        .and_then(|v| v.get("prefix"))
        .and_then(Value::as_str)
        .unwrap_or("");
    json!({
        "qcStatus": status,
        "qcStatusSource": source,
        "isInFailDir": is_in_fail_dir,
        "hasPassMarker": pass,
        "hasFailMarker": fail,
        "hasQcRecord": record.is_some(),
        "hasMetaJson": meta.is_some(),
        "hasMetaBeforeQc": directory.join("meta.before-qc.json").is_file(),
        "hasMetadataYaml": directory.join("metadata.yaml").is_file(),
        "hasUploadReceipt": receipt.is_some(),
        "uploaded": upload_status == "complete" && !upload_id.is_empty() && !upload_prefix.is_empty(),
        "collector": record.as_ref().and_then(|v| v.get("collector"))
            .or_else(|| meta.as_ref().and_then(|v| v.get("collector"))).cloned().unwrap_or(Value::Null),
        "inspector": record.as_ref().and_then(|v| v.get("inspector")).cloned().unwrap_or(Value::Null),
        "taskId": meta.as_ref().and_then(|v| v.get("task-id"))
            .or_else(|| record.as_ref().and_then(|v| v.get("task_id"))).cloned().unwrap_or(Value::Null),
        "taskName": meta.as_ref().and_then(|v| v.get("task_name")).cloned().unwrap_or(Value::Null),
        "operatorId": meta.as_ref().and_then(|v| v.get("operator-id")).cloned().unwrap_or(Value::Null),
        "sourceRecordingId": meta.as_ref().and_then(|v| v.get("source_recording_id"))
            .or_else(|| record.as_ref().and_then(|v| v.get("source_recording_id"))).cloned().unwrap_or(Value::Null),
        "inspectionStartedAt": record.as_ref().and_then(|v| v.get("inspection_started_at")).cloned().unwrap_or(Value::Null),
        "inspectionEndedAt": record.as_ref().and_then(|v| v.get("inspection_ended_at")).cloned().unwrap_or(Value::Null),
        "qcStartTimeNs": qc_start_ns,
        "qcRecord": record.unwrap_or(Value::Null),
        "meta": meta.unwrap_or(Value::Null),
        "uploadReceipt": receipt.unwrap_or(Value::Null),
        "markerWarning": warnings.join("; "),
        "metadataParseError": errors.join("; ")
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn reads_metadata_and_prefers_fail_marker() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("meta.json"), r#"{"task-id":"PRT-123","collector":{"username":"worker"}}"#).unwrap();
        fs::write(dir.path().join("qc_record.json"), r#"{"status":"pass"}"#).unwrap();
        fs::write(dir.path().join(".qc_fail"), "").unwrap();
        let value = inspect(dir.path());
        assert_eq!(value["qcStatus"], "fail");
        assert_eq!(value["taskId"], "PRT-123");
        assert_eq!(value["collector"]["username"], "worker");
        assert_eq!(value["hasMetaJson"], true);
    }

    #[test]
    fn fail_data_and_fail_marker_report_both_sources() {
        let root = tempfile::tempdir().unwrap();
        let item = root.path().join("fail_data").join("task").join("episode");
        fs::create_dir_all(&item).unwrap();
        fs::write(item.join(".qc_fail"), "").unwrap();
        let value = inspect(&item);
        assert_eq!(value["qcStatus"], "fail");
        assert_eq!(value["qcStatusSource"], "fail_dir+.qc_fail");
    }

    #[test]
    fn fail_data_directory_is_fail_without_a_marker_file() {
        let root = tempfile::tempdir().unwrap();
        let item = root.path().join("fail_data").join("task").join("episode");
        fs::create_dir_all(&item).unwrap();
        let value = inspect(&item);
        assert_eq!(value["qcStatus"], "fail");
        assert_eq!(value["qcStatusSource"], "fail_dir");
        assert_eq!(value["isInFailDir"], true);
    }

    #[test]
    fn missing_metadata_is_pending_not_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let value = inspect(dir.path());
        assert_eq!(value["qcStatus"], "pending");
        assert_eq!(value["metadataParseError"], "");
    }
}

#[derive(Clone, Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedOperateTime {
    pub operate_time: String,
    pub operate_unix_ns: i64,
    pub operate_date: String,
    pub second_of_day: u32,
    pub time_source: String,
    pub valid: bool,
}

#[derive(Clone, Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskDirInfo {
    pub task_code: String,
    pub site_code: String,
    pub operator_suffix: String,
}

fn parsed_time(ns: i64, source: &str) -> ParsedOperateTime {
    let seconds = ns.div_euclid(1_000_000_000);
    let nanos = ns.rem_euclid(1_000_000_000) as u32;
    let Some(dt) = Local.timestamp_opt(seconds, nanos).single() else {
        return ParsedOperateTime { time_source: "unknown".into(), ..Default::default() };
    };
    ParsedOperateTime {
        operate_time: dt.format("%Y-%m-%d %H:%M:%S%.3f").to_string(),
        operate_unix_ns: ns,
        operate_date: dt.format("%Y-%m-%d").to_string(),
        second_of_day: dt.hour() * 3600 + dt.minute() * 60 + dt.second(),
        time_source: source.into(),
        valid: true,
    }
}

pub fn parse_operate_time(episode_id: &str, first_frame_ns: u64, global_start_ns: u64, qc_start_ns: &str) -> ParsedOperateTime {
    let id = episode_id.trim();
    let b = id.as_bytes();
    if b.len() >= 15 && b.get(8) == Some(&b'_') {
        let nums = [(0,4),(4,6),(6,8),(9,11),(11,13),(13,15)];
        let parsed: Option<Vec<u32>> = nums.iter().map(|(a,z)| id.get(*a..*z)?.parse().ok()).collect();
        if let Some(v) = parsed {
            let ms = if b.get(15) == Some(&b'_') { id.get(16..19).and_then(|s| s.parse::<u32>().ok()).unwrap_or(0) } else { 0 };
            if let Some(dt) = Local.with_ymd_and_hms(v[0] as i32, v[1], v[2], v[3], v[4], v[5]).single() {
                if v[1] >= 1 && v[1] <= 12 && v[2] >= 1 && v[2] <= 31 && v[3] <= 23 && v[4] <= 59 && v[5] <= 59 {
                    let dt = dt + chrono::Duration::milliseconds(ms as i64);
                    return parsed_time(dt.timestamp_nanos_opt().unwrap_or(0), "folder_name");
                }
            }
        }
    }
    if first_frame_ns > 0 && first_frame_ns <= i64::MAX as u64 {
        return parsed_time(first_frame_ns as i64, "mcap_first_frame");
    }
    if global_start_ns > 0 && global_start_ns <= i64::MAX as u64 {
        return parsed_time(global_start_ns as i64, "mcap_global_start");
    }
    if let Ok(ns) = qc_start_ns.trim().parse::<i64>() {
        if ns > 0 { return parsed_time(ns, "qc_record"); }
    }
    ParsedOperateTime { time_source: "unknown".into(), ..Default::default() }
}

fn token_after_marker<'a>(value: &'a str, marker: &str) -> Option<&'a str> {
    let lower = value.to_ascii_lowercase();
    let idx = lower.find(marker)?;
    let tail = value[idx + marker.len()..].trim_start_matches(['_', '-']);
    let digits_len = tail.bytes().take_while(|b| b.is_ascii_digit()).count();
    if digits_len == 0 { None } else { Some(&tail[..digits_len]) }
}

pub fn parse_task_dir(task_dir: &str) -> TaskDirInfo {
    let clean = task_dir.trim();
    if clean.is_empty() { return TaskDirInfo::default(); }
    let mut out = TaskDirInfo::default();
    if let Some(raw) = token_after_marker(clean, "prt") {
        if let Ok(number) = raw.parse::<u64>() {
            out.task_code = format!("PRT-{number:03}");
        } else { out.task_code = format!("PRT-{raw}"); }
    }
    if let Some(raw) = token_after_marker(clean, "site").or_else(|| token_after_marker(clean, "siet")) {
        out.site_code = format!("site_{raw}");
    }
    let suffix = clean.rsplit(['_', '-']).next().unwrap_or("");
    let lower_suffix = suffix.to_ascii_lowercase();
    if ["op", "operator", "collector"].iter().any(|p| lower_suffix.starts_with(p)) &&
        lower_suffix[prefix_len(&lower_suffix)..].chars().all(|c| c.is_ascii_digit()) &&
        lower_suffix[prefix_len(&lower_suffix)..].len() > 0 {
        out.operator_suffix = lower_suffix;
    }
    out
}

fn prefix_len(value: &str) -> usize {
    ["operator", "collector", "op"].iter().find(|p| value.starts_with(**p)).map(|p| p.len()).unwrap_or(value.len())
}

pub fn enrich(episode_id: &str, directory: &Path, topics: &[crate::mcap_reader::TopicDuration]) -> Value {
    let mut metadata = inspect(directory);
    let first = topics.iter().map(|t| t.first_frame_ns).filter(|v| *v > 0).min().unwrap_or(0);
    let qc_start = metadata.get("qcStartTimeNs").and_then(Value::as_str).unwrap_or("");
    let operate = parse_operate_time(episode_id, first, 0, qc_start);
    // Go derives task metadata from the parent task directory, while the
    // operation timestamp is derived from the episode directory name.
    let task_dir = directory.parent()
        .and_then(Path::file_name)
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let task = parse_task_dir(&task_dir);
    metadata["operateTime"] = serde_json::to_value(operate).unwrap_or(Value::Null);
    metadata["taskDir"] = serde_json::to_value(task).unwrap_or(Value::Null);
    metadata
}

#[cfg(test)]
mod parsing_tests {
    use super::*;

    #[test]
    fn parses_folder_timestamp_before_mcap_timestamp() {
        let parsed = parse_operate_time("20261203_142530_123_PRT-001", 1_700_000_000_000_000_000, 0, "");
        assert!(parsed.valid);
        assert_eq!(parsed.time_source, "folder_name");
        assert_eq!(parsed.operate_time, "2026-12-03 14:25:30.123");
    }

    #[test]
    fn falls_back_to_mcap_then_qc_record_time() {
        let mcap = parse_operate_time("episode_without_time", 1_700_000_000_000_000_000, 0, "1800000000000000000");
        assert_eq!(mcap.time_source, "mcap_first_frame");
        let qc = parse_operate_time("episode_without_time", 0, 0, "1800000000000000000");
        assert_eq!(qc.time_source, "qc_record");
    }

    #[test]
    fn extracts_task_site_and_operator_suffix() {
        let parsed = parse_task_dir("20261203_PRT544_site_001_room_op02");
        assert_eq!(parsed.task_code, "PRT-544");
        assert_eq!(parsed.site_code, "site_001");
        assert_eq!(parsed.operator_suffix, "op02");
    }

    #[test]
    fn rejects_invalid_folder_dates_and_unrelated_suffixes() {
        let parsed = parse_operate_time("20260230_142530_bad", 0, 0, "");
        assert!(!parsed.valid);
        let task = parse_task_dir("session_PRT-12_site-2_misc");
        assert_eq!(task.operator_suffix, "");
    }

    #[test]
    fn enriches_task_metadata_from_parent_directory() {
        let root = tempfile::tempdir().unwrap();
        let task_dir = root.path().join("PRT-544_site_001_room_op02");
        let episode_dir = task_dir.join("20261203_142530_123");
        fs::create_dir_all(&episode_dir).unwrap();
        let metadata = enrich("20261203_142530_123", &episode_dir, &[]);
        assert_eq!(metadata["taskDir"]["taskCode"], "PRT-544");
        assert_eq!(metadata["taskDir"]["siteCode"], "site_001");
        assert_eq!(metadata["taskDir"]["operatorSuffix"], "op02");
    }
}
