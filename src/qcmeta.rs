use serde_json::{json, Value};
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
    let record_status = record.as_ref()
        .and_then(|v| v.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let (status, source) = if fail {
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
    fn missing_metadata_is_pending_not_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let value = inspect(dir.path());
        assert_eq!(value["qcStatus"], "pending");
        assert_eq!(value["metadataParseError"], "");
    }
}
