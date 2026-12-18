use chrono::{Local, TimeZone, Timelike};
use serde_json::{json, value::RawValue, Value};
use std::{collections::HashMap, fs, path::Path};

fn read_json_with_raw(path: &Path, errors: &mut Vec<String>) -> (Option<Value>, Option<String>) {
    let file_name = path.file_name().unwrap_or_default().to_string_lossy();
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return (None, None),
        Err(error) => {
            errors.push(format!("读取 {file_name} 失败: {error}"));
            return (None, None);
        }
    };
    // Match Go's Lstat-based reader: ordinary directories are treated as absent,
    // while symlinks are read as paths and broken links report a read error.
    if metadata.is_dir() {
        return (None, None);
    }
    let raw = match fs::read_to_string(path) {
        Ok(raw) => raw.trim().to_string(),
        Err(error) => {
            errors.push(format!("读取 {file_name} 失败: {error}"));
            return (None, None);
        }
    };
    match serde_json::from_str::<Value>(&raw) {
        Ok(value) if value.is_object() || value.is_null() => (Some(value), Some(raw)),
        Ok(_) => {
            errors.push(format!("解析 {file_name} 失败: JSON 顶层必须是对象"));
            (None, Some(raw))
        }
        Err(error) => {
            errors.push(format!("解析 {file_name} 失败: {error}"));
            (None, Some(raw))
        }
    }
}

// Go's string-typed fields do not coerce numbers, booleans, arrays, or objects.
fn string_value(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.trim().to_string(),
        Some(Value::Null) | None => String::new(),
        Some(_) => String::new(),
    }
}

// QC timestamps are json.RawMessage in Go and accept either strings or JSON scalars.
fn raw_scalar_string(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.trim().to_string(),
        Some(Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

fn object_string(object: Option<&Value>, key: &str) -> String {
    string_value(object.and_then(|value| value.get(key)))
}

fn account_value(record: Option<&Value>, meta: Option<&Value>, account: &str, field: &str) -> String {
    let first = object_string(record.and_then(|value| value.get(account)), field);
    if first.is_empty() {
        object_string(meta.and_then(|value| value.get(account)), field)
    } else {
        first
    }
}

// Keep the exact raw JSON token like Go's json.RawMessage, including whitespace
// inside arrays and objects. Null and absent fields both become an empty string.
fn raw_json_fields(raw: Option<&str>) -> HashMap<String, String> {
    let Some(raw) = raw else { return HashMap::new(); };
    let Ok(fields) = serde_json::from_str::<HashMap<String, &RawValue>>(raw) else {
        return HashMap::new();
    };
    fields.into_iter()
        .filter_map(|(key, value)| {
            let value = value.get().trim();
            (value != "null").then(|| (key, value.to_string()))
        })
        .collect()
}

fn raw_json_field(fields: &HashMap<String, String>, key: &str) -> String {
    fields.get(key).cloned().unwrap_or_default()
}

fn validate_string_fields(value: &Value, file: &str, fields: &[&str], errors: &mut Vec<String>) {
    for field in fields {
        if let Some(found) = value.get(*field) {
            if !found.is_null() && !found.is_string() {
                errors.push(format!("解析 {file} 失败: 字段 {field} 类型错误，期望字符串"));
            }
        }
    }
}

fn validate_account_field(value: &Value, file: &str, field: &str, errors: &mut Vec<String>) {
    match value.get(field) {
        None | Some(Value::Null) => {}
        Some(account @ Value::Object(_)) => {
            validate_string_fields(account, file, &["id", "username", "supplier"], errors);
        }
        Some(_) => errors.push(format!("解析 {file} 失败: 字段 {field} 类型错误，期望对象")),
    }
}

fn validate_number_field(value: &Value, file: &str, field: &str, errors: &mut Vec<String>) {
    if let Some(found) = value.get(field) {
        if !found.is_null() && found.as_f64().is_none() {
            errors.push(format!("解析 {file} 失败: 字段 {field} 类型错误，期望数字"));
        }
    }
}

fn validate_i64_field(value: &Value, file: &str, field: &str, errors: &mut Vec<String>) {
    if let Some(found) = value.get(field) {
        if !found.is_null() && found.as_i64().is_none() {
            errors.push(format!("解析 {file} 失败: 字段 {field} 类型错误，期望整数"));
        }
    }
}

fn validate_metadata_types(
    record: Option<&Value>,
    meta: Option<&Value>,
    receipt: Option<&Value>,
    errors: &mut Vec<String>,
) {
    if let Some(value) = record {
        validate_string_fields(value, "qc_record.json", &[
            "schema_version", "episode_uuid", "status", "inspection_started_at",
            "inspection_updated_at", "inspection_ended_at", "timing_source",
            "task_id", "source_recording_id",
        ], errors);
        validate_account_field(value, "qc_record.json", "inspector", errors);
        validate_account_field(value, "qc_record.json", "collector", errors);
        validate_number_field(value, "qc_record.json", "collection_duration_seconds", errors);
    }
    if let Some(value) = meta {
        validate_string_fields(value, "meta.json", &[
            "device_sn", "robot-id", "robot_model", "device_kit_id", "software_baseline",
            "sop_version", "task_list_version", "city", "state_province", "country",
            "task-id", "task_name", "task_instruction", "task_variation", "environment-id",
            "scene_name", "operator-id", "source_recording_id",
        ], errors);
        validate_account_field(value, "meta.json", "collector", errors);
    }
    if let Some(value) = receipt {
        validate_string_fields(value, ".qc_upload.json", &[
            "status", "uploadId", "prefix", "completedAt",
        ], errors);
        match value.get("identity") {
            None | Some(Value::Null) => {}
            Some(identity @ Value::Object(_)) => {
                validate_string_fields(identity, ".qc_upload.json", &["finalFile", "recordSha256"], errors);
                validate_i64_field(identity, ".qc_upload.json", "size", errors);
            }
            Some(_) => errors.push("解析 .qc_upload.json 失败: 字段 identity 类型错误，期望对象".into()),
        }
    }
}

fn marker(path: &Path, warnings: &mut Vec<String>) -> bool {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            // Go uses Lstat and treats a symlink itself as a non-regular marker.
            if !metadata.is_file() {
                warnings.push(format!("{} 不是普通文件", path.file_name().unwrap_or_default().to_string_lossy()));
            } else if metadata.len() > 0 {
                warnings.push(format!(
                    "{} 非空({} bytes)",
                    path.file_name().unwrap_or_default().to_string_lossy(),
                    metadata.len()
                ));
            }
            true
        }
        // Go's marker inspection deliberately treats every Lstat error as
        // an absent marker without adding a warning.
        Err(_) => false
    }
}

fn file_exists(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|metadata| !metadata.is_dir())
}

/// Reads the QC markers and metadata files without making them prerequisites for MCAP scanning.
/// Original JSON objects are retained so later statistics features can consume fields without
/// losing fields introduced by newer data collection clients.
pub fn inspect(directory: &Path) -> Value {
    let mut errors = Vec::new();
    let mut warnings = Vec::new();
    let pass = marker(&directory.join(".qc_pass"), &mut warnings);
    let fail = marker(&directory.join(".qc_fail"), &mut warnings);

    // Keep the raw file text even when JSON decoding fails. Go's QC snapshot
    // distinguishes "file exists but malformed" from "file does not exist".
    let (mut record, record_raw) = read_json_with_raw(&directory.join("qc_record.json"), &mut errors);
    let (mut meta, meta_raw) = read_json_with_raw(&directory.join("meta.json"), &mut errors);
    let (mut receipt, receipt_raw) = read_json_with_raw(&directory.join(".qc_upload.json"), &mut errors);

    // Go's caller only consumes a typed metadata struct when json.Unmarshal
    // returns nil. A type error in any known field invalidates that file's
    // structured values, even though encoding/json may have decoded other fields.
    if let Some(value) = record.as_ref() {
        let previous_errors = errors.len();
        validate_string_fields(value, "qc_record.json", &[
            "schema_version", "episode_uuid", "status", "inspection_started_at",
            "inspection_updated_at", "inspection_ended_at", "timing_source",
            "task_id", "source_recording_id",
        ], &mut errors);
        validate_account_field(value, "qc_record.json", "inspector", &mut errors);
        validate_account_field(value, "qc_record.json", "collector", &mut errors);
        validate_number_field(value, "qc_record.json", "collection_duration_seconds", &mut errors);
        if errors.len() != previous_errors { record = None; }
    }
    if let Some(value) = meta.as_ref() {
        let previous_errors = errors.len();
        validate_string_fields(value, "meta.json", &[
            "device_sn", "robot-id", "robot_model", "device_kit_id", "software_baseline",
            "sop_version", "task_list_version", "city", "state_province", "country",
            "task-id", "task_name", "task_instruction", "task_variation", "environment-id",
            "scene_name", "operator-id", "source_recording_id",
        ], &mut errors);
        validate_account_field(value, "meta.json", "collector", &mut errors);
        if errors.len() != previous_errors { meta = None; }
    }
    if let Some(value) = receipt.as_ref() {
        let previous_errors = errors.len();
        validate_string_fields(value, ".qc_upload.json", &[
            "status", "uploadId", "prefix", "completedAt",
        ], &mut errors);
        match value.get("identity") {
            None | Some(Value::Null) => {}
            Some(identity @ Value::Object(_)) => {
                validate_string_fields(identity, ".qc_upload.json", &["finalFile", "recordSha256"], &mut errors);
                validate_i64_field(identity, ".qc_upload.json", "size", &mut errors);
            }
            Some(_) => errors.push("解析 .qc_upload.json 失败: 字段 identity 类型错误，期望对象".into()),
        }
        if errors.len() != previous_errors { receipt = None; }
    }
    let record_fields = raw_json_fields(if record.is_some() { record_raw.as_deref() } else { None });
    let meta_fields = raw_json_fields(if meta.is_some() { meta_raw.as_deref() } else { None });

    let is_in_fail_dir = directory.ancestors().any(|path| {
        path.file_name()
            .is_some_and(|name| name.to_string_lossy().eq_ignore_ascii_case("fail_data"))
    });

    let record_status = object_string(record.as_ref(), "status").to_ascii_lowercase();

    let inspector_id = object_string(record.as_ref().and_then(|v| v.get("inspector")), "id");
    let inspector_username = object_string(record.as_ref().and_then(|v| v.get("inspector")), "username");
    let inspector_supplier = object_string(record.as_ref().and_then(|v| v.get("inspector")), "supplier");

    let collector_id = account_value(record.as_ref(), meta.as_ref(), "collector", "id");
    let collector_username = account_value(record.as_ref(), meta.as_ref(), "collector", "username");
    let collector_supplier = account_value(record.as_ref(), meta.as_ref(), "collector", "supplier");

    let mut task_id = object_string(record.as_ref(), "task_id");
    let meta_task_id = object_string(meta.as_ref(), "task-id");
    if !meta_task_id.is_empty() {
        task_id = meta_task_id.clone();
    }

    let mut source_recording_id = object_string(record.as_ref(), "source_recording_id");
    let meta_source_recording_id = object_string(meta.as_ref(), "source_recording_id");
    if !meta_source_recording_id.is_empty() {
        source_recording_id = meta_source_recording_id.clone();
    }

    // The directory bucket takes precedence over record status. A fail marker
    // remains the stronger source when both fail_data and .qc_fail are present.
    let (status, status_source) = if is_in_fail_dir && fail {
        ("fail", "fail_dir+.qc_fail")
    } else if fail {
        ("fail", ".qc_fail")
    } else if is_in_fail_dir {
        ("fail", "fail_dir")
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

    let upload_status = object_string(receipt.as_ref(), "status");
    let upload_id = object_string(receipt.as_ref(), "uploadId");
    let upload_prefix = object_string(receipt.as_ref(), "prefix");
    let identity = receipt.as_ref().and_then(|value| value.get("identity"));
    let upload_final_size = identity
        .and_then(|value| value.get("size"))
        .and_then(Value::as_i64)
        .unwrap_or(0);

    json!({
        "qcStatus": status,
        "qcStatusSource": status_source,
        "isInFailDir": is_in_fail_dir,
        "hasPassMarker": pass,
        "hasFailMarker": fail,
        "markerWarning": warnings.join("; "),
        "hasQcRecord": record_raw.is_some(),
        "hasMetaJson": meta_raw.is_some(),
        "hasMetaBeforeQc": file_exists(&directory.join("meta.before-qc.json")),
        "hasMetadataYaml": file_exists(&directory.join("metadata.yaml")),
        "hasUploadReceipt": receipt_raw.is_some(),
        "uploaded": upload_status == "complete" && !upload_id.is_empty() && !upload_prefix.is_empty(),

        "inspectorId": inspector_id,
        "inspectorUsername": inspector_username,
        "inspectorSupplier": inspector_supplier,
        "collectorId": collector_id,
        "collectorUsername": collector_username,
        "collectorSupplier": collector_supplier,

        "inspectionStartedAt": object_string(record.as_ref(), "inspection_started_at"),
        "inspectionUpdatedAt": object_string(record.as_ref(), "inspection_updated_at"),
        "inspectionEndedAt": object_string(record.as_ref(), "inspection_ended_at"),
        "qcStartTimeUnix": raw_scalar_string(record.as_ref().and_then(|v| v.get("start_time_unix"))),
        "qcEndTimeUnix": raw_scalar_string(record.as_ref().and_then(|v| v.get("end_time_unix"))),
        "qcStartTimeNs": raw_scalar_string(record.as_ref().and_then(|v| v.get("start_time_ns"))),
        "qcEndTimeNs": raw_scalar_string(record.as_ref().and_then(|v| v.get("end_time_ns"))),
        "qcDurationSeconds": record.as_ref()
            .and_then(|v| v.get("collection_duration_seconds"))
            .and_then(Value::as_f64)
            .unwrap_or(0.0),
        "qcTimingSource": object_string(record.as_ref(), "timing_source"),
        "qcIncompleteFieldsJson": raw_json_field(&record_fields, "incomplete_fields"),
        "qcSelectedItemsJson": raw_json_field(&record_fields, "selected_items"),
        "qcRecordRaw": record_raw.unwrap_or_default(),

        "taskId": task_id,
        "metaTaskId": meta_task_id,
        "taskName": object_string(meta.as_ref(), "task_name"),
        "taskInstruction": object_string(meta.as_ref(), "task_instruction"),
        "taskVariation": object_string(meta.as_ref(), "task_variation"),
        "environmentId": object_string(meta.as_ref(), "environment-id"),
        "sceneName": object_string(meta.as_ref(), "scene_name"),
        "metaOperatorId": object_string(meta.as_ref(), "operator-id"),
        "sourceRecordingId": source_recording_id,

        "deviceSn": object_string(meta.as_ref(), "device_sn"),
        "robotId": object_string(meta.as_ref(), "robot-id"),
        "robotModel": object_string(meta.as_ref(), "robot_model"),
        "deviceKitId": object_string(meta.as_ref(), "device_kit_id"),
        "softwareBaseline": object_string(meta.as_ref(), "software_baseline"),
        "sopVersion": object_string(meta.as_ref(), "sop_version"),
        "taskListVersion": object_string(meta.as_ref(), "task_list_version"),
        "city": object_string(meta.as_ref(), "city"),
        "stateProvince": object_string(meta.as_ref(), "state_province"),
        "country": object_string(meta.as_ref(), "country"),
        "collectionItemsJson": raw_json_field(&meta_fields, "collection_items"),
        "versionsJson": raw_json_field(&meta_fields, "versions"),
        "metaJsonRaw": meta_raw.unwrap_or_default(),

        "uploadStatus": upload_status,
        "uploadId": upload_id,
        "uploadPrefix": upload_prefix,
        "uploadCompletedAt": object_string(receipt.as_ref(), "completedAt"),
        "uploadFinalFile": object_string(identity, "finalFile"),
        "uploadFinalSize": upload_final_size,
        "uploadRecordSha256": object_string(identity, "recordSha256"),
        "uploadReceiptRaw": receipt_raw.unwrap_or_default(),

        // Keep the original nested objects for callers that already use them.
        "collector": record.as_ref().and_then(|v| v.get("collector"))
            .or_else(|| meta.as_ref().and_then(|v| v.get("collector")))
            .cloned().unwrap_or(Value::Null),
        "inspector": record.as_ref().and_then(|v| v.get("inspector"))
            .cloned().unwrap_or(Value::Null),
        "meta": meta.unwrap_or(Value::Null),
        "qcRecord": record.unwrap_or(Value::Null),
        "uploadReceipt": receipt.unwrap_or(Value::Null),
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
    fn rejects_partial_fields_when_known_json_types_are_invalid() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("qc_record.json"),
            r#"{"status":"pass","inspector":42}"#,
        ).unwrap();
        fs::write(
            dir.path().join("meta.json"),
            r#"{"task-id":"meta-task","collector":{"username":"worker"}}"#,
        ).unwrap();
        fs::write(
            dir.path().join(".qc_upload.json"),
            r#"{"status":"complete","uploadId":"u1","prefix":"p1","identity":{"size":"123"}}"#,
        ).unwrap();

        let value = inspect(dir.path());
        assert_eq!(value["qcStatus"], "pending");
        assert_eq!(value["taskId"], "meta-task");
        assert_eq!(value["inspectorId"], "");
        assert_eq!(value["collectorUsername"], "worker");
        assert_eq!(value["uploaded"], false);
        assert_eq!(value["hasQcRecord"], true);
        assert_eq!(value["hasMetaJson"], true);
        assert_eq!(value["hasUploadReceipt"], true);
        assert_eq!(value["qcRecord"], Value::Null);
        assert_eq!(value["uploadReceipt"], Value::Null);
        assert!(value["metadataParseError"].as_str().unwrap().contains("字段 inspector 类型错误"));
        assert!(value["metadataParseError"].as_str().unwrap().contains("字段 size 类型错误"));
    }

    #[test]
    fn parses_complete_go_qc_metadata_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("qc_record.json"),
            r#"{
                "status":"pass",
                "inspection_started_at":"2026-12-15T09:00:00Z",
                "inspection_updated_at":"2026-12-15T09:01:00Z",
                "inspection_ended_at":"2026-12-15T09:02:00Z",
                "start_time_unix":1760000000,
                "end_time_unix":"1760000060",
                "start_time_ns":1760000000000000000,
                "end_time_ns":"1760000060000000000",
                "collection_duration_seconds":60.5,
                "timing_source":"statistics",
                "incomplete_fields":["field_a","field_b"],
                "selected_items":[{"id":"item-1"}],
                "task_id":"PRT-001",
                "source_recording_id":"record-from-qc",
                "inspector":{"id":"ins-1","username":"inspector-a","supplier":"supplier-qc"},
                "collector":{"id":"col-1","username":"collector-a","supplier":"supplier-col"}
            }"#,
        ).unwrap();
        fs::write(
            dir.path().join("meta.json"),
            r#"{
                "device_sn":"SN-001","robot-id":"robot-1","robot_model":"model-x",
                "device_kit_id":"kit-1","software_baseline":"baseline-1","sop_version":"sop-2",
                "task_list_version":"tasks-3","city":"Shanghai","state_province":"Shanghai",
                "country":"China","task-id":"PRT-002","task_name":"pick-and-place",
                "task_instruction":"move item","task_variation":"variant-a","environment-id":"env-1",
                "scene_name":"living-room","operator-id":"op-meta","source_recording_id":"record-from-meta",
                "collector":{"id":"col-meta","username":"collector-meta","supplier":"supplier-meta"},
                "collection_items":[{"name":"cup"}],"versions":{"app":"1.2"}
            }"#,
        ).unwrap();
        fs::write(
            dir.path().join(".qc_upload.json"),
            r#"{
                "status":"complete","uploadId":"upload-1","prefix":"oss/prefix",
                "completedAt":"2026-12-15T09:03:00Z",
                "identity":{"finalFile":"main.FIN.mcap","size":12345,"recordSha256":"abc123"}
            }"#,
        ).unwrap();
        fs::write(dir.path().join("meta.before-qc.json"), "{}").unwrap();
        fs::write(dir.path().join("metadata.yaml"), "key: value").unwrap();

        let value = inspect(dir.path());
        assert_eq!(value["qcStatus"], "pass");
        assert_eq!(value["qcStatusSource"], "qc_record");
        assert_eq!(value["inspectorId"], "ins-1");
        assert_eq!(value["inspectorUsername"], "inspector-a");
        assert_eq!(value["inspectorSupplier"], "supplier-qc");
        assert_eq!(value["collectorId"], "col-1");
        assert_eq!(value["collectorUsername"], "collector-a");
        assert_eq!(value["collectorSupplier"], "supplier-col");
        assert_eq!(value["inspectionStartedAt"], "2026-12-15T09:00:00Z");
        assert_eq!(value["inspectionUpdatedAt"], "2026-12-15T09:01:00Z");
        assert_eq!(value["inspectionEndedAt"], "2026-12-15T09:02:00Z");
        assert_eq!(value["qcStartTimeUnix"], "1760000000");
        assert_eq!(value["qcEndTimeUnix"], "1760000060");
        assert_eq!(value["qcStartTimeNs"], "1760000000000000000");
        assert_eq!(value["qcEndTimeNs"], "1760000060000000000");
        assert_eq!(value["qcDurationSeconds"], 60.5);
        assert_eq!(value["qcTimingSource"], "statistics");
        assert_eq!(value["qcIncompleteFieldsJson"], r#"["field_a","field_b"]"#);
        assert_eq!(value["qcSelectedItemsJson"], r#"[{"id":"item-1"}]"#);
        assert_eq!(value["taskId"], "PRT-002");
        assert_eq!(value["taskName"], "pick-and-place");
        assert_eq!(value["taskInstruction"], "move item");
        assert_eq!(value["taskVariation"], "variant-a");
        assert_eq!(value["environmentId"], "env-1");
        assert_eq!(value["sceneName"], "living-room");
        assert_eq!(value["metaOperatorId"], "op-meta");
        assert_eq!(value["sourceRecordingId"], "record-from-meta");
        assert_eq!(value["deviceSn"], "SN-001");
        assert_eq!(value["robotId"], "robot-1");
        assert_eq!(value["robotModel"], "model-x");
        assert_eq!(value["deviceKitId"], "kit-1");
        assert_eq!(value["softwareBaseline"], "baseline-1");
        assert_eq!(value["sopVersion"], "sop-2");
        assert_eq!(value["taskListVersion"], "tasks-3");
        assert_eq!(value["city"], "Shanghai");
        assert_eq!(value["stateProvince"], "Shanghai");
        assert_eq!(value["country"], "China");
        assert_eq!(value["collectionItemsJson"], r#"[{"name":"cup"}]"#);
        assert_eq!(value["versionsJson"], r#"{"app":"1.2"}"#);
        assert_eq!(value["hasMetaBeforeQc"], true);
        assert_eq!(value["hasMetadataYaml"], true);
        assert_eq!(value["uploaded"], true);
        assert_eq!(value["uploadStatus"], "complete");
        assert_eq!(value["uploadId"], "upload-1");
        assert_eq!(value["uploadPrefix"], "oss/prefix");
        assert_eq!(value["uploadCompletedAt"], "2026-12-15T09:03:00Z");
        assert_eq!(value["uploadFinalFile"], "main.FIN.mcap");
        assert_eq!(value["uploadFinalSize"], 12345);
        assert_eq!(value["uploadRecordSha256"], "abc123");
        assert!(value["qcRecordRaw"].as_str().unwrap().contains("inspection_started_at"));
        assert!(value["metaJsonRaw"].as_str().unwrap().contains("device_sn"));
        assert!(value["uploadReceiptRaw"].as_str().unwrap().contains("uploadId"));
        assert_eq!(value["metadataParseError"], "");
    }

    #[test]
    fn malformed_json_still_reports_file_presence_and_raw_content() {
        let dir = tempfile::tempdir().unwrap();
        let raw = r#"{"status":"pass""#;
        fs::write(dir.path().join("qc_record.json"), raw).unwrap();
        fs::write(dir.path().join("meta.json"), "{bad json").unwrap();
        fs::write(dir.path().join(".qc_upload.json"), "{bad receipt").unwrap();

        let value = inspect(dir.path());
        assert_eq!(value["hasQcRecord"], true);
        assert_eq!(value["hasMetaJson"], true);
        assert_eq!(value["hasUploadReceipt"], true);
        assert_eq!(value["qcRecordRaw"], raw);
        assert_eq!(value["metaJsonRaw"], "{bad json");
        assert_eq!(value["uploadReceiptRaw"], "{bad receipt");
        let errors = value["metadataParseError"].as_str().unwrap();
        assert!(errors.contains("qc_record.json"));
        assert!(errors.contains("meta.json"));
        assert!(errors.contains(".qc_upload.json"));
    }

    #[test]
    fn raw_json_fields_preserve_internal_whitespace_and_string_fields_remain_typed() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("qc_record.json"),
            r#"{ "status": 7, "task_id": 42, "start_time_ns": 1760000000000000000, "inspector": { "username": false }, "incomplete_fields": [ "field_a", { "field_b" : 2 } ], "selected_items": { "items" : [ 1, 2 ] } }"#,
        ).unwrap();
        fs::write(
            dir.path().join("meta.json"),
            r#"{ "device_sn": 9, "task_name": true, "task-id": null, "collection_items": [ "cup", { "count" : 2 } ], "versions": { "app" : [ 1, 2 ] } }"#,
        ).unwrap();

        let value = inspect(dir.path());
        assert_eq!(value["qcStatus"], "pending");
        assert_eq!(value["taskId"], "");
        assert_eq!(value["inspectorUsername"], "");
        assert_eq!(value["qcStartTimeNs"], "1760000000000000000");
        assert_eq!(value["qcIncompleteFieldsJson"], r#"[ "field_a", { "field_b" : 2 } ]"#);
        assert_eq!(value["qcSelectedItemsJson"], r#"{ "items" : [ 1, 2 ] }"#);
        assert_eq!(value["deviceSn"], "");
        assert_eq!(value["taskName"], "");
        assert_eq!(value["collectionItemsJson"], r#"[ "cup", { "count" : 2 } ]"#);
        assert_eq!(value["versionsJson"], r#"{ "app" : [ 1, 2 ] }"#);
        let errors = value["metadataParseError"].as_str().unwrap();
        assert!(errors.contains("qc_record.json"));
        assert!(errors.contains("字段 status"));
        assert!(errors.contains("meta.json"));
        assert!(errors.contains("字段 device_sn"));
    }

    #[test]
    fn non_object_json_roots_are_reported_like_go_struct_unmarshal() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("qc_record.json"), r#"["pass"]"#).unwrap();
        fs::write(dir.path().join(".qc_upload.json"), "true").unwrap();
        let value = inspect(dir.path());
        assert_eq!(value["hasQcRecord"], true);
        assert_eq!(value["hasUploadReceipt"], true);
        assert_eq!(value["qcStatus"], "pending");
        let errors = value["metadataParseError"].as_str().unwrap();
        assert!(errors.contains("qc_record.json"));
        assert!(errors.contains(".qc_upload.json"));
    }

    #[test]
    fn nonempty_marker_warning_includes_byte_count_like_go() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(".qc_fail"), b"abc").unwrap();
        let value = inspect(dir.path());
        assert_eq!(value["hasFailMarker"], true);
        assert_eq!(value["qcStatus"], "fail");
        assert!(value["markerWarning"].as_str().unwrap().contains(".qc_fail 非空(3 bytes)"));
    }

    #[cfg(unix)]
    #[test]
    fn marker_and_metadata_presence_follow_go_lstat_semantics() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("marker-target");
        fs::write(&target, "").unwrap();
        symlink(&target, dir.path().join(".qc_pass")).unwrap();

        let target_dir = dir.path().join("metadata-target-dir");
        fs::create_dir(&target_dir).unwrap();
        symlink(&target_dir, dir.path().join("meta.before-qc.json")).unwrap();

        let broken_target = dir.path().join("does-not-exist");
        symlink(&broken_target, dir.path().join("metadata.yaml")).unwrap();

        let value = inspect(dir.path());
        assert_eq!(value["qcStatus"], "pass");
        assert_eq!(value["hasPassMarker"], true);
        assert!(value["markerWarning"].as_str().unwrap().contains(".qc_pass 不是普通文件"));
        assert_eq!(value["hasMetaBeforeQc"], true);
        assert_eq!(value["hasMetadataYaml"], true);
    }

    #[cfg(unix)]
    #[test]
    fn broken_metadata_symlink_is_reported_as_read_error() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        symlink(dir.path().join("missing-target"), dir.path().join("qc_record.json")).unwrap();

        let value = inspect(dir.path());
        assert_eq!(value["hasQcRecord"], false);
        assert!(value["metadataParseError"].as_str().unwrap().contains("读取 qc_record.json 失败"));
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
    let bytes = id.as_bytes();

    // Go's episode timestamp regexp requires an underscore or end-of-string
    // immediately after HHMMSS. The optional millisecond group is accepted
    // only when exactly three digits are followed by an underscore or EOL.
    if bytes.len() >= 15
        && bytes.get(8) == Some(&b'_')
        && (bytes.len() == 15 || bytes.get(15) == Some(&b'_'))
        && bytes[..8].iter().all(u8::is_ascii_digit)
        && bytes[9..15].iter().all(u8::is_ascii_digit)
    {
        let parse = |start: usize, end: usize| id.get(start..end)?.parse::<u32>().ok();
        if let (Some(year), Some(month), Some(day), Some(hour), Some(minute), Some(second)) = (
            parse(0, 4), parse(4, 6), parse(6, 8),
            parse(9, 11), parse(11, 13), parse(13, 15),
        ) {
            let mut millis = 0u32;
            if bytes.get(15) == Some(&b'_')
                && bytes.len() >= 19
                && bytes[16..19].iter().all(u8::is_ascii_digit)
                && (bytes.len() == 19 || bytes.get(19) == Some(&b'_'))
            {
                millis = parse(16, 19).unwrap_or(0);
            }
            if (1..=12).contains(&month)
                && (1..=31).contains(&day)
                && hour <= 23
                && minute <= 59
                && second <= 59
            {
                if let Some(dt) = Local.with_ymd_and_hms(year as i32, month, day, hour, minute, second).single() {
                    let dt = dt + chrono::Duration::milliseconds(millis as i64);
                    if let Some(ns) = dt.timestamp_nanos_opt() {
                        return parsed_time(ns, "folder_name");
                    }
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
        if ns > 0 {
            return parsed_time(ns, "qc_record");
        }
    }
    ParsedOperateTime { time_source: "unknown".into(), ..Default::default() }
}

#[derive(Clone, Copy)]
enum NumericBoundary {
    NonDigit,
    NonAlphaNumeric,
}

fn token_after_marker(value: &str, markers: &[&str], boundary: NumericBoundary) -> Option<String> {
    let bytes = value.as_bytes();
    for start in 0..bytes.len() {
        if start > 0 && bytes[start - 1].is_ascii_alphanumeric() {
            continue;
        }
        for marker in markers {
            let marker_bytes = marker.as_bytes();
            let marker_end = start.checked_add(marker_bytes.len())?;
            let candidate = bytes.get(start..marker_end)?;
            if !candidate.eq_ignore_ascii_case(marker_bytes) {
                continue;
            }
            let mut digits_start = marker_end;
            while bytes.get(digits_start).is_some_and(|byte| matches!(byte, b'_' | b'-')) {
                digits_start += 1;
            }
            let mut end = digits_start;
            while bytes.get(end).is_some_and(u8::is_ascii_digit) {
                end += 1;
            }
            if end == digits_start {
                continue;
            }
            let valid_end = match boundary {
                NumericBoundary::NonDigit => bytes.get(end).is_none_or(|byte| !byte.is_ascii_digit()),
                NumericBoundary::NonAlphaNumeric => bytes.get(end).is_none_or(|byte| !byte.is_ascii_alphanumeric()),
            };
            if valid_end {
                return value.get(digits_start..end).map(str::to_string);
            }
        }
    }
    None
}

pub fn parse_task_dir(task_dir: &str) -> TaskDirInfo {
    let clean = task_dir.trim();
    if clean.is_empty() {
        return TaskDirInfo::default();
    }
    let mut out = TaskDirInfo::default();

    if let Some(raw) = token_after_marker(clean, &["prt"], NumericBoundary::NonDigit) {
        if let Ok(number) = raw.parse::<u64>() {
            out.task_code = format!("PRT-{number:03}");
        } else {
            out.task_code = format!("PRT-{raw}");
        }
    }
    if let Some(raw) = token_after_marker(clean, &["site", "siet"], NumericBoundary::NonAlphaNumeric) {
        out.site_code = format!("site_{raw}");
    }
    out.operator_suffix = trailing_operator_suffix(clean);
    out
}

fn trailing_operator_suffix(value: &str) -> String {
    let bytes = value.as_bytes();
    for start in 0..bytes.len() {
        if start > 0 && !matches!(bytes[start - 1], b'_' | b'-') {
            continue;
        }
        for marker in ["operator", "collector", "op"] {
            let marker_bytes = marker.as_bytes();
            let Some(end_marker) = start.checked_add(marker_bytes.len()) else { continue; };
            if !bytes.get(start..end_marker).is_some_and(|candidate| candidate.eq_ignore_ascii_case(marker_bytes)) {
                continue;
            }
            let mut digits_start = end_marker;
            while bytes.get(digits_start).is_some_and(|byte| matches!(byte, b'_' | b'-')) {
                digits_start += 1;
            }
            let mut end = digits_start;
            while bytes.get(end).is_some_and(u8::is_ascii_digit) {
                end += 1;
            }
            if end > digits_start && end == bytes.len() {
                return value[start..].to_ascii_lowercase();
            }
        }
    }
    String::new()
}

pub fn enrich(
    episode_id: &str,
    directory: &Path,
    topics: &[crate::mcap_reader::TopicDuration],
    global_start_ns: u64,
) -> Value {
    let mut metadata = inspect(directory);

    // Match Go's pickDefaultTopic() before deriving operation time. Using the
    // minimum first-frame time across every camera can shift a recording to a
    // different operation date when secondary cameras start earlier.
    let primary = topics.iter()
        .find(|topic| {
            let lower = topic.topic.to_ascii_lowercase();
            lower.contains("/cam_head_f/") && lower.contains("/video")
        })
        .or_else(|| topics.iter().find(|topic| topic.topic.to_ascii_lowercase().contains("/video")))
        .or_else(|| topics.iter().find(|topic| topic.topic.to_ascii_lowercase().contains("video")))
        .or_else(|| topics.first());
    let primary_first_frame_ns = primary.map(|topic| topic.first_frame_ns).unwrap_or(0);
    let qc_start = metadata.get("qcStartTimeNs").and_then(Value::as_str).unwrap_or("");
    let operate = parse_operate_time(episode_id, primary_first_frame_ns, global_start_ns, qc_start);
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
    fn folder_timestamp_boundaries_match_go_regex() {
        let mcap_fallback = 1_700_000_000_000_000_000_u64;
        let valid_ms = parse_operate_time("20261203_142530_123_episode", 0, 0, "");
        assert_eq!(valid_ms.time_source, "folder_name");
        assert_eq!(valid_ms.operate_time, "2026-12-03 14:25:30.123");

        let too_many_ms_digits = parse_operate_time("20261203_142530_1234_episode", 0, 0, "");
        assert_eq!(too_many_ms_digits.time_source, "folder_name");
        assert_eq!(too_many_ms_digits.operate_time, "2026-12-03 14:25:30.000");

        let invalid_suffix_boundary = parse_operate_time("20261203_142530x", mcap_fallback, 0, "");
        assert_eq!(invalid_suffix_boundary.time_source, "mcap_first_frame");
        assert!(!invalid_suffix_boundary.operate_time.is_empty());

        let invalid_date = parse_operate_time("20260230_142530_123", mcap_fallback, 0, "");
        assert_eq!(invalid_date.time_source, "mcap_first_frame");
    }

    #[test]
    fn task_directory_tokens_match_go_regex_boundaries_and_suffixes() {
        let parsed = parse_task_dir("PRT_544_site-001_operator_02");
        assert_eq!(parsed.task_code, "PRT-544");
        assert_eq!(parsed.site_code, "site_001");
        assert_eq!(parsed.operator_suffix, "operator_02");

        let embedded = parse_task_dir("XPRT-544_mysite_001_xop02");
        assert_eq!(embedded.task_code, "");
        assert_eq!(embedded.site_code, "");
        assert_eq!(embedded.operator_suffix, "");

        let separated = parse_task_dir("foo_PRT544x_site001-collector-02");
        assert_eq!(separated.task_code, "PRT-544");
        assert_eq!(separated.site_code, "site_001");
        assert_eq!(separated.operator_suffix, "collector-02");
    }

    #[test]
    fn rejects_invalid_folder_dates_and_unrelated_suffixes() {
        let parsed = parse_operate_time("20260230_142530_bad", 0, 0, "");
        assert!(!parsed.valid);
        let task = parse_task_dir("session_PRT-12_site-2_misc");
        assert_eq!(task.operator_suffix, "");
    }

    #[test]
    fn enrich_uses_go_primary_topic_first_frame_then_global_start() {
        let root = tempfile::tempdir().unwrap();
        let task_dir = root.path().join("task_op01");
        let episode_dir = task_dir.join("episode_without_timestamp");
        fs::create_dir_all(&episode_dir).unwrap();
        let topics = vec![
            crate::mcap_reader::TopicDuration {
                channel_id: 1,
                topic: "/cam_arm_l/color/video".into(),
                schema_name: "foxglove.CompressedVideo".into(),
                first_frame_ns: 1_600_000_000_000_000_000,
                end_frame_ns: 1_610_000_000_000_000_000,
                duration_ns: 10_000_000_000,
                frame_count: 100,
            },
            crate::mcap_reader::TopicDuration {
                channel_id: 2,
                topic: "/cam_head_f/stereo/video".into(),
                schema_name: "foxglove.CompressedVideo".into(),
                first_frame_ns: 1_700_000_000_000_000_000,
                end_frame_ns: 1_710_000_000_000_000_000,
                duration_ns: 10_000_000_000,
                frame_count: 100,
            },
        ];

        let metadata = enrich("episode_without_timestamp", &episode_dir, &topics, 1_500_000_000_000_000_000);
        assert_eq!(metadata["operateTime"]["timeSource"], "mcap_first_frame");
        assert_eq!(metadata["operateTime"]["operateUnixNs"], 1_700_000_000_000_000_000_i64);

        let fallback = enrich("episode_without_timestamp", &episode_dir, &[], 1_500_000_000_000_000_000);
        assert_eq!(fallback["operateTime"]["timeSource"], "mcap_global_start");
        assert_eq!(fallback["operateTime"]["operateUnixNs"], 1_500_000_000_000_000_000_i64);
    }

    #[test]
    fn enriches_task_metadata_from_parent_directory() {
        let root = tempfile::tempdir().unwrap();
        let task_dir = root.path().join("PRT-544_site_001_room_op02");
        let episode_dir = task_dir.join("20261203_142530_123");
        fs::create_dir_all(&episode_dir).unwrap();
        let metadata = enrich("20261203_142530_123", &episode_dir, &[], 0);
        assert_eq!(metadata["taskDir"]["taskCode"], "PRT-544");
        assert_eq!(metadata["taskDir"]["siteCode"], "site_001");
        assert_eq!(metadata["taskDir"]["operatorSuffix"], "op02");
    }
}
