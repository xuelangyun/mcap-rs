use anyhow::{bail, Context, Result};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::UNIX_EPOCH,
};


const FAIL_MARKER: &str = ".qc_fail";
const PASS_MARKER: &str = ".qc_pass";
const QC_RECORD: &str = "qc_record.json";

const TIMING_CACHE_CAPACITY: usize = 2048;
type TimingCacheValue = (u64, u128, Option<crate::mcap_timing::RecordingTiming>);
static TIMING_CACHE: OnceLock<Mutex<BTreeMap<PathBuf, TimingCacheValue>>> = OnceLock::new();

fn cached_timing(
    path: &Path,
    metadata: &fs::Metadata,
) -> Option<crate::mcap_timing::RecordingTiming> {
    let modified_ns = metadata
        .modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_nanos();
    let key = path.to_path_buf();
    let cache = TIMING_CACHE.get_or_init(|| Mutex::new(BTreeMap::new()));
    if let Ok(entries) = cache.lock() {
        if let Some((size, cached_mtime, timing)) = entries.get(&key) {
            if *size == metadata.len() && *cached_mtime == modified_ns {
                return *timing;
            }
        }
    }

    let timing = crate::mcap_timing::read_recording_timing(path).ok();
    if let Ok(mut entries) = cache.lock() {
        if entries.len() >= TIMING_CACHE_CAPACITY {
            entries.clear();
        }
        entries.insert(key, (metadata.len(), modified_ns, timing));
    }
    timing
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EpisodeRow {
    pub id: String,
    pub root: String,
    pub task: String,
    pub uuid: String,
    pub relative_directory: String,
    pub directory: String,
    pub file_name: String,
    pub relative_file: String,
    pub file: String,
    pub size: u64,
    pub mtime_ms: f64,
    pub status: String,
    pub uploaded: bool,
    pub duration_seconds: f64,
    pub start_time_unix: String,
    pub end_time_unix: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadDirectorySummary {
    pub path: String,
    pub name: String,
    pub error: String,
    pub count: usize,
    pub duplicates: usize,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LibrarySnapshot {
    pub root: String,
    pub fail_root: String,
    pub directories: Vec<UploadDirectorySummary>,
    pub warnings: Vec<String>,
    pub episodes: Vec<EpisodeRow>,
}

fn format_unix_ns(ns: u64) -> String {
    format!("{}.{:09}", ns / 1_000_000_000, ns % 1_000_000_000)
}

fn ignored_dir(name: &str) -> bool {
    name.starts_with('.') || name.eq_ignore_ascii_case("yujian")
}

fn resolve_root(raw: &Path) -> Result<PathBuf> {
    let clean = raw.canonicalize().context("访问采集数据目录失败")?;
    if !clean.is_dir() {
        bail!("请选择有效的采集数据根目录");
    }
    if clean.file_name().and_then(|v| v.to_str()).is_some_and(|v| v.eq_ignore_ascii_case("fail_data")) {
        bail!("请选择原始数据根目录，fail_data 是不合格归档目录");
    }
    let data_original = clean.join("data_original");
    if data_original.is_dir() {
        return data_original.canonicalize().context("解析 data_original 目录失败");
    }
    Ok(clean)
}

fn enumerate_finals(directory: &Path, output: &mut Vec<PathBuf>) -> Result<()> {
    let mut entries = fs::read_dir(directory)
        .with_context(|| format!("读取目录失败: {}", directory.display()))?
        .collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let name = entry.file_name().to_string_lossy().into_owned();
        if ignored_dir(&name) {
            continue;
        }
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path)?;
        if metadata.file_type().is_symlink() {
            continue;
        }
        if metadata.is_dir() {
            enumerate_finals(&path, output)?;
        } else if metadata.is_file() && name.to_ascii_lowercase().ends_with("fin.mcap") {
            output.push(path);
        }
    }
    Ok(())
}

fn marker_status(directory: &Path) -> Result<String> {
    for (name, status) in [(FAIL_MARKER, "fail"), (PASS_MARKER, "pass")] {
        let path = directory.join(name);
        match fs::symlink_metadata(&path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_file() {
                    bail!("质检标记 {name} 不是普通文件");
                }
                if meta.len() != 0 {
                    bail!("质检标记 {name} 必须为空文件，请检查数据目录");
                }
                return Ok(status.to_owned());
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }

    let record = directory.join(QC_RECORD);
    match fs::symlink_metadata(&record) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                bail!("qc_record.json 不是普通文件");
            }
            let value: serde_json::Value =
                serde_json::from_slice(&fs::read(record)?).context("解析 qc_record.json 失败")?;
            let status = match value.get("status").and_then(serde_json::Value::as_str) {
                Some("pass" | "fail" | "pending") => value["status"].as_str().unwrap(),
                _ => "pending",
            };
            if status == "pass" || status == "fail" {
                let marker = directory.join(if status == "pass" { PASS_MARKER } else { FAIL_MARKER });
                let other = directory.join(if status == "pass" { FAIL_MARKER } else { PASS_MARKER });
                match fs::OpenOptions::new().write(true).create_new(true).open(&marker) {
                    Ok(file) => file.sync_all().context("持久化质检标记失败")?,
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {},
                    Err(error) => return Err(error.into()),
                }
                match fs::remove_file(other) {
                    Ok(()) => {},
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
                    Err(error) => return Err(error.into()),
                }
            }
            Ok(status.to_owned())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok("pending".to_owned()),
        Err(error) => Err(error.into()),
    }
}

fn build_row(
    root: &Path,
    task: &str,
    uuid: &str,
    directory: &Path,
    files: &[PathBuf],
    archived: bool,
) -> Result<EpisodeRow> {
    let mut sorted = files.to_vec();
    sorted.sort();
    let file = sorted.first().context("缺少 FIN.mcap 文件")?;
    let metadata = fs::metadata(file)?;
    let modified_ns = metadata
        .modified()?
        .duration_since(UNIX_EPOCH)
        .context("文件修改时间早于 Unix epoch")?
        .as_nanos();
    let timing = cached_timing(file, &metadata);
    let relative_directory = if archived {
        format!("{task}/{uuid}")
    } else {
        directory.strip_prefix(root)?.to_string_lossy().replace('\\', "/")
    };
    let relative_file = if archived {
        file.strip_prefix(root.parent().unwrap_or(root))
            .unwrap_or(file)
            .to_string_lossy()
            .replace('\\', "/")
    } else {
        file.strip_prefix(root)?.to_string_lossy().replace('\\', "/")
    };
    let (status, mut error) = if archived {
        ("fail".to_owned(), String::new())
    } else {
        match marker_status(directory) {
            Ok(status) => (status, String::new()),
            Err(cause) => (
                "pending".to_owned(),
                format!("质检标记读取失败：{cause}"),
            ),
        }
    };
    // Go 端只把“合格且回执有效”的条目标记为已上传；归档/待质检条目不能显示已上传。
    let uploaded = !archived
        && status == "pass"
        && crate::uploader::read_upload_receipt(directory, file)
            .ok()
            .flatten()
            .is_some();
    if sorted.len() != 1 {
        error = if archived {
            "归档目录有多个 FIN.mcap。".to_owned()
        } else {
            format!("此 UUID 目录内有 {} 个 FIN.mcap，请先整理为唯一文件。", sorted.len())
        };
    }
    Ok(EpisodeRow {
        id: format!("{task}/{uuid}"),
        root: root.to_string_lossy().into_owned(),
        task: task.to_owned(),
        uuid: uuid.to_owned(),
        relative_directory,
        directory: directory.to_string_lossy().into_owned(),
        file_name: file.file_name().unwrap_or_default().to_string_lossy().into_owned(),
        relative_file,
        file: file.to_string_lossy().into_owned(),
        size: metadata.len(),
        mtime_ms: modified_ns as f64 / 1_000_000.0,
        status,
        uploaded,
        duration_seconds: timing.as_ref().map_or(0.0, |v| (v.end_ns - v.start_ns) as f64 / 1e9),
        start_time_unix: timing.as_ref().map_or_else(String::new, |v| format_unix_ns(v.start_ns)),
        end_time_unix: timing.as_ref().map_or_else(String::new, |v| format_unix_ns(v.end_ns)),
        error,
    })
}

pub fn scan_upload_library(raw_root: &Path) -> Result<LibrarySnapshot> {
    let root = resolve_root(raw_root)?;
    let fail_root = root.parent().unwrap_or(&root).join("fail_data");
    let mut episodes = BTreeMap::<String, EpisodeRow>::new();
    let mut warnings = Vec::new();

    let mut tasks = fs::read_dir(&root)?.collect::<std::io::Result<Vec<_>>>()?;
    tasks.sort_by_key(|entry| entry.file_name());
    for task_entry in tasks {
        let task = task_entry.file_name().to_string_lossy().into_owned();
        if ignored_dir(&task) {
            continue;
        }
        let task_dir = task_entry.path();
        let task_meta = fs::symlink_metadata(&task_dir)?;
        if task_meta.file_type().is_symlink() || !task_meta.is_dir() {
            continue;
        }
        let mut finals = Vec::new();
        if let Err(error) = enumerate_finals(&task_dir, &mut finals) {
            warnings.push(format!("扫描任务目录 {task} 失败: {error}"));
            continue;
        }
        let mut grouped = BTreeMap::<String, Vec<PathBuf>>::new();
        for file in finals {
            let relative = match file.strip_prefix(&task_dir) {
                Ok(value) => value,
                Err(_) => continue,
            };
            let mut components = relative.components();
            let Some(first) = components.next() else { continue };
            if components.next().is_none() {
                warnings.push(format!("{task} 下的 {} 未位于 UUID 子目录，已跳过。", file.file_name().unwrap_or_default().to_string_lossy()));
                continue;
            }
            let uuid = first.as_os_str().to_string_lossy().into_owned();
            grouped.entry(uuid).or_default().push(file);
        }
        for (uuid, files) in grouped {
            let directory = task_dir.join(&uuid);
            let row = match build_row(&root, &task, &uuid, &directory, &files, false) {
                Ok(value) => value,
                Err(error) => {
                    warnings.push(format!("{task}/{uuid} 扫描失败: {error}"));
                    continue;
                }
            };
            episodes.insert(row.id.clone(), row);
        }
    }

    if fail_root.is_dir() {
        let mut fail_tasks = fs::read_dir(&fail_root)?.collect::<std::io::Result<Vec<_>>>()?;
        fail_tasks.sort_by_key(|entry| entry.file_name());
        for task_entry in fail_tasks {
            let task = task_entry.file_name().to_string_lossy().into_owned();
            if ignored_dir(&task) { continue; }
            let task_dir = task_entry.path();
            let meta = fs::symlink_metadata(&task_dir)?;
            if meta.file_type().is_symlink() || !meta.is_dir() { continue; }
            let mut episodes_dirs = fs::read_dir(&task_dir)?.collect::<std::io::Result<Vec<_>>>()?;
            episodes_dirs.sort_by_key(|entry| entry.file_name());
            for episode_entry in episodes_dirs {
                let uuid = episode_entry.file_name().to_string_lossy().into_owned();
                if ignored_dir(&uuid) { continue; }
                let directory = episode_entry.path();
                let meta = fs::symlink_metadata(&directory)?;
                if meta.file_type().is_symlink() || !meta.is_dir() { continue; }
                let id = format!("{task}/{uuid}");
                if episodes.contains_key(&id) {
                    warnings.push(format!("原目录与 fail_data 同时存在 {id}，请核对，归档未合并。"));
                    continue;
                }
                let mut files = Vec::new();
                if enumerate_finals(&directory, &mut files).is_err() || files.is_empty() { continue; }
                match build_row(&root, &task, &uuid, &directory, &files, true) {
                    Ok(row) => { episodes.insert(id, row); }
                    Err(error) => warnings.push(format!("fail_data/{task}/{uuid} 扫描失败: {error}")),
                }
            }
        }
    }

    let mut rows = episodes.into_values().collect::<Vec<_>>();
    rows.sort_by(|a, b| a.id.cmp(&b.id));
    let root_string = root.to_string_lossy().into_owned();
    let fail_string = fail_root.to_string_lossy().into_owned();
    let summary = UploadDirectorySummary {
        path: root_string.clone(),
        name: root.file_name().unwrap_or_default().to_string_lossy().into_owned(),
        error: String::new(),
        count: rows.len(),
        duplicates: 0,
    };
    Ok(LibrarySnapshot {
        root: root_string,
        fail_root: fail_string,
        directories: vec![summary],
        warnings,
        episodes: rows,
    })
}



const METADATA_JOURNAL: &str = ".qc-metadata-journal.json";

fn atomic_write(directory: &Path, path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut temp = tempfile::NamedTempFile::new_in(directory)
        .context("创建元数据临时文件失败")?;
    temp.write_all(bytes).context("写入元数据临时文件失败")?;
    temp.as_file().sync_all().context("同步元数据临时文件失败")?;
    temp.persist(path).map_err(|error| error.error)
        .with_context(|| format!("原子替换元数据失败：{}", path.display()))?;
    Ok(())
}

fn unix_seconds_to_ns_local(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() { return None; }
    let negative = value.starts_with('-');
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    let (seconds, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if !seconds.chars().all(|ch| ch.is_ascii_digit())
        || !fraction.chars().all(|ch| ch.is_ascii_digit())
        || fraction.len() > 9
    { return None; }
    let seconds = seconds.parse::<i128>().ok()?;
    let fraction = format!("{fraction:0<9}").parse::<i128>().ok()?;
    let total = seconds.checked_mul(1_000_000_000)?.checked_add(fraction)?;
    Some(if negative { (-total).to_string() } else { total.to_string() })
}

fn read_optional_bytes(path: &Path) -> Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("读取文件失败：{}", path.display())),
    }
}

fn recover_metadata_journal(directory: &Path) -> Result<()> {
    use base64::Engine as _;
    let path = directory.join(METADATA_JOURNAL);
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() =>
            bail!("元数据恢复日志不是普通文件"),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).context("检查元数据恢复日志失败"),
    }
    let raw = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).context("读取元数据恢复日志失败"),
    };
    let journal: serde_json::Value = serde_json::from_slice(&raw)
        .context("元数据恢复日志格式无效")?;
    let status = journal.get("status").and_then(serde_json::Value::as_str).unwrap_or("");
    if status != "committed" {
        let files = journal.get("files").and_then(serde_json::Value::as_array)
            .context("元数据恢复日志缺少文件列表")?;
        if files.len() != 2 {
            bail!("元数据恢复日志文件列表无效");
        }
        for item in files {
            let name = item.get("name").and_then(serde_json::Value::as_str).unwrap_or("");
            if !matches!(name, "meta.json" | "qc_record.json") {
                bail!("元数据恢复日志包含非法文件名");
            }
            let target = directory.join(name);
            match item.get("before") {
                Some(serde_json::Value::String(encoded)) => {
                    let bytes = base64::engine::general_purpose::STANDARD.decode(encoded)
                        .context("解码元数据备份失败")?;
                    atomic_write(directory, &target, &bytes)?;
                }
                Some(serde_json::Value::Null) | None => {
                    match fs::remove_file(&target) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error).context("回滚元数据文件失败"),
                    }
                }
                _ => bail!("元数据恢复日志备份内容无效"),
            }
        }
    }
    fs::remove_file(path).context("清理元数据恢复日志失败")?;
    Ok(())
}

fn metadata_directory_hash(directory: &Path) -> Result<String> {
    use sha2::{Digest, Sha256};
    let absolute = fs::canonicalize(directory).unwrap_or_else(|_| directory.to_path_buf());
    let digest = Sha256::digest(absolute.to_string_lossy().as_bytes());
    Ok(format!("{digest:x}"))
}

fn recover_database_metadata_backup(
    store: Option<&crate::store::Store>,
    directory: &Path,
) -> Result<()> {
    let Some(store) = store else { return Ok(()); };
    let hash = metadata_directory_hash(directory)?;
    let Some((id, _episode_id, _status, before_meta, before_qc, _after_meta, _after_qc)) =
        store.pending_metadata_backup(&hash)? else { return Ok(()); };
    for (name, before) in [("meta.json", before_meta), (QC_RECORD, before_qc)] {
        let target = directory.join(name);
        if before.is_empty() {
            match fs::remove_file(&target) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error).with_context(|| format!("回滚 {name} 失败")),
            }
        } else {
            atomic_write(directory, &target, before.as_bytes())
                .with_context(|| format!("从 SQLite 备份回滚 {name} 失败"))?;
        }
    }
    store.update_metadata_backup_status(id, "rolled_back")?;
    Ok(())
}

/// 对齐 Go SaveManualReviewMetadata：保留已有字段，补齐可推断字段，并通过恢复日志提交两个 JSON 文件。
pub fn save_manual_review_metadata(
    store: Option<&crate::store::Store>, directory: &Path, episode_id: &str,
    source_recording_id: &str, started_at: Option<&str>, status: &str,
    task: Option<&crate::cloud_auth::CloudTask>, defaults: Option<&serde_json::Value>,
    environment_id: &str, operator_id: &str, inspector_id: &str, operator_name: &str,
    supplier: &str, start_time_unix: &str, end_time_unix: &str, duration_seconds: f64,
) -> Result<()> {
    save_manual_review_metadata_with_variation(
        store, directory, episode_id, source_recording_id, started_at, None, status,
        task, defaults, environment_id, operator_id, inspector_id, operator_name,
        supplier, start_time_unix, end_time_unix, duration_seconds,
    )
}

pub fn save_manual_review_metadata_with_variation(
    store: Option<&crate::store::Store>,
    directory: &Path,
    episode_id: &str,
    source_recording_id: &str,
    started_at: Option<&str>,
    task_variation: Option<&str>,
    status: &str,
    task: Option<&crate::cloud_auth::CloudTask>,
    defaults: Option<&serde_json::Value>,
    environment_id: &str,
    operator_id: &str,
    inspector_id: &str,
    operator_name: &str,
    supplier: &str,
    start_time_unix: &str,
    end_time_unix: &str,
    duration_seconds: f64,
) -> Result<()> {
    use base64::Engine as _;
    use serde_json::{Map, Value};
    if !matches!(status, "pass" | "fail" | "pending") {
        bail!("无效的质检结果：{status}");
    }
    let _review_guard = REVIEW_LOCK.get_or_init(|| Mutex::new(()))
        .lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir_meta = fs::symlink_metadata(directory).context("检查质检目录失败")?;
    if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
        bail!("质检目录不是普通目录");
    }
    recover_database_metadata_backup(store, directory)?;
    recover_metadata_journal(directory)?;
    let meta_path = directory.join("meta.json");
    let qc_path = directory.join(QC_RECORD);
    for path in [&meta_path, &qc_path] {
        match fs::symlink_metadata(path) {
            Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() =>
                bail!("元数据文件不是普通文件：{}", path.display()),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).context("检查元数据文件失败"),
        }
    }
    let mut meta: Map<String, Value> = match fs::read(&meta_path) {
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes)
            .context("meta.json 格式无效，保留原文件")?
            .as_object().cloned().context("meta.json 顶层必须是对象")?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Map::new(),
        Err(error) => return Err(error).context("读取 meta.json 失败"),
    };
    if let Some(defaults) = defaults.and_then(Value::as_object) {
        for (key, value) in defaults {
            meta.entry(key.clone()).or_insert_with(|| value.clone());
        }
    }
    let mut qc: Map<String, Value> = match fs::read(&qc_path) {
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes)
            .context("qc_record.json 格式无效，保留原文件")?
            .as_object().cloned().context("qc_record.json 顶层必须是对象")?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Map::new(),
        Err(error) => return Err(error).context("读取 qc_record.json 失败"),
    };

    meta.insert("episode-uuid".into(), Value::String(episode_id.to_owned()));
    let task_id = task.map(|value| {
        if !value.id.trim().is_empty() { value.id.trim() } else { value.task_id.trim() }
    }).unwrap_or("");
    if !task_id.is_empty() {
        meta.insert("task-id".into(), Value::String(task_id.to_owned()));
    }
    if let Some(task) = task {
        let scene = if !task.scene_name.trim().is_empty() {
            task.scene_name.trim()
        } else {
            task.scene_name_alt.trim()
        };
        if !scene.is_empty() {
            meta.insert("scene_name".into(), Value::String(scene.to_owned()));
        }
        let label = if !task.name.trim().is_empty() { task.name.trim() } else { task.task_name.trim() };
        if !label.is_empty() {
            meta.insert("task_name".into(), Value::String(label.to_owned()));
        }
        if !task.instruction.trim().is_empty() {
            meta.insert("task_instruction".into(), Value::String(task.instruction.trim().to_owned()));
        }
    }
    if !source_recording_id.trim().is_empty() {
        meta.entry("source_recording_id")
            .or_insert_with(|| Value::String(source_recording_id.replace(std::path::MAIN_SEPARATOR, "/")));
    }
    if !environment_id.trim().is_empty()
        && meta.get("environment-id").and_then(Value::as_str).is_none_or(|value| value.trim().is_empty())
    {
        meta.insert("environment-id".into(), Value::String(environment_id.trim().to_owned()));
    }
    let collector_name = if !operator_id.trim().is_empty() {
        operator_id.trim()
    } else {
        operator_name.trim()
    };
    if !collector_name.is_empty() {
        let missing_operator = meta.get("operator-id")
            .and_then(Value::as_str).is_none_or(|value| value.trim().is_empty());
        if missing_operator {
            meta.insert("operator-id".into(), Value::String(collector_name.to_owned()));
        }
    }
    if !meta.contains_key("collector")
        && (!collector_name.is_empty() || !supplier.trim().is_empty())
    {
        meta.insert("collector".into(), serde_json::json!({
            "username": collector_name,
            "supplier": supplier
        }));
    }
    if status == "pass" {
        if let Some(variation) = task_variation {
            let variation = variation.trim();
            if variation.chars().count() > 2048 {
                bail!("任务变化说明不能超过 2048 个字符");
            }
            meta.insert("task_variation".into(), Value::String(variation.to_owned()));
        }
    } else {
        meta.entry("task_variation").or_insert_with(|| Value::String(String::new()));
    }
    meta.entry("collection_items").or_insert_with(|| Value::Array(Vec::new()));
    if !start_time_unix.is_empty() && !end_time_unix.is_empty() {
        meta.insert("start_time_unix".into(), Value::String(start_time_unix.to_owned()));
        meta.insert("end_time_unix".into(), Value::String(end_time_unix.to_owned()));
        if duration_seconds > 0.0 {
            meta.insert("collection_duration_seconds".into(), serde_json::json!(duration_seconds));
        }
    }

    let now_dt = chrono::Utc::now();
    let now = now_dt.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let requested_started = started_at
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.to_utc());
    let previous_started = qc.get("inspection_started_at")
        .and_then(Value::as_str)
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.to_utc());
    let candidate_started = requested_started.or(previous_started);
    // Go parity: a missing, malformed, future, or sub-second inspection start
    // must not produce a zero-second review when the cloud computes duration.
    let started_dt = match candidate_started {
        Some(value) if now_dt.signed_duration_since(value) >= chrono::Duration::seconds(1) => value,
        _ => now_dt - chrono::Duration::seconds(1),
    };
    let started = started_dt.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
    qc.remove("acceptance_method");
    qc.insert("schema_version".into(), Value::String("1.0.0".into()));
    qc.insert("episode_uuid".into(), Value::String(episode_id.to_owned()));
    qc.insert("status".into(), Value::String(status.to_owned()));
    qc.insert("inspection_started_at".into(), Value::String(started));
    qc.insert("inspection_updated_at".into(), Value::String(now.clone()));
    qc.insert("inspection_ended_at".into(), if status == "pending" { Value::Null } else { Value::String(now) });
    let has_timing = !start_time_unix.is_empty() && !end_time_unix.is_empty();
    if has_timing {
        qc.insert("start_time_unix".into(), Value::String(start_time_unix.to_owned()));
        qc.insert("end_time_unix".into(), Value::String(end_time_unix.to_owned()));
        qc.insert("collection_duration_seconds".into(), serde_json::json!(duration_seconds));
        qc.insert("timing_source".into(), Value::String("mcap".into()));
        if let Some(value) = unix_seconds_to_ns_local(start_time_unix) {
            qc.insert("start_time_ns".into(), Value::String(value));
        }
        if let Some(value) = unix_seconds_to_ns_local(end_time_unix) {
            qc.insert("end_time_ns".into(), Value::String(value));
        }
    } else {
        for key in ["start_time_unix", "end_time_unix", "start_time_ns", "end_time_ns", "collection_duration_seconds", "timing_source"] {
            qc.insert(key.into(), Value::Null);
        }
    }
    let mut incomplete = Vec::new();
    if !has_timing { incomplete.push(Value::String("collection_timing".into())); }
    if task.is_none() {
        incomplete.push(Value::String("task".into()));
    }
    if meta.get("environment-id").and_then(Value::as_str).unwrap_or("").is_empty() {
        incomplete.push(Value::String("environment-id".into()));
    }
    qc.insert("incomplete_fields".into(), Value::Array(incomplete));
    if !operator_name.trim().is_empty() {
        let mut inspector = serde_json::json!({
            "username": operator_name.trim(),
            "supplier": supplier
        });
        if !inspector_id.trim().is_empty() {
            inspector["id"] = Value::String(inspector_id.trim().to_owned());
        }
        qc.insert("inspector".into(), inspector);
    }
    if let Some(collector) = meta.get("collector") {
        qc.insert("collector".into(), collector.clone());
    }
    if let Some(task_id) = meta.get("task-id") {
        qc.insert("task_id".into(), task_id.clone());
    }
    qc.insert("selected_items".into(), meta.get("collection_items").cloned().unwrap_or(Value::Null));
    qc.insert("source_recording_id".into(), meta.get("source_recording_id").cloned().unwrap_or(Value::Null));

    let mut meta_bytes = serde_json::to_vec_pretty(&Value::Object(meta)).context("序列化 meta.json 失败")?;
    meta_bytes.push(b'\n');
    let mut qc_bytes = serde_json::to_vec_pretty(&Value::Object(qc)).context("序列化 qc_record.json 失败")?;
    qc_bytes.push(b'\n');
    let before_meta = read_optional_bytes(&meta_path)?;
    let before_qc = read_optional_bytes(&qc_path)?;
    if let Some(original) = before_meta.as_ref() {
        let backup_path = directory.join("meta.before-qc.json");
        match fs::symlink_metadata(&backup_path) {
            Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() =>
                bail!("原始元数据备份不是普通文件"),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let mut backup = fs::OpenOptions::new().write(true).create_new(true)
                    .open(&backup_path).context("创建原始元数据备份失败")?;
                use std::io::Write;
                backup.write_all(original).context("写入原始元数据备份失败")?;
                backup.sync_all().context("同步原始元数据备份失败")?;
            }
            Err(error) => return Err(error).context("检查原始元数据备份失败"),
        }
    }
    let journal = serde_json::json!({
        "status": "pending",
        "files": [
            {"name":"meta.json","before":before_meta.as_ref().map(|v|base64::engine::general_purpose::STANDARD.encode(v))},
            {"name":"qc_record.json","before":before_qc.as_ref().map(|v|base64::engine::general_purpose::STANDARD.encode(v))}
        ]
    });
    let mut journal_bytes = serde_json::to_vec_pretty(&journal)?;
    journal_bytes.push(b'\n');
    atomic_write(directory, &directory.join(METADATA_JOURNAL), &journal_bytes)?;
    let backup_id = if let Some(store) = store {
        Some(store.save_metadata_backup(
            episode_id,
            &metadata_directory_hash(directory)?,
            before_meta.as_deref().map(|bytes| std::str::from_utf8(bytes)).transpose()
                .context("原始 meta.json 不是 UTF-8 文本")?,
            before_qc.as_deref().map(|bytes| std::str::from_utf8(bytes)).transpose()
                .context("原始 qc_record.json 不是 UTF-8 文本")?,
            std::str::from_utf8(&meta_bytes).context("新 meta.json 不是 UTF-8 文本")?,
            std::str::from_utf8(&qc_bytes).context("新 qc_record.json 不是 UTF-8 文本")?,
        )?)
    } else { None };
    if let Err(error) = atomic_write(directory, &meta_path, &meta_bytes)
        .and_then(|_| atomic_write(directory, &qc_path, &qc_bytes)) {
        let rollback = recover_database_metadata_backup(store, directory)
            .and_then(|_| recover_metadata_journal(directory));
        if let Err(rollback_error) = rollback {
            return Err(error).context(format!("元数据写入失败，且回滚失败：{rollback_error}"));
        }
        return Err(error);
    }
    let committed = serde_json::json!({"status":"committed","files":[]});
    let mut committed_bytes = serde_json::to_vec_pretty(&committed)?;
    committed_bytes.push(b'\n');
    atomic_write(directory, &directory.join(METADATA_JOURNAL), &committed_bytes)?;
    fs::remove_file(directory.join(METADATA_JOURNAL)).context("清理元数据恢复日志失败")?;
    if let (Some(store), Some(id)) = (store, backup_id) {
        store.update_metadata_backup_status(id, "committed")?;
    }
    Ok(())
}

static REVIEW_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

fn write_episode_status(directory: &Path, status: &str) -> Result<()> {
    let marker = match status {
        "pass" => PASS_MARKER,
        "fail" => FAIL_MARKER,
        "pending" => "",
        _ => bail!("无效的质检状态：{status}"),
    };
    let record = directory.join(QC_RECORD);
    match fs::symlink_metadata(&record) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() => {
            bail!("qc_record.json 不是普通文件");
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error).context("检查 qc_record.json 失败"),
    }
    for name in [PASS_MARKER, FAIL_MARKER] {
        let path = directory.join(name);
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).with_context(|| format!("清理质检标记失败：{}", path.display())),
        }
    }
    if !marker.is_empty() {
        let path = directory.join(marker);
        let mut file = fs::OpenOptions::new().write(true).create_new(true).open(&path)
            .with_context(|| format!("创建质检标记失败：{}", path.display()))?;
        use std::io::Write;
        file.flush()?;
        file.sync_all().context("持久化质检标记失败")?;
    }

    if fs::symlink_metadata(&record).is_ok() {
        if let Ok(bytes) = fs::read(&record) {
            if let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                if let Some(object) = value.as_object_mut() {
                    object.insert("status".into(), serde_json::Value::String(status.to_owned()));
                    object.insert(
                        "inspection_updated_at".into(),
                        serde_json::Value::String(chrono::Utc::now().to_rfc3339()),
                    );
                    if status == "pending" {
                        object.insert("inspection_ended_at".into(), serde_json::Value::Null);
                    }
                    let mut temp = tempfile::NamedTempFile::new_in(directory)
                        .context("创建质检记录临时文件失败")?;
                    use std::io::Write;
                    serde_json::to_writer_pretty(&mut temp, &value)?;
                    temp.write_all(b"\n")?;
                    temp.as_file().sync_all()?;
                    temp.persist(&record).map_err(|error| error.error)
                        .context("原子更新 qc_record.json 失败")?;
                }
            }
        }
    }
    Ok(())
}

fn ensure_destination_absent(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => bail!("目标目录已存在同名数据，未覆盖任何文件：{}", path.display()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("检查目标目录失败：{}", path.display())),
    }
}

/// 对齐 Go 上传库的本地手动质检：合格/不合格标记、fail_data 原子归档及撤销归位。
/// 云端质检记录由云端同步模块负责；此函数只负责本地文件系统状态。
pub fn review_upload_episode(raw_root: &Path, id: &str, status: &str) -> Result<LibrarySnapshot> {
    let _guard = REVIEW_LOCK.get_or_init(|| Mutex::new(())).lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let id = id.trim().replace('\\', "/");
    let mut id_parts = id.split('/');
    let task = id_parts.next().unwrap_or_default();
    let uuid = id_parts.next().unwrap_or_default();
    if task.is_empty() || uuid.is_empty() || id_parts.next().is_some()
        || [task, uuid].iter().any(|part| *part == "." || *part == ".." || part.contains('/') || part.contains('\\'))
    {
        bail!("数据条目 ID 格式无效");
    }
    let status = status.trim().to_ascii_lowercase();
    if !matches!(status.as_str(), "pass" | "fail" | "pending") {
        bail!("质检状态仅支持 pass、fail 或 pending");
    }

    let root = resolve_root(raw_root)?;
    let snapshot = scan_upload_library(&root)?;
    let row = snapshot.episodes.iter().find(|row| row.id == id)
        .cloned().context("未找到指定数据条目")?;
    if row.uploaded {
        bail!("该条数据已完成上传，不能修改质检状态");
    }
    let current_dir = PathBuf::from(&row.directory);
    let fail_root = root.parent().unwrap_or(&root).join("fail_data");
    let archived = current_dir.starts_with(&fail_root);

    let relative = Path::new(&row.relative_directory);
    if relative.is_absolute() || relative.components().any(|component| !matches!(component, std::path::Component::Normal(_))) {
        bail!("数据条目的相对目录不合法");
    }

    let target_dir = if status == "fail" {
        fail_root.join(relative)
    } else {
        root.join(relative)
    };

    if status == "fail" && !archived {
        if let Ok(meta) = fs::symlink_metadata(&fail_root) {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                bail!("fail_data 必须是普通目录，拒绝跟随符号链接");
            }
        } else {
            fs::create_dir_all(&fail_root).context("创建 fail_data 目录失败")?;
        }
        ensure_destination_absent(&target_dir)?;
        fs::create_dir_all(target_dir.parent().context("归档目标缺少父目录")?)
            .context("创建 fail_data 任务目录失败")?;
        let lock_path = PathBuf::from(format!("{}.qc-moving", target_dir.display()));
        let _lock = fs::OpenOptions::new().write(true).create_new(true).open(&lock_path)
            .with_context(|| format!("归档目标正在被操作或存在中断锁：{}", lock_path.display()))?;
        if let Err(error) = write_episode_status(&current_dir, "fail") {
            drop(_lock);
            let _ = fs::remove_file(&lock_path);
            return Err(error);
        }
        if let Err(error) = fs::rename(&current_dir, &target_dir) {
            let _ = write_episode_status(&current_dir, &row.status);
            drop(_lock);
            let _ = fs::remove_file(&lock_path);
            return Err(error).context("移动至 fail_data 失败，数据仍保留在原处");
        }
        drop(_lock);
        let _ = fs::remove_file(&lock_path);
    } else if status != "fail" && archived {
        ensure_destination_absent(&target_dir)?;
        fs::create_dir_all(target_dir.parent().context("原目录缺少父目录")?)
            .context("创建原任务目录失败")?;
        fs::rename(&current_dir, &target_dir)
            .context("从 fail_data 移回原目录失败")?;
        write_episode_status(&target_dir, &status)?;
    } else {
        write_episode_status(&current_dir, &status)?;
    }

    scan_upload_library(&root)
}

#[cfg(test)]
mod tests {
    use super::*;


    #[test]
    fn manual_review_moves_fail_data_and_undoes_without_overwrite() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("data_original");
        let episode = root.join("task_a").join("ep_001");
        fs::create_dir_all(&episode).unwrap();
        fs::write(episode.join("record.FIN.mcap"), b"dummy").unwrap();

        let failed = review_upload_episode(&root, "task_a/ep_001", "fail").unwrap();
        let archived = temp.path().join("fail_data").join("task_a").join("ep_001");
        assert_eq!(failed.episodes[0].status, "fail");
        assert_eq!(PathBuf::from(&failed.episodes[0].directory), archived);
        assert!(archived.join(FAIL_MARKER).is_file());
        assert!(!episode.exists());

        let reopened = review_upload_episode(&root, "task_a/ep_001", "pending").unwrap();
        assert_eq!(reopened.episodes[0].status, "pending");
        assert_eq!(PathBuf::from(&reopened.episodes[0].directory), episode);
        assert!(!episode.join(FAIL_MARKER).exists());
        assert!(!episode.join(PASS_MARKER).exists());
    }

    #[test]
    fn manual_review_refuses_to_overwrite_existing_original_data() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("data_original");
        let episode = root.join("task_a").join("ep_001");
        let archived = temp.path().join("fail_data").join("task_a").join("ep_001");
        fs::create_dir_all(&episode).unwrap();
        fs::write(episode.join("record.FIN.mcap"), b"original").unwrap();
        fs::create_dir_all(&archived).unwrap();
        fs::write(archived.join("record.FIN.mcap"), b"archived").unwrap();

        let result = review_upload_episode(&root, "task_a/ep_001", "fail");
        assert!(result.is_err());
        assert_eq!(fs::read(episode.join("record.FIN.mcap")).unwrap(), b"original");
        assert_eq!(fs::read(archived.join("record.FIN.mcap")).unwrap(), b"archived");
    }

    #[test]
    fn formats_capture_time_like_go_unix_timestamp() {
        assert_eq!(format_unix_ns(1_700_000_000_123_456_789), "1700000000.123456789");
    }

    #[test]
    fn invalid_qc_marker_keeps_episode_visible_as_pending() {
        let temp = tempfile::tempdir().unwrap();
        let task_dir = temp.path().join("task");
        let episode_dir = task_dir.join("uuid");
        fs::create_dir_all(&episode_dir).unwrap();
        let fin = episode_dir.join("record.FIN.mcap");
        fs::write(&fin, b"not an mcap file").unwrap();
        fs::write(episode_dir.join(FAIL_MARKER), b"invalid non-empty marker").unwrap();

        let row = build_row(temp.path(), "task", "uuid", &episode_dir, &[fin], false).unwrap();
        assert_eq!(row.status, "pending");
        assert!(row.error.contains("质检标记读取失败"));
        assert!(!row.uploaded);
    }

    #[test]
    fn upload_receipt_only_marks_pass_rows_as_uploaded() {
        let temp = tempfile::tempdir().unwrap();
        let task_dir = temp.path().join("task");
        let episode_dir = task_dir.join("uuid");
        fs::create_dir_all(&episode_dir).unwrap();
        let fin = episode_dir.join("record.FIN.mcap");
        fs::write(&fin, b"not an mcap file").unwrap();
        let metadata = fs::metadata(&fin).unwrap();
        let mtime_ms = metadata
            .modified().unwrap()
            .duration_since(UNIX_EPOCH).unwrap()
            .as_nanos() as f64 / 1_000_000.0;
        let receipt = serde_json::json!({
            "status": "complete",
            "uploadId": "upload-1",
            "prefix": "supplier/task/uuid/",
            "completedAt": "2026-12-18T00:00:00Z",
            "identity": {
                "finalFile": "record.FIN.mcap",
                "size": metadata.len(),
                "mtimeMs": mtime_ms,
                "recordSha256": null
            }
        });
        fs::write(episode_dir.join(".qc_upload.json"), receipt.to_string()).unwrap();

        let pending = build_row(temp.path(), "task", "uuid", &episode_dir, &[fin.clone()], false).unwrap();
        assert!(!pending.uploaded);

        fs::write(episode_dir.join(PASS_MARKER), b"").unwrap();
        let passed = build_row(temp.path(), "task", "uuid", &episode_dir, &[fin], false).unwrap();
        assert!(passed.uploaded);
    }

    #[test]
    fn resolves_data_original_and_rejects_fail_data() {
        let temp = tempfile::tempdir().unwrap();
        let outer = temp.path().join("capture");
        fs::create_dir_all(outer.join("data_original")).unwrap();
        assert_eq!(resolve_root(&outer).unwrap(), outer.join("data_original").canonicalize().unwrap());
        assert!(resolve_root(&outer.join("data_original").join("..").join("fail_data")).is_err());
    }

    #[test]
    fn marker_precedence_and_qc_record_fallback() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join(QC_RECORD), br#"{"status":"pass"}"#).unwrap();
        assert_eq!(marker_status(temp.path()).unwrap(), "pass");
        fs::write(temp.path().join(PASS_MARKER), b"").unwrap();
        fs::write(temp.path().join(FAIL_MARKER), b"").unwrap();
        assert_eq!(marker_status(temp.path()).unwrap(), "fail");
    }

    #[test]
    fn rejects_nonempty_markers() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join(FAIL_MARKER), b"x").unwrap();
        assert!(marker_status(temp.path()).is_err());
    }
    #[test]
    fn manual_review_creates_go_compatible_metadata_and_preserves_existing_fields() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("meta.json"), br#"{"custom":"keep","task-id":"task-7"}"#).unwrap();
        fs::write(temp.path().join("qc_record.json"), br#"{"custom_qc":true,"inspection_started_at":"2026-12-21T10:00:00Z"}"#).unwrap();
        save_manual_review_metadata(
            None,
            temp.path(), "episode-9", "task/episode-9/record.FIN.mcap",
            None, "pass", None, None, "site_001", "op02", "user-1", "inspector", "supplier-a",
            "1700000000.123456789", "1700000010.123456789", 10.0,
        ).unwrap();

        let meta: serde_json::Value = serde_json::from_slice(&fs::read(temp.path().join("meta.json")).unwrap()).unwrap();
        let qc: serde_json::Value = serde_json::from_slice(&fs::read(temp.path().join("qc_record.json")).unwrap()).unwrap();
        assert_eq!(meta["custom"], "keep");
        assert_eq!(meta["episode-uuid"], "episode-9");
        assert_eq!(meta["task-id"], "task-7");
        assert_eq!(meta["operator-id"], "op02");
        assert_eq!(meta["environment-id"], "site_001");
        assert_eq!(meta["collector"]["username"], "op02");
        assert_eq!(meta["source_recording_id"], "task/episode-9/record.FIN.mcap");
        assert_eq!(qc["custom_qc"], true);
        assert_eq!(qc["status"], "pass");
        assert_eq!(qc["inspection_started_at"], "2026-12-21T10:00:00Z");
        assert_eq!(qc["start_time_ns"], "1700000000123456789");
        assert_eq!(qc["end_time_ns"], "1700000010123456789");
        assert_eq!(qc["inspector"]["id"], "user-1");
        assert_eq!(qc["incomplete_fields"], serde_json::json!(["task"]));
        assert!(!temp.path().join(METADATA_JOURNAL).exists());
    }

    #[test]
    fn manual_review_avoids_zero_second_inspection_duration() {
        let temp = tempfile::tempdir().unwrap();
        save_manual_review_metadata(
            None,
            temp.path(), "episode-zero", "task/episode-zero/record.FIN.mcap",
            Some("2026-12-21T10:00:00Z"),
            "pass", None, None, "site_001", "op02", "user-1", "inspector", "supplier",
            "", "", 0.0,
        ).unwrap();
        let qc: serde_json::Value = serde_json::from_slice(
            &fs::read(temp.path().join("qc_record.json")).unwrap()
        ).unwrap();
        let started = chrono::DateTime::parse_from_rfc3339(qc["inspection_started_at"].as_str().unwrap()).unwrap();
        let ended = chrono::DateTime::parse_from_rfc3339(qc["inspection_ended_at"].as_str().unwrap()).unwrap();
        assert!(ended.signed_duration_since(started) >= chrono::Duration::seconds(1));
    }

    #[test]
    fn passing_review_preserves_existing_task_variation_when_not_supplied() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("meta.json"), br#"{ "task_variation": "offline-variant" }"#).unwrap();
        save_manual_review_metadata(
            None,
            temp.path(), "episode-variation", "task/episode-variation/record.FIN.mcap",
            None, "pass", None, None, "", "", "user-1", "inspector", "supplier",
            "", "", 0.0,
        ).unwrap();
        let meta: serde_json::Value = serde_json::from_slice(
            &fs::read(temp.path().join("meta.json")).unwrap()
        ).unwrap();
        assert_eq!(meta["task_variation"], "offline-variant");
    }

    #[test]
    fn manual_review_writes_explicit_task_variation_and_rejects_oversize() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("meta.json"), br#"{ "task_variation": "old" }"#).unwrap();
        save_manual_review_metadata_with_variation(
            None, temp.path(), "episode-variation-2", "task/episode-variation-2/record.FIN.mcap",
            None, Some("  replace red cup with blue cup  "), "pass", None, None,
            "", "", "user-1", "inspector", "supplier", "", "", 0.0,
        ).unwrap();
        let meta: serde_json::Value = serde_json::from_slice(
            &fs::read(temp.path().join("meta.json")).unwrap()
        ).unwrap();
        assert_eq!(meta["task_variation"], "replace red cup with blue cup");

        let too_long = "变".repeat(2049);
        let result = save_manual_review_metadata_with_variation(
            None, temp.path(), "episode-variation-2", "task/episode-variation-2/record.FIN.mcap",
            None, Some(&too_long), "pass", None, None,
            "", "", "user-1", "inspector", "supplier", "", "", 0.0,
        );
        assert!(result.is_err());
    }

    #[test]
    fn manual_review_uses_valid_frontend_started_at_timestamp() {
        let temp = tempfile::tempdir().unwrap();
        save_manual_review_metadata(
            None,
            temp.path(), "episode-started", "task/episode-started/record.FIN.mcap",
            Some("2026-12-21T09:15:30.123Z"),
            "fail", None, None, "", "", "user-1", "inspector", "supplier",
            "", "", 0.0,
        ).unwrap();
        let qc: serde_json::Value = serde_json::from_slice(
            &fs::read(temp.path().join("qc_record.json")).unwrap()
        ).unwrap();
        assert_eq!(qc["inspection_started_at"], "2026-12-21T09:15:30.123Z");
    }

    #[test]
    fn manual_review_merges_cloud_defaults_and_matched_task_fields() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("meta.json"), br#"{"city":"Existing City","collection_items":["cup"]}"#).unwrap();
        let task = crate::cloud_auth::CloudTask {
            id: "PRT-544".into(),
            name: "Pick and place".into(),
            instruction: "Move the object".into(),
            scene_name_alt: "Kitchen".into(),
            ..Default::default()
        };
        let defaults = serde_json::json!({
            "city":"Default City",
            "country":"CN",
            "device_sn":"robot-01"
        });
        save_manual_review_metadata(
            None,
            temp.path(), "episode-2", "task/episode-2/record.FIN.mcap",
            None, "pass", Some(&task), Some(&defaults), "site_001", "op02",
            "user-1", "inspector", "supplier-a",
            "1700000000.000000000", "1700000010.000000000", 10.0,
        ).unwrap();

        let meta: serde_json::Value = serde_json::from_slice(&fs::read(temp.path().join("meta.json")).unwrap()).unwrap();
        let qc: serde_json::Value = serde_json::from_slice(&fs::read(temp.path().join("qc_record.json")).unwrap()).unwrap();
        assert_eq!(meta["city"], "Existing City");
        assert_eq!(meta["country"], "CN");
        assert_eq!(meta["device_sn"], "robot-01");
        assert_eq!(meta["task-id"], "PRT-544");
        assert_eq!(meta["task_name"], "Pick and place");
        assert_eq!(meta["task_instruction"], "Move the object");
        assert_eq!(meta["scene_name"], "Kitchen");
        assert_eq!(qc["task_id"], "PRT-544");
        assert_eq!(qc["incomplete_fields"], serde_json::json!([]));
    }

    #[test]
    fn manual_review_rejects_invalid_existing_metadata_without_overwriting_it() {
        let temp = tempfile::tempdir().unwrap();
        let original = b"{not-json";
        fs::write(temp.path().join("meta.json"), original).unwrap();
        let result = save_manual_review_metadata(
            None,
            temp.path(), "episode-9", "record.FIN.mcap",
            None, "fail", None, None, "", "", "user-1", "inspector", "supplier-a", "", "", 0.0,
        );
        assert!(result.is_err());
        assert_eq!(fs::read(temp.path().join("meta.json")).unwrap(), original);
        assert!(!temp.path().join("qc_record.json").exists());
    }

    #[test]
    fn sqlite_metadata_journal_commits_after_both_files_are_written() {
        let temp = tempfile::tempdir().unwrap();
        let store = crate::store::Store::open(temp.path().join("journal.sqlite")).unwrap();
        let episode = temp.path().join("episode");
        fs::create_dir_all(&episode).unwrap();
        fs::write(episode.join("meta.json"), br#"{"old":true}"#).unwrap();
        save_manual_review_metadata(
            Some(&store), &episode, "episode-1", "record.FIN.mcap",
            None, "fail", None, None, "", "", "user-1", "inspector", "supplier",
            "", "", 0.0,
        ).unwrap();
        let status = store.metadata_backup_status(1).unwrap();
        assert_eq!(status.as_deref(),Some("committed"));
    }

    #[test]
    fn sqlite_pending_metadata_journal_rolls_back_after_restart() {
        let temp = tempfile::tempdir().unwrap();
        let store = crate::store::Store::open(temp.path().join("journal.sqlite")).unwrap();
        let episode = temp.path().join("episode");
        fs::create_dir_all(&episode).unwrap();
        fs::write(episode.join("meta.json"), br#"{"new":true}"#).unwrap();
        fs::write(episode.join("qc_record.json"), br#"{"status":"fail"}"#).unwrap();
        let hash = metadata_directory_hash(&episode).unwrap();
        let id = store.save_metadata_backup(
            "episode-1", &hash, Some(r#"{"old":true}"#), None,
            r#"{"new":true}"#, r#"{"status":"fail"}"#,
        ).unwrap();

        recover_database_metadata_backup(Some(&store), &episode).unwrap();

        assert_eq!(fs::read(episode.join("meta.json")).unwrap(), br#"{"old":true}"#);
        assert!(!episode.join("qc_record.json").exists());
        assert_eq!(store.metadata_backup_status(id).unwrap().as_deref(),Some("rolled_back"));
    }

    #[test]
    fn metadata_recovery_rolls_back_both_files_after_interrupted_pair_write() {
        use base64::Engine as _;
        let temp = tempfile::tempdir().unwrap();
        let old_meta = br#"{"old":true}"#;
        fs::write(temp.path().join("meta.json"), br#"{"new":true}"#).unwrap();
        fs::write(temp.path().join("qc_record.json"), br#"{"status":"pass"}"#).unwrap();
        let journal = serde_json::json!({
            "status":"pending",
            "files":[
                {"name":"meta.json","before":base64::engine::general_purpose::STANDARD.encode(old_meta)},
                {"name":"qc_record.json","before":null}
            ]
        });
        fs::write(temp.path().join(METADATA_JOURNAL), serde_json::to_vec(&journal).unwrap()).unwrap();

        recover_metadata_journal(temp.path()).unwrap();

        assert_eq!(fs::read(temp.path().join("meta.json")).unwrap(), old_meta);
        assert!(!temp.path().join("qc_record.json").exists());
        assert!(!temp.path().join(METADATA_JOURNAL).exists());
    }

    #[test]
    fn metadata_recovery_keeps_committed_pair_and_only_cleans_journal() {
        let temp = tempfile::tempdir().unwrap();
        let meta = br#"{"new":true}"#;
        let qc = br#"{"status":"pass"}"#;
        fs::write(temp.path().join("meta.json"), meta).unwrap();
        fs::write(temp.path().join("qc_record.json"), qc).unwrap();
        fs::write(temp.path().join(METADATA_JOURNAL), br#"{"status":"committed","files":[]}"#).unwrap();

        recover_metadata_journal(temp.path()).unwrap();

        assert_eq!(fs::read(temp.path().join("meta.json")).unwrap(), meta);
        assert_eq!(fs::read(temp.path().join("qc_record.json")).unwrap(), qc);
        assert!(!temp.path().join(METADATA_JOURNAL).exists());
    }

    #[test]
    fn existing_environment_id_is_not_replaced_by_directory_inference() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("meta.json"), br#"{"environment-id":"env-existing"}"#).unwrap();
        save_manual_review_metadata(
            None,
            temp.path(), "episode-1", "record.FIN.mcap",
            None, "pass", None, None, "site_001", "op02", "user-1", "inspector", "supplier-a",
            "", "", 0.0,
        ).unwrap();
        let meta: serde_json::Value = serde_json::from_slice(&fs::read(temp.path().join("meta.json")).unwrap()).unwrap();
        assert_eq!(meta["environment-id"], "env-existing");
    }

}
