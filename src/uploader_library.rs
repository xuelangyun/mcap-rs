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
}
