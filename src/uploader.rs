use anyhow::{bail, Context, Result};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    cell::RefCell,
    io::Read,
    path::{Path, PathBuf},
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex, OnceLock,
    },
    time::UNIX_EPOCH,
};

const FAIL_MARKER_FILE: &str = ".qc_fail";
const QC_RECORD_FILE: &str = "qc_record.json";
const UPLOAD_RECEIPT_FILE: &str = ".qc_upload.json";
const HASH_BUFFER_BYTES: usize = 4 * 1024 * 1024;

thread_local! {
    // Reuse one 4 MiB hashing buffer per worker thread, matching Go sync.Pool
    // without allocating a second equally-sized BufReader buffer.
    static HASH_BUFFER: RefCell<Vec<u8>> = RefCell::new(vec![0; HASH_BUFFER_BYTES]);
}
pub const MULTIPART_THRESHOLD: u64 = 16 * 1024 * 1024;
const ADAPTIVE_MIN_PART_SIZE: u64 = 4 * 1024 * 1024;
const ADAPTIVE_MAX_IDEAL_PART_SIZE: u64 = 64 * 1024 * 1024;
const ADAPTIVE_HARD_MAX_PART_SIZE: u64 = 5 * 1024 * 1024 * 1024;
const ADAPTIVE_MAX_PART_NUM_INNER: u64 = 1000;
const ADAPTIVE_MAX_IDEAL_PART_NUM: u64 = 500;
const ADAPTIVE_ALIGN_BYTES: u64 = 1024 * 1024;
const SMALL_PART_SIZE: u64 = 8 * 1024 * 1024;
const OSS_MAX_UPLOAD_PARTS: u64 = 10_000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadPartPlan {
    pub part_size: u64,
    pub part_count: u32,
    pub parallel: u32,
}

fn ceil_div(value: u64, divisor: u64) -> u64 {
    value / divisor + u64::from(value % divisor != 0)
}

/// Go uploader parity: choose an aligned multipart size while keeping the part count below OSS limits.
pub fn calc_adaptive_part_size(file_size: u64) -> u64 {
    if file_size <= MULTIPART_THRESHOLD {
        return SMALL_PART_SIZE;
    }
    let mut part_size = ceil_div(file_size, ADAPTIVE_MAX_PART_NUM_INNER)
        .clamp(ADAPTIVE_MIN_PART_SIZE, ADAPTIVE_HARD_MAX_PART_SIZE);
    let mut part_count = ceil_div(file_size, part_size);
    while part_count > ADAPTIVE_MAX_IDEAL_PART_NUM
        && part_size < ADAPTIVE_MAX_IDEAL_PART_SIZE
    {
        let next_count = (part_count / 5).max(1);
        part_count = next_count;
        part_size = ceil_div(file_size, part_count);
    }
    part_size = ceil_div(part_size, ADAPTIVE_ALIGN_BYTES)
        .saturating_mul(ADAPTIVE_ALIGN_BYTES)
        .min(ADAPTIVE_MAX_IDEAL_PART_SIZE)
        .min(file_size);
    while ceil_div(file_size, part_size) >= OSS_MAX_UPLOAD_PARTS
        && part_size < ADAPTIVE_HARD_MAX_PART_SIZE
    {
        part_size = part_size.saturating_add(ADAPTIVE_MIN_PART_SIZE);
    }
    part_size.min(ADAPTIVE_HARD_MAX_PART_SIZE)
}

/// Go uploader parity: staircase per-file part concurrency, bounded by the caller's limit.
pub fn calc_adaptive_parallel(file_size: u64, part_size: u64, parallel_limit: u32) -> u32 {
    if file_size <= MULTIPART_THRESHOLD || part_size == 0 {
        return 1;
    }
    let part_count = ceil_div(file_size, part_size);
    if part_count <= 1 {
        return 1;
    }
    let mut parallel = match part_count {
        2..=3 => 2,
        4..=20 => 4,
        21..=300 => 8,
        301..=500 => 10,
        _ => 12,
    };
    if parallel_limit > 0 {
        parallel = parallel.min(parallel_limit);
    }
    parallel.min(part_count.min(u32::MAX as u64) as u32).max(1)
}

/// Build the Go-compatible part plan; files at or below 16 MiB have one planned part.
/// The transfer layer uses PutObject only below the threshold; equality uses Multipart.
pub fn build_upload_part_plan(file_size: u64, parallel_limit: u32) -> UploadPartPlan {
    if file_size == 0 {
        return UploadPartPlan { part_size: 0, part_count: 1, parallel: 1 };
    }
    if file_size <= MULTIPART_THRESHOLD {
        return UploadPartPlan { part_size: file_size, part_count: 1, parallel: 1 };
    }
    let limit = if parallel_limit == 0 { 12 } else { parallel_limit };
    let part_size = calc_adaptive_part_size(file_size);
    let part_count = ceil_div(file_size, part_size).max(1);
    UploadPartPlan {
        part_size,
        part_count: part_count.min(u32::MAX as u64) as u32,
        parallel: calc_adaptive_parallel(file_size, part_size, limit),
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestEntry {
    pub path: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordingIdentity {
    pub final_file: String,
    pub size: u64,
    pub mtime_ms: f64,
    pub record_sha256: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadReceipt {
    pub status: String,
    pub upload_id: String,
    pub prefix: String,
    pub completed_at: String,
    pub identity: RecordingIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FileIdentity {
    size: u64,
    modified_ns: u128,
}

fn file_identity(metadata: &fs::Metadata) -> Result<FileIdentity> {
    let modified_ns = metadata
        .modified()
        .context("读取文件修改时间失败")?
        .duration_since(UNIX_EPOCH)
        .context("文件修改时间早于 Unix epoch")?
        .as_nanos();
    Ok(FileIdentity {
        size: metadata.len(),
        modified_ns,
    })
}

/// In-memory LRU cache matching the Go uploader's 2048-entry file hash cache.
pub struct HashCache {
    capacity: usize,
    entries: Mutex<HashMap<PathBuf, (FileIdentity, String)>>,
    order: Mutex<VecDeque<PathBuf>>,
}

impl HashCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: if capacity == 0 { 2048 } else { capacity },
            entries: Mutex::new(HashMap::new()),
            order: Mutex::new(VecDeque::new()),
        }
    }

    fn get(&self, path: &Path, identity: &FileIdentity) -> Option<String> {
        let entries = self.entries.lock().ok()?;
        let (cached_identity, hash) = entries.get(path)?;
        if cached_identity != identity {
            return None;
        }
        let hash = hash.clone();
        let mut order = self.order.lock().ok()?;
        if let Some(index) = order.iter().position(|item| item == path) {
            order.remove(index);
        }
        order.push_front(path.to_path_buf());
        Some(hash)
    }

    fn put(&self, path: PathBuf, identity: FileIdentity, hash: String) {
        let (Ok(mut entries), Ok(mut order)) = (self.entries.lock(), self.order.lock()) else {
            return;
        };
        entries.insert(path.clone(), (identity, hash));
        if let Some(index) = order.iter().position(|item| item == &path) {
            order.remove(index);
        }
        order.push_front(path);
        while order.len() > self.capacity {
            if let Some(oldest) = order.pop_back() {
                entries.remove(&oldest);
            }
        }
    }
}

static HASH_CACHE: OnceLock<HashCache> = OnceLock::new();

pub fn shared_hash_cache() -> &'static HashCache {
    HASH_CACHE.get_or_init(|| HashCache::new(2048))
}

fn excluded_upload_mcap(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.ends_with(".mcap") && !lower.ends_with("fin.mcap")
}

fn ignored_upload_entry(name: &str) -> bool {
    if name.starts_with('.') {
        return true;
    }
    let lower = name.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "meta.before-qc.json"
            | "thumbs.db"
            | "desktop.ini"
            | "__macosx"
            | "node_modules"
            | "log"
            | "logs"
            | "cache"
            | "tmp"
            | "temp"
    ) || [".tmp", ".temp", ".bak", ".log", ".part", ".crdownload"]
        .iter()
        .any(|suffix| lower.ends_with(suffix))
}

pub fn validate_episode_id(id: &str, uuid: &str, directory: &Path) -> Result<()> {
    let normalized = id.trim().replace('\\', "/");
    let parts = normalized.split('/').collect::<Vec<_>>();
    if parts.len() != 2
        || parts.iter().any(|part| part.is_empty() || *part == "." || *part == "..")
        || parts[1] != uuid
        || directory.file_name().and_then(|v| v.to_str()) != Some(uuid)
        || directory.parent().and_then(Path::file_name).and_then(|v| v.to_str())
            != Some(parts[0])
    {
        bail!("上传目录必须保持“任务名称/采集数据目录”的两级结构，不能上传根目录或无关目录");
    }
    Ok(())
}

pub fn valid_upload_prefix(prefix: &str) -> bool {
    if !prefix.ends_with('/') || prefix.starts_with('/') {
        return false;
    }
    if prefix.chars().any(|ch| ch == '\\' || ch == ':' || ch.is_control()) {
        return false;
    }
    let trimmed = prefix.strip_suffix('/').unwrap_or_default();
    !trimmed.is_empty()
        && trimmed
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

pub fn validate_upload_path(directory: &Path, relative: &str) -> Result<PathBuf> {
    let root = directory.canonicalize().context("解析采集目录失败")?;
    let parts = relative.split('/').collect::<Vec<_>>();
    if parts.is_empty()
        || parts.iter().any(|part| {
            part.is_empty() || *part == "." || *part == ".." || part.contains('\\')
        })
    {
        bail!("上传文件路径无效");
    }

    let mut current = directory.to_path_buf();
    for (index, part) in parts.iter().enumerate() {
        current.push(part);
        let metadata = fs::symlink_metadata(&current).context("检查上传文件路径失败")?;
        if metadata.file_type().is_symlink()
            || (index + 1 == parts.len() && !metadata.is_file())
            || (index + 1 < parts.len() && !metadata.is_dir())
        {
            bail!("上传文件已被替换为链接或不支持的文件类型");
        }
        let resolved = current.canonicalize().context("解析上传文件路径失败")?;
        if resolved == root || !resolved.starts_with(&root) {
            bail!("上传文件已离开采集目录");
        }
    }
    Ok(current)
}

pub fn compute_file_sha256(path: &Path, cancelled: Option<&AtomicBool>) -> Result<String> {
    compute_file_sha256_with_cache(path, cancelled, shared_hash_cache())
}

pub fn compute_file_sha256_with_cache(
    path: &Path,
    cancelled: Option<&AtomicBool>,
    cache: &HashCache,
) -> Result<String> {
    let before = fs::symlink_metadata(path).context("读取待哈希文件信息失败")?;
    if before.file_type().is_symlink() || !before.is_file() {
        bail!("不支持的文件类型: {}", path.display());
    }
    let identity = file_identity(&before)?;
    if let Some(hash) = cache.get(path, &identity) {
        return Ok(hash);
    }
    let mut file = File::open(path).context("打开待哈希文件失败")?;
    let mut hasher = Sha256::new();
    HASH_BUFFER.with(|buffer| -> Result<()> {
        let mut buffer = buffer.borrow_mut();
        loop {
            if cancelled.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                bail!("操作已取消");
            }
            let count = file.read(&mut buffer).context("读取待哈希文件失败")?;
            if count == 0 {
                break;
            }
            hasher.update(&buffer[..count]);
        }
        Ok(())
    })?;
    let after = fs::symlink_metadata(path).context("复查待哈希文件信息失败")?;
    if after.file_type().is_symlink() || !after.is_file() || file_identity(&after)? != identity {
        bail!("读取期间文件发生变化，请重试");
    }
    let hash = format!("{:x}", hasher.finalize());
    cache.put(path.to_path_buf(), identity, hash.clone());
    Ok(hash)
}

fn collect_manifest_files(
    root: &Path,
    current: &Path,
    output: &mut Vec<(String, PathBuf, u64)>,
    cancelled: Option<&AtomicBool>,
) -> Result<()> {
    if cancelled.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
        bail!("操作已取消");
    }
    let mut entries = fs::read_dir(current)
        .with_context(|| format!("读取目录失败: {}", current.display()))?
        .collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());

    for entry in entries {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name == FAIL_MARKER_FILE {
            bail!("数据目录包含不合格标记，禁止上传");
        }
        if ignored_upload_entry(&name) {
            continue;
        }
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path)
            .with_context(|| format!("读取文件信息失败: {}", path.display()))?;
        if metadata.file_type().is_symlink() {
            bail!("数据目录包含符号链接，禁止上传");
        }
        if metadata.is_dir() {
            collect_manifest_files(root, &path, output, cancelled)?;
        } else if metadata.is_file() {
            // Match Go CreateManifest: retain *FIN.mcap files and exclude
            // auxiliary MCAP files such as *.SYNC.mcap from the upload package.
            if excluded_upload_mcap(&name) {
                continue;
            }
            let relative = path.strip_prefix(root)?.to_string_lossy().replace('\\', "/");
            output.push((relative, path, metadata.len()));
        } else {
            bail!("数据目录包含不支持的文件类型");
        }
    }
    Ok(())
}

pub fn create_manifest(directory: &Path, cancelled: Option<&AtomicBool>) -> Result<Vec<ManifestEntry>> {
    let root = directory.canonicalize().context("解析采集目录失败")?;
    let mut pending = Vec::new();
    collect_manifest_files(&root, &root, &mut pending, cancelled)?;
    let results = Mutex::new(Vec::with_capacity(pending.len()));
    let first_error = Mutex::new(None::<String>);

    let worker_count = pending.len().min(4).max(1);
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(worker_count)
        .build()
        .context("创建 Manifest 哈希线程池失败")?;
    pool.install(|| {
        pending.par_iter().for_each(|(relative, path, size)| {
            if cancelled.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                return;
            }
            if first_error.lock().expect("manifest error mutex poisoned").is_some() {
                return;
            }
            match compute_file_sha256(path, cancelled) {
                Ok(sha256) => results.lock().expect("manifest result mutex poisoned").push(
                    ManifestEntry {
                        path: relative.clone(),
                        size: *size,
                        sha256,
                    },
                ),
                Err(error) => {
                    let mut slot = first_error.lock().expect("manifest error mutex poisoned");
                    if slot.is_none() {
                        *slot = Some(error.to_string());
                    }
                }
            }
        });
    });

    if let Some(error) = first_error.into_inner().expect("manifest error mutex poisoned") {
        bail!("{error}");
    }
    if cancelled.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
        bail!("操作已取消");
    }
    let mut manifest = results.into_inner().expect("manifest result mutex poisoned");
    manifest.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(manifest)
}

pub fn compute_recording_identity(directory: &Path, final_file: &Path) -> Result<RecordingIdentity> {
    let root = directory.canonicalize().context("解析采集目录失败")?;
    let file = validate_upload_path(
        directory,
        &final_file
            .strip_prefix(directory)
            .context("主 FIN 文件不在采集目录内")?
            .to_string_lossy()
            .replace('\\', "/"),
    )?;
    let metadata = fs::metadata(&file)?;
    let modified_ns = metadata
        .modified()?
        .duration_since(UNIX_EPOCH)?
        .as_nanos();
    let record_path = root.join(QC_RECORD_FILE);
    let record_sha256 = match fs::symlink_metadata(&record_path) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() => {
            bail!("qc_record.json 不是普通文件");
        }
        Ok(_) => Some(compute_file_sha256(&record_path, None)?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    let relative = file.strip_prefix(&root)?.to_string_lossy().replace('\\', "/");
    Ok(RecordingIdentity {
        final_file: relative,
        size: metadata.len(),
        mtime_ms: modified_ns as f64 / 1_000_000.0,
        record_sha256,
    })
}

pub fn read_upload_receipt(directory: &Path, final_file: &Path) -> Result<Option<UploadReceipt>> {
    let path = directory.join(UPLOAD_RECEIPT_FILE);
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
            bail!("上传回执不是普通文件");
        }
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let _ = metadata;
    let receipt: UploadReceipt = serde_json::from_slice(&fs::read(&path)?)
        .context("解析上传回执失败")?;
    if receipt.status != "complete" || receipt.upload_id.is_empty() || receipt.prefix.is_empty() {
        return Ok(None);
    }
    let identity = compute_recording_identity(directory, final_file)?;
    if identity.final_file != receipt.identity.final_file
        || identity.size != receipt.identity.size
        || (identity.mtime_ms - receipt.identity.mtime_ms).abs() >= 1.0
        || identity.record_sha256 != receipt.identity.record_sha256
    {
        return Ok(None);
    }
    Ok(Some(receipt))
}

pub fn write_upload_receipt(
    directory: &Path,
    final_file: &Path,
    upload_id: &str,
    prefix: &str,
    completed_at: &str,
) -> Result<UploadReceipt> {
    if upload_id.trim().is_empty() {
        bail!("云端上传 ID 为空，不能写入上传回执");
    }
    if !valid_upload_prefix(prefix) {
        bail!("云端返回的 OSS 前缀无效，拒绝写入上传回执");
    }
    let identity = compute_recording_identity(directory, final_file)?;
    let receipt = UploadReceipt {
        status: "complete".to_owned(),
        upload_id: upload_id.to_owned(),
        prefix: prefix.to_owned(),
        completed_at: if completed_at.trim().is_empty() {
            chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
        } else {
            completed_at.to_owned()
        },
        identity,
    };
    let path = directory.join(UPLOAD_RECEIPT_FILE);
    let mut temp = tempfile::NamedTempFile::new_in(directory)
        .context("创建上传回执临时文件失败")?;
    serde_json::to_writer_pretty(&mut temp, &receipt)
        .context("序列化上传回执失败")?;
    use std::io::Write;
    temp.write_all(b"\n").context("写入上传回执换行失败")?;
    temp.as_file().sync_all().context("同步上传回执失败")?;
    temp.persist(&path)
        .map_err(|error| error.error)
        .context("保存上传回执失败")?;
    #[cfg(unix)]
    File::open(directory)
        .and_then(|directory| directory.sync_all())
        .context("同步上传回执目录失败")?;
    Ok(receipt)
}

pub fn manifest_equal_ignoring_meta(left: &[ManifestEntry], right: &[ManifestEntry]) -> bool {
    let without_meta = |entries: &[ManifestEntry]| {
        entries.iter().filter(|entry| entry.path != "meta.json")
            .cloned().collect::<Vec<_>>()
    };
    without_meta(left) == without_meta(right)
}

/// Restore only meta.json from the cloud's original accepted record.
/// The local version is backed up and verified against the pre-repair manifest first.
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

pub fn restore_cloud_metadata(
    directory: &Path,
    cloud_meta: &serde_json::Value,
    expected: &ManifestEntry,
    review_id: &str,
    fields: &[String],
) -> Result<()> {
    use std::io::Write;

    if expected.path != "meta.json" {
        bail!("云端元数据恢复缺少有效的 meta.json 清单");
    }
    let meta_path = validate_upload_path(directory, "meta.json")?;
    let before = fs::read(&meta_path).context("读取修复前 meta.json 失败")?;
    let before_hash = format!("{:x}", Sha256::digest(&before));
    if before.len() as u64 != expected.size || before_hash != expected.sha256 {
        bail!("修复前 meta.json 已发生变化，请重新扫描后重试");
    }

    let directory_name = directory.file_name().and_then(|value| value.to_str())
        .context("无法识别采集目录名称")?;
    if cloud_meta.get("episode-uuid").and_then(serde_json::Value::as_str)
        != Some(directory_name) || !cloud_meta.is_object() {
        bail!("云端原始 meta.json 与当前采集目录不匹配");
    }
    let mut after = serde_json::to_vec_pretty(cloud_meta).context("序列化云端原始 meta.json 失败")?;
    after.push(b'\n');
    let after_hash = format!("{:x}", Sha256::digest(&after));

    let recovery_dir = directory.join(".qc-cloud-recovery");
    match fs::symlink_metadata(&recovery_dir) {
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {}
        Ok(_) => bail!("元数据备份目录无效，拒绝覆盖"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir(&recovery_dir).context("创建元数据备份目录失败")?;
        }
        Err(error) => return Err(error).context("检查元数据备份目录失败"),
    };
    #[cfg(unix)]
    fs::set_permissions(&recovery_dir, fs::Permissions::from_mode(0o700))
        .context("设置元数据备份目录权限失败")?;

    let backup_path = recovery_dir.join(format!("meta-{before_hash}.json"));
    let mut backup_options = fs::OpenOptions::new();
    backup_options.write(true).create_new(true);
    match backup_options.open(&backup_path) {
        Ok(mut backup) => {
            #[cfg(unix)]
            backup.set_permissions(fs::Permissions::from_mode(0o600))
                .context("设置原始 meta.json 备份权限失败")?;
            backup.write_all(&before).context("写入原始 meta.json 备份失败")?;
            backup.sync_all().context("同步原始 meta.json 备份失败")?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let metadata = fs::symlink_metadata(&backup_path)
                .context("检查已有元数据备份失败")?;
            if metadata.file_type().is_symlink() || !metadata.is_file()
                || fs::read(&backup_path).context("读取已有元数据备份失败")? != before {
                bail!("已有元数据备份与原始文件不一致，拒绝继续恢复");
            }
        }
        Err(error) => return Err(error).context("创建原始 meta.json 备份失败"),
    }

    if fs::read(&meta_path).context("复查修复前 meta.json 失败")? != before {
        bail!("备份期间 meta.json 已发生变化，请重新扫描后重试");
    }
    let mut replacement = tempfile::NamedTempFile::new_in(directory)
        .context("创建恢复用临时文件失败")?;
    replacement.write_all(&after).context("写入恢复后的 meta.json 失败")?;
    replacement.as_file().sync_all().context("同步恢复后的 meta.json 失败")?;
    replacement.persist(&meta_path)
        .map_err(|error| error.error)
        .context("原子替换 meta.json 失败")?;

    let audit = serde_json::json!({
        "at": chrono::Utc::now().to_rfc3339(),
        "reviewId": review_id,
        "fields": fields,
        "source": "cloud-original-pass-review",
        "beforeSha256": before_hash,
        "afterSha256": after_hash,
        "backup": backup_path.file_name().and_then(|name| name.to_str()).unwrap_or_default(),
    });
    let audit_path = recovery_dir.join(format!("recovery-{before_hash}-{after_hash}.json"));
    let mut audit_file = tempfile::NamedTempFile::new_in(&recovery_dir)
        .context("创建元数据恢复审计临时文件失败")?;
    serde_json::to_writer_pretty(&mut audit_file, &audit)
        .context("序列化元数据恢复审计记录失败")?;
    audit_file.write_all(b"\n").context("写入元数据恢复审计换行失败")?;
    audit_file.as_file().sync_all().context("同步元数据恢复审计记录失败")?;
    match audit_file.persist_noclobber(&audit_path) {
        Ok(_) => {}
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.error).context("保存元数据恢复审计记录失败"),
    }
    Ok(())
}

pub fn manifest_equal(left: &[ManifestEntry], right: &[ManifestEntry]) -> bool {
    left == right
}

/// Validate the Go upload preflight contract before requesting cloud authorization.
/// A package must contain exactly one primary FIN MCAP plus both metadata files.
pub fn validate_upload_manifest(manifest: &[ManifestEntry]) -> Result<()> {
    use std::collections::HashSet;

    let mut fin_count = 0usize;
    let mut has_meta = false;
    let mut has_qc = false;
    let mut seen_paths = HashSet::with_capacity(manifest.len());

    for entry in manifest {
        let normalized = entry.path.replace('\\', "/");
        if normalized.is_empty()
            || normalized.starts_with('/')
            || normalized.split('/').any(|part| {
                part.is_empty()
                    || part == "."
                    || part == ".."
                    || part.contains(':')
            })
        {
            bail!("上传清单包含不安全的相对路径：{}", entry.path);
        }
        if !seen_paths.insert(normalized.clone()) {
            bail!("上传清单包含重复文件路径：{}", normalized);
        }
        if entry.sha256.len() != 64
            || !entry.sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            bail!("上传清单包含无效 SHA-256：{}", normalized);
        }

        let name = normalized.rsplit('/').next().unwrap_or(&normalized);
        if name.to_ascii_lowercase().ends_with("fin.mcap") {
            fin_count += 1;
        }
        if normalized == "meta.json" {
            has_meta = true;
        }
        if normalized == QC_RECORD_FILE {
            has_qc = true;
        }
    }

    if fin_count != 1 {
        bail!("合格采集目录必须包含唯一 FIN.mcap，禁止上传无关目录或多个采集目录的集合");
    }
    if !has_meta || !has_qc {
        bail!("数据目录缺少 meta.json 或 qc_record.json");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::Write, sync::atomic::AtomicBool};

    #[test]
    fn cloud_metadata_recovery_backs_up_and_audits_original() {
        let temp = tempfile::tempdir().unwrap();
        let directory = temp.path().join("episode-001");
        std::fs::create_dir(&directory).unwrap();
        let original = br#"{"episode-uuid":"episode-001","task-id":"wrong"}"#;
        std::fs::write(directory.join("meta.json"), original).unwrap();
        let expected = ManifestEntry {
            path: "meta.json".to_owned(),
            size: original.len() as u64,
            sha256: format!("{:x}", Sha256::digest(original)),
        };
        let cloud_meta = serde_json::json!({
            "episode-uuid": "episode-001",
            "task-id": "cloud-task",
        });

        restore_cloud_metadata(
            &directory, &cloud_meta, &expected, "review-1", &["task-id".to_owned()],
        ).unwrap();

        let restored: serde_json::Value =
            serde_json::from_slice(&std::fs::read(directory.join("meta.json")).unwrap()).unwrap();
        assert_eq!(restored["task-id"], "cloud-task");
        let backup_dir = directory.join(".qc-cloud-recovery");
        let backup = std::fs::read_dir(&backup_dir).unwrap()
            .filter_map(|entry| entry.ok())
            .find(|entry| entry.file_name().to_string_lossy().starts_with("meta-"))
            .unwrap();
        assert_eq!(std::fs::read(backup.path()).unwrap(), original);
        assert!(std::fs::read_dir(&backup_dir).unwrap().filter_map(|entry| entry.ok())
            .any(|entry| entry.file_name().to_string_lossy().starts_with("recovery-")));
    }

    #[test]
    fn cloud_metadata_recovery_rejects_changed_local_meta() {
        let temp = tempfile::tempdir().unwrap();
        let directory = temp.path().join("episode-002");
        std::fs::create_dir(&directory).unwrap();
        let original = br#"{"episode-uuid":"episode-002","task-id":"local"}"#;
        std::fs::write(directory.join("meta.json"), original).unwrap();
        let expected = ManifestEntry {
            path: "meta.json".to_owned(),
            size: original.len() as u64,
            sha256: "not-the-original-hash".to_owned(),
        };
        let cloud_meta = serde_json::json!({
            "episode-uuid": "episode-002",
            "task-id": "cloud-task",
        });
        assert!(restore_cloud_metadata(&directory, &cloud_meta, &expected, "review-2", &[])
            .is_err());
        assert_eq!(std::fs::read(directory.join("meta.json")).unwrap(), original);
        assert!(!directory.join(".qc-cloud-recovery").exists());
    }

    #[test]
    fn manifest_comparison_can_ignore_only_meta_json() {
        let left = vec![
            ManifestEntry { path: "meta.json".into(), size: 10, sha256: "old".into() },
            ManifestEntry { path: "record.FIN.mcap".into(), size: 20, sha256: "same".into() },
        ];
        let mut right = left.clone();
        right[0].sha256 = "new".into();
        assert!(manifest_equal_ignoring_meta(&left, &right));
        right[1].sha256 = "changed".into();
        assert!(!manifest_equal_ignoring_meta(&left, &right));
    }

    #[test]
    fn upload_part_plan_matches_go_threshold_and_parallel_steps() {
        let mib = 1024_u64 * 1024;
        assert_eq!(build_upload_part_plan(0, 12), UploadPartPlan {
            part_size: 0, part_count: 1, parallel: 1
        });
        assert_eq!(build_upload_part_plan(16 * mib, 12), UploadPartPlan {
            part_size: 16 * mib, part_count: 1, parallel: 1
        });
        assert_eq!(build_upload_part_plan(16 * mib + 1, 12), UploadPartPlan {
            part_size: 4 * mib, part_count: 5, parallel: 4
        });
        assert_eq!(build_upload_part_plan(1024 * mib, 12), UploadPartPlan {
            part_size: 4 * mib, part_count: 256, parallel: 8
        });
        assert_eq!(build_upload_part_plan(20 * 1024 * mib, 12), UploadPartPlan {
            part_size: 64 * mib, part_count: 320, parallel: 10
        });
        assert_eq!(build_upload_part_plan(1024 * mib, 3).parallel, 3);
    }

    #[test]
    fn adaptive_parallel_boundaries_match_go_staircase() {
        let mib = 1024_u64 * 1024;
        let part_size = 17 * mib;
        let cases = [
            (1_u64, 1_u32),
            (2, 2),
            (3, 2),
            (4, 4),
            (20, 4),
            (21, 8),
            (300, 8),
            (301, 10),
            (500, 10),
            (501, 12),
        ];
        for (part_count, expected) in cases {
            let file_size = part_count * part_size;
            assert_eq!(
                calc_adaptive_parallel(file_size, part_size, 12),
                expected,
                "part_count={part_count}",
            );
        }
        assert_eq!(calc_adaptive_parallel(21 * part_size, part_size, 3), 3);
    }

    #[test]
    fn adaptive_part_size_respects_alignment_and_oss_part_limit() {
        let file_size = 1024_u64 * 1024 * 1024 * 1024;
        let part_size = calc_adaptive_part_size(file_size);
        assert_eq!(part_size % (1024 * 1024), 0);
        assert!(part_size >= ADAPTIVE_MIN_PART_SIZE);
        assert!(part_size <= ADAPTIVE_HARD_MAX_PART_SIZE);
        assert!(ceil_div(file_size, part_size) < OSS_MAX_UPLOAD_PARTS);
    }

    #[test]
    fn writes_and_validates_upload_receipt_atomically() {
        let temp = tempfile::tempdir().unwrap();
        let final_file = temp.path().join("data.FIN.mcap");
        std::fs::write(&final_file, b"mcap payload").unwrap();
        let receipt = write_upload_receipt(
            temp.path(),
            &final_file,
            "upload-1",
            "supplier/task/episode/",
            "2026-12-18T06:00:00Z",
        ).unwrap();
        assert_eq!(receipt.status, "complete");
        let restored = read_upload_receipt(temp.path(), &final_file).unwrap().unwrap();
        assert_eq!(restored.status, receipt.status);
        assert_eq!(restored.upload_id, receipt.upload_id);
        assert_eq!(restored.prefix, receipt.prefix);
        assert_eq!(restored.completed_at, receipt.completed_at);
        assert_eq!(restored.identity.final_file, receipt.identity.final_file);
        assert_eq!(restored.identity.size, receipt.identity.size);
        assert_eq!(restored.identity.record_sha256, receipt.identity.record_sha256);
        assert!((restored.identity.mtime_ms - receipt.identity.mtime_ms).abs() < 0.001);
    }

    #[test]
    fn validates_two_level_episode_id() {
        let root = Path::new("/data/task/episode-1");
        assert!(validate_episode_id("task/episode-1", "episode-1", root).is_ok());
        assert!(validate_episode_id("task/../episode-1", "episode-1", root).is_err());
        assert!(validate_episode_id("task/episode-1/extra", "episode-1", root).is_err());
    }

    #[test]
    fn validates_upload_prefix() {
        for valid in ["supplier/task/episode/", "a/"] {
            assert!(valid_upload_prefix(valid), "{valid}");
        }
        for invalid in ["", "/", "/a/", "a", "a//b/", "a/../b/", "a\\b/", "a:b/"] {
            assert!(!valid_upload_prefix(invalid), "{invalid}");
        }
    }

    #[test]
    fn hash_cache_zero_capacity_uses_go_default_capacity() {
        let cache = HashCache::new(0);
        let temp = tempfile::tempdir().unwrap();
        for index in 0..2049 {
            let path = temp.path().join(format!("{index}.bin"));
            cache.put(path, FileIdentity { size: 1, modified_ns: index }, index.to_string());
        }
        let entries = cache.entries.lock().unwrap();
        assert_eq!(entries.len(), 2048);
    }

    #[test]
    fn upload_manifest_requires_one_fin_and_both_metadata_files() {
        let entry = |path: &str| ManifestEntry {
            path: path.to_owned(), size: 1, sha256: "0".repeat(64)
        };
        let valid = [
            entry("record.FIN.mcap"),
            entry("meta.json"),
            entry("qc_record.json"),
        ];
        assert!(validate_upload_manifest(&valid).is_ok());

        let missing_fin = [entry("meta.json"), entry("qc_record.json")];
        assert!(validate_upload_manifest(&missing_fin).is_err());

        let duplicate_fin = [
            entry("record.FIN.mcap"), entry("other.fin.MCAP"),
            entry("meta.json"), entry("qc_record.json"),
        ];
        assert!(validate_upload_manifest(&duplicate_fin).is_err());

        let missing_metadata = [entry("record.FIN.mcap"), entry("meta.json")];
        assert!(validate_upload_manifest(&missing_metadata).is_err());
    }

    #[test]
    fn upload_manifest_rejects_unsafe_duplicate_paths_and_invalid_hashes() {
        let entry = |path: &str, sha256: &str| ManifestEntry {
            path: path.to_owned(), size: 1, sha256: sha256.to_owned()
        };
        let hash = "a".repeat(64);
        let valid = [
            entry("record.FIN.mcap", &hash),
            entry("meta.json", &hash),
            entry("qc_record.json", &hash),
        ];
        assert!(validate_upload_manifest(&valid).is_ok());

        for unsafe_path in ["../record.FIN.mcap", "/record.FIN.mcap", "a//record.FIN.mcap", "C:/record.FIN.mcap"] {
            let invalid = [
                entry(unsafe_path, &hash),
                entry("meta.json", &hash),
                entry("qc_record.json", &hash),
            ];
            assert!(validate_upload_manifest(&invalid).is_err(), "{unsafe_path}");
        }

        let duplicate = [
            entry("record.FIN.mcap", &hash),
            entry("folder/../record.FIN.mcap", &hash),
            entry("meta.json", &hash),
            entry("qc_record.json", &hash),
        ];
        assert!(validate_upload_manifest(&duplicate).is_err());

        let bad_hash = [
            entry("record.FIN.mcap", "not-a-hash"),
            entry("meta.json", &hash),
            entry("qc_record.json", &hash),
        ];
        assert!(validate_upload_manifest(&bad_hash).is_err());
    }

    #[test]
    fn manifest_excludes_non_fin_mcap_files_like_go() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("record.FIN.mcap"), b"fin").unwrap();
        fs::write(temp.path().join("record.SYNC.mcap"), b"sync").unwrap();
        fs::write(temp.path().join("record.mcap"), b"other").unwrap();
        fs::write(temp.path().join("meta.json"), b"{}").unwrap();

        let manifest = create_manifest(temp.path(), None).unwrap();
        let paths = manifest.iter().map(|entry| entry.path.as_str()).collect::<Vec<_>>();
        assert!(paths.contains(&"record.FIN.mcap"));
        assert!(paths.contains(&"meta.json"));
        assert!(!paths.contains(&"record.SYNC.mcap"));
        assert!(!paths.contains(&"record.mcap"));
    }

    #[test]
    fn creates_sorted_manifest_and_hashes_contents() {
        let temp = tempfile::tempdir().unwrap();
        fs::create_dir_all(temp.path().join("nested")).unwrap();
        fs::write(temp.path().join("z.txt"), b"z").unwrap();
        fs::write(temp.path().join("nested/a.txt"), b"a").unwrap();
        fs::write(temp.path().join(".hidden"), b"ignored").unwrap();
        let manifest = create_manifest(temp.path(), None).unwrap();
        assert_eq!(manifest.iter().map(|entry| entry.path.as_str()).collect::<Vec<_>>(),
            vec!["nested/a.txt", "z.txt"]);
        assert_eq!(manifest[0].sha256, "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb");
    }

    #[test]
    fn rejects_symlinks_and_fail_marker() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("bad.txt"), b"bad").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(temp.path().join("bad.txt"), temp.path().join("link")).unwrap();
        #[cfg(unix)]
        assert!(create_manifest(temp.path(), None).is_err());
        fs::remove_file(temp.path().join("bad.txt")).unwrap();
        fs::write(temp.path().join(FAIL_MARKER_FILE), b"").unwrap();
        assert!(create_manifest(temp.path(), None).is_err());
    }

    #[test]
    fn cancellation_is_observed() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("data.bin"), vec![1u8; 64]).unwrap();
        let cancelled = AtomicBool::new(true);
        assert!(create_manifest(temp.path(), Some(&cancelled)).is_err());
    }

    #[test]
    fn receipt_identity_roundtrip() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("data.FIN.mcap");
        let mut handle = File::create(&file).unwrap();
        handle.write_all(b"mcap").unwrap();
        drop(handle);
        let identity = compute_recording_identity(temp.path(), &file).unwrap();
        assert_eq!(identity.final_file, "data.FIN.mcap");
        assert_eq!(identity.size, 4);
        assert_eq!(identity.record_sha256, None);
    }
}
