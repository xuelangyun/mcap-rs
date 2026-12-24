//! Durable OSS multipart checkpoint metadata.
//!
//! OSS file transfer with durable multipart checkpoints and remote reconciliation.

use anyhow::{bail, Context, Result};
use futures_util::{future::BoxFuture, stream::FuturesUnordered};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::{Duration, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, SeekFrom},
    sync::{Mutex as AsyncMutex, Semaphore},
};

static SHARED_OSS_HTTP_CLIENT: OnceLock<reqwest::Client> = OnceLock::new();

fn shared_oss_http_client() -> reqwest::Client {
    SHARED_OSS_HTTP_CLIENT
        .get_or_init(|| {
            reqwest::Client::builder()
                .http1_only()
                .connect_timeout(Duration::from_secs(10))
                .pool_max_idle_per_host(128)
                .pool_idle_timeout(Duration::from_secs(90))
                .build()
                .expect("初始化共享 OSS HTTP 连接池失败")
        })
        .clone()
}

#[derive(Clone)]
struct SharedOssHttpClient {
    client: reqwest::Client,
}

#[async_trait::async_trait]
impl aliyun_oss::http::client::HttpClient for SharedOssHttpClient {
    async fn send(
        &self,
        request: aliyun_oss::http::client::HttpRequest,
    ) -> aliyun_oss::error::Result<aliyun_oss::http::client::HttpResponse> {
        use aliyun_oss::error::OssError;
        use aliyun_oss::http::client::HttpResponse;

        let mut builder = self.client.request(request.method, &request.uri);
        for (name, value) in request.headers.iter() {
            builder = builder.header(name, value);
        }
        if let Some(body) = request.body {
            builder = builder.body(body);
        }

        let response = builder.send().await.map_err(OssError::transport)?;
        let status = response.status();
        let headers = response.headers().clone();
        let body = response.bytes().await.map_err(OssError::transport)?;
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }
}

const UPLOAD_BUFFER_UNIT_BYTES: u64 = 4 * 1024 * 1024;
const UPLOAD_BUFFER_BUDGET_BYTES: u64 = 512 * 1024 * 1024;
const UPLOAD_BUFFER_PERMITS: usize =
    (UPLOAD_BUFFER_BUDGET_BYTES / UPLOAD_BUFFER_UNIT_BYTES) as usize;
static UPLOAD_BUFFER_SEMAPHORE: OnceLock<Arc<Semaphore>> = OnceLock::new();

/// Reserve shared process-wide capacity before allocating an upload request body.
/// A single part larger than the target budget reserves all permits exclusively;
/// normal-sized parts share the 512 MiB aggregate buffer budget.
fn upload_buffer_permits(bytes: u64) -> u32 {
    bytes
        .div_ceil(UPLOAD_BUFFER_UNIT_BYTES)
        .max(1)
        .min(UPLOAD_BUFFER_PERMITS as u64) as u32
}

async fn acquire_upload_buffer(bytes: u64) -> Result<tokio::sync::OwnedSemaphorePermit> {
    let semaphore = UPLOAD_BUFFER_SEMAPHORE
        .get_or_init(|| Arc::new(Semaphore::new(UPLOAD_BUFFER_PERMITS)));
    Arc::clone(semaphore)
        .acquire_many_owned(upload_buffer_permits(bytes))
        .await
        .context("等待 OSS 上传缓冲区配额失败")
}

const CHECKPOINT_VERSION: u32 = 2;
const CHECKPOINT_SUFFIX: &str = ".oss-upload.json";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompletedPart {
    pub part_number: u32,
    pub etag: String,
    pub size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadCheckpoint {
    pub version: u32,
    pub local_path: String,
    pub file_size: u64,
    pub modified_ns: u128,
    pub bucket: String,
    pub object_key: String,
    pub upload_id: String,
    #[serde(default)]
    pub source_sha256: String,
    pub part_size: u64,
    #[serde(default)]
    pub completed_parts: BTreeMap<u32, CompletedPart>,
}

fn is_valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

impl UploadCheckpoint {
    pub fn new(
        local_path: &Path,
        bucket: &str,
        object_key: &str,
        upload_id: &str,
        source_sha256: &str,
        part_size: u64,
    ) -> Result<Self> {
        if bucket.trim().is_empty()
            || object_key.trim().is_empty()
            || upload_id.trim().is_empty()
            || !is_valid_sha256(source_sha256)
            || part_size == 0
        {
            bail!("OSS checkpoint 参数不完整");
        }
        let canonical = local_path
            .canonicalize()
            .with_context(|| format!("解析上传文件路径失败: {}", local_path.display()))?;
        let metadata = fs::metadata(&canonical)?;
        if !metadata.is_file() {
            bail!("上传源不是普通文件: {}", canonical.display());
        }
        let modified_ns = metadata
            .modified()?
            .duration_since(UNIX_EPOCH)
            .context("文件修改时间早于 Unix epoch")?
            .as_nanos();
        Ok(Self {
            version: CHECKPOINT_VERSION,
            local_path: canonical.to_string_lossy().into_owned(),
            file_size: metadata.len(),
            modified_ns,
            bucket: bucket.to_owned(),
            object_key: object_key.to_owned(),
            upload_id: upload_id.to_owned(),
            source_sha256: source_sha256.trim().to_ascii_lowercase(),
            part_size,
            completed_parts: BTreeMap::new(),
        })
    }

    /// Rejects stale checkpoints when the source file or remote upload identity changes.
    pub fn validate(
        &self,
        local_path: &Path,
        bucket: &str,
        object_key: &str,
        source_sha256: &str,
        part_size: u64,
    ) -> Result<()> {
        if self.version != CHECKPOINT_VERSION {
            bail!("不支持的 OSS checkpoint 版本");
        }
        let canonical = local_path
            .canonicalize()
            .with_context(|| format!("解析上传文件路径失败: {}", local_path.display()))?;
        let metadata = fs::metadata(&canonical)?;
        let modified_ns = metadata
            .modified()?
            .duration_since(UNIX_EPOCH)?
            .as_nanos();
        if !metadata.is_file()
            || self.local_path != canonical.to_string_lossy()
            || self.file_size != metadata.len()
            || self.modified_ns != modified_ns
            || self.bucket != bucket
            || self.object_key != object_key
            || !is_valid_sha256(source_sha256)
            || self.source_sha256 != source_sha256.trim().to_ascii_lowercase()
            || self.part_size != part_size
            || self.upload_id.trim().is_empty()
        {
            bail!("OSS checkpoint 与当前文件或上传任务不匹配");
        }
        Ok(())
    }

    /// Record a part only after OSS has acknowledged it and returned a non-empty ETag.
    pub fn record_part(&mut self, part_number: u32, etag: &str, size: u64) -> Result<()> {
        if part_number == 0 || etag.trim().is_empty() || size == 0 {
            bail!("OSS 已完成分片信息无效");
        }
        self.completed_parts.insert(
            part_number,
            CompletedPart {
                part_number,
                etag: etag.trim().to_owned(),
                size,
            },
        );
        Ok(())
    }

    /// Return the contiguous acknowledged byte count from part 1.
    /// A short final part is counted only when it is the last part.
    pub fn contiguous_bytes(&self) -> u64 {
        let mut total = 0_u64;
        let mut expected = 1_u32;
        for part in self.completed_parts.values() {
            if part.part_number != expected {
                break;
            }
            total = total.saturating_add(part.size);
            expected = expected.saturating_add(1);
        }
        total.min(self.file_size)
    }

    /// Keep only locally acknowledged parts that still match OSS ListParts.
    /// Remote-only parts are deliberately excluded from CompleteMultipartUpload.
    pub fn reconcile_remote_parts(
        &mut self,
        remote_parts: &[RemotePart],
    ) -> Result<u64> {
        self.validate_parts()?;
        let remote = remote_parts.iter()
            .map(|part| (part.part_number, (part.etag.as_str(), part.size)))
            .collect::<BTreeMap<_, _>>();
        self.completed_parts.retain(|number, local| {
            remote.get(number).is_some_and(|(etag, size)| {
                *etag == local.etag && *size == local.size
            })
        });
        self.validate_parts()?;
        Ok(self.contiguous_bytes())
    }

    pub fn validate_parts(&self) -> Result<()> {
        // Checkpoint files are local, durable state and may be truncated or
        // manually edited. Reject invalid divisors before div_ceil to avoid
        // panicking the upload worker while recovering a task.
        if self.part_size == 0 {
            bail!("OSS checkpoint 分片大小不能为 0");
        }
        let part_count = self.file_size.div_ceil(self.part_size);
        for (&number, part) in &self.completed_parts {
            if number == 0 || number != part.part_number || number as u64 > part_count {
                bail!("OSS checkpoint 分片编号越界");
            }
            let expected_size = if number as u64 == part_count {
                self.file_size - self.part_size.saturating_mul(part_count.saturating_sub(1))
            } else {
                self.part_size
            };
            if part.size != expected_size || part.etag.trim().is_empty() {
                bail!("OSS checkpoint 分片大小或 ETag 无效");
            }
        }
        Ok(())
    }
}

pub fn checkpoint_path(directory: &Path, local_path: &Path, object_key: &str) -> Result<PathBuf> {
    use sha2::{Digest, Sha256};
    let canonical = local_path
        .canonicalize()
        .with_context(|| format!("解析上传文件路径失败: {}", local_path.display()))?;
    let mut digest = Sha256::new();
    digest.update(canonical.to_string_lossy().as_bytes());
    digest.update([0]);
    digest.update(object_key.as_bytes());
    let name = format!("{:x}{}", digest.finalize(), CHECKPOINT_SUFFIX);
    Ok(directory.join(name))
}

pub fn load_checkpoint(path: &Path) -> Result<UploadCheckpoint> {
    let metadata = fs::symlink_metadata(path)
        .with_context(|| format!("读取 OSS checkpoint 失败: {}", path.display()))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        bail!("OSS checkpoint 必须是普通文件");
    }
    let checkpoint: UploadCheckpoint =
        serde_json::from_slice(&fs::read(path)?).context("解析 OSS checkpoint 失败")?;
    checkpoint.validate_parts()?;
    Ok(checkpoint)
}

/// Atomic replace: a crash leaves either the previous valid checkpoint or the new one.
pub fn save_checkpoint(path: &Path, checkpoint: &UploadCheckpoint) -> Result<()> {
    checkpoint.validate_parts()?;
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)
        .with_context(|| format!("创建 OSS checkpoint 目录失败: {}", parent.display()))?;
    let mut temp = tempfile::NamedTempFile::new_in(parent)
        .context("创建 OSS checkpoint 临时文件失败")?;
    serde_json::to_writer_pretty(&mut temp, checkpoint)
        .context("序列化 OSS checkpoint 失败")?;
    use std::io::Write;
    temp.write_all(b"\n").context("写入 OSS checkpoint 换行失败")?;
    temp.as_file().sync_all().context("同步 OSS checkpoint 失败")?;
    temp.persist(path)
        .map_err(|error| error.error)
        .with_context(|| format!("保存 OSS checkpoint 失败: {}", path.display()))?;
    #[cfg(unix)]
    fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .with_context(|| format!("同步 OSS checkpoint 目录失败: {}", parent.display()))?;
    Ok(())
}

pub fn remove_checkpoint(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).context("删除 OSS checkpoint 失败"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_buffer_reservations_are_weighted_and_capped() {
        assert_eq!(upload_buffer_permits(0), 1);
        assert_eq!(upload_buffer_permits(1), 1);
        assert_eq!(upload_buffer_permits(UPLOAD_BUFFER_UNIT_BYTES), 1);
        assert_eq!(upload_buffer_permits(UPLOAD_BUFFER_UNIT_BYTES + 1), 2);
        assert_eq!(upload_buffer_permits(64 * 1024 * 1024), 16);
        assert_eq!(upload_buffer_permits(UPLOAD_BUFFER_BUDGET_BYTES), UPLOAD_BUFFER_PERMITS as u32);
        assert_eq!(upload_buffer_permits(UPLOAD_BUFFER_BUDGET_BYTES * 4), UPLOAD_BUFFER_PERMITS as u32);
    }

    #[test]
    fn checkpoint_roundtrip_and_identity_validation() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("record.mcap");
        fs::write(&source, vec![7_u8; 10]).unwrap();
        let mut checkpoint =
            UploadCheckpoint::new(&source, "bucket", "prefix/record.mcap", "upload-1", &"a".repeat(64), 4)
                .unwrap();
        checkpoint.record_part(1, "\"etag-1\"", 4).unwrap();
        checkpoint.record_part(2, "\"etag-2\"", 4).unwrap();
        assert_eq!(checkpoint.contiguous_bytes(), 8);
        checkpoint.validate_parts().unwrap();

        let path = checkpoint_path(&temp.path().join("checkpoints"), &source, "prefix/record.mcap")
            .unwrap();
        save_checkpoint(&path, &checkpoint).unwrap();
        let loaded = load_checkpoint(&path).unwrap();
        assert_eq!(loaded, checkpoint);
        loaded
            .validate(&source, "bucket", "prefix/record.mcap", &"a".repeat(64), 4)
            .unwrap();
        assert!(loaded.validate(&source, "other-bucket", "prefix/record.mcap", &"a".repeat(64), 4).is_err());
        assert!(loaded.validate(&source, "bucket", "prefix/record.mcap", &"b".repeat(64), 4).is_err());
    }

    #[test]
    fn legacy_checkpoint_without_source_hash_loads_as_untrusted() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("record.mcap");
        fs::write(&source, vec![1_u8; 10]).unwrap();
        let checkpoint = UploadCheckpoint::new(
            &source, "bucket", "key", "upload-legacy", &"a".repeat(64), 4,
        ).unwrap();
        let mut legacy = serde_json::to_value(checkpoint).unwrap();
        legacy["version"] = serde_json::json!(1);
        legacy.as_object_mut().unwrap().remove("sourceSha256");
        let path = temp.path().join("legacy-checkpoint.json");
        fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();

        let loaded = load_checkpoint(&path).unwrap();
        assert_eq!(loaded.version, 1);
        assert!(loaded.source_sha256.is_empty());
    }

    #[test]
    fn rejects_non_contiguous_and_invalid_parts() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("record.mcap");
        fs::write(&source, vec![1_u8; 10]).unwrap();
        let mut checkpoint =
            UploadCheckpoint::new(&source, "bucket", "key", "upload-1", &"a".repeat(64), 4).unwrap();
        checkpoint.record_part(2, "etag-2", 4).unwrap();
        assert_eq!(checkpoint.contiguous_bytes(), 0);
        assert!(checkpoint.validate_parts().is_ok());
        checkpoint.record_part(3, "etag-3", 2).unwrap();
        assert!(checkpoint.validate_parts().is_ok());
        checkpoint.record_part(4, "etag-4", 1).unwrap();
        assert!(checkpoint.validate_parts().is_err());
    }

    #[test]
    fn reconciliation_keeps_only_matching_local_parts() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("record.mcap");
        fs::write(&source, vec![1_u8; 10]).unwrap();
        let mut checkpoint =
            UploadCheckpoint::new(&source, "bucket", "key", "upload-1", &"a".repeat(64), 4).unwrap();
        checkpoint.record_part(1, "etag-1", 4).unwrap();
        checkpoint.record_part(2, "etag-2", 4).unwrap();
        checkpoint.record_part(3, "etag-3", 2).unwrap();

        let remote = vec![
            RemotePart { part_number: 1, etag: "etag-1".into(), size: 4 },
            RemotePart { part_number: 2, etag: "wrong-etag".into(), size: 4 },
            RemotePart { part_number: 3, etag: "etag-3".into(), size: 2 },
            RemotePart { part_number: 4, etag: "remote-only".into(), size: 1 },
        ];
        assert_eq!(checkpoint.reconcile_remote_parts(&remote).unwrap(), 4);
        assert_eq!(checkpoint.completed_parts.len(), 2);
        assert!(checkpoint.completed_parts.contains_key(&1));
        assert!(!checkpoint.completed_parts.contains_key(&2));
        assert!(checkpoint.completed_parts.contains_key(&3));
    }

    #[test]
    fn recognizes_expired_multipart_upload_ids() {
        assert!(is_no_such_upload_error(&anyhow::anyhow!("OSS error: NoSuchUpload")));
        assert!(!is_no_such_upload_error(&anyhow::anyhow!("RequestTimeout")));
    }

    #[test]
    fn sts_expiry_is_not_retried_as_a_transient_upload_error() {
        assert!(is_sts_expired_error(&anyhow::anyhow!("OSS error: SecurityTokenExpired")));
        assert!(is_sts_expired_error(&anyhow::anyhow!("InvalidSecurityToken")));
        assert!(is_sts_expired_error(&anyhow::anyhow!("InvalidAccessKeyId")));
        assert!(!is_sts_expired_error(&anyhow::anyhow!("RequestTimeout")));
    }

    #[test]
    fn rejects_zero_part_size_checkpoint_without_panicking() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("record.mcap");
        fs::write(&source, b"data").unwrap();
        let mut checkpoint =
            UploadCheckpoint::new(&source, "bucket", "key", "upload-1", &"a".repeat(64), 4).unwrap();
        checkpoint.part_size = 0;
        assert!(checkpoint.validate_parts().is_err());

        let path = temp.path().join("invalid-checkpoint.json");
        fs::write(&path, serde_json::to_vec(&checkpoint).unwrap()).unwrap();
        assert!(load_checkpoint(&path).is_err());
        assert!(save_checkpoint(&path, &checkpoint).is_err());
    }

    #[test]
    fn rejects_modified_source_file() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("record.mcap");
        fs::write(&source, b"before").unwrap();
        let checkpoint =
            UploadCheckpoint::new(&source, "bucket", "key", "upload-1", &"a".repeat(64), 4).unwrap();
        fs::write(&source, b"changed size").unwrap();
        assert!(checkpoint.validate(&source, "bucket", "key", &"a".repeat(64), 4).is_err());
    }
}


/// Metadata returned by OSS ListParts. The local checkpoint must still
/// provide the ETag used by CompleteMultipartUpload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemotePart {
    pub part_number: u32,
    pub etag: String,
    pub size: u64,
}

/// Find the user SHA-256 metadata regardless of whether the SDK preserves
/// the HTTP header prefix. The Go SDK exposes the normalized "sha256" key.
fn find_sha256_metadata<'a>(
    metadata: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Option<&'a str> {
    metadata.into_iter()
        .find(|(name, _)| {
            name.eq_ignore_ascii_case("sha256")
                || name.eq_ignore_ascii_case("x-oss-meta-sha256")
        })
        .map(|(_, value)| value.trim())
}

/// Authenticated OSS transfer adapter with bounded per-file part scheduling.
pub struct OssTransferClient {
    client: aliyun_oss::client::OSSClient,
    bucket: String,
}

impl OssTransferClient {
    pub fn new(
        endpoint: &str,
        region: &str,
        bucket: &str,
        credentials: &crate::cloud_auth::StsCredentials,
    ) -> Result<Self> {
        use aliyun_oss::{
            client::OSSClient,
            config::credentials::{Credentials, StaticCredentialsProvider},
            types::region::Region,
        };

        if bucket.trim().is_empty()
            || credentials.access_key_id.trim().is_empty()
            || credentials.access_key_secret.trim().is_empty()
        {
            bail!("OSS Bucket 或 STS 凭据为空");
        }

        let (endpoint, region) = normalize_oss_endpoint(endpoint, region)?;
        let mut builder = Credentials::builder()
            .access_key_id(credentials.access_key_id.trim())
            .access_key_secret(credentials.access_key_secret.trim());
        if !credentials.security_token.trim().is_empty() {
            builder = builder.security_token(credentials.security_token.trim());
        }
        let provider = StaticCredentialsProvider::new(builder.build()?);
        let client = OSSClient::builder()
            .region(Region::custom(endpoint.clone(), region))
            .endpoint(endpoint)
            .credentials_provider(provider)
            .http_client(SharedOssHttpClient { client: shared_oss_http_client() })
            .build()
            .context("初始化阿里云 OSS 客户端失败")?;

        Ok(Self {
            client,
            bucket: bucket.trim().to_owned(),
        })
    }

    /// Check whether an already-uploaded object matches the local manifest.
    /// `None` means OSS returned 404; other errors are surfaced.
    pub async fn object_matches(&self, key: &str, size: u64, sha256: &str) -> Result<Option<bool>> {
        use aliyun_oss::error::OssErrorKind;

        match self.client.bucket(&self.bucket)?.head_object(key)?.send().await {
            Ok(output) => {
                let remote_sha256 = find_sha256_metadata(
                    output.metadata.iter().map(|(name, value)| (name.as_str(), value.as_str()))
                );
                Ok(Some(output.content_length == Some(size)
                    && remote_sha256.is_some_and(|value| value.eq_ignore_ascii_case(sha256))))
            }
            Err(error) => {
                let missing = matches!(
                    &error.kind,
                    OssErrorKind::ServiceError(service) if service.status_code == 404
                );
                if missing {
                    Ok(None)
                } else {
                    Err(error).context("OSS HeadObject 校验失败")
                }
            }
        }
    }

    /// Direct PUT for files selected by the Go-compatible small-file policy.
    pub async fn put_bytes(&self, key: &str, body: bytes::Bytes, sha256: &str) -> Result<()> {
        if key.trim().is_empty() {
            bail!("OSS Object Key 不能为空");
        }
        if sha256.trim().is_empty() {
            bail!("上传文件 SHA-256 不能为空");
        }
        self.client
            .bucket(&self.bucket)?
            .put_object(key)?
            .body(body)
            .metadata("sha256", sha256.trim())
            .send()
            .await
            .context("OSS PutObject 失败")?;
        Ok(())
    }

    async fn put_bytes_with_retry(
        &self,
        key: &str,
        body: bytes::Bytes,
        sha256: &str,
        on_traffic: &Option<Arc<dyn Fn(u64) + Send + Sync>>,
    ) -> Result<()> {
        let mut last_error = None;
        for attempt in 0..3_u64 {
            match self.put_bytes(key, body.clone(), sha256).await {
                Ok(()) => {
                    // The SDK exposes no streaming progress hook; count completed
                    // request bodies here rather than counting bytes for requests
                    // that may have failed before reaching OSS.
                    if let Some(callback) = on_traffic {
                        callback(body.len() as u64);
                    }
                    return Ok(());
                }
                Err(error) if is_sts_expired_error(&error) => return Err(error),
                Err(error) => {
                    last_error = Some(error);
                    if attempt < 2 {
                        tokio::time::sleep(std::time::Duration::from_millis((attempt + 1) * 300)).await;
                    }
                }
            }
        }
        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("OSS PutObject 重试失败")))
    }

    async fn upload_part_with_retry(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u32,
        body: bytes::Bytes,
        on_traffic: &Option<Arc<dyn Fn(u64) + Send + Sync>>,
    ) -> Result<String> {
        let mut last_error = None;
        for attempt in 0..3_u64 {
            match self.upload_part(key, upload_id, part_number, body.clone()).await {
                Ok(etag) => {
                    // See put_bytes_with_retry: this is acknowledged request-body
                    // volume, not a byte-accurate wire meter.
                    if let Some(callback) = on_traffic {
                        callback(body.len() as u64);
                    }
                    return Ok(etag);
                }
                Err(error) if is_sts_expired_error(&error) => return Err(error),
                Err(error) => {
                    last_error = Some(error);
                    if attempt < 2 {
                        tokio::time::sleep(std::time::Duration::from_millis((attempt + 1) * 300)).await;
                    }
                }
            }
        }
        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("OSS UploadPart 重试失败: part={part_number}")))
    }

    pub async fn initiate_multipart(&self, key: &str, sha256: &str) -> Result<String> {
        if key.trim().is_empty() || sha256.trim().is_empty() {
            bail!("OSS Multipart 初始化参数不完整");
        }
        let result = self
            .client
            .bucket(&self.bucket)?
            .initiate_multipart_upload(key)?
            .metadata("sha256", sha256.trim())
            .send()
            .await
            .context("OSS InitiateMultipartUpload 失败")?;
        if result.upload_id.trim().is_empty() {
            bail!("OSS InitiateMultipartUpload 未返回 UploadId");
        }
        Ok(result.upload_id)
    }

    pub async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u32,
        body: bytes::Bytes,
    ) -> Result<String> {
        if key.trim().is_empty() || upload_id.trim().is_empty() {
            bail!("OSS UploadPart 参数不完整");
        }
        if !(1..=10_000).contains(&part_number) || body.is_empty() {
            bail!("OSS UploadPart 分片编号或内容无效");
        }
        let result = self
            .client
            .bucket(&self.bucket)?
            .upload_part(key, upload_id, part_number)?
            .body(body)
            .send()
            .await
            .with_context(|| format!("OSS UploadPart 第 {part_number} 片失败"))?;
        if result.etag.trim().is_empty() {
            bail!("OSS UploadPart 未返回 ETag: part={part_number}");
        }
        Ok(result.etag)
    }

    pub async fn complete_multipart(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[(u32, String)],
    ) -> Result<()> {
        if key.trim().is_empty() || upload_id.trim().is_empty() || parts.is_empty() {
            bail!("OSS CompleteMultipartUpload 参数不完整");
        }
        let mut ordered = parts.to_vec();
        ordered.sort_unstable_by_key(|(number, _)| *number);
        for (index, (number, etag)) in ordered.iter().enumerate() {
            if *number as usize != index + 1 || etag.trim().is_empty() {
                bail!("OSS CompleteMultipartUpload 分片序号不连续或 ETag 为空");
            }
        }
        let mut request = self
            .client
            .bucket(&self.bucket)?
            .complete_multipart_upload(key, upload_id)?;
        for (number, etag) in ordered {
            request = request.part(number as i32, etag);
        }
        request
            .send()
            .await
            .context("OSS CompleteMultipartUpload 失败")?;
        Ok(())
    }

    /// Fetch every remote multipart part, following OSS ListParts pagination.
    /// Local checkpoint ETags remain the source of truth when completing an upload.
    pub async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<RemotePart>> {
        if key.trim().is_empty() || upload_id.trim().is_empty() {
            bail!("OSS ListParts 参数不完整");
        }

        let bucket = self.client.bucket(&self.bucket)?;
        let mut marker = 0_i32;
        let mut output = Vec::new();
        loop {
            let page = bucket
                .list_parts(key, upload_id)?
                .max_parts(1000)
                .part_number_marker(marker)
                .send()
                .await
                .context("OSS ListParts 失败")?;
            output.extend(page.parts.into_iter().map(|part| RemotePart {
                part_number: part.part_number as u32,
                etag: part.etag,
                size: part.size,
            }));
            if !page.is_truncated {
                break;
            }
            let next = page.next_part_number_marker.parse::<i32>()
                .context("OSS ListParts 返回无效分页标记")?;
            if next <= marker {
                bail!("OSS ListParts 分页标记没有前进");
            }
            marker = next;
        }
        output.sort_unstable_by_key(|part| part.part_number);
        Ok(output)
    }

    /// Upload a file without buffering the whole file in memory.
    ///
    /// Files below the Go-compatible 16 MiB threshold use PutObject. Larger
    /// files use the shared Go-compatible part plan, bounded concurrent
    /// UploadPart requests, durable local acknowledgements, and ListParts
    /// reconciliation before resuming.
    pub async fn upload_file(
        &self,
        local_path: &Path,
        key: &str,
        sha256: &str,
        checkpoint_dir: &Path,
        parallel_limit: u32,
    ) -> Result<()> {
        self.upload_file_with_progress(
            local_path, key, sha256, checkpoint_dir, parallel_limit, None, None,
        ).await
    }

    /// Upload while reporting logical progress separately from attempted network bytes.
    /// A restored checkpoint is reported as logical progress but not as network traffic.
    pub async fn upload_file_with_progress(
        &self,
        local_path: &Path,
        key: &str,
        sha256: &str,
        checkpoint_dir: &Path,
        parallel_limit: u32,
        on_progress: Option<Arc<dyn Fn(u64) + Send + Sync>>,
        on_traffic: Option<Arc<dyn Fn(u64) + Send + Sync>>,
    ) -> Result<()> {
        use crate::uploader::build_upload_part_plan;

        if key.trim().is_empty() || sha256.trim().is_empty() {
            bail!("OSS 文件上传参数不完整");
        }
        let before = fs::symlink_metadata(local_path)
            .with_context(|| format!("读取上传文件信息失败: {}", local_path.display()))?;
        if before.file_type().is_symlink() || !before.is_file() {
            bail!("OSS 上传源必须是普通文件");
        }
        let file_size = before.len();

        if file_size < crate::uploader::MULTIPART_THRESHOLD {
            let buffer_permit = acquire_upload_buffer(file_size).await?;
            let mut file = tokio::fs::File::open(local_path)
                .await
                .with_context(|| format!("打开上传文件失败: {}", local_path.display()))?;
            let capacity = usize::try_from(file_size).context("小文件大小超出当前平台内存范围")?;
            let mut body = Vec::with_capacity(capacity);
            file.read_to_end(&mut body).await.context("读取小文件失败")?;
            if body.len() as u64 != file_size {
                bail!("上传期间文件大小发生变化");
            }
            let after = fs::symlink_metadata(local_path)?;
            if after.file_type().is_symlink()
                || after.len() != before.len()
                || after.modified()? != before.modified()?
            {
                bail!("上传期间文件发生变化，请重试");
            }
            self.put_bytes_with_retry(key, bytes::Bytes::from(body), sha256, &on_traffic).await?;
            drop(buffer_permit);
            if self.object_matches(key, file_size, sha256).await? != Some(true) {
                bail!("OSS PutObject 已返回成功，但远端对象校验未通过");
            }
            if let Some(callback) = &on_progress {
                callback(file_size);
            }
            return Ok(());
        }

        // Only resumed multipart transfers need this extra HEAD request. A
        // checkpoint can remain when CompleteMultipartUpload succeeded but the
        // process exited before local cleanup; verify it before retransmitting.
        let checkpoint_file = checkpoint_path(checkpoint_dir, local_path, key)?;
        if checkpoint_file.exists()
            && self.object_matches(key, file_size, sha256).await? == Some(true)
        {
            remove_checkpoint(&checkpoint_file)?;
            if let Some(callback) = &on_progress {
                callback(file_size);
            }
            return Ok(());
        }

        let plan = build_upload_part_plan(file_size, parallel_limit);
        if plan.part_size == 0 || plan.part_count == 0 || plan.parallel == 0 {
            bail!("OSS Multipart 分片计划无效");
        }
        fs::create_dir_all(checkpoint_dir)
            .with_context(|| format!("创建 OSS checkpoint 目录失败: {}", checkpoint_dir.display()))?;
        let mut checkpoint = if checkpoint_file.exists() {
            let loaded = load_checkpoint(&checkpoint_file)?;
            if loaded.version == 1 || loaded.source_sha256.is_empty()
                || loaded.source_sha256 != sha256.trim().to_ascii_lowercase()
            {
                // Legacy checkpoints did not bind parts to the source content.
                // They cannot be resumed safely, even when path/size/mtime match.
                // Best-effort abort prevents leaving the old multipart session open.
                let _ = self.abort_multipart(key, &loaded.upload_id).await;
                remove_checkpoint(&checkpoint_file)?;
                let upload_id = self.initiate_multipart(key, sha256).await?;
                let created = UploadCheckpoint::new(
                    local_path,
                    &self.bucket,
                    key,
                    &upload_id,
                    sha256,
                    plan.part_size,
                )?;
                save_checkpoint(&checkpoint_file, &created)?;
                created
            } else {
                loaded.validate(local_path, &self.bucket, key, sha256, plan.part_size)?;
                loaded
            }
        } else {
            let upload_id = self.initiate_multipart(key, sha256).await?;
            let created = UploadCheckpoint::new(
                local_path,
                &self.bucket,
                key,
                &upload_id,
                sha256,
                plan.part_size,
            )?;
            save_checkpoint(&checkpoint_file, &created)?;
            created
        };

        let remote_parts = match self.list_parts(key, &checkpoint.upload_id).await {
            Ok(parts) => parts,
            Err(error) if is_no_such_upload_error(&error) => {
                // The server may have expired an interrupted multipart session.
                // Start a fresh session in this invocation instead of requiring
                // an external task retry just to recover the checkpoint.
                remove_checkpoint(&checkpoint_file)?;
                let upload_id = self.initiate_multipart(key, sha256).await?;
                checkpoint = UploadCheckpoint::new(
                    local_path,
                    &self.bucket,
                    key,
                    &upload_id,
                    sha256,
                    plan.part_size,
                )?;
                save_checkpoint(&checkpoint_file, &checkpoint)?;
                self.list_parts(key, &checkpoint.upload_id).await?
            }
            Err(error) => return Err(error),
        };
        checkpoint.reconcile_remote_parts(&remote_parts)?;
        save_checkpoint(&checkpoint_file, &checkpoint)?;
        if let Some(callback) = &on_progress {
            callback(checkpoint.completed_parts.values().map(|part| part.size).sum());
        }
        let checkpoint = Arc::new(AsyncMutex::new(checkpoint));

        let pending = {
            let state = checkpoint.lock().await;
            (1..=plan.part_count)
                .filter(|number| !state.completed_parts.contains_key(number))
                .collect::<Vec<_>>()
        };

        // Keep exactly plan.parallel part futures in flight and refill a slot
        // as soon as any part finishes. Fixed-size batches leave bandwidth idle
        // behind one slow part at each batch boundary.
        let upload_id = checkpoint.lock().await.upload_id.clone();
        macro_rules! make_part_upload {
            ($part_number:expr) => {{
                let part_number = $part_number;
                let offset = (part_number as u64 - 1)
                    .checked_mul(plan.part_size)
                    .context("OSS 分片偏移量溢出")?;
                let part_size = (file_size - offset).min(plan.part_size);
                let key_owned = key.to_owned();
                let upload_id = upload_id.clone();
                let checkpoint_state = Arc::clone(&checkpoint);
                let checkpoint_path = checkpoint_file.clone();
                let part_on_progress = on_progress.clone();
                let part_on_traffic = on_traffic.clone();
                Box::pin(async move {
                    let _buffer_permit = acquire_upload_buffer(part_size).await?;
                    let mut file = tokio::fs::File::open(local_path)
                        .await
                        .with_context(|| format!("打开 OSS 分片源文件失败: {}", local_path.display()))?;
                    file.seek(SeekFrom::Start(offset)).await.context("定位 OSS 分片失败")?;
                    let length = usize::try_from(part_size)
                        .context("OSS 分片大小超出当前平台内存范围")?;
                    let mut body = vec![0_u8; length];
                    file.read_exact(&mut body).await.context("读取 OSS 分片失败")?;
                    let etag = self.upload_part_with_retry(
                        &key_owned,
                        &upload_id,
                        part_number,
                        bytes::Bytes::from(body),
                        &part_on_traffic,
                    ).await?;
                    let mut state = checkpoint_state.lock().await;
                    state.record_part(part_number, &etag, part_size)?;
                    save_checkpoint(&checkpoint_path, &state)?;
                    if let Some(callback) = &part_on_progress {
                        callback(part_size);
                    }
                    Ok::<(), anyhow::Error>(())
                })
            }};
        }

        let mut pending_parts = pending.into_iter();
        let mut uploads: FuturesUnordered<BoxFuture<'_, Result<()>>> = FuturesUnordered::new();
        for _ in 0..plan.parallel {
            if let Some(part_number) = pending_parts.next() {
                uploads.push(make_part_upload!(part_number));
            }
        }

        let mut first_error = None;
        while let Some(result) = uploads.next().await {
            match result {
                Ok(()) if first_error.is_none() => {
                    if let Some(part_number) = pending_parts.next() {
                        uploads.push(make_part_upload!(part_number));
                    }
                }
                Ok(()) => {}
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }

        let final_checkpoint = checkpoint.lock().await.clone();
        final_checkpoint.validate(local_path, &self.bucket, key, sha256, plan.part_size)?;
        final_checkpoint.validate_parts()?;
        if final_checkpoint.contiguous_bytes() != file_size
            || final_checkpoint.completed_parts.len() != plan.part_count as usize
        {
            bail!("OSS 分片尚未完整，拒绝提交 Multipart");
        }
        let parts = final_checkpoint.completed_parts.values()
            .map(|part| (part.part_number, part.etag.clone()))
            .collect::<Vec<_>>();
        if let Err(error) = self.complete_multipart(key, &final_checkpoint.upload_id, &parts).await {
            if is_no_such_upload_error(&error) {
                // CompleteMultipartUpload may have succeeded remotely while its
                // response was lost. Before discarding the only recovery record,
                // verify whether the final object already matches this source.
                if self.object_matches(key, file_size, sha256).await? == Some(true) {
                    remove_checkpoint(&checkpoint_file)?;
                    if let Some(callback) = &on_progress {
                        callback(file_size);
                    }
                    return Ok(());
                }
                remove_checkpoint(&checkpoint_file)?;
            }
            return Err(error);
        }
        // Keep the checkpoint until HeadObject confirms the final object.
        // If verification fails or the process exits here, the next invocation
        // can distinguish a completed object from an incomplete multipart upload.
        if self.object_matches(key, file_size, sha256).await? != Some(true) {
            bail!("OSS Multipart 已返回成功，但远端对象校验未通过");
        }
        remove_checkpoint(&checkpoint_file)?;
        Ok(())
    }

    pub async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        if key.trim().is_empty() || upload_id.trim().is_empty() {
            bail!("OSS AbortMultipartUpload 参数不完整");
        }
        self.client
            .bucket(&self.bucket)?
            .abort_multipart_upload(key, upload_id)?
            .send()
            .await
            .context("OSS AbortMultipartUpload 失败")?;
        Ok(())
    }
}

fn is_no_such_upload_error(error: &anyhow::Error) -> bool {
    format!("{error:#}").to_ascii_lowercase().contains("nosuchupload")
}

pub(crate) fn is_sts_expired_error(error: &anyhow::Error) -> bool {
    let message = format!("{error:#}").to_ascii_lowercase();
    message.contains("securitytokenexpired")
        || message.contains("invalidsecuritytoken")
        || message.contains("invalidaccesskeyid")
        || message.contains("expiredtoken")
        || message.contains("security token is expired")
}

fn normalize_oss_endpoint(raw_endpoint: &str, fallback_region: &str) -> Result<(String, String)> {
    let raw = raw_endpoint.trim();
    if raw.is_empty() {
        bail!("OSS Endpoint 不能为空");
    }
    let with_scheme = if raw.contains("://") {
        raw.to_owned()
    } else {
        format!("https://{raw}")
    };
    let parsed = url::Url::parse(&with_scheme).context("OSS Endpoint 格式无效")?;
    if parsed.scheme() != "https" {
        bail!("OSS Endpoint 必须使用 HTTPS");
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !matches!(parsed.path(), "" | "/")
    {
        bail!("OSS Endpoint 不允许包含凭据、路径、查询参数或片段");
    }
    let host = parsed.host_str().context("OSS Endpoint 缺少主机名")?;
    let endpoint = match parsed.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };

    let mut region = fallback_region.trim().to_owned();
    let lower = host.to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("oss-") {
        if let Some(domainless) = rest.strip_suffix(".aliyuncs.com") {
            let candidate = domainless
                .strip_suffix("-internal")
                .or_else(|| domainless.strip_suffix("-accelerate"))
                .or_else(|| domainless.strip_suffix("-overseas"))
                .unwrap_or(domainless);
            if !candidate.is_empty() {
                region = candidate.to_owned();
            }
        }
    }
    if region.is_empty() {
        bail!("无法从 OSS Endpoint 推断 Region，且未提供备用 Region");
    }
    Ok((endpoint, region))
}

#[cfg(test)]
mod endpoint_tests {
    use super::*;

    #[test]
    fn endpoint_region_is_inferred_like_go_client() {
        assert_eq!(
            normalize_oss_endpoint("oss-cn-beijing-internal.aliyuncs.com", "cn-hangzhou")
                .unwrap(),
            ("oss-cn-beijing-internal.aliyuncs.com".into(), "cn-beijing".into())
        );
        assert_eq!(
            normalize_oss_endpoint("https://oss-cn-shanghai.aliyuncs.com/", "")
                .unwrap(),
            ("oss-cn-shanghai.aliyuncs.com".into(), "cn-shanghai".into())
        );
    }

    #[test]
    fn finds_sha256_metadata_with_normalized_or_header_name() {
        assert_eq!(
            find_sha256_metadata([("sha256", " abc123 ")]),
            Some("abc123")
        );
        assert_eq!(
            find_sha256_metadata([("X-OSS-META-SHA256", "DEF456")]),
            Some("DEF456")
        );
        assert_eq!(
            find_sha256_metadata([("content-type", "application/octet-stream")]),
            None
        );
    }

    #[test]
    fn endpoint_rejects_plaintext_and_path_prefix() {
        assert!(normalize_oss_endpoint("http://localhost:9000", "cn-beijing").is_err());
        assert!(normalize_oss_endpoint("http://oss-cn-beijing.aliyuncs.com", "cn-beijing").is_err());
        assert!(normalize_oss_endpoint("https://oss.example.com/path", "cn-beijing").is_err());
    }
}
