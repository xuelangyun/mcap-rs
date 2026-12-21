//! Durable OSS multipart checkpoint metadata.
//!
//! This module deliberately does not perform network I/O. It stores enough
//! identity and completed-part information for the transfer layer to safely
//! resume an upload after process restart. Remote ListParts remains authoritative.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::UNIX_EPOCH,
};

const CHECKPOINT_VERSION: u32 = 1;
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
    pub part_size: u64,
    #[serde(default)]
    pub completed_parts: BTreeMap<u32, CompletedPart>,
}

impl UploadCheckpoint {
    pub fn new(
        local_path: &Path,
        bucket: &str,
        object_key: &str,
        upload_id: &str,
        part_size: u64,
    ) -> Result<Self> {
        if bucket.trim().is_empty()
            || object_key.trim().is_empty()
            || upload_id.trim().is_empty()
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

    pub fn validate_parts(&self) -> Result<()> {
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
    fn checkpoint_roundtrip_and_identity_validation() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("record.mcap");
        fs::write(&source, vec![7_u8; 10]).unwrap();
        let mut checkpoint =
            UploadCheckpoint::new(&source, "bucket", "prefix/record.mcap", "upload-1", 4)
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
            .validate(&source, "bucket", "prefix/record.mcap", 4)
            .unwrap();
        assert!(loaded.validate(&source, "other-bucket", "prefix/record.mcap", 4).is_err());
    }

    #[test]
    fn rejects_non_contiguous_and_invalid_parts() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("record.mcap");
        fs::write(&source, vec![1_u8; 10]).unwrap();
        let mut checkpoint =
            UploadCheckpoint::new(&source, "bucket", "key", "upload-1", 4).unwrap();
        checkpoint.record_part(2, "etag-2", 4).unwrap();
        assert_eq!(checkpoint.contiguous_bytes(), 0);
        assert!(checkpoint.validate_parts().is_ok());
        checkpoint.record_part(3, "etag-3", 2).unwrap();
        assert!(checkpoint.validate_parts().is_ok());
        checkpoint.record_part(4, "etag-4", 1).unwrap();
        assert!(checkpoint.validate_parts().is_err());
    }

    #[test]
    fn rejects_modified_source_file() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("record.mcap");
        fs::write(&source, b"before").unwrap();
        let checkpoint =
            UploadCheckpoint::new(&source, "bucket", "key", "upload-1", 4).unwrap();
        fs::write(&source, b"changed size").unwrap();
        assert!(checkpoint.validate(&source, "bucket", "key", 4).is_err());
    }
}
