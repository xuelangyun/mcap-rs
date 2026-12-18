use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Mutex,
};

pub const DEFAULT_CLOUD_API_URL: &str = "http://8.141.26.175";
pub const DEFAULT_CLIENT_VERSION: &str = "1.2.19";
pub const DEFAULT_UPLOAD_CONCURRENCY: usize = 4;
pub const MAX_UPLOAD_CONCURRENCY: usize = 6;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadSettings {
    #[serde(default = "default_api_url")]
    pub api_url: String,
    #[serde(default = "default_client_version")]
    pub client_version: String,
    #[serde(default)]
    pub auto_follow_version: bool,
    #[serde(default)]
    pub use_internal_endpoint: bool,
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
    #[serde(default)]
    pub net_wait_minutes: f64,
}

fn default_api_url() -> String {
    DEFAULT_CLOUD_API_URL.to_owned()
}

fn default_client_version() -> String {
    DEFAULT_CLIENT_VERSION.to_owned()
}

fn default_concurrency() -> usize {
    DEFAULT_UPLOAD_CONCURRENCY
}

impl Default for UploadSettings {
    fn default() -> Self {
        Self {
            api_url: default_api_url(),
            client_version: default_client_version(),
            auto_follow_version: false,
            use_internal_endpoint: false,
            concurrency: DEFAULT_UPLOAD_CONCURRENCY,
            net_wait_minutes: 30.0,
        }
    }
}

impl UploadSettings {
    pub fn validate_and_normalize(mut self) -> Result<Self> {
        self.api_url = self.api_url.trim().trim_end_matches('/').to_owned();
        if !self.api_url.is_empty() {
            let parsed = url::Url::parse(&self.api_url)
                .context("后端地址格式无效")?;
            if !matches!(parsed.scheme(), "http" | "https")
                || parsed.host_str().is_none()
                || !parsed.username().is_empty()
                || parsed.password().is_some()
            {
                bail!("后端地址格式无效");
            }
        } else {
            bail!("云端 API 地址不能为空");
        }
        self.client_version = self.client_version.trim().to_owned();
        if self.client_version.is_empty() {
            self.client_version = DEFAULT_CLIENT_VERSION.to_owned();
        }
        if !(1..=MAX_UPLOAD_CONCURRENCY).contains(&self.concurrency) {
            bail!("数据包并发数必须在 1 至 {MAX_UPLOAD_CONCURRENCY} 之间");
        }
        if !self.net_wait_minutes.is_finite() || self.net_wait_minutes < 0.0 {
            bail!("断网等待分钟数必须是大于或等于 0 的有效数字");
        }
        Ok(self)
    }
}

pub struct UploadSettingsStore {
    path: PathBuf,
    current: Mutex<UploadSettings>,
}

impl UploadSettingsStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("创建上传状态目录失败: {}", parent.display()))?;
        }
        let loaded = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice::<UploadSettings>(&bytes)
                .ok()
                .and_then(|settings| settings.validate_and_normalize().ok())
                .unwrap_or_default(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => UploadSettings::default(),
            Err(error) => return Err(error).with_context(|| format!("读取上传设置失败: {}", path.display())),
        };
        let store = Self {
            path,
            current: Mutex::new(loaded),
        };
        // Persist normalized defaults once, so subsequent launches use a stable settings file.
        store.persist_current()?;
        Ok(store)
    }

    pub fn get(&self) -> UploadSettings {
        self.current
            .lock()
            .map(|settings| settings.clone())
            .unwrap_or_default()
    }

    pub fn update(&self, next: UploadSettings) -> Result<UploadSettings> {
        let normalized = next.validate_and_normalize()?;
        let mut current = self.current.lock().map_err(|_| anyhow::anyhow!("上传设置锁已损坏"))?;
        self.persist(&normalized)?;
        *current = normalized.clone();
        Ok(normalized)
    }

    fn persist_current(&self) -> Result<()> {
        let current = self.get();
        self.persist(&current)
    }

    fn persist(&self, settings: &UploadSettings) -> Result<()> {
        let parent = self.path.parent().unwrap_or_else(|| Path::new("."));
        let mut temp = tempfile::NamedTempFile::new_in(parent)
            .with_context(|| format!("创建上传设置临时文件失败: {}", parent.display()))?;
        serde_json::to_writer_pretty(&mut temp, settings).context("序列化上传设置失败")?;
        temp.write_all(b"\n").context("写入上传设置换行失败")?;
        temp.as_file().sync_all().context("同步上传设置失败")?;
        temp.persist(&self.path)
            .map_err(|error| error.error)
            .with_context(|| format!("保存上传设置失败: {}", self.path.display()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_go_uploader() {
        let settings = UploadSettings::default();
        assert_eq!(settings.api_url, "http://8.141.26.175");
        assert_eq!(settings.client_version, "1.2.19");
        assert_eq!(settings.concurrency, 4);
        assert_eq!(settings.net_wait_minutes, 30.0);
    }

    #[test]
    fn normalizes_and_validates_settings() {
        let settings = UploadSettings {
            api_url: " https://example.com/// ".into(),
            client_version: " 1.2.20 ".into(),
            concurrency: 6,
            net_wait_minutes: 0.0,
            ..UploadSettings::default()
        }
        .validate_and_normalize()
        .unwrap();
        assert_eq!(settings.api_url, "https://example.com");
        assert_eq!(settings.client_version, "1.2.20");
        assert!(UploadSettings { concurrency: 7, ..settings.clone() }.validate_and_normalize().is_err());
        assert!(UploadSettings { net_wait_minutes: f64::NAN, ..settings.clone() }.validate_and_normalize().is_err());
        assert!(UploadSettings { api_url: "file:///tmp".into(), ..settings.clone() }.validate_and_normalize().is_err());
        assert!(UploadSettings { api_url: "https://".into(), ..settings.clone() }.validate_and_normalize().is_err());
        assert!(UploadSettings { api_url: "https://user:pass@example.com".into(), ..settings }.validate_and_normalize().is_err());
    }

    #[test]
    fn persists_updates_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mcap-time-upload/upload-settings.json");
        let store = UploadSettingsStore::open(&path).unwrap();
        let next = UploadSettings { concurrency: 2, use_internal_endpoint: true, ..UploadSettings::default() };
        store.update(next.clone()).unwrap();
        drop(store);
        let reopened = UploadSettingsStore::open(&path).unwrap();
        assert_eq!(reopened.get(), next);
    }
}
