use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use reqwest::{Client, Method, StatusCode, header};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloudUser {
    pub id: String,
    pub username: String,
    #[serde(default)]
    pub supplier: String,
    #[serde(default)]
    pub supplier_abbr: String,
    #[serde(default)]
    pub password_set: bool,
    #[serde(default)]
    pub total_pass_duration_seconds: f64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CloudStatistics {
    #[serde(default)]
    pub total_pass_duration_seconds: f64,
    #[serde(default)]
    pub total_uploaded_count: usize,
}


#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloudRelease {
    pub version: String,
    #[serde(default)]
    pub url: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CloudSupplier {
    pub name: String,
    pub abbr: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloudPolicy {
    #[serde(default)]
    pub locked: bool,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub required_version: String,
    #[serde(default)]
    pub minimum_version: String,
    #[serde(default)]
    pub latest_version: String,
    #[serde(default)]
    pub lease_seconds: f64,
    #[serde(default)]
    pub automatic_acceptance: bool,
    #[serde(default)]
    pub suppliers: Vec<CloudSupplier>,
    pub release: Option<CloudRelease>,
    pub statistics: Option<CloudStatistics>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloudTask {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub task_id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub task_name: String,
    #[serde(default)]
    pub instruction: String,
    #[serde(default)]
    pub scene_name: String,
    #[serde(default, rename = "scene_name")]
    pub scene_name_alt: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BootstrapResponse {
    user: Option<CloudUser>,
    #[serde(default)]
    tasks: Vec<CloudTask>,
    #[serde(default)]
    items: Vec<serde_json::Value>,
    #[serde(default)]
    meta_defaults: Option<serde_json::Value>,
    statistics: Option<CloudStatistics>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DeviceCredential {
    pub token: String,
    pub user: CloudUser,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloudAuthSnapshot {
    pub configured: bool,
    pub api_url: String,
    #[serde(default)]
    pub app_version: String,
    pub online: bool,
    pub logged_in: bool,
    pub session: Option<CloudUser>,
    pub statistics: Option<CloudStatistics>,
    #[serde(rename = "connectionWarning")]
    pub warning: String,
    #[serde(default)]
    pub sync_error: String,
    pub locked: bool,
    pub lock_reason: String,
    pub policy: Option<CloudPolicy>,
    pub tasks_count: usize,
    pub items_count: usize,
    #[serde(default)]
    pub pending_reviews: usize,
    #[serde(default)]
    pub review_failures: usize,
}


#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordingIdentity {
    pub final_file: String,
    pub size: i64,
    pub mtime_ms: f64,
    pub record_sha256: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadStatusSource {
    pub source_id: String,
    pub identity: RecordingIdentity,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadStatusRequest {
    pub sources: Vec<UploadStatusSource>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadStatusConfirmed {
    pub source_id: String,
    pub upload_id: String,
    pub prefix: String,
    pub completed_at: String,
    pub identity: RecordingIdentity,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloudReviewRecord {
    pub id: String,
    pub source_id: String,
    pub episode_id: String,
    pub status: String,
    pub user_id: String,
    pub resumable: bool,
    pub upload_status: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CloudManifestEntry {
    pub path: String,
    pub size: i64,
    pub sha256: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadAuthorizeRequest {
    pub review_id: String,
    pub relative_directory: String,
    pub manifest: Vec<CloudManifestEntry>,
    pub resume: bool,
    pub meta: serde_json::Value,
    pub metadata_policy: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StsCredentials {
    pub access_key_id: String,
    pub access_key_secret: String,
    pub security_token: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadAuthorizeResponse {
    pub status: String,
    pub upload_id: String,
    pub bucket: String,
    pub region: String,
    pub endpoint: String,
    pub prefix: String,
    pub resumed: bool,
    pub completed_at: String,
    pub credentials: Option<StsCredentials>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadCompleteResponse {
    pub ok: bool,
    pub upload: Option<UploadCompleteInfo>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadCompleteInfo {
    pub upload_id: String,
    pub completed_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadProgressReport {
    pub source_id: String,
    pub upload_id: String,
    pub status: String,
    pub progress: f64,
    pub transferred_bytes: i64,
    pub total_bytes: i64,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UploadStatusResponse {
    #[serde(default)]
    pub uploads: Vec<UploadStatusConfirmed>,
    #[serde(default)]
    pub reviews: Vec<CloudReviewRecord>,
}

#[derive(Deserialize)]
struct AuthResponse {
    token: String,
    user: Option<CloudUser>,
    statistics: Option<CloudStatistics>,
}

#[derive(Deserialize)]
struct ApiErrorBody {
    error: Option<String>,
    code: Option<String>,
    details: Option<serde_json::Value>,
}

#[derive(Debug)]
pub struct CloudApiError {
    pub status: u16,
    pub code: String,
    pub message: String,
    pub details: Option<serde_json::Value>,
}

impl std::fmt::Display for CloudApiError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "HTTP {} [{}]: {}", self.status, self.code, self.message)
    }
}

impl std::error::Error for CloudApiError {}


#[derive(Serialize)]
struct AuthRequest<'a> {
    username: &'a str,
    password: &'a str,
}

#[derive(Serialize)]
struct RegisterRequest<'a> {
    username: &'a str,
    password: &'a str,
    supplier: &'a str,
}

#[derive(Deserialize, Serialize)]
struct StoredDeviceFile {
    credential: String,
}

struct AuthState {
    device: Option<DeviceCredential>,
    statistics: Option<CloudStatistics>,
    online: bool,
    warning: String,
    locked: bool,
    lock_reason: String,
    policy: Option<CloudPolicy>,
    tasks: Vec<CloudTask>,
    items: Vec<serde_json::Value>,
    meta_defaults: Option<serde_json::Value>,
    bootstrapped_at: Option<Instant>,
    app_version: String,
}

pub struct CloudAuthClient {
    device_path: PathBuf,
    http: Client,
    state: Mutex<AuthState>,
    refresh_gate: tokio::sync::Mutex<()>,
}

impl CloudAuthClient {
    pub fn open(state_dir: impl AsRef<Path>) -> Result<Self> {
        let state_dir = state_dir.as_ref();
        fs::create_dir_all(state_dir)
            .with_context(|| format!("创建云端状态目录失败: {}", state_dir.display()))?;
        let device_path = state_dir.join("device.json");
        let mut state = AuthState {
            device: None,
            statistics: None,
            online: false,
            warning: String::new(),
            locked: true,
            lock_reason: "请登录云端账号。".to_owned(),
            policy: None,
            tasks: Vec::new(),
            items: Vec::new(),
            meta_defaults: None,
            bootstrapped_at: None,
            app_version: String::new(),
        };
        match fs::read(&device_path) {
            Ok(bytes) => {
                let stored: StoredDeviceFile =
                    serde_json::from_slice(&bytes).context("读取本机账号凭据失败")?;
                let encoded = stored.credential.strip_prefix("local:")
                    .context("不支持的凭据编码格式")?;
                let plain = STANDARD.decode(encoded).context("本机账号凭据编码无效")?;
                let device: DeviceCredential =
                    serde_json::from_slice(&plain).context("本机账号凭据内容无效")?;
                if device.token.is_empty() || device.user.id.is_empty() {
                    bail!("本机账号凭据不完整，请重新登录");
                }
                state.device = Some(device);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).context("读取本机账号凭据失败"),
        }
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .pool_max_idle_per_host(16)
            .build()
            .context("初始化云端 HTTP 客户端失败")?;
        Ok(Self {
            device_path,
            http,
            state: Mutex::new(state),
            refresh_gate: tokio::sync::Mutex::new(()),
        })
    }

    /// Return the cached task catalogue and cloud metadata defaults from /api/bootstrap.
    pub fn tasks_and_defaults(&self) -> (Vec<CloudTask>, Option<serde_json::Value>) {
        let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        (state.tasks.clone(), state.meta_defaults.clone())
    }

    pub fn snapshot(&self, api_url: &str) -> CloudAuthSnapshot {
        let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        CloudAuthSnapshot {
            configured: !api_url.trim().is_empty(),
            api_url: api_url.to_owned(),
            app_version: state.app_version.clone(),
            online: state.online,
            logged_in: state.device.as_ref().is_some_and(|d| !d.token.is_empty()),
            session: state.device.as_ref().map(|d| d.user.clone()),
            statistics: state.statistics.clone(),
            warning: state.warning.clone(),
            sync_error: String::new(),
            locked: state.locked,
            lock_reason: state.lock_reason.clone(),
            policy: state.policy.clone(),
            tasks_count: state.tasks.len(),
            items_count: state.items.len(),
            pending_reviews: 0,
            review_failures: 0,
        }
    }

    pub async fn login(
        &self,
        api_url: &str,
        app_version: &str,
        username: &str,
        password: &str,
    ) -> Result<CloudAuthSnapshot> {
        if self.is_logged_in() {
            bail!("请先退出当前账号。");
        }
        let response: AuthResponse = self.request(
            api_url, app_version, Method::POST, "/api/login", None,
            Some(serde_json::to_value(AuthRequest { username, password })?),
        ).await?;
        self.accept_auth_response(response)?;
        self.refresh(api_url, app_version).await
    }

    pub async fn register(
        &self,
        api_url: &str,
        app_version: &str,
        username: &str,
        password: &str,
        supplier: &str,
    ) -> Result<CloudAuthSnapshot> {
        if self.is_logged_in() {
            bail!("此设备已有账号，请先退出当前账号。");
        }
        let response: AuthResponse = self.request(
            api_url, app_version, Method::POST, "/api/register", None,
            Some(serde_json::to_value(RegisterRequest { username, password, supplier })?),
        ).await?;
        self.accept_auth_response(response)?;
        self.refresh(api_url, app_version).await
    }

    pub async fn record_review(
        &self,
        api_url: &str,
        app_version: &str,
        review: serde_json::Value,
    ) -> Result<serde_json::Value> {
        if !review.is_object() {
            bail!("云端质检记录必须是 JSON 对象。");
        }
        let token = {
            let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.device.as_ref().map(|device| device.token.clone())
        }.context("请先登录云端账号。")?;
        self.request(
            api_url,
            app_version,
            Method::POST,
            "/api/reviews",
            Some(&token),
            Some(review),
        ).await
    }

    pub async fn check_uploads_status(
        &self,
        api_url: &str,
        app_version: &str,
        request: UploadStatusRequest,
    ) -> Result<UploadStatusResponse> {
        let token = {
            let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.device.as_ref().map(|device| device.token.clone())
        }.context("请先登录云端账号。")?;
        self.request(
            api_url,
            app_version,
            Method::POST,
            "/api/uploads/status",
            Some(&token),
            Some(serde_json::to_value(request)?),
        ).await
    }

    pub async fn authorize_upload(
        &self,
        api_url: &str,
        app_version: &str,
        request: UploadAuthorizeRequest,
    ) -> Result<UploadAuthorizeResponse> {
        let token = {
            let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.device.as_ref().map(|device| device.token.clone())
        }.context("请先登录云端账号。")?;
        self.request(
            api_url, app_version, Method::POST, "/api/uploads/authorize",
            Some(&token), Some(serde_json::to_value(request)?),
        ).await
    }

    pub async fn complete_upload(
        &self,
        api_url: &str,
        app_version: &str,
        upload_id: &str,
        resume: bool,
    ) -> Result<UploadCompleteResponse> {
        if upload_id.trim().is_empty()
            || !upload_id.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
        {
            bail!("云端上传 ID 格式无效。");
        }
        let token = {
            let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.device.as_ref().map(|device| device.token.clone())
        }.context("请先登录云端账号。")?;
        self.request(
            api_url, app_version, Method::POST, &format!("/api/uploads/{upload_id}/complete"),
            Some(&token), Some(serde_json::json!({ "resume": resume })),
        ).await
    }

    pub async fn report_upload_progress(
        &self,
        api_url: &str,
        app_version: &str,
        report: UploadProgressReport,
    ) -> Result<serde_json::Value> {
        let token = {
            let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.device.as_ref().map(|device| device.token.clone())
        }.context("请先登录云端账号。")?;
        self.request(
            api_url, app_version, Method::POST, "/api/uploads/progress",
            Some(&token), Some(serde_json::to_value(report)?),
        ).await
    }

    pub async fn logout(
        &self,
        api_url: &str,
        app_version: &str,
    ) -> Result<CloudAuthSnapshot> {
        let token = {
            let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.device.as_ref().map(|d| d.token.clone())
        };
        let Some(token) = token else {
            return Ok(self.snapshot(api_url));
        };
        let _: serde_json::Value = self.request(
            api_url, app_version, Method::POST, "/api/logout", Some(&token),
            Some(serde_json::json!({})),
        ).await?;
        {
            let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.device = None;
            state.statistics = None;
            state.online = true;
            state.warning.clear();
            state.locked = true;
            state.lock_reason = "已退出登录，请输入账号和密码。".to_owned();
            state.policy = None;
            state.tasks.clear();
            state.items.clear();
            state.meta_defaults = None;
            state.bootstrapped_at = None;
        }
        match fs::remove_file(&self.device_path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).context("清除本机登录凭据失败"),
        }
        Ok(self.snapshot(api_url))
    }

    fn is_logged_in(&self) -> bool {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
            .device.as_ref().is_some_and(|d| !d.token.is_empty())
    }

    fn accept_auth_response(&self, response: AuthResponse) -> Result<()> {
        let user = response.user.context("云端认证响应不完整。")?;
        if response.token.trim().is_empty() || user.id.trim().is_empty() {
            bail!("云端认证响应不完整。");
        }
        let device = DeviceCredential { token: response.token, user };
        let plain = serde_json::to_vec(&device)?;
        let stored = StoredDeviceFile {
            credential: format!("local:{}", STANDARD.encode(plain)),
        };
        let parent = self.device_path.parent().unwrap_or_else(|| Path::new("."));
        let mut temp = tempfile::NamedTempFile::new_in(parent)
            .context("创建账号凭据临时文件失败")?;
        serde_json::to_writer(&mut temp, &stored).context("序列化账号凭据失败")?;
        temp.write_all(b"\n").context("写入账号凭据换行失败")?;
        temp.as_file().sync_all().context("同步账号凭据失败")?;
        temp.persist(&self.device_path)
            .map_err(|error| error.error)
            .context("保存账号凭据失败")?;
        {
            let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.device = Some(device);
            state.statistics = response.statistics;
            state.online = true;
            state.warning.clear();
            state.locked = true;
            state.lock_reason = "正在连接云端…".to_owned();
            state.bootstrapped_at = None;
            state.tasks.clear();
            state.items.clear();
            state.meta_defaults = None;
        }
        Ok(())
    }

    pub async fn refresh(&self, api_url: &str, app_version: &str) -> Result<CloudAuthSnapshot> {
        let Ok(_refresh_guard) = self.refresh_gate.try_lock() else {
            return Ok(self.snapshot(api_url));
        };
        let token = {
            let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.app_version = app_version.to_owned();
            state.device.as_ref().map(|device| device.token.clone())
        };
        let policy: CloudPolicy = self.request(
            api_url, app_version, Method::GET, "/api/policy", token.as_deref(), None,
        ).await?;
        let required = if policy.required_version.is_empty() {
            &policy.minimum_version
        } else {
            &policy.required_version
        };
        if required.is_empty() {
            bail!("云端策略响应无效，将自动重试。");
        }
        let latest = if !policy.latest_version.is_empty() {
            policy.latest_version.clone()
        } else {
            policy.release.as_ref().map(|release| release.version.clone()).filter(|v| !v.is_empty())
                .unwrap_or_else(|| required.clone())
        };
        let outdated = compare_semver(app_version, required).is_some_and(|cmp| cmp == std::cmp::Ordering::Less)
            || compare_semver(app_version, &latest).is_some_and(|cmp| cmp == std::cmp::Ordering::Less);
        {
            let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.online = true;
            state.policy = Some(policy.clone());
            if policy.statistics.is_some() {
                state.statistics = policy.statistics.clone();
            }
            if policy.locked || outdated {
                state.locked = true;
                state.lock_reason = if outdated || policy.reason == "UPDATE_REQUIRED" {
                    format!("当前版本({app_version})低于云端要求({latest})，请更新客户端版本。")
                } else {
                    "云端已停用当前设备，请联系管理员。".to_owned()
                };
                state.warning.clear();
                drop(state);
                return Ok(self.snapshot(api_url));
            }
            if token.is_none() {
                state.locked = true;
                state.lock_reason = "请登录或注册质检账号后继续。".to_owned();
                state.warning.clear();
                drop(state);
                return Ok(self.snapshot(api_url));
            }
        }
        let needs_bootstrap = {
            let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.bootstrapped_at.is_none_or(|at| at.elapsed() > Duration::from_secs(60))
        };
        if needs_bootstrap {
            let token = token.as_deref().expect("token checked above");
            let data: BootstrapResponse = self.request(
                api_url, app_version, Method::GET, "/api/bootstrap", Some(token), None,
            ).await?;
            let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let current_id = state.device.as_ref().map(|d| d.user.id.as_str()).unwrap_or_default();
            let Some(user) = data.user else {
                bail!("云端任务清单响应无效，将自动重试。");
            };
            if user.id != current_id {
                bail!("云端任务清单响应无效，将自动重试。");
            }
            if let Some(device) = state.device.as_mut() {
                device.user = user;
            }
            state.tasks = data.tasks;
            state.items = data.items;
            state.meta_defaults = data.meta_defaults;
            if data.statistics.is_some() {
                state.statistics = data.statistics;
            }
            state.bootstrapped_at = Some(Instant::now());
        }
        let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        state.locked = false;
        state.lock_reason.clear();
        state.warning.clear();
        drop(state);
        Ok(self.snapshot(api_url))
    }

    async fn request<T: for<'de> Deserialize<'de>>(
        &self,
        api_url: &str,
        app_version: &str,
        method: Method,
        route: &str,
        token: Option<&str>,
        body: Option<serde_json::Value>,
    ) -> Result<T> {
        let base = api_url.trim().trim_end_matches('/');
        if base.is_empty() {
            bail!("尚未配置云端服务地址。");
        }
        let parsed = url::Url::parse(base).context("后端地址格式无效")?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none()
            || !parsed.username().is_empty() || parsed.password().is_some() {
            bail!("后端地址格式无效");
        }
        let mut request = self.http.request(method, format!("{base}{route}"))
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CACHE_CONTROL, "no-store")
            .header("X-Client-Version", app_version)
            .header("X-Client-Platform", client_platform())
            .header("X-Client-Arch", client_arch());
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                state.online = false;
                state.warning = "云端请求暂时中断，已保留本机登录凭据，将自动重试。".to_owned();
                return Err(error).context("云端连接失败");
            }
        };
        if response.status().is_redirection() {
            bail!("云端请求拒绝重定向。");
        }
        let status = response.status();
        let bytes = response.bytes().await.context("读取云端响应失败")?;
        if !status.is_success() {
            let payload: ApiErrorBody = serde_json::from_slice(&bytes).unwrap_or(ApiErrorBody {
                error: None, code: None, details: None,
            });
            let code = payload.code.unwrap_or_else(|| "UNKNOWN".to_owned());
            let message = payload.error.filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "云端请求失败。".to_owned());
            if status == StatusCode::UNAUTHORIZED && token.is_some() {
                let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                state.warning = "设备账号验证失败，请重新登录或联系管理员恢复设备凭据。".to_owned();
            }
            if status == StatusCode::UPGRADE_REQUIRED || code == "CLIENT_OUTDATED" {
                bail!("当前版本已停用，请升级或配置兼容客户端版本。");
            }
            return Err(CloudApiError {
                status: status.as_u16(),
                code,
                message,
                details: payload.details,
            }.into());
        }
        let decoded = if bytes.iter().all(u8::is_ascii_whitespace) {
            serde_json::from_value(serde_json::Value::Null).context("解析云端空响应失败")?
        } else {
            serde_json::from_slice(&bytes).context("解析云端响应失败")?
        };
        {
            let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.online = true;
            state.warning.clear();
        }
        Ok(decoded)
    }
}


fn compare_semver(left: &str, right: &str) -> Option<std::cmp::Ordering> {
    fn parts(value: &str) -> Option<[u64; 3]> {
        let parsed = value.trim().split('.').map(str::parse::<u64>).collect::<Result<Vec<_>, _>>().ok()?;
        if parsed.len() != 3 { return None; }
        Some([parsed[0], parsed[1], parsed[2]])
    }
    Some(parts(left)?.cmp(&parts(right)?))
}

fn client_platform() -> &'static str {
    if cfg!(target_os = "windows") { "win32" } else { std::env::consts::OS }
}

fn client_arch() -> &'static str {
    if cfg!(target_arch = "x86_64") { "x64" } else { std::env::consts::ARCH }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_is_persisted_and_restored() {
        let dir = tempfile::tempdir().unwrap();
        let client = CloudAuthClient::open(dir.path()).unwrap();
        let response = AuthResponse {
            token: "test-token".into(),
            user: Some(CloudUser { id: "user-1".into(), username: "tester".into(), supplier: "supplier".into(), ..CloudUser::default() }),
            statistics: Some(CloudStatistics { total_pass_duration_seconds: 12.5, total_uploaded_count: 2 }),
        };
        client.accept_auth_response(response).unwrap();
        let snapshot = client.snapshot("https://cloud.example");
        assert!(snapshot.logged_in);
        drop(client);
        let reopened = CloudAuthClient::open(dir.path()).unwrap();
        let restored = reopened.snapshot("https://cloud.example");
        assert!(restored.logged_in);
        assert_eq!(restored.session.unwrap().id, "user-1");
    }

    #[test]
    fn upload_status_payload_matches_cloud_api_contract() {
        let request = UploadStatusRequest {
            sources: vec![UploadStatusSource {
                source_id: "task/episode".to_owned(),
                identity: RecordingIdentity {
                    final_file: "capture.FIN.mcap".to_owned(),
                    size: 1024,
                    mtime_ms: 1_700_000_000_123.0,
                    record_sha256: None,
                },
            }],
        };
        let value = serde_json::to_value(request).unwrap();
        assert_eq!(value["sources"][0]["sourceId"], "task/episode");
        assert_eq!(value["sources"][0]["identity"]["finalFile"], "capture.FIN.mcap");
        assert_eq!(value["sources"][0]["identity"]["recordSha256"], serde_json::Value::Null);
    }

    #[test]
    fn cloud_policy_decodes_go_compatibility_fields() {
        let policy: CloudPolicy = serde_json::from_value(serde_json::json!({
            "locked": false,
            "requiredVersion": "1.2.19",
            "automaticAcceptance": true,
            "suppliers": [{"name": "Supplier A", "abbr": "SA"}]
        })).unwrap();
        assert!(policy.automatic_acceptance);
        assert_eq!(policy.suppliers[0].abbr, "SA");
    }

    #[test]
    fn compares_three_part_cloud_versions() {
        assert_eq!(compare_semver("1.2.19", "1.2.20"), Some(std::cmp::Ordering::Less));
        assert_eq!(compare_semver("1.3.0", "1.2.99"), Some(std::cmp::Ordering::Greater));
        assert_eq!(compare_semver("1.2.19", "1.2.19"), Some(std::cmp::Ordering::Equal));
        assert_eq!(compare_semver("1.2", "1.2.0"), None);
    }

    #[test]
    fn platform_headers_match_go_naming() {
        #[cfg(target_os = "windows")]
        assert_eq!(client_platform(), "win32");
        #[cfg(target_arch = "x86_64")]
        assert_eq!(client_arch(), "x64");
    } 
    #[test]
    fn bootstrap_decodes_cloud_tasks_scene_alias_and_metadata_defaults() {
        let response: BootstrapResponse = serde_json::from_value(serde_json::json!({
            "user": {"id":"u1","username":"reviewer","supplier":"supplier"},
            "tasks": [{
                "id":"PRT-544",
                "name":"Pick and place",
                "instruction":"Move the object",
                "scene_name":"Kitchen"
            }],
            "items": [],
            "metaDefaults": {"device_sn":"robot-1","country":"CN"}
        })).unwrap();
        assert_eq!(response.tasks.len(), 1);
        assert_eq!(response.tasks[0].id, "PRT-544");
        assert_eq!(response.tasks[0].scene_name_alt, "Kitchen");
        assert_eq!(response.meta_defaults.unwrap()["device_sn"], "robot-1");
    }

}
