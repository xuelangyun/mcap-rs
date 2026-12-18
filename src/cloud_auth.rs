use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use reqwest::{Client, Method, StatusCode, header};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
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
    pub online: bool,
    pub logged_in: bool,
    pub session: Option<CloudUser>,
    pub statistics: Option<CloudStatistics>,
    pub warning: String,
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
}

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
}

pub struct CloudAuthClient {
    device_path: PathBuf,
    http: Client,
    state: Mutex<AuthState>,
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
        Ok(Self { device_path, http, state: Mutex::new(state) })
    }

    pub fn snapshot(&self, api_url: &str) -> CloudAuthSnapshot {
        let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        CloudAuthSnapshot {
            configured: !api_url.trim().is_empty(),
            api_url: api_url.to_owned(),
            online: state.online,
            logged_in: state.device.as_ref().is_some_and(|d| !d.token.is_empty()),
            session: state.device.as_ref().map(|d| d.user.clone()),
            statistics: state.statistics.clone(),
            warning: state.warning.clone(),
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
        self.accept_auth_response(response, api_url)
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
        let snapshot = self.accept_auth_response(response, api_url)?;
        // Go 版注册成功后立即刷新策略；此处先完成认证并返回，策略刷新由后续 bootstrap 阶段实现。
        Ok(snapshot)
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

    fn accept_auth_response(&self, response: AuthResponse, api_url: &str) -> Result<CloudAuthSnapshot> {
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
        }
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
                error: None, code: None,
            });
            let message = payload.error.filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("云端请求失败（{}）。", status.as_u16()));
            if status == StatusCode::UNAUTHORIZED && token.is_some() {
                let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                state.warning = "设备账号验证失败，请重新登录或联系管理员恢复设备凭据。".to_owned();
            }
            if status == StatusCode::UPGRADE_REQUIRED || payload.code.as_deref() == Some("CLIENT_OUTDATED") {
                bail!("当前版本已停用，请升级或配置兼容客户端版本。");
            }
            bail!("{message}");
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
        let snapshot = client.accept_auth_response(response, "https://cloud.example").unwrap();
        assert!(snapshot.logged_in);
        drop(client);
        let reopened = CloudAuthClient::open(dir.path()).unwrap();
        let restored = reopened.snapshot("https://cloud.example");
        assert!(restored.logged_in);
        assert_eq!(restored.session.unwrap().id, "user-1");
    }

    #[test]
    fn platform_headers_match_go_naming() {
        #[cfg(target_os = "windows")]
        assert_eq!(client_platform(), "win32");
        #[cfg(target_arch = "x86_64")]
        assert_eq!(client_arch(), "x64");
    }
}
