#![recursion_limit = "256"]

use anyhow::Context;
use futures_util::StreamExt;

mod uploader;
mod uploader_library;
mod upload_settings;
mod cloud_auth;
mod upload_library_store;
mod oss_transfer;

mod scanner;
mod discover;
mod store;
mod mcap_reader;
mod mcap_timing;
mod qcmeta;
mod schedule;
mod export;
mod video;

use axum::{
    extract::{Path as AxumPath, Query, State},
    http::{header, HeaderMap, StatusCode, Uri},
    response::{sse::{Event, KeepAlive, Sse}, IntoResponse},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, VecDeque},
    path::{Component, Path, PathBuf},
    process::Command,
    sync::{Arc, atomic::{AtomicBool, AtomicU64, Ordering}},
    time::Duration,
};
use sha2::{Digest, Sha256};
use tokio::sync::{watch, Notify, RwLock};

const INDEX_HTML: &[u8] = include_bytes!("../web/index.html");
const APP_JS: &[u8] = include_bytes!("../web/app.js");
const STATS_JS: &[u8] = include_bytes!("../web/stats.js");
const UPLOAD_JS: &[u8] = include_bytes!("../web/upload.js");
const STYLE_CSS: &[u8] = include_bytes!("../web/style.css");
const ICON_SVG: &[u8] = include_bytes!("../web/icon.svg");

#[derive(Clone)]
struct StateData {
    root: String,
    workers: usize,
    stop: Arc<Notify>,
    store: Arc<store::Store>,
    upload_settings: Arc<upload_settings::UploadSettingsStore>,
    cloud_auth: Arc<cloud_auth::CloudAuthClient>,
    upload_library: Arc<upload_library_store::UploadLibraryStore>,
    review_sync_lock: Arc<tokio::sync::Mutex<()>>,
    batch_qc_active: Arc<AtomicBool>,
    upload_controls: Arc<tokio::sync::Mutex<HashMap<String, Arc<AtomicU64>>>>,
    file_limiter: Arc<DynamicFileLimiter>,
    upload_events: watch::Sender<u64>,
    upload_event_journal: Arc<std::sync::Mutex<UploadEventJournal>>,
    upload_log_events: watch::Sender<u64>,
    upload_log_journal: Arc<std::sync::Mutex<UploadLogJournal>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UploadEventKind { Patch, Progress }

#[derive(Clone)]
struct UploadEventEntry {
    version: u64,
    owner_id: String,
    source_id: String,
    kind: UploadEventKind,
}

struct UploadEventJournal {
    version: u64,
    entries: VecDeque<UploadEventEntry>,
}

impl UploadEventJournal {
    fn push(&mut self, owner_id: &str, source_id: &str, kind: UploadEventKind) -> u64 {
        self.version = self.version.wrapping_add(1);
        let version = self.version;
        self.entries.push_back(UploadEventEntry {
            version, owner_id: owner_id.to_owned(), source_id: source_id.to_owned(), kind,
        });
        while self.entries.len() > UPLOAD_EVENT_JOURNAL_CAPACITY {
            self.entries.pop_front();
        }
        version
    }

    fn since(&self, cursor: u64) -> (u64, Option<u64>, Vec<UploadEventEntry>) {
        (
            self.version,
            self.entries.front().map(|entry| entry.version),
            self.entries.iter().filter(|entry| entry.version > cursor).cloned().collect(),
        )
    }
}

const UPLOAD_EVENT_JOURNAL_CAPACITY: usize = 16_384;
const UPLOAD_LOG_HISTORY_CAPACITY: usize = 2_000;
const UPLOAD_LOG_INITIAL_LIMIT: usize = 250;

#[derive(Clone)]
struct UploadLogEntry { seq: u64, owner_id: String, line: String }

struct UploadLogJournal {
    seq: u64,
    entries: VecDeque<UploadLogEntry>,
    cleared: HashMap<String, u64>,
    evicted_through: HashMap<String, u64>,
}

impl UploadLogJournal {
    fn append(&mut self, owner_id: &str, line: String) -> u64 {
        self.seq = self.seq.wrapping_add(1);
        let seq = self.seq;
        self.entries.push_back(UploadLogEntry { seq, owner_id: owner_id.to_owned(), line });
        while self.entries.len() > UPLOAD_LOG_HISTORY_CAPACITY {
            if let Some(evicted) = self.entries.pop_front() {
                self.evicted_through.entry(evicted.owner_id).and_modify(|value| *value = (*value).max(evicted.seq)).or_insert(evicted.seq);
            }
        }
        seq
    }

    fn clear_owner(&mut self, owner_id: &str) -> u64 {
        self.seq = self.seq.wrapping_add(1);
        self.entries.retain(|entry| entry.owner_id != owner_id);
        self.cleared.insert(owner_id.to_owned(), self.seq);
        self.seq
    }

    fn since(&self, owner_id: &str, cursor: u64, limit: usize) -> (u64, Vec<String>, bool) {
        let owned = self.entries.iter().filter(|entry| entry.owner_id == owner_id).collect::<Vec<_>>();
        let oldest = owned.first().map(|entry| entry.seq);
        let was_cleared = self.cleared.get(owner_id).is_some_and(|seq| *seq > cursor);
        let evicted = self.evicted_through.get(owner_id).is_some_and(|seq| *seq > cursor);
        let overflow = evicted || oldest.is_some_and(|seq| cursor.saturating_add(1) < seq);
        let reset = cursor == 0 || was_cleared || overflow;
        let lines = if reset {
            owned.iter().rev().take(limit).collect::<Vec<_>>().into_iter().rev().map(|entry| entry.line.clone()).collect()
        } else {
            owned.iter().filter(|entry| entry.seq > cursor).take(limit).map(|entry| entry.line.clone()).collect()
        };
        (self.seq, lines, reset)
    }
}

fn append_upload_log(state: &StateData, owner_id: &str, message: impl AsRef<str>) {
    if owner_id.is_empty() { return; }
    let line = format!("[{}] {}", chrono::Utc::now().format("%Y-%m-%d %H:%M:%S"), message.as_ref());
    let mut journal = state.upload_log_journal.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let seq = journal.append(owner_id, line);
    state.upload_log_events.send_modify(|current| *current = seq);
}

fn upload_log_snapshot(state: &StateData, owner_id: &str, cursor: u64, limit: usize) -> (u64, Vec<String>, bool) {
    state.upload_log_journal.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
        .since(owner_id, cursor, limit)
}

fn notify_upload_task(state: &StateData, owner_id: &str, source_id: &str, kind: UploadEventKind) {
    if owner_id.is_empty() || source_id.is_empty() { return; }
    let mut journal = state.upload_event_journal.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let version = journal.push(owner_id, source_id, kind);
    // Keep the journal and wake-up version ordered under the same lock.
    state.upload_events.send_modify(|current| *current = version);
}

fn upload_event_journal_since(state: &StateData, cursor: u64) -> (u64, Option<u64>, Vec<UploadEventEntry>) {
    let journal = state.upload_event_journal.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    journal.since(cursor)
}

fn collect_upload_dirty_ids(
    entries: &[UploadEventEntry],
    owner_id: &str,
) -> (std::collections::HashSet<String>, std::collections::HashSet<String>) {
    let mut patch_ids = std::collections::HashSet::new();
    let mut progress_ids = std::collections::HashSet::new();
    for entry in entries.iter().filter(|entry| entry.owner_id == owner_id) {
        match entry.kind {
            UploadEventKind::Patch => {
                patch_ids.insert(entry.source_id.clone());
                progress_ids.remove(&entry.source_id);
            }
            UploadEventKind::Progress if !patch_ids.contains(&entry.source_id) => {
                progress_ids.insert(entry.source_id.clone());
            }
            UploadEventKind::Progress => {}
        }
    }
    (patch_ids, progress_ids)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Config {
    default_root: String,
    os: &'static str,
    default_workers: usize,
    can_shutdown: bool,
    db_enabled: bool,
    db_path: String,
    total_saved_episodes: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScanRequest {
    path: String,
    workers: Option<usize>,
    auto_include_fail: Option<bool>,
    save_to_db: Option<bool>,
}

#[derive(Deserialize)]
struct UploadLibraryScanRequest {
    path: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadReviewRequest {
    root: String,
    id: String,
    status: String,
    #[serde(default)]
    started_at: Option<String>,
    #[serde(default)]
    task_variation: Option<String>,
    #[serde(default)]
    auto_upload: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadReviewUndoRequest {
    root: String,
    id: String,
    #[serde(default)]
    cancel_upload: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReviewSyncRetryRequest {
    source_id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ScanApiResponse {
    #[serde(flatten)]
    result: scanner::ResultData,
    #[serde(skip_serializing_if = "Option::is_none")]
    ingest_summary: Option<store::IngestSummary>,
}

#[derive(Deserialize)]
struct PathQuery {
    path: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PathRequest {
    path: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadTaskActionRequest {
    source_id: String,
}



#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeleteRequest {
    path: String,
    root_path: String,
    level: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleImportRequest {
    content: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleReplaceRequest {
    rules: Vec<ScheduleEditItem>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleEditItem {
    work_date: String,
    operator_code: String,
    start_text: String,
    end_text: String,
    note: String,
}

#[derive(Serialize)]
struct ApiError {
    error: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DirEntry {
    name: String,
    path: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DirList {
    current_path: String,
    parent_path: String,
    is_root_list: bool,
    entries: Vec<DirEntry>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    match launch_in_terminal_if_needed() {
        Ok(true) => return Ok(()),
        Ok(false) => {}
        Err(error) => eprintln!("打开独立终端窗口失败: {error}"),
    }

    let mut addr = "127.0.0.1:0".to_string();
    let mut root = String::new();
    let mut workers = 1usize;
    let mut db_path = "mcap-time.sqlite".to_string();
    let mut args = std::env::args().skip(1);
    while let Some(value) = args.next() {
        match value.as_str() {
            "-addr" => addr = args.next().unwrap_or(addr),
            "-root" => root = args.next().unwrap_or_default(),
            "-workers" => workers = args.next().and_then(|v| v.parse().ok()).unwrap_or(1),
            "-db" => db_path = args.next().unwrap_or(db_path),
            "--help" => {
                println!("mcap-time-rs [-addr ADDRESS] [-root PATH] [-workers N] [-db PATH]");
                return Ok(());
            }
            _ => {}
        }
    }

    let store = Arc::new(store::Store::open(&db_path)?);
    eprintln!("SQLite 统计数据库: {}", store.path());
    let upload_state_dir = Path::new(&db_path)
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("mcap-time-upload");
    let upload_settings = Arc::new(upload_settings::UploadSettingsStore::open(
        upload_state_dir.join("upload-settings.json"),
    )?);
    let cloud_auth = Arc::new(cloud_auth::CloudAuthClient::open(&upload_state_dir)?);
    let upload_library = Arc::new(upload_library_store::UploadLibraryStore::open(
        upload_state_dir.join("roots.json"),
    )?);
    let stop = Arc::new(Notify::new());
    let initial_file_limit = file_concurrency_for_packages(upload_settings.get().concurrency);
    let state = StateData {
        root,
        workers: workers.max(1),
        stop: stop.clone(),
        store,
        upload_settings,
        cloud_auth,
        upload_library,
        review_sync_lock: Arc::new(tokio::sync::Mutex::new(())),
        batch_qc_active: Arc::new(AtomicBool::new(false)),
        upload_controls: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        file_limiter: Arc::new(DynamicFileLimiter::new(initial_file_limit)),
        upload_events: watch::channel(0_u64).0,
        upload_event_journal: Arc::new(std::sync::Mutex::new(UploadEventJournal {
            version: 0,
            entries: VecDeque::with_capacity(UPLOAD_EVENT_JOURNAL_CAPACITY),
        })),
        upload_log_events: watch::channel(0_u64).0,
        upload_log_journal: Arc::new(std::sync::Mutex::new(UploadLogJournal {
            seq: 0,
            entries: VecDeque::with_capacity(UPLOAD_LOG_HISTORY_CAPACITY),
            cleared: HashMap::new(),
            evicted_through: HashMap::new(),
        })),
    };

    // Keep the cloud policy lease fresh while the app is running, matching Go's
    // short refresh cadence without allowing overlapping refresh requests.
    {
        let cloud = state.cloud_auth.clone();
        let settings = state.upload_settings.clone();
        let state_for_sync = state.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(std::time::Duration::from_secs(3));
            let mut ticks = 0u64;
            loop {
                ticker.tick().await;
                ticks += 1;
                let current = settings.get();
                if current.api_url.trim().is_empty() {
                    continue;
                }
                let snapshot = cloud.snapshot(&current.api_url);
                if snapshot.logged_in || ticks % 5 == 0 {
                    let _ = cloud.refresh(&current.api_url, &current.client_version).await;
                }
                if ticks % 10 == 0 {
                    flush_pending_review_sync(&state_for_sync).await;
                }
            }
        });
    }
    tokio::spawn(upload_worker_loop(state.clone()));
    let app = Router::new()
        .route("/api/config", get(config))
        .route("/api/scan", post(scan))
        .route("/api/upload/library/scan", post(upload_library_scan))
        .route("/api/upload/review", post(upload_review))
        .route("/api/upload/review/undo", post(upload_review_undo))
        .route("/api/upload/qc/session", post(set_upload_qc_session))
        .route("/api/upload/review-sync", get(get_review_sync_state))
        .route("/api/upload/review-sync/retry", post(retry_review_sync_record))
        .route("/api/upload/root", post(upload_root))
        .route("/api/upload/roots/add", post(upload_root_add))
        .route("/api/upload/roots/remove", post(upload_root_remove))
        .route("/api/upload/refresh", post(upload_library_refresh))
        .route("/api/upload/reconcile", post(upload_reconcile))
        .route("/api/upload/settings", get(get_upload_settings).post(update_upload_settings))
        .route("/api/upload/cloud", get(get_cloud_state))
        .route("/api/upload/state", get(get_upload_state))
        .route("/api/upload/tasks", get(get_upload_tasks))
        .route("/api/upload/events", get(upload_events))
        .route("/api/upload/log-events", get(upload_log_events))
        .route("/api/upload/logs/clear", post(clear_upload_logs))
        .route("/api/upload/enqueue", post(enqueue_upload_task))
        .route("/api/upload/pause", post(pause_upload_task))
        .route("/api/upload/resume", post(resume_upload_task))
        .route("/api/upload/cancel", post(cancel_upload_task))
        .route("/api/upload/auth/refresh", post(refresh_cloud_state))
        .route("/api/upload/auth/login", post(cloud_login))
        .route("/api/upload/auth/register", post(cloud_register))
        .route("/api/upload/auth/logout", post(cloud_logout))
        .route("/api/upload/cloud/status", post(check_cloud_upload_status))
        .route("/api/upload/cloud/authorize", post(authorize_cloud_upload))
        .route("/api/upload/cloud/{upload_id}/complete", post(complete_cloud_upload))
        .route("/api/upload/cloud/progress", post(report_cloud_upload_progress))
        .route("/api/stats/overview", get(stats_overview))
        .route("/api/stats/schedules", get(stats_schedules).put(put_stats_schedules))
        .route("/api/stats/schedules/import", post(import_stats_schedules))
        .route("/api/stats/summary", get(stats_summary))
        .route("/api/stats/daily", get(stats_daily))
        .route("/api/stats/episodes/{episode_id}", get(stats_episode_detail))
        .route("/api/stats/episodes", get(stats_episodes))
        .route("/api/stats/export/report.xlsx", get(stats_export))
        .route("/api/fs/list", get(list_directories))
        .route("/api/fs/open", post(open_directory))
        .route("/api/fs/delete", post(delete_directory))
        .route("/api/shutdown", post(shutdown))
        .route("/api/video/probe", get(video::probe))
        .route("/api/video/play", get(video::play))
        .route("/api/video/prefetch", post(video::prefetch))
        .route("/api/video/prefetch/cancel", post(video::cancel_prefetch))
        .fallback(serve_embedded)
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    let local = listener.local_addr()?;
    let host = if local.ip().is_unspecified() {
        format!("127.0.0.1:{}", local.port())
    } else {
        local.to_string()
    };
    let url = format!("http://{host}");
    println!("MCAP Time Rust 已启动: {url}");
    let _ = webbrowser::open(&url);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let server = std::future::IntoFuture::into_future(
        axum::serve(listener, app).with_graceful_shutdown(async move {
            let _ = shutdown_rx.await;
        }),
    );
    tokio::pin!(server);
    tokio::select! {
        result = &mut server => result?,
        _ = shutdown_signal(stop) => {
            let _ = shutdown_tx.send(());
            if tokio::time::timeout(std::time::Duration::from_secs(5), &mut server)
                .await
                .is_err()
            {
                eprintln!("等待请求完成超时，HTTP 服务将在退出时强制关闭");
            }
        }
    }
    Ok(())
}


async fn serve_embedded(uri: Uri) -> impl IntoResponse {
    let requested = uri.path().trim_start_matches('/');
    let path = if requested.is_empty() { "index.html" } else { requested };
    let asset: Option<(&'static [u8], &'static str)> = match path {
        "index.html" => Some((INDEX_HTML, "text/html; charset=utf-8")),
        "app.js" => Some((APP_JS, "text/javascript; charset=utf-8")),
        "stats.js" => Some((STATS_JS, "text/javascript; charset=utf-8")),
        "upload.js" => Some((UPLOAD_JS, "text/javascript; charset=utf-8")),
        "style.css" => Some((STYLE_CSS, "text/css; charset=utf-8")),
        "icon.svg" => Some((ICON_SVG, "image/svg+xml")),
        _ => None,
    };

    match asset {
        Some((body, content_type)) => (
            [(header::CONTENT_TYPE, content_type)],
            body,
        ).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn shutdown_signal(stop: Arc<Notify>) {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate()).expect("register SIGTERM handler");
        #[cfg(target_os = "linux")]
        let mut hangup = signal(SignalKind::hangup()).expect("register SIGHUP handler");

        #[cfg(target_os = "linux")]
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
            _ = hangup.recv() => {},
            _ = stop.notified() => {},
        }
        #[cfg(not(target_os = "linux"))]
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
            _ = stop.notified() => {},
        }
    }
    #[cfg(not(unix))]
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {},
        _ = stop.notified() => {},
    }
}

#[cfg(target_os = "linux")]
fn launch_in_terminal_if_needed() -> anyhow::Result<bool> {
    if std::env::var_os("MCAP_TIME_IN_TERMINAL")
        .is_some_and(|value| value == std::ffi::OsStr::new("1"))
        || has_interactive_terminal()
        || (std::env::var_os("DISPLAY").is_none()
            && std::env::var_os("WAYLAND_DISPLAY").is_none())
    {
        return Ok(false);
    }

    let program = std::env::current_exe()?;
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let mut errors = Vec::new();

    for terminal in [
        "gnome-terminal",
        "kgx",
        "xfce4-terminal",
        "mate-terminal",
        "konsole",
        "x-terminal-emulator",
        "xterm",
    ] {
        let mut command = Command::new(terminal);
        match terminal {
            "gnome-terminal" | "mate-terminal" => {
                command.args(["--window", "--wait", "--"]);
            }
            "kgx" => {
                command.arg("--");
            }
            "xfce4-terminal" => {
                command.args(["--disable-server", "--window", "--execute"]);
            }
            "konsole" => {
                command.args(["--separate", "-e"]);
            }
            _ => {
                command.arg("-e");
            }
        }
        let result = command
            .arg(&program)
            .args(&args)
            .env("MCAP_TIME_IN_TERMINAL", "1")
            .spawn();
        match result {
            Ok(_child) => return Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => errors.push(format!("{terminal}: {error}")),
        }
    }

    if errors.is_empty() {
        anyhow::bail!("未找到终端模拟器，请安装 gnome-terminal、xfce4-terminal 或 xterm");
    }
    anyhow::bail!("未能启动可用终端：{}", errors.join("；"))
}

#[cfg(target_os = "linux")]
fn has_interactive_terminal() -> bool {
    Command::new("sh")
        .args(["-c", "test -t 0 && test -t 1 && test -t 2"])
        .status()
        .is_ok_and(|status| status.success())
}

async fn config(State(state): State<StateData>, headers: HeaderMap) -> Json<Config> {
    Json(Config {
        default_root: state.root,
        os: std::env::consts::OS,
        default_workers: state.workers,
        can_shutdown: loopback(&headers),
        db_enabled: true,
        db_path: state.store.path().to_string(),
        total_saved_episodes: state.store.count_episodes().unwrap_or(0),
    })
}

async fn scan(State(state): State<StateData>, Json(request): Json<ScanRequest>) -> impl IntoResponse {
    let paths = split_scan_paths(&request.path);
    if paths.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(ApiError { error: "请填写要统计的目录路径".into() })).into_response();
    }
    let workers = effective_scan_workers(request.workers, state.workers);
    let auto_include_fail = request.auto_include_fail.unwrap_or(true);
    let save_to_db = request.save_to_db.unwrap_or(true);
    let store = state.store.clone();
    match tokio::task::spawn_blocking(move || {
        let targets = discover::discover_scan_targets(&paths, auto_include_fail)
            .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
        if targets.is_empty() {
            return Err((StatusCode::BAD_REQUEST, "未发现有效的数据目录".into()));
        }
        let scan_paths = targets.iter().map(|target| target.path.clone()).collect::<Vec<_>>();
        // Go ignores schedule-list read failures and continues with directory suffix fallback.
        let db_rules = store.list_schedules().unwrap_or_default();
        let cache_store = store.clone();
        let cache_lookup = move |episode_id: &str, fin_file: &str, size: u64, mtime_ns: u64| {
            cache_store.lookup_mcap_cache(episode_id, fin_file, size, mtime_ns).ok().flatten()
        };
        let mut result = scanner::scan_many_with_cache(&scan_paths, workers, Some(&cache_lookup))
            .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
        result.root_path = scan_response_root_path(&paths, &targets);
        for group in &mut result.groups {
            if let Some(target) = targets.iter().find(|target| target.path.to_string_lossy() == group.root_path) {
                group.source_bucket = target.source_bucket.clone();
                for item in &mut group.items { item.source_bucket = target.source_bucket.clone(); }
            }
        }
        schedule::apply_to_result_with_db(&mut result, &db_rules);
        let ingest_summary = if save_to_db && result.groups.iter().any(|group| !group.items.is_empty()) {
            Some(store.save_scan_result(&result)
                .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?)
        } else {
            None
        };
        Ok::<_, (StatusCode, String)>((result, ingest_summary))
    }).await {
        Ok(Ok((result, ingest_summary))) => (
            StatusCode::OK,
            Json(ScanApiResponse { result, ingest_summary }),
        ).into_response(),
        Ok(Err((status, error))) => (status, Json(ApiError { error })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

fn split_scan_paths(raw: &str) -> Vec<PathBuf> {
    raw.split([';', '；', '\n', '\r'])
        .map(|part| {
            PathBuf::from(
                part.trim()
                    .trim_matches(|ch| ch == '"' || ch == '\'' || ch == '`')
                    .to_string(),
            )
        })
        .filter(|path| !path.as_os_str().is_empty())
        .collect()
}

fn scan_response_root_path(
    requested_paths: &[PathBuf],
    targets: &[discover::ScanTarget],
) -> String {
    if targets.len() == 1 {
        targets[0].path.display().to_string()
    } else {
        requested_paths
            .iter()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>()
            .join("; ")
    }
}

#[derive(Deserialize)]
struct CloudLoginRequest {
    username: String,
    password: String,
}

#[derive(Deserialize)]
struct CloudRegisterRequest {
    username: String,
    password: String,
    supplier: String,
}

fn cloud_snapshot_with_review_counts(
    state: &StateData,
    api_url: &str,
) -> cloud_auth::CloudAuthSnapshot {
    let mut snapshot = state.cloud_auth.snapshot(api_url);
    let owner_id = snapshot.session.as_ref()
        .filter(|_| snapshot.logged_in)
        .map(|user| user.id.as_str())
        .unwrap_or("");
    if let Ok((pending, failed)) = state.store.review_sync_counts(owner_id) {
        snapshot.pending_reviews = pending;
        snapshot.review_failures = failed;
    }
    snapshot
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadEnqueueRequest {
    source_id: String,
}

#[derive(Deserialize)]
struct UploadQcSessionRequest {
    active: bool,
}

async fn enqueue_upload_task(
    State(state): State<StateData>,
    Json(request): Json<UploadEnqueueRequest>,
) -> impl IntoResponse {
    let source_id = request.source_id.trim().replace('\\', "/");
    if source_id.is_empty() || source_id.starts_with('/') || source_id.split('/').any(|part| part.is_empty() || part == "." || part == "..") {
        return (StatusCode::BAD_REQUEST, Json(ApiError { error: "上传数据 ID 无效".to_owned() })).into_response();
    }

    let settings = state.upload_settings.get();
    let cloud = cloud_snapshot_with_review_counts(&state, &settings.api_url);
    let Some(user) = cloud.session.filter(|_| cloud.logged_in) else {
        return StatusCode::NO_CONTENT.into_response();
    };
    if cloud.locked {
        return (StatusCode::FORBIDDEN, Json(ApiError { error: cloud.lock_reason })).into_response();
    }

    flush_pending_review_sync(&state).await;
    match state.store.review_sync_status(&user.id, &source_id) {
        Ok(Some((status, error))) => {
            let message = if error.is_empty() {
                format!("质检记录仍在云端同步队列中（{status}），暂不能入队")
            } else {
                format!("质检记录尚未同步成功：{error}")
            };
            return (StatusCode::CONFLICT, Json(ApiError { error: message })).into_response();
        }
        Ok(None) => {}
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }

    let library = state.upload_library.clone();
    let snapshot = match tokio::task::spawn_blocking(move || library.refresh()).await {
        Ok(value) => value,
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    };
    let Some(row) = snapshot.episodes.into_iter().find(|row| row.id.replace('\\', "/") == source_id) else {
        return (StatusCode::NOT_FOUND, Json(ApiError { error: "当前采集目录中不存在该数据条目".to_owned() })).into_response();
    };
    if row.status != "pass" || row.uploaded || !row.error.is_empty() {
        return (StatusCode::CONFLICT, Json(ApiError { error: "只有未上传、质检合格且目录状态正常的数据可以入队".to_owned() })).into_response();
    }

    let identity = match crate::uploader::compute_recording_identity(Path::new(&row.directory), Path::new(&row.file)) {
        Ok(value) => value,
        Err(error) => return (StatusCode::BAD_REQUEST, Json(ApiError { error: format!("读取采集文件身份失败：{error}") })).into_response(),
    };
    let status = match state.cloud_auth.check_uploads_status(
        &settings.api_url,
        &settings.client_version,
        cloud_auth::UploadStatusRequest {
            sources: vec![cloud_auth::UploadStatusSource {
                source_id: source_id.clone(),
                identity: cloud_auth::RecordingIdentity {
                    final_file: identity.final_file,
                    size: identity.size as i64,
                    mtime_ms: identity.mtime_ms,
                    record_sha256: identity.record_sha256,
                },
            }],
        },
    ).await {
        Ok(value) => value,
        Err(error) => return (StatusCode::BAD_GATEWAY, Json(ApiError { error: format!("核对云端质检记录失败：{error}") })).into_response(),
    };
    let review = status.reviews.iter().find(|review| {
        review.source_id.replace('\\', "/") == source_id
            && review.episode_id == row.uuid
            && review.status == "pass"
    });
    let Some(review) = review else {
        return (StatusCode::CONFLICT, Json(ApiError { error: "云端未确认该数据对应的合格质检记录，不能入队".to_owned() })).into_response();
    };

    let tasks = match state.store.load_upload_tasks(&user.id) {
        Ok(value) => value,
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    };
    if let Some(existing) = tasks.iter().find(|task| task.source_id == source_id) {
        if !matches!(existing.status.as_str(), "error" | "cancelled") {
            return (StatusCode::CONFLICT, Json(ApiError { error: format!("该数据已有上传任务（{}）", existing.status) })).into_response();
        }
    }

    let directory = PathBuf::from(&row.directory);
    let manifest = match tokio::task::spawn_blocking(move || crate::uploader::create_manifest(&directory, None)).await {
        Ok(Ok(value)) => value,
        Ok(Err(error)) => return (StatusCode::BAD_REQUEST, Json(ApiError { error: format!("生成上传清单失败：{error}") })).into_response(),
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    };
    let total_bytes = match manifest.iter().try_fold(0i64, |sum, entry| {
        let size = i64::try_from(entry.size).ok()?;
        sum.checked_add(size)
    }) {
        Some(value) => value,
        None => return (StatusCode::BAD_REQUEST, Json(ApiError { error: "上传目录总大小超出支持范围".to_owned() })).into_response(),
    };
    let previous = tasks.iter()
        .find(|item| item.source_id == source_id && matches!(item.status.as_str(), "error" | "cancelled"))
        .cloned();
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let task = store::UploadTaskRecord {
        owner_id: user.id,
        source_id: source_id.clone(),
        episode_id: row.uuid,
        status: "queued".to_owned(),
        upload_id: previous.as_ref().map(|item| item.upload_id.clone()).unwrap_or_default(),
        prefix: previous.as_ref().map(|item| item.prefix.clone()).unwrap_or_default(),
        total_bytes,
        error_message: String::new(),
        updated_at: now,
        ..Default::default()
    };
    match state.store.enqueue_upload_task(&task) {
        Ok(true) => {}
        Ok(false) => return (
            StatusCode::CONFLICT,
            Json(ApiError { error: "该数据已有上传任务，不能重复入队".to_owned() }),
        ).into_response(),
        Err(error) => return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError { error: format!("保存上传任务失败：{error}") }),
        ).into_response(),
    }
    notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
    append_upload_log(&state, &task.owner_id, format!("加入上传队列：{}（{} 个文件，共 {} 字节）", task.source_id, manifest.len(), total_bytes));
    (StatusCode::ACCEPTED, Json(serde_json::json!({
        "task": task,
        "reviewId": review.id,
        "manifestFiles": manifest.len(),
        "message": "已加入上传队列，后台将自动执行传输。"
    }))).into_response()
}

// Keep automatic retry timing aligned with Go: 30s, 60s, 120s, 240s, then 5m.
fn next_upload_retry(retry_count: i64, now_ms: i64) -> (i64, i64) {
    let next_count = retry_count.saturating_add(1).clamp(1, 5);
    let delay_seconds = (30_i64.saturating_mul(1_i64 << (next_count - 1) as u32)).min(300);
    (next_count, now_ms.saturating_add(delay_seconds * 1000))
}

// These failures describe a deterministic local-data/identity problem. Retrying
// them on a timer cannot help; they require the source data to be corrected.
fn requires_manual_upload_retry(message: &str) -> bool {
    [
        "上传数据已不在当前采集目录中",
        "采集数据 UUID 已变化",
        "只有目录状态正常、尚未上传的合格数据可以上传",
        "入队后上传目录总大小发生变化",
        "上传期间目录发生变化",
        "上传前文件发生变化",
        "上传前文件 SHA-256 已变化",
        "上传清单包含不安全的相对路径",
        "上传清单包含重复文件路径",
        "上传清单包含无效 SHA-256",
        "合格采集目录必须包含唯一 FIN.mcap",
        "数据目录缺少 meta.json 或 qc_record.json",
        "云端返回了不允许的 OSS Bucket",
        "云端返回了不允许的 OSS Region",
        "云端返回了不允许的 OSS Endpoint",
        "云端返回的 OSS 前缀无效",
    ].iter().any(|needle| message.contains(needle))
}

async fn wait_for_upload_worker_tick(
    workers: &mut tokio::task::JoinSet<String>,
    active_keys: &mut HashMap<String, ()>,
    worker_keys: &mut HashMap<tokio::task::Id, String>,
    state: &StateData,
) {
    if workers.is_empty() {
        tokio::time::sleep(Duration::from_secs(2)).await;
        return;
    }
    tokio::select! {
        joined = workers.join_next_with_id() => {
            match joined {
                Some(Ok((id, key))) => {
                    worker_keys.remove(&id);
                    active_keys.remove(&key);
                }
                Some(Err(error)) => {
                    let id = error.id();
                    if let Some(key) = worker_keys.remove(&id) {
                        active_keys.remove(&key);
                        // A panicked/aborted worker cannot run its normal cleanup.
                        // Remove its control entry so startup-style task recovery can
                        // safely requeue the persisted in-flight state on the next tick.
                        state.upload_controls.lock().await.remove(&key);
                        eprintln!("上传工作任务异常退出（{key}），已释放 Worker 状态: {error}");
                    } else {
                        eprintln!("上传工作任务异常退出，未找到对应任务键: {error}");
                    }
                }
                None => {}
            }
        }
        _ = tokio::time::sleep(Duration::from_secs(2)) => {}
    }
}

async fn upload_worker_loop(state: StateData) {
    let mut workers = tokio::task::JoinSet::<String>::new();
    let mut active_keys = HashMap::<String, ()>::new();
    let mut worker_keys = HashMap::<tokio::task::Id, String>::new();

    loop {
        let settings = state.upload_settings.get();
        state.file_limiter.set_limit(file_concurrency_for_packages(settings.concurrency));

        if settings.api_url.is_empty() {
            wait_for_upload_worker_tick(&mut workers, &mut active_keys, &mut worker_keys, &state).await;
            continue;
        }
        let cloud = state.cloud_auth.snapshot(&settings.api_url);
        let Some(user) = cloud.session.filter(|_| cloud.logged_in && !cloud.locked) else {
            wait_for_upload_worker_tick(&mut workers, &mut active_keys, &mut worker_keys, &state).await;
            continue;
        };
        let tasks = match state.store.load_upload_tasks(&user.id) {
            Ok(tasks) => tasks,
            Err(error) => {
                eprintln!("读取上传任务失败: {error}");
                wait_for_upload_worker_tick(&mut workers, &mut active_keys, &mut worker_keys, &state).await;
                continue;
            }
        };

        // Go parity: batch QC serializes package uploads, but does not alter
        // multipart shard concurrency within the active package.
        let package_concurrency = if state.batch_qc_active.load(Ordering::Acquire) {
            1
        } else {
            settings.concurrency.max(1)
        };
        let available_slots = package_concurrency.saturating_sub(workers.len());
        let mut queued = Vec::with_capacity(available_slots);
        let now_ms = chrono::Utc::now().timestamp_millis();
        for mut task in tasks {
            let key = upload_control_key(&task.owner_id, &task.source_id);
            // An in-process worker owns this task. Do not mistake its transient
            // status for an interrupted task that needs restart recovery.
            if active_keys.contains_key(&key) {
                continue;
            }
            if matches!(task.status.as_str(), "preparing" | "authorizing" | "uploading" | "verifying" | "completing") {
                // No worker survives a process restart. Resume these durable tasks
                // through cloud authorization and OSS checkpoint reconciliation.
                // The expected-status predicate prevents a concurrent user pause
                // or cancel from being overwritten by this stale scheduler snapshot.
                let expected_status = task.status.clone();
                task.status = "queued".to_owned();
                task.error_message.clear();
                task.updated_at = chrono::Utc::now().to_rfc3339();
                match state.store.update_upload_task_if_status(&task, &expected_status) {
                    Ok(true) => {
                        notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
                    }
                    Ok(false) => continue,
                    Err(error) => {
                        eprintln!("恢复上传任务状态失败: {error}");
                        continue;
                    }
                }
            } else if task.status == "error"
                && !task.manual_retry_only
                && (task.retry_at_unix_ms == 0 || task.retry_at_unix_ms <= now_ms)
            {
                // A due retry is promoted only if the persisted state is still
                // the same error snapshot; a concurrent user action wins.
                task.status = "queued".to_owned();
                task.retry_at_unix_ms = 0;
                task.error_message.clear();
                task.updated_at = chrono::Utc::now().to_rfc3339();
                match state.store.update_upload_task_if_status(&task, "error") {
                    Ok(true) => {
                        notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
                    }
                    Ok(false) => continue,
                    Err(error) => {
                        eprintln!("恢复自动重试任务失败: {error}");
                        continue;
                    }
                }
            }
            if task.status == "queued" && queued.len() < available_slots {
                queued.push(task);
            }
        }

        for task in queued {
            let worker_state = state.clone();
            let worker_file_limiter = state.file_limiter.clone();
            let key = upload_control_key(&task.owner_id, &task.source_id);
            active_keys.insert(key.clone(), ());
            let worker_key = key.clone();
            let abort_handle = workers.spawn(async move {
                let control = {
                    let mut controls = worker_state.upload_controls.lock().await;
                    controls.entry(key.clone())
                        .or_insert_with(|| Arc::new(AtomicU64::new(0)))
                        .clone()
                };
                let still_queued = worker_state.store.load_upload_tasks(&task.owner_id).ok()
                    .and_then(|items| items.into_iter().find(|item| item.source_id == task.source_id))
                    .is_some_and(|item| item.status == "queued");
                if still_queued && control.load(Ordering::Acquire) == 0 {
                    if let Err(error) = execute_upload_task(&worker_state, task.clone(), control.clone(), worker_file_limiter.clone()).await {
                        let mut failed = worker_state.store.load_upload_tasks(&task.owner_id)
                            .ok()
                            .and_then(|items| items.into_iter().find(|item| item.source_id == task.source_id))
                            .unwrap_or(task.clone());
                        let expected_status = failed.status.clone();
                        // A pause can be followed by resume before this worker
                        // unwinds. Never let the old worker turn the new queued
                        // task into an error, and use a status-guarded update so
                        // a concurrent pause/cancel cannot be overwritten.
                        if control.load(Ordering::Acquire) == 0
                            && matches!(expected_status.as_str(),
                                "preparing" | "authorizing" | "uploading" | "verifying" | "completing")
                        {
                            let message = format!("{error:#}");
                            failed.status = "error".to_owned();
                            failed.error_message = message.clone();
                            failed.speed_bytes_per_sec = 0.0;
                            if requires_manual_upload_retry(&message) {
                                failed.retry_at_unix_ms = 0;
                                failed.retry_count = 0;
                                failed.manual_retry_only = true;
                                eprintln!("上传任务 {} 需要修正数据后手动重试: {message}", task.source_id);
                            } else {
                                let (retry_count, retry_at) = next_upload_retry(
                                    failed.retry_count,
                                    chrono::Utc::now().timestamp_millis(),
                                );
                                failed.retry_count = retry_count;
                                failed.retry_at_unix_ms = retry_at;
                                failed.manual_retry_only = false;
                                eprintln!(
                                    "上传任务 {} 将在 {} 秒后自动重试（第 {} 次）: {message}",
                                    task.source_id,
                                    (retry_at - chrono::Utc::now().timestamp_millis()).max(0) / 1000,
                                    retry_count,
                                );
                            }
                            failed.updated_at = chrono::Utc::now().to_rfc3339();
                            match worker_state.store.update_upload_task_if_status(&failed, &expected_status) {
                                Ok(true) => {
                                    if let Err(history_error) = worker_state.store.update_upload_record_status(
                                        &failed.owner_id, &failed.source_id, &failed.upload_id, "error", &message, "",
                                    ) {
                                        eprintln!("保存上传历史失败状态失败: {history_error}");
                                    }
                                    eprintln!("上传任务 {} 失败: {error:#}", task.source_id);
                                    append_upload_log(&worker_state, &task.owner_id,
                                        format!("上传失败：{}：{error:#}", task.source_id));
                                    notify_upload_task(&worker_state, &failed.owner_id, &failed.source_id, UploadEventKind::Patch);
                                }
                                Ok(false) => {
                                    eprintln!("上传任务 {} 状态已被其他操作更新，忽略旧 worker 错误", task.source_id);
                                }
                                Err(save_error) => {
                                    eprintln!("保存上传任务失败状态失败: {save_error}");
                                }
                            }
                        }
                    }
                }
                worker_state.upload_controls.lock().await.remove(&key);
                key
            });
            worker_keys.insert(abort_handle.id(), worker_key);
        }

        // Refill a freed package slot immediately; the periodic wake also picks
        // up newly enqueued tasks and applies live concurrency changes.
        wait_for_upload_worker_tick(&mut workers, &mut active_keys, &mut worker_keys, &state).await;
    }
}

fn persist_upload_history(
    state: &StateData,
    task: &store::UploadTaskRecord,
    row: &uploader_library::EpisodeRow,
    auth: &cloud_auth::UploadAuthorizeResponse,
    review_id: &str,
    manifest: &[uploader::ManifestEntry],
    meta_json: &str,
    qc_record_json: &str,
    status: &str,
    receipt: Option<&uploader::UploadReceipt>,
    error_message: &str,
    started_at: &str,
) -> anyhow::Result<()> {
    let manifest_json = serde_json::to_string(manifest)?;
    let receipt_json = receipt.map(serde_json::to_string).transpose()?.unwrap_or_default();
    let elapsed_ms = if status == "completed" {
        chrono::DateTime::parse_from_rfc3339(started_at).ok()
            .map(|start| (chrono::Utc::now() - start.with_timezone(&chrono::Utc)).num_milliseconds().max(0))
            .unwrap_or(0)
    } else { 0 };
    state.store.upsert_upload_record(&store::UploadRecord {
        source_id: task.source_id.clone(),
        episode_id: row.uuid.clone(),
        task_dir: row.task.clone(),
        owner_id: task.owner_id.clone(),
        upload_id: auth.upload_id.clone(),
        review_id: review_id.to_owned(),
        bucket: auth.bucket.clone(),
        region: auth.region.clone(),
        endpoint: auth.endpoint.clone(),
        prefix: auth.prefix.clone(),
        status: status.to_owned(),
        resumed: auth.resumed,
        file_count: manifest.len() as i64,
        total_bytes: manifest.iter().map(|entry| entry.size.min(i64::MAX as u64) as i64).sum(),
        duration_seconds: row.duration_seconds,
        elapsed_ms,
        meta_json: meta_json.to_owned(),
        qc_record_json: qc_record_json.to_owned(),
        manifest_json,
        receipt_json,
        error_message: error_message.to_owned(),
        started_at: started_at.to_owned(),
        completed_at: receipt.map(|value| value.completed_at.clone()).unwrap_or_default(),
    })?;
    Ok(())
}

async fn execute_upload_task(
    state: &StateData,
    mut task: store::UploadTaskRecord,
    control: Arc<AtomicU64>,
    file_limiter: Arc<DynamicFileLimiter>,
) -> anyhow::Result<()> {
    if control.load(Ordering::Acquire) != 0 { return Ok(()); }
    let settings = state.upload_settings.get();
    let cloud = cloud_snapshot_with_review_counts(state, &settings.api_url);
    let user = cloud.session.filter(|_| cloud.logged_in && !cloud.locked)
        .context("云端账号未登录或当前策略已锁定")?;
    let library = state.upload_library.clone();
    let snapshot = tokio::task::spawn_blocking(move || library.refresh()).await?;
    let row = snapshot.episodes.into_iter()
        .find(|row| row.id.replace('\\', "/") == task.source_id)
        .context("上传数据已不在当前采集目录中")?;
    anyhow::ensure!(row.uuid == task.episode_id, "采集数据 UUID 已变化，拒绝继续上传");
    anyhow::ensure!(row.status == "pass" && row.error.is_empty(),
        "只有目录状态正常、无错误的合格数据可以上传");
    // A receipt may have been persisted just before a crash while history/task
    // state was not. Allow that task to reach the cloud-status reconciliation
    // below; if the cloud has no matching completion, do not start a new upload.

    if control.load(Ordering::Acquire) != 0 { return Ok(()); }
    task.status = "preparing".to_owned();
    task.error_message.clear();
    task.updated_at = chrono::Utc::now().to_rfc3339();
    if !state.store.update_upload_task_if_status(&task, "queued")? { return Ok(()); }
    notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
    append_upload_log(state, &task.owner_id, format!("开始准备上传：{}", task.source_id));
    flush_pending_review_sync(state).await;
    match state.store.review_sync_status(&user.id, &task.source_id)? {
        Some((status, error)) => anyhow::bail!("质检记录尚未完成云端同步（{status}）：{error}"),
        None => {}
    }

    let directory = PathBuf::from(&row.directory);
    let mut manifest = create_upload_manifest_cancellable(directory.clone(), control.clone()).await?;
    crate::uploader::validate_upload_manifest(&manifest)?;
    let mut total_bytes = manifest.iter().try_fold(0i64, |sum, entry| {
        sum.checked_add(i64::try_from(entry.size).ok()?)
    }).context("上传目录总大小超出支持范围")?;
    anyhow::ensure!(task.total_bytes == total_bytes,
        "入队后上传目录总大小发生变化，拒绝继续上传");

    let identity = crate::uploader::compute_recording_identity(&directory, Path::new(&row.file))?;
    let status = state.cloud_auth.check_uploads_status(
        &settings.api_url, &settings.client_version,
        cloud_auth::UploadStatusRequest { sources: vec![cloud_auth::UploadStatusSource {
            source_id: task.source_id.clone(),
            identity: cloud_auth::RecordingIdentity {
                final_file: identity.final_file.clone(), size: identity.size as i64,
                mtime_ms: identity.mtime_ms, record_sha256: identity.record_sha256.clone(),
            },
        }] },
    ).await?;
    if let Some(confirmed) = status.uploads.iter().find(|upload|
        upload.source_id.replace('\\', "/") == task.source_id
    ) {
        anyhow::ensure!(
            confirmed.identity.final_file == identity.final_file
                && confirmed.identity.size == identity.size as i64
                && (confirmed.identity.mtime_ms - identity.mtime_ms).abs() < 1.0
                && confirmed.identity.record_sha256 == identity.record_sha256,
            "云端已完成记录与当前本地数据指纹不一致，拒绝补写上传回执"
        );
        let receipt = crate::uploader::write_upload_receipt(
            &directory, Path::new(&row.file), &confirmed.upload_id,
            &confirmed.prefix, &confirmed.completed_at,
        )?;
        state.store.save_upload_receipt(&row.uuid, &receipt)?;
        let meta_path = crate::uploader::validate_upload_path(&directory, "meta.json")?;
        let meta_json = tokio::fs::read_to_string(&meta_path).await.unwrap_or_default();
        let qc_record_path = crate::uploader::validate_upload_path(&directory, "qc_record.json")?;
        let qc_record_json = tokio::fs::read_to_string(&qc_record_path).await.unwrap_or_default();
        let confirmed_auth = cloud_auth::UploadAuthorizeResponse {
            status: "complete".to_owned(),
            upload_id: confirmed.upload_id.clone(),
            bucket: String::new(),
            region: String::new(),
            endpoint: String::new(),
            prefix: confirmed.prefix.clone(),
            resumed: true,
            completed_at: confirmed.completed_at.clone(),
            credentials: None,
        };
        persist_upload_history(
            state, &task, &row, &confirmed_auth, "", &manifest, &meta_json,
            &qc_record_json, "completed", Some(&receipt), "", "",
        )?;
        task.status = "completed".to_owned();
        task.upload_id = confirmed.upload_id.clone();
        task.prefix = confirmed.prefix.clone();
        task.progress = 1.0;
        task.transferred_bytes = total_bytes;
        task.completed_at = receipt.completed_at;
        task.error_message.clear();
        task.retry_at_unix_ms = 0;
        task.retry_count = 0;
        task.manual_retry_only = false;
        task.updated_at = chrono::Utc::now().to_rfc3339();
        if state.store.update_upload_task_if_status(&task, "preparing")? {
            notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
            append_upload_log(&state, &task.owner_id,
                format!("云端已确认上传完成，已恢复本地回执：{}", task.source_id));
        }
        return Ok(());
    }
    anyhow::ensure!(
        !row.uploaded,
        "本地已有上传回执，但云端未确认对应完成记录；为避免重复上传，已停止自动恢复"
    );
    let review = status.reviews.iter().find(|review|
        review.user_id == user.id
            && cloud_review_matches_episode(review, &review.id, &task.source_id, &row.uuid)
    ).context("云端未确认该数据对应的合格质检记录")?;

    let meta_path = crate::uploader::validate_upload_path(&directory, "meta.json")?;
    let meta_json = tokio::fs::read_to_string(&meta_path).await?;
    let meta: serde_json::Value = serde_json::from_str(&meta_json)
        .context("解析 meta.json 失败")?;
    let qc_record_path = crate::uploader::validate_upload_path(&directory, "qc_record.json")?;
    let qc_record_json = tokio::fs::read_to_string(&qc_record_path).await.unwrap_or_default();
    let upload_started_at = chrono::Utc::now().to_rfc3339();
    let cloud_manifest = manifest.iter().map(|entry| cloud_auth::CloudManifestEntry {
        path: entry.path.clone(), size: entry.size as i64, sha256: entry.sha256.clone(),
    }).collect();
    if control.load(Ordering::Acquire) != 0 { return Ok(()); }
    task.status = "authorizing".to_owned();
    task.updated_at = chrono::Utc::now().to_rfc3339();
    if !state.store.update_upload_task_if_status(&task, "preparing")? { return Ok(()); }
    notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
    let mut authorize_request = cloud_auth::UploadAuthorizeRequest {
        review_id: review.id.clone(), relative_directory: task.source_id.clone(),
        manifest: cloud_manifest, resume: true, meta, metadata_policy: "cloud-original".to_owned(),
    };
    let auth = match state.cloud_auth.authorize_upload(
        &settings.api_url, &settings.client_version, authorize_request.clone(),
    ).await {
        Ok(auth) => auth,
        Err(error) => {
            let Some(api_error) = error.downcast_ref::<cloud_auth::CloudApiError>() else {
                return Err(error);
            };
            if api_error.code != "RESUME_METADATA_MISMATCH" {
                return Err(error);
            }
            let recovery = api_error.details.as_ref()
                .and_then(|details| details.get("recovery"))
                .context("云端返回元数据不一致，但未提供可用恢复信息")?;
            anyhow::ensure!(
                recovery.get("kind").and_then(serde_json::Value::as_str)
                    == Some("original-pass-metadata"),
                "云端元数据恢复类型不受支持"
            );
            let recovery_meta = recovery.get("meta")
                .filter(|meta| meta.is_object())
                .context("云端原始合格记录缺少有效 meta.json")?.clone();
            anyhow::ensure!(
                recovery_meta.get("episode-uuid").and_then(serde_json::Value::as_str)
                    == Some(row.uuid.as_str()),
                "云端原始 meta.json 与当前采集目录不匹配"
            );
            if control.load(Ordering::Acquire) != 0 { return Ok(()); }
            let expected_meta = manifest.iter().find(|entry| entry.path == "meta.json")
                .context("上传清单缺少 meta.json")?.clone();
            let recovery_fields = recovery.get("fields")
                .and_then(serde_json::Value::as_array)
                .map(|items| items.iter().filter_map(serde_json::Value::as_str)
                    .map(str::to_owned).collect::<Vec<_>>())
                .unwrap_or_default();
            crate::uploader::restore_cloud_metadata(
                &directory, &recovery_meta, &expected_meta, &review.id, &recovery_fields,
            )?;

            let repaired_manifest = create_upload_manifest_cancellable(
                directory.clone(), control.clone(),
            ).await?;
            crate::uploader::validate_upload_manifest(&repaired_manifest)?;
            anyhow::ensure!(
                crate::uploader::manifest_equal_ignoring_meta(&manifest, &repaired_manifest),
                "修复采集信息期间其他原始文件发生变化，已保留 meta.json 备份，请重新扫描后重试"
            );
            if control.load(Ordering::Acquire) != 0 { return Ok(()); }
            authorize_request.manifest = repaired_manifest.iter().map(|entry| {
                cloud_auth::CloudManifestEntry {
                    path: entry.path.clone(), size: entry.size as i64, sha256: entry.sha256.clone(),
                }
            }).collect();
            authorize_request.meta = recovery_meta;
            let refreshed = state.cloud_auth.authorize_upload(
                &settings.api_url, &settings.client_version, authorize_request.clone(),
            ).await?;
            manifest = repaired_manifest;
            total_bytes = manifest.iter().try_fold(0i64, |sum, entry| {
                sum.checked_add(i64::try_from(entry.size).ok()?)
            }).context("修复后上传目录总大小超出支持范围")?;
            task.total_bytes = total_bytes;
            task.recovery_note =
                "已按云端原合格记录修正 meta.json，原文件已备份并记录审计；继续恢复上传。".to_owned();
            task.updated_at = chrono::Utc::now().to_rfc3339();
            if state.store.update_upload_task_if_status(&task, "authorizing")? {
                notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
            }
            refreshed
        }
    };

    if auth.status != "complete" {
        persist_upload_history(
            state, &task, &row, &auth, &review.id, &manifest, &meta_json,
            &qc_record_json, "authorized", None, "", &upload_started_at,
        )?;
    }

    if auth.status == "complete" {
        if control.load(Ordering::Acquire) != 0 { return Ok(()); }
        let receipt = crate::uploader::write_upload_receipt(
            &directory, Path::new(&row.file), &auth.upload_id, &auth.prefix, &auth.completed_at,
        )?;
        state.store.save_upload_receipt(&row.uuid, &receipt)?;
        persist_upload_history(
            state, &task, &row, &auth, &review.id, &manifest, &meta_json,
            &qc_record_json, "completed", Some(&receipt), "", &upload_started_at,
        )?;
        task.status = "completed".to_owned();
        task.upload_id = auth.upload_id;
        task.prefix = auth.prefix;
        task.progress = 1.0;
        task.transferred_bytes = total_bytes;
        task.completed_at = receipt.completed_at;
        task.updated_at = chrono::Utc::now().to_rfc3339();
        task.error_message.clear();
        if !state.store.update_upload_task_if_status(&task, "authorizing")? { return Ok(()); }
        notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
        return Ok(());
    }

    anyhow::ensure!(auth.bucket == "prt-embodied-data", "云端返回了不允许的 OSS Bucket");
    anyhow::ensure!(auth.region == "cn-beijing", "云端返回了不允许的 OSS Region");
    anyhow::ensure!(matches!(auth.endpoint.trim(),
        "oss-cn-beijing.aliyuncs.com" | "oss-cn-beijing-internal.aliyuncs.com"
        | "https://oss-cn-beijing.aliyuncs.com" | "https://oss-cn-beijing-internal.aliyuncs.com"),
        "云端返回了不允许的 OSS Endpoint");
    anyhow::ensure!(crate::uploader::valid_upload_prefix(&auth.prefix), "云端返回的 OSS 前缀无效");
    let credentials = auth.credentials.as_ref().context("云端未返回 OSS STS 凭据")?;
    anyhow::ensure!(!credentials.access_key_id.trim().is_empty()
        && !credentials.access_key_secret.trim().is_empty()
        && !credentials.security_token.trim().is_empty(), "OSS STS 凭据不完整");

    if control.load(Ordering::Acquire) != 0 { return Ok(()); }
    let resume_existing_session = !task.upload_id.is_empty() && task.upload_id == auth.upload_id;
    task.upload_id = auth.upload_id.clone();
    task.prefix = auth.prefix.clone();
    task.status = "uploading".to_owned();
    task.updated_at = chrono::Utc::now().to_rfc3339();
    if !state.store.update_upload_task_if_status(&task, "authorizing")? { return Ok(()); }
    notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
    persist_upload_history(
        state, &task, &row, &auth, &review.id, &manifest, &meta_json,
        &qc_record_json, "uploading", None, "", &upload_started_at,
    )?;
    append_upload_log(&state, &task.owner_id, format!("开始传输：{}（{} 个文件，共 {} 字节）", task.source_id, manifest.len(), total_bytes));

    let checkpoint_root = Path::new(state.store.path()).parent().unwrap_or_else(|| Path::new("."))
        .join("mcap-time-upload").join("checkpoints");
    let checkpoint_id = format!("{:x}", Sha256::digest(format!("{}:{}", task.source_id, auth.upload_id).as_bytes()));
    let checkpoint_dir = checkpoint_root.join(checkpoint_id);
    tokio::fs::create_dir_all(&checkpoint_dir).await?;
    let oss = crate::oss_transfer::OssTransferClient::new(&auth.endpoint, &auth.region, &auth.bucket, credentials)?;
    let oss = Arc::new(RwLock::new(Arc::new(oss)));
    let sts_refresh_gate = Arc::new(tokio::sync::Mutex::new(()));
    let sts_generation = Arc::new(AtomicU64::new(0));
    let progress_values = Arc::new(std::sync::Mutex::new(HashMap::<String, u64>::new()));
    let abort_remaining_files = Arc::new(AtomicBool::new(false));
    let prefix = auth.prefix.trim_end_matches('/').to_owned();
    let file_context = FileUploadContext {
        state: state.clone(),
        task: task.clone(),
        settings: settings.clone(),
        directory: directory.clone(),
        checkpoint_dir: checkpoint_dir.clone(),
        prefix: prefix.clone(),
        resume_existing_session,
        total_bytes,
        control: control.clone(),
        file_limiter: file_limiter.clone(),
        oss,
        sts_refresh_gate,
        sts_generation,
        auth: auth.clone(),
        authorize_request: authorize_request.clone(),
        progress_values: progress_values.clone(),
        abort_remaining_files: abort_remaining_files.clone(),
    };

    let local_file_limit = file_concurrency_for_packages(settings.concurrency);
    let mut uploads = futures_util::stream::iter(manifest.clone().into_iter())
        .map(|entry| {
            let context = file_context.clone();
            async move {
                if context.abort_remaining_files.load(Ordering::Acquire) {
                    return Ok(());
                }
                let result = upload_manifest_entry(context.clone(), entry).await;
                if result.is_err() {
                    context.abort_remaining_files.store(true, Ordering::Release);
                }
                result
            }
        })
        .buffer_unordered(local_file_limit);
    let mut first_file_error: Option<anyhow::Error> = None;
    let mut report_interval = tokio::time::interval(Duration::from_secs(5));
    report_interval.tick().await;
    loop {
        tokio::select! {
            result = futures_util::StreamExt::next(&mut uploads) => {
                match result {
                    Some(Ok(())) => {}
                    Some(Err(error)) => {
                        if first_file_error.is_none() {
                            first_file_error = Some(error);
                        }
                    }
                    None => break,
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(250)) => {
                if control.load(Ordering::Acquire) != 0 {
                    return Ok(());
                }
            }
            _ = report_interval.tick() => {
                if control.load(Ordering::Acquire) != 0 {
                    return Ok(());
                }
                let current = total_file_progress(&progress_values).min(total_bytes.max(0) as u64);
                let progress = if total_bytes > 0 { current as f64 / total_bytes as f64 } else { 0.0 };
                let _ = state.cloud_auth.report_upload_progress(
                    &settings.api_url,
                    &settings.client_version,
                    cloud_auth::UploadProgressReport {
                        source_id: task.source_id.clone(),
                        upload_id: auth.upload_id.clone(),
                        status: "uploading".to_owned(),
                        progress,
                        transferred_bytes: current as i64,
                        total_bytes,
                        error: None,
                    },
                ).await;
            }
        }
    }
    if let Some(error) = first_file_error {
        return Err(error);
    }
    if control.load(Ordering::Acquire) != 0 { return Ok(()); }

    task.transferred_bytes = total_bytes;
    task.progress = 1.0;
    task.updated_at = chrono::Utc::now().to_rfc3339();
    let _ = state.store.update_upload_task_progress(&task)?;
    notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
    append_upload_log(&state, &task.owner_id, format!("上传完成：{}", task.source_id));
    let _ = state.cloud_auth.report_upload_progress(
        &settings.api_url,
        &settings.client_version,
        cloud_auth::UploadProgressReport {
            source_id: task.source_id.clone(),
            upload_id: auth.upload_id.clone(),
            status: "uploading".to_owned(),
            progress: 1.0,
            transferred_bytes: total_bytes,
            total_bytes,
            error: None,
        },
    ).await;

    if control.load(Ordering::Acquire) != 0 { return Ok(()); }
    let after_manifest = create_upload_manifest_cancellable(
        directory.clone(), control.clone(),
    ).await?;
    anyhow::ensure!(crate::uploader::manifest_equal(&manifest, &after_manifest),
        "上传期间目录发生变化，云端不会确认完成，请重新质检");
    task.status = "verifying".to_owned();
    task.progress = 1.0;
    task.transferred_bytes = total_bytes;
    task.updated_at = chrono::Utc::now().to_rfc3339();
    if !state.store.update_upload_task_if_status(&task, "uploading")? { return Ok(()); }
    notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);

    let current_cloud = state.cloud_auth.snapshot(&settings.api_url);
    anyhow::ensure!(current_cloud.logged_in && !current_cloud.locked
        && current_cloud.session.as_ref().is_some_and(|session| session.id == task.owner_id),
        "上传期间云端账号或准入策略发生变化，拒绝提交完成确认");
    if control.load(Ordering::Acquire) != 0 { return Ok(()); }
    task.status = "completing".to_owned();
    task.updated_at = chrono::Utc::now().to_rfc3339();
    if !state.store.update_upload_task_if_status(&task, "verifying")? { return Ok(()); }
    notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
    let completed = state.cloud_auth.complete_upload(&settings.api_url, &settings.client_version,
        &auth.upload_id, auth.resumed).await?;
    anyhow::ensure!(completed.ok, "云端未确认上传完成");
    let completed_at = completed.upload.as_ref().map(|upload| {
        anyhow::ensure!(
            upload.upload_id.trim().is_empty() || upload.upload_id == auth.upload_id,
            "云端完成响应中的上传 ID 与当前会话不一致"
        );
        Ok::<&str, anyhow::Error>(upload.completed_at.trim())
    }).transpose()?.filter(|value| !value.is_empty()).unwrap_or("");
    let receipt = crate::uploader::write_upload_receipt(
        &directory, Path::new(&row.file), &auth.upload_id, &auth.prefix, completed_at,
    )?;
    state.store.save_upload_receipt(&row.uuid, &receipt)?;
    persist_upload_history(
        state, &task, &row, &auth, &review.id, &manifest, &meta_json,
        &qc_record_json, "completed", Some(&receipt), "", &upload_started_at,
    )?;
    task.status = "completed".to_owned();
    task.completed_at = receipt.completed_at;
    task.progress = 1.0;
    task.transferred_bytes = total_bytes;
    task.error_message.clear();
    task.updated_at = chrono::Utc::now().to_rfc3339();
    if !state.store.update_upload_task_if_status(&task, "completing")? { return Ok(()); }
    notify_upload_task(&state, &task.owner_id, &task.source_id, UploadEventKind::Patch);
    let _ = state.cloud_auth.report_upload_progress(&settings.api_url, &settings.client_version,
        cloud_auth::UploadProgressReport {
            source_id: task.source_id.clone(), upload_id: auth.upload_id,
            status: "completed".to_owned(), progress: 1.0,
            transferred_bytes: total_bytes, total_bytes, error: None,
        }).await;
    Ok(())
}

fn upload_control_key(owner_id: &str, source_id: &str) -> String {
    format!("{owner_id}:{source_id}")
}

fn upload_control_signal(action: &str) -> Option<u64> {
    match action {
        "pause" => Some(1),
        "cancel" => Some(2),
        // Resume is queued for a fresh worker. Never clear the old worker's
        // cancellation signal while it is still unwinding.
        _ => None,
    }
}


async fn update_upload_task_action(
    state: StateData,
    request: UploadTaskActionRequest,
    action: &'static str,
) -> axum::response::Response {
    let settings = state.upload_settings.get();
    let cloud = state.cloud_auth.snapshot(&settings.api_url);
    let Some(user) = cloud.session.filter(|_| cloud.logged_in) else {
        return (StatusCode::UNAUTHORIZED, Json(ApiError {
            error: "请先登录云端账号".to_owned(),
        })).into_response();
    };
    let source_id = request.source_id.trim().replace('\\', "/");
    if source_id.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(ApiError {
            error: "缺少数据条目 ID".to_owned(),
        })).into_response();
    }
    let updated_at = chrono::Utc::now().to_rfc3339();
    let Some(next_status) = (match state.store.control_upload_task_status(
        &user.id, &source_id, action, &updated_at,
    ) {
        Ok(status) => status,
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError {
            error: format!("更新上传任务失败：{error}"),
        })).into_response(),
    }) else {
        let exists = state.store.load_upload_tasks_by_ids(&user.id, std::slice::from_ref(&source_id)).ok()
            .is_some_and(|tasks| !tasks.is_empty());
        return if exists {
            (StatusCode::CONFLICT, Json(ApiError {
                error: match action {
                    "pause" => "当前任务状态不支持暂停",
                    "resume" => "只有已暂停任务可以恢复",
                    "cancel" => "当前任务不能取消",
                    _ => "不支持的上传任务操作",
                }.to_owned(),
            })).into_response()
        } else {
            (StatusCode::NOT_FOUND, Json(ApiError {
                error: "上传队列中不存在该任务".to_owned(),
            })).into_response()
        };
    };

    let key = upload_control_key(&user.id, &source_id);
    if let Some(value) = upload_control_signal(action) {
        if let Some(control) = state.upload_controls.lock().await.get(&key) {
            control.store(value, Ordering::Release);
        }
    }
    let current_task = state.store.load_upload_tasks_by_ids(
        &user.id, std::slice::from_ref(&source_id),
    ).ok().and_then(|mut tasks| tasks.pop());
    if matches!(action, "pause" | "cancel") {
        if let Some(task) = current_task.as_ref() {
            if let Err(error) = state.store.update_upload_record_status(
                &user.id, &source_id, &task.upload_id, &next_status, "", "",
            ) {
                eprintln!("更新上传历史状态失败: {error}");
            }
        }
    }
    notify_upload_task(&state, &user.id, &source_id, UploadEventKind::Patch);
    append_upload_log(&state, &user.id, format!("{}上传任务：{}", match action { "pause" => "暂停", "resume" => "恢复", "cancel" => "取消", _ => "更新" }, source_id));
    let updated = state.store.load_upload_tasks_by_ids(&user.id, std::slice::from_ref(&source_id)).ok()
        .and_then(|mut tasks| tasks.pop());
    Json(serde_json::json!({ "task": updated, "status": next_status, "message": match action {
        "pause" => "任务已暂停，上传断点已保留。",
        "resume" => "任务已恢复到上传队列。",
        "cancel" => "任务已取消。",
        _ => "任务状态已更新。",
    }})).into_response()
}

async fn pause_upload_task(
    State(state): State<StateData>,
    Json(request): Json<UploadTaskActionRequest>,
) -> impl IntoResponse {
    update_upload_task_action(state, request, "pause").await
}

async fn resume_upload_task(
    State(state): State<StateData>,
    Json(request): Json<UploadTaskActionRequest>,
) -> impl IntoResponse {
    update_upload_task_action(state, request, "resume").await
}

async fn cancel_upload_task(
    State(state): State<StateData>,
    Json(request): Json<UploadTaskActionRequest>,
) -> impl IntoResponse {
    update_upload_task_action(state, request, "cancel").await
}

async fn get_upload_tasks(State(state): State<StateData>) -> impl IntoResponse {
    let settings = state.upload_settings.get();
    let cloud = state.cloud_auth.snapshot(&settings.api_url);
    let Some(user) = cloud.session else {
        return (StatusCode::UNAUTHORIZED, Json(ApiError {
            error: "请先登录云端账号".to_owned(),
        })).into_response();
    };
    match state.store.load_upload_tasks(&user.id) {
        Ok(tasks) => Json(serde_json::json!({
            "tasks": tasks,
            "ownerId": user.id,
        })).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError { error: format!("读取上传任务状态失败: {error}") }),
        ).into_response(),
    }
}

async fn upload_events(State(state): State<StateData>) -> axum::response::Response {
    let settings = state.upload_settings.get();
    let cloud = state.cloud_auth.snapshot(&settings.api_url);
    let Some(user) = cloud.session.filter(|_| cloud.logged_in) else {
        return StatusCode::NO_CONTENT.into_response();
    };
    let owner_id = user.id;
    let mut receiver = state.upload_events.subscribe();
    // Capture the cursor before loading the initial snapshot. Mutations racing
    // with that query remain in the journal and are replayed after the snapshot.
    let cursor = *receiver.borrow();
    let auth_check = tokio::time::interval(Duration::from_secs(5));
    let stream = futures_util::stream::unfold(
        (state, receiver, owner_id, true, cursor, auth_check,
         tokio::time::Instant::now(), VecDeque::<Event>::new()),
        |(state, mut receiver, owner_id, initial, mut cursor, mut auth_check,
          mut last_emit, mut pending)| async move {
            if let Some(event) = pending.pop_front() {
                return Some((Ok::<Event, std::convert::Infallible>(event),
                    (state, receiver, owner_id, initial, cursor, auth_check, last_emit, pending)));
            }
            if !initial {
                // The initial snapshot may race with a notification that was
                // already observed by borrow_and_update(). Check the journal
                // before sleeping so that such entries cannot be stranded.
                let (journal_version, _, _) = upload_event_journal_since(&state, cursor);
                if journal_version == cursor {
                    loop {
                        tokio::select! {
                            changed = receiver.changed() => {
                                if changed.is_err() { return None; }
                                break;
                            }
                            _ = auth_check.tick() => {
                                let settings = state.upload_settings.get();
                                let cloud = state.cloud_auth.snapshot(&settings.api_url);
                                if !cloud.logged_in || cloud.session.as_ref().is_none_or(|session| session.id != owner_id) {
                                    return None;
                                }
                            }
                        }
                    }
                }
                let remaining = Duration::from_millis(500).saturating_sub(last_emit.elapsed());
                if !remaining.is_zero() { tokio::time::sleep(remaining).await; }
            }

            let _ = *receiver.borrow_and_update();
            let settings = state.upload_settings.get();
            let cloud = state.cloud_auth.snapshot(&settings.api_url);
            if !cloud.logged_in || cloud.session.as_ref().is_none_or(|session| session.id != owner_id) {
                return None;
            }

            if initial {
                let tasks = match state.store.load_upload_tasks(&owner_id) {
                    Ok(tasks) => tasks,
                    Err(error) => {
                        let event = Event::default().event("tasks")
                            .data(serde_json::json!({ "error": format!("读取上传任务状态失败: {error}") }).to_string());
                        last_emit = tokio::time::Instant::now();
                        return Some((Ok::<Event, std::convert::Infallible>(event),
                            (state, receiver, owner_id, false, cursor, auth_check, last_emit, pending)));
                    }
                };
                let event = Event::default().event("tasks")
                    .data(serde_json::json!({ "tasks": tasks, "ownerId": owner_id }).to_string());
                last_emit = tokio::time::Instant::now();
                return Some((Ok::<Event, std::convert::Infallible>(event),
                    (state, receiver, owner_id, false, cursor, auth_check, last_emit, pending)));
            }

            let (latest, oldest, entries) = upload_event_journal_since(&state, cursor);
            if oldest.is_some_and(|oldest| cursor.saturating_add(1) < oldest) {
                let tasks = match state.store.load_upload_tasks(&owner_id) {
                    Ok(tasks) => tasks,
                    Err(error) => {
                        let event = Event::default().event("tasks")
                            .data(serde_json::json!({ "error": format!("读取上传任务状态失败: {error}") }).to_string());
                        last_emit = tokio::time::Instant::now();
                        return Some((Ok::<Event, std::convert::Infallible>(event),
                            (state, receiver, owner_id, false, cursor, auth_check, last_emit, pending)));
                    }
                };
                cursor = latest;
                let event = Event::default().event("tasks")
                    .data(serde_json::json!({ "tasks": tasks, "ownerId": owner_id }).to_string());
                last_emit = tokio::time::Instant::now();
                return Some((Ok::<Event, std::convert::Infallible>(event),
                    (state, receiver, owner_id, false, cursor, auth_check, last_emit, pending)));
            }

            let (patch_ids, progress_ids) = collect_upload_dirty_ids(&entries, &owner_id);
            let previous_cursor = cursor;
            let mut requested_ids = patch_ids.iter().chain(progress_ids.iter()).cloned().collect::<Vec<_>>();
            requested_ids.sort_unstable();
            requested_ids.dedup();
            let tasks = if requested_ids.is_empty() { Vec::new() } else {
                match state.store.load_upload_tasks_by_ids(&owner_id, &requested_ids) {
                    Ok(tasks) => tasks,
                    Err(error) => {
                        let event = Event::default().event("tasks")
                            .data(serde_json::json!({ "error": format!("读取上传任务状态失败: {error}") }).to_string());
                        last_emit = tokio::time::Instant::now();
                        cursor = previous_cursor;
                        return Some((Ok::<Event, std::convert::Infallible>(event),
                            (state, receiver, owner_id, false, cursor, auth_check, last_emit, pending)));
                    }
                }
            };
            cursor = latest;
            let by_id = tasks.into_iter().map(|task| (task.source_id.clone(), task))
                .collect::<HashMap<_, _>>();
            let changed_tasks = patch_ids.iter().filter_map(|id| by_id.get(id).cloned()).collect::<Vec<_>>();
            let removed = patch_ids.iter().filter(|id| !by_id.contains_key(*id)).cloned().collect::<Vec<_>>();
            let active_progress = progress_ids.iter()
                .filter_map(|id| by_id.get(id))
                .filter(|task| matches!(task.status.as_str(),
                    "preparing" | "authorizing" | "uploading" | "verifying" | "completing"))
                .map(|task| serde_json::json!({
                    "sourceId": task.source_id,
                    "status": task.status,
                    "progress": task.progress,
                    "transferredBytes": task.transferred_bytes,
                    "totalBytes": task.total_bytes,
                    "speedBytesPerSec": task.speed_bytes_per_sec,
                    "currentFile": task.current_file,
                }))
                .collect::<Vec<_>>();

            if !changed_tasks.is_empty() || !removed.is_empty() {
                pending.push_back(Event::default().event("patch")
                    .data(serde_json::json!({ "tasks": changed_tasks, "removed": removed }).to_string()));
            }
            if !active_progress.is_empty() {
                pending.push_back(Event::default().event("progress")
                    .data(serde_json::json!({ "activeTasks": active_progress }).to_string()));
            }
            last_emit = tokio::time::Instant::now();
            let event = pending.pop_front().unwrap_or_else(|| Event::default().event("noop").data("{}"));
            Some((Ok::<Event, std::convert::Infallible>(event),
                (state, receiver, owner_id, false, cursor, auth_check, last_emit, pending)))
        },
    );
    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("keep-alive"))
        .into_response()
}

async fn clear_upload_logs(State(state): State<StateData>) -> impl IntoResponse {
    let settings = state.upload_settings.get();
    let cloud = state.cloud_auth.snapshot(&settings.api_url);
    let Some(user) = cloud.session.filter(|_| cloud.logged_in) else {
        return (StatusCode::UNAUTHORIZED, Json(ApiError { error: "请先登录云端账号".to_owned() })).into_response();
    };
    let mut journal = state.upload_log_journal.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let seq = journal.clear_owner(&user.id);
    state.upload_log_events.send_modify(|current| *current = seq);
    Json(serde_json::json!({ "ok": true, "seq": seq })).into_response()
}

async fn upload_log_events(State(state): State<StateData>) -> axum::response::Response {
    let settings = state.upload_settings.get();
    let cloud = state.cloud_auth.snapshot(&settings.api_url);
    let Some(user) = cloud.session.filter(|_| cloud.logged_in) else { return StatusCode::NO_CONTENT.into_response(); };
    let owner_id = user.id;
    let mut receiver = state.upload_log_events.subscribe();
    let stream = futures_util::stream::unfold(
        (state, receiver, owner_id, true, 0_u64, tokio::time::interval(Duration::from_secs(5))),
        |(state, mut receiver, owner_id, initial, mut cursor, mut auth_check)| async move {
            if !initial {
                loop {
                    tokio::select! {
                        changed = receiver.changed() => { if changed.is_err() { return None; } break; }
                        _ = auth_check.tick() => {
                            let settings = state.upload_settings.get();
                            let cloud = state.cloud_auth.snapshot(&settings.api_url);
                            if !cloud.logged_in || cloud.session.as_ref().is_none_or(|session| session.id != owner_id) { return None; }
                        }
                    }
                }
            }
            let settings = state.upload_settings.get();
            let cloud = state.cloud_auth.snapshot(&settings.api_url);
            if !cloud.logged_in || cloud.session.as_ref().is_none_or(|session| session.id != owner_id) { return None; }
            // Initial replay stays small; later deltas can drain the full bounded journal
            // so bursts larger than the initial batch are never skipped by advancing the cursor.
            let limit = if initial { UPLOAD_LOG_INITIAL_LIMIT } else { UPLOAD_LOG_HISTORY_CAPACITY };
            let (latest, logs, reset) = upload_log_snapshot(&state, &owner_id, cursor, limit);
            cursor = latest;
            let event = Event::default().event("log").data(serde_json::json!({
                "seq": latest, "logs": logs, "reset": reset
            }).to_string());
            Some((Ok::<Event, std::convert::Infallible>(event), (state, receiver, owner_id, false, cursor, auth_check)))
        },
    );
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("keep-alive")).into_response()
}

async fn get_upload_state(State(state): State<StateData>) -> impl IntoResponse {
    let settings = state.upload_settings.get();
    Json(serde_json::json!({
        "cloud": cloud_snapshot_with_review_counts(&state, &settings.api_url),
        "settings": settings,
        "roots": state.upload_library.roots(),
    }))
}

async fn get_cloud_state(State(state): State<StateData>) -> impl IntoResponse {
    let settings = state.upload_settings.get();
    Json(cloud_snapshot_with_review_counts(&state, &settings.api_url))
}

async fn refresh_cloud_state(State(state): State<StateData>) -> impl IntoResponse {
    let settings = state.upload_settings.get();
    match state.cloud_auth.refresh(&settings.api_url, &settings.client_version).await {
        Ok(_) => (StatusCode::OK, Json(cloud_snapshot_with_review_counts(&state, &settings.api_url))).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn cloud_login(
    State(state): State<StateData>,
    Json(request): Json<CloudLoginRequest>,
) -> impl IntoResponse {
    let settings = state.upload_settings.get();
    match state.cloud_auth.login(
        &settings.api_url,
        &settings.client_version,
        &request.username,
        &request.password,
    ).await {
        Ok(_) => (StatusCode::OK, Json(cloud_snapshot_with_review_counts(&state, &settings.api_url))).into_response(),
        Err(error) => (StatusCode::BAD_REQUEST, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn cloud_register(
    State(state): State<StateData>,
    Json(request): Json<CloudRegisterRequest>,
) -> impl IntoResponse {
    let settings = state.upload_settings.get();
    match state.cloud_auth.register(
        &settings.api_url,
        &settings.client_version,
        &request.username,
        &request.password,
        &request.supplier,
    ).await {
        Ok(_) => (StatusCode::OK, Json(cloud_snapshot_with_review_counts(&state, &settings.api_url))).into_response(),
        Err(error) => (StatusCode::BAD_REQUEST, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

fn file_concurrency_for_packages(package_concurrency: usize) -> usize {
    package_concurrency.saturating_mul(2).clamp(4, 12)
}

struct DynamicFileLimiter {
    state: std::sync::Mutex<DynamicFileLimiterState>,
    changed: Notify,
}
struct DynamicFileLimiterState { active: usize, limit: usize }

impl DynamicFileLimiter {
    fn new(limit: usize) -> Self {
        Self {
            state: std::sync::Mutex::new(DynamicFileLimiterState { active: 0, limit: limit.max(1) }),
            changed: Notify::new(),
        }
    }
    fn set_limit(&self, limit: usize) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.limit = limit.max(1);
        drop(state);
        self.changed.notify_waiters();
    }
    async fn acquire(self: &Arc<Self>) -> DynamicFilePermit {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                if state.active < state.limit {
                    state.active += 1;
                    return DynamicFilePermit { limiter: self.clone() };
                }
            }
            notified.await;
        }
    }
    async fn acquire_or_cancel(
        self: &Arc<Self>,
        control: &AtomicU64,
    ) -> Option<DynamicFilePermit> {
        loop {
            if control.load(Ordering::Acquire) != 0 {
                return None;
            }
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                if control.load(Ordering::Acquire) != 0 {
                    return None;
                }
                if state.active < state.limit {
                    state.active += 1;
                    return Some(DynamicFilePermit { limiter: self.clone() });
                }
            }
            tokio::select! {
                _ = &mut notified => {},
                _ = tokio::time::sleep(Duration::from_millis(100)) => {},
            }
        }
    }
    #[cfg(test)]
    fn snapshot(&self) -> (usize, usize) {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        (state.active, state.limit)
    }
}
struct DynamicFilePermit { limiter: Arc<DynamicFileLimiter> }
impl Drop for DynamicFilePermit {
    fn drop(&mut self) {
        let mut state = self.limiter.state.lock().unwrap_or_else(|p| p.into_inner());
        state.active = state.active.saturating_sub(1);
        drop(state);
        self.limiter.changed.notify_waiters();
    }
}


#[derive(Clone)]
struct FileUploadContext {
    state: StateData,
    task: store::UploadTaskRecord,
    settings: upload_settings::UploadSettings,
    directory: PathBuf,
    checkpoint_dir: PathBuf,
    prefix: String,
    resume_existing_session: bool,
    total_bytes: i64,
    control: Arc<AtomicU64>,
    file_limiter: Arc<DynamicFileLimiter>,
    oss: Arc<RwLock<Arc<crate::oss_transfer::OssTransferClient>>>,
    sts_refresh_gate: Arc<tokio::sync::Mutex<()>>,
    sts_generation: Arc<AtomicU64>,
    auth: cloud_auth::UploadAuthorizeResponse,
    authorize_request: cloud_auth::UploadAuthorizeRequest,
    progress_values: Arc<std::sync::Mutex<HashMap<String, u64>>>,
    abort_remaining_files: Arc<AtomicBool>,
}

fn total_file_progress(values: &Arc<std::sync::Mutex<HashMap<String, u64>>>) -> u64 {
    values.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
        .values().copied().fold(0_u64, u64::saturating_add)
}

fn persist_file_progress(
    context: &FileUploadContext,
    file_path: &str,
    bytes: u64,
) {
    let mut values = context.progress_values
        .lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    values.insert(file_path.to_owned(), bytes);
    let current = values.values().copied().fold(0_u64, u64::saturating_add)
        .min(context.total_bytes.max(0) as u64);
    let mut progress_task = context.task.clone();
    progress_task.current_file = file_path.to_owned();
    progress_task.transferred_bytes = current as i64;
    progress_task.progress = if context.total_bytes > 0 {
        current as f64 / context.total_bytes as f64
    } else {
        0.0
    };
    progress_task.updated_at = chrono::Utc::now().to_rfc3339();
    if context.state.store.update_upload_task_progress(&progress_task).is_ok() {
        notify_upload_task(&context.state, &progress_task.owner_id, &progress_task.source_id, UploadEventKind::Progress);
    }
}

async fn wait_for_upload_control(control: Arc<AtomicU64>) -> u64 {
    loop {
        let value = control.load(Ordering::Acquire);
        if value != 0 {
            return value;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn create_upload_manifest_cancellable(
    directory: PathBuf,
    control: Arc<AtomicU64>,
) -> anyhow::Result<Vec<crate::uploader::ManifestEntry>> {
    let cancelled = Arc::new(AtomicBool::new(false));
    let worker_cancelled = cancelled.clone();
    let mut worker = tokio::task::spawn_blocking(move ||
        crate::uploader::create_manifest(&directory, Some(worker_cancelled.as_ref()))
    );
    tokio::select! {
        biased;
        result = &mut worker => {
            let manifest = result??;
            anyhow::ensure!(control.load(Ordering::Acquire) == 0, "上传任务已暂停或取消");
            Ok(manifest)
        }
        value = wait_for_upload_control(control.clone()) => {
            cancelled.store(true, Ordering::Release);
            let _ = worker.await;
            anyhow::bail!(if value == 2 { "上传任务已取消" } else { "上传任务已暂停" });
        }
    }
}

async fn compute_upload_file_sha256_cancellable(
    path: PathBuf,
    control: Arc<AtomicU64>,
) -> anyhow::Result<String> {
    let cancelled = Arc::new(AtomicBool::new(false));
    let worker_cancelled = cancelled.clone();
    let mut worker = tokio::task::spawn_blocking(move ||
        crate::uploader::compute_file_sha256(&path, Some(worker_cancelled.as_ref()))
    );
    tokio::select! {
        biased;
        result = &mut worker => {
            let hash = result??;
            anyhow::ensure!(control.load(Ordering::Acquire) == 0, "上传任务已暂停或取消");
            Ok(hash)
        }
        value = wait_for_upload_control(control.clone()) => {
            cancelled.store(true, Ordering::Release);
            let _ = worker.await;
            anyhow::bail!(if value == 2 { "上传任务已取消" } else { "上传任务已暂停" });
        }
    }
}

async fn upload_manifest_entry(
    context: FileUploadContext,
    entry: crate::uploader::ManifestEntry,
) -> anyhow::Result<()> {
    let Some(_file_slot) = context.file_limiter.acquire_or_cancel(&context.control).await else {
        return Ok(());
    };
    if context.control.load(Ordering::Acquire) != 0
        || context.abort_remaining_files.load(Ordering::Acquire)
    {
        return Ok(());
    }

    let local_path = crate::uploader::validate_upload_path(&context.directory, &entry.path)?;
    let metadata = tokio::fs::symlink_metadata(&local_path).await?;
    anyhow::ensure!(
        !metadata.file_type().is_symlink() && metadata.is_file() && metadata.len() == entry.size,
        "上传前文件发生变化：{}", entry.path
    );
    let hash_path = local_path.clone();
    let expected_hash = entry.sha256.clone();
    let actual_hash = compute_upload_file_sha256_cancellable(
        hash_path, context.control.clone(),
    ).await?;
    anyhow::ensure!(actual_hash == expected_hash, "上传前文件 SHA-256 已变化：{}", entry.path);

    let current_cloud = context.state.cloud_auth.snapshot(&context.settings.api_url);
    anyhow::ensure!(
        current_cloud.logged_in && !current_cloud.locked
            && current_cloud.session.as_ref().is_some_and(|session| session.id == context.task.owner_id),
        "上传期间云端账号或准入策略发生变化，已停止后续文件"
    );

    let key = format!("{}/{}", context.prefix, entry.path);
    if context.resume_existing_session {
        let client = context.oss.read().await.clone();
        if client.object_matches(&key, entry.size, &entry.sha256).await? == Some(true) {
            persist_file_progress(&context, &entry.path, entry.size);
            return Ok(());
        }
    }
    if context.control.load(Ordering::Acquire) != 0 {
        return Ok(());
    }

    let file_progress = Arc::new(AtomicU64::new(0));
    let callback_progress = file_progress.clone();
    let callback_context = context.clone();
    let callback_path = entry.path.clone();
    let file_size = entry.size;
    let callback: Arc<dyn Fn(u64) + Send + Sync> = Arc::new(move |delta| {
        if callback_context.control.load(Ordering::Acquire) != 0 {
            return;
        }
        let current = callback_progress.fetch_add(delta, Ordering::Relaxed)
            .saturating_add(delta).min(file_size);
        persist_file_progress(&callback_context, &callback_path, current);
    });

    let mut observed_generation = context.sts_generation.load(Ordering::Acquire);
    let mut retried_after_refresh = false;
    loop {
        if context.control.load(Ordering::Acquire) != 0 {
            return Ok(());
        }
        // Reset the per-invocation counter, but keep the last acknowledged file
        // total visible until checkpoint progress is replayed by the retry.
        file_progress.store(0, Ordering::Relaxed);
        let client = context.oss.read().await.clone();
        // Drop the in-flight OSS transfer future as soon as pause/cancel is
        // requested. This cancels active HTTP part requests and prevents the
        // transfer scheduler from launching more parts; durable checkpoints
        // remain available for a later resume.
        let transfer_control = context.control.clone();
        let result = tokio::select! {
            biased;
            value = wait_for_upload_control(transfer_control) => {
                Err(anyhow::anyhow!(if value == 2 {
                    "上传任务已取消"
                } else {
                    "上传任务已暂停"
                }))
            }
            result = client.upload_file_with_progress(
                &local_path,
                &key,
                &entry.sha256,
                &context.checkpoint_dir,
                12,
                Some(callback.clone()),
                None,
            ) => result,
        };
        match result {
            Ok(()) => break,
            Err(error) if crate::oss_transfer::is_sts_expired_error(&error) && !retried_after_refresh => {
                let _refresh_guard = context.sts_refresh_gate.lock().await;
                let current_generation = context.sts_generation.load(Ordering::Acquire);
                if current_generation == observed_generation {
                    let active = context.state.cloud_auth.snapshot(&context.settings.api_url);
                    anyhow::ensure!(
                        active.logged_in && !active.locked
                            && active.session.as_ref().is_some_and(|session| session.id == context.task.owner_id),
                        "STS 凭据过期，且当前账号或准入策略已变化，停止自动续权"
                    );
                    let refreshed = context.state.cloud_auth.authorize_upload(
                        &context.settings.api_url,
                        &context.settings.client_version,
                        context.authorize_request.clone(),
                    ).await.context("OSS STS 凭据过期，重新授权失败")?;
                    anyhow::ensure!(
                        refreshed.status != "complete"
                            && refreshed.upload_id == context.auth.upload_id
                            && refreshed.prefix == context.auth.prefix
                            && refreshed.bucket == context.auth.bucket
                            && refreshed.region == context.auth.region
                            && refreshed.endpoint == context.auth.endpoint,
                        "STS 续权返回的上传会话与当前任务不一致，拒绝继续"
                    );
                    let credentials = refreshed.credentials.as_ref()
                        .context("STS 续权未返回凭据")?;
                    anyhow::ensure!(
                        !credentials.access_key_id.trim().is_empty()
                            && !credentials.access_key_secret.trim().is_empty()
                            && !credentials.security_token.trim().is_empty(),
                        "STS 续权凭据不完整"
                    );
                    let refreshed_client = crate::oss_transfer::OssTransferClient::new(
                        &refreshed.endpoint,
                        &refreshed.region,
                        &refreshed.bucket,
                        credentials,
                    )?;
                    *context.oss.write().await = Arc::new(refreshed_client);
                    context.sts_generation.fetch_add(1, Ordering::AcqRel);
                }
                observed_generation = context.sts_generation.load(Ordering::Acquire);
                retried_after_refresh = true;
            }
            Err(error) => return Err(error),
        }
    }

    persist_file_progress(&context, &entry.path, entry.size);
    Ok(())
}

fn cloud_review_matches_episode(
    review: &cloud_auth::CloudReviewRecord,
    review_id: &str,
    source_id: &str,
    episode_id: &str,
) -> bool {
    review.id == review_id
        && review.source_id.replace('\\', "/") == source_id.replace('\\', "/")
        && review.episode_id == episode_id
        && review.status == "pass"
}

async fn authorize_cloud_upload(
    State(state): State<StateData>,
    Json(request): Json<cloud_auth::UploadAuthorizeRequest>,
) -> impl IntoResponse {
    if request.relative_directory.trim().is_empty()
        || request.manifest.is_empty()
        || request.metadata_policy != "cloud-original"
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: "上传授权参数不完整或 metadataPolicy 不受支持".to_owned() }),
        ).into_response();
    }

    if request.review_id.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: "缺少云端合格质检记录 ID".to_owned() }),
        ).into_response();
    }

    if request.manifest.iter().any(|entry| entry.size < 0) {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: "上传清单包含无效文件大小".to_owned() }),
        ).into_response();
    }
    let mut requested_manifest = request.manifest.iter().map(|entry| crate::uploader::ManifestEntry {
        path: entry.path.clone(),
        size: entry.size as u64,
        sha256: entry.sha256.clone(),
    }).collect::<Vec<_>>();
    if let Err(error) = crate::uploader::validate_upload_manifest(&requested_manifest) {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: error.to_string() }),
        ).into_response();
    }

    // The manifest is supplied by the local UI, so never authorize it blindly.
    // Resolve the episode from the mounted library and hash the actual directory
    // again before requesting cloud credentials.
    let library = state.upload_library.clone();
    let snapshot = match tokio::task::spawn_blocking(move || library.refresh()).await {
        Ok(snapshot) => snapshot,
        Err(error) => return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError { error: format!("刷新上传目录失败: {error}") }),
        ).into_response(),
    };
    let target_id = request.relative_directory.replace('\\', "/");
    let Some(row) = snapshot.episodes.into_iter().find(|row| row.id.replace('\\', "/") == target_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiError { error: "上传目录不在当前已挂载的采集目录中".to_owned() }),
        ).into_response();
    };
    // Match Go's AssertReviewSynced gate for this episode, without blocking
    // uploads because an unrelated episode has a pending or failed review.
    let settings = state.upload_settings.get();
    flush_pending_review_sync(&state).await;
    let cloud_snapshot = state.cloud_auth.snapshot(&settings.api_url);
    let Some(user_id) = cloud_snapshot.session.map(|user| user.id) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(ApiError { error: "请先登录云端账号".to_owned() }),
        ).into_response();
    };
    match state.store.review_sync_status(&user_id, &target_id) {
        Ok(Some((status, error))) => {
            let message = if error.is_empty() {
                format!("当前采集任务的质检记录仍在云端同步队列中（{status}），暂不能上传")
            } else {
                format!("当前采集任务的质检记录尚未同步成功：{error}")
            };
            return (
                StatusCode::CONFLICT,
                Json(ApiError { error: message }),
            ).into_response();
        }
        Ok(None) => {}
        Err(error) => return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError { error: format!("检查当前任务质检同步状态失败: {error}") }),
        ).into_response(),
    }

    if row.status != "pass" || !row.error.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: "只有质检通过且目录状态正常的数据可以申请上传授权".to_owned() }),
        ).into_response();
    }

    // Never trust a review_id supplied by the caller. Resolve the episode's
    // current identity and require the cloud status API to confirm the exact
    // review (source + UUID + pass status) before STS authorization.
    let identity = match crate::uploader::compute_recording_identity(
        std::path::Path::new(&row.directory),
        std::path::Path::new(&row.file),
    ) {
        Ok(identity) => identity,
        Err(error) => return (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: format!("读取采集文件身份失败: {error}") }),
        ).into_response(),
    };
    let review_status = match state.cloud_auth.check_uploads_status(
        &settings.api_url,
        &settings.client_version,
        cloud_auth::UploadStatusRequest {
            sources: vec![cloud_auth::UploadStatusSource {
                source_id: target_id.clone(),
                identity: cloud_auth::RecordingIdentity {
                    final_file: identity.final_file,
                    size: identity.size as i64,
                    mtime_ms: identity.mtime_ms,
                    record_sha256: identity.record_sha256,
                },
            }],
        },
    ).await {
        Ok(response) => response,
        Err(error) => return (
            StatusCode::BAD_GATEWAY,
            Json(ApiError { error: format!("核对云端质检记录失败: {error}") }),
        ).into_response(),
    };
    let review_confirmed = review_status.reviews.iter().any(|review| {
        cloud_review_matches_episode(review, &request.review_id, &target_id, &row.uuid)
    });
    if !review_confirmed {
        return (
            StatusCode::CONFLICT,
            Json(ApiError { error: "云端未确认当前采集任务对应的合格质检记录，拒绝申请上传授权".to_owned() }),
        ).into_response();
    }

    let directory = std::path::PathBuf::from(&row.directory);
    let (actual_manifest, actual_meta) = match tokio::task::spawn_blocking(move || {
        let manifest = crate::uploader::create_manifest(&directory, None)?;
        let meta_bytes = std::fs::read(directory.join("meta.json"))
            .context("读取本地 meta.json 失败")?;
        let meta: serde_json::Value =
            serde_json::from_slice(&meta_bytes).context("本地 meta.json 格式无效")?;
        Ok::<_, anyhow::Error>((manifest, meta))
    }).await {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => return (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: format!("重新验证本地上传目录失败: {error}") }),
        ).into_response(),
        Err(error) => return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError { error: format!("验证本地上传目录任务失败: {error}") }),
        ).into_response(),
    };
    requested_manifest.sort_by(|a, b| a.path.cmp(&b.path));
    if actual_manifest != requested_manifest {
        return (
            StatusCode::CONFLICT,
            Json(ApiError { error: "客户端上传清单与本地实际文件不一致，请刷新目录并重新生成清单".to_owned() }),
        ).into_response();
    }
    if request.meta != actual_meta {
        return (
            StatusCode::CONFLICT,
            Json(ApiError { error: "授权元数据与本地 meta.json 不一致，请重新生成上传请求".to_owned() }),
        ).into_response();
    }

    match state.cloud_auth.authorize_upload(&settings.api_url, &settings.client_version, request).await {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

#[derive(Deserialize)]
struct UploadCompleteRequest {
    #[serde(default)]
    resume: bool,
}

async fn complete_cloud_upload(
    State(state): State<StateData>,
    AxumPath(upload_id): AxumPath<String>,
    Json(request): Json<UploadCompleteRequest>,
) -> impl IntoResponse {
    let settings = state.upload_settings.get();
    match state.cloud_auth.complete_upload(
        &settings.api_url,
        &settings.client_version,
        &upload_id,
        request.resume,
    ).await {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn report_cloud_upload_progress(
    State(state): State<StateData>,
    Json(request): Json<cloud_auth::UploadProgressReport>,
) -> impl IntoResponse {
    if request.source_id.trim().is_empty()
        || request.upload_id.trim().is_empty()
        || !request.progress.is_finite()
        || !(0.0..=1.0).contains(&request.progress)
        || request.transferred_bytes < 0
        || request.total_bytes < 0
    {
        return (StatusCode::BAD_REQUEST, Json(ApiError { error: "上传进度参数无效".to_owned() })).into_response();
    }
    let settings = state.upload_settings.get();
    match state.cloud_auth.report_upload_progress(
        &settings.api_url,
        &settings.client_version,
        request,
    ).await {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(error) => (StatusCode::BAD_GATEWAY, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn check_cloud_upload_status(
    State(state): State<StateData>,
    Json(request): Json<cloud_auth::UploadStatusRequest>,
) -> impl IntoResponse {
    if request.sources.len() > 500 {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: "单次最多核对 500 条数据".to_owned() }),
        ).into_response();
    }
    let settings = state.upload_settings.get();
    match state.cloud_auth.check_uploads_status(
        &settings.api_url,
        &settings.client_version,
        request,
    ).await {
        Ok(response) => (StatusCode::OK, Json(response)).into_response(),
        Err(error) => (
            StatusCode::BAD_GATEWAY,
            Json(ApiError { error: error.to_string() }),
        ).into_response(),
    }
}

async fn cloud_logout(State(state): State<StateData>) -> impl IntoResponse {
    let settings = state.upload_settings.get();
    match state.cloud_auth.logout(&settings.api_url, &settings.client_version).await {
        Ok(_) => (StatusCode::OK, Json(cloud_snapshot_with_review_counts(&state, &settings.api_url))).into_response(),
        Err(error) => (StatusCode::BAD_REQUEST, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn get_upload_settings(State(state): State<StateData>) -> impl IntoResponse {
    Json(state.upload_settings.get())
}

async fn update_upload_settings(
    State(state): State<StateData>,
    Json(request): Json<upload_settings::UploadSettings>,
) -> impl IntoResponse {
    match state.upload_settings.update(request) {
        Ok(settings) => {
            state.file_limiter.set_limit(file_concurrency_for_packages(settings.concurrency));
            (StatusCode::OK, Json(settings)).into_response()
        },
        Err(error) => (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: error.to_string() }),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct UploadRootRequest {
    path: String,
    #[serde(default)]
    append: bool,
}

fn upload_state_response(
    state: &StateData,
    library: uploader_library::LibrarySnapshot,
) -> impl IntoResponse {
    let settings = state.upload_settings.get();
    Json(serde_json::json!({
        "cloud": cloud_snapshot_with_review_counts(&state, &settings.api_url),
        "settings": settings,
        "library": library,
        "roots": state.upload_library.roots(),
    }))
}

async fn upload_root(
    State(state): State<StateData>,
    Json(request): Json<UploadRootRequest>,
) -> impl IntoResponse {
    let store = state.upload_library.clone();
    let result = tokio::task::spawn_blocking(move || {
        if request.append { store.add_root(&request.path) } else { store.open_root(&request.path) }
    }).await;
    match result {
        Ok(Ok(snapshot)) => upload_state_response(&state, snapshot).into_response(),
        Ok(Err(error)) => (StatusCode::BAD_REQUEST, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn upload_root_add(
    State(state): State<StateData>,
    Json(request): Json<UploadRootRequest>,
) -> impl IntoResponse {
    let store = state.upload_library.clone();
    let result = tokio::task::spawn_blocking(move || store.add_root(&request.path)).await;
    match result {
        Ok(Ok(snapshot)) => upload_state_response(&state, snapshot).into_response(),
        Ok(Err(error)) => (StatusCode::BAD_REQUEST, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn upload_root_remove(
    State(state): State<StateData>,
    Json(request): Json<UploadRootRequest>,
) -> impl IntoResponse {
    let store = state.upload_library.clone();
    let result = tokio::task::spawn_blocking(move || store.remove_root(&request.path)).await;
    match result {
        Ok(Ok(snapshot)) => upload_state_response(&state, snapshot).into_response(),
        Ok(Err(error)) => (StatusCode::BAD_REQUEST, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadReconcileRequest {
    enqueue: Option<bool>,
    #[serde(default)]
    include_uploaded: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UploadReconcileError {
    id: String,
    error: String,
}

async fn reconcile_local_upload_task(
    state: &StateData,
    owner_id: &str,
    source_id: &str,
    upload_id: &str,
    prefix: &str,
    completed_at: &str,
) -> anyhow::Result<bool> {
    let key = upload_control_key(owner_id, source_id);
    // Active workers own their task state. They will observe the cloud completion
    // during normal execution; reconciliation must not race their progress writes.
    if state.upload_controls.lock().await.contains_key(&key) {
        return Ok(false);
    }
    state.store.reconcile_upload_task(owner_id, source_id, upload_id, prefix, completed_at)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UploadReconcileResult {
    checked: usize,
    confirmed: usize,
    verified: usize,
    missing_on_cloud: usize,
    history_updated: usize,
    history_missing: usize,
    tasks_completed: usize,
    queued: usize,
    errors: Vec<UploadReconcileError>,
}

async fn upload_reconcile(
    State(state): State<StateData>,
    Json(request): Json<UploadReconcileRequest>,
) -> impl IntoResponse {
    if request.enqueue.unwrap_or(true) {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Json(ApiError {
                error: "云端状态核对已实现；上传队列、自动验收和 OSS 传输尚未接入，暂不能执行入队上传。".to_owned(),
            }),
        ).into_response();
    }
    let settings = state.upload_settings.get();
    let cloud = cloud_snapshot_with_review_counts(&state, &settings.api_url);
    if !cloud.logged_in {
        return (StatusCode::BAD_REQUEST, Json(ApiError { error: "请先登录云端账号".to_owned() })).into_response();
    }
    if cloud.locked {
        return (StatusCode::BAD_REQUEST, Json(ApiError { error: cloud.lock_reason })).into_response();
    }
    let Some(user) = cloud.session.as_ref().filter(|user| !user.id.trim().is_empty()) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: "当前登录状态缺少有效账号 ID，拒绝修改本地上传历史".to_owned() }),
        ).into_response();
    };
    let library = state.upload_library.clone();
    let snapshot = match tokio::task::spawn_blocking(move || library.refresh()).await {
        Ok(snapshot) => snapshot,
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    };
    if snapshot.directories.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(ApiError { error: "请先打开包含任务目录的采集根目录".to_owned() })).into_response();
    }

    let mut candidates = Vec::new();
    let mut result = UploadReconcileResult {
        checked: 0,
        confirmed: 0,
        verified: 0,
        missing_on_cloud: 0,
        history_updated: 0,
        history_missing: 0,
        tasks_completed: 0,
        queued: 0,
        errors: Vec::new(),
    };
    for row in snapshot.episodes {
        if row.status != "pass" || !row.error.is_empty() || (!request.include_uploaded && row.uploaded) {
            continue;
        }
        match crate::uploader::compute_recording_identity(
            std::path::Path::new(&row.directory),
            std::path::Path::new(&row.file),
        ) {
            Ok(identity) => candidates.push((row, identity)),
            Err(error) => result.errors.push(UploadReconcileError { id: row.id, error: error.to_string() }),
        }
    }

    for batch in candidates.chunks(100) {
        let sources = batch.iter().map(|(row, identity)| cloud_auth::UploadStatusSource {
            source_id: row.id.replace('\\', "/"),
            identity: cloud_auth::RecordingIdentity {
                final_file: identity.final_file.clone(),
                size: identity.size as i64,
                mtime_ms: identity.mtime_ms,
                record_sha256: identity.record_sha256.clone(),
            },
        }).collect();
        let response = match state.cloud_auth.check_uploads_status(
            &settings.api_url,
            &settings.client_version,
            cloud_auth::UploadStatusRequest { sources },
        ).await {
            Ok(response) => response,
            Err(error) => {
                for (row, _) in batch {
                    result.errors.push(UploadReconcileError { id: row.id.clone(), error: error.to_string() });
                }
                continue;
            }
        };
        let uploads = response.uploads.into_iter()
            .map(|upload| (upload.source_id.replace('\\', "/"), upload))
            .collect::<std::collections::HashMap<_, _>>();
        for (row, identity) in batch {
            result.checked += 1;
            let key = row.id.replace('\\', "/");
            let Some(upload) = uploads.get(&key) else {
                if row.uploaded {
                    result.missing_on_cloud += 1;
                    result.errors.push(UploadReconcileError {
                        id: row.id.clone(),
                        error: "本地已标记上传完成，但云端未查到对应记录".to_owned(),
                    });
                }
                continue;
            };
            if upload.identity.final_file != identity.final_file
                || upload.identity.size != identity.size as i64
                || (upload.identity.mtime_ms - identity.mtime_ms).abs() >= 1.0
                || upload.identity.record_sha256 != identity.record_sha256
            {
                result.errors.push(UploadReconcileError {
                    id: row.id.clone(),
                    error: "云端上传记录与本地文件身份不一致，拒绝写入回执".to_owned(),
                });
                continue;
            }
            if row.uploaded {
                // The existing local receipt can belong to an older OSS upload
                // session for the same recording. Once cloud identity is verified,
                // rewrite it from the authoritative cloud completion record before
                // refreshing SQLite; merely re-saving the old receipt can preserve
                // a stale upload_id/prefix/completed_at indefinitely.
                let receipt = match crate::uploader::write_upload_receipt(
                    std::path::Path::new(&row.directory),
                    std::path::Path::new(&row.file),
                    &upload.upload_id,
                    &upload.prefix,
                    &upload.completed_at,
                ) {
                    Ok(receipt) => receipt,
                    Err(error) => {
                        result.errors.push(UploadReconcileError {
                            id: row.id.clone(),
                            error: format!("云端已确认完成，但更新本地上传回执失败：{error}"),
                        });
                        continue;
                    }
                };
                match state.store.save_upload_receipt(&row.uuid, &receipt) {
                    Ok(_) => {
                        result.verified += 1;
                        match state.store.reconcile_upload_record(
                            &user.id, &key, &upload.upload_id, &receipt,
                        ) {
                            Ok(true) => result.history_updated += 1,
                            Ok(false) => result.history_missing += 1,
                            Err(error) => result.errors.push(UploadReconcileError {
                                id: row.id.clone(),
                                error: format!("回执已更新，但同步对应账号/会话的上传历史失败：{error}"),
                            }),
                        }
                        match reconcile_local_upload_task(
                            &state, &user.id, &key, &upload.upload_id, &receipt.prefix, &receipt.completed_at,
                        ).await {
                            Ok(true) => {
                                result.tasks_completed += 1;
                                notify_upload_task(&state, &user.id, &key, UploadEventKind::Patch);
                                append_upload_log(&state, &user.id,
                                    format!("云端已确认完成，已修复本地任务状态：{key}"));
                            }
                            Ok(false) => {}
                            Err(error) => result.errors.push(UploadReconcileError {
                                id: row.id.clone(),
                                error: format!("回执已更新，但修复本地上传任务状态失败：{error}"),
                            }),
                        }
                    }
                    Err(error) => result.errors.push(UploadReconcileError {
                        id: row.id.clone(),
                        error: format!("回执已按云端记录更新，但更新统计数据库失败：{error}"),
                    }),
                }
                continue;
            }
            match crate::uploader::write_upload_receipt(
                std::path::Path::new(&row.directory),
                std::path::Path::new(&row.file),
                &upload.upload_id,
                &upload.prefix,
                &upload.completed_at,
            ) {
                Ok(receipt) => {
                    if let Err(error) = state.store.save_upload_receipt(&row.uuid, &receipt) {
                        result.errors.push(UploadReconcileError {
                            id: row.id.clone(),
                            error: format!("回执已写入，但更新统计数据库失败：{error}"),
                        });
                    } else {
                        result.confirmed += 1;
                        match state.store.reconcile_upload_record(
                            &user.id, &key, &upload.upload_id, &receipt,
                        ) {
                            Ok(true) => result.history_updated += 1,
                            Ok(false) => result.history_missing += 1,
                            Err(error) => result.errors.push(UploadReconcileError {
                                id: row.id.clone(),
                                error: format!("云端已确认并写入回执，但同步对应账号/会话的上传历史失败：{error}"),
                            }),
                        }
                        match reconcile_local_upload_task(
                            &state, &user.id, &key, &upload.upload_id, &receipt.prefix, &receipt.completed_at,
                        ).await {
                            Ok(true) => {
                                result.tasks_completed += 1;
                                notify_upload_task(&state, &user.id, &key, UploadEventKind::Patch);
                                append_upload_log(&state, &user.id,
                                    format!("云端已确认完成，已修复本地任务状态：{key}"));
                            }
                            Ok(false) => {}
                            Err(error) => result.errors.push(UploadReconcileError {
                                id: row.id.clone(),
                                error: format!("回执已写入，但修复本地上传任务状态失败：{error}"),
                            }),
                        }
                    }
                }
                Err(error) => result.errors.push(UploadReconcileError {
                    id: row.id.clone(),
                    error: error.to_string(),
                }),
            }
        }
    }
    (StatusCode::OK, Json(result)).into_response()
}

async fn upload_library_refresh(State(state): State<StateData>) -> impl IntoResponse {
    let store = state.upload_library.clone();
    let result = tokio::task::spawn_blocking(move || store.refresh()).await;
    match result {
        Ok(snapshot) => upload_state_response(&state, snapshot).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}


fn normalize_cloud_task_key(value: &str) -> String {
    let normalized: String = value.trim().to_ascii_lowercase()
        .chars()
        .filter(|ch| !matches!(ch, ' ' | '_' | '-'))
        .collect();
    if let Some(number) = normalized.strip_prefix("prt") {
        if let Ok(number) = number.parse::<u64>() {
            return format!("prt{number}");
        }
    }
    normalized
}

fn match_cloud_task(
    task_directory: &str,
    tasks: &[cloud_auth::CloudTask],
    existing_task_id: &str,
) -> Option<cloud_auth::CloudTask> {
    let inferred = qcmeta::parse_task_dir(task_directory);
    if !inferred.task_code.is_empty() {
        let key = normalize_cloud_task_key(&inferred.task_code);
        let matches: Vec<_> = tasks.iter().filter(|task| {
            let id = if task.id.trim().is_empty() { &task.task_id } else { &task.id };
            normalize_cloud_task_key(id) == key
        }).collect();
        return (matches.len() == 1).then(|| matches[0].clone());
    }

    let directory_key = normalize_cloud_task_key(task_directory);
    let matches: Vec<_> = tasks.iter().filter(|task| {
        let label = if task.name.trim().is_empty() { &task.task_name } else { &task.name };
        let label_key = normalize_cloud_task_key(label);
        !label_key.is_empty() && directory_key.contains(&label_key)
    }).collect();
    if matches.len() == 1 {
        return Some(matches[0].clone());
    }

    if !existing_task_id.trim().is_empty() {
        return tasks.iter().find(|task| {
            let id = if task.id.trim().is_empty() { &task.task_id } else { &task.id };
            id == existing_task_id
        }).cloned();
    }
    None
}

fn unix_seconds_to_ns(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() { return None; }
    let negative = value.starts_with('-');
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    let (seconds, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if !seconds.chars().all(|ch| ch.is_ascii_digit())
        || !fraction.chars().all(|ch| ch.is_ascii_digit())
        || fraction.len() > 9
    {
        return None;
    }
    let seconds = seconds.parse::<i128>().ok()?;
    let fraction = format!("{fraction:0<9}").parse::<i128>().ok()?;
    let total = seconds.checked_mul(1_000_000_000)?.checked_add(fraction)?;
    Some(if negative { (-total).to_string() } else { total.to_string() })
}

async fn sync_manual_review(
    state: &StateData,
    snapshot: &uploader_library::LibrarySnapshot,
    id: &str,
    status: &str,
    started_at: Option<&str>,
    task_variation: Option<&str>,
) -> String {
    let settings = state.upload_settings.get();
    let cloud = cloud_snapshot_with_review_counts(&state, &settings.api_url);
    let _sync_guard = state.review_sync_lock.lock().await;
    let user = cloud.session.clone().filter(|_| cloud.logged_in);
    let user_id = user.as_ref().map(|value| value.id.clone());
    let Some(row) = snapshot.episodes.iter().find(|row| row.id == id) else {
        return "本机质检已更新；未能定位数据条目，云端同步暂未提交。".to_owned();
    };
    let operator = user.as_ref().map(|value| value.username.as_str()).unwrap_or("");
    let supplier = user.as_ref().map(|value| value.supplier.as_str()).unwrap_or("");
    let task_directory = Path::new(&row.directory).parent()
        .and_then(Path::file_name)
        .map(|value| value.to_string_lossy().into_owned())
        .unwrap_or_default();
    let inferred = qcmeta::parse_task_dir(&task_directory);
    let meta_path = Path::new(&row.directory).join("meta.json");
    let existing_meta = std::fs::read(&meta_path).ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .filter(serde_json::Value::is_object)
        .unwrap_or_else(|| serde_json::json!({}));
    let existing_task_id = existing_meta.get("task-id").and_then(serde_json::Value::as_str).unwrap_or("");
    let (tasks, defaults) = state.cloud_auth.tasks_and_defaults();
    let matched_task = match_cloud_task(&task_directory, &tasks, existing_task_id);
    let environment_id = existing_meta.get("environment-id")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .unwrap_or(&inferred.site_code);
    let existing_collector = existing_meta.get("collector")
        .and_then(|value| value.get("username"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let operator_id = existing_meta.get("operator-id")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| {
            if !existing_collector.trim().is_empty() { existing_collector } else { &inferred.operator_suffix }
        });
    let has_timing = !row.start_time_unix.is_empty()
        && !row.end_time_unix.is_empty()
        && row.duration_seconds > 0.0;
    let can_write_metadata = user.is_some() && (
        status == "fail"
        || (status == "pass"
            && matched_task.is_some()
            && !environment_id.trim().is_empty()
            && !operator_id.trim().is_empty()
            && has_timing)
    );
    if (status == "pass" || status == "fail") && !can_write_metadata {
        if user.is_none() {
            return "本机质检已更新；未登录云端账号，完整元数据和云端复核暂未提交。".to_owned();
        }
        return "本机质检已更新；任务未能唯一匹配，或场景、采集员、采集时间不完整，暂未提交合格复核。".to_owned();
    }
    if can_write_metadata {
        if let Err(error) = uploader_library::save_manual_review_metadata_with_variation(
            Some(state.store.as_ref()),
            Path::new(&row.directory),
            &row.uuid,
            &row.relative_file,
            started_at,
            task_variation,
            status,
            matched_task.as_ref(),
            defaults.as_ref(),
            environment_id,
            operator_id,
            user.as_ref().map(|value| value.id.as_str()).unwrap_or(""),
            operator,
            supplier,
            &row.start_time_unix,
            &row.end_time_unix,
            row.duration_seconds,
        ) {
            return format!("本机质检已更新；写入质检元数据失败，云端同步暂未提交：{error}");
        }
    }
    let meta = match std::fs::read(&meta_path) {
        Ok(bytes) => match serde_json::from_slice::<serde_json::Value>(&bytes) {
            Ok(value) if value.is_object() => value,
            _ => return "本机质检已更新；meta.json 格式无效，云端同步暂未提交。".to_owned(),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return "本机质检已更新；缺少 meta.json，云端同步暂未提交。".to_owned();
        }
        Err(error) => return format!("本机质检已更新；读取 meta.json 失败：{error}"),
    };
    let task_id = meta.get("task-id").or_else(|| meta.get("taskId"))
        .and_then(serde_json::Value::as_str).unwrap_or_default();
    let qc_path = Path::new(&row.directory).join("qc_record.json");
    let qc = std::fs::read(&qc_path).ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    let mut timing = serde_json::Map::new();
    if !row.start_time_unix.is_empty() {
        timing.insert("startTimeUnix".to_owned(), row.start_time_unix.clone().into());
        timing.insert("collectionStartUnix".to_owned(), row.start_time_unix.clone().into());
        if let Some(value) = unix_seconds_to_ns(&row.start_time_unix) {
            timing.insert("startTimeNs".to_owned(), value.into());
        }
    }
    if !row.end_time_unix.is_empty() {
        timing.insert("endTimeUnix".to_owned(), row.end_time_unix.clone().into());
        timing.insert("collectionEndUnix".to_owned(), row.end_time_unix.clone().into());
        if let Some(value) = unix_seconds_to_ns(&row.end_time_unix) {
            timing.insert("endTimeNs".to_owned(), value.into());
        }
    }
    if row.duration_seconds > 0.0 {
        timing.insert("durationSeconds".to_owned(), row.duration_seconds.into());
        timing.insert("collectionDurationSeconds".to_owned(), row.duration_seconds.into());
    }
    timing.insert("source".to_owned(), "mcap".into());
    if let Some(value) = qc.get("inspection_started_at").and_then(serde_json::Value::as_str) {
        timing.insert("reviewStartedAt".to_owned(), value.into());
    }
    if let Some(value) = qc.get("inspection_ended_at").and_then(serde_json::Value::as_str) {
        timing.insert("reviewEndedAt".to_owned(), value.into());
    }
    let payload = serde_json::json!({
        "episodeId": row.uuid,
        "status": status,
        "taskId": task_id,
        "meta": meta,
        "timing": timing,
    });
    let payload_json = match serde_json::to_string(&payload) {
        Ok(value) => value,
        Err(error) => return format!("本机质检已更新；构建云端记录失败：{error}"),
    };
    let owner_id = user_id.as_deref().unwrap_or("");
    if let Err(error) = state.store.enqueue_review_sync(owner_id, id, &payload_json) {
        return format!("本机质检已更新；云端待同步记录写入 SQLite 失败：{error}");
    }
    let Some(user_id) = user_id else {
        return "本机质检已更新；云端记录已保存在本地队列，登录后自动同步。".to_owned();
    };
    match state.cloud_auth.record_review(&settings.api_url, &settings.client_version, payload).await {
        Ok(_) => {
            let _ = state.store.finish_review_sync(&user_id, id);
            "本机质检与云端质检记录均已同步。".to_owned()
        }
        Err(error) => {
            let message = error.to_string();
            if is_permanent_review_rejection(&message) {
                let _ = state.store.reject_review_sync(&user_id, id, &message);
                format!("本机质检已更新；云端拒绝了该记录，已保存在 SQLite 异常队列，需检查元数据：{message}")
            } else {
                let _ = state.store.fail_review_sync(&user_id, id, &message);
                format!("本机质检已更新；云端暂未同步，记录已保存在 SQLite 待重试队列：{message}")
            }
        }
    }
}

fn is_permanent_review_rejection(error: &str) -> bool {
    ["HTTP 400 ", "HTTP 409 ", "HTTP 422 "].iter().any(|prefix| error.contains(prefix))
}

async fn flush_pending_review_sync(state: &StateData) {
    let _sync_guard = state.review_sync_lock.lock().await;
    let settings = state.upload_settings.get();
    let cloud = cloud_snapshot_with_review_counts(&state, &settings.api_url);
    let Some(user) = cloud.session.filter(|_| cloud.logged_in) else { return; };
    let _ = state.store.claim_unowned_review_sync(&user.id);
    let Ok(pending) = state.store.pending_review_sync(&user.id) else { return; };
    for (source_id, payload_json) in pending {
        let Ok(payload) = serde_json::from_str::<serde_json::Value>(&payload_json) else {
            let _ = state.store.fail_review_sync(&user.id, &source_id, "本地待同步质检 JSON 无效");
            continue;
        };
        match state.cloud_auth.record_review(&settings.api_url, &settings.client_version, payload).await {
            Ok(_) => { let _ = state.store.finish_review_sync(&user.id, &source_id); }
            Err(error) => {
                let message = error.to_string();
                if is_permanent_review_rejection(&message) {
                    let _ = state.store.reject_review_sync(&user.id, &source_id, &message);
                } else {
                    let _ = state.store.fail_review_sync(&user.id, &source_id, &message);
                }
            }
        }
    }
}

async fn get_review_sync_state(State(state): State<StateData>) -> impl IntoResponse {
    let settings = state.upload_settings.get();
    let cloud = cloud_snapshot_with_review_counts(&state, &settings.api_url);
    let Some(user) = cloud.session.filter(|_| cloud.logged_in) else {
        return (StatusCode::UNAUTHORIZED, Json(ApiError { error: "请先登录云端账号查看质检同步记录".to_owned() })).into_response();
    };
    match state.store.failed_review_sync(&user.id) {
        Ok(rows) => {
            let failed = rows.into_iter().map(|(source_id, error, updated_at)| {
                serde_json::json!({ "sourceId": source_id, "error": error, "updatedAt": updated_at })
            }).collect::<Vec<_>>();
            (StatusCode::OK, Json(serde_json::json!({
                "pending": cloud.pending_reviews,
                "failed": failed
            }))).into_response()
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn retry_review_sync_record(
    State(state): State<StateData>,
    Json(request): Json<ReviewSyncRetryRequest>,
) -> impl IntoResponse {
    let source_id = request.source_id.trim().replace('\\', "/");
    if source_id.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(ApiError { error: "缺少质检记录 ID".to_owned() })).into_response();
    }
    let settings = state.upload_settings.get();
    let cloud = cloud_snapshot_with_review_counts(&state, &settings.api_url);
    let Some(user) = cloud.session.filter(|_| cloud.logged_in) else {
        return (StatusCode::UNAUTHORIZED, Json(ApiError { error: "请先登录云端账号".to_owned() })).into_response();
    };
    match state.store.retry_review_sync(&user.id, &source_id) {
        Ok(true) => {
            flush_pending_review_sync(&state).await;
            (StatusCode::OK, Json(cloud_snapshot_with_review_counts(&state, &settings.api_url))).into_response()
        }
        Ok(false) => (StatusCode::NOT_FOUND, Json(ApiError { error: "未找到该账号下的失败质检记录".to_owned() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn set_upload_qc_session(
    State(state): State<StateData>,
    Json(request): Json<UploadQcSessionRequest>,
) -> impl IntoResponse {
    let previous = state.batch_qc_active.swap(request.active, Ordering::AcqRel);
    if previous != request.active {
        let settings = state.upload_settings.get();
        let cloud = state.cloud_auth.snapshot(&settings.api_url);
        if let Some(owner_id) = cloud.session.map(|user| user.id) {
            append_upload_log(
                &state,
                &owner_id,
                if request.active {
                    "已进入批量质检模式：上传任务单条串行执行（并发 1）".to_owned()
                } else {
                    format!("已退出批量质检模式：恢复默认并发上传（并发 {}）", settings.concurrency)
                },
            );
        }
    }
    Json(serde_json::json!({
        "active": request.active,
        "packageConcurrency": if request.active { 1 } else { state.upload_settings.get().concurrency },
        "message": if request.active { "已启用单条串行上传" } else { "已恢复默认上传并发" }
    }))
}

async fn upload_review(
    State(state): State<StateData>,
    Json(request): Json<UploadReviewRequest>,
) -> impl IntoResponse {
    let root = PathBuf::from(request.root);
    let id = request.id;
    let status = request.status;
    let started_at = request.started_at;
    let task_variation = request.task_variation;
    let auto_upload = request.auto_upload;
    let worker_id = id.clone();
    let worker_status = status.clone();
    match tokio::task::spawn_blocking(move || {
        uploader_library::review_upload_episode(&root, &worker_id, &worker_status)
    }).await {
        Ok(Ok(snapshot)) => {
            let mut warning = sync_manual_review(&state, &snapshot, &id, &status, started_at.as_deref(), task_variation.as_deref()).await;
            let mut auto_queued = false;
            // Do not start OSS upload while the cloud QC record is still pending/retrying.
            let cloud_review_synced = warning == "本机质检与云端质检记录均已同步。";
            if status == "pass"
                && cloud_review_synced
                && (auto_upload || state.batch_qc_active.load(Ordering::Acquire))
            {
                let enqueue_response = enqueue_upload_task(
                    State(state.clone()),
                    Json(UploadEnqueueRequest { source_id: id.clone() }),
                ).await.into_response();
                auto_queued = enqueue_response.status().is_success();
                if !auto_queued && enqueue_response.status() != StatusCode::NO_CONTENT {
                    let detail = format!("自动入队未完成（HTTP {}），可手动重试入队", enqueue_response.status());
                    warning = if warning.is_empty() { detail } else { format!("{warning}；{detail}") };
                }
            }
            (StatusCode::OK, Json(serde_json::json!({
                "snapshot": snapshot,
                "warning": warning,
                "autoQueued": auto_queued
            }))).into_response()
        }
        Ok(Err(error)) => (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: error.to_string() }),
        ).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError { error: format!("手动质检任务失败: {error}") }),
        ).into_response(),
    }
}

async fn has_local_upload_receipt_for_undo(
    state: &StateData,
    source_id: &str,
) -> Result<bool, String> {
    let library = state.upload_library.clone();
    let snapshot = tokio::task::spawn_blocking(move || library.refresh())
        .await
        .map_err(|error| format!("读取上传数据失败：{error}"))?;
    Ok(snapshot.episodes.iter().any(|row| {
        row.id.replace('\\', "/") == source_id && row.uploaded
    }))
}

async fn cancel_upload_for_review_undo(
    state: &StateData,
    source_id: &str,
    allow_cancel: bool,
) -> Result<(), String> {
    let settings = state.upload_settings.get();
    let cloud = state.cloud_auth.snapshot(&settings.api_url);
    let Some(user) = cloud.session.filter(|_| cloud.logged_in) else {
        let has_task = state.store.has_upload_task_for_source(source_id)
            .map_err(|error| format!("检查本地上传任务失败：{error}"))?;
        if has_task {
            return Err("该数据存在上传任务，但当前未登录对应云端账号；请登录后核对云端完成状态，再撤销质检".to_owned());
        }
        if has_local_upload_receipt_for_undo(state, source_id).await? {
            return Err("本地已有上传完成回执，不能撤销质检".to_owned());
        }
        return Ok(());
    };
    let tasks = state.store.load_upload_tasks_by_ids(&user.id, &[source_id.to_owned()])
        .map_err(|error| format!("读取上传任务状态失败：{error}"))?;
    let Some(task) = tasks.into_iter().find(|task| task.source_id == source_id) else {
        if has_local_upload_receipt_for_undo(state, source_id).await? {
            return Err("本地已有上传完成回执，不能撤销质检".to_owned());
        }
        return Ok(());
    };
    if task.status == "completed" {
        return Err("该条数据已完成上传，不能撤销质检".to_owned());
    }

    // A worker can fail locally after the cloud has already committed the
    // upload. In that window the task may be "error" even though the cloud
    // completion record is authoritative. Do not let QC undo erase the local
    // task/recovery context until that possibility has been reconciled.
    let active_status = matches!(
        task.status.as_str(),
        "queued" | "preparing" | "authorizing" | "uploading" | "verifying" | "completing" | "paused"
    );
    // An error task may still be eligible for automatic retry. Move it to
    // cancelled before waiting so the scheduler cannot restart it during QC undo.
    if active_status || task.status == "error" {
        if active_status && !allow_cancel {
            return Err("该条数据已在上传队列中，请先撤销上传后再重置质检".to_owned());
        }
        let response = update_upload_task_action(
            state.clone(),
            UploadTaskActionRequest { source_id: source_id.to_owned() },
            "cancel",
        ).await;
        if !response.status().is_success() {
            return Err(format!("取消上传任务失败（HTTP {}）", response.status()));
        }
    }

    // A task may already be marked cancelled/error while its worker is still
    // unwinding a dropped network future. Always wait for the worker key to
    // disappear before reconciling cloud completion or deleting its task row.
    let key = upload_control_key(&user.id, source_id);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        let active = state.upload_controls.lock().await.contains_key(&key);
        if !active { break; }
        if tokio::time::Instant::now() >= deadline {
            return Err("等待上传任务安全退出超时，质检状态未重置".to_owned());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    {
        // Check by source identity even when upload_id is still empty: an
        // authorize request can finish remotely while a cancel is racing it,
        // before the worker has persisted the returned upload_id locally.
        let library = state.upload_library.clone();
        let snapshot = tokio::task::spawn_blocking(move || library.refresh())
            .await
            .map_err(|error| format!("读取上传数据失败：{error}"))?;
        let row = snapshot.episodes.into_iter()
            .find(|row| row.id.replace('\\', "/") == source_id)
            .ok_or_else(|| "上传任务对应的本地数据不可用，无法确认云端完成状态；已阻止撤销质检".to_owned())?;
        let identity = crate::uploader::compute_recording_identity(
            Path::new(&row.directory),
            Path::new(&row.file),
        ).map_err(|error| format!("计算上传数据指纹失败：{error}"))?;
        let status = state.cloud_auth.check_uploads_status(
            &settings.api_url,
            &settings.client_version,
            cloud_auth::UploadStatusRequest {
                sources: vec![cloud_auth::UploadStatusSource {
                    source_id: source_id.to_owned(),
                    identity: cloud_auth::RecordingIdentity {
                        final_file: identity.final_file.clone(),
                        size: identity.size as i64,
                        mtime_ms: identity.mtime_ms,
                        record_sha256: identity.record_sha256.clone(),
                    },
                }],
            },
        ).await.map_err(|error| format!("核对云端上传完成状态失败，已阻止撤销质检：{error}"))?;
        if let Some(confirmed) = status.uploads.iter()
            .find(|upload| upload.source_id.replace('\\', "/") == source_id)
        {
            if confirmed.identity.final_file != identity.final_file
                || confirmed.identity.size != identity.size as i64
                || (confirmed.identity.mtime_ms - identity.mtime_ms).abs() >= 1.0
                || confirmed.identity.record_sha256 != identity.record_sha256
            {
                return Err("云端存在该数据 ID 的完成记录，但数据指纹不一致；已阻止撤销质检".to_owned());
            }
            return Err("云端已确认该条数据上传完成，不能撤销质检".to_owned());
        }
    }
    state.store.delete_upload_task(&user.id, source_id)
        .map_err(|error| format!("清理上传任务记录失败：{error}"))?;
    notify_upload_task(state, &user.id, source_id, UploadEventKind::Patch);
    Ok(())
}

async fn upload_review_undo(
    State(state): State<StateData>,
    Json(request): Json<UploadReviewUndoRequest>,
) -> impl IntoResponse {
    let root = PathBuf::from(request.root);
    let id = request.id;
    if let Err(error) = cancel_upload_for_review_undo(&state, &id, request.cancel_upload).await {
        return (StatusCode::CONFLICT, Json(ApiError { error })).into_response();
    }
    let worker_id = id.clone();
    match tokio::task::spawn_blocking(move || {
        uploader_library::review_upload_episode(&root, &worker_id, "pending")
    }).await {
        Ok(Ok(snapshot)) => {
            let warning = sync_manual_review(&state, &snapshot, &id, "pending", None, None).await;
            (StatusCode::OK, Json(serde_json::json!({ "snapshot": snapshot, "warning": warning }))).into_response()
        }
        Ok(Err(error)) => (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: error.to_string() }),
        ).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError { error: format!("撤销质检任务失败: {error}") }),
        ).into_response(),
    }
}

async fn upload_library_scan(Json(request): Json<UploadLibraryScanRequest>) -> impl IntoResponse {
    let path = PathBuf::from(request.path);
    match tokio::task::spawn_blocking(move || uploader_library::scan_upload_library(&path)).await {
        Ok(Ok(snapshot)) => (StatusCode::OK, Json(snapshot)).into_response(),
        Ok(Err(error)) => (
            StatusCode::BAD_REQUEST,
            Json(ApiError { error: error.to_string() }),
        )
            .into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError { error: format!("上传目录扫描任务失败: {error}") }),
        )
            .into_response(),
    }
}

async fn stats_schedules(State(state): State<StateData>) -> impl IntoResponse {
    let store = state.store.clone();
    match tokio::task::spawn_blocking(move || store.list_schedules()).await {
        Ok(Ok(rules)) => (StatusCode::OK, Json(serde_json::json!({ "rules": rules }))).into_response(),
        Ok(Err(error)) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn import_stats_schedules(
    State(state): State<StateData>,
    Json(request): Json<ScheduleImportRequest>,
) -> impl IntoResponse {
    let content = request.content;
    let store = state.store.clone();
    match tokio::task::spawn_blocking(move || {
        let (mut rules, warnings) = schedule::parse_text(&content, "import_text")
            .map_err(anyhow::Error::msg)?;
        store.replace_schedules(&rules)?;
        rules = store.list_schedules()?;
        Ok::<_, anyhow::Error>((rules, warnings))
    }).await {
        Ok(Ok((rules, warnings))) => (StatusCode::OK, Json(serde_json::json!({ "rules": rules, "warnings": warnings }))).into_response(),
        Ok(Err(error)) => (StatusCode::BAD_REQUEST, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn put_stats_schedules(
    State(state): State<StateData>,
    Json(request): Json<ScheduleReplaceRequest>,
) -> impl IntoResponse {
    let store = state.store.clone();
    match tokio::task::spawn_blocking(move || {
        let mut rules = Vec::with_capacity(request.rules.len());
        for (index, item) in request.rules.into_iter().enumerate() {
            let operator = item.operator_code.trim();
            if operator.is_empty() {
                anyhow::bail!("第 {} 条规则缺少人员编号", index + 1);
            }
            let mut line = format!("{} {}-{}", operator, item.start_text.trim(), item.end_text.trim());
            if !item.work_date.trim().is_empty() {
                line = format!("{} {}", item.work_date.trim(), line);
            }
            let (mut parsed, _) = schedule::parse_text(&line, "manual")
                .map_err(|error| anyhow::anyhow!("第 {} 条排班格式无效: {}", index + 1, error))?;
            if parsed.len() != 1 {
                anyhow::bail!("第 {} 条规则必须是一个时间段", index + 1);
            }
            parsed[0].note = item.note.trim().to_string();
            rules.push(parsed.remove(0));
        }
        store.replace_schedules(&rules)?;
        store.list_schedules()
    }).await {
        Ok(Ok(rules)) => (StatusCode::OK, Json(serde_json::json!({ "rules": rules }))).into_response(),
        Ok(Err(error)) => (StatusCode::BAD_REQUEST, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn stats_overview(State(state): State<StateData>) -> impl IntoResponse {
    let store = state.store.clone();
    match tokio::task::spawn_blocking(move || store.overview()).await {
        Ok(Ok(result)) => (StatusCode::OK, Json(result)).into_response(),
        Ok(Err(error)) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn stats_summary(
    State(state): State<StateData>,
    Query(filter): Query<store::StatsFilter>,
) -> impl IntoResponse {
    let store = state.store.clone();
    match tokio::task::spawn_blocking(move || store.query_stats_summary(&filter)).await {
        Ok(Ok(result)) => (StatusCode::OK, Json(result)).into_response(),
        Ok(Err(error)) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn stats_daily(
    State(state): State<StateData>,
    Query(filter): Query<store::StatsFilter>,
) -> impl IntoResponse {
    let store = state.store.clone();
    match tokio::task::spawn_blocking(move || store.query_daily_operator_summary(&filter)).await {
        Ok(Ok(result)) => (StatusCode::OK, Json(result)).into_response(),
        Ok(Err(error)) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn stats_episodes(
    State(state): State<StateData>,
    Query(filter): Query<store::StatsFilter>,
) -> impl IntoResponse {
    let store = state.store.clone();
    match tokio::task::spawn_blocking(move || store.query_stats_episodes(&filter)).await {
        Ok(Ok(result)) => (StatusCode::OK, Json(result)).into_response(),
        Ok(Err(error)) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn stats_episode_detail(
    State(state): State<StateData>,
    AxumPath(episode_id): AxumPath<String>,
) -> impl IntoResponse {
    let store = state.store.clone();
    match tokio::task::spawn_blocking(move || store.query_episode_detail(&episode_id)).await {
        Ok(Ok(Some(detail))) => (StatusCode::OK, Json(detail)).into_response(),
        Ok(Ok(None)) => (
            StatusCode::NOT_FOUND,
            Json(ApiError { error: "未找到对应的数据记录".into() }),
        ).into_response(),
        Ok(Err(error)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError { error: error.to_string() }),
        ).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError { error: error.to_string() }),
        ).into_response(),
    }
}

async fn stats_export(
    State(state): State<StateData>,
    Query(filter): Query<store::StatsFilter>,
) -> impl IntoResponse {
    let store = state.store.clone();
    match tokio::task::spawn_blocking(move || export::generate(&store, &filter)).await {
        Ok(Ok(bytes)) => {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet".parse().unwrap(),
            );
            headers.insert(
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"mcap-duration-report.xlsx\"".parse().unwrap(),
            );
            headers.insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
            (StatusCode::OK, headers, bytes).into_response()
        }
        Ok(Err(error)) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

async fn list_directories(Query(query): Query<PathQuery>) -> impl IntoResponse {
    match tokio::task::spawn_blocking(move || list_directory(query.path.as_deref().unwrap_or(""))).await {
        Ok(Ok(result)) => (StatusCode::OK, Json(result)).into_response(),
        Ok(Err(error)) => (StatusCode::BAD_REQUEST, Json(ApiError { error })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

fn list_directory(raw_path: &str) -> Result<DirList, String> {
    let raw_path = raw_path.trim();
    if raw_path.is_empty() {
        let mut entries = Vec::new();
        #[cfg(windows)]
        for letter in b'A'..=b'Z' {
            let drive = format!("{}:\\", letter as char);
            if Path::new(&drive).is_dir() {
                entries.push(DirEntry { name: drive.clone(), path: drive });
            }
        }
        #[cfg(not(windows))]
        entries.push(DirEntry { name: "/".into(), path: "/".into() });
        return Ok(DirList { current_path: String::new(), parent_path: String::new(), is_root_list: true, entries });
    }

    let path = PathBuf::from(raw_path);
    let metadata = std::fs::metadata(&path).map_err(|e| format!("访问目录失败: {e}"))?;
    if !metadata.is_dir() {
        return Err(format!("指定路径不是目录: {}", path.display()));
    }
    let mut entries = Vec::new();
    for entry in std::fs::read_dir(&path).map_err(|e| format!("读取目录失败: {e}"))? {
        let entry = match entry { Ok(value) => value, Err(_) => continue };
        let file_type = match entry.file_type() { Ok(value) => value, Err(_) => continue };
        let child = entry.path();
        let is_dir = file_type.is_dir() || (file_type.is_symlink() && std::fs::metadata(&child).map(|m| m.is_dir()).unwrap_or(false));
        if is_dir {
            entries.push(DirEntry {
                name: entry.file_name().to_string_lossy().into_owned(),
                path: child.to_string_lossy().into_owned(),
            });
        }
    }
    entries.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
    let current = std::fs::canonicalize(&path).unwrap_or(path);
    let parent = current.parent().map(|p| p.to_string_lossy().into_owned()).unwrap_or_default();
    Ok(DirList {
        current_path: current.to_string_lossy().into_owned(),
        parent_path: if parent == current.to_string_lossy() { String::new() } else { parent },
        is_root_list: false,
        entries,
    })
}

async fn open_directory(Json(request): Json<PathRequest>) -> impl IntoResponse {
    let path = PathBuf::from(request.path.trim());
    if request.path.trim().is_empty() || !path.is_dir() {
        return (StatusCode::BAD_REQUEST, Json(ApiError { error: "目标目录不存在或不可访问".into() })).into_response();
    }
    let result = open_directory_os(&path);
    match result {
        Ok(()) => (StatusCode::OK, Json(serde_json::json!({"ok": true, "message": "已打开文件夹"}))).into_response(),
        Err(error) => (StatusCode::BAD_REQUEST, Json(ApiError { error })).into_response(),
    }
}

fn open_directory_os(path: &Path) -> Result<(), String> {
    #[cfg(windows)]
    let mut command = { let mut c = Command::new("explorer"); c.arg(path); c };
    #[cfg(target_os = "macos")]
    let mut command = { let mut c = Command::new("open"); c.arg(path); c };
    #[cfg(all(unix, not(target_os = "macos")))]
    let mut command = { let mut c = Command::new("xdg-open"); c.arg(path); c };
    command.spawn().map(|_| ()).map_err(|e| format!("打开文件夹失败: {e}"))
}

async fn delete_directory(Json(request): Json<DeleteRequest>) -> impl IntoResponse {
    let result = tokio::task::spawn_blocking(move || {
        delete_data_directory(&request.path, &request.root_path, &request.level)
    }).await;
    match result {
        Ok(Ok(())) => (StatusCode::OK, Json(serde_json::json!({"ok": true, "message": "已删除数据目录"}))).into_response(),
        Ok(Err(error)) => (StatusCode::BAD_REQUEST, Json(ApiError { error })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

fn delete_data_directory(target: &str, root: &str, level: &str) -> Result<(), String> {
    let raw_target = PathBuf::from(target);
    let metadata = std::fs::symlink_metadata(&raw_target).map_err(|e| format!("读取目标目录失败: {e}"))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err("拒绝删除非普通目录或符号链接".into());
    }
    let target = std::fs::canonicalize(&raw_target).map_err(|e| format!("访问目标目录失败: {e}"))?;
    let root = std::fs::canonicalize(root).map_err(|e| format!("访问扫描根目录失败: {e}"))?;
    if target == root.parent().unwrap_or(&root) || target.parent().is_none() {
        return Err("拒绝删除磁盘根目录或根目录的直接父目录".into());
    }
    let home = std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)
        .and_then(|path| std::fs::canonicalize(path).ok());
    if home.as_ref().is_some_and(|home| home == &target) {
        return Err("拒绝删除用户主目录".into());
    }
    let relative = target.strip_prefix(&root).map_err(|_| "拒绝删除扫描范围外的目录".to_string())?;
    let parts: Vec<_> = relative.components().filter(|c| matches!(c, Component::Normal(_))).collect();
    let allowed = match level {
        "root" => parts.len() == 2,
        "batch" => parts.len() == 1,
        "item" => relative.as_os_str().is_empty() && target.parent().and_then(Path::parent).is_some(),
        _ => false,
    };
    if !allowed {
        return Err("目标目录层级与扫描结果不匹配，拒绝删除".into());
    }
    std::fs::remove_dir_all(&target).map_err(|e| format!("删除目录失败: {e}"))
}

async fn shutdown(State(state): State<StateData>, headers: HeaderMap) -> impl IntoResponse {
    if !loopback(&headers) || !same_origin(&headers) {
        return (StatusCode::FORBIDDEN, Json(ApiError { error: "仅允许本机页面安全退出".into() })).into_response();
    }
    state.stop.notify_one();
    (StatusCode::OK, Json(serde_json::json!({"ok": true}))).into_response()
}

fn effective_scan_workers(requested: Option<usize>, default: usize) -> usize {
    requested.unwrap_or(default.max(1)).clamp(1, 32)
}

fn loopback(headers: &HeaderMap) -> bool {
    let host = headers.get("host").and_then(|v| v.to_str().ok()).unwrap_or("");
    let hostname = if let Some(rest) = host.strip_prefix('[') {
        rest.split_once(']').map(|(ip, _)| ip).unwrap_or("")
    } else {
        host.rsplit_once(':').map(|(name, _)| name).unwrap_or(host)
    };
    hostname == "127.0.0.1" || hostname.eq_ignore_ascii_case("localhost") || hostname == "::1"
}

fn same_origin(headers: &HeaderMap) -> bool {
    let origin = headers.get("origin").and_then(|v| v.to_str().ok()).unwrap_or("");
    let host = headers.get("host").and_then(|v| v.to_str().ok()).unwrap_or("");
    origin == format!("http://{host}") || origin == format!("https://{host}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;


    #[test]
    fn resume_does_not_clear_old_worker_control_signal() {
        assert_eq!(upload_control_signal("pause"), Some(1));
        assert_eq!(upload_control_signal("cancel"), Some(2));
        assert_eq!(upload_control_signal("resume"), None);
    }

    #[tokio::test]
    async fn upload_control_drops_in_flight_transfer_future() {
        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }

        let control = Arc::new(AtomicU64::new(0));
        let transfer_dropped = Arc::new(AtomicBool::new(false));
        let drop_flag = DropFlag(transfer_dropped.clone());
        let transfer = async move {
            let _drop_flag = drop_flag;
            std::future::pending::<()>().await;
        };
        let signal_control = control.clone();
        let signal = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            signal_control.store(2, Ordering::Release);
        });

        tokio::select! {
            value = wait_for_upload_control(control.clone()) => assert_eq!(value, 2),
            _ = transfer => panic!("pending transfer must be dropped when cancellation wins"),
        }
        signal.await.expect("control signal task should not panic");
        assert!(transfer_dropped.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn dynamic_file_limiter_wait_can_be_cancelled() {
        let limiter = Arc::new(DynamicFileLimiter::new(1));
        let held = limiter.acquire().await;
        let control = Arc::new(AtomicU64::new(0));
        let waiting_limiter = limiter.clone();
        let waiting_control = control.clone();
        let waiting = tokio::spawn(async move {
            waiting_limiter.acquire_or_cancel(&waiting_control).await
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        control.store(1, Ordering::Release);
        let result = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await.expect("cancelled limiter wait should return promptly")
            .expect("wait task should not panic");
        assert!(result.is_none());
        assert_eq!(limiter.snapshot(), (1, 1));
        drop(held);
    }

    #[tokio::test]
    async fn dynamic_file_limiter_applies_limit_changes_without_restarting_uploads() {
        let limiter = Arc::new(DynamicFileLimiter::new(2));
        let first = limiter.acquire().await;
        let second = limiter.acquire().await;
        assert_eq!(limiter.snapshot(), (2, 2));
        limiter.set_limit(1);
        drop(first);
        assert_eq!(limiter.snapshot(), (1, 1));
        let waiting_limiter = limiter.clone();
        let waiting = tokio::spawn(async move { waiting_limiter.acquire().await });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        drop(second);
        let third = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await.expect("reduced limiter should wake after a permit is released")
            .expect("permit task should not panic");
        assert_eq!(limiter.snapshot(), (1, 1));
        limiter.set_limit(3);
        let fourth = limiter.acquire().await;
        let fifth = limiter.acquire().await;
        assert_eq!(limiter.snapshot(), (3, 3));
        drop((third, fourth, fifth));
        assert_eq!(limiter.snapshot(), (0, 3));
    }

    #[test]
    fn file_concurrency_matches_go_package_scaling() {
        assert_eq!(file_concurrency_for_packages(0), 4);
        assert_eq!(file_concurrency_for_packages(1), 4);
        assert_eq!(file_concurrency_for_packages(2), 4);
        assert_eq!(file_concurrency_for_packages(3), 6);
        assert_eq!(file_concurrency_for_packages(4), 8);
        assert_eq!(file_concurrency_for_packages(5), 10);
        assert_eq!(file_concurrency_for_packages(6), 12);
        assert_eq!(file_concurrency_for_packages(32), 12);
    }

    #[test]
    fn matches_unique_cloud_task_using_normalized_prt_directory_code() {
        let tasks = vec![
            cloud_auth::CloudTask { id: "PRT-544".into(), name: "Pick and place".into(), ..Default::default() },
            cloud_auth::CloudTask { id: "PRT-545".into(), name: "Other task".into(), ..Default::default() },
        ];
        let matched = match_cloud_task("PRT_0544_site_001_operator_02", &tasks, "");
        assert_eq!(matched.as_ref().map(|task| task.id.as_str()), Some("PRT-544"));
    }

    #[test]
    fn refuses_ambiguous_cloud_task_match() {
        let tasks = vec![
            cloud_auth::CloudTask { id: "PRT-544".into(), ..Default::default() },
            cloud_auth::CloudTask { id: "PRT544".into(), ..Default::default() },
        ];
        assert!(match_cloud_task("PRT-544_site_001_op02", &tasks, "").is_none());
    }

    #[test]
    fn non_prt_directory_can_match_task_label_or_existing_task_id() {
        let tasks = vec![
            cloud_auth::CloudTask { id: "task-id-1".into(), name: "Kitchen Assembly".into(), ..Default::default() },
        ];
        let by_label = match_cloud_task("Kitchen_Assembly_site_002_op03", &tasks, "");
        assert_eq!(by_label.as_ref().map(|task| task.id.as_str()), Some("task-id-1"));
        let by_existing_id = match_cloud_task("unknown_directory_site_002_op03", &tasks, "task-id-1");
        assert_eq!(by_existing_id.as_ref().map(|task| task.id.as_str()), Some("task-id-1"));
    }

    #[test]
    fn loopback_accepts_ipv4_ipv6_and_localhost_with_ports() {
        for host in ["127.0.0.1:8080", "localhost:8080", "[::1]:8080"] {
            let mut headers = HeaderMap::new();
            headers.insert("host", HeaderValue::from_static(host));
            assert!(loopback(&headers), "expected loopback host: {host}");
        }
    }

    #[test]
    fn loopback_rejects_non_local_hosts() {
        for host in ["0.0.0.0:8080", "192.168.1.10:8080", "example.com"] {
            let mut headers = HeaderMap::new();
            headers.insert("host", HeaderValue::from_static(host));
            assert!(!loopback(&headers), "expected non-loopback host: {host}");
        }
    }

    #[test]
    fn scan_worker_count_is_bounded_and_uses_config_default() {
        assert_eq!(effective_scan_workers(None, 4), 4);
        assert_eq!(effective_scan_workers(Some(0), 4), 1);
        assert_eq!(effective_scan_workers(Some(8), 4), 8);
        assert_eq!(effective_scan_workers(Some(128), 4), 32);
        assert_eq!(effective_scan_workers(None, 128), 32);
    }

    #[test]
    fn split_scan_paths_matches_go_quote_and_delimiter_handling() {
        let paths = split_scan_paths(
            r#" `C:\data\one` ; 'D:\data\two' ； "/mnt/data/three" "#,
        );
        assert_eq!(
            paths,
            vec![
                PathBuf::from(r"C:\data\one"),
                PathBuf::from(r"D:\data\two"),
                PathBuf::from("/mnt/data/three"),
            ]
        );
    }

    #[test]
    fn multi_target_scan_root_path_preserves_original_user_selection() {
        let requested = vec![PathBuf::from("/data/recordings")];
        let targets = vec![
            discover::ScanTarget {
                path: PathBuf::from("/data/recordings/data_original"),
                source_bucket: "data_original".into(),
            },
            discover::ScanTarget {
                path: PathBuf::from("/data/recordings/fail_data"),
                source_bucket: "fail_data".into(),
            },
        ];
        assert_eq!(
            scan_response_root_path(&requested, &targets),
            "/data/recordings"
        );

        let single = vec![discover::ScanTarget {
            path: PathBuf::from("/data/recordings/data_original"),
            source_bucket: "data_original".into(),
        }];
        assert_eq!(
            scan_response_root_path(&requested, &single),
            "/data/recordings/data_original"
        );
    }

    #[test]
    fn delete_directory_enforces_go_level_and_root_boundaries() {
        let base = std::env::temp_dir().join(format!("mcap-rs-delete-{}", std::process::id()));
        let root = base.join("scan-root");
        let target = root.join("group").join("item");
        let outside = base.join("outside");
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&target).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        assert!(delete_data_directory(target.to_str().unwrap(), root.to_str().unwrap(), "root").is_ok());
        assert!(!target.exists());
        assert!(delete_data_directory(outside.to_str().unwrap(), root.to_str().unwrap(), "root").is_err());
        let _ = std::fs::remove_dir_all(base);
    }

    #[cfg(unix)]
    #[test]
    fn delete_directory_rejects_symlink_targets() {
        use std::os::unix::fs::symlink;
        let base = std::env::temp_dir().join(format!("mcap-rs-delete-link-{}", std::process::id()));
        let root = base.join("scan-root");
        let outside = base.join("outside");
        let link = root.join("group").join("link");
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(link.parent().unwrap()).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        symlink(&outside, &link).unwrap();
        assert!(delete_data_directory(link.to_str().unwrap(), root.to_str().unwrap(), "root").is_err());
        assert!(outside.exists());
        let _ = std::fs::remove_dir_all(base);
    }

    #[test]
    fn directory_browser_lists_only_directories() {
        let root = std::env::temp_dir().join(format!("mcap-rs-browser-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("b-dir")).unwrap();
        std::fs::create_dir_all(root.join("a-dir")).unwrap();
        std::fs::write(root.join("file.txt"), "ignored").unwrap();
        let listed = list_directory(root.to_str().unwrap()).unwrap();
        assert_eq!(listed.entries.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), vec!["a-dir", "b-dir"]);
        let _ = std::fs::remove_dir_all(root);
    }
    #[test]
    fn review_sync_classifies_only_client_conflicts_as_permanent() {
        assert!(is_permanent_review_rejection("HTTP 400 [INVALID]: bad payload"));
        assert!(is_permanent_review_rejection("HTTP 409 [CONFLICT]: already reviewed"));
        assert!(is_permanent_review_rejection("HTTP 422 [INVALID]: missing field"));
        assert!(!is_permanent_review_rejection("HTTP 401 [UNAUTHORIZED]: expired"));
        assert!(!is_permanent_review_rejection("HTTP 429 [RATE_LIMIT]: slow down"));
        assert!(!is_permanent_review_rejection("HTTP 500 [INTERNAL]: failed"));
    }

    #[test]
    fn converts_review_unix_timestamps_to_exact_nanoseconds() {
        assert_eq!(unix_seconds_to_ns("1700000000.123456789").as_deref(), Some("1700000000123456789"));
        assert_eq!(unix_seconds_to_ns("1.2").as_deref(), Some("1200000000"));
        assert_eq!(unix_seconds_to_ns("-1.25").as_deref(), Some("-1250000000"));
        assert_eq!(unix_seconds_to_ns("1.1234567890"), None);
    }

}


#[cfg(test)]
mod upload_review_validation_tests {
    use super::*;

    fn review(id: &str, source_id: &str, episode_id: &str, status: &str) -> cloud_auth::CloudReviewRecord {
        cloud_auth::CloudReviewRecord {
            id: id.to_owned(),
            source_id: source_id.to_owned(),
            episode_id: episode_id.to_owned(),
            status: status.to_owned(),
            ..Default::default()
        }
    }

    #[test]
    fn accepts_only_exact_pass_review_for_episode() {
        let record = review("review-1", "task/episode-1", "episode-1", "pass");
        assert!(cloud_review_matches_episode(&record, "review-1", "task/episode-1", "episode-1"));
        assert!(!cloud_review_matches_episode(&record, "review-2", "task/episode-1", "episode-1"));
        assert!(!cloud_review_matches_episode(&record, "review-1", "task/episode-2", "episode-1"));
        assert!(!cloud_review_matches_episode(&record, "review-1", "task/episode-1", "episode-2"));
        assert!(!cloud_review_matches_episode(&review("review-1", "task/episode-1", "episode-1", "pending"), "review-1", "task/episode-1", "episode-1"));
    }

    #[test]
    fn normalizes_windows_source_separators_without_weakening_identity_match() {
        let record = review("review-1", r"task\episode-1", "episode-1", "pass");
        assert!(cloud_review_matches_episode(&record, "review-1", "task/episode-1", "episode-1"));
        assert!(!cloud_review_matches_episode(&record, "review-1", "task/other", "episode-1"));
    }
}

#[cfg(test)]
mod upload_event_journal_tests {
    use super::*;

    #[test]
    fn journal_replays_independently_for_each_client_cursor() {
        let mut journal = UploadEventJournal {
            version: 0,
            entries: VecDeque::new(),
        };
        journal.push("account-a", "task-1", UploadEventKind::Patch);
        journal.push("account-b", "task-2", UploadEventKind::Progress);

        let client_one = journal.since(0);
        let client_two = journal.since(0);
        assert_eq!(client_one.0, 2);
        assert_eq!(client_two.0, 2);
        assert_eq!(client_one.2.len(), 2);
        assert_eq!(client_two.2.len(), 2);
        assert_eq!(journal.since(1).2[0].owner_id, "account-b");
    }

    #[test]
    fn patch_supersedes_progress_and_events_are_owner_scoped() {
        let entries = vec![
            UploadEventEntry {
                version: 1, owner_id: "account-a".into(), source_id: "task-1".into(),
                kind: UploadEventKind::Progress,
            },
            UploadEventEntry {
                version: 2, owner_id: "account-b".into(), source_id: "task-2".into(),
                kind: UploadEventKind::Patch,
            },
            UploadEventEntry {
                version: 3, owner_id: "account-a".into(), source_id: "task-1".into(),
                kind: UploadEventKind::Patch,
            },
            UploadEventEntry {
                version: 4, owner_id: "account-a".into(), source_id: "task-3".into(),
                kind: UploadEventKind::Progress,
            },
        ];
        let (patches, progress) = collect_upload_dirty_ids(&entries, "account-a");
        assert_eq!(patches, ["task-1".to_owned()].into_iter().collect());
        assert_eq!(progress, ["task-3".to_owned()].into_iter().collect());
        let (other_patches, other_progress) = collect_upload_dirty_ids(&entries, "account-b");
        assert_eq!(other_patches, ["task-2".to_owned()].into_iter().collect());
        assert!(other_progress.is_empty());
    }

    #[test]
    fn journal_reports_cursor_overflow_after_old_entries_are_evicted() {
        let mut journal = UploadEventJournal {
            version: 0,
            entries: VecDeque::new(),
        };
        for index in 0..=UPLOAD_EVENT_JOURNAL_CAPACITY {
            journal.push("account-a", &format!("task-{index}"), UploadEventKind::Patch);
        }
        let (latest, oldest, events) = journal.since(0);
        assert_eq!(latest, (UPLOAD_EVENT_JOURNAL_CAPACITY + 1) as u64);
        assert_eq!(oldest, Some(2));
        assert_eq!(events.len(), UPLOAD_EVENT_JOURNAL_CAPACITY);
        assert!(0_u64.saturating_add(1) < oldest.unwrap());
    }
}

#[cfg(test)]
mod upload_log_journal_tests {
    use super::*;

    fn journal() -> UploadLogJournal {
        UploadLogJournal { seq: 0, entries: VecDeque::new(), cleared: HashMap::new(), evicted_through: HashMap::new() }
    }

    #[test]
    fn log_history_is_owner_scoped_and_each_cursor_gets_its_own_delta() {
        let mut logs = journal();
        logs.append("account-a", "a1".into());
        logs.append("account-b", "b1".into());
        logs.append("account-a", "a2".into());
        let (seq_a, a, reset_a) = logs.since("account-a", 1, 250);
        let (seq_b, b, reset_b) = logs.since("account-b", 0, 250);
        assert_eq!(seq_a, 3);
        assert_eq!(a, vec!["a2"]);
        assert!(!reset_a);
        assert_eq!(b, vec!["b1"]);
        assert!(reset_b);
    }

    #[test]
    fn clear_resets_only_the_selected_account_log_history() {
        let mut logs = journal();
        logs.append("account-a", "private-a".into());
        logs.append("account-b", "private-b".into());
        let cleared_seq = logs.clear_owner("account-a");
        let (seq_a, a, reset_a) = logs.since("account-a", 1, 250);
        let (_, b, reset_b) = logs.since("account-b", 1, 250);
        assert_eq!(seq_a, cleared_seq);
        assert!(a.is_empty());
        assert!(reset_a);
        assert_eq!(b, vec!["private-b"]);
        assert!(!reset_b);
    }

    #[test]
    fn logs_evicted_by_other_accounts_still_report_owner_overflow() {
        let mut logs = journal();
        logs.append("account-b", "old-b".into());
        logs.append("account-a", "old-a".into());
        for i in 0..UPLOAD_LOG_HISTORY_CAPACITY {
            logs.append("account-b", format!("b-{i}"));
        }
        let (_, lines, reset) = logs.since("account-a", 1, UPLOAD_LOG_INITIAL_LIMIT);
        assert!(reset, "account-a must be told its history was evicted even when no owned entries remain");
        assert!(lines.is_empty());
    }

    #[test]
    fn bounded_log_history_reports_overflow_and_returns_recent_tail() {
        let mut logs = journal();
        for i in 0..=UPLOAD_LOG_HISTORY_CAPACITY {
            logs.append("account-a", format!("line-{i}"));
        }
        let (seq, lines, reset) = logs.since("account-a", 0, UPLOAD_LOG_INITIAL_LIMIT);
        assert_eq!(seq, (UPLOAD_LOG_HISTORY_CAPACITY + 1) as u64);
        assert!(reset);
        assert_eq!(lines.len(), UPLOAD_LOG_INITIAL_LIMIT);
        assert_eq!(lines.first().map(String::as_str), Some("line-1751"));
        assert_eq!(lines.last().map(String::as_str), Some("line-2000"));
    }
}

#[cfg(test)]
mod upload_retry_tests {
    use super::*;

    #[test]
    fn upload_retry_backoff_matches_go_schedule_and_caps_at_five_minutes() {
        let now = 1_800_000_000_000_i64;
        let expected = [30_i64, 60, 120, 240, 300, 300, 300];
        let mut count = 0_i64;
        for delay in expected {
            let (next_count, retry_at) = next_upload_retry(count, now);
            count = next_count;
            assert_eq!(retry_at - now, delay * 1000);
        }
        assert_eq!(count, 5);
    }

    #[test]
    fn deterministic_local_upload_errors_require_manual_retry() {
        assert!(requires_manual_upload_retry("采集数据 UUID 已变化，拒绝继续上传"));
        assert!(requires_manual_upload_retry("上传清单包含不安全的相对路径：../secret"));
        assert!(requires_manual_upload_retry("数据目录缺少 meta.json 或 qc_record.json"));
        assert!(!requires_manual_upload_retry("HTTP 503 Service Unavailable"));
        assert!(!requires_manual_upload_retry("质检记录尚未完成云端同步"));
    }
}
