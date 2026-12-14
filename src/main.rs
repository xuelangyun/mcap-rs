mod scanner;
mod mcap_reader;
use axum::{extract::State,http::{HeaderMap,StatusCode},response::IntoResponse,routing::{get,post},Json,Router};
use serde::{Deserialize,Serialize};
use std::{path::PathBuf,sync::Arc};
use tokio::sync::Notify;
use tower_http::services::ServeDir;
#[derive(Clone)] struct StateData{root:String,workers:usize,stop:Arc<Notify>}
#[derive(Serialize)] #[serde(rename_all="camelCase")] struct Config{default_root:String,os:&'static str,default_workers:usize,can_shutdown:bool}
#[derive(Deserialize)] struct ScanRequest{path:String,workers:Option<usize>}
#[derive(Serialize)] struct ApiError{error:String}
#[tokio::main] async fn main()->anyhow::Result<()>{
 let mut addr="127.0.0.1:0".to_string();let mut root=String::new();let mut workers=1usize;let mut a=std::env::args().skip(1);
 while let Some(v)=a.next(){match v.as_str(){"-addr"=>addr=a.next().unwrap_or(addr),"-root"=>root=a.next().unwrap_or_default(),"-workers"=>workers=a.next().and_then(|x|x.parse().ok()).unwrap_or(1),"--help"=>{println!("mcap-time-rs [-addr ADDRESS] [-root PATH] [-workers N]");return Ok(())},_=>{}}}
 let stop=Arc::new(Notify::new());let state=StateData{root,workers:workers.max(1),stop:stop.clone()};
 let app=Router::new().route("/api/config",get(config)).route("/api/scan",post(scan)).route("/api/shutdown",post(shutdown)).fallback_service(ServeDir::new("web").append_index_html_on_directories(true)).with_state(state);
 let listener=tokio::net::TcpListener::bind(&addr).await?;let local=listener.local_addr()?;let host=if local.ip().is_unspecified(){format!("127.0.0.1:{}",local.port())}else{local.to_string()};let url=format!("http://{}",host);
 println!("MCAP Time Rust 已启动: {}",url);let _=webbrowser::open(&url);
 axum::serve(listener,app).with_graceful_shutdown(async move{tokio::select!{_ = tokio::signal::ctrl_c()=>{},_ = stop.notified()=>{}}}).await?;Ok(())
}
async fn config(State(s):State<StateData>,h:HeaderMap)->Json<Config>{Json(Config{default_root:s.root,os:std::env::consts::OS,default_workers:s.workers,can_shutdown:loopback(&h)})}
async fn scan(State(s):State<StateData>,Json(q):Json<ScanRequest>)->impl IntoResponse{
 let paths:Vec<PathBuf>=q.path.split([';','；','\n','\r']).map(|x|PathBuf::from(x.trim().trim_matches('"').trim_matches('\'').to_string())).filter(|p|!p.as_os_str().is_empty()).collect();
 if paths.is_empty(){return (StatusCode::BAD_REQUEST,Json(ApiError{error:"请填写有效目录".into()})).into_response()}
 let workers=effective_scan_workers(q.workers,s.workers);
 match tokio::task::spawn_blocking(move||scanner::scan_many(&paths,workers)).await{Ok(Ok(v))=>(StatusCode::OK,Json(v)).into_response(),Ok(Err(e))=>(StatusCode::BAD_REQUEST,Json(ApiError{error:e.to_string()})).into_response(),Err(e)=>(StatusCode::INTERNAL_SERVER_ERROR,Json(ApiError{error:e.to_string()})).into_response()}
}
async fn shutdown(State(s):State<StateData>,h:HeaderMap)->impl IntoResponse{if !loopback(&h)||!same_origin(&h){return (StatusCode::FORBIDDEN,Json(ApiError{error:"仅允许本机页面安全退出".into()})).into_response()}s.stop.notify_one();(StatusCode::OK,Json(serde_json::json!({"ok":true}))).into_response()}
fn effective_scan_workers(requested: Option<usize>, default: usize) -> usize {
    requested.unwrap_or(default.max(1)).clamp(1, 32)
}

fn loopback(h: &HeaderMap) -> bool {
    let host = h.get("host").and_then(|value| value.to_str().ok()).unwrap_or("");
    // Host headers may contain a port. Handle bracketed IPv6 separately so
    // [::1]:port is recognized correctly instead of being split at the first ':'.
    let hostname = if let Some(rest) = host.strip_prefix('[') {
        rest.split_once(']').map(|(ip, _)| ip).unwrap_or("")
    } else {
        host.rsplit_once(':').map(|(name, _)| name).unwrap_or(host)
    };
    hostname == "127.0.0.1" || hostname.eq_ignore_ascii_case("localhost") || hostname == "::1"
}
fn same_origin(h:&HeaderMap)->bool{let o=h.get("origin").and_then(|x|x.to_str().ok()).unwrap_or("");let host=h.get("host").and_then(|x|x.to_str().ok()).unwrap_or("");o==format!("http://{}",host)||o==format!("https://{}",host)}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn loopback_accepts_ipv4_ipv6_and_localhost_with_ports() {
        for host in ["127.0.0.1:8080", "localhost:8080", "[::1]:8080"] {
            let mut headers = HeaderMap::new();
            headers.insert("host", HeaderValue::from_static(host));
            assert!(loopback(&headers), "expected loopback host: {host}");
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
    fn loopback_rejects_non_local_hosts() {
        for host in ["0.0.0.0:8080", "192.168.1.10:8080", "example.com"] {
            let mut headers = HeaderMap::new();
            headers.insert("host", HeaderValue::from_static(host));
            assert!(!loopback(&headers), "expected non-loopback host: {host}");
        }
    }
}
