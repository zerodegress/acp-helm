use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Notify, oneshot};
use tracing::info;

use crate::config::{ServerConfig, validate_loopback_addr};
use crate::session::{
    CreateSessionRequest, PromptRequest, ResolvePermissionRequest, SessionError, SessionManager,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonInfo {
    pub status: String,
    pub pid: u32,
    pub version: String,
    pub log_dir: String,
    pub session_count: usize,
    pub uptime_ms: u64,
    pub idle_timeout_ms: Option<u64>,
}

#[derive(Clone)]
struct AppState {
    manager: Arc<SessionManager>,
    started_at: Instant,
    last_activity_ms: Arc<AtomicU64>,
    log_dir: PathBuf,
    idle_timeout_ms: Option<u64>,
    shutdown_notify: Arc<Notify>,
}

impl AppState {
    fn touch_activity(&self) {
        let elapsed = self.started_at.elapsed().as_millis() as u64;
        self.last_activity_ms.store(elapsed, Ordering::Relaxed);
    }
}

#[derive(Debug, Deserialize)]
struct LogsQuery {
    #[serde(default = "default_tail")]
    tail: usize,
    #[serde(default)]
    offset: Option<u64>,
    #[serde(default)]
    events_only: bool,
}

fn default_tail() -> usize {
    50
}

pub enum BoundEndpoint {
    Tcp(std::net::SocketAddr),
    Unix(PathBuf),
}

impl std::fmt::Display for BoundEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tcp(addr) => write!(f, "http://{addr}"),
            Self::Unix(path) => write!(f, "unix://{}", path.display()),
        }
    }
}

pub fn build_router(manager: Arc<SessionManager>) -> Router {
    let state = AppState {
        manager,
        started_at: Instant::now(),
        last_activity_ms: Arc::new(AtomicU64::new(0)),
        log_dir: ServerConfig::default().log_dir,
        idle_timeout_ms: None,
        shutdown_notify: Arc::new(Notify::new()),
    };
    build_router_with_state(state)
}

fn build_router_with_state(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/v1/daemon/shutdown", post(daemon_shutdown))
        .route("/v1/sessions", post(create_session).get(list_sessions))
        .route("/v1/sessions/{id}", get(get_session))
        .route("/v1/sessions/{id}", delete(stop_session))
        .route("/v1/sessions/{id}/logs", get(get_logs))
        .route("/v1/sessions/{id}/prompt", post(submit_prompt))
        .route("/v1/sessions/{id}/cancel", post(cancel_session))
        .route(
            "/v1/sessions/{id}/permissions/{request_id}",
            post(resolve_permission),
        )
        .with_state(state)
}

/// Runs the control plane server until a signal, shutdown request, or idle timeout triggers.
pub async fn serve(config: ServerConfig) -> Result<()> {
    let manager = Arc::new(SessionManager::new(config.clone()));
    let started_at = Instant::now();
    let last_activity_ms = Arc::new(AtomicU64::new(0));
    let shutdown_notify = Arc::new(Notify::new());
    let idle_timeout_ms = config.effective_idle_timeout_ms();

    let state = AppState {
        manager: Arc::clone(&manager),
        started_at,
        last_activity_ms: Arc::clone(&last_activity_ms),
        log_dir: config.log_dir.clone(),
        idle_timeout_ms,
        shutdown_notify: Arc::clone(&shutdown_notify),
    };
    let router = build_router_with_state(state);

    let (ready_tx, ready_rx) = oneshot::channel::<BoundEndpoint>();
    let shutdown_mgr = Arc::clone(&manager);
    let wait_notify = Arc::clone(&shutdown_notify);
    let shutdown_fut = async move {
        tokio::select! {
            () = shutdown_signal() => {}
            () = wait_notify.notified() => {}
        }
    };

    let idle_task = idle_timeout_ms.map(|timeout_ms| {
        let mgr = Arc::clone(&manager);
        let notify = Arc::clone(&shutdown_notify);
        let last_act = Arc::clone(&last_activity_ms);
        tokio::spawn(async move {
            let tick_ms = (timeout_ms / 4).clamp(50, 5_000);
            let mut ticker = tokio::time::interval(Duration::from_millis(tick_ms));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                if mgr.session_count().await > 0 {
                    last_act.store(started_at.elapsed().as_millis() as u64, Ordering::Relaxed);
                    continue;
                }
                let now_ms = started_at.elapsed().as_millis() as u64;
                let last_ms = last_act.load(Ordering::Relaxed);
                if now_ms.saturating_sub(last_ms) >= timeout_ms {
                    info!(idle_timeout_ms = timeout_ms, "idle timeout reached; shutting down daemon");
                    notify.notify_waiters();
                    break;
                }
            }
        })
    });

    let server_task = tokio::spawn(async move {
        if let Some(socket_path) = config.unix_socket.clone() {
            serve_unix(router, socket_path, ready_tx, shutdown_fut).await
        } else {
            serve_tcp(router, &config.bind, ready_tx, shutdown_fut).await
        }
    });

    match ready_rx.await {
        Ok(endpoint) => {
            println!("Listening on {endpoint}");
            info!(endpoint = %endpoint, idle_timeout_ms = ?idle_timeout_ms, "acp-helm control server started");
        }
        Err(_) => {
            if let Some(task) = idle_task {
                task.abort();
            }
            server_task.await??;
            return Ok(());
        }
    }

    let res = server_task.await?;
    if let Some(task) = idle_task {
        task.abort();
    }
    shutdown_mgr.shutdown_all().await;
    res
}

pub async fn serve_tcp<F>(
    router: Router,
    bind: &str,
    ready: oneshot::Sender<BoundEndpoint>,
    shutdown: F,
) -> Result<()>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let addr = validate_loopback_addr(bind)?;
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind TCP listener on {addr}"))?;
    let local_addr = listener.local_addr()?;
    let _ = ready.send(BoundEndpoint::Tcp(local_addr));
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
        .context("HTTP server error")
}

#[cfg(unix)]
pub async fn serve_unix<F>(
    router: Router,
    path: PathBuf,
    ready: oneshot::Sender<BoundEndpoint>,
    shutdown: F,
) -> Result<()>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        tokio::fs::create_dir_all(parent).await?;
    }
    if path.exists() {
        if UnixStream::connect(&path).await.is_ok() {
            bail!("daemon is already listening on unix://{}", path.display());
        }
        let _ = tokio::fs::remove_file(&path).await;
    }
    let listener = UnixListener::bind(&path)
        .with_context(|| format!("failed to bind unix socket: {}", path.display()))?;
    let _ = ready.send(BoundEndpoint::Unix(path.clone()));
    let res = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
        .context("Unix socket HTTP server error");
    let _ = tokio::fs::remove_file(&path).await;
    res
}

#[cfg(not(unix))]
pub async fn serve_unix<F>(
    _router: Router,
    _path: PathBuf,
    _ready: oneshot::Sender<BoundEndpoint>,
    _shutdown: F,
) -> Result<()>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    bail!("Unix domain sockets are not supported on this platform")
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

async fn health(State(state): State<AppState>) -> impl IntoResponse {
    let info = DaemonInfo {
        status: "ok".to_string(),
        pid: std::process::id(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        log_dir: state.log_dir.display().to_string(),
        session_count: state.manager.session_count().await,
        uptime_ms: state.started_at.elapsed().as_millis() as u64,
        idle_timeout_ms: state.idle_timeout_ms,
    };
    (StatusCode::OK, Json(info))
}

async fn daemon_shutdown(State(state): State<AppState>) -> impl IntoResponse {
    state.touch_activity();
    let notify = Arc::clone(&state.shutdown_notify);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(25)).await;
        notify.notify_waiters();
    });
    (StatusCode::ACCEPTED, Json(json!({ "status": "shutting_down" })))
}

async fn create_session(
    State(state): State<AppState>,
    Json(req): Json<CreateSessionRequest>,
) -> Response {
    state.touch_activity();
    match state.manager.create_session(req).await {
        Ok(snap) => (StatusCode::CREATED, Json(snap)).into_response(),
        Err(err) => map_session_error(err),
    }
}

async fn list_sessions(State(state): State<AppState>) -> impl IntoResponse {
    let sessions = state.manager.list_sessions().await;
    (StatusCode::OK, Json(sessions))
}

async fn get_session(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    match state.manager.get_session(&id).await {
        Ok(snap) => (StatusCode::OK, Json(snap)).into_response(),
        Err(err) => map_session_error(err),
    }
}

async fn get_logs(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<LogsQuery>,
) -> Response {
    match state
        .manager
        .get_logs_with_offset(&id, query.tail, query.offset, query.events_only)
        .await
    {
        Ok((entries, next_offset)) => (
            StatusCode::OK,
            [("X-Log-Offset", next_offset.to_string())],
            Json(entries),
        )
            .into_response(),
        Err(err) => map_session_error(err),
    }
}

async fn submit_prompt(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<PromptRequest>,
) -> Response {
    state.touch_activity();
    match state.manager.submit_prompt(&id, req.text).await {
        Ok(resp) => (StatusCode::ACCEPTED, Json(resp)).into_response(),
        Err(err) => map_session_error(err),
    }
}

async fn cancel_session(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    state.touch_activity();
    match state.manager.cancel_session(&id).await {
        Ok(()) => (
            StatusCode::ACCEPTED,
            Json(json!({ "session_id": id, "status": "cancel_sent" })),
        )
            .into_response(),
        Err(err) => map_session_error(err),
    }
}

async fn resolve_permission(
    State(state): State<AppState>,
    Path((id, request_id)): Path<(String, String)>,
    Json(req): Json<ResolvePermissionRequest>,
) -> Response {
    state.touch_activity();
    let decision = match req.into_decision() {
        Ok(d) => d,
        Err(err) => return map_session_error(err),
    };
    match state
        .manager
        .resolve_permission(&id, &request_id, decision)
        .await
    {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({ "session_id": id, "request_id": request_id, "status": "resolved" })),
        )
            .into_response(),
        Err(err) => map_session_error(err),
    }
}

async fn stop_session(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    state.touch_activity();
    match state.manager.stop_session(&id).await {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({ "session_id": id, "status": "stopped" })),
        )
            .into_response(),
        Err(err) => map_session_error(err),
    }
}

fn map_session_error(err: SessionError) -> Response {
    let status = match &err {
        SessionError::NotFound(_) | SessionError::PermissionNotFound(_) => StatusCode::NOT_FOUND,
        SessionError::BadRequest(_) => StatusCode::BAD_REQUEST,
        SessionError::Conflict(_) => StatusCode::CONFLICT,
        SessionError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(json!({ "error": err.to_string() }))).into_response()
}
