use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;
use tokio::sync::{RwLock, mpsc, oneshot};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::acp::transport::{AcpTransport, TransportEvent};
use crate::acp::{
    ClientCapabilities, ClientInfo, InitializeParams, ParsedUpdate, PermissionOption,
    PermissionOutcome, PermissionResponseResult, PlanEntry, PromptContent, RequestPermissionParams,
    SessionCancelParams, SessionLoadParams, SessionNewParams, SessionNewResult,
    SessionPromptParams, SessionPromptResult, SessionUpdateParams, parse_session_update,
};
use crate::config::{CallbackConfig, PermissionPolicy, ServerConfig};
use crate::events::{BridgeEvent, EventPayload, EventType, PromptOutcome, ToolStats, truncate_utf8};
use crate::logging::{RotatingNdjsonLogger, read_from_offset, read_tail_lines, read_tail_with_offset};
use crate::notifier::{Notifier, TokenResolver};

const EVENT_RING_CAP: usize = 32;
const FINAL_MESSAGE_MAX_CHARS: usize = 1_000;
const ERROR_SUMMARY_MAX_CHARS: usize = 400;

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("session not found: {0}")]
    NotFound(String),
    #[error("permission request not found: {0}")]
    PermissionNotFound(String),
    #[error("invalid request: {0}")]
    BadRequest(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("internal error: {0}")]
    Internal(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    Idle,
    Running,
    WaitingPermission,
    Exited,
}

impl SessionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::WaitingPermission => "waiting_permission",
            Self::Exited => "exited",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCallSnapshot {
    pub tool_call_id: String,
    pub title: Option<String>,
    pub kind: Option<String>,
    pub status: String,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingPermissionSnapshot {
    pub request_id: String,
    pub tool_call_id: Option<String>,
    pub tool_title: Option<String>,
    pub tool_kind: Option<String>,
    pub options: Vec<PermissionOption>,
    pub requested_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionSnapshot {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub acp_session_id: String,
    pub command: String,
    pub args: Vec<String>,
    pub cwd: String,
    pub status: SessionStatus,
    pub permission_policy: PermissionPolicy,
    pub active_prompt_id: Option<String>,
    pub plan: Vec<PlanEntry>,
    pub active_tools: Vec<ToolCallSnapshot>,
    pub pending_permissions: Vec<PendingPermissionSnapshot>,
    pub recent_events: Vec<BridgeEvent>,
    pub elapsed_ms: u64,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub transcript_path: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSessionRequest {
    #[serde(default)]
    pub name: Option<String>,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub cwd: String,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub load_session_id: Option<String>,
    #[serde(default)]
    pub permission_policy: Option<PermissionPolicy>,
    #[serde(default)]
    pub permission_timeout_secs: Option<u64>,
    #[serde(default)]
    pub stall_timeout_secs: Option<u64>,
    #[serde(default)]
    pub stall_timeout_ms: Option<u64>,
    #[serde(default)]
    pub plan_debounce_ms: Option<u64>,
    #[serde(default)]
    pub tool_failure_threshold: Option<u32>,
    #[serde(default)]
    pub callback: Option<Vec<CallbackConfig>>,
    #[serde(default)]
    pub webhook_url: Option<String>,
    #[serde(default)]
    pub webhook_token_env: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromptRequest {
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromptAcceptedResponse {
    pub session_id: String,
    pub prompt_id: String,
    pub status: SessionStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum PermissionDecision {
    Select { option_id: String },
    Cancel,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvePermissionRequest {
    #[serde(default)]
    pub option_id: Option<String>,
    #[serde(default)]
    pub cancel: bool,
}

impl ResolvePermissionRequest {
    pub fn into_decision(self) -> Result<PermissionDecision, SessionError> {
        if self.cancel {
            return Ok(PermissionDecision::Cancel);
        }
        if let Some(option_id) = self.option_id {
            if option_id.trim().is_empty() {
                return Err(SessionError::BadRequest(
                    "option_id must not be empty".to_string(),
                ));
            }
            return Ok(PermissionDecision::Select { option_id });
        }
        Err(SessionError::BadRequest(
            "must provide either 'option_id' or 'cancel: true'".to_string(),
        ))
    }
}

struct SessionSettings {
    permission_policy: PermissionPolicy,
    permission_timeout: Duration,
    stall_timeout: Duration,
    plan_debounce: Duration,
    tool_failure_threshold: u32,
    shutdown_grace_ms: u64,
}

struct ActivePrompt {
    prompt_id: String,
    started_at: Instant,
    message_buf: String,
    tool_stats: ToolStats,
}

struct PendingPermission {
    rpc_id: crate::acp::JsonRpcId,
    snapshot: PendingPermissionSnapshot,
    deadline: Instant,
}

struct ToolRecord {
    title: Option<String>,
    kind: Option<String>,
    status: String,
    error: Option<String>,
    counted_succeeded: bool,
    counted_failed: bool,
}

enum ActorCommand {
    GetSnapshot(oneshot::Sender<SessionSnapshot>),
    SubmitPrompt {
        text: String,
        reply: oneshot::Sender<Result<PromptAcceptedResponse, SessionError>>,
    },
    PromptFinished {
        prompt_id: String,
        result: Result<SessionPromptResult, String>,
    },
    Cancel(oneshot::Sender<Result<(), SessionError>>),
    ResolvePermission {
        request_id: String,
        decision: PermissionDecision,
        reply: oneshot::Sender<Result<(), SessionError>>,
    },
    Stop(oneshot::Sender<()>),
}

struct SessionHandle {
    name: Option<String>,
    cmd_tx: mpsc::Sender<ActorCommand>,
    transcript_path: PathBuf,
}

/// Manages active ACP child sessions, event filtering, and graceful shutdown.
pub struct SessionManager {
    config: ServerConfig,
    token_resolver: Option<TokenResolver>,
    sessions: RwLock<HashMap<String, Arc<SessionHandle>>>,
}

impl SessionManager {
    pub fn new(config: ServerConfig) -> Self {
        Self {
            config,
            token_resolver: None,
            sessions: RwLock::new(HashMap::new()),
        }
    }

    pub fn with_token_resolver(config: ServerConfig, token_resolver: TokenResolver) -> Self {
        Self {
            config,
            token_resolver: Some(token_resolver),
            sessions: RwLock::new(HashMap::new()),
        }
    }

    pub async fn create_session(
        &self,
        req: CreateSessionRequest,
    ) -> Result<SessionSnapshot, SessionError> {
        if req.command.trim().is_empty() {
            return Err(SessionError::BadRequest(
                "command must not be empty".to_string(),
            ));
        }
        let cwd_path = PathBuf::from(&req.cwd);
        if !cwd_path.is_dir() {
            return Err(SessionError::BadRequest(format!(
                "cwd is not an existing directory: {}",
                req.cwd
            )));
        }

        let normalized_name = match req.name {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty()
                    || trimmed.chars().any(char::is_whitespace)
                    || trimmed.contains('/')
                {
                    return Err(SessionError::BadRequest(
                        "session name must be non-empty and contain no whitespace or '/'".to_string(),
                    ));
                }
                let sessions = self.sessions.read().await;
                if sessions
                    .iter()
                    .any(|(existing_id, h)| existing_id == trimmed || h.name.as_deref() == Some(trimmed))
                {
                    return Err(SessionError::Conflict(format!(
                        "session name '{trimmed}' is already in use"
                    )));
                }
                Some(trimmed.to_string())
            }
            None => None,
        };

        let mut callbacks = req
            .callback
            .unwrap_or_else(|| self.config.callbacks.clone());
        if req.webhook_url.is_some() || req.webhook_token_env.is_some() {
            let mut updated = false;
            for cb in &mut callbacks {
                if let CallbackConfig::Webhook {
                    url,
                    bearer_token_env,
                    ..
                } = cb
                {
                    if let Some(new_url) = req.webhook_url.as_ref() {
                        *url = new_url.clone();
                    }
                    if let Some(env_name) = req.webhook_token_env.as_ref() {
                        *bearer_token_env = Some(env_name.clone());
                    }
                    updated = true;
                }
            }
            if !updated {
                if let Some(url) = req.webhook_url {
                    callbacks.retain(|cb| !matches!(cb, CallbackConfig::LogOnly));
                    callbacks.push(CallbackConfig::Webhook {
                        url,
                        bearer_token_env: req.webhook_token_env,
                        headers: BTreeMap::new(),
                        body_template: None,
                    });
                } else {
                    return Err(SessionError::BadRequest(
                        "webhook_token_env override requires webhook_url or a default webhook callback on the server"
                            .to_string(),
                    ));
                }
            }
        }

        let id = format!("ses_{}", Uuid::new_v4().simple());
        let log_path = self.config.log_dir.join(format!("{id}.ndjson"));
        let logger = Arc::new(
            RotatingNdjsonLogger::open(
                log_path.clone(),
                self.config.max_log_bytes,
                self.config.max_log_files,
            )
            .await
            .map_err(|e| SessionError::Internal(e.to_string()))?,
        );

        let (transport_tx, transport_rx) = mpsc::channel::<TransportEvent>(512);
        let transport = Arc::new(
            AcpTransport::spawn(
                &req.command,
                &req.args,
                &cwd_path,
                &req.env,
                Arc::clone(&logger),
                transport_tx,
            )
            .map_err(|e| SessionError::Internal(e.to_string()))?,
        );

        let init_timeout = Duration::from_millis(self.config.init_timeout_ms);
        let init_params = InitializeParams {
            protocol_version: 1,
            client_capabilities: ClientCapabilities::default(),
            client_info: ClientInfo {
                name: "acp-helm".to_string(),
                version: env!("CARGO_PKG_VERSION").to_string(),
            },
        };
        if let Err(err) = transport
            .call("initialize", init_params, Some(init_timeout))
            .await
        {
            transport.shutdown(self.config.shutdown_grace_ms).await;
            return Err(SessionError::Internal(format!(
                "ACP initialize failed: {err}"
            )));
        }

        let acp_session_id = if let Some(existing_id) = req.load_session_id.clone() {
            let params = SessionLoadParams {
                session_id: existing_id.clone(),
                cwd: req.cwd.clone(),
                mcp_servers: Vec::new(),
            };
            if let Err(err) = transport
                .call("session/load", params, Some(init_timeout))
                .await
            {
                transport.shutdown(self.config.shutdown_grace_ms).await;
                return Err(SessionError::Internal(format!(
                    "ACP session/load failed: {err}"
                )));
            }
            existing_id
        } else {
            let params = SessionNewParams {
                cwd: req.cwd.clone(),
                mcp_servers: Vec::new(),
            };
            match transport
                .call("session/new", params, Some(init_timeout))
                .await
            {
                Ok(val) => match serde_json::from_value::<SessionNewResult>(val) {
                    Ok(res) => res.session_id,
                    Err(err) => {
                        transport.shutdown(self.config.shutdown_grace_ms).await;
                        return Err(SessionError::Internal(format!(
                            "invalid session/new result: {err}"
                        )));
                    }
                },
                Err(err) => {
                    transport.shutdown(self.config.shutdown_grace_ms).await;
                    return Err(SessionError::Internal(format!(
                        "ACP session/new failed: {err}"
                    )));
                }
            }
        };

        let notifier = match &self.token_resolver {
            Some(resolver) => Notifier::with_resolver(
                callbacks,
                self.config.retry.clone(),
                Arc::clone(resolver),
            ),
            None => Notifier::new(callbacks, self.config.retry.clone()),
        };

        let stall_ms = req
            .stall_timeout_ms
            .or_else(|| req.stall_timeout_secs.map(|s| s.saturating_mul(1_000)))
            .unwrap_or(self.config.default_stall_timeout_ms);
        let perm_ms = req
            .permission_timeout_secs
            .map(|s| s.saturating_mul(1_000))
            .unwrap_or(self.config.default_permission_timeout_ms);

        let settings = SessionSettings {
            permission_policy: req
                .permission_policy
                .unwrap_or(self.config.default_permission_policy),
            permission_timeout: Duration::from_millis(perm_ms.max(50)),
            stall_timeout: Duration::from_millis(stall_ms.max(50)),
            plan_debounce: Duration::from_millis(
                req.plan_debounce_ms
                    .unwrap_or(self.config.default_plan_debounce_ms),
            ),
            tool_failure_threshold: req
                .tool_failure_threshold
                .unwrap_or(self.config.default_tool_failure_threshold)
                .max(1),
            shutdown_grace_ms: self.config.shutdown_grace_ms,
        };

        let (dispatch_tx, mut dispatch_rx) = mpsc::channel::<BridgeEvent>(256);
        let dispatch_logger = Arc::clone(&logger);
        tokio::spawn(async move {
            while let Some(event) = dispatch_rx.recv().await {
                if let Ok(val) = serde_json::to_value(&event) {
                    let _ = dispatch_logger.append("bridge_event", val).await;
                }
                notifier.send(&event).await;
            }
        });

        let (cmd_tx, cmd_rx) = mpsc::channel::<ActorCommand>(128);
        let actor = SessionActor {
            id: id.clone(),
            name: normalized_name.clone(),
            acp_session_id,
            command: req.command,
            args: req.args,
            cwd: req.cwd,
            created_at: Utc::now(),
            status: SessionStatus::Idle,
            settings,
            transport,
            logger,
            dispatch_tx,
            cmd_tx: cmd_tx.clone(),
            active_prompt: None,
            latest_plan: Vec::new(),
            last_notified_plan: Vec::new(),
            plan_debounce_deadline: None,
            tools: HashMap::new(),
            consecutive_tool_failures: 0,
            total_tool_failures: 0,
            pending_permissions: HashMap::new(),
            recent_events: VecDeque::with_capacity(EVENT_RING_CAP),
            last_activity: Instant::now(),
            stall_alerted: false,
            elapsed_ms: 0,
            exit_code: None,
            signal: None,
            stopping: false,
        };

        let (snap_tx, snap_rx) = oneshot::channel();
        tokio::spawn(actor.run(transport_rx, cmd_rx));
        let _ = cmd_tx.send(ActorCommand::GetSnapshot(snap_tx)).await;
        let snapshot = snap_rx
            .await
            .map_err(|_| SessionError::Internal("session actor exited prematurely".to_string()))?;

        let handle = Arc::new(SessionHandle {
            name: normalized_name,
            cmd_tx,
            transcript_path: log_path,
        });
        self.sessions.write().await.insert(id, handle);
        Ok(snapshot)
    }

    pub async fn session_count(&self) -> usize {
        self.sessions.read().await.len()
    }

    pub async fn list_sessions(&self) -> Vec<SessionSnapshot> {
        let handles: Vec<Arc<SessionHandle>> = self.sessions.read().await.values().cloned().collect();
        let mut out = Vec::with_capacity(handles.len());
        for handle in handles {
            if let Ok(snap) = request_snapshot(&handle).await {
                out.push(snap);
            }
        }
        out.sort_by_key(|a| a.created_at);
        out
    }

    pub async fn get_session(&self, id: &str) -> Result<SessionSnapshot, SessionError> {
        let handle = self.get_handle(id).await?;
        request_snapshot(&handle).await
    }

    pub async fn get_logs(
        &self,
        id: &str,
        tail: usize,
        events_only: bool,
    ) -> Result<Vec<Value>, SessionError> {
        let handle = self.get_handle(id).await?;
        read_tail_lines(&handle.transcript_path, tail, events_only)
            .await
            .map_err(|e| SessionError::Internal(e.to_string()))
    }

    pub async fn get_logs_with_offset(
        &self,
        id: &str,
        tail: usize,
        offset: Option<u64>,
        events_only: bool,
    ) -> Result<(Vec<Value>, u64), SessionError> {
        let handle = self.get_handle(id).await?;
        match offset {
            Some(pos) => read_from_offset(&handle.transcript_path, pos, events_only).await,
            None => read_tail_with_offset(&handle.transcript_path, tail, events_only).await,
        }
        .map_err(|e| SessionError::Internal(e.to_string()))
    }

    pub async fn submit_prompt(
        &self,
        id: &str,
        text: String,
    ) -> Result<PromptAcceptedResponse, SessionError> {
        if text.trim().is_empty() {
            return Err(SessionError::BadRequest(
                "prompt text must not be empty".to_string(),
            ));
        }
        let handle = self.get_handle(id).await?;
        let (tx, rx) = oneshot::channel();
        handle
            .cmd_tx
            .send(ActorCommand::SubmitPrompt { text, reply: tx })
            .await
            .map_err(|_| SessionError::NotFound(id.to_string()))?;
        rx.await
            .map_err(|_| SessionError::Internal("session actor closed".to_string()))?
    }

    pub async fn cancel_session(&self, id: &str) -> Result<(), SessionError> {
        let handle = self.get_handle(id).await?;
        let (tx, rx) = oneshot::channel();
        handle
            .cmd_tx
            .send(ActorCommand::Cancel(tx))
            .await
            .map_err(|_| SessionError::NotFound(id.to_string()))?;
        rx.await
            .map_err(|_| SessionError::Internal("session actor closed".to_string()))?
    }

    pub async fn resolve_permission(
        &self,
        id: &str,
        request_id: &str,
        decision: PermissionDecision,
    ) -> Result<(), SessionError> {
        let handle = self.get_handle(id).await?;
        let (tx, rx) = oneshot::channel();
        handle
            .cmd_tx
            .send(ActorCommand::ResolvePermission {
                request_id: request_id.to_string(),
                decision,
                reply: tx,
            })
            .await
            .map_err(|_| SessionError::NotFound(id.to_string()))?;
        rx.await
            .map_err(|_| SessionError::Internal("session actor closed".to_string()))?
    }

    pub async fn stop_session(&self, selector: &str) -> Result<(), SessionError> {
        let resolved = self.resolve_session_id(selector).await?;
        let handle = self
            .sessions
            .write()
            .await
            .remove(&resolved)
            .ok_or_else(|| SessionError::NotFound(selector.to_string()))?;
        stop_handle(&handle).await;
        Ok(())
    }

    pub async fn shutdown_all(&self) {
        let handles: Vec<Arc<SessionHandle>> = self
            .sessions
            .write()
            .await
            .drain()
            .map(|(_, h)| h)
            .collect();
        for handle in handles {
            stop_handle(&handle).await;
        }
    }

    pub async fn resolve_session_id(&self, selector: &str) -> Result<String, SessionError> {
        let sessions = self.sessions.read().await;
        if sessions.contains_key(selector) {
            return Ok(selector.to_string());
        }
        if let Some((id, _)) = sessions
            .iter()
            .find(|(_, h)| h.name.as_deref() == Some(selector))
        {
            return Ok(id.clone());
        }
        let mut matches: Vec<String> = sessions
            .keys()
            .filter(|id| {
                id.starts_with(selector)
                    || id
                        .strip_prefix("ses_")
                        .is_some_and(|hex| hex.starts_with(selector))
            })
            .cloned()
            .collect();
        matches.sort();
        match matches.len() {
            0 => Err(SessionError::NotFound(selector.to_string())),
            1 => Ok(matches.remove(0)),
            _ => Err(SessionError::Conflict(format!(
                "ambiguous session selector '{selector}': matches {}",
                matches.join(", ")
            ))),
        }
    }

    async fn get_handle(&self, selector: &str) -> Result<Arc<SessionHandle>, SessionError> {
        let id = self.resolve_session_id(selector).await?;
        self.sessions
            .read()
            .await
            .get(&id)
            .cloned()
            .ok_or_else(|| SessionError::NotFound(selector.to_string()))
    }
}

async fn request_snapshot(handle: &SessionHandle) -> Result<SessionSnapshot, SessionError> {
    let (tx, rx) = oneshot::channel();
    handle
        .cmd_tx
        .send(ActorCommand::GetSnapshot(tx))
        .await
        .map_err(|_| SessionError::Internal("session actor stopped".to_string()))?;
    rx.await
        .map_err(|_| SessionError::Internal("session actor closed".to_string()))
}

async fn stop_handle(handle: &SessionHandle) {
    let (tx, rx) = oneshot::channel();
    if handle.cmd_tx.send(ActorCommand::Stop(tx)).await.is_ok() {
        let _ = rx.await;
    }
}

struct SessionActor {
    id: String,
    name: Option<String>,
    acp_session_id: String,
    command: String,
    args: Vec<String>,
    cwd: String,
    created_at: DateTime<Utc>,
    status: SessionStatus,
    settings: SessionSettings,
    transport: Arc<AcpTransport>,
    logger: Arc<RotatingNdjsonLogger>,
    dispatch_tx: mpsc::Sender<BridgeEvent>,
    cmd_tx: mpsc::Sender<ActorCommand>,
    active_prompt: Option<ActivePrompt>,
    latest_plan: Vec<PlanEntry>,
    last_notified_plan: Vec<PlanEntry>,
    plan_debounce_deadline: Option<Instant>,
    tools: HashMap<String, ToolRecord>,
    consecutive_tool_failures: u32,
    total_tool_failures: u64,
    pending_permissions: HashMap<String, PendingPermission>,
    recent_events: VecDeque<BridgeEvent>,
    last_activity: Instant,
    stall_alerted: bool,
    elapsed_ms: u64,
    exit_code: Option<i32>,
    signal: Option<i32>,
    stopping: bool,
}

impl SessionActor {
    async fn run(
        mut self,
        mut transport_rx: mpsc::Receiver<TransportEvent>,
        mut cmd_rx: mpsc::Receiver<ActorCommand>,
    ) {
        let min_ms = self
            .settings
            .stall_timeout
            .as_millis()
            .min(self.settings.permission_timeout.as_millis())
            .min(self.settings.plan_debounce.as_millis().max(100)) as u64;
        let tick_ms = (min_ms / 4).clamp(25, 1_000);
        let mut ticker = tokio::time::interval(Duration::from_millis(tick_ms));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                biased;
                Some(ev) = transport_rx.recv() => {
                    self.handle_transport_event(ev).await;
                }
                Some(cmd) = cmd_rx.recv() => {
                    if let ActorCommand::PromptFinished { prompt_id, result } = cmd {
                        while let Ok(ev) = transport_rx.try_recv() {
                            self.handle_transport_event(ev).await;
                        }
                        self.finish_prompt(prompt_id, result).await;
                    } else if self.handle_command(cmd).await {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    self.handle_tick().await;
                }
            }
        }
    }

    async fn handle_command(&mut self, cmd: ActorCommand) -> bool {
        match cmd {
            ActorCommand::GetSnapshot(reply) => {
                let _ = reply.send(self.snapshot());
                false
            }
            ActorCommand::SubmitPrompt { text, reply } => {
                let res = self.start_prompt(text).await;
                let _ = reply.send(res);
                false
            }
            ActorCommand::PromptFinished { prompt_id, result } => {
                self.finish_prompt(prompt_id, result).await;
                false
            }
            ActorCommand::Cancel(reply) => {
                let res = self.cancel_active().await;
                let _ = reply.send(res);
                false
            }
            ActorCommand::ResolvePermission {
                request_id,
                decision,
                reply,
            } => {
                let res = self.resolve_permission(&request_id, decision).await;
                let _ = reply.send(res);
                false
            }
            ActorCommand::Stop(reply) => {
                self.stopping = true;
                self.cancel_all_pending_permissions().await;
                if self.status == SessionStatus::Running
                    || self.status == SessionStatus::WaitingPermission
                {
                    let _ = self
                        .transport
                        .notify(
                            "session/cancel",
                            SessionCancelParams {
                                session_id: self.acp_session_id.clone(),
                            },
                        )
                        .await;
                }
                self.transport.shutdown(self.settings.shutdown_grace_ms).await;
                self.status = SessionStatus::Exited;
                let _ = reply.send(());
                true
            }
        }
    }

    async fn handle_transport_event(&mut self, ev: TransportEvent) {
        match ev {
            TransportEvent::Notification(notif) => {
                if notif.method == "session/update" {
                    let params_val = notif.params.unwrap_or(Value::Null);
                    let _ = self.logger.append("session_update", params_val.clone()).await;
                    if let Ok(params) = serde_json::from_value::<SessionUpdateParams>(params_val) {
                        self.handle_session_update(params.update).await;
                    }
                } else {
                    let _ = self
                        .logger
                        .append(
                            "notification",
                            json!({ "method": notif.method, "params": notif.params }),
                        )
                        .await;
                }
            }
            TransportEvent::ServerRequest(req) => {
                if req.method == "session/request_permission" {
                    let params_val = req.params.unwrap_or(Value::Null);
                    let _ = self
                        .logger
                        .append("request_permission", params_val.clone())
                        .await;
                    match serde_json::from_value::<RequestPermissionParams>(params_val) {
                        Ok(params) => {
                            self.handle_permission_request(req.id, params).await;
                        }
                        Err(err) => {
                            let _ = self
                                .transport
                                .respond_err(req.id, -32602, format!("invalid params: {err}"))
                                .await;
                        }
                    }
                }
            }
            TransportEvent::Exited {
                exit_code,
                signal,
                stderr_tail,
            } => {
                if self.stopping || self.status == SessionStatus::Exited {
                    return;
                }
                self.exit_code = exit_code;
                self.signal = signal;
                self.status = SessionStatus::Exited;
                self.pending_permissions.clear();
                self.plan_debounce_deadline = None;

                if let Some(prompt) = self.active_prompt.take() {
                    let duration_ms = prompt.started_at.elapsed().as_millis() as u64;
                    self.elapsed_ms = self.elapsed_ms.saturating_add(duration_ms);
                    let reason = match (exit_code, signal) {
                        (Some(code), _) => format!("agent exited with code {code}"),
                        (None, Some(sig)) => format!("agent terminated by signal {sig}"),
                        (None, None) => "agent exited unexpectedly".to_string(),
                    };
                    self.emit_event(
                        EventType::PromptFinished,
                        format!("prompt {} failed: {reason}", prompt.prompt_id),
                        EventPayload::PromptFinished {
                            prompt_id: prompt.prompt_id,
                            outcome: PromptOutcome::Failed,
                            stop_reason: Some(reason),
                            duration_ms,
                            tool_stats: prompt.tool_stats,
                            final_message_summary: truncate_utf8(
                                prompt.message_buf.trim(),
                                FINAL_MESSAGE_MAX_CHARS,
                            ),
                            transcript_path: self.logger.path().display().to_string(),
                        },
                    )
                    .await;
                }

                let summary = match (exit_code, signal) {
                    (Some(code), _) => format!("agent exited unexpectedly (code={code})"),
                    (None, Some(sig)) => format!("agent terminated unexpectedly (signal={sig})"),
                    (None, None) => "agent exited unexpectedly".to_string(),
                };
                self.emit_event(
                    EventType::AgentExited,
                    summary,
                    EventPayload::AgentExited {
                        exit_code,
                        signal,
                        stderr_tail,
                        transcript_path: self.logger.path().display().to_string(),
                    },
                )
                .await;
            }
        }
    }

    async fn handle_session_update(&mut self, update: Value) {
        self.last_activity = Instant::now();
        self.stall_alerted = false;

        match parse_session_update(&update) {
            ParsedUpdate::AgentMessageChunk { text } => {
                if let Some(prompt) = self.active_prompt.as_mut() {
                    prompt.message_buf.push_str(&text);
                }
            }
            ParsedUpdate::AgentThoughtChunk { .. } => {}
            ParsedUpdate::Plan { entries } => {
                self.latest_plan = entries;
                if self.latest_plan != self.last_notified_plan {
                    self.plan_debounce_deadline =
                        Some(Instant::now() + self.settings.plan_debounce);
                } else {
                    self.plan_debounce_deadline = None;
                }
            }
            ParsedUpdate::ToolCall {
                tool_call_id,
                title,
                kind,
                status,
                error,
            } => {
                let status_str = status.unwrap_or_else(|| "pending".to_string());
                let entry = self
                    .tools
                    .entry(tool_call_id.clone())
                    .or_insert_with(|| ToolRecord {
                        title: title.clone(),
                        kind: kind.clone(),
                        status: status_str.clone(),
                        error: error.clone(),
                        counted_succeeded: false,
                        counted_failed: false,
                    });
                if title.is_some() {
                    entry.title = title;
                }
                if kind.is_some() {
                    entry.kind = kind;
                }
                entry.status = status_str.clone();
                if error.is_some() {
                    entry.error = error;
                }
                if let Some(prompt) = self.active_prompt.as_mut() {
                    prompt.tool_stats.total = prompt.tool_stats.total.saturating_add(1);
                }
                self.evaluate_tool_transition(&tool_call_id).await;
            }
            ParsedUpdate::ToolCallUpdate {
                tool_call_id,
                title,
                kind,
                status,
                error,
            } => {
                let entry = self
                    .tools
                    .entry(tool_call_id.clone())
                    .or_insert_with(|| ToolRecord {
                        title: title.clone(),
                        kind: kind.clone(),
                        status: "in_progress".to_string(),
                        error: error.clone(),
                        counted_succeeded: false,
                        counted_failed: false,
                    });
                if title.is_some() {
                    entry.title = title;
                }
                if kind.is_some() {
                    entry.kind = kind;
                }
                if let Some(st) = status {
                    entry.status = st;
                }
                if error.is_some() {
                    entry.error = error;
                }
                self.evaluate_tool_transition(&tool_call_id).await;
            }
            ParsedUpdate::Other { kind } => {
                debug!(session = %self.id, update_kind = %kind, "ignored unhandled session update");
            }
        }
    }

    async fn evaluate_tool_transition(&mut self, tool_call_id: &str) {
        let Some(record) = self.tools.get_mut(tool_call_id) else {
            return;
        };
        let status_lower = record.status.to_ascii_lowercase();
        let is_failed = status_lower == "failed" || status_lower == "error";
        let is_completed = status_lower == "completed" || status_lower == "succeeded";

        if is_failed && !record.counted_failed {
            record.counted_failed = true;
            let title = record.title.clone();
            let kind = record.kind.clone();
            let err_summary = truncate_utf8(
                record.error.as_deref().unwrap_or("tool execution failed"),
                ERROR_SUMMARY_MAX_CHARS,
            );
            if let Some(prompt) = self.active_prompt.as_mut() {
                prompt.tool_stats.failed = prompt.tool_stats.failed.saturating_add(1);
            }
            self.consecutive_tool_failures = self.consecutive_tool_failures.saturating_add(1);
            self.total_tool_failures = self.total_tool_failures.saturating_add(1);

            if self.consecutive_tool_failures >= self.settings.tool_failure_threshold {
                let label = title.as_deref().unwrap_or(tool_call_id);
                let summary = format!(
                    "tool '{label}' failed ({}): {err_summary}",
                    self.consecutive_tool_failures
                );
                self.emit_event(
                    EventType::ToolFailed,
                    summary,
                    EventPayload::ToolFailed {
                        tool_call_id: tool_call_id.to_string(),
                        title,
                        kind,
                        error_summary: err_summary,
                        consecutive_failures: self.consecutive_tool_failures,
                        total_failures: self.total_tool_failures,
                    },
                )
                .await;
            }
        } else if is_completed && !record.counted_succeeded {
            record.counted_succeeded = true;
            if let Some(prompt) = self.active_prompt.as_mut() {
                prompt.tool_stats.succeeded = prompt.tool_stats.succeeded.saturating_add(1);
            }
            self.consecutive_tool_failures = 0;
        }
    }

    async fn handle_permission_request(
        &mut self,
        rpc_id: crate::acp::JsonRpcId,
        params: RequestPermissionParams,
    ) {
        match self.settings.permission_policy {
            PermissionPolicy::AutoApprove => {
                let outcome = pick_permission_option(&params.options, &["allow_once", "allow_always"])
                    .or_else(|| params.options.first().map(|o| o.option_id.clone()))
                    .map(|option_id| PermissionOutcome::Selected { option_id })
                    .unwrap_or(PermissionOutcome::Cancelled);
                let _ = self
                    .transport
                    .respond_ok(rpc_id, PermissionResponseResult { outcome })
                    .await;
            }
            PermissionPolicy::AutoDeny => {
                let outcome =
                    pick_permission_option(&params.options, &["reject_once", "reject_always"])
                        .map(|option_id| PermissionOutcome::Selected { option_id })
                        .unwrap_or(PermissionOutcome::Cancelled);
                let _ = self
                    .transport
                    .respond_ok(rpc_id, PermissionResponseResult { outcome })
                    .await;
            }
            PermissionPolicy::Ask => {
                let request_id = format!("perm_{}", Uuid::new_v4().simple());
                let tool_call_id = params.tool_call.as_ref().and_then(|t| t.tool_call_id.clone());
                let tool_title = params.tool_call.as_ref().and_then(|t| t.title.clone());
                let tool_kind = params.tool_call.as_ref().and_then(|t| t.kind.clone());
                let option_names: Vec<String> = params
                    .options
                    .iter()
                    .map(|o| format!("{}:{}", o.option_id, o.name))
                    .collect();

                let snapshot = PendingPermissionSnapshot {
                    request_id: request_id.clone(),
                    tool_call_id: tool_call_id.clone(),
                    tool_title: tool_title.clone(),
                    tool_kind: tool_kind.clone(),
                    options: params.options.clone(),
                    requested_at: Utc::now(),
                };
                self.pending_permissions.insert(
                    request_id.clone(),
                    PendingPermission {
                        rpc_id,
                        snapshot,
                        deadline: Instant::now() + self.settings.permission_timeout,
                    },
                );
                self.status = SessionStatus::WaitingPermission;
                self.stall_alerted = false;

                let title_display = tool_title
                    .as_deref()
                    .or(tool_call_id.as_deref())
                    .unwrap_or("action");
                let summary = format!(
                    "permission requested ({request_id}) for '{title_display}' options=[{}]",
                    option_names.join(", ")
                );
                self.emit_event(
                    EventType::PermissionRequested,
                    summary,
                    EventPayload::PermissionRequested {
                        request_id,
                        tool_call_id,
                        tool_title,
                        tool_kind,
                        options: params.options,
                    },
                )
                .await;
            }
        }
    }

    async fn resolve_permission(
        &mut self,
        request_id: &str,
        decision: PermissionDecision,
    ) -> Result<(), SessionError> {
        let Some(pending) = self.pending_permissions.get(request_id) else {
            return Err(SessionError::PermissionNotFound(request_id.to_string()));
        };
        let outcome = match decision {
            PermissionDecision::Select { option_id } => {
                if !pending
                    .snapshot
                    .options
                    .iter()
                    .any(|o| o.option_id == option_id)
                {
                    return Err(SessionError::BadRequest(format!(
                        "unknown option_id '{option_id}' for permission '{request_id}'"
                    )));
                }
                PermissionOutcome::Selected { option_id }
            }
            PermissionDecision::Cancel => PermissionOutcome::Cancelled,
        };

        let pending = self
            .pending_permissions
            .remove(request_id)
            .ok_or_else(|| SessionError::PermissionNotFound(request_id.to_string()))?;
        self.transport
            .respond_ok(pending.rpc_id, PermissionResponseResult { outcome })
            .await
            .map_err(|e| SessionError::Internal(e.to_string()))?;

        if self.pending_permissions.is_empty() && self.status == SessionStatus::WaitingPermission {
            self.status = if self.active_prompt.is_some() {
                SessionStatus::Running
            } else {
                SessionStatus::Idle
            };
            self.last_activity = Instant::now();
            self.stall_alerted = false;
        }
        Ok(())
    }

    async fn cancel_all_pending_permissions(&mut self) {
        let drained: Vec<PendingPermission> = self
            .pending_permissions
            .drain()
            .map(|(_, v)| v)
            .collect();
        for pending in drained {
            let _ = self
                .transport
                .respond_ok(
                    pending.rpc_id,
                    PermissionResponseResult {
                        outcome: PermissionOutcome::Cancelled,
                    },
                )
                .await;
        }
    }

    async fn start_prompt(&mut self, text: String) -> Result<PromptAcceptedResponse, SessionError> {
        if self.status == SessionStatus::Exited {
            return Err(SessionError::Conflict("session has already exited".to_string()));
        }
        if self.status != SessionStatus::Idle {
            return Err(SessionError::Conflict(format!(
                "session is busy (status={})",
                self.status.as_str()
            )));
        }

        let prompt_id = format!("prm_{}", Uuid::new_v4().simple());
        self.tools.clear();
        self.consecutive_tool_failures = 0;
        self.active_prompt = Some(ActivePrompt {
            prompt_id: prompt_id.clone(),
            started_at: Instant::now(),
            message_buf: String::new(),
            tool_stats: ToolStats::default(),
        });
        self.status = SessionStatus::Running;
        self.last_activity = Instant::now();
        self.stall_alerted = false;

        let transport = Arc::clone(&self.transport);
        let acp_session_id = self.acp_session_id.clone();
        let cmd_tx = self.cmd_tx.clone();
        let task_prompt_id = prompt_id.clone();
        let _ = self
            .logger
            .append(
                "prompt_submitted",
                json!({ "prompt_id": prompt_id, "text": text }),
            )
            .await;

        tokio::spawn(async move {
            let params = SessionPromptParams {
                session_id: acp_session_id,
                prompt: vec![PromptContent::Text { text }],
            };
            let result = match transport.call("session/prompt", params, None).await {
                Ok(val) => Ok(serde_json::from_value::<SessionPromptResult>(val).unwrap_or_default()),
                Err(err) => Err(err.to_string()),
            };
            let _ = cmd_tx
                .send(ActorCommand::PromptFinished {
                    prompt_id: task_prompt_id,
                    result,
                })
                .await;
        });

        Ok(PromptAcceptedResponse {
            session_id: self.id.clone(),
            prompt_id,
            status: self.status,
        })
    }

    async fn finish_prompt(
        &mut self,
        prompt_id: String,
        result: Result<SessionPromptResult, String>,
    ) {
        self.flush_plan_if_changed().await;

        let Some(prompt) = self.active_prompt.take() else {
            return;
        };
        if prompt.prompt_id != prompt_id {
            self.active_prompt = Some(prompt);
            return;
        }
        let duration_ms = prompt.started_at.elapsed().as_millis() as u64;
        self.elapsed_ms = self.elapsed_ms.saturating_add(duration_ms);
        self.stall_alerted = false;

        if self.status != SessionStatus::Exited {
            self.status = SessionStatus::Idle;
        }

        let (outcome, stop_reason) = match result {
            Ok(res) => {
                let reason = res.stop_reason;
                let out = if reason.as_deref() == Some("cancelled") {
                    PromptOutcome::Cancelled
                } else {
                    PromptOutcome::Completed
                };
                (out, reason)
            }
            Err(err) => (PromptOutcome::Failed, Some(err)),
        };

        let summary = format!(
            "prompt {} {} ({}ms, tools: {}/{} ok, {} failed)",
            prompt.prompt_id,
            outcome.as_str(),
            duration_ms,
            prompt.tool_stats.succeeded,
            prompt.tool_stats.total,
            prompt.tool_stats.failed
        );
        self.emit_event(
            EventType::PromptFinished,
            summary,
            EventPayload::PromptFinished {
                prompt_id: prompt.prompt_id,
                outcome,
                stop_reason,
                duration_ms,
                tool_stats: prompt.tool_stats,
                final_message_summary: truncate_utf8(
                    prompt.message_buf.trim(),
                    FINAL_MESSAGE_MAX_CHARS,
                ),
                transcript_path: self.logger.path().display().to_string(),
            },
        )
        .await;
    }

    async fn cancel_active(&mut self) -> Result<(), SessionError> {
        if self.status == SessionStatus::Exited {
            return Err(SessionError::Conflict("session has already exited".to_string()));
        }
        self.cancel_all_pending_permissions().await;
        if self.active_prompt.is_some() {
            self.status = SessionStatus::Running;
        }
        self.transport
            .notify(
                "session/cancel",
                SessionCancelParams {
                    session_id: self.acp_session_id.clone(),
                },
            )
            .await
            .map_err(|e| SessionError::Internal(e.to_string()))
    }

    async fn handle_tick(&mut self) {
        let now = Instant::now();

        if let Some(deadline) = self.plan_debounce_deadline
            && now >= deadline
        {
            self.flush_plan_if_changed().await;
        }

        let expired_perms: Vec<String> = self
            .pending_permissions
            .iter()
            .filter(|(_, p)| now >= p.deadline)
            .map(|(k, _)| k.clone())
            .collect();
        for req_id in expired_perms {
            warn!(session = %self.id, request_id = %req_id, "permission request timed out; auto-cancelling");
            let _ = self
                .resolve_permission(&req_id, PermissionDecision::Cancel)
                .await;
        }

        if self.status == SessionStatus::Running
            && !self.stall_alerted
            && self.last_activity.elapsed() >= self.settings.stall_timeout
        {
            self.stall_alerted = true;
            let idle_ms = self.last_activity.elapsed().as_millis() as u64;
            let active_tools: Vec<String> = self
                .tools
                .iter()
                .filter(|(_, t)| !is_terminal_tool_status(&t.status))
                .map(|(id, t)| t.title.clone().unwrap_or_else(|| id.clone()))
                .collect();
            let prompt_id = self.active_prompt.as_ref().map(|p| p.prompt_id.clone());
            self.emit_event(
                EventType::Stalled,
                format!("no session/update for {idle_ms}ms"),
                EventPayload::Stalled {
                    prompt_id,
                    idle_ms,
                    active_tools,
                },
            )
            .await;
        }
    }

    async fn flush_plan_if_changed(&mut self) {
        self.plan_debounce_deadline = None;
        if self.latest_plan == self.last_notified_plan {
            return;
        }
        self.last_notified_plan = self.latest_plan.clone();
        let total_count = self.latest_plan.len();
        let completed_count = self
            .latest_plan
            .iter()
            .filter(|e| e.status.eq_ignore_ascii_case("completed"))
            .count();
        self.emit_event(
            EventType::PlanUpdated,
            format!("plan updated ({completed_count}/{total_count} completed)"),
            EventPayload::PlanUpdated {
                entries: self.latest_plan.clone(),
                completed_count,
                total_count,
            },
        )
        .await;
    }

    async fn emit_event(
        &mut self,
        event_type: EventType,
        summary: String,
        payload: EventPayload,
    ) {
        let event = BridgeEvent::new(event_type, self.id.clone(), summary, payload);
        if self.recent_events.len() >= EVENT_RING_CAP {
            self.recent_events.pop_front();
        }
        self.recent_events.push_back(event.clone());
        let _ = self.dispatch_tx.send(event).await;
    }

    fn snapshot(&self) -> SessionSnapshot {
        let active_tools = self
            .tools
            .iter()
            .filter(|(_, t)| !is_terminal_tool_status(&t.status))
            .map(|(id, t)| ToolCallSnapshot {
                tool_call_id: id.clone(),
                title: t.title.clone(),
                kind: t.kind.clone(),
                status: t.status.clone(),
                error: t.error.clone(),
            })
            .collect();
        let pending_permissions = self
            .pending_permissions
            .values()
            .map(|p| p.snapshot.clone())
            .collect();
        let live_elapsed = self
            .active_prompt
            .as_ref()
            .map(|p| p.started_at.elapsed().as_millis() as u64)
            .unwrap_or(0);

        SessionSnapshot {
            id: self.id.clone(),
            name: self.name.clone(),
            acp_session_id: self.acp_session_id.clone(),
            command: self.command.clone(),
            args: self.args.clone(),
            cwd: self.cwd.clone(),
            status: self.status,
            permission_policy: self.settings.permission_policy,
            active_prompt_id: self.active_prompt.as_ref().map(|p| p.prompt_id.clone()),
            plan: self.latest_plan.clone(),
            active_tools,
            pending_permissions,
            recent_events: self.recent_events.iter().cloned().collect(),
            elapsed_ms: self.elapsed_ms.saturating_add(live_elapsed),
            exit_code: self.exit_code,
            signal: self.signal,
            transcript_path: self.logger.path().display().to_string(),
            created_at: self.created_at,
        }
    }
}

fn pick_permission_option(options: &[PermissionOption], preferred_kinds: &[&str]) -> Option<String> {
    for kind in preferred_kinds {
        if let Some(opt) = options.iter().find(|o| o.kind == *kind) {
            return Some(opt.option_id.clone());
        }
    }
    None
}

fn is_terminal_tool_status(status: &str) -> bool {
    matches!(
        status.to_ascii_lowercase().as_str(),
        "completed" | "succeeded" | "failed" | "error" | "cancelled"
    )
}
