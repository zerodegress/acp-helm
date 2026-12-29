use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{Mutex, Notify, mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::acp::{
    IncomingMessage, JsonRpcError, JsonRpcId, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse,
    parse_incoming,
};
use crate::logging::RotatingNdjsonLogger;

const STDERR_TAIL_CAP: usize = 50;

#[derive(Debug)]
pub enum TransportEvent {
    Notification(JsonRpcNotification),
    ServerRequest(JsonRpcRequest),
    Exited {
        exit_code: Option<i32>,
        signal: Option<i32>,
        stderr_tail: Vec<String>,
    },
}

type PendingMap = Arc<Mutex<HashMap<JsonRpcId, oneshot::Sender<Result<Value, JsonRpcError>>>>>;

pub struct AcpTransport {
    pgid: Option<u32>,
    next_id: AtomicI64,
    stdin_tx: Mutex<Option<mpsc::Sender<String>>>,
    pending: PendingMap,
    exited: Arc<Notify>,
    exit_flag: Arc<tokio::sync::RwLock<bool>>,
    exit_task: Mutex<Option<JoinHandle<()>>>,
}

impl AcpTransport {
    /// Spawns an ACP stdio child in its own process group and starts IO tasks.
    pub fn spawn(
        command: &str,
        args: &[String],
        cwd: &Path,
        extra_env: &HashMap<String, String>,
        logger: Arc<RotatingNdjsonLogger>,
        event_tx: mpsc::Sender<TransportEvent>,
    ) -> Result<Self> {
        let mut cmd = Command::new(command);
        cmd.args(args)
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        #[cfg(unix)]
        cmd.process_group(0);

        let mut child = cmd
            .spawn()
            .with_context(|| format!("failed to spawn ACP command '{command}'"))?;
        let pgid = child.id();

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("failed to open child stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("failed to open child stdout"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| anyhow!("failed to open child stderr"))?;

        let (stdin_tx, mut stdin_rx) = mpsc::channel::<String>(256);
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let stderr_tail = Arc::new(Mutex::new(VecDeque::<String>::with_capacity(STDERR_TAIL_CAP)));
        let exited = Arc::new(Notify::new());
        let exit_flag = Arc::new(tokio::sync::RwLock::new(false));

        tokio::spawn(async move {
            let mut writer = stdin;
            while let Some(line) = stdin_rx.recv().await {
                if let Err(err) = writer.write_all(line.as_bytes()).await {
                    debug!(error = %err, "stdin write failed");
                    break;
                }
                if let Err(err) = writer.write_all(b"\n").await {
                    debug!(error = %err, "stdin newline write failed");
                    break;
                }
                if let Err(err) = writer.flush().await {
                    debug!(error = %err, "stdin flush failed");
                    break;
                }
            }
        });

        let stdout_pending = Arc::clone(&pending);
        let stdout_events = event_tx.clone();
        let stdout_stdin = stdin_tx.clone();
        let stdout_logger = Arc::clone(&logger);
        let stdout_handle = tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if line.trim().is_empty() {
                    continue;
                }
                match parse_incoming(&line) {
                    Ok(IncomingMessage::Response(resp)) => {
                        if let Some(tx) = stdout_pending.lock().await.remove(&resp.id) {
                            let res = match resp.error {
                                Some(err) => Err(err),
                                None => Ok(resp.result.unwrap_or(Value::Null)),
                            };
                            let _ = tx.send(res);
                        }
                    }
                    Ok(IncomingMessage::Notification(notif)) => {
                        if stdout_events
                            .send(TransportEvent::Notification(notif))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Ok(IncomingMessage::Request(req)) => {
                        if req.method == "session/request_permission" {
                            if stdout_events
                                .send(TransportEvent::ServerRequest(req))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        } else {
                            let err_resp = JsonRpcResponse {
                                jsonrpc: "2.0".to_string(),
                                id: req.id,
                                result: None,
                                error: Some(JsonRpcError {
                                    code: -32601,
                                    message: format!("method not supported: {}", req.method),
                                    data: None,
                                }),
                            };
                            if let Ok(raw) = serde_json::to_string(&err_resp) {
                                let _ = stdout_stdin.send(raw).await;
                            }
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, "ignoring malformed JSON-RPC line from agent");
                        let _ = stdout_logger
                            .append("protocol_error", json!({ "error": err.to_string(), "line": line }))
                            .await;
                    }
                }
            }
        });

        let stderr_buf = Arc::clone(&stderr_tail);
        let stderr_logger = Arc::clone(&logger);
        let stderr_handle = tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                {
                    let mut guard = stderr_buf.lock().await;
                    if guard.len() >= STDERR_TAIL_CAP {
                        guard.pop_front();
                    }
                    guard.push_back(line.clone());
                }
                let _ = stderr_logger.append("stderr", json!({ "line": line })).await;
            }
        });

        let exit_pending = Arc::clone(&pending);
        let exit_stderr = Arc::clone(&stderr_tail);
        let exit_notify = Arc::clone(&exited);
        let exit_flag_clone = Arc::clone(&exit_flag);
        let exit_task = tokio::spawn(async move {
            let status = child.wait().await;
            let _ = tokio::time::timeout(Duration::from_millis(500), stdout_handle).await;
            let _ = tokio::time::timeout(Duration::from_millis(500), stderr_handle).await;

            #[cfg(unix)]
            if let Some(id) = pgid {
                send_pgid_signal(id, nix::sys::signal::Signal::SIGKILL);
            }

            let (exit_code, signal) = match status {
                Ok(st) => {
                    #[cfg(unix)]
                    let sig = std::os::unix::process::ExitStatusExt::signal(&st);
                    #[cfg(not(unix))]
                    let sig = None;
                    (st.code(), sig)
                }
                Err(_) => (None, None),
            };

            let err_msg = match (exit_code, signal) {
                (Some(code), _) => format!("agent exited with code {code}"),
                (None, Some(sig)) => format!("agent terminated by signal {sig}"),
                (None, None) => "agent exited".to_string(),
            };
            let mut map = exit_pending.lock().await;
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(JsonRpcError {
                    code: -32000,
                    message: err_msg.clone(),
                    data: None,
                }));
            }
            drop(map);

            let tail: Vec<String> = exit_stderr.lock().await.iter().cloned().collect();
            *exit_flag_clone.write().await = true;
            exit_notify.notify_waiters();
            let _ = event_tx
                .send(TransportEvent::Exited {
                    exit_code,
                    signal,
                    stderr_tail: tail,
                })
                .await;
        });

        Ok(Self {
            pgid,
            next_id: AtomicI64::new(1),
            stdin_tx: Mutex::new(Some(stdin_tx)),
            pending,
            exited,
            exit_flag,
            exit_task: Mutex::new(Some(exit_task)),
        })
    }

    pub async fn call<P: Serialize>(
        &self,
        method: &str,
        params: P,
        timeout: Option<Duration>,
    ) -> Result<Value> {
        let id = JsonRpcId::Number(self.next_id.fetch_add(1, Ordering::Relaxed));
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id.clone(), tx);

        let req = JsonRpcRequest {
            jsonrpc: "2.0".to_string(),
            id: id.clone(),
            method: method.to_string(),
            params: Some(serde_json::to_value(params)?),
        };
        let raw = serde_json::to_string(&req)?;

        if let Err(err) = self.send_raw(raw).await {
            self.pending.lock().await.remove(&id);
            return Err(err);
        }

        let recv_res = match timeout {
            Some(dur) => match tokio::time::timeout(dur, rx).await {
                Ok(res) => res,
                Err(_) => {
                    self.pending.lock().await.remove(&id);
                    return Err(anyhow!("RPC call '{method}' timed out after {dur:?}"));
                }
            },
            None => rx.await,
        };

        match recv_res {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(err)) => Err(anyhow!("RPC error ({}): {}", err.code, err.message)),
            Err(_) => Err(anyhow!("RPC call '{method}' aborted: channel closed")),
        }
    }

    pub async fn notify<P: Serialize>(&self, method: &str, params: P) -> Result<()> {
        let notif = JsonRpcNotification {
            jsonrpc: "2.0".to_string(),
            method: method.to_string(),
            params: Some(serde_json::to_value(params)?),
        };
        let raw = serde_json::to_string(&notif)?;
        self.send_raw(raw).await
    }

    pub async fn respond_ok<R: Serialize>(&self, id: JsonRpcId, result: R) -> Result<()> {
        let resp = JsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            id,
            result: Some(serde_json::to_value(result)?),
            error: None,
        };
        let raw = serde_json::to_string(&resp)?;
        self.send_raw(raw).await
    }

    pub async fn respond_err(&self, id: JsonRpcId, code: i64, message: String) -> Result<()> {
        let resp = JsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message,
                data: None,
            }),
        };
        let raw = serde_json::to_string(&resp)?;
        self.send_raw(raw).await
    }

    /// Gracefully shuts down the child process group and waits for full reaping.
    pub async fn shutdown(&self, grace_ms: u64) {
        self.stdin_tx.lock().await.take();

        if !*self.exit_flag.read().await {
            #[cfg(unix)]
            if let Some(id) = self.pgid {
                send_pgid_signal(id, nix::sys::signal::Signal::SIGTERM);
            }

            let wait = tokio::time::timeout(
                Duration::from_millis(grace_ms),
                self.wait_for_exit_flag(),
            )
            .await;

            if wait.is_err() {
                #[cfg(unix)]
                if let Some(id) = self.pgid {
                    send_pgid_signal(id, nix::sys::signal::Signal::SIGKILL);
                }
                let _ = tokio::time::timeout(
                    Duration::from_millis(1_000),
                    self.wait_for_exit_flag(),
                )
                .await;
            }
        }

        if let Some(handle) = self.exit_task.lock().await.take() {
            let _ = tokio::time::timeout(Duration::from_millis(1_500), handle).await;
        }
    }

    async fn wait_for_exit_flag(&self) {
        loop {
            let notified = self.exited.notified();
            if *self.exit_flag.read().await {
                return;
            }
            notified.await;
        }
    }

    async fn send_raw(&self, line: String) -> Result<()> {
        let guard = self.stdin_tx.lock().await;
        let tx = guard
            .as_ref()
            .ok_or_else(|| anyhow!("transport stdin is closed"))?;
        tx.send(line)
            .await
            .map_err(|_| anyhow!("transport stdin writer has stopped"))
    }
}

#[cfg(unix)]
fn send_pgid_signal(pgid: u32, signal: nix::sys::signal::Signal) {
    if let Ok(raw) = i32::try_from(pgid) {
        let _ = nix::sys::signal::killpg(nix::unistd::Pid::from_raw(raw), signal);
    }
}
