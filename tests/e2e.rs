mod common;

use std::collections::{BTreeMap, HashMap};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use acp_helm::config::{
    CallbackConfig, PermissionPolicy, RetryConfig, SecretToken, ServerConfig,
    validate_loopback_addr,
};
use acp_helm::events::{BridgeEvent, EventPayload, EventType};
use acp_helm::logging::RotatingNdjsonLogger;
use acp_helm::notifier::Notifier;
use acp_helm::server::{BoundEndpoint, build_router, serve_tcp};
use acp_helm::session::{
    CreateSessionRequest, PromptAcceptedResponse, PromptRequest, ResolvePermissionRequest,
    SessionManager, SessionSnapshot, SessionStatus,
};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, oneshot};

#[derive(Debug, Clone)]
struct ReceivedCallback {
    path: String,
    headers: HashMap<String, String>,
    body: Value,
}

#[derive(Clone)]
struct CallbackRecorder {
    events: Arc<Mutex<Vec<ReceivedCallback>>>,
    fail_first: Arc<AtomicU32>,
    attempts: Arc<AtomicU32>,
    url: String,
}

#[derive(Clone)]
struct RecorderState {
    events: Arc<Mutex<Vec<ReceivedCallback>>>,
    fail: Arc<AtomicU32>,
    attempts: Arc<AtomicU32>,
}

async fn start_callback_server(fail_first: u32) -> CallbackRecorder {
    let events = Arc::new(Mutex::new(Vec::new()));
    let fail_counter = Arc::new(AtomicU32::new(fail_first));
    let attempts = Arc::new(AtomicU32::new(0));

    let state = RecorderState {
        events: Arc::clone(&events),
        fail: Arc::clone(&fail_counter),
        attempts: Arc::clone(&attempts),
    };

    async fn handler(
        State(st): State<RecorderState>,
        path: axum::extract::OriginalUri,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> StatusCode {
        st.attempts.fetch_add(1, Ordering::SeqCst);
        let mut hdrs = HashMap::new();
        for (k, v) in &headers {
            if let Ok(s) = v.to_str() {
                hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_string());
            }
        }
        st.events.lock().await.push(ReceivedCallback {
            path: path.path().to_string(),
            headers: hdrs,
            body,
        });
        let remaining = st.fail.load(Ordering::SeqCst);
        if remaining > 0 {
            st.fail.fetch_sub(1, Ordering::SeqCst);
            return StatusCode::SERVICE_UNAVAILABLE;
        }
        StatusCode::OK
    }

    let app = Router::new()
        .route("/webhook", post(handler))
        .route("/custom-hook", post(handler))
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    CallbackRecorder {
        events,
        fail_first: fail_counter,
        attempts,
        url: format!("http://{addr}"),
    }
}

async fn start_bridge_server(
    cfg: ServerConfig,
) -> (String, Arc<SessionManager>, oneshot::Sender<()>) {
    let manager = Arc::new(SessionManager::new(cfg.clone()));
    let router = build_router(Arc::clone(&manager));
    let (ready_tx, ready_rx) = oneshot::channel();
    let (stop_tx, stop_rx) = oneshot::channel();
    let bind = cfg.bind.clone();
    tokio::spawn(async move {
        let _ = serve_tcp(router, &bind, ready_tx, async {
            let _ = stop_rx.await;
        })
        .await;
    });
    let endpoint = match ready_rx.await.unwrap() {
        BoundEndpoint::Tcp(addr) => format!("http://{addr}"),
        BoundEndpoint::Unix(p) => panic!("unexpected unix endpoint: {}", p.display()),
    };
    (endpoint, manager, stop_tx)
}

fn mock_server_cmd(scenario: &str) -> (String, Vec<String>, HashMap<String, String>) {
    let exe = std::env::current_exe().unwrap().display().to_string();
    let mut env = HashMap::new();
    env.insert("ACP_TEST_MOCK_SERVER".to_string(), "1".to_string());
    (
        exe,
        vec!["--scenario".to_string(), scenario.to_string()],
        env,
    )
}

async fn wait_for_event(recorder: &CallbackRecorder, event_type: &str, timeout: Duration) -> Value {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        {
            let guard = recorder.events.lock().await;
            if let Some(found) = guard
                .iter()
                .find(|e| e.body.get("event_type").and_then(Value::as_str) == Some(event_type))
            {
                return found.body.clone();
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for event '{event_type}'"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn is_pid_alive(pid: u32) -> bool {
    let status_path = format!("/proc/{pid}/status");
    let Ok(content) = std::fs::read_to_string(status_path) else {
        return false;
    };
    !content.lines().any(|l| l.starts_with("State:") && l.contains("Z"))
}

async fn test_loopback_validation_and_log_rotation() {
    assert!(validate_loopback_addr("127.0.0.1:0").is_ok());
    assert!(validate_loopback_addr("[::1]:8080").is_ok());
    assert!(validate_loopback_addr("0.0.0.0:8080").is_err());
    assert!(validate_loopback_addr("[::]:8080").is_err());
    assert!(validate_loopback_addr("192.168.1.10:8080").is_err());

    let tmp = tempfile::tempdir().unwrap();
    let log_path = tmp.path().join("rotate.ndjson");
    let logger = RotatingNdjsonLogger::open(log_path.clone(), 1024, 2).await.unwrap();
    for i in 0..25 {
        logger
            .append("session_update", json!({ "idx": i, "pad": "x".repeat(80) }))
            .await
            .unwrap();
    }
    assert!(log_path.exists());
    let rotated_1 = tmp.path().join("rotate.ndjson.1");
    assert!(rotated_1.exists(), "expected rotated log file .1 to exist");
}

async fn test_handshake_async_prompt_202_and_chunk_aggregation_no_storm() {
    let tmp = tempfile::tempdir().unwrap();
    let recorder = start_callback_server(0).await;
    let cfg = ServerConfig {
        log_dir: tmp.path().to_path_buf(),
        default_stall_timeout_ms: 5_000,
        callbacks: vec![CallbackConfig::Webhook {
            url: format!("{}/webhook", recorder.url),
            bearer_token_env: None,
            headers: BTreeMap::new(),
            body_template: None,
        }],
        ..ServerConfig::default()
    };
    let (base, manager, stop_tx) = start_bridge_server(cfg).await;
    let client = reqwest::Client::new();

    let (cmd, args, env) = mock_server_cmd("streaming");
    let resp = client
        .post(format!("{base}/v1/sessions"))
        .json(&CreateSessionRequest {
            name: None,
            command: cmd,
            args,
            cwd: tmp.path().display().to_string(),
            env,
            load_session_id: None,
            permission_policy: None,
            permission_timeout_secs: None,
            stall_timeout_secs: None,
            stall_timeout_ms: Some(5_000),
            plan_debounce_ms: Some(100),
            tool_failure_threshold: None,
            callback: None,
            webhook_url: None,
            webhook_token_env: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let snap: SessionSnapshot = resp.json().await.unwrap();
    assert_eq!(snap.status, SessionStatus::Idle);

    let start = tokio::time::Instant::now();
    let prompt_resp = client
        .post(format!("{base}/v1/sessions/{}/prompt", snap.id))
        .json(&PromptRequest {
            text: "stream many chunks".to_string(),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(prompt_resp.status(), StatusCode::ACCEPTED);
    assert!(start.elapsed() < Duration::from_millis(150));
    let accepted: PromptAcceptedResponse = prompt_resp.json().await.unwrap();
    assert!(!accepted.prompt_id.is_empty());

    let finished = wait_for_event(&recorder, "prompt_finished", Duration::from_secs(5)).await;
    let payload = finished.get("payload").unwrap();
    assert_eq!(payload["outcome"], "completed");
    assert_eq!(payload["stop_reason"], "end_turn");
    assert!(
        payload["final_message_summary"]
            .as_str()
            .unwrap()
            .contains("chunk-0")
    );
    let all = recorder.events.lock().await;
    assert_eq!(all.len(), 1, "chunks must not trigger callback storm: {all:?}" );
    drop(all);

    let log_text = std::fs::read_to_string(&snap.transcript_path).unwrap();
    let chunk_lines = log_text.matches("agent_message_chunk").count();
    assert_eq!(chunk_lines, 200);

    manager.shutdown_all().await;
    let _ = stop_tx.send(());
}

async fn test_plan_debounce_and_tool_failed_and_prompt_finished() {
    let tmp = tempfile::tempdir().unwrap();
    let recorder = start_callback_server(0).await;
    let cfg = ServerConfig {
        log_dir: tmp.path().to_path_buf(),
        callbacks: vec![CallbackConfig::Webhook {
            url: format!("{}/webhook", recorder.url),
            bearer_token_env: None,
            headers: BTreeMap::new(),
            body_template: None,
        }],
        ..ServerConfig::default()
    };
    let (base, manager, stop_tx) = start_bridge_server(cfg).await;
    let client = reqwest::Client::new();

    let (cmd, args, env) = mock_server_cmd("plan_and_tools");
    let snap: SessionSnapshot = client
        .post(format!("{base}/v1/sessions"))
        .json(&CreateSessionRequest {
            name: None,
            command: cmd,
            args,
            cwd: tmp.path().display().to_string(),
            env,
            load_session_id: None,
            permission_policy: None,
            permission_timeout_secs: None,
            stall_timeout_secs: None,
            stall_timeout_ms: Some(5_000),
            plan_debounce_ms: Some(120),
            tool_failure_threshold: Some(1),
            callback: None,
            webhook_url: None,
            webhook_token_env: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let resp = client
        .post(format!("{base}/v1/sessions/{}/prompt", snap.id))
        .json(&PromptRequest {
            text: "run plan and tools".to_string(),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);

    let plan_ev = wait_for_event(&recorder, "plan_updated", Duration::from_secs(5)).await;
    assert_eq!(plan_ev["payload"]["completed_count"], 1);
    assert_eq!(plan_ev["payload"]["total_count"], 2);

    let tool_ev = wait_for_event(&recorder, "tool_failed", Duration::from_secs(5)).await;
    assert_eq!(tool_ev["payload"]["tool_call_id"], "tool_fail_1");
    assert!(
        tool_ev["payload"]["error_summary"]
            .as_str()
            .unwrap()
            .contains("101")
    );

    let fin_ev = wait_for_event(&recorder, "prompt_finished", Duration::from_secs(5)).await;
    assert_eq!(fin_ev["payload"]["tool_stats"]["failed"], 1);
    assert_eq!(fin_ev["payload"]["tool_stats"]["succeeded"], 1);
    assert_eq!(fin_ev["payload"]["tool_stats"]["total"], 2);

    let events = recorder.events.lock().await;
    let plan_count = events
        .iter()
        .filter(|e| e.body.get("event_type").and_then(Value::as_str) == Some("plan_updated"))
        .count();
    assert_eq!(plan_count, 1, "rapid/duplicate plan updates should coalesce into 1 callback");
    drop(events);

    manager.shutdown_all().await;
    let _ = stop_tx.send(());
}

async fn test_stalled_watchdog_single_alert_no_spam() {
    let tmp = tempfile::tempdir().unwrap();
    let recorder = start_callback_server(0).await;
    let cfg = ServerConfig {
        log_dir: tmp.path().to_path_buf(),
        callbacks: vec![CallbackConfig::Webhook {
            url: format!("{}/webhook", recorder.url),
            bearer_token_env: None,
            headers: BTreeMap::new(),
            body_template: None,
        }],
        ..ServerConfig::default()
    };
    let (base, manager, stop_tx) = start_bridge_server(cfg).await;
    let client = reqwest::Client::new();

    let (cmd, args, env) = mock_server_cmd("stall");
    let snap: SessionSnapshot = client
        .post(format!("{base}/v1/sessions"))
        .json(&CreateSessionRequest {
            name: None,
            command: cmd,
            args,
            cwd: tmp.path().display().to_string(),
            env,
            load_session_id: None,
            permission_policy: None,
            permission_timeout_secs: None,
            stall_timeout_secs: None,
            stall_timeout_ms: Some(150),
            plan_debounce_ms: Some(100),
            tool_failure_threshold: None,
            callback: None,
            webhook_url: None,
            webhook_token_env: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    client
        .post(format!("{base}/v1/sessions/{}/prompt", snap.id))
        .json(&PromptRequest {
            text: "stall then recover".to_string(),
        })
        .send()
        .await
        .unwrap();

    let stall_ev = wait_for_event(&recorder, "stalled", Duration::from_secs(5)).await;
    assert!(stall_ev["payload"]["idle_ms"].as_u64().unwrap() >= 150);

    wait_for_event(&recorder, "prompt_finished", Duration::from_secs(5)).await;
    let events = recorder.events.lock().await;
    let stall_count = events
        .iter()
        .filter(|e| e.body.get("event_type").and_then(Value::as_str) == Some("stalled"))
        .count();
    assert_eq!(stall_count, 1, "stalled alert must fire only once before recovery");
    drop(events);

    manager.shutdown_all().await;
    let _ = stop_tx.send(());
}

async fn test_permission_request_approve_and_timeout_cancel() {
    let tmp = tempfile::tempdir().unwrap();
    let recorder = start_callback_server(0).await;
    let cfg = ServerConfig {
        log_dir: tmp.path().to_path_buf(),
        callbacks: vec![CallbackConfig::Webhook {
            url: format!("{}/webhook", recorder.url),
            bearer_token_env: None,
            headers: BTreeMap::new(),
            body_template: None,
        }],
        ..ServerConfig::default()
    };
    let (base, manager, stop_tx) = start_bridge_server(cfg).await;
    let client = reqwest::Client::new();

    let (cmd, args, env) = mock_server_cmd("permission");
    let snap: SessionSnapshot = client
        .post(format!("{base}/v1/sessions"))
        .json(&CreateSessionRequest {
            name: None,
            command: cmd,
            args,
            cwd: tmp.path().display().to_string(),
            env,
            load_session_id: None,
            permission_policy: Some(PermissionPolicy::Ask),
            permission_timeout_secs: Some(30),
            stall_timeout_secs: None,
            stall_timeout_ms: Some(5_000),
            plan_debounce_ms: Some(100),
            tool_failure_threshold: None,
            callback: None,
            webhook_url: None,
            webhook_token_env: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    client
        .post(format!("{base}/v1/sessions/{}/prompt", snap.id))
        .json(&PromptRequest {
            text: "needs permission".to_string(),
        })
        .send()
        .await
        .unwrap();

    let perm_ev = wait_for_event(&recorder, "permission_requested", Duration::from_secs(5)).await;
    let req_id = perm_ev["payload"]["request_id"].as_str().unwrap().to_string();

    let status_snap: SessionSnapshot = client
        .get(format!("{base}/v1/sessions/{}", snap.id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status_snap.status, SessionStatus::WaitingPermission);

    let approve_resp = client
        .post(format!(
            "{base}/v1/sessions/{}/permissions/{req_id}",
            snap.id
        ))
        .json(&ResolvePermissionRequest {
            option_id: Some("allow_once".to_string()),
            cancel: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(approve_resp.status(), StatusCode::OK);

    let fin_ev = wait_for_event(&recorder, "prompt_finished", Duration::from_secs(5)).await;
    assert_eq!(
        fin_ev["payload"]["final_message_summary"],
        "permission=selected:allow_once"
    );

    manager.shutdown_all().await;
    let _ = stop_tx.send(());

    let recorder2 = start_callback_server(0).await;
    let cfg2 = ServerConfig {
        log_dir: tmp.path().to_path_buf(),
        default_permission_timeout_ms: 200,
        callbacks: vec![CallbackConfig::Webhook {
            url: format!("{}/webhook", recorder2.url),
            bearer_token_env: None,
            headers: BTreeMap::new(),
            body_template: None,
        }],
        ..ServerConfig::default()
    };
    let (base2, manager2, stop_tx2) = start_bridge_server(cfg2).await;

    let (cmd2, args2, env2) = mock_server_cmd("permission");
    let snap2: SessionSnapshot = client
        .post(format!("{base2}/v1/sessions"))
        .json(&CreateSessionRequest {
            name: None,
            command: cmd2,
            args: args2,
            cwd: tmp.path().display().to_string(),
            env: env2,
            load_session_id: None,
            permission_policy: Some(PermissionPolicy::Ask),
            permission_timeout_secs: None,
            stall_timeout_secs: None,
            stall_timeout_ms: Some(5_000),
            plan_debounce_ms: Some(100),
            tool_failure_threshold: None,
            callback: None,
            webhook_url: None,
            webhook_token_env: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    client
        .post(format!("{base2}/v1/sessions/{}/prompt", snap2.id))
        .json(&PromptRequest {
            text: "timeout permission".to_string(),
        })
        .send()
        .await
        .unwrap();

    let _perm_ev2 = wait_for_event(&recorder2, "permission_requested", Duration::from_secs(5)).await;
    let fin_ev2 = wait_for_event(&recorder2, "prompt_finished", Duration::from_secs(5)).await;
    assert_eq!(
        fin_ev2["payload"]["final_message_summary"],
        "permission=cancelled:"
    );

    manager2.shutdown_all().await;
    let _ = stop_tx2.send(());
}

async fn test_cancel_in_flight_prompt() {
    let tmp = tempfile::tempdir().unwrap();
    let recorder = start_callback_server(0).await;
    let cfg = ServerConfig {
        log_dir: tmp.path().to_path_buf(),
        callbacks: vec![CallbackConfig::Webhook {
            url: format!("{}/webhook", recorder.url),
            bearer_token_env: None,
            headers: BTreeMap::new(),
            body_template: None,
        }],
        ..ServerConfig::default()
    };
    let (base, manager, stop_tx) = start_bridge_server(cfg).await;
    let client = reqwest::Client::new();

    let (cmd, args, env) = mock_server_cmd("cancel");
    let snap: SessionSnapshot = client
        .post(format!("{base}/v1/sessions"))
        .json(&CreateSessionRequest {
            name: None,
            command: cmd,
            args,
            cwd: tmp.path().display().to_string(),
            env,
            load_session_id: None,
            permission_policy: None,
            permission_timeout_secs: None,
            stall_timeout_secs: None,
            stall_timeout_ms: Some(5_000),
            plan_debounce_ms: None,
            tool_failure_threshold: None,
            callback: None,
            webhook_url: None,
            webhook_token_env: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    client
        .post(format!("{base}/v1/sessions/{}/prompt", snap.id))
        .json(&PromptRequest {
            text: "wait for cancel".to_string(),
        })
        .send()
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(80)).await;
    let cancel_resp = client
        .post(format!("{base}/v1/sessions/{}/cancel", snap.id))
        .send()
        .await
        .unwrap();
    assert_eq!(cancel_resp.status(), StatusCode::ACCEPTED);

    let fin_ev = wait_for_event(&recorder, "prompt_finished", Duration::from_secs(5)).await;
    assert_eq!(fin_ev["payload"]["outcome"], "cancelled");
    assert_eq!(fin_ev["payload"]["stop_reason"], "cancelled");

    manager.shutdown_all().await;
    let _ = stop_tx.send(());
}

async fn test_subprocess_crash_agent_exited_and_no_orphan_processes() {
    let tmp = tempfile::tempdir().unwrap();
    let recorder = start_callback_server(0).await;
    let pid_file = tmp.path().join("grandchild.pid");
    let cfg = ServerConfig {
        log_dir: tmp.path().to_path_buf(),
        callbacks: vec![CallbackConfig::Webhook {
            url: format!("{}/webhook", recorder.url),
            bearer_token_env: None,
            headers: BTreeMap::new(),
            body_template: None,
        }],
        ..ServerConfig::default()
    };
    let (base, manager, stop_tx) = start_bridge_server(cfg).await;
    let client = reqwest::Client::new();

    let (cmd, args, mut env) = mock_server_cmd("crash");
    env.insert(
        "ACP_TEST_GRANDCHILD_PID_FILE".to_string(),
        pid_file.display().to_string(),
    );
    let snap: SessionSnapshot = client
        .post(format!("{base}/v1/sessions"))
        .json(&CreateSessionRequest {
            name: None,
            command: cmd,
            args,
            cwd: tmp.path().display().to_string(),
            env,
            load_session_id: None,
            permission_policy: None,
            permission_timeout_secs: None,
            stall_timeout_secs: None,
            stall_timeout_ms: Some(5_000),
            plan_debounce_ms: None,
            tool_failure_threshold: None,
            callback: None,
            webhook_url: None,
            webhook_token_env: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    client
        .post(format!("{base}/v1/sessions/{}/prompt", snap.id))
        .json(&PromptRequest {
            text: "trigger crash".to_string(),
        })
        .send()
        .await
        .unwrap();

    let exit_ev = wait_for_event(&recorder, "agent_exited", Duration::from_secs(5)).await;
    assert_eq!(exit_ev["payload"]["exit_code"], 42);
    let stderr_tail = exit_ev["payload"]["stderr_tail"].as_array().unwrap();
    assert!(
        stderr_tail
            .iter()
            .any(|l| l.as_str().unwrap_or("").contains("simulated panic"))
    );

    let grandchild_pid: u32 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !is_pid_alive(grandchild_pid),
        "grandchild process {grandchild_pid} must be terminated on exit"
    );

    let stop_pid_file = tmp.path().join("stop_grandchild.pid");
    let (cmd2, args2, mut env2) = mock_server_cmd("grandchild");
    env2.insert(
        "ACP_TEST_GRANDCHILD_PID_FILE".to_string(),
        stop_pid_file.display().to_string(),
    );
    let snap2: SessionSnapshot = client
        .post(format!("{base}/v1/sessions"))
        .json(&CreateSessionRequest {
            name: None,
            command: cmd2,
            args: args2,
            cwd: tmp.path().display().to_string(),
            env: env2,
            load_session_id: None,
            permission_policy: None,
            permission_timeout_secs: None,
            stall_timeout_secs: None,
            stall_timeout_ms: Some(5_000),
            plan_debounce_ms: None,
            tool_failure_threshold: None,
            callback: None,
            webhook_url: None,
            webhook_token_env: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !stop_pid_file.exists() {
        assert!(tokio::time::Instant::now() < deadline, "grandchild pid file missing");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stop_gc_pid: u32 = std::fs::read_to_string(&stop_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    let del_resp = client
        .delete(format!("{base}/v1/sessions/{}", snap2.id))
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !is_pid_alive(stop_gc_pid),
        "grandchild process {stop_gc_pid} must be terminated on DELETE session"
    );

    manager.shutdown_all().await;
    let _ = stop_tx.send(());
}

async fn test_webhook_retry_idempotency_headers_template_and_redaction() {
    let recorder = start_callback_server(2).await;
    let secret = SecretToken::new("super-secret-token-value".to_string());
    assert_eq!(format!("{secret:?}"), "[REDACTED]");

    let mut headers = BTreeMap::new();
    headers.insert("X-Custom-Source".to_string(), "acp-test".to_string());

    let notifier = Notifier::with_resolver(
        vec![CallbackConfig::Webhook {
            url: format!("{}/webhook", recorder.url),
            bearer_token_env: Some("TEST_TOKEN_ENV".to_string()),
            headers,
            body_template: Some(
                json!({
                    "id": "{{event_id}}",
                    "type": "{{event_type}}",
                    "session": "{{session_id}}",
                    "text": "{{summary}}",
                    "data": "{{payload}}"
                })
                .to_string(),
            ),
        }],
        RetryConfig {
            max_attempts: 4,
            initial_backoff_ms: 25,
            max_backoff_ms: 100,
        },
        Arc::new(|name| {
            if name == "TEST_TOKEN_ENV" {
                Some(SecretToken::new("super-secret-token-value".to_string()))
            } else {
                None
            }
        }),
    );

    let event = BridgeEvent::new(
        EventType::AgentExited,
        "ses_retry_1",
        "exited \"bad\"\nline2",
        EventPayload::AgentExited {
            exit_code: Some(1),
            signal: None,
            stderr_tail: vec!["boom".to_string()],
            transcript_path: "session.ndjson".to_string(),
        },
    );

    notifier.send(&event).await;
    assert_eq!(recorder.attempts.load(Ordering::SeqCst), 3);
    assert_eq!(recorder.fail_first.load(Ordering::SeqCst), 0);

    let calls = recorder.events.lock().await;
    assert_eq!(calls.len(), 3);
    let expected_key = &event.event_id;
    for call in calls.iter() {
        assert_eq!(call.path, "/webhook");
        assert_eq!(
            call.headers.get("authorization").map(String::as_str),
            Some("Bearer super-secret-token-value")
        );
        assert_eq!(
            call.headers.get("x-custom-source").map(String::as_str),
            Some("acp-test")
        );
        assert_eq!(
            call.headers.get("idempotency-key").map(String::as_str),
            Some(expected_key.as_str())
        );
        assert_eq!(
            call.headers.get("x-acp-helm-event").map(String::as_str),
            Some("agent_exited")
        );
        assert_eq!(call.body["id"], expected_key.as_str());
        assert_eq!(call.body["type"], "agent_exited");
        assert_eq!(call.body["session"], "ses_retry_1");
        assert_eq!(call.body["text"], "exited \"bad\"\nline2");
        assert_eq!(call.body["data"]["exit_code"], 1);
    }
}

async fn test_exec_callback_stdin_and_timeout() {
    let tmp = tempfile::tempdir().unwrap();
    let out_file = tmp.path().join("exec_event.json");
    let exe = std::env::current_exe().unwrap().display().to_string();

    let notifier = Notifier::new(
        vec![
            CallbackConfig::Exec {
                command: exe.clone(),
                args: vec!["--write".to_string(), out_file.display().to_string()],
                timeout_ms: 3_000,
            },
            CallbackConfig::Exec {
                command: exe,
                args: vec!["--sleep".to_string()],
                timeout_ms: 150,
            },
        ],
        RetryConfig::default(),
    );

    let event = BridgeEvent::new(
        EventType::ToolFailed,
        "ses_exec_1",
        "tool boom",
        EventPayload::ToolFailed {
            tool_call_id: "tc_1".to_string(),
            title: Some("build".to_string()),
            kind: Some("execute".to_string()),
            error_summary: "exit 1".to_string(),
            consecutive_failures: 1,
            total_failures: 1,
        },
    );

    let started = tokio::time::Instant::now();
    notifier.send(&event).await;
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "timed-out exec callback should be terminated promptly"
    );

    let written = std::fs::read_to_string(&out_file).unwrap();
    let parsed: Value = serde_json::from_str(written.trim()).unwrap();
    assert_eq!(parsed["event_id"], event.event_id);
    assert_eq!(parsed["event_type"], "tool_failed");
    assert_eq!(parsed["session_id"], "ses_exec_1");
}

async fn test_unix_socket_and_cli_end_to_end() {
    let tmp = tempfile::tempdir().unwrap();
    let sock_path = tmp.path().join("bridge.sock");
    let log_dir = tmp.path().join("logs");
    let bin = env!("CARGO_BIN_EXE_acp");

    let mut daemon = tokio::process::Command::new(bin)
        .env("ACP_TEST_MOCK_SERVER", "1")
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "serve",
            "--log-dir",
            &log_dir.display().to_string(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let stdout = daemon.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let ready_line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        ready_line.contains("Listening on unix://"),
        "unexpected ready line: {ready_line}"
    );

    let mock_exe = std::env::current_exe().unwrap().display().to_string();
    let new_out = tokio::process::Command::new(bin)
        .env("ACP_TEST_MOCK_SERVER", "1")
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "new",
            "--json",
            "--command",
            &mock_exe,
            "--arg",
            "--scenario",
            "--arg",
            "streaming",
            "--cwd",
            &tmp.path().display().to_string(),
        ])
        .output()
        .await
        .unwrap();
    assert!(
        new_out.status.success(),
        "new failed: {}",
        String::from_utf8_lossy(&new_out.stderr)
    );
    let created: SessionSnapshot = serde_json::from_slice(&new_out.stdout).unwrap();

    let ls_out = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "ls",
            "--json",
        ])
        .output()
        .await
        .unwrap();
    assert!(ls_out.status.success());
    let list: Vec<SessionSnapshot> = serde_json::from_slice(&ls_out.stdout).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].id, created.id);

    let prompt_out = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "prompt",
            "--json",
            &created.id,
            "hello cli",
        ])
        .output()
        .await
        .unwrap();
    assert!(prompt_out.status.success());
    let accepted: PromptAcceptedResponse = serde_json::from_slice(&prompt_out.stdout).unwrap();
    assert_eq!(accepted.session_id, created.id);

    tokio::time::sleep(Duration::from_millis(500)).await;
    let status_out = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "status",
            "--json",
            &created.id,
        ])
        .output()
        .await
        .unwrap();
    assert!(status_out.status.success());
    let status_snap: SessionSnapshot = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(status_snap.status, SessionStatus::Idle);

    let logs_out = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "logs",
            "--json",
            &created.id,
            "--events-only",
        ])
        .output()
        .await
        .unwrap();
    assert!(logs_out.status.success());
    let log_events: Vec<Value> = serde_json::from_slice(&logs_out.stdout).unwrap();
    assert!(!log_events.is_empty());

    let stop_out = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "stop",
            "--json",
            &created.id,
        ])
        .output()
        .await
        .unwrap();
    assert!(stop_out.status.success());

    let _ = daemon.kill().await;
    let _ = daemon.wait().await;
}

async fn test_default_unix_socket_and_help_cleanliness() {
    let tmp = tempfile::tempdir().unwrap();
    let runtime_dir = tmp.path().join("run");
    let log_dir = tmp.path().join("logs");
    std::fs::create_dir_all(&runtime_dir).unwrap();
    let bin = env!("CARGO_BIN_EXE_acp");

    let serve_help = tokio::process::Command::new(bin)
        .args(["serve", "--help"])
        .output()
        .await
        .unwrap();
    assert!(serve_help.status.success());
    let serve_help_text = String::from_utf8_lossy(&serve_help.stdout);
    assert!(
        !serve_help_text.contains("--endpoint"),
        "serve --help must not show --endpoint: {serve_help_text}"
    );
    assert!(serve_help_text.contains("Loopback TCP bind address"));

    let top_help = tokio::process::Command::new(bin)
        .args(["--help"])
        .output()
        .await
        .unwrap();
    assert!(top_help.status.success());
    let top_help_text = String::from_utf8_lossy(&top_help.stdout);
    assert!(top_help_text.contains("Create and initialize a new ACP session"));
    assert!(top_help_text.contains("Run the local bridge daemon"));

    let new_help = tokio::process::Command::new(bin)
        .args(["new", "--help"])
        .output()
        .await
        .unwrap();
    assert!(new_help.status.success());
    let new_help_text = String::from_utf8_lossy(&new_help.stdout);
    assert!(new_help_text.contains("Override webhook bearer token env var name"));

    let mut daemon = tokio::process::Command::new(bin)
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env_remove("ACP_HELM_UNIX_SOCKET")
        .env_remove("ACP_HELM_ENDPOINT")
        .args(["serve", "--log-dir", &log_dir.display().to_string()])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let stdout = daemon.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let ready_line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let expected_sock = runtime_dir.join("acp-helm.sock");
    assert!(
        ready_line.contains(&expected_sock.display().to_string()),
        "expected default socket in ready line, got: {ready_line}"
    );

    let ls_out = tokio::process::Command::new(bin)
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env_remove("ACP_HELM_UNIX_SOCKET")
        .env_remove("ACP_HELM_ENDPOINT")
        .args(["ls", "--json"])
        .output()
        .await
        .unwrap();
    assert!(
        ls_out.status.success(),
        "default socket ls failed: {}",
        String::from_utf8_lossy(&ls_out.stderr)
    );
    let list: Vec<SessionSnapshot> = serde_json::from_slice(&ls_out.stdout).unwrap();
    assert!(list.is_empty());

    let _ = daemon.kill().await;
    let _ = daemon.wait().await;
}

async fn test_cli_new_alias_prefix_trailing_cmd_and_webhook_override() {
    let tmp = tempfile::tempdir().unwrap();
    let sock_path = tmp.path().join("bridge.sock");
    let log_dir = tmp.path().join("logs");
    let prompt_file = tmp.path().join("prompt.md");
    std::fs::write(&prompt_file, "line 1 with 'quotes'\n```rust\nfn x() {}\n```").unwrap();
    let recorder = start_callback_server(0).await;
    let bin = env!("CARGO_BIN_EXE_acp");

    let mut daemon = tokio::process::Command::new(bin)
        .env("ACP_TEST_MOCK_SERVER", "1")
        .env("ACP_HELM_CALLBACK_TOKEN", "default-cli-token")
        .env("CUSTOM_HOOK_TOKEN", "override-cli-token")
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "serve",
            "--log-dir",
            &log_dir.display().to_string(),
            "--webhook-url",
            &format!("{}/webhook", recorder.url),
            "--webhook-token-env",
            "ACP_HELM_CALLBACK_TOKEN",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let stdout = daemon.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let _ = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let mock_exe = std::env::current_exe().unwrap().display().to_string();
    let alpha_out = tokio::process::Command::new(bin)
        .current_dir(tmp.path())
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "new",
            "--json",
            "--name",
            "alpha",
            "--webhook-url",
            &format!("{}/custom-hook", recorder.url),
            "--webhook-token-env",
            "CUSTOM_HOOK_TOKEN",
            "--",
            &mock_exe,
            "--scenario",
            "streaming",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        alpha_out.status.success(),
        "new alpha failed: {}",
        String::from_utf8_lossy(&alpha_out.stderr)
    );
    let alpha: SessionSnapshot = serde_json::from_slice(&alpha_out.stdout).unwrap();
    assert_eq!(alpha.name.as_deref(), Some("alpha"));
    assert_eq!(alpha.cwd, tmp.path().display().to_string());

    let beta_out = tokio::process::Command::new(bin)
        .current_dir(tmp.path())
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "new",
            "--json",
            "--name",
            "beta",
            "--",
            &mock_exe,
            "--scenario",
            "streaming",
        ])
        .output()
        .await
        .unwrap();
    assert!(beta_out.status.success());

    let ambig_out = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "status",
            "ses_",
        ])
        .output()
        .await
        .unwrap();
    assert!(!ambig_out.status.success(), "expected ambiguous prefix to fail");
    assert!(
        String::from_utf8_lossy(&ambig_out.stderr).contains("ambiguous"),
        "stderr: {}",
        String::from_utf8_lossy(&ambig_out.stderr)
    );

    let full_prefix = &alpha.id[..12];
    let hex_prefix = &alpha.id[4..12];
    for sel in ["alpha", full_prefix, hex_prefix] {
        let st_out = tokio::process::Command::new(bin)
            .args([
                "--unix-socket",
                &sock_path.display().to_string(),
                "status",
                "--json",
                sel,
            ])
            .output()
            .await
            .unwrap();
        assert!(
            st_out.status.success(),
            "status failed for selector {sel}: {}",
            String::from_utf8_lossy(&st_out.stderr)
        );
        let snap: SessionSnapshot = serde_json::from_slice(&st_out.stdout).unwrap();
        assert_eq!(snap.id, alpha.id);
    }

    let prompt_file_out = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "prompt",
            "--json",
            "alpha",
            "--file",
            &prompt_file.display().to_string(),
            "--wait",
            "5",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        prompt_file_out.status.success(),
        "prompt --file --wait failed: {}",
        String::from_utf8_lossy(&prompt_file_out.stderr)
    );
    let fin_ev: Value = serde_json::from_slice(&prompt_file_out.stdout).unwrap();
    assert_eq!(fin_ev["event_type"], "prompt_finished");

    let mut prompt_stdin = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "prompt",
            "--json",
            "alpha",
            "-",
            "--wait",
            "5",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    if let Some(mut stdin) = prompt_stdin.stdin.take() {
        use tokio::io::AsyncWriteExt;
        stdin.write_all(b"multi-line\nstdin prompt").await.unwrap();
    }
    let stdin_out = prompt_stdin.wait_with_output().await.unwrap();
    assert!(
        stdin_out.status.success(),
        "prompt - --wait failed: {}",
        String::from_utf8_lossy(&stdin_out.stderr)
    );
    let fin_ev2: Value = serde_json::from_slice(&stdin_out.stdout).unwrap();
    assert_eq!(fin_ev2["event_type"], "prompt_finished");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let count = recorder
            .events
            .lock()
            .await
            .iter()
            .filter(|e| {
                e.path == "/custom-hook"
                    && e.headers.get("authorization").map(String::as_str)
                        == Some("Bearer override-cli-token")
            })
            .count();
        if count >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected >=2 webhook callbacks on /custom-hook with override token, got {count}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = daemon.kill().await;
    let _ = daemon.wait().await;
}

async fn test_cli_approve_shortcut_and_logs_follow() {
    let tmp = tempfile::tempdir().unwrap();
    let sock_path = tmp.path().join("bridge.sock");
    let log_dir = tmp.path().join("logs");
    let bin = env!("CARGO_BIN_EXE_acp");

    let mut daemon = tokio::process::Command::new(bin)
        .env("ACP_TEST_MOCK_SERVER", "1")
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "serve",
            "--log-dir",
            &log_dir.display().to_string(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let stdout = daemon.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let _ = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let mock_exe = std::env::current_exe().unwrap().display().to_string();
    let new_perm = tokio::process::Command::new(bin)
        .current_dir(tmp.path())
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "new",
            "--name",
            "perm-s",
            "--",
            &mock_exe,
            "--scenario",
            "permission",
        ])
        .output()
        .await
        .unwrap();
    assert!(new_perm.status.success());

    let p_out = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "prompt",
            "perm-s",
            "run",
            "--wait",
            "5",
        ])
        .output()
        .await
        .unwrap();
    assert!(p_out.status.success());
    assert!(String::from_utf8_lossy(&p_out.stdout).contains("waiting for permission"));

    let approve_out = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "approve",
            "perm-s",
            "--allow",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        approve_out.status.success(),
        "approve --allow failed: {}",
        String::from_utf8_lossy(&approve_out.stderr)
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let st_out = tokio::process::Command::new(bin)
            .args([
                "--unix-socket",
                &sock_path.display().to_string(),
                "status",
                "--json",
                "perm-s",
            ])
            .output()
            .await
            .unwrap();
        let snap: SessionSnapshot = serde_json::from_slice(&st_out.stdout).unwrap();
        if snap.status == SessionStatus::Idle
            && snap
                .recent_events
                .iter()
                .any(|e| serde_json::to_string(&e.payload).unwrap().contains("permission=selected:allow_once"))
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "permission prompt did not finish");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let new_log = tokio::process::Command::new(bin)
        .current_dir(tmp.path())
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "new",
            "--name",
            "log-s",
            "--",
            &mock_exe,
            "--scenario",
            "streaming",
        ])
        .output()
        .await
        .unwrap();
    assert!(new_log.status.success());

    let follow_child = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "logs",
            "log-s",
            "-f",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    tokio::time::sleep(Duration::from_millis(120)).await;
    let prompt_log = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "prompt",
            "log-s",
            "stream for follow",
            "--wait",
            "5",
        ])
        .output()
        .await
        .unwrap();
    assert!(prompt_log.status.success());

    tokio::time::sleep(Duration::from_millis(250)).await;
    let stop_log = tokio::process::Command::new(bin)
        .args([
            "--unix-socket",
            &sock_path.display().to_string(),
            "stop",
            "log-s",
        ])
        .output()
        .await
        .unwrap();
    assert!(stop_log.status.success());

    let follow_out = tokio::time::timeout(Duration::from_secs(5), follow_child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(follow_out.status.success());
    let follow_text = String::from_utf8_lossy(&follow_out.stdout);
    assert!(
        follow_text.contains("agent_message_chunk") && follow_text.contains("prompt_finished"),
        "expected streamed chunks and prompt_finished in follow output"
    );

    let _ = daemon.kill().await;
    let _ = daemon.wait().await;
}

async fn test_autostart_new_and_ls_without_spawning() {
    let tmp = tempfile::tempdir().unwrap();
    let runtime_dir = tmp.path().join("run");
    let config_home = tmp.path().join("cfg");
    let log_dir = tmp.path().join("logs");
    std::fs::create_dir_all(&runtime_dir).unwrap();
    std::fs::create_dir_all(config_home.join("acp-helm")).unwrap();
    std::fs::write(
        config_home.join("acp-helm").join("config.toml"),
        format!("log_dir = \"{}\"\n", log_dir.display()),
    )
    .unwrap();
    let bin = env!("CARGO_BIN_EXE_acp");

    let ls_out = tokio::process::Command::new(bin)
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env("XDG_CONFIG_HOME", &config_home)
        .env_remove("ACP_HELM_UNIX_SOCKET")
        .env_remove("ACP_HELM_ENDPOINT")
        .args(["ls", "--json"])
        .output()
        .await
        .unwrap();
    assert!(ls_out.status.success());
    assert_eq!(String::from_utf8_lossy(&ls_out.stdout).trim(), "[]");
    assert!(
        !runtime_dir.join("acp-helm.sock").exists(),
        "ls must not auto-start daemon"
    );

    let st_before = tokio::process::Command::new(bin)
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env("XDG_CONFIG_HOME", &config_home)
        .env_remove("ACP_HELM_UNIX_SOCKET")
        .env_remove("ACP_HELM_ENDPOINT")
        .args(["daemon", "status", "--json"])
        .output()
        .await
        .unwrap();
    assert!(st_before.status.success());
    let st_before_val: Value = serde_json::from_slice(&st_before.stdout).unwrap();
    assert_eq!(st_before_val["running"], false);

    let mock_exe = std::env::current_exe().unwrap().display().to_string();
    let new_out = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::process::Command::new(bin)
            .current_dir(tmp.path())
            .env("XDG_RUNTIME_DIR", &runtime_dir)
            .env("XDG_CONFIG_HOME", &config_home)
            .env("ACP_TEST_MOCK_SERVER", "1")
            .env_remove("ACP_HELM_UNIX_SOCKET")
            .env_remove("ACP_HELM_ENDPOINT")
            .args([
                "new",
                "--json",
                "--name",
                "auto1",
                "--",
                &mock_exe,
                "--scenario",
                "streaming",
            ])
            .output(),
    )
    .await
    .expect("acp new must not hang on inherited daemon stdout/stderr pipes")
    .unwrap();
    assert!(
        new_out.status.success(),
        "auto-start new failed: {}",
        String::from_utf8_lossy(&new_out.stderr)
    );
    let created: SessionSnapshot = serde_json::from_slice(&new_out.stdout).unwrap();
    assert_eq!(created.name.as_deref(), Some("auto1"));
    assert!(
        created.transcript_path.starts_with(&log_dir.display().to_string()),
        "auto-started daemon should load XDG config.toml log_dir: {}",
        created.transcript_path
    );

    let st_after = tokio::process::Command::new(bin)
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env("XDG_CONFIG_HOME", &config_home)
        .env_remove("ACP_HELM_UNIX_SOCKET")
        .env_remove("ACP_HELM_ENDPOINT")
        .args(["daemon", "status", "--json"])
        .output()
        .await
        .unwrap();
    assert!(st_after.status.success());
    let st_after_val: Value = serde_json::from_slice(&st_after.stdout).unwrap();
    assert_eq!(st_after_val["status"], "ok");
    assert_eq!(st_after_val["session_count"], 1);

    let stop_out = tokio::process::Command::new(bin)
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env("XDG_CONFIG_HOME", &config_home)
        .env_remove("ACP_HELM_UNIX_SOCKET")
        .env_remove("ACP_HELM_ENDPOINT")
        .args(["daemon", "stop", "--json"])
        .output()
        .await
        .unwrap();
    assert!(stop_out.status.success());
    assert!(
        !runtime_dir.join("acp-helm.sock").exists(),
        "daemon stop must remove unix socket"
    );
}

async fn test_autostart_concurrent_new_single_daemon() {
    let tmp = tempfile::tempdir().unwrap();
    let runtime_dir = tmp.path().join("run");
    let config_home = tmp.path().join("cfg");
    let log_dir = tmp.path().join("logs");
    std::fs::create_dir_all(&runtime_dir).unwrap();
    std::fs::create_dir_all(config_home.join("acp-helm")).unwrap();
    std::fs::write(
        config_home.join("acp-helm").join("config.toml"),
        format!("log_dir = \"{}\"\n", log_dir.display()),
    )
    .unwrap();
    let bin = env!("CARGO_BIN_EXE_acp");
    let mock_exe = std::env::current_exe().unwrap().display().to_string();

    let mut tasks = Vec::new();
    for i in 0..3 {
        let rt = runtime_dir.clone();
        let cfg = config_home.clone();
        let cwd = tmp.path().to_path_buf();
        let mock = mock_exe.clone();
        tasks.push(tokio::spawn(async move {
            tokio::process::Command::new(bin)
                .current_dir(cwd)
                .env("XDG_RUNTIME_DIR", rt)
                .env("XDG_CONFIG_HOME", cfg)
                .env("ACP_TEST_MOCK_SERVER", "1")
                .env_remove("ACP_HELM_UNIX_SOCKET")
                .env_remove("ACP_HELM_ENDPOINT")
                .args([
                    "new",
                    "--json",
                    "--name",
                    &format!("c{i}"),
                    "--",
                    &mock,
                    "--scenario",
                    "streaming",
                ])
                .output()
                .await
                .unwrap()
        }));
    }

    for task in tasks {
        let out = task.await.unwrap();
        assert!(
            out.status.success(),
            "concurrent new failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let ls_out = tokio::process::Command::new(bin)
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env("XDG_CONFIG_HOME", &config_home)
        .env_remove("ACP_HELM_UNIX_SOCKET")
        .env_remove("ACP_HELM_ENDPOINT")
        .args(["ls", "--json"])
        .output()
        .await
        .unwrap();
    assert!(ls_out.status.success());
    let list: Vec<SessionSnapshot> = serde_json::from_slice(&ls_out.stdout).unwrap();
    assert_eq!(list.len(), 3, "all 3 concurrent sessions must live on one daemon");

    let stop_out = tokio::process::Command::new(bin)
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env("XDG_CONFIG_HOME", &config_home)
        .env_remove("ACP_HELM_UNIX_SOCKET")
        .env_remove("ACP_HELM_ENDPOINT")
        .args(["daemon", "stop"])
        .output()
        .await
        .unwrap();
    assert!(stop_out.status.success());
}

async fn test_autostart_idle_timeout_auto_exit() {
    let tmp = tempfile::tempdir().unwrap();
    let runtime_dir = tmp.path().join("run");
    let config_home = tmp.path().join("cfg");
    let log_dir = tmp.path().join("logs");
    std::fs::create_dir_all(&runtime_dir).unwrap();
    std::fs::create_dir_all(config_home.join("acp-helm")).unwrap();
    std::fs::write(
        config_home.join("acp-helm").join("config.toml"),
        format!("log_dir = \"{}\"\n", log_dir.display()),
    )
    .unwrap();
    let bin = env!("CARGO_BIN_EXE_acp");
    let mock_exe = std::env::current_exe().unwrap().display().to_string();

    let new_out = tokio::process::Command::new(bin)
        .current_dir(tmp.path())
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env("XDG_CONFIG_HOME", &config_home)
        .env("ACP_TEST_MOCK_SERVER", "1")
        .env("ACP_HELM_IDLE_TIMEOUT_MS", "400")
        .env_remove("ACP_HELM_UNIX_SOCKET")
        .env_remove("ACP_HELM_ENDPOINT")
        .args([
            "new",
            "--json",
            "--name",
            "idle1",
            "--",
            &mock_exe,
            "--scenario",
            "streaming",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        new_out.status.success(),
        "idle test new failed: {}",
        String::from_utf8_lossy(&new_out.stderr)
    );

    tokio::time::sleep(Duration::from_millis(650)).await;
    let st_alive = tokio::process::Command::new(bin)
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env("XDG_CONFIG_HOME", &config_home)
        .env_remove("ACP_HELM_UNIX_SOCKET")
        .env_remove("ACP_HELM_ENDPOINT")
        .args(["daemon", "status", "--json"])
        .output()
        .await
        .unwrap();
    let st_alive_val: Value = serde_json::from_slice(&st_alive.stdout).unwrap();
    assert_eq!(
        st_alive_val["status"], "ok",
        "daemon must stay alive while session exists"
    );

    let stop_ses = tokio::process::Command::new(bin)
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env("XDG_CONFIG_HOME", &config_home)
        .env_remove("ACP_HELM_UNIX_SOCKET")
        .env_remove("ACP_HELM_ENDPOINT")
        .args(["stop", "idle1"])
        .output()
        .await
        .unwrap();
    assert!(stop_ses.status.success());

    let sock_path = runtime_dir.join("acp-helm.sock");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while sock_path.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "daemon should exit automatically and remove socket after idle timeout"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn run_exec_sink() {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|a| a == "--sleep") {
        std::thread::sleep(Duration::from_secs(30));
        return;
    }
    if let Some(path) = args.windows(2).find(|w| w[0] == "--write").map(|w| &w[1]) {
        use std::io::Read;
        let mut buf = String::new();
        let _ = std::io::stdin().read_to_string(&mut buf);
        let _ = std::fs::write(path, buf);
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|a| a == "--write" || a == "--sleep")
        && std::env::var_os("ACP_TEST_MOCK_SERVER").is_none()
        && std::env::var_os("ACP_TEST_GRANDCHILD").is_none()
    {
        run_exec_sink();
        return;
    }
    if std::env::var_os("ACP_TEST_GRANDCHILD").is_some() {
        common::mock_acp_server::run_grandchild();
        return;
    }
    if std::env::var_os("ACP_TEST_MOCK_SERVER").is_some() {
        common::mock_acp_server::run_stdio();
        return;
    }

    let filter = std::env::args().nth(1);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();

    type TestFn = fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;
    let tests: Vec<(&str, TestFn)> = vec![
        ("test_loopback_validation_and_log_rotation", || {
            Box::pin(test_loopback_validation_and_log_rotation())
        }),
        ("test_handshake_async_prompt_202_and_chunk_aggregation_no_storm", || {
            Box::pin(test_handshake_async_prompt_202_and_chunk_aggregation_no_storm())
        }),
        ("test_plan_debounce_and_tool_failed_and_prompt_finished", || {
            Box::pin(test_plan_debounce_and_tool_failed_and_prompt_finished())
        }),
        ("test_stalled_watchdog_single_alert_no_spam", || {
            Box::pin(test_stalled_watchdog_single_alert_no_spam())
        }),
        ("test_permission_request_approve_and_timeout_cancel", || {
            Box::pin(test_permission_request_approve_and_timeout_cancel())
        }),
        ("test_cancel_in_flight_prompt", || {
            Box::pin(test_cancel_in_flight_prompt())
        }),
        ("test_subprocess_crash_agent_exited_and_no_orphan_processes", || {
            Box::pin(test_subprocess_crash_agent_exited_and_no_orphan_processes())
        }),
        ("test_webhook_retry_idempotency_headers_template_and_redaction", || {
            Box::pin(test_webhook_retry_idempotency_headers_template_and_redaction())
        }),
        ("test_exec_callback_stdin_and_timeout", || {
            Box::pin(test_exec_callback_stdin_and_timeout())
        }),
        ("test_unix_socket_and_cli_end_to_end", || {
            Box::pin(test_unix_socket_and_cli_end_to_end())
        }),
        ("test_default_unix_socket_and_help_cleanliness", || {
            Box::pin(test_default_unix_socket_and_help_cleanliness())
        }),
        ("test_cli_new_alias_prefix_trailing_cmd_and_webhook_override", || {
            Box::pin(test_cli_new_alias_prefix_trailing_cmd_and_webhook_override())
        }),
        ("test_cli_approve_shortcut_and_logs_follow", || {
            Box::pin(test_cli_approve_shortcut_and_logs_follow())
        }),
        ("test_autostart_new_and_ls_without_spawning", || {
            Box::pin(test_autostart_new_and_ls_without_spawning())
        }),
        ("test_autostart_concurrent_new_single_daemon", || {
            Box::pin(test_autostart_concurrent_new_single_daemon())
        }),
        ("test_autostart_idle_timeout_auto_exit", || {
            Box::pin(test_autostart_idle_timeout_auto_exit())
        }),
    ];

    let mut ran = 0usize;
    for (name, func) in tests {
        if let Some(ref f) = filter
            && !name.contains(f.as_str())
            && f != "--exact"
            && f != "--nocapture"
        {
            continue;
        }
        eprint!("running {name} ... ");
        rt.block_on(func());
        eprintln!("ok");
        ran += 1;
    }
    eprintln!("test result: ok. {ran} passed; 0 failed");
}
