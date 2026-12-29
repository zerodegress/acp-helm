use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tracing::warn;

use crate::config::{CallbackConfig, RetryConfig, SecretToken};
use crate::events::BridgeEvent;

pub const DEFAULT_CALLBACK_TOKEN_ENV: &str = "ACP_HELM_CALLBACK_TOKEN";

pub type TokenResolver = Arc<dyn Fn(&str) -> Option<SecretToken> + Send + Sync>;

/// Dispatches high-signal bridge events to configured callbacks with retries.
#[derive(Clone)]
pub struct Notifier {
    client: reqwest::Client,
    callbacks: Vec<CallbackConfig>,
    retry: RetryConfig,
    token_resolver: TokenResolver,
}

impl Notifier {
    pub fn new(callbacks: Vec<CallbackConfig>, retry: RetryConfig) -> Self {
        let resolver: TokenResolver = Arc::new(|env_name| {
            std::env::var(env_name)
                .ok()
                .filter(|v| !v.is_empty())
                .map(SecretToken::new)
        });
        Self::with_resolver(callbacks, retry, resolver)
    }

    pub fn with_resolver(
        callbacks: Vec<CallbackConfig>,
        retry: RetryConfig,
        token_resolver: TokenResolver,
    ) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            client,
            callbacks,
            retry,
            token_resolver,
        }
    }

    pub async fn send(&self, event: &BridgeEvent) {
        for callback in &self.callbacks {
            match callback {
                CallbackConfig::LogOnly => {}
                CallbackConfig::Webhook {
                    url,
                    bearer_token_env,
                    headers,
                    body_template,
                } => {
                    let token = bearer_token_env.as_deref().and_then(|name| {
                        let resolved = (self.token_resolver)(name);
                        if resolved.is_none() {
                            warn!(
                                event_id = %event.event_id,
                                env_var = %name,
                                "webhook bearer token env var not set; sending request without bearer auth"
                            );
                        }
                        resolved
                    });
                    let (body_bytes, content_type) =
                        render_webhook_body(event, body_template.as_deref());
                    self.post_with_retry(
                        url,
                        event,
                        &body_bytes,
                        content_type,
                        headers,
                        token.as_ref(),
                    )
                    .await;
                }
                CallbackConfig::Exec {
                    command,
                    args,
                    timeout_ms,
                } => {
                    run_exec_callback(command, args, *timeout_ms, event).await;
                }
            }
        }
    }

    async fn post_with_retry(
        &self,
        url: &str,
        event: &BridgeEvent,
        body_bytes: &[u8],
        default_content_type: &str,
        headers: &BTreeMap<String, String>,
        token: Option<&SecretToken>,
    ) {
        let max_attempts = self.retry.max_attempts.max(1);
        let mut backoff_ms = self.retry.initial_backoff_ms.max(10);
        let max_backoff_ms = self.retry.max_backoff_ms.max(backoff_ms);
        let has_content_type = headers
            .keys()
            .any(|k| k.eq_ignore_ascii_case("content-type"));

        for attempt in 1..=max_attempts {
            let mut req = self
                .client
                .post(url)
                .header("Idempotency-Key", &event.event_id)
                .header("X-ACP-Helm-Event", event.event_type.as_str())
                .body(body_bytes.to_vec());

            if !has_content_type {
                req = req.header("Content-Type", default_content_type);
            }
            for (k, v) in headers {
                req = req.header(k.as_str(), v.as_str());
            }
            if let Some(secret) = token {
                req = req.bearer_auth(secret.expose());
            }

            match req.send().await {
                Ok(resp) if resp.status().is_success() => return,
                Ok(resp) => {
                    let status = resp.status();
                    let retryable = is_retryable_status(status);
                    if !retryable || attempt == max_attempts {
                        warn!(
                            event_id = %event.event_id,
                            event_type = event.event_type.as_str(),
                            status = %status,
                            attempt,
                            "callback delivery failed"
                        );
                        return;
                    }
                    warn!(
                        event_id = %event.event_id,
                        status = %status,
                        attempt,
                        backoff_ms,
                        "callback delivery retryable failure"
                    );
                }
                Err(err) => {
                    if attempt == max_attempts {
                        warn!(
                            event_id = %event.event_id,
                            event_type = event.event_type.as_str(),
                            error = %err,
                            attempt,
                            "callback delivery error"
                        );
                        return;
                    }
                    warn!(
                        event_id = %event.event_id,
                        error = %err,
                        attempt,
                        backoff_ms,
                        "callback delivery error; retrying"
                    );
                }
            }

            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            backoff_ms = backoff_ms.saturating_mul(2).min(max_backoff_ms);
        }
    }
}

fn render_webhook_body(event: &BridgeEvent, template: Option<&str>) -> (Vec<u8>, &'static str) {
    let Some(tpl) = template else {
        let bytes = serde_json::to_vec(event).unwrap_or_else(|_| b"{}".to_vec());
        return (bytes, "application/json");
    };

    if let Ok(mut parsed) = serde_json::from_str::<Value>(tpl) {
        let payload_val = serde_json::to_value(&event.payload).unwrap_or_else(|_| json!({}));
        let event_val = serde_json::to_value(event).unwrap_or_else(|_| json!({}));
        let short_text = event.format_short_text();
        let ts = event.timestamp.to_rfc3339();
        substitute_json_placeholders(
            &mut parsed,
            event,
            &ts,
            &short_text,
            &payload_val,
            &event_val,
        );
        let bytes = serde_json::to_vec(&parsed).unwrap_or_else(|_| b"{}".to_vec());
        (bytes, "application/json")
    } else {
        let payload_str =
            serde_json::to_string(&event.payload).unwrap_or_else(|_| "{}".to_string());
        let event_str = serde_json::to_string(event).unwrap_or_else(|_| "{}".to_string());
        let rendered = replace_text_placeholders(
            tpl,
            event,
            &event.timestamp.to_rfc3339(),
            &event.format_short_text(),
            &payload_str,
            &event_str,
        );
        (rendered.into_bytes(), "text/plain; charset=utf-8")
    }
}

fn substitute_json_placeholders(
    value: &mut Value,
    event: &BridgeEvent,
    timestamp: &str,
    short_text: &str,
    payload_val: &Value,
    event_val: &Value,
) {
    match value {
        Value::String(s) => {
            if s == "{{payload}}" {
                *value = payload_val.clone();
            } else if s == "{{event}}" {
                *value = event_val.clone();
            } else {
                let payload_str =
                    serde_json::to_string(payload_val).unwrap_or_else(|_| "{}".to_string());
                let event_str =
                    serde_json::to_string(event_val).unwrap_or_else(|_| "{}".to_string());
                *s = replace_text_placeholders(
                    s,
                    event,
                    timestamp,
                    short_text,
                    &payload_str,
                    &event_str,
                );
            }
        }
        Value::Array(items) => {
            for item in items {
                substitute_json_placeholders(
                    item,
                    event,
                    timestamp,
                    short_text,
                    payload_val,
                    event_val,
                );
            }
        }
        Value::Object(map) => {
            for v in map.values_mut() {
                substitute_json_placeholders(
                    v,
                    event,
                    timestamp,
                    short_text,
                    payload_val,
                    event_val,
                );
            }
        }
        _ => {}
    }
}

fn replace_text_placeholders(
    input: &str,
    event: &BridgeEvent,
    timestamp: &str,
    short_text: &str,
    payload_str: &str,
    event_str: &str,
) -> String {
    input
        .replace("{{event_id}}", &event.event_id)
        .replace("{{event_type}}", event.event_type.as_str())
        .replace("{{session_id}}", &event.session_id)
        .replace("{{timestamp}}", timestamp)
        .replace("{{summary}}", &event.summary)
        .replace("{{short_text}}", short_text)
        .replace("{{payload}}", payload_str)
        .replace("{{event}}", event_str)
}

async fn run_exec_callback(command: &str, args: &[String], timeout_ms: u64, event: &BridgeEvent) {
    let mut cmd = Command::new(command);
    cmd.args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            warn!(
                event_id = %event.event_id,
                command = %command,
                error = %err,
                "exec callback failed to spawn"
            );
            return;
        }
    };

    let pgid = child.id();
    let mut payload = match serde_json::to_vec(event) {
        Ok(bytes) => bytes,
        Err(err) => {
            warn!(event_id = %event.event_id, error = %err, "exec callback failed to serialize event");
            let _ = child.kill().await;
            let _ = child.wait().await;
            return;
        }
    };
    payload.push(b'\n');

    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(&payload).await;
        let _ = stdin.flush().await;
    }

    let timeout = Duration::from_millis(timeout_ms.max(50));
    match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(status)) if status.success() => {}
        Ok(Ok(status)) => {
            warn!(
                event_id = %event.event_id,
                command = %command,
                code = ?status.code(),
                "exec callback exited with non-zero status"
            );
        }
        Ok(Err(err)) => {
            warn!(
                event_id = %event.event_id,
                command = %command,
                error = %err,
                "exec callback wait error"
            );
        }
        Err(_) => {
            warn!(
                event_id = %event.event_id,
                command = %command,
                timeout_ms = timeout.as_millis() as u64,
                "exec callback timed out; terminating process group"
            );
            #[cfg(unix)]
            if let Some(id) = pgid
                && let Ok(raw) = i32::try_from(id)
            {
                let _ = nix::sys::signal::killpg(
                    nix::unistd::Pid::from_raw(raw),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_millis(500), child.wait()).await;
        }
    }
}

fn is_retryable_status(status: StatusCode) -> bool {
    status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}
