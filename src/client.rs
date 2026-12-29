use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use reqwest::{Client, Response, StatusCode};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::server::DaemonInfo;
use crate::session::{
    CreateSessionRequest, PromptAcceptedResponse, PromptRequest, ResolvePermissionRequest,
    SessionSnapshot,
};

/// Thin HTTP client targeting a local loopback or Unix socket `acp-helm` daemon.
pub struct BridgeClient {
    base_url: String,
    client: Client,
}

impl BridgeClient {
    pub fn tcp(endpoint: &str) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .context("failed to build HTTP client")?;
        Ok(Self {
            base_url: endpoint.trim_end_matches('/').to_string(),
            client,
        })
    }

    #[cfg(unix)]
    pub fn unix(socket_path: &Path) -> Result<Self> {
        let client = Client::builder()
            .unix_socket(socket_path)
            .timeout(Duration::from_secs(60))
            .build()
            .with_context(|| {
                format!(
                    "failed to build Unix socket HTTP client for {}",
                    socket_path.display()
                )
            })?;
        Ok(Self {
            base_url: "http://localhost".to_string(),
            client,
        })
    }

    #[cfg(not(unix))]
    pub fn unix(_socket_path: &Path) -> Result<Self> {
        bail!("Unix domain sockets are not supported on this platform")
    }

    pub async fn health(&self) -> Result<DaemonInfo> {
        let resp = self
            .client
            .get(format!("{}/health", self.base_url))
            .send()
            .await?;
        parse_response(resp, &[StatusCode::OK]).await
    }

    pub async fn shutdown_daemon(&self) -> Result<Value> {
        let resp = self
            .client
            .post(format!("{}/v1/daemon/shutdown", self.base_url))
            .send()
            .await?;
        parse_response(resp, &[StatusCode::ACCEPTED, StatusCode::OK]).await
    }

    pub async fn create_session(&self, req: &CreateSessionRequest) -> Result<SessionSnapshot> {
        let resp = self
            .client
            .post(format!("{}/v1/sessions", self.base_url))
            .json(req)
            .send()
            .await?;
        parse_response(resp, &[StatusCode::CREATED, StatusCode::OK]).await
    }

    pub async fn list_sessions(&self) -> Result<Vec<SessionSnapshot>> {
        let resp = self
            .client
            .get(format!("{}/v1/sessions", self.base_url))
            .send()
            .await?;
        parse_response(resp, &[StatusCode::OK]).await
    }

    pub async fn get_session(&self, id: &str) -> Result<SessionSnapshot> {
        let resp = self
            .client
            .get(format!("{}/v1/sessions/{id}", self.base_url))
            .send()
            .await?;
        parse_response(resp, &[StatusCode::OK]).await
    }

    pub async fn get_logs(&self, id: &str, tail: usize, events_only: bool) -> Result<Vec<Value>> {
        let (entries, _) = self
            .get_logs_with_offset(id, tail, None, events_only)
            .await?;
        Ok(entries)
    }

    pub async fn get_logs_with_offset(
        &self,
        id: &str,
        tail: usize,
        offset: Option<u64>,
        events_only: bool,
    ) -> Result<(Vec<Value>, u64)> {
        let mut params = vec![
            ("tail", tail.to_string()),
            ("events_only", events_only.to_string()),
        ];
        if let Some(pos) = offset {
            params.push(("offset", pos.to_string()));
        }
        let resp = self
            .client
            .get(format!("{}/v1/sessions/{id}/logs", self.base_url))
            .query(&params)
            .send()
            .await?;
        let next_offset = resp
            .headers()
            .get("x-log-offset")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let entries = parse_response(resp, &[StatusCode::OK]).await?;
        Ok((entries, next_offset))
    }

    pub async fn submit_prompt(&self, id: &str, text: String) -> Result<PromptAcceptedResponse> {
        let resp = self
            .client
            .post(format!("{}/v1/sessions/{id}/prompt", self.base_url))
            .json(&PromptRequest { text })
            .send()
            .await?;
        parse_response(resp, &[StatusCode::ACCEPTED, StatusCode::OK]).await
    }

    pub async fn cancel_session(&self, id: &str) -> Result<Value> {
        let resp = self
            .client
            .post(format!("{}/v1/sessions/{id}/cancel", self.base_url))
            .send()
            .await?;
        parse_response(resp, &[StatusCode::ACCEPTED, StatusCode::OK]).await
    }

    pub async fn resolve_permission(
        &self,
        id: &str,
        request_id: &str,
        req: &ResolvePermissionRequest,
    ) -> Result<Value> {
        let resp = self
            .client
            .post(format!(
                "{}/v1/sessions/{id}/permissions/{request_id}",
                self.base_url
            ))
            .json(req)
            .send()
            .await?;
        parse_response(resp, &[StatusCode::OK]).await
    }

    pub async fn stop_session(&self, id: &str) -> Result<Value> {
        let resp = self
            .client
            .delete(format!("{}/v1/sessions/{id}", self.base_url))
            .send()
            .await?;
        parse_response(resp, &[StatusCode::OK]).await
    }
}

async fn parse_response<T: DeserializeOwned>(resp: Response, expected: &[StatusCode]) -> Result<T> {
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !expected.contains(&status) {
        bail!("request failed with HTTP {status}: {body}");
    }
    serde_json::from_str(&body)
        .with_context(|| format!("failed to parse JSON response ({status}): {body}"))
}
