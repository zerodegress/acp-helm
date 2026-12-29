use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

/// Wrapper around sensitive bearer tokens that prevents accidental logging.
#[derive(Clone)]
pub struct SecretToken(String);

impl SecretToken {
    pub fn new(value: String) -> Self {
        Self(value)
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionPolicy {
    #[default]
    Ask,
    AutoApprove,
    AutoDeny,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CallbackConfig {
    Webhook {
        url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bearer_token_env: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        headers: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        body_template: Option<String>,
    },
    Exec {
        command: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        args: Vec<String>,
        #[serde(default = "default_exec_timeout_ms")]
        timeout_ms: u64,
    },
    LogOnly,
}

fn default_exec_timeout_ms() -> u64 {
    10_000
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RetryConfig {
    pub max_attempts: u32,
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            initial_backoff_ms: 200,
            max_backoff_ms: 5_000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub bind: String,
    pub unix_socket: Option<PathBuf>,
    pub log_dir: PathBuf,
    pub max_log_bytes: u64,
    pub max_log_files: usize,
    pub default_permission_policy: PermissionPolicy,
    pub default_permission_timeout_ms: u64,
    pub default_stall_timeout_ms: u64,
    pub default_plan_debounce_ms: u64,
    pub default_tool_failure_threshold: u32,
    pub init_timeout_ms: u64,
    pub shutdown_grace_ms: u64,
    pub idle_timeout_secs: Option<u64>,
    #[serde(skip)]
    pub idle_timeout_ms: Option<u64>,
    pub retry: RetryConfig,
    pub callbacks: Vec<CallbackConfig>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:0".to_string(),
            unix_socket: None,
            log_dir: std::env::temp_dir().join("acp-helm-logs"),
            max_log_bytes: 10 * 1024 * 1024,
            max_log_files: 3,
            default_permission_policy: PermissionPolicy::Ask,
            default_permission_timeout_ms: 300_000,
            default_stall_timeout_ms: 60_000,
            default_plan_debounce_ms: 3_000,
            default_tool_failure_threshold: 1,
            init_timeout_ms: 30_000,
            shutdown_grace_ms: 2_000,
            idle_timeout_secs: None,
            idle_timeout_ms: None,
            retry: RetryConfig::default(),
            callbacks: vec![CallbackConfig::LogOnly],
        }
    }
}

impl ServerConfig {
    pub fn load_from_file(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config file: {}", path.display()))?;
        let cfg: Self = toml::from_str(&content)
            .with_context(|| format!("failed to parse TOML config: {}", path.display()))?;
        Ok(cfg)
    }

    pub fn effective_idle_timeout_ms(&self) -> Option<u64> {
        self.idle_timeout_ms
            .or_else(|| self.idle_timeout_secs.map(|s| s.saturating_mul(1_000)))
            .filter(|ms| *ms > 0)
    }
}

/// Returns the default TOML config path under `$XDG_CONFIG_HOME` or `~/.config`.
pub fn default_config_path() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("XDG_CONFIG_HOME")
        && !dir.is_empty()
    {
        return Some(PathBuf::from(dir).join("acp-helm").join("config.toml"));
    }
    std::env::var_os("HOME")
        .filter(|h| !h.is_empty())
        .map(|home| PathBuf::from(home).join(".config").join("acp-helm").join("config.toml"))
}

/// Loads an explicit config file, the default XDG config if present, or defaults.
pub fn load_default_or_file(explicit: Option<&Path>) -> Result<(ServerConfig, bool)> {
    if let Some(path) = explicit {
        return Ok((ServerConfig::load_from_file(path)?, true));
    }
    if let Some(path) = default_config_path()
        && path.is_file()
    {
        return Ok((ServerConfig::load_from_file(&path)?, true));
    }
    Ok((ServerConfig::default(), false))
}

/// Returns the default Unix domain socket path for local daemon communication.
pub fn default_unix_socket_path() -> PathBuf {
    if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR")
        && !dir.is_empty()
    {
        return PathBuf::from(dir).join("acp-helm.sock");
    }
    #[cfg(unix)]
    {
        let uid = nix::unistd::geteuid();
        std::env::temp_dir().join(format!("acp-helm-{uid}.sock"))
    }
    #[cfg(not(unix))]
    {
        std::env::temp_dir().join("acp-helm.sock")
    }
}

/// Parses a bind address and rejects any non-loopback IP address.
pub fn validate_loopback_addr(bind: &str) -> Result<SocketAddr> {
    let addr: SocketAddr = bind
        .parse()
        .with_context(|| format!("invalid socket address '{bind}': expected IP:port"))?;
    if !addr.ip().is_loopback() {
        bail!("refusing to bind non-loopback address '{addr}'; only loopback addresses are allowed");
    }
    Ok(addr)
}
