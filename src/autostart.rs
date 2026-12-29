use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::config::{ServerConfig, load_default_or_file};
use crate::server::DaemonInfo;

pub const DEFAULT_AUTOSTART_IDLE_SECS: u64 = 600;

/// Probes a local Unix domain socket daemon health endpoint.
#[cfg(unix)]
pub async fn probe_unix_health(socket_path: &Path, timeout: Duration) -> Option<DaemonInfo> {
    if !socket_path.exists() {
        return None;
    }
    let client = reqwest::Client::builder()
        .unix_socket(socket_path)
        .timeout(timeout)
        .build()
        .ok()?;
    let resp = client.get("http://localhost/health").send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    resp.json::<DaemonInfo>().await.ok()
}

#[cfg(not(unix))]
pub async fn probe_unix_health(_socket_path: &Path, _timeout: Duration) -> Option<DaemonInfo> {
    None
}

/// Ensures a local Unix socket daemon is running, spawning one safely under a file lock.
#[cfg(unix)]
pub async fn ensure_daemon_running(socket_path: &Path) -> Result<()> {
    if probe_unix_health(socket_path, Duration::from_millis(250))
        .await
        .is_some()
    {
        return Ok(());
    }

    if let Some(parent) = socket_path.parent()
        && !parent.as_os_str().is_empty()
    {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("failed to create socket dir: {}", parent.display()))?;
    }

    let lock_path = lock_file_path(socket_path);
    let _lock_guard = tokio::task::spawn_blocking(move || -> Result<File> {
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .with_context(|| format!("failed to open daemon lock file: {}", lock_path.display()))?;
        file.lock()
            .with_context(|| format!("failed to acquire daemon lock: {}", lock_path.display()))?;
        Ok(file)
    })
    .await
    .context("daemon lock task panicked")??;

    if probe_unix_health(socket_path, Duration::from_millis(250))
        .await
        .is_some()
    {
        return Ok(());
    }

    if socket_path.exists() {
        let _ = tokio::fs::remove_file(socket_path).await;
    }

    let (cfg, _) = load_default_or_file(None).unwrap_or_else(|_| (ServerConfig::default(), false));
    tokio::fs::create_dir_all(&cfg.log_dir)
        .await
        .with_context(|| format!("failed to create log dir: {}", cfg.log_dir.display()))?;
    let daemon_log_path = cfg.log_dir.join("daemon.log");
    let stderr_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&daemon_log_path)
        .with_context(|| {
            format!(
                "failed to open daemon log file: {}",
                daemon_log_path.display()
            )
        })?;

    let exe = std::env::current_exe().context("failed to resolve current executable path")?;
    let mut cmd = Command::new(exe);
    cmd.arg("--unix-socket")
        .arg(socket_path)
        .arg("serve")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr_file));

    let env_idle_set = std::env::var_os("ACP_HELM_IDLE_TIMEOUT_SECS")
        .is_some_and(|v| !v.is_empty())
        || std::env::var_os("ACP_HELM_IDLE_TIMEOUT_MS").is_some_and(|v| !v.is_empty());
    if !env_idle_set && cfg.idle_timeout_secs.is_none() {
        cmd.args(["--idle-timeout", &DEFAULT_AUTOSTART_IDLE_SECS.to_string()]);
    }

    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }

    let mut child = cmd.spawn().with_context(|| {
        format!(
            "failed to auto-start daemon on unix://{}",
            socket_path.display()
        )
    })?;

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if probe_unix_health(socket_path, Duration::from_millis(200))
            .await
            .is_some()
        {
            return Ok(());
        }
        if let Some(status) = child.try_wait()? {
            bail!(
                "auto-started daemon exited early ({status}); check log at {}",
                daemon_log_path.display()
            );
        }
        if Instant::now() >= deadline {
            bail!(
                "timed out waiting for auto-started daemon on unix://{}; check log at {}",
                socket_path.display(),
                daemon_log_path.display()
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[cfg(not(unix))]
pub async fn ensure_daemon_running(_socket_path: &Path) -> Result<()> {
    bail!("auto-starting a daemon is only supported with Unix domain sockets")
}

#[cfg(unix)]
fn lock_file_path(socket_path: &Path) -> PathBuf {
    let mut name = socket_path.as_os_str().to_os_string();
    name.push(".lock");
    PathBuf::from(name)
}
