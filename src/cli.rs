use std::collections::{BTreeMap, HashMap};
use std::io::{IsTerminal, Read};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};

use crate::autostart::{ensure_daemon_running, probe_unix_health};
use crate::client::BridgeClient;
use crate::config::{
    CallbackConfig, PermissionPolicy, default_unix_socket_path, load_default_or_file,
};
use crate::events::EventPayload;
use crate::session::{
    CreateSessionRequest, ResolvePermissionRequest, SessionSnapshot, SessionStatus,
};

#[derive(Debug, Parser)]
#[command(
    name = "acp",
    version,
    about = "Asynchronous ACP stdio bridge daemon and CLI"
)]
pub struct Cli {
    #[arg(
        long,
        global = true,
        env = "ACP_HELM_UNIX_SOCKET",
        help = "Unix domain socket path (defaults to $XDG_RUNTIME_DIR/acp-helm.sock)"
    )]
    pub unix_socket: Option<PathBuf>,
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, clap::Args)]
pub struct ClientOpts {
    #[arg(
        long,
        env = "ACP_HELM_ENDPOINT",
        help = "Daemon HTTP base URL (e.g. http://127.0.0.1:7788)"
    )]
    pub endpoint: Option<String>,
    #[arg(long, help = "Output raw JSON for scripting and agent consumption")]
    pub json: bool,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    #[command(about = "Run the local bridge daemon")]
    Serve(ServeArgs),
    #[command(about = "Create and initialize a new ACP session")]
    New(NewArgs),
    #[command(about = "Submit a prompt to a session (non-blocking by default)")]
    Prompt(PromptArgs),
    #[command(about = "Show detailed status for a session")]
    Status(SessionIdArgs),
    #[command(about = "Read or follow NDJSON transcript logs for a session")]
    Logs(LogsArgs),
    #[command(about = "Resolve a pending permission request")]
    Approve(ApproveArgs),
    #[command(about = "Send session/cancel to interrupt the active prompt")]
    Cancel(SessionIdArgs),
    #[command(about = "Gracefully stop a session and clean up its process group")]
    Stop(SessionIdArgs),
    #[command(about = "List active sessions")]
    Ls(LsArgs),
    #[command(about = "Inspect or stop the local background daemon")]
    Daemon(DaemonArgs),
}

#[derive(Debug, clap::Args)]
pub struct DaemonArgs {
    #[command(subcommand)]
    pub action: DaemonAction,
}

#[derive(Debug, Subcommand)]
pub enum DaemonAction {
    #[command(about = "Show status of the local daemon")]
    Status(ClientOpts),
    #[command(about = "Gracefully stop the local daemon")]
    Stop(ClientOpts),
}

#[derive(Debug, clap::Args)]
pub struct ServeArgs {
    #[arg(long, help = "Path to TOML configuration file")]
    pub config: Option<PathBuf>,
    #[arg(
        long,
        env = "ACP_HELM_BIND",
        help = "Loopback TCP bind address (e.g. 127.0.0.1:7788); disables default Unix socket"
    )]
    pub bind: Option<String>,
    #[arg(long, help = "Directory for per-session NDJSON transcript logs")]
    pub log_dir: Option<PathBuf>,
    #[arg(long, help = "Default generic webhook callback URL")]
    pub webhook_url: Option<String>,
    #[arg(long, help = "Env var holding bearer token for the default webhook")]
    pub webhook_token_env: Option<String>,
    #[arg(
        long,
        help = "Command to invoke on high-signal events (event JSON piped to stdin)"
    )]
    pub exec_command: Option<String>,
    #[arg(
        long = "exec-arg",
        allow_hyphen_values = true,
        help = "Extra argument for --exec-command (repeatable)"
    )]
    pub exec_args: Vec<String>,
    #[arg(long, help = "Timeout in ms for exec callback command")]
    pub exec_timeout_ms: Option<u64>,
    #[arg(
        long,
        env = "ACP_HELM_IDLE_TIMEOUT_SECS",
        help = "Exit automatically after SECS idle with zero active sessions"
    )]
    pub idle_timeout: Option<u64>,
    #[arg(long, env = "ACP_HELM_IDLE_TIMEOUT_MS", hide = true)]
    pub idle_timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum CliPermissionPolicy {
    Ask,
    AutoApprove,
    AutoDeny,
}

impl From<CliPermissionPolicy> for PermissionPolicy {
    fn from(value: CliPermissionPolicy) -> Self {
        match value {
            CliPermissionPolicy::Ask => Self::Ask,
            CliPermissionPolicy::AutoApprove => Self::AutoApprove,
            CliPermissionPolicy::AutoDeny => Self::AutoDeny,
        }
    }
}

#[derive(Debug, clap::Args)]
pub struct NewArgs {
    #[command(flatten)]
    pub client: ClientOpts,
    #[arg(short = 'n', long, help = "Optional human-friendly session alias")]
    pub name: Option<String>,
    #[arg(
        long,
        help = "ACP command executable (alternative to trailing '-- <CMD> [ARGS...]')"
    )]
    pub command: Option<String>,
    #[arg(
        long = "arg",
        allow_hyphen_values = true,
        help = "Extra argument for --command (repeatable)"
    )]
    pub args: Vec<String>,
    #[arg(
        long,
        default_value = ".",
        help = "Working directory for the ACP subprocess"
    )]
    pub cwd: PathBuf,
    #[arg(long, help = "Existing ACP session ID to resume via session/load")]
    pub load_session_id: Option<String>,
    #[arg(long, value_enum, help = "Permission handling policy for this session")]
    pub permission_policy: Option<CliPermissionPolicy>,
    #[arg(long, help = "Seconds before unanswered permission auto-cancels")]
    pub permission_timeout_secs: Option<u64>,
    #[arg(long, help = "Seconds without updates before emitting stalled alert")]
    pub stall_timeout_secs: Option<u64>,
    #[arg(long, help = "Override webhook callback URL for this session")]
    pub webhook_url: Option<String>,
    #[arg(
        long,
        help = "Override webhook bearer token env var name for this session"
    )]
    pub webhook_token_env: Option<String>,
    #[arg(
        long,
        env = "ACP_HELM_NO_AUTOSTART",
        help = "Do not auto-start the local daemon if it is not running"
    )]
    pub no_autostart: bool,
    #[arg(
        trailing_var_arg = true,
        allow_hyphen_values = true,
        value_name = "COMMAND [ARGS...]",
        help = "ACP command and arguments passed after '--'"
    )]
    pub cmd: Vec<String>,
}

#[derive(Debug, clap::Args)]
pub struct PromptArgs {
    #[command(flatten)]
    pub client: ClientOpts,
    #[arg(help = "Session ID, unique ID prefix, or alias")]
    pub session_id: String,
    #[arg(
        conflicts_with = "file",
        help = "Prompt text, or '-' to read from stdin"
    )]
    pub text: Option<String>,
    #[arg(
        short = 'f',
        long,
        conflicts_with = "text",
        help = "Read prompt text from a file"
    )]
    pub file: Option<PathBuf>,
    #[arg(
        short = 'w',
        long,
        num_args = 0..=1,
        default_missing_value = "30",
        value_name = "SECS",
        help = "Wait up to SECS seconds (default 30) for completion or permission prompt"
    )]
    pub wait: Option<u64>,
}

#[derive(Debug, clap::Args)]
pub struct SessionIdArgs {
    #[command(flatten)]
    pub client: ClientOpts,
    #[arg(help = "Session ID, unique ID prefix, or alias")]
    pub session_id: String,
}

#[derive(Debug, clap::Args)]
pub struct LogsArgs {
    #[command(flatten)]
    pub client: ClientOpts,
    #[arg(help = "Session ID, unique ID prefix, or alias")]
    pub session_id: String,
    #[arg(long, default_value_t = 50, help = "Number of trailing records to show")]
    pub tail: usize,
    #[arg(long, help = "Show only high-signal bridge events")]
    pub events_only: bool,
    #[arg(short = 'f', long, help = "Follow log output as new lines arrive")]
    pub follow: bool,
}

#[derive(Debug, clap::Args)]
pub struct ApproveArgs {
    #[command(flatten)]
    pub client: ClientOpts,
    #[arg(help = "Session ID, unique ID prefix, or alias")]
    pub session_id: String,
    #[arg(help = "Permission request ID (omit when only one request is pending)")]
    pub request_id: Option<String>,
    #[arg(
        short = 'y',
        long,
        group = "decision",
        help = "Approve once (selects allow_once, falling back to allow_always)"
    )]
    pub allow: bool,
    #[arg(
        long,
        group = "decision",
        help = "Approve always (selects allow_always, falling back to allow_once)"
    )]
    pub always: bool,
    #[arg(
        short = 'n',
        long,
        group = "decision",
        help = "Deny once (selects reject_once, falling back to reject_always or cancel)"
    )]
    pub deny: bool,
    #[arg(long, group = "decision", help = "Cancel the permission request")]
    pub cancel: bool,
    #[arg(long, group = "decision", help = "Explicit optionId to select")]
    pub option_id: Option<String>,
}

#[derive(Debug, clap::Args)]
pub struct LsArgs {
    #[command(flatten)]
    pub client: ClientOpts,
}

pub async fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Commands::Serve(args) => {
            let (mut config, _loaded) = load_default_or_file(args.config.as_deref())?;
            if let Some(sock) = cli.unix_socket {
                config.unix_socket = Some(sock);
            } else if let Some(bind) = args.bind {
                config.unix_socket = None;
                config.bind = bind;
            } else if config.unix_socket.is_none() && config.bind == "127.0.0.1:0" {
                config.unix_socket = Some(default_unix_socket_path());
            }
            if let Some(log_dir) = args.log_dir {
                config.log_dir = log_dir;
            }
            if let Some(secs) = args.idle_timeout {
                config.idle_timeout_secs = Some(secs);
            }
            if let Some(ms) = args.idle_timeout_ms {
                config.idle_timeout_ms = Some(ms);
            }
            let mut cli_callbacks = Vec::new();
            if let Some(url) = args.webhook_url {
                cli_callbacks.push(CallbackConfig::Webhook {
                    url,
                    bearer_token_env: args.webhook_token_env,
                    headers: BTreeMap::new(),
                    body_template: None,
                });
            }
            if let Some(command) = args.exec_command {
                cli_callbacks.push(CallbackConfig::Exec {
                    command,
                    args: args.exec_args,
                    timeout_ms: args.exec_timeout_ms.unwrap_or(10_000),
                });
            }
            if !cli_callbacks.is_empty() {
                config.callbacks = cli_callbacks;
            }
            crate::server::serve(config).await
        }
        Commands::New(args) => {
            if args.client.endpoint.is_none() && !args.no_autostart {
                let target_socket = cli
                    .unix_socket
                    .clone()
                    .unwrap_or_else(default_unix_socket_path);
                ensure_daemon_running(&target_socket).await?;
            }
            let client = build_client(args.client.endpoint.as_deref(), cli.unix_socket.as_deref())?;
            let (command, cmd_args) = resolve_new_command(args.command, args.args, args.cmd)?;
            let cwd = resolve_cwd(&args.cwd)?;
            let req = CreateSessionRequest {
                name: args.name,
                command,
                args: cmd_args,
                cwd: cwd.display().to_string(),
                env: HashMap::new(),
                load_session_id: args.load_session_id,
                permission_policy: args.permission_policy.map(Into::into),
                permission_timeout_secs: args.permission_timeout_secs,
                stall_timeout_secs: args.stall_timeout_secs,
                stall_timeout_ms: None,
                plan_debounce_ms: None,
                tool_failure_threshold: None,
                callback: None,
                webhook_url: args.webhook_url,
                webhook_token_env: args.webhook_token_env,
            };
            let snap = client.create_session(&req).await?;
            if args.client.json {
                print_json(&snap)?;
            } else {
                let alias = snap
                    .name
                    .as_deref()
                    .map(|n| format!(", name={n}"))
                    .unwrap_or_default();
                println!(
                    "created session {}{} (acp_session_id={}, status={}, transcript={})",
                    snap.id,
                    alias,
                    snap.acp_session_id,
                    snap.status.as_str(),
                    snap.transcript_path
                );
            }
            Ok(())
        }
        Commands::Prompt(args) => {
            let text = read_prompt_text(args.text, args.file)?;
            let client = build_client(args.client.endpoint.as_deref(), cli.unix_socket.as_deref())?;
            let resp = client.submit_prompt(&args.session_id, text).await?;
            if let Some(wait_secs) = args.wait {
                wait_for_prompt(&client, &resp.session_id, &resp.prompt_id, wait_secs, args.client.json).await
            } else if args.client.json {
                print_json(&resp)
            } else {
                println!(
                    "accepted prompt {} for session {} (status={})",
                    resp.prompt_id,
                    resp.session_id,
                    resp.status.as_str()
                );
                Ok(())
            }
        }
        Commands::Status(args) => {
            let client = build_client(args.client.endpoint.as_deref(), cli.unix_socket.as_deref())?;
            let snap = client.get_session(&args.session_id).await?;
            if args.client.json {
                print_json(&snap)?;
            } else {
                print_session_detail(&snap);
            }
            Ok(())
        }
        Commands::Logs(args) => {
            let client = build_client(args.client.endpoint.as_deref(), cli.unix_socket.as_deref())?;
            if args.follow {
                follow_logs(&client, &args.session_id, args.tail, args.events_only).await
            } else {
                let entries = client
                    .get_logs(&args.session_id, args.tail, args.events_only)
                    .await?;
                if args.client.json {
                    print_json(&entries)?;
                } else {
                    for entry in entries {
                        println!("{}", serde_json::to_string(&entry)?);
                    }
                }
                Ok(())
            }
        }
        Commands::Approve(args) => {
            if !args.allow
                && !args.always
                && !args.deny
                && !args.cancel
                && args.option_id.is_none()
            {
                bail!("must specify one of --allow, --always, --deny, --cancel, or --option-id");
            }
            let client = build_client(args.client.endpoint.as_deref(), cli.unix_socket.as_deref())?;
            let snap = client.get_session(&args.session_id).await?;
            let pending = resolve_pending_permission(&snap, args.request_id.as_deref())?;
            let req = resolve_permission_decision(&args, pending)?;
            let resp = client
                .resolve_permission(&snap.id, &pending.request_id, &req)
                .await?;
            if args.client.json {
                print_json(&resp)?;
            } else {
                println!(
                    "resolved permission {} on session {}",
                    pending.request_id, snap.id
                );
            }
            Ok(())
        }
        Commands::Cancel(args) => {
            let client = build_client(args.client.endpoint.as_deref(), cli.unix_socket.as_deref())?;
            let resp = client.cancel_session(&args.session_id).await?;
            if args.client.json {
                print_json(&resp)?;
            } else {
                println!("cancel sent to session {}", args.session_id);
            }
            Ok(())
        }
        Commands::Stop(args) => {
            let client = build_client(args.client.endpoint.as_deref(), cli.unix_socket.as_deref())?;
            let resp = client.stop_session(&args.session_id).await?;
            if args.client.json {
                print_json(&resp)?;
            } else {
                println!("stopped session {}", args.session_id);
            }
            Ok(())
        }
        Commands::Ls(args) => {
            if args.client.endpoint.is_none() {
                let target_socket = cli
                    .unix_socket
                    .clone()
                    .unwrap_or_else(default_unix_socket_path);
                if probe_unix_health(&target_socket, Duration::from_millis(200))
                    .await
                    .is_none()
                {
                    if args.client.json {
                        println!("[]");
                    } else {
                        println!("no active sessions");
                    }
                    return Ok(());
                }
            }
            let client = build_client(args.client.endpoint.as_deref(), cli.unix_socket.as_deref())?;
            let sessions = client.list_sessions().await?;
            if args.client.json {
                print_json(&sessions)?;
            } else if sessions.is_empty() {
                println!("no active sessions");
            } else {
                println!(
                    "{:<12} {:<16} {:<19} {:<10} COMMAND",
                    "ID", "NAME", "STATUS", "ELAPSED_MS"
                );
                for s in sessions {
                    let short_id = short_session_id(&s.id);
                    let name = s.name.as_deref().unwrap_or("-");
                    println!(
                        "{:<12} {:<16} {:<19} {:<10} {}",
                        short_id,
                        name,
                        s.status.as_str(),
                        s.elapsed_ms,
                        s.command
                    );
                }
            }
            Ok(())
        }
        Commands::Daemon(args) => match args.action {
            DaemonAction::Status(opts) => {
                if let Some(url) = opts.endpoint.as_deref() {
                    let client = BridgeClient::tcp(url)?;
                    match client.health().await {
                        Ok(info) => {
                            if opts.json {
                                print_json(&info)?;
                            } else {
                                println!(
                                    "running (pid={}, version={}, sessions={}, uptime_ms={}, log_dir={})",
                                    info.pid, info.version, info.session_count, info.uptime_ms, info.log_dir
                                );
                            }
                        }
                        Err(_) => {
                            if opts.json {
                                print_json(&serde_json::json!({ "running": false, "endpoint": url }))?;
                            } else {
                                println!("daemon is not running ({url})");
                            }
                        }
                    }
                } else {
                    let target_socket = cli
                        .unix_socket
                        .clone()
                        .unwrap_or_else(default_unix_socket_path);
                    match probe_unix_health(&target_socket, Duration::from_millis(250)).await {
                        Some(info) => {
                            if opts.json {
                                print_json(&info)?;
                            } else {
                                println!(
                                    "running (pid={}, version={}, sessions={}, uptime_ms={}, socket={}, log_dir={})",
                                    info.pid,
                                    info.version,
                                    info.session_count,
                                    info.uptime_ms,
                                    target_socket.display(),
                                    info.log_dir
                                );
                            }
                        }
                        None => {
                            if opts.json {
                                print_json(&serde_json::json!({
                                    "running": false,
                                    "socket": target_socket.display().to_string(),
                                }))?;
                            } else {
                                println!("daemon is not running ({})", target_socket.display());
                            }
                        }
                    }
                }
                Ok(())
            }
            DaemonAction::Stop(opts) => {
                let target_socket = if opts.endpoint.is_none() {
                    Some(
                        cli.unix_socket
                            .clone()
                            .unwrap_or_else(default_unix_socket_path),
                    )
                } else {
                    None
                };
                if let Some(ref sock) = target_socket
                    && probe_unix_health(sock, Duration::from_millis(250))
                        .await
                        .is_none()
                {
                    if opts.json {
                        print_json(&serde_json::json!({ "status": "not_running" }))?;
                    } else {
                        println!("daemon is not running");
                    }
                    return Ok(());
                }
                let client = build_client(opts.endpoint.as_deref(), target_socket.as_deref())?;
                let resp = client.shutdown_daemon().await?;
                if let Some(ref sock) = target_socket {
                    let deadline = Instant::now() + Duration::from_secs(3);
                    while sock.exists() && Instant::now() < deadline {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
                if opts.json {
                    print_json(&resp)?;
                } else {
                    println!("daemon stopped");
                }
                Ok(())
            }
        },
    }
}

fn resolve_new_command(
    command: Option<String>,
    args: Vec<String>,
    trailing: Vec<String>,
) -> Result<(String, Vec<String>)> {
    match (command, trailing.is_empty()) {
        (Some(_), false) => {
            bail!("specify either --command or trailing '-- <CMD> [ARGS...]', not both")
        }
        (Some(cmd), true) => Ok((cmd, args)),
        (None, false) => {
            if !args.is_empty() {
                bail!("--arg can only be used with --command; pass arguments after '--' instead");
            }
            let mut iter = trailing.into_iter();
            let cmd = iter.next().unwrap();
            Ok((cmd, iter.collect()))
        }
        (None, true) => bail!("missing ACP command: pass '--command <CMD>' or '-- <CMD> [ARGS...]'"),
    }
}

fn resolve_cwd(cwd: &Path) -> Result<PathBuf> {
    let abs = if cwd.is_absolute() {
        cwd.to_path_buf()
    } else {
        std::env::current_dir()?.join(cwd)
    };
    Ok(std::fs::canonicalize(&abs).unwrap_or(abs))
}

fn read_prompt_text(text: Option<String>, file: Option<PathBuf>) -> Result<String> {
    let raw = if let Some(path) = file {
        std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read prompt file: {}", path.display()))?
    } else if let Some(t) = text {
        if t == "-" {
            let mut buf = String::new();
            std::io::stdin()
                .read_to_string(&mut buf)
                .context("failed to read prompt from stdin")?;
            buf
        } else {
            t
        }
    } else if !std::io::stdin().is_terminal() {
        let mut buf = String::new();
        std::io::stdin()
            .read_to_string(&mut buf)
            .context("failed to read prompt from stdin")?;
        buf
    } else {
        bail!("missing prompt text: pass <TEXT>, '-' (stdin), or --file <PATH>");
    };

    if raw.trim().is_empty() {
        bail!("prompt text must not be empty");
    }
    Ok(raw)
}

async fn wait_for_prompt(
    client: &BridgeClient,
    session_id: &str,
    prompt_id: &str,
    wait_secs: u64,
    as_json: bool,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(wait_secs);
    loop {
        let snap = client.get_session(session_id).await?;
        if let Some(finished) = snap.recent_events.iter().rev().find(|ev| {
            matches!(
                &ev.payload,
                EventPayload::PromptFinished { prompt_id: pid, .. } if pid == prompt_id
            )
        }) {
            if as_json {
                print_json(finished)?;
            } else {
                println!("{}", finished.summary);
                if let EventPayload::PromptFinished {
                    final_message_summary,
                    ..
                } = &finished.payload
                    && !final_message_summary.is_empty()
                {
                    println!("{final_message_summary}");
                }
            }
            return Ok(());
        }
        if snap.status == SessionStatus::WaitingPermission {
            if as_json {
                print_json(&serde_json::json!({
                    "session_id": snap.id,
                    "prompt_id": prompt_id,
                    "status": snap.status,
                    "pending_permissions": snap.pending_permissions,
                }))?;
            } else {
                println!("session {} is waiting for permission:", snap.id);
                for p in &snap.pending_permissions {
                    let opts: Vec<&str> =
                        p.options.iter().map(|o| o.option_id.as_str()).collect();
                    println!(
                        "  {} ({}) options=[{}]",
                        p.request_id,
                        p.tool_title.as_deref().unwrap_or("action"),
                        opts.join(", ")
                    );
                }
                println!("hint: acp approve {} --allow", short_session_id(&snap.id));
            }
            return Ok(());
        }
        if snap.status == SessionStatus::Exited {
            if as_json {
                print_json(&snap)?;
            } else {
                println!("session {} exited while running prompt {}", snap.id, prompt_id);
            }
            return Ok(());
        }
        if Instant::now() >= deadline {
            if as_json {
                print_json(&serde_json::json!({
                    "session_id": snap.id,
                    "prompt_id": prompt_id,
                    "status": snap.status,
                    "wait_result": "timeout",
                }))?;
            } else {
                println!(
                    "prompt {} still running after {}s (session={}, status={})",
                    prompt_id,
                    wait_secs,
                    snap.id,
                    snap.status.as_str()
                );
            }
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn follow_logs(
    client: &BridgeClient,
    selector: &str,
    tail: usize,
    events_only: bool,
) -> Result<()> {
    let (initial, mut offset) = client
        .get_logs_with_offset(selector, tail, None, events_only)
        .await?;
    for entry in initial {
        println!("{}", serde_json::to_string(&entry)?);
    }

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => return Ok(()),
            () = tokio::time::sleep(Duration::from_millis(150)) => {}
        }
        match client
            .get_logs_with_offset(selector, tail, Some(offset), events_only)
            .await
        {
            Ok((entries, next_offset)) => {
                let got_new = !entries.is_empty();
                for entry in entries {
                    println!("{}", serde_json::to_string(&entry)?);
                }
                offset = next_offset;
                if !got_new {
                    match client.get_session(selector).await {
                        Ok(snap) if snap.status == SessionStatus::Exited => return Ok(()),
                        Err(_) => return Ok(()),
                        _ => {}
                    }
                }
            }
            Err(_) => return Ok(()),
        }
    }
}

fn resolve_pending_permission<'a>(
    snap: &'a SessionSnapshot,
    request_id: Option<&str>,
) -> Result<&'a crate::session::PendingPermissionSnapshot> {
    if let Some(req_id) = request_id {
        if let Some(exact) = snap
            .pending_permissions
            .iter()
            .find(|p| p.request_id == req_id)
        {
            return Ok(exact);
        }
        let matches: Vec<_> = snap
            .pending_permissions
            .iter()
            .filter(|p| {
                p.request_id.starts_with(req_id)
                    || p.request_id
                        .strip_prefix("perm_")
                        .is_some_and(|hex| hex.starts_with(req_id))
            })
            .collect();
        match matches.len() {
            0 => bail!(
                "no pending permission matching '{req_id}' on session {}",
                snap.id
            ),
            1 => Ok(matches[0]),
            _ => bail!("ambiguous permission request ID prefix '{req_id}'"),
        }
    } else {
        match snap.pending_permissions.len() {
            0 => bail!("no pending permission requests on session {}", snap.id),
            1 => Ok(&snap.pending_permissions[0]),
            _ => {
                let list: Vec<String> = snap
                    .pending_permissions
                    .iter()
                    .map(|p| {
                        format!(
                            "{} ({})",
                            p.request_id,
                            p.tool_title.as_deref().unwrap_or("action")
                        )
                    })
                    .collect();
                bail!(
                    "multiple pending permissions on session {}; specify <REQUEST_ID>: {}",
                    snap.id,
                    list.join(", ")
                )
            }
        }
    }
}

fn resolve_permission_decision(
    args: &ApproveArgs,
    pending: &crate::session::PendingPermissionSnapshot,
) -> Result<ResolvePermissionRequest> {
    if args.cancel {
        return Ok(ResolvePermissionRequest {
            option_id: None,
            cancel: true,
        });
    }
    if let Some(opt) = args.option_id.clone() {
        return Ok(ResolvePermissionRequest {
            option_id: Some(opt),
            cancel: false,
        });
    }
    let pick = |kinds: &[&str]| -> Option<String> {
        for kind in kinds {
            if let Some(opt) = pending.options.iter().find(|o| o.kind == *kind) {
                return Some(opt.option_id.clone());
            }
        }
        None
    };
    if args.allow {
        if let Some(opt) = pick(&["allow_once", "allow_always"]) {
            return Ok(ResolvePermissionRequest {
                option_id: Some(opt),
                cancel: false,
            });
        }
        bail!(
            "no allow option found for permission {}",
            pending.request_id
        );
    }
    if args.always {
        if let Some(opt) = pick(&["allow_always", "allow_once"]) {
            return Ok(ResolvePermissionRequest {
                option_id: Some(opt),
                cancel: false,
            });
        }
        bail!(
            "no allow option found for permission {}",
            pending.request_id
        );
    }
    if args.deny {
        if let Some(opt) = pick(&["reject_once", "reject_always"]) {
            return Ok(ResolvePermissionRequest {
                option_id: Some(opt),
                cancel: false,
            });
        }
        return Ok(ResolvePermissionRequest {
            option_id: None,
            cancel: true,
        });
    }
    bail!("must specify one of --allow, --always, --deny, --cancel, or --option-id")
}

fn build_client(endpoint: Option<&str>, unix_socket: Option<&Path>) -> Result<BridgeClient> {
    if let Some(path) = unix_socket {
        BridgeClient::unix(path)
    } else if let Some(url) = endpoint {
        BridgeClient::tcp(url)
    } else {
        BridgeClient::unix(&default_unix_socket_path())
    }
}

fn short_session_id(id: &str) -> &str {
    if id.len() > 12 { &id[..12] } else { id }
}

fn print_json<T: serde::Serialize>(val: &T) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(val)?);
    Ok(())
}

fn print_session_detail(snap: &SessionSnapshot) {
    println!("session:        {}", snap.id);
    if let Some(name) = snap.name.as_deref() {
        println!("name:           {name}");
    }
    println!("acp_session_id: {}", snap.acp_session_id);
    println!("status:         {}", snap.status.as_str());
    println!("command:        {} {}", snap.command, snap.args.join(" "));
    println!("cwd:            {}", snap.cwd);
    println!("elapsed_ms:     {}", snap.elapsed_ms);
    println!("transcript:     {}", snap.transcript_path);
    if !snap.plan.is_empty() {
        println!("plan:");
        for entry in &snap.plan {
            println!("  [{}] {}", entry.status, entry.content);
        }
    }
    if !snap.pending_permissions.is_empty() {
        println!("pending_permissions:");
        for p in &snap.pending_permissions {
            println!(
                "  {} ({})",
                p.request_id,
                p.tool_title.as_deref().unwrap_or("action")
            );
        }
    }
    if !snap.active_tools.is_empty() {
        println!("active_tools:");
        for t in &snap.active_tools {
            println!(
                "  {} [{}] {}",
                t.tool_call_id,
                t.status,
                t.title.as_deref().unwrap_or("")
            );
        }
    }
    if !snap.recent_events.is_empty() {
        println!("recent_events:");
        for ev in &snap.recent_events {
            println!(
                "  {} {} {}",
                ev.timestamp.to_rfc3339(),
                ev.event_type.as_str(),
                ev.summary
            );
        }
    }
}
