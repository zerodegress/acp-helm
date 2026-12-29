# acp-helm

Lightweight asynchronous bridge daemon and CLI for driving local **Agent Client Protocol (ACP)** stdio agents (JSON-RPC 2.0 NDJSON) without blocking orchestrators or flooding them with token chunks.

## Features

- **Single binary** (`acp`) with Rust Edition 2024 and `#![forbid(unsafe_code)]`.
- **Loopback-only control plane**: TCP loopback (`127.0.0.1:0` / `[::1]:port`) or Unix Domain Socket; non-loopback bind addresses are rejected.
- **Process group isolation**: Each ACP child runs in its own process group and is cleanly terminated (SIGTERM → SIGKILL) on session stop, crash, or daemon shutdown.
- **Full ACP stdio lifecycle**: `initialize` → `session/new` (or `session/load`) → async `session/prompt` (`202 Accepted`) → `session/update` → `session/request_permission` → `session/cancel`.
- **High-signal event filtering**: Aggregates `agent_message_chunk` / `agent_thought_chunk` locally, persists raw NDJSON transcripts with rotation, and emits only:
  1. `permission_requested`
  2. `plan_updated` (debounced)
  3. `tool_failed`
  4. `stalled` (single alert until recovery)
  5. `prompt_finished`
  6. `agent_exited`
- **Generic event callbacks (with retries & idempotency)**:
  - **Webhook (`type = "webhook"`)**: HTTP POST with `url`, optional `bearer_token_env` (read strictly from env, never persisted or logged), static `headers`, and optional `body_template` supporting `{{event_id}}`, `{{event_type}}`, `{{session_id}}`, `{{timestamp}}`, `{{summary}}`, `{{short_text}}`, `{{payload}}`, and `{{event}}`.
  - **Exec (`type = "exec"`)**: Spawns `command` with `args` and pipes the event JSON to stdin with configurable `timeout_ms`.
  - **Log-only (`type = "log_only"`)**: Default; writes events solely to the local NDJSON transcript.

## Installation

```bash
cargo install acp-helm
```

## Quick Start

By default, `acp` uses `$XDG_RUNTIME_DIR/acp-helm.sock` (falling back to `/tmp/acp-helm-$UID.sock`) and automatically loads `$XDG_CONFIG_HOME/acp-helm/config.toml` (falling back to `~/.config/acp-helm/config.toml`) when present.

You can run `acp new` directly without starting `acp serve` first—it safely auto-starts a detached background daemon (with an idle auto-exit timeout of 600s when no sessions remain; disable with `--no-autostart` or `ACP_HELM_NO_AUTOSTART=1`). `acp ls` never auto-starts a daemon.

```bash
# Create a session directly (auto-starts daemon if needed; --cwd defaults to '.')
acp new --name worker --webhook-url http://127.0.0.1:9000/hook --webhook-token-env MY_HOOK_TOKEN -- dsh acp

# Optional: run daemon explicitly (stays up until SIGINT/SIGTERM unless --idle-timeout is set)
acp serve
acp daemon status
acp daemon stop

# Submit prompt asynchronously (positional text, '-' for stdin, or --file <PATH>; optional --wait [SECS])
acp prompt worker "Run checks"
acp prompt worker --file task.md
cat task.md | acp prompt worker - --wait 30

# Target sessions by full ID, unique short prefix, or alias
acp ls
acp status worker
acp logs worker --events-only
acp logs worker -f
acp approve worker --allow
acp cancel worker
acp stop worker
```

## Configuration (TOML)

Pass `--config config.toml` to `acp serve`. Tokens are never stored in config files; only environment variable names are referenced via `bearer_token_env`.

```toml
bind = "127.0.0.1:0"
default_permission_policy = "ask"
default_permission_timeout_ms = 300000
default_stall_timeout_ms = 60000
default_plan_debounce_ms = 3000
default_tool_failure_threshold = 1
max_log_bytes = 10485760
max_log_files = 3

[retry]
max_attempts = 4
initial_backoff_ms = 200
max_backoff_ms = 5000

[[callbacks]]
type = "webhook"
url = "http://127.0.0.1:9000/events"
bearer_token_env = "ACP_HELM_CALLBACK_TOKEN"
headers = { X-Source = "acp-helm" }
body_template = '{"id":"{{event_id}}","type":"{{event_type}}","session":"{{session_id}}","summary":"{{summary}}"}'

[[callbacks]]
type = "exec"
command = "/usr/bin/env"
args = ["jq", "-c", "."]
timeout_ms = 5000
```

## HTTP Control Plane

- `GET /health`
- `POST /v1/sessions` → `201`
- `GET /v1/sessions` → `200`
- `GET /v1/sessions/{id}` → `200`
- `GET /v1/sessions/{id}/logs?tail=50&offset=<BYTE>&events_only=false` → `200` (returns `X-Log-Offset`)
- `POST /v1/sessions/{id}/prompt` → `202`
- `POST /v1/sessions/{id}/cancel` → `202`
- `POST /v1/sessions/{id}/permissions/{request_id}` → `200`
- `DELETE /v1/sessions/{id}` → `200`

## Verification

```bash
cargo test
cargo clippy --all-targets -- -D warnings
```
