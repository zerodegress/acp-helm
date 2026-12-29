# Changelog

## 0.2.0

- Auto-start daemon on `acp new` for local Unix sockets with exclusive `flock`, detached stdio/process group, idle auto-exit (`--idle-timeout`, default 600s when auto-started), `--no-autostart` opt-out, default `$XDG_CONFIG_HOME/acp-helm/config.toml` discovery, and `acp daemon status|stop` commands (`POST /v1/daemon/shutdown`).
- Package GitHub release archives as `.tar.zst` and enable crates.io Trusted Publishing (OIDC) in `release.yml`.

## 0.1.0

- Initial release of `acp-helm` (binary `acp`, Rust Edition 2024, `unsafe_code = "forbid"`).
- Loopback-only TCP and Unix Domain Socket HTTP control plane with matching CLI (`serve`, `new`, `prompt`, `status`, `logs`, `approve`, `cancel`, `stop`, `ls`).
- ACP stdio client transport with process group isolation, `initialize`, `session/new`, `session/load`, non-blocking `session/prompt`, `session/update`, `session/request_permission`, and `session/cancel`.
- Rotating NDJSON transcript logging and high-signal event filtering (`permission_requested`, `plan_updated`, `tool_failed`, `stalled`, `prompt_finished`, `agent_exited`).
- Generic event callback adapters: enhanced `webhook` (`url`, `bearer_token_env`, static `headers`, optional `body_template` placeholders, exponential backoff retries, `Idempotency-Key`, redacted tokens), `exec` (piping event JSON to child stdin with timeout), and `log_only`.
- Built-in mock ACP stdio server and end-to-end integration test suite.
- CLI ergonomics: default Unix socket path (`$XDG_RUNTIME_DIR/acp-helm.sock` with `/tmp/acp-helm-$UID.sock` fallback), rich `--help` text, hidden `--endpoint`/`--json` on `serve`, `new --name` / default `--cwd .` / trailing `-- <CMD> [ARGS...]` / per-session `--webhook-url` & `--webhook-token-env` overrides, unique short ID prefix resolution, `prompt` stdin (`-`) / `--file` / `--wait`, `logs -f` incremental follow, and `approve` single-pending auto-selection with `--allow`/`--always`/`--deny`/`--cancel` shortcuts.
