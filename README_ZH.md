# acp-helm (`acp`)

轻量级 **ACP（Agent Client Protocol）异步桥接守护进程与 CLI 工具**，用于让上层编排 Agent 非阻塞地驱动并监管本地 ACP stdio Agent（JSON-RPC 2.0 NDJSON），避免调用方阻塞等待或被海量 token 流淹没。

## 特性

- **单二进制实现**：Rust Edition 2024，`unsafe_code = "forbid"`。
- **严格回环控制口**：仅允许绑定回环地址（默认 `127.0.0.1:0` 或 `[::1]:port`）或 Unix Domain Socket，非回环地址直接拒绝绑定。
- **独立进程组管理**：子进程在独立进程组运行，会话销毁、异常崩溃或守护进程收到 `SIGINT`/`SIGTERM` 时自动清理进程组（SIGTERM → SIGKILL），不留孤儿/僵尸进程。
- **完整 ACP stdio 流程**：`initialize` → `session/new`（支持 `session/load`）→ 异步 `session/prompt`（立即返回 `202 Accepted`）→ `session/update` → `session/request_permission` → `session/cancel`。
- **高信噪比事件过滤**：本地聚合 `agent_message_chunk` / `agent_thought_chunk`，原始事件按行写入可轮转 NDJSON 日志，仅推送 6 类高价值事件：
  1. `permission_requested`（立即推送）
  2. `plan_updated`（防抖合并）
  3. `tool_failed`（失败或连续失败达阈值）
  4. `stalled`（停滞告警，恢复前仅触发一次）
  5. `prompt_finished`（`completed` / `cancelled` / `failed`）
  6. `agent_exited`（异常退出及 stderr 尾部）
- **通用事件通知机制（指数退避重试 + 幂等键）**：
  - **Webhook（`type = "webhook"`）**：支持 `url`、`bearer_token_env`（仅从环境变量读取，严禁落盘或打印）、自定义静态 `headers`，以及可选轻量 `body_template`（支持 `{{event_id}}`、`{{event_type}}`、`{{session_id}}`、`{{timestamp}}`、`{{summary}}`、`{{short_text}}`、`{{payload}}`、`{{event}}`；未设置时发送默认 JSON 事件体）。
  - **Exec（`type = "exec"`）**：配置 `command` + `args` + `timeout_ms`，触发高信噪比事件时将事件 JSON 写入子进程 stdin，失败或超时不影响主流程。
  - **Log-only（`type = "log_only"`）**：默认模式，仅写入本地 NDJSON 日志。

## 安装

```bash
cargo install acp-helm
```

## 快速开始

默认使用 `$XDG_RUNTIME_DIR/acp-helm.sock`（回退 `/tmp/acp-helm-$UID.sock`），并自动读取 `$XDG_CONFIG_HOME/acp-helm/config.toml`（回退 `~/.config/acp-helm/config.toml`）。

直接运行 `acp new` 即可自动在后台拉起守护进程（无感常驻：文件锁防并发竞态、脱离终端管道与进程组、无会话空闲 600s 自动退出；可通过 `--no-autostart` / `ACP_HELM_NO_AUTOSTART=1` 关闭）。`acp ls` 不会为了查空列表白起进程。

```bash
# 直接创建会话（未启动 daemon 时自动拉起；--cwd 默认为 .）
acp new --name worker --webhook-url http://127.0.0.1:9000/hook --webhook-token-env MY_HOOK_TOKEN -- dsh acp

# 可选：显式管理守护进程
acp serve
acp daemon status
acp daemon stop

# 异步提交 prompt（支持位置文本、'-' 读 stdin、--file <PATH>，以及可选 --wait [SECS]）
acp prompt worker "执行检查"
acp prompt worker --file task.md
cat task.md | acp prompt worker - --wait 30

# 支持完整 ID、唯一短前缀或别名
acp ls
acp status worker
acp logs worker --events-only
acp logs worker -f
acp approve worker --allow
acp cancel worker
acp stop worker
```

## TOML 配置示例

```toml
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

## HTTP 控制口

- `GET /health`
- `POST /v1/sessions`（`201`）
- `GET /v1/sessions`（`200`）
- `GET /v1/sessions/{id}`（`200`）
- `GET /v1/sessions/{id}/logs?tail=50&offset=<BYTE>&events_only=false`（`200`，返回 `X-Log-Offset`）
- `POST /v1/sessions/{id}/prompt`（`202`）
- `POST /v1/sessions/{id}/cancel`（`202`）
- `POST /v1/sessions/{id}/permissions/{request_id}`（`200`）
- `DELETE /v1/sessions/{id}`（`200`）

## 测试与检查

```bash
cargo test
cargo clippy --all-targets -- -D warnings
```
