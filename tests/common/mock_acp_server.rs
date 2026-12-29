use std::io::{BufRead, Write};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};

pub fn run_grandchild() {
    if let Ok(pid_file) = std::env::var("ACP_TEST_GRANDCHILD_PID_FILE") {
        let _ = std::fs::write(pid_file, std::process::id().to_string());
    }
    loop {
        thread::sleep(Duration::from_secs(60));
    }
}

pub fn run_stdio() {
    let args: Vec<String> = std::env::args().collect();
    let scenario = args
        .windows(2)
        .find(|w| w[0] == "--scenario")
        .map(|w| w[1].as_str())
        .unwrap_or("streaming");

    let (line_tx, line_rx) = mpsc::channel::<String>();
    thread::spawn(move || {
        let stdin = std::io::stdin();
        for line in stdin.lock().lines().map_while(Result::ok) {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });

    let mut session_id = "mock_ses_1".to_string();
    let mut cancelled = false;
    let mut next_server_id: i64 = 100;

    while let Ok(raw) = line_rx.recv() {
        let Ok(msg) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let method = msg.get("method").and_then(Value::as_str);
        let id = msg.get("id").cloned();

        match method {
            Some("initialize") => {
                if let Some(req_id) = id {
                    write_json(&json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "protocolVersion": 1,
                            "agentCapabilities": {},
                            "agentInfo": { "name": "mock-acp", "version": "0.1.0" }
                        }
                    }));
                }
            }
            Some("session/new") => {
                session_id = "mock_ses_1".to_string();
                if scenario == "grandchild" {
                    spawn_grandchild();
                }
                if let Some(req_id) = id {
                    write_json(&json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": { "sessionId": session_id }
                    }));
                }
            }
            Some("session/load") => {
                if let Some(sid) = msg
                    .get("params")
                    .and_then(|p| p.get("sessionId"))
                    .and_then(Value::as_str)
                {
                    session_id = sid.to_string();
                }
                if let Some(req_id) = id {
                    write_json(&json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {}
                    }));
                }
            }
            Some("session/cancel") => {
                cancelled = true;
            }
            Some("session/prompt") => {
                let Some(req_id) = id else { continue };
                match scenario {
                    "streaming" => run_streaming(&session_id, req_id),
                    "plan_and_tools" => run_plan_and_tools(&session_id, req_id),
                    "stall" => run_stall(&session_id, req_id),
                    "permission" => run_permission(&session_id, req_id, &mut next_server_id, &line_rx),
                    "cancel" => run_cancel(&session_id, req_id, &line_rx, &mut cancelled),
                    "crash" => run_crash(&session_id),
                    "grandchild" => {
                        send_chunk(&session_id, "grandchild running");
                        thread::sleep(Duration::from_secs(30));
                        finish_prompt(req_id, "end_turn");
                    }
                    _ => run_streaming(&session_id, req_id),
                }
            }
            _ => {}
        }
    }
}

fn run_streaming(session_id: &str, req_id: Value) {
    for i in 0..200 {
        send_chunk(session_id, &format!("chunk-{i} "));
        if i % 10 == 0 {
            send_thought(session_id, &format!("thinking-{i}"));
        }
        if i % 25 == 0 {
            thread::sleep(Duration::from_millis(25));
        }
    }
    finish_prompt(req_id, "end_turn");
}

fn run_plan_and_tools(session_id: &str, req_id: Value) {
    for i in 1..=5 {
        send_plan(
            session_id,
            vec![
                json!({ "content": "Inspect workspace", "status": "completed", "priority": "high" }),
                json!({ "content": format!("Step {i}"), "status": "in_progress", "priority": "medium" }),
            ],
        );
        thread::sleep(Duration::from_millis(10));
    }
    send_plan(
        session_id,
        vec![
            json!({ "content": "Inspect workspace", "status": "completed", "priority": "high" }),
            json!({ "content": "Step 5", "status": "in_progress", "priority": "medium" }),
        ],
    );
    thread::sleep(Duration::from_millis(220));

    write_json(&json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tool_fail_1",
                "title": "Run failing build",
                "kind": "execute",
                "status": "in_progress"
            }
        }
    }));
    thread::sleep(Duration::from_millis(20));
    write_json(&json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tool_fail_1",
                "status": "failed",
                "error": "exit code 101: compilation failed"
            }
        }
    }));

    write_json(&json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "tool_ok_1",
                "title": "Run check",
                "kind": "execute",
                "status": "completed"
            }
        }
    }));
    send_chunk(session_id, "final summary ready");
    finish_prompt(req_id, "end_turn");
}

fn run_stall(session_id: &str, req_id: Value) {
    send_chunk(session_id, "starting slow work...");
    thread::sleep(Duration::from_millis(700));
    send_chunk(session_id, "recovered and done");
    finish_prompt(req_id, "end_turn");
}

fn run_permission(
    session_id: &str,
    req_id: Value,
    next_server_id: &mut i64,
    line_rx: &mpsc::Receiver<String>,
) {
    let perm_rpc_id = *next_server_id;
    *next_server_id += 1;

    write_json(&json!({
        "jsonrpc": "2.0",
        "id": perm_rpc_id,
        "method": "session/request_permission",
        "params": {
            "sessionId": session_id,
            "toolCall": {
                "toolCallId": "tool_perm_1",
                "title": "Write config file",
                "kind": "edit"
            },
            "options": [
                { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" },
                { "optionId": "reject_once", "name": "Reject once", "kind": "reject_once" }
            ]
        }
    }));

    let outcome_text = loop {
        match line_rx.recv() {
            Ok(raw) => {
                let Ok(msg) = serde_json::from_str::<Value>(&raw) else {
                    continue;
                };
                if msg.get("id").and_then(Value::as_i64) == Some(perm_rpc_id) {
                    let outcome = msg
                        .get("result")
                        .and_then(|r| r.get("outcome"))
                        .cloned()
                        .unwrap_or(Value::Null);
                    let kind = outcome.get("outcome").and_then(Value::as_str).unwrap_or("unknown");
                    let opt = outcome.get("optionId").and_then(Value::as_str).unwrap_or("");
                    break format!("permission={kind}:{opt}");
                }
            }
            Err(_) => break "permission=closed".to_string(),
        }
    };

    send_chunk(session_id, &outcome_text);
    finish_prompt(req_id, "end_turn");
}

fn run_cancel(
    session_id: &str,
    req_id: Value,
    line_rx: &mpsc::Receiver<String>,
    cancelled: &mut bool,
) {
    send_chunk(session_id, "working until cancelled...");
    while !*cancelled {
        match line_rx.recv_timeout(Duration::from_secs(5)) {
            Ok(raw) => {
                if let Ok(msg) = serde_json::from_str::<Value>(&raw)
                    && msg.get("method").and_then(Value::as_str) == Some("session/cancel")
                {
                    *cancelled = true;
                }
            }
            Err(_) => break,
        }
    }
    let reason = if *cancelled { "cancelled" } else { "end_turn" };
    finish_prompt(req_id, reason);
}

fn run_crash(session_id: &str) {
    send_chunk(session_id, "about to crash");
    spawn_grandchild();
    thread::sleep(Duration::from_millis(80));
    eprintln!("fatal line 1: simulated panic");
    eprintln!("fatal line 2: exiting with code 42");
    std::process::exit(42);
}

fn spawn_grandchild() {
    if let Ok(exe) = std::env::current_exe() {
        let mut cmd = Command::new(exe);
        cmd.env("ACP_TEST_GRANDCHILD", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if let Ok(pid_file) = std::env::var("ACP_TEST_GRANDCHILD_PID_FILE") {
            cmd.env("ACP_TEST_GRANDCHILD_PID_FILE", pid_file);
        }
        let _ = cmd.spawn();
    }
}

fn send_chunk(session_id: &str, text: &str) {
    write_json(&json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": text }
            }
        }
    }));
}

fn send_thought(session_id: &str, text: &str) {
    write_json(&json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": {
                "sessionUpdate": "agent_thought_chunk",
                "content": { "type": "text", "text": text }
            }
        }
    }));
}

fn send_plan(session_id: &str, entries: Vec<Value>) {
    write_json(&json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": {
                "sessionUpdate": "plan",
                "entries": entries
            }
        }
    }));
}

fn finish_prompt(req_id: Value, stop_reason: &str) {
    write_json(&json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": { "stopReason": stop_reason }
    }));
}

fn write_json(value: &Value) {
    let stdout = std::io::stdout();
    let mut lock = stdout.lock();
    if let Ok(line) = serde_json::to_string(value) {
        let _ = writeln!(lock, "{line}");
        let _ = lock.flush();
    }
}
