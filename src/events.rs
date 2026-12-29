use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::acp::{PermissionOption, PlanEntry};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventType {
    PermissionRequested,
    PlanUpdated,
    ToolFailed,
    Stalled,
    PromptFinished,
    AgentExited,
}

impl EventType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PermissionRequested => "permission_requested",
            Self::PlanUpdated => "plan_updated",
            Self::ToolFailed => "tool_failed",
            Self::Stalled => "stalled",
            Self::PromptFinished => "prompt_finished",
            Self::AgentExited => "agent_exited",
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ToolStats {
    pub total: u64,
    pub succeeded: u64,
    pub failed: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptOutcome {
    Completed,
    Cancelled,
    Failed,
}

impl PromptOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EventPayload {
    PermissionRequested {
        request_id: String,
        tool_call_id: Option<String>,
        tool_title: Option<String>,
        tool_kind: Option<String>,
        options: Vec<PermissionOption>,
    },
    PlanUpdated {
        entries: Vec<PlanEntry>,
        completed_count: usize,
        total_count: usize,
    },
    ToolFailed {
        tool_call_id: String,
        title: Option<String>,
        kind: Option<String>,
        error_summary: String,
        consecutive_failures: u32,
        total_failures: u64,
    },
    Stalled {
        prompt_id: Option<String>,
        idle_ms: u64,
        active_tools: Vec<String>,
    },
    PromptFinished {
        prompt_id: String,
        outcome: PromptOutcome,
        stop_reason: Option<String>,
        duration_ms: u64,
        tool_stats: ToolStats,
        final_message_summary: String,
        transcript_path: String,
    },
    AgentExited {
        exit_code: Option<i32>,
        signal: Option<i32>,
        stderr_tail: Vec<String>,
        transcript_path: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BridgeEvent {
    pub event_id: String,
    pub event_type: EventType,
    pub session_id: String,
    pub timestamp: DateTime<Utc>,
    pub summary: String,
    pub payload: EventPayload,
}

impl BridgeEvent {
    pub fn new(
        event_type: EventType,
        session_id: impl Into<String>,
        summary: impl Into<String>,
        payload: EventPayload,
    ) -> Self {
        Self {
            event_id: format!("evt_{}", Uuid::new_v4().simple()),
            event_type,
            session_id: session_id.into(),
            timestamp: Utc::now(),
            summary: summary.into(),
            payload,
        }
    }

    pub fn format_short_text(&self) -> String {
        format!(
            "[acp-helm] {} session={}\n{}",
            self.event_type.as_str(),
            self.session_id,
            self.summary
        )
    }
}

/// Truncates a string to at most `max_chars` Unicode scalar values.
pub fn truncate_utf8(text: &str, max_chars: usize) -> String {
    let mut chars = text.chars();
    let collected: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{collected}...")
    } else {
        collected
    }
}
