//! Public event codes and outer payload transforms; writes are constrained by enums, while migration preserves unknown legacy codes.
//! Public stream chunk type codes and outer payload transforms; durable extensions use the `ruza-` prefix.
use serde_json::{Map, Value};

pub(crate) const FROM_AGENT: &str = "AGENT";
pub(crate) const FROM_WORKFLOW: &str = "WORKFLOW";
pub(crate) const FROM_USER: &str = "USER";
pub(crate) const FROM_SYSTEM: &str = "SYSTEM";

// Public codes are defined only here; serialization, parsing, and manifests share the same table.
macro_rules! event_kinds {
    ($($variant:ident => $code:literal),+ $(,)?) => {
        /// Public event kinds writable by the SDK; unknown legacy codes are still preserved in `Event.event_type`.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
        #[non_exhaustive]
        pub enum EventKind {
            $(#[serde(rename = $code)] $variant),+
        }
        impl EventKind {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];
            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $code),+ }
            }
            pub fn parse(code: &str) -> Option<Self> {
                match code { $($code => Some(Self::$variant),)+ _ => None }
            }
        }
    };
}
event_kinds! {
    Start => "start",
    StepStart => "step-start",
    StepFinish => "step-finish",
    TextDelta => "text-delta",
    TextEnd => "text-end",
    ToolCall => "tool-call",
    ToolResult => "tool-result",
    ToolError => "tool-error",
    ToolCallApproval => "tool-call-approval",
    ToolOutputDenied => "tool-output-denied",
    WorkflowStepStart => "workflow-step-start",
    WorkflowStepResult => "workflow-step-result",
    WorkflowStepSuspended => "workflow-step-suspended",
    WorkflowStepWaiting => "workflow-step-waiting",
    Error => "error",
    RuzaRunStatus => "ruza-run-status",
    RuzaStopRequested => "ruza-stop-requested",
    RuzaApprovalDecided => "ruza-approval-decided",
    RuzaScriptCallReconciled => "ruza-script-call-reconciled",
    RuzaToolOutcomeUnknown => "ruza-tool-outcome-unknown",
    RuzaToolInvalid => "ruza-tool-invalid",
    RuzaWaitResumed => "ruza-wait-resumed",
    RuzaWaitCanceled => "ruza-wait-canceled",
    RuzaSignalAccepted => "ruza-signal-accepted",
    RuzaSignalConsumed => "ruza-signal-consumed",
    RuzaSignalRejected => "ruza-signal-rejected",
    RuzaSignalCanceled => "ruza-signal-canceled",
    RuzaScore => "ruza-score",
}

impl EventKind {
    fn source(self, workflow_run: bool) -> &'static str {
        match self {
            Self::Start
            | Self::RuzaRunStatus
            | Self::Error
            | Self::RuzaWaitCanceled
            | Self::RuzaSignalCanceled
            | Self::RuzaScore => FROM_SYSTEM,
            Self::RuzaStopRequested
            | Self::RuzaApprovalDecided
            | Self::RuzaScriptCallReconciled
            | Self::RuzaWaitResumed
            | Self::RuzaSignalAccepted
            | Self::RuzaSignalConsumed
            | Self::RuzaSignalRejected => FROM_USER,
            Self::StepStart | Self::StepFinish | Self::TextDelta | Self::RuzaToolInvalid => {
                FROM_AGENT
            }
            Self::WorkflowStepStart
            | Self::WorkflowStepResult
            | Self::WorkflowStepSuspended
            | Self::WorkflowStepWaiting => FROM_WORKFLOW,
            Self::TextEnd
            | Self::ToolCall
            | Self::ToolResult
            | Self::ToolError
            | Self::ToolCallApproval
            | Self::ToolOutputDenied
            | Self::RuzaToolOutcomeUnknown => {
                if workflow_run {
                    FROM_WORKFLOW
                } else {
                    FROM_AGENT
                }
            }
        }
    }
}

/// Event IDs are deterministically derived from the persisted run and sequence number; replays do not generate new identities.
pub(crate) fn event_id(run_id: &crate::RunId, seq: u64) -> String {
    format!("evt_{run_id}_{seq}")
}

fn rename(payload: &mut Value, pairs: &[(&str, &str)]) {
    if let Value::Object(map) = payload {
        for (from, to) in pairs {
            if let Some(value) = map.remove(*from) {
                map.insert((*to).to_owned(), value);
            }
        }
    }
}
const TOOL_FIELDS: &[(&str, &str)] = &[
    ("call_id", "tool_call_id"),
    ("tool_id", "tool_name"),
    ("input", "args"),
];

/// New writes use public kinds; internal call-site payloads undergo outer field transformation only.
pub(crate) fn encode_public(
    kind: EventKind,
    mut payload: Value,
    workflow_run: bool,
) -> (String, &'static str, Value) {
    match kind {
        EventKind::TextDelta => rename(&mut payload, &[("message_id", "id")]),
        EventKind::TextEnd => {
            if let Value::Object(map) = &mut payload {
                let id = map
                    .get("message")
                    .and_then(|message| message.get("id"))
                    .cloned()
                    .unwrap_or(Value::Null);
                map.insert("id".into(), id);
            }
        }
        EventKind::ToolCall | EventKind::RuzaToolOutcomeUnknown => {
            rename(&mut payload, TOOL_FIELDS)
        }
        EventKind::ToolResult => {
            rename(
                &mut payload,
                &[("call_id", "tool_call_id"), ("output", "result")],
            );
            if let Value::Object(map) = &mut payload {
                let is_error = map.get("error").is_some_and(|error| !error.is_null());
                map.insert("is_error".into(), Value::Bool(is_error));
            }
        }
        EventKind::ToolOutputDenied => rename(
            &mut payload,
            &[("call_id", "tool_call_id"), ("tool_id", "tool_name")],
        ),
        EventKind::ToolError => rename(&mut payload, &[("call_id", "tool_call_id")]),
        EventKind::ToolCallApproval => {
            if let Value::Object(map) = &mut payload {
                let approval = map.get("approval").cloned().unwrap_or(Value::Null);
                for (to, from) in [
                    ("tool_call_id", "call_id"),
                    ("tool_name", "tool_id"),
                    ("args", "input"),
                ] {
                    map.insert(
                        to.into(),
                        approval.get(from).cloned().unwrap_or(Value::Null),
                    );
                }
            }
        }
        EventKind::WorkflowStepStart => {
            rename(&mut payload, &[("step_id", "id"), ("input", "payload")])
        }
        EventKind::WorkflowStepResult => rename(&mut payload, &[("step_id", "id")]),
        _ => {}
    }
    if !payload.is_object() {
        let mut map = Map::new();
        map.insert("value".into(), payload);
        payload = Value::Object(map);
    }
    (kind.as_str().to_owned(), kind.source(workflow_run), payload)
}

/// For legacy event migration only; already-public or unknown codes do not re-transform payloads.
pub(crate) fn legacy_to_public(
    kind: &str,
    payload: Value,
    workflow_run: bool,
) -> (String, &'static str, Value) {
    if let Some(public) = EventKind::parse(kind) {
        return (kind.to_owned(), public.source(workflow_run), payload);
    }
    let public = match kind {
        "run.created" => EventKind::Start,
        "run.status" => EventKind::RuzaRunStatus,
        "run.stop_requested" => EventKind::RuzaStopRequested,
        "model.started" => EventKind::StepStart,
        "model.completed" => EventKind::StepFinish,
        "message.delta" => EventKind::TextDelta,
        "message.completed" => EventKind::TextEnd,
        "tool.started" => EventKind::ToolCall,
        "tool.completed" => EventKind::ToolResult,
        "tool.attempt_failed" => EventKind::ToolError,
        "tool.output_denied" => EventKind::ToolOutputDenied,
        "tool.outcome_unknown" => EventKind::RuzaToolOutcomeUnknown,
        "tool.invalid" => EventKind::RuzaToolInvalid,
        "approval.requested" => EventKind::ToolCallApproval,
        "approval.decided" => EventKind::RuzaApprovalDecided,
        "step.started" => EventKind::WorkflowStepStart,
        "step.completed" => EventKind::WorkflowStepResult,
        "wait.requested" => {
            if payload
                .pointer("/wait/condition/kind")
                .and_then(Value::as_str)
                == Some("timer")
            {
                EventKind::WorkflowStepWaiting
            } else {
                EventKind::WorkflowStepSuspended
            }
        }
        "wait.resumed" => EventKind::RuzaWaitResumed,
        "wait.cancelled" => EventKind::RuzaWaitCanceled,
        "signal.accepted" => EventKind::RuzaSignalAccepted,
        "signal.consumed" => EventKind::RuzaSignalConsumed,
        "signal.rejected" => EventKind::RuzaSignalRejected,
        "signal.cancelled" => EventKind::RuzaSignalCanceled,
        "score.completed" => EventKind::RuzaScore,
        other => return (other.to_owned(), from_of_unknown(other), payload),
    };
    encode_public(public, payload, workflow_run)
}

fn from_of_unknown(code: &str) -> &'static str {
    if code.starts_with("workflow-") {
        FROM_WORKFLOW
    } else if code.starts_with("ruza-signal") {
        FROM_USER
    } else if code.starts_with("ruza-") {
        FROM_SYSTEM
    } else {
        FROM_AGENT
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn public_codes_are_unique_and_roundtrip_without_unknown_write_variants() {
        let mut seen = std::collections::HashSet::new();
        assert_eq!(EventKind::ALL.len(), 28);
        for &kind in EventKind::ALL {
            assert!(seen.insert(kind.as_str()));
            assert_eq!(EventKind::parse(kind.as_str()), Some(kind));
            let encoded = serde_json::to_value(kind).unwrap();
            assert_eq!(encoded, kind.as_str());
            assert_eq!(serde_json::from_value::<EventKind>(encoded).unwrap(), kind);
        }
        for unknown in ["", "run.status", "ruza-future-kind"] {
            assert_eq!(EventKind::parse(unknown), None);
            assert!(serde_json::from_value::<EventKind>(json!(unknown)).is_err());
        }
    }

    #[test]
    fn legacy_adapter_preserves_public_and_unknown_payloads() {
        let payloads = [
            Value::Null,
            json!("raw"),
            json!([1, {"call_id":"user"}]),
            json!({"is_error":true,"result":null,"id":"saved","input":{"call_id":"user"}}),
        ];
        for payload in payloads {
            for &kind in EventKind::ALL {
                assert_eq!(
                    legacy_to_public(kind.as_str(), payload.clone(), true).2,
                    payload
                );
            }
            for unknown in ["future-code", "ruza-future-code", "workflow-future-code"] {
                let migrated = legacy_to_public(unknown, payload.clone(), false);
                assert_eq!(migrated.0, unknown);
                assert_eq!(migrated.2, payload);
            }
        }
        let raw = json!({"call_id":"call", "output":{"call_id":"user", "output":"untouched"}, "error":null});
        let public = encode_public(EventKind::ToolResult, raw, false);
        assert_eq!(
            public.2["result"],
            json!({"call_id":"user", "output":"untouched"})
        );
        assert_eq!(public.2["is_error"], false);
    }

    #[test]
    fn public_sources_preserve_agent_workflow_and_user_distinctions() {
        for workflow in [false, true] {
            let tool_source = if workflow { FROM_WORKFLOW } else { FROM_AGENT };
            for kind in [
                EventKind::ToolCall,
                EventKind::ToolResult,
                EventKind::ToolCallApproval,
                EventKind::ToolOutputDenied,
                EventKind::RuzaToolOutcomeUnknown,
                EventKind::TextEnd,
            ] {
                assert_eq!(encode_public(kind, json!({}), workflow).1, tool_source);
            }
            for kind in [
                EventKind::StepStart,
                EventKind::StepFinish,
                EventKind::TextDelta,
            ] {
                assert_eq!(encode_public(kind, json!({}), workflow).1, FROM_AGENT);
            }
            assert_eq!(
                encode_public(EventKind::RuzaApprovalDecided, json!({}), workflow).1,
                FROM_USER
            );
            assert_eq!(
                encode_public(EventKind::RuzaScriptCallReconciled, json!({}), workflow).1,
                FROM_USER
            );
            assert_eq!(
                encode_public(EventKind::RuzaSignalCanceled, json!({}), workflow).1,
                FROM_SYSTEM
            );
            assert_eq!(
                encode_public(EventKind::WorkflowStepWaiting, json!({}), workflow).1,
                FROM_WORKFLOW
            );
        }
    }

    #[test]
    fn dto_unknown_kind_remains_readable_without_mutating_wire_data() {
        let raw = json!({"id":"evt_run_1","run_id":"run","seq":1,"created_at":"time","type":"future-code","from":"CUSTOM","payload":[{"call_id":"user"}]});
        let event: crate::Event = serde_json::from_value(raw.clone()).unwrap();
        assert_eq!(event.kind(), None);
        assert_eq!(serde_json::to_value(event).unwrap(), raw);
    }

    #[test]
    fn tool_events_use_public_names_and_fields() {
        let (code, from, payload) = legacy_to_public(
            "tool.started",
            json!({"call_id":"c","tool_id":"t","input":{"x":1}}),
            false,
        );
        assert_eq!((code.as_str(), from), ("tool-call", FROM_AGENT));
        assert_eq!(
            payload,
            json!({"tool_call_id":"c","tool_name":"t","args":{"x":1}})
        );
        let (code, _, payload) = legacy_to_public(
            "tool.completed",
            json!({"call_id":"c","output":null,"error":{"code":"x"}}),
            true,
        );
        assert_eq!(code, "tool-result");
        assert_eq!(payload["is_error"], true);
        assert!(payload.get("result").is_some());
    }

    #[test]
    fn denied_tool_output_keeps_approval_reason_and_identity() {
        let approval = json!({"id":"approval", "approved":false, "reason":"do not execute"});
        for (workflow_run, source) in [(false, FROM_AGENT), (true, FROM_WORKFLOW)] {
            let (code, from, payload) = legacy_to_public(
                "tool.output_denied",
                json!({"call_id":"call", "tool_id":"tool", "approval":approval.clone()}),
                workflow_run,
            );
            assert_eq!(code, "tool-output-denied");
            assert_eq!(from, source);
            assert_eq!(
                payload,
                json!({
                    "tool_call_id":"call", "tool_name":"tool", "approval":approval.clone()
                })
            );
            assert!(payload.get("result").is_none());
        }
    }

    #[test]
    fn mapping_is_idempotent_for_public_codes() {
        let first = legacy_to_public("message.delta", json!({"message_id":"m","text":"a"}), false);
        let again = legacy_to_public(&first.0, first.2.clone(), false);
        assert_eq!(first, (again.0, again.1, again.2));
        assert_eq!(first.2, json!({"id":"m","text":"a"}));
    }

    #[test]
    fn timer_wait_is_waiting_and_input_wait_is_suspended() {
        let timer = legacy_to_public(
            "wait.requested",
            json!({"wait":{"condition":{"kind":"timer"}}}),
            true,
        );
        let input = legacy_to_public(
            "wait.requested",
            json!({"wait":{"condition":{"kind":"input"}}}),
            true,
        );
        assert_eq!(timer.0, "workflow-step-waiting");
        assert_eq!(input.0, "workflow-step-suspended");
    }
}
