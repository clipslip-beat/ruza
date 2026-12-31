//! Real events keep their existing public encoding, and unknown historical events page and replay verbatim.
use ruza::{
    AgentDefinition, AgentModel, EventKind, Registry, ResumeRequest, RunStatus, Runtime,
    ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::time::Duration;

fn business_data() -> Value {
    json!({"kind":"timer","type":"tool.started","call_id":"business-call","input":{"kind":"signal"},"output_schema":17})
}
fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("echo", "1", false, |_, value| Ok(value))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("wire-call", "echo", business_data()),
                        ScriptedTurn::text("完成"),
                    ],
                },
            )
            .with_tools(["echo"]),
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "workflow",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::tool("echo-step", "echo"),
                    WorkflowNode::wait_input::<Value>("input", "Please enter input"),
                    WorkflowNode::sleep("timer", 0),
                ],
            ),
        ))
        .unwrap();
    registry
}
async fn until(runtime: &Runtime, id: &ruza::RunId, expected: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == expected {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed | RunStatus::Tripwire | RunStatus::Canceled
                ),
                "unexpected run terminal status: {run:?}"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for run status")
}
fn event<'a>(events: &'a [ruza::Event], code: &str) -> &'a ruza::Event {
    events
        .iter()
        .find(|event| event.event_type == code)
        .unwrap_or_else(|| panic!("missing public event: {code}"))
}
fn assert_kinds_and_envelopes(events: &[ruza::Event]) {
    for event in events {
        let kind = event
            .kind()
            .unwrap_or_else(|| panic!("unknown event code in new write: {}", event.event_type));
        assert_eq!(EventKind::parse(&event.event_type), Some(kind));
        assert_eq!(kind.as_str(), event.event_type);
        assert!(EventKind::ALL.contains(&kind));
        let wire = serde_json::to_value(event).unwrap();
        assert_eq!(wire["type"], event.event_type);
        assert_eq!(wire["payload"], event.payload);
        assert!(wire.get("kind").is_none());
        assert!(wire.get("event_type").is_none());
        assert_eq!(wire["id"], format!("evt_{}_{}", event.run_id, event.seq));
    }
}

#[tokio::test]
async fn real_agent_workflow_tool_input_and_timer_keep_public_wire_contract() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let agent = runtime
        .start(StartRun::new(
            "agent",
            &thread.id,
            Target::new(TargetKind::Agent, "agent"),
            json!("hello"),
        ))
        .await
        .unwrap();
    until(&runtime, &agent.id, RunStatus::Success).await;
    let agent_events = runtime.events(&agent.id, 0, 200).await.unwrap().events;
    assert_kinds_and_envelopes(&agent_events);
    assert_eq!(event(&agent_events, "start").kind(), Some(EventKind::Start));
    assert_eq!(event(&agent_events, "start").from, "SYSTEM");
    assert_eq!(event(&agent_events, "step-start").from, "AGENT");
    assert_eq!(
        event(&agent_events, "step-finish").kind(),
        Some(EventKind::StepFinish)
    );
    let call = event(&agent_events, "tool-call");
    assert_eq!(call.kind(), Some(EventKind::ToolCall));
    assert_eq!(call.from, "AGENT");
    assert_eq!(call.payload["tool_name"], "echo");
    assert_eq!(call.payload["args"], business_data());
    assert!(call.payload.get("call_id").is_none());
    assert!(call.payload.get("input").is_none());
    let result = event(&agent_events, "tool-result");
    assert_eq!(result.kind(), Some(EventKind::ToolResult));
    assert_eq!(result.payload["result"], business_data());
    assert_eq!(result.payload["is_error"], false);
    assert_eq!(result.payload["tool_call_id"], call.payload["tool_call_id"]);
    assert_eq!(
        event(&agent_events, "text-end").kind(),
        Some(EventKind::TextEnd)
    );

    let workflow = runtime
        .start(StartRun::new(
            "workflow",
            thread.id,
            Target::new(TargetKind::Workflow, "workflow"),
            business_data(),
        ))
        .await
        .unwrap();
    until(&runtime, &workflow.id, RunStatus::Suspended).await;
    let wait = runtime.waits(&workflow.id, true).await.unwrap().remove(0);
    runtime
        .resume(
            &workflow.id,
            ResumeRequest::new("input-answer", business_data())
                .with_node_instance_id(wait.node_instance_id),
        )
        .await
        .unwrap();
    assert_eq!(
        until(&runtime, &workflow.id, RunStatus::Success)
            .await
            .output,
        Some(business_data())
    );
    let events = runtime.events(&workflow.id, 0, 200).await.unwrap().events;
    assert_kinds_and_envelopes(&events);
    let call = event(&events, "tool-call");
    assert_eq!(call.from, "WORKFLOW");
    assert_eq!(call.payload["args"], business_data());
    let step = events
        .iter()
        .find(|event| {
            event.event_type == "workflow-step-start" && event.payload["id"] == "echo-step"
        })
        .unwrap();
    assert_eq!(step.kind(), Some(EventKind::WorkflowStepStart));
    assert_eq!(step.payload["payload"], business_data());
    let suspended = event(&events, "workflow-step-suspended");
    assert_eq!(suspended.kind(), Some(EventKind::WorkflowStepSuspended));
    assert_eq!(suspended.from, "WORKFLOW");
    assert_eq!(suspended.payload["wait"]["condition"]["kind"], "input");
    let timer = event(&events, "workflow-step-waiting");
    assert_eq!(timer.kind(), Some(EventKind::WorkflowStepWaiting));
    assert_eq!(timer.from, "WORKFLOW");
    assert_eq!(timer.payload["wait"]["condition"]["kind"], "timer");
    assert_eq!(
        events
            .iter()
            .filter(|e| e.kind() == Some(EventKind::RuzaWaitResumed))
            .count(),
        2
    );
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn unknown_historical_envelopes_survive_cold_reopen_and_paginated_replay() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&db, registry()).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "history",
            thread.id,
            Target::new(TargetKind::Agent, "agent"),
            json!("hello"),
        ))
        .await
        .unwrap();
    let done = until(&runtime, &run.id, RunStatus::Success).await;
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    let payloads = [
        json!({"kind":"tool.started","type":"run.created","from":"SYSTEM","call_id":"do-not-rename","input":{"kind":"timer"},"run":{"status":"completed"}}),
        json!(42),
        json!(["wait.requested",{"condition":{"kind":"timer"}}]),
        Value::Null,
    ];
    let mut expected = Vec::new();
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db.display()))
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    for (index, payload) in payloads.into_iter().enumerate() {
        let seq = done.last_seq + index as u64 + 1;
        let value = json!({"id":format!("custom-history-{index}"),"run_id":run.id,"seq":seq,"created_at":"historical-time","type":"future/custom","from":"FUTURE_HOST","payload":payload});
        sqlx::query("INSERT INTO events(run_id,seq,data) VALUES(?,?,?)")
            .bind(&run.id)
            .bind(seq as i64)
            .bind(serde_json::to_string(&value).unwrap())
            .execute(&mut *tx)
            .await
            .unwrap();
        expected.push(value);
    }
    // Historical envelopes with known codes are only classified; their payload or origin must never be rewritten by the current writer.
    let seq = done.last_seq + expected.len() as u64 + 1;
    let known = json!({"id":"custom-known-history","run_id":run.id,"seq":seq,"created_at":"historical-time","type":"tool-result","from":"HISTORY_WRITER","payload":{"call_id":"legacy-shaped-user-data","output":7,"kind":"timer"}});
    sqlx::query("INSERT INTO events(run_id,seq,data) VALUES(?,?,?)")
        .bind(&run.id)
        .bind(seq as i64)
        .bind(serde_json::to_string(&known).unwrap())
        .execute(&mut *tx)
        .await
        .unwrap();
    expected.push(known);
    sqlx::query("UPDATE runs SET data=json_set(data,'$.last_seq',?) WHERE id=?")
        .bind(seq as i64)
        .bind(&run.id)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    pool.close().await;
    for _ in 0..2 {
        let runtime = Runtime::open(&db, registry()).await.unwrap();
        let mut cursor = done.last_seq;
        let mut replay = Vec::new();
        loop {
            let page = runtime.events(&run.id, cursor, 2).await.unwrap();
            for event in &page.events {
                if event.event_type == "future/custom" {
                    assert_eq!(event.kind(), None);
                } else {
                    assert_eq!(event.kind(), Some(EventKind::ToolResult));
                }
                replay.push(serde_json::to_value(event).unwrap());
            }
            cursor = page.next_seq;
            if !page.has_more {
                break;
            }
        }
        assert_eq!(replay, expected);
        assert_eq!(cursor, seq);
        assert_eq!(runtime.get_run(&run.id).await.unwrap().last_seq, seq);
        let full = runtime.events(&run.id, 0, 1000).await.unwrap();
        assert_eq!(full.events.len() as u64, seq);
        assert_eq!(full.events.iter().filter(|e| e.kind().is_none()).count(), 4);
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        drop(runtime);
    }
}
