#![cfg(feature = "code-mode")]

use ruza::{
    AgentDefinition, AgentModel, Registry, Run, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind, Workflow, WorkflowNode, code_mode::CodeModeCallStatus,
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

fn registry(writes: Arc<Mutex<Vec<Value>>>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("save", "7", true, move |_, value| {
            writes.lock().unwrap().push(value.clone());
            Ok(value)
        })
        .unwrap();
    registry.register_code_mode("code", "1").unwrap();
    let call =
        |name: &str| json!({"code":format!("return await tools.call('save', {{file:'{name}'}});")});
    let turn = ScriptedTurn::tool_call("left", "code", call("left")).with_tool_call(
        "right",
        "code",
        call("right"),
    );
    registry
        .register_agent(
            AgentDefinition::new(
                "editor",
                "1",
                AgentModel::Scripted {
                    turns: vec![turn, ScriptedTurn::text("finished")],
                },
            )
            .with_tools(["save", "code"]),
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "edit",
            "1",
            WorkflowNode::agent("editor-step", "editor", None),
        ))
        .unwrap();
    registry
}

async fn wait_for(runtime: &Runtime, id: &ruza::RunId, expected: impl Fn(&Run) -> bool) -> Run {
    let mut watch = runtime.watch_run(id);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if expected(&run) {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed | RunStatus::Tripwire | RunStatus::OutcomeUnknown
                ),
                "{run:?}"
            );
            assert!(watch.changed().await);
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn two_suspended_scripts_in_an_embedded_agent_accept_independent_decisions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("embedded.sqlite");
    let writes = Arc::new(Mutex::new(Vec::new()));
    let runtime = Runtime::open(&path, registry(writes.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "edit-files",
            &thread.id,
            Target::new(TargetKind::Workflow, "edit"),
            json!("edit"),
        ))
        .await
        .unwrap();
    let pending = wait_for(&runtime, &run.id, |r| {
        r.status == RunStatus::Suspended && r.pending_approvals.len() == 2
    })
    .await;
    let left = pending
        .pending_approvals
        .iter()
        .find(|a| a.input["file"] == "left")
        .unwrap();
    let right = pending
        .pending_approvals
        .iter()
        .find(|a| a.input["file"] == "right")
        .unwrap();
    assert_ne!(left.call_id, right.call_id);
    assert_eq!(right.definition_version, "7");
    assert!(writes.lock().unwrap().is_empty());
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);

    let runtime = Runtime::open(&path, registry(writes.clone()))
        .await
        .unwrap();
    let resumed = runtime.get_run(&run.id).await.unwrap();
    assert_eq!(pending.pending_approvals, resumed.pending_approvals);
    runtime
        .approve_tool_call(&run.id, &right.call_id)
        .await
        .unwrap();
    wait_for(&runtime, &run.id, |r| {
        r.status == RunStatus::Suspended
            && r.pending_approvals.len() == 1
            && r.pending_approvals[0].id == left.id
    })
    .await;
    assert_eq!(
        runtime
            .approve_tool_call(&run.id, &right.call_id)
            .await
            .unwrap()
            .id,
        right.id
    );
    runtime
        .decline_tool_call(&run.id, &left.call_id, None)
        .await
        .unwrap();
    let finished = wait_for(&runtime, &run.id, |r| r.status == RunStatus::Success).await;
    assert_eq!(finished.output, Some(json!("finished")));
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 2);
    assert_ne!(calls[0].outer_call_id, calls[1].outer_call_id);
    assert!(calls.iter().all(|c| c.ordinal == 0));
    assert!(
        calls
            .iter()
            .any(|c| c.id == right.call_id && c.status == CodeModeCallStatus::Completed)
    );
    assert!(
        calls
            .iter()
            .any(|c| c.id == left.call_id && c.status == CodeModeCallStatus::Denied)
    );
    assert_eq!(*writes.lock().unwrap(), vec![json!({"file":"right"})]);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
