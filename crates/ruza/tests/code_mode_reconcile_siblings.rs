#![cfg(feature = "code-mode")]
//! Independent embedded scripts wait for every sibling receipt.
#[path = "support/code_mode_fixture.rs"]
mod fixture;
use ruza::{
    AgentDefinition, Registry, Resolution, RunStatus, Runtime, StartRun, Target, TargetKind,
    Workflow, WorkflowNode, code_mode::CodeModeCallStatus,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

async fn wait(
    runtime: &Runtime,
    id: &ruza::RunId,
    predicate: impl Fn(&ruza::Run) -> bool,
) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if predicate(&run) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("sibling workflow did not reach boundary")
}

#[tokio::test]
async fn parallel_embedded_scripts_wait_for_both_unknown_receipts_without_reexecution() {
    let left = fixture::Fixture::start("const read=await tools.call('read',{side:'left'}); const saved=await tools.call('write',read); return {side:'left',saved};").await;
    let right = fixture::Fixture::start("const read=await tools.call('read',{side:'right'}); const saved=await tools.call('write',read); return {side:'right',saved};").await;
    let reads = Arc::new(AtomicUsize::new(0));
    let writes = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    let count = reads.clone();
    registry
        .register_tool::<Value, Value, _>("read", "1", false, move |_, input| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry.set_tool_read_only("read", "1", true).unwrap();
    let (count, started, gate) = (writes.clone(), entered.clone(), release.clone());
    registry
        .register_async_tool::<Value, Value, _, _>("write", "1", true, move |_, _| {
            let (count, started, gate) = (count.clone(), started.clone(), gate.clone());
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                started.add_permits(1);
                gate.acquire().await.unwrap().forget();
                Err(ruza::Error::Internal(
                    "effect applied; receipt unavailable".into(),
                ))
            }
        })
        .unwrap();
    for (name, base) in [("left", &left.base), ("right", &right.base)] {
        registry
            .register_agent(
                AgentDefinition::new(name, "1", fixture::model(base)).with_tools([
                    "execute_js",
                    "read",
                    "write",
                ]),
            )
            .unwrap();
    }
    registry
        .register_workflow(Workflow::new(
            "both",
            "1",
            WorkflowNode::parallel(
                "root",
                2,
                vec![
                    WorkflowNode::agent("left-step", "left", None),
                    WorkflowNode::agent("right-step", "right", None),
                ],
            ),
        ))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("siblings.db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "both",
            thread.id,
            Target::new(TargetKind::Workflow, "both"),
            json!("write both"),
        ))
        .await
        .unwrap();
    let pending = wait(&runtime, &run.id, |r| {
        r.status == RunStatus::Suspended && r.pending_approvals.len() == 2
    })
    .await;
    for approval in &pending.pending_approvals {
        runtime
            .approve_tool_call(&run.id, &approval.call_id)
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(10), entered.acquire_many(2))
        .await
        .expect("both approved handlers must be in flight")
        .unwrap()
        .forget();
    assert_eq!(writes.load(Ordering::SeqCst), 2);
    release.add_permits(2);
    wait(&runtime, &run.id, |r| r.status == RunStatus::OutcomeUnknown).await;
    let unknown = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
            let unknown: Vec<_> = calls
                .into_iter()
                .filter(|c| c.status == CodeModeCallStatus::OutcomeUnknown)
                .collect();
            if unknown.len() == 2 {
                break unknown;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both started writes must retain unknown outcomes");
    assert_ne!(unknown[0].outer_call_id, unknown[1].outer_call_id);
    for (index, call) in unknown.iter().enumerate() {
        let receipt = json!({"receipt":call.input["side"]});
        let resolved = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match runtime
                    .resolve(
                        &run.id,
                        &call.id,
                        Resolution::Completed {
                            output: receipt.clone(),
                        },
                    )
                    .await
                {
                    Err(ruza::Error::Conflict(message)) if message.contains("still settling") => {
                        tokio::time::sleep(Duration::from_millis(10)).await
                    }
                    result => break result.unwrap(),
                }
            }
        })
        .await
        .unwrap();
        if index == 0 {
            assert_eq!(resolved.status, RunStatus::OutcomeUnknown);
            tokio::time::sleep(Duration::from_millis(100)).await;
            let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
            assert_eq!(
                calls.iter().find(|c| c.id == unknown[1].id).unwrap().status,
                CodeModeCallStatus::OutcomeUnknown
            );
            assert_eq!(left.requests.lock().unwrap().len(), 1);
            assert_eq!(right.requests.lock().unwrap().len(), 1);
        }
    }
    wait(&runtime, &run.id, |r| r.status == RunStatus::Success).await;
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    assert_eq!(writes.load(Ordering::SeqCst), 2);
    for (side, model) in [("left", &left), ("right", &right)] {
        let requests = model.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        let feedback = requests[1].to_string();
        assert!(
            feedback.contains(&format!("\\\"receipt\\\":\\\"{side}\\\"")),
            "{feedback}"
        );
    }
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 4);
    assert!(
        calls
            .iter()
            .all(|c| c.status == CodeModeCallStatus::Completed)
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
