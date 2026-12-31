//! Newly created IDs carry the registered type prefix followed by a 32-digit hex UUIDv7.
use ruza::{
    DefinitionKind, DefinitionRef, Registry, RunStatus, Runtime, StartRun, Target, TargetKind,
    Workflow, WorkflowNode,
    eval::{DatasetItem, ExperimentSpec, Scorer, ScorerKind},
    harness::TaskSpec,
};
use serde_json::json;
use std::time::Duration;

fn assert_typed(id: &str, prefix: &str) {
    let (head, tail) = id
        .split_once('_')
        .unwrap_or_else(|| panic!("missing prefix: {id}"));
    assert_eq!(head, prefix, "invalid prefix: {id}");
    assert_eq!(tail.len(), 32, "invalid body length: {id}");
    let uuid = uuid::Uuid::parse_str(tail).unwrap_or_else(|_| panic!("body is not a UUID: {id}"));
    assert_eq!(uuid.get_version_num(), 7, "expected UUIDv7: {id}");
}

async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                break run;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for status")
}

#[tokio::test]
async fn created_objects_carry_registered_prefixes() {
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("guarded", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_tool::<String, String, _>("plain", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "echo",
            "1",
            WorkflowNode::tool("step", "plain"),
        ))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::tool("guarded", "guarded"),
                    WorkflowNode::wait_input::<String>("ask", "Please enter input"),
                ],
            ),
        ))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    assert_typed(&thread.id, "thr");
    let run = runtime
        .start(StartRun::new(
            "flow",
            &thread.id,
            Target::new(TargetKind::Workflow, "flow"),
            json!("x"),
        ))
        .await
        .unwrap();
    assert_typed(&run.id, "run");
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    let approval = &waiting.pending_approvals[0];
    assert_typed(&approval.id, "apv");
    assert_typed(&approval.call_id, "cal");
    runtime
        .approve_tool_call(&approval.run_id, &approval.call_id)
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Suspended).await;
    let wait = runtime.waits(&run.id, true).await.unwrap().remove(0);
    assert_typed(&wait.id, "wai");
    runtime
        .resume(
            &wait.run_id,
            ruza::ResumeRequest::from_data(&wait.id, "done")
                .unwrap()
                .with_node_instance_id(&wait.node_instance_id),
        )
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    for node in runtime.nodes(&run.id).await.unwrap() {
        assert_typed(&node.id, "nod");
    }
    let events = runtime.events(&run.id, 0, 200).await.unwrap().events;
    let attempt = events
        .iter()
        .find(|event| event.event_type == "tool-call")
        .and_then(|event| event.payload["attempt_id"].as_str())
        .expect("missing tool attempt");
    assert_typed(attempt, "att");
    for message in runtime.messages(&thread.id).await.unwrap() {
        assert_typed(&message.id, "msg");
    }
    let task = runtime
        .enqueue_task(TaskSpec {
            request_id: "task".into(),
            target: DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "flow".into(),
                version: "1".into(),
            },
            input: json!("x"),
            due_at: chrono::Utc::now() + chrono::Duration::hours(1),
        })
        .await
        .unwrap();
    assert_typed(&task.id, "tsk");
    let dataset = runtime
        .save_dataset_version(
            "identity",
            vec![DatasetItem {
                id: "one".into(),
                input: json!("x"),
                expected: json!("x"),
            }],
        )
        .await
        .unwrap();
    let experiment = runtime
        .start_experiment(ExperimentSpec {
            request_id: "identity".into(),
            dataset: dataset.reference,
            target: DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "echo".into(),
                version: "1".into(),
            },
            scorers: vec![Scorer {
                id: "exact".into(),
                version: "1".into(),
                kind: ScorerKind::Exact,
            }],
        })
        .await
        .unwrap();
    assert_typed(&experiment.id, "exp");
    assert_typed(&experiment.cases[0].thread_id, "thr");
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}
