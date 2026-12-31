//! An interrupted call can be settled after its agent changed, without running anything more.

use ruza::{
    AgentDefinition, AgentModel, Error, ErrorBody, Registry, Resolution, Run, RunStatus, Runtime,
    ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

/// Effects of the tool that loses its outcome, and of the step that would follow it.
#[derive(Clone, Default)]
struct Effects {
    interrupted: Arc<AtomicUsize>,
    following: Arc<AtomicUsize>,
}

impl Effects {
    fn counts(&self) -> (usize, usize) {
        (
            self.interrupted.load(Ordering::SeqCst),
            self.following.load(Ordering::SeqCst),
        )
    }
}

fn registry(effects: &Effects) -> Registry {
    let mut registry = Registry::new();
    let count = effects.interrupted.clone();
    registry
        .register_tool::<Value, String, _>("deploy", "1", false, move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            Err(Error::Internal("connection dropped".into()))
        })
        .unwrap();
    let count = effects.following.clone();
    registry
        .register_tool::<Value, String, _>("announce", "1", false, move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok("announced".into())
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "assistant",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("c1", "deploy", json!({})),
                        ScriptedTurn::tool_call("c2", "announce", json!({})),
                        ScriptedTurn::text("deployed and announced"),
                    ],
                },
            )
            .with_tools(["deploy", "announce"]),
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "release",
            "1",
            WorkflowNode::sequence(
                "steps",
                vec![
                    WorkflowNode::tool("deploy", "deploy"),
                    WorkflowNode::tool("announce", "announce"),
                ],
            ),
        ))
        .unwrap();
    registry
}

/// The same assistant after its configuration changed: another version, without the old tools.
fn changed_registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_agent(AgentDefinition::new(
            "assistant",
            "2",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("carrying on")],
            },
        ))
        .unwrap();
    registry
}

async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> Run {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("run did not reach the expected status")
}

async fn start(runtime: &Runtime, thread: &str, request: &str, kind: TargetKind, id: &str) -> Run {
    runtime
        .start(StartRun::new(
            request,
            thread.to_owned(),
            Target::new(kind, id),
            json!("go"),
        ))
        .await
        .unwrap()
}

/// Leaves one agent run and one workflow run with an unknown outcome, then closes the runtime.
async fn interrupted(database: &Path, effects: &Effects) -> [Run; 2] {
    let runtime = Runtime::open(database, registry(effects)).await.unwrap();
    let mut runs = Vec::new();
    for (kind, id) in [
        (TargetKind::Agent, "assistant"),
        (TargetKind::Workflow, "release"),
    ] {
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = start(&runtime, &thread.id, id, kind, id).await;
        runs.push(until(&runtime, &run.id, RunStatus::OutcomeUnknown).await);
    }
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    assert_eq!(effects.counts(), (2, 0));
    runs.try_into().unwrap()
}

fn call(run: &Run) -> &ruza::CallId {
    assert_eq!(run.unknown_calls.len(), 1);
    &run.unknown_calls[0].call_id
}

fn completed(output: Value) -> Resolution {
    Resolution::Completed { output }
}

fn failed() -> Resolution {
    Resolution::Failed {
        error: ErrorBody {
            code: ruza::ErrorCode::ToolFailure,
            message: "it never reached the server".into(),
        },
    }
}

#[tokio::test]
async fn a_failure_can_be_recorded_after_the_agent_changed() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("ruza.db");
    let effects = Effects::default();
    let runs = interrupted(&database, &effects).await;

    let runtime = Runtime::open(&database, changed_registry()).await.unwrap();
    for run in &runs {
        // Continuing would need the original definition, so nothing may change here.
        let refused = runtime
            .resolve(&run.id, call(run), completed(json!("done")))
            .await;
        assert!(matches!(refused, Err(Error::Conflict(_))), "{refused:?}");
        let current = runtime.get_run(&run.id).await.unwrap();
        assert_eq!(current.status, RunStatus::OutcomeUnknown);
        assert_eq!(current.last_seq, run.last_seq);

        let ended = runtime.resolve(&run.id, call(run), failed()).await.unwrap();
        assert_eq!(ended.status, RunStatus::Failed);
        assert!(ended.unknown_calls.is_empty());
    }
    let next = start(
        &runtime,
        &runs[0].thread_id,
        "next",
        TargetKind::Agent,
        "assistant",
    )
    .await;
    let next = until(&runtime, &next.id, RunStatus::Success).await;
    assert_eq!(next.output, Some(json!("carrying on")));
    assert_eq!(effects.counts(), (2, 0));
}

#[tokio::test]
async fn a_result_recorded_after_cancelling_ends_the_run_without_continuing_it() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("ruza.db");
    let effects = Effects::default();
    let runs = interrupted(&database, &effects).await;

    // No definition at all is registered here.
    let runtime = Runtime::open_admin(&database).await.unwrap();
    for run in &runs {
        let stopping = runtime.cancel(&run.id).await.unwrap();
        assert_eq!(stopping.status, RunStatus::OutcomeUnknown);
        // The output still has to match the schema the tool was started with.
        let invalid = runtime
            .resolve(&run.id, call(run), completed(json!({"not": "text"})))
            .await;
        assert!(matches!(invalid, Err(Error::Invalid(_))), "{invalid:?}");
        assert_eq!(
            runtime.get_run(&run.id).await.unwrap().status,
            RunStatus::OutcomeUnknown
        );
        let ended = runtime
            .resolve(&run.id, call(run), completed(json!("deployed once")))
            .await
            .unwrap();
        assert_eq!(ended.status, RunStatus::Canceled);
        assert!(ended.unknown_calls.is_empty());
        let events = runtime.events(&run.id, 0, 100).await.unwrap().events;
        assert!(
            events.iter().any(|event| event.event_type == "tool-result"
                && event.payload["result"] == "deployed once"),
            "the recorded result is missing from the run's events"
        );
    }
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);

    // Even with the original definitions back, the ended runs stay ended.
    let runtime = Runtime::open(&database, registry(&effects)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    for run in &runs {
        assert_eq!(
            runtime.get_run(&run.id).await.unwrap().status,
            RunStatus::Canceled
        );
    }
    assert_eq!(effects.counts(), (2, 0));
}

#[tokio::test]
async fn a_result_recorded_with_the_original_agent_still_continues_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("ruza.db");
    let effects = Effects::default();
    let runs = interrupted(&database, &effects).await;

    let runtime = Runtime::open(&database, registry(&effects)).await.unwrap();
    for run in &runs {
        runtime
            .resolve(&run.id, call(run), completed(json!("deployed once")))
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
    }
    assert_eq!(effects.counts(), (2, 2));
}
