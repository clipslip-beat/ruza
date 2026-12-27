#[path = "support/guardrail_fixture.rs"]
#[allow(dead_code)]
mod fixture;

use std::time::Duration;

use fixture::{ModelFixture, model, sse};
use ruza::{
    AgentDefinition, Registry, RunStatus, Runtime, StartRun, Target, TargetKind,
    memory::{ContextWindow, ObservationMemoryConfig},
};
use serde_json::json;

#[tokio::test]
async fn next_run_reads_persisted_observations_without_message_history() {
    let fixture = ModelFixture::start(vec![
        sse("The deadline is Friday.", None, false),
        sse("What comes next?", None, false),
        sse("A different thread.", None, false),
    ])
    .await;
    let workspace = tempfile::tempdir().unwrap();
    let path = workspace.path().join("workspace.sqlite");
    let registry = || {
        let mut registry = Registry::new();
        registry
            .set_observation_memory(ObservationMemoryConfig::default())
            .unwrap();
        registry
            .register_agent(AgentDefinition::new("assistant", "1", model(&fixture.base)))
            .unwrap();
        registry
    };
    let request = |id: &str, thread: &str, input: &str| {
        StartRun::new(
            id,
            thread,
            Target::new(TargetKind::Agent, "assistant"),
            json!(input),
        )
        .with_context_window(ContextWindow {
            last_messages: 0,
            max_chars: 0,
        })
    };
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let first = tokio::time::timeout(
        Duration::from_secs(10),
        runtime.generate_agent(request("first", &thread.id, "Remember the release date.")),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(first.status, RunStatus::Success);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);

    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let another = runtime
        .create_thread(None, Some(thread.resource_id.clone()))
        .await
        .unwrap();
    for (id, thread) in [("second", &thread), ("unrelated", &another)] {
        let run = tokio::time::timeout(
            Duration::from_secs(10),
            runtime.generate_agent(request(id, &thread.id, "Continue.")),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(run.status, RunStatus::Success);
    }

    let requests = fixture.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests[1].to_string().contains("The deadline is Friday."));
    assert!(
        requests[1]
            .to_string()
            .contains("Remember the release date.")
    );
    assert!(!requests[2].to_string().contains("The deadline is Friday."));
}
