//! A stored version never changes: new content needs a new version, and unfinished runs keep the
//! version they started with.

use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Error, Registry, Run, RunStatus,
    Runtime, ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};

fn agent(version: &str, instructions: &str, answer: &str) -> AgentDefinition {
    AgentDefinition::new(
        "assistant",
        version,
        AgentModel::Scripted {
            turns: vec![
                ScriptedTurn::tool_call("c1", "deploy", json!({})),
                ScriptedTurn::text(answer),
            ],
        },
    )
    .with_instructions(instructions)
    .with_tools(["deploy"])
}

fn registry(tool_needs_approval: bool, delay_ms: u64, agents: &[AgentDefinition]) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, String, _>("deploy", "1", tool_needs_approval, |_, _| {
            Ok("deployed".into())
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "pipeline",
            "1",
            WorkflowNode::sleep("pause", delay_ms),
        ))
        .unwrap();
    for agent in agents {
        registry.register_agent(agent.clone()).unwrap();
    }
    registry
}

async fn conflict(path: &Path, registry: Registry) -> String {
    match Runtime::open(path, registry).await {
        Err(Error::Conflict(message)) => message,
        Err(error) => panic!("unexpected error: {error:?}"),
        Ok(_) => panic!("changed content was accepted"),
    }
}

async fn settled(runtime: &Runtime, id: &ruza::RunId) -> Run {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn start(runtime: &Runtime, request: &str) -> Run {
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            request,
            thread.id,
            Target::new(TargetKind::Agent, "assistant"),
            json!("ship it"),
        ))
        .await
        .unwrap();
    settled(runtime, &run.id).await
}

async fn approve(runtime: &Runtime, run: &Run) -> Run {
    let call = run.pending_approvals[0].call_id.clone();
    runtime.approve_tool_call(&run.id, &call).await.unwrap();
    settled(runtime, &run.id).await
}

#[tokio::test]
async fn changed_content_needs_a_new_version_and_old_runs_keep_theirs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("versions.sqlite");
    let first = agent("1", "Be brief.", "first");
    let runtime = Runtime::open(&path, registry(true, 1, std::slice::from_ref(&first)))
        .await
        .unwrap();
    let waiting = start(&runtime, "old").await;
    assert_eq!(waiting.status, RunStatus::Suspended);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);

    // Each rejection names the definition, so the fix does not need a search.
    let other_prompt = agent("1", "Be thorough.", "first");
    let other_model = agent("1", "Be brief.", "changed");
    for (changed, name) in [
        (
            registry(false, 1, std::slice::from_ref(&first)),
            "tool `deploy`",
        ),
        (
            registry(true, 2, std::slice::from_ref(&first)),
            "workflow `pipeline`",
        ),
        (registry(true, 1, &[other_prompt]), "agent `assistant`"),
        (
            registry(true, 1, &[other_model]),
            "model source `assistant`",
        ),
    ] {
        let message = conflict(&path, changed).await;
        assert!(
            message.starts_with(&format!("{name} version `1`")),
            "{message}"
        );
        assert!(message.contains("under a new version"), "{message}");
    }

    let mut both = registry(true, 1, &[first, agent("2", "Be thorough.", "second")]);
    both.set_current_definition(&DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "assistant".into(),
        version: "2".into(),
    })
    .unwrap();
    let runtime = Runtime::open(&path, both).await.unwrap();
    let finished = approve(&runtime, &runtime.get_run(&waiting.id).await.unwrap()).await;
    assert_eq!(finished.status, RunStatus::Success, "{finished:?}");
    assert_eq!(finished.output, Some(json!("first")));
    let started = start(&runtime, "new").await;
    let finished = approve(&runtime, &started).await;
    assert_eq!(finished.output, Some(json!("second")));
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
