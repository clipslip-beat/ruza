//! Tool activity is kept in thread history so later runs know what earlier runs looked at.

use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind,
};
use serde_json::json;
use std::time::Duration;

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct Query {
    name: String,
}

async fn until(runtime: &Runtime, id: &ruza::RunId, wanted: RunStatus) {
    for _ in 0..5000 {
        let run = runtime.get_run(id).await.unwrap();
        if run.status == wanted {
            return;
        }
        assert_ne!(run.status, RunStatus::Failed, "{:?}", run.error);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("run {id} did not reach {wanted:?}");
}

#[tokio::test]
async fn completed_runs_store_a_bounded_tool_summary_before_the_reply() {
    let mut registry = Registry::new();
    registry
        .register_tool::<Query, String, _>("lookup", "1", false, |_, input| {
            Ok(format!("found {}: {}", input.name, "x".repeat(5000)))
        })
        .unwrap();
    let model = AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call("c1", "lookup", json!({"name": "alpha"})),
            ScriptedTurn::text("Alpha is found."),
        ],
    };
    registry
        .register_agent(
            AgentDefinition::new("agent", "1", model)
                .with_tools(["lookup"])
                .with_max_steps(4),
        )
        .unwrap();
    let plain = AgentModel::Scripted {
        turns: vec![ScriptedTurn::text("No tools needed.")],
    };
    registry
        .register_agent(AgentDefinition::new("plain", "1", plain))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "r1",
            &thread.id,
            Target::new(TargetKind::Agent, "agent"),
            json!("find alpha"),
        ))
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    let second = runtime
        .start(StartRun::new(
            "r2",
            &thread.id,
            Target::new(TargetKind::Agent, "plain"),
            json!("thanks"),
        ))
        .await
        .unwrap();
    until(&runtime, &second.id, RunStatus::Success).await;

    let messages = runtime.messages(&thread.id).await.unwrap();
    let roles: Vec<&str> = messages.iter().map(|m| m.role.as_str()).collect();
    assert_eq!(roles, ["user", "tool", "assistant", "user", "assistant"]);
    let summary = messages[1].content.as_str().unwrap();
    assert!(
        summary.contains("1. lookup {\"name\":\"alpha\"} -> done"),
        "{summary}"
    );
    assert!(summary.contains("found alpha: xxx"));
    assert!(summary.chars().count() < 3_000, "outputs are truncated");
    assert_eq!(messages[1].run_id, run.id);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
