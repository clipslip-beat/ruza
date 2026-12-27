use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Serialize, Deserialize, JsonSchema)]
struct DoubleInput {
    value: i64,
}
#[derive(Serialize, Deserialize, JsonSchema)]
struct DoubleOutput {
    value: i64,
}

#[tokio::main]
async fn main() -> ruza::Result<()> {
    let mut registry = Registry::new();
    registry.register_tool::<DoubleInput, DoubleOutput, _>("double", "1", false, |_, input| {
        Ok(DoubleOutput {
            value: input.value * 2,
        })
    })?;
    // Offline scripted model: the first turn calls `double`, the second returns the answer.
    let model = AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call("call", "double", json!({"value":21})),
            ScriptedTurn::text("42"),
        ],
    };
    let agent = AgentDefinition::new("assistant", "1", model)
        .with_instructions("Use the double tool.")
        .with_tools(["double"])
        .with_limits(3, 30_000, 256);
    registry.register_agent(agent)?;
    let directory = tempfile::tempdir()?;
    let runtime = Runtime::open(directory.path().join("workspace.sqlite"), registry).await?;
    let thread = runtime.create_thread(None, None).await?;
    let run = runtime
        .generate_agent(StartRun::new(
            "example",
            thread.id,
            Target::new(TargetKind::Agent, "assistant"),
            json!("Double 21"),
        ))
        .await?;
    if run.status != RunStatus::Success {
        return Err(ruza::Error::Internal("example run did not complete".into()));
    }
    println!("{}", run.output.unwrap_or(Value::Null));
    runtime.shutdown(Duration::from_secs(5)).await?;
    Ok(())
}
