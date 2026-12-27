use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, StartRun, Target, TargetKind,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Duration;

#[derive(Deserialize, Serialize, JsonSchema)]
struct AddInput {
    a: i64,
    b: i64,
}
#[derive(Deserialize, Serialize, JsonSchema)]
struct AddOutput {
    result: i64,
}

#[tokio::main]
async fn main() -> ruza::Result<()> {
    let key_path = std::env::var("RUZA_MINIMAX_KEY_FILE")
        .map_err(|_| ruza::Error::Invalid("missing credentials file path".into()))?;
    let db = std::env::var("RUZA_SMOKE_DB")
        .map_err(|_| ruza::Error::Invalid("missing temporary database path".into()))?;
    let phase = std::env::args()
        .nth(1)
        .ok_or_else(|| ruza::Error::Invalid("missing test phase".into()))?;
    let key = std::fs::read_to_string(key_path)?.trim().to_owned();
    let mut registry = Registry::new();
    registry.register_tool::<AddInput, AddOutput, _>("add", "1", true, |_, input| {
        Ok(AddOutput {
            result: input.a + input.b,
        })
    })?;
    let mut agent = AgentDefinition::new(
        "minimax-smoke",
        "1",
        AgentModel::router_with_key("minimax-cn/MiniMax-M3", key),
    );
    agent.instructions =
        "You must call the add tool to compute the user's question. Do not calculate mentally or skip the tool; after getting the tool result, answer in one sentence.".into();
    agent.tools = vec!["add".into()];
    agent.max_steps = 3;
    agent.model_settings.max_output_tokens = 512;
    agent.model_settings.timeout.step_ms = 60_000;
    registry.register_agent(agent)?;
    let runtime = Runtime::open(db, registry).await?;
    let run = if phase == "prepare" {
        let thread = runtime.create_thread(None, None).await?;
        runtime
            .start(StartRun {
                request_id: "minimax-smoke".into(),
                thread_id: thread.id,
                target: Target {
                    version: None,
                    kind: TargetKind::Agent,
                    id: "minimax-smoke".into(),
                },
                input: json!("Please use the add tool to calculate 17 plus 25."),
                retrieval_refs: vec![],
                context_window: Default::default(),
                request_context: json!({}),
            })
            .await?
    } else if phase == "resume" {
        let run = runtime
            .list_runs(None)
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| ruza::Error::NotFound("no run pending resume".into()))?;
        let approval = run
            .pending_approvals
            .first()
            .ok_or_else(|| ruza::Error::Conflict("run is not awaiting approval".into()))?;
        runtime
            .approve_tool_call(&approval.run_id, &approval.call_id)
            .await?;
        run
    } else {
        return Err(ruza::Error::Invalid("unknown test phase".into()));
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    loop {
        let current = runtime.get_run(&run.id).await?;
        if (phase == "prepare" && current.status == RunStatus::Suspended)
            || current.status == RunStatus::Success
        {
            let events = runtime.events(&run.id, 0, 1000).await?;
            let deltas = events
                .events
                .iter()
                .filter(|e| e.event_type == "text-delta")
                .count();
            let tools = events
                .events
                .iter()
                .filter(|e| e.event_type == "tool-result")
                .count();
            let uses: Vec<_> = events
                .events
                .iter()
                .filter(|e| e.event_type == "step-finish")
                .map(|e| e.payload["usage"].clone())
                .collect();
            println!(
                "phase={phase} status={:?} delta_batches={deltas} tools_completed={tools} model_calls={} usage={} final_output={}",
                current.status,
                uses.len(),
                json!(uses),
                current.output.unwrap_or(json!(null))
            );
            runtime.shutdown(Duration::from_secs(5)).await?;
            return Ok(());
        }
        if matches!(
            current.status,
            RunStatus::Failed
                | RunStatus::Canceled
                | RunStatus::Tripwire
                | RunStatus::OutcomeUnknown
        ) {
            println!(
                "phase={phase} status={:?} run did not complete",
                current.status
            );
            runtime.shutdown(Duration::from_secs(5)).await?;
            return Err(ruza::Error::Internal(
                "live test run failed; potentially sensitive upstream error omitted".into(),
            ));
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(ruza::Error::Internal("live test wait timed out".into()));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
