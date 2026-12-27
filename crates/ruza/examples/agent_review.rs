//! Offline scripted authoring demo: calls no real provider and needs no keys.
//! The script returns candidates in order and does not understand feedback; the Runtime adds feedback to the retry request.
use ruza::{
    AgentDefinition, AgentModel, OutputStepDecision, Registry, RunStatus, Runtime, ScriptedTurn,
    StartRun, Target, TargetKind, processors::ProcessorRef,
};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct DemoInput {
    value: String,
}

#[tokio::main]
async fn main() -> ruza::Result<()> {
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let reviews = Arc::new(AtomicUsize::new(0));
    let observed_retry = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let calls = tool_calls.clone();
    // Only mutates the example's in-memory counter to prove the tool was not dispatched; there are no external side effects.
    registry.register_tool::<DemoInput, String, _>("demo_tool", "1", false, move |_, input| {
        calls.fetch_add(1, Ordering::SeqCst);
        Ok(input.value)
    })?;

    let checks = reviews.clone();
    let retries = observed_retry.clone();
    registry.processors_mut().register_output_step(
        "review",
        "1",
        json!({"type":"object"}),
        move |context, response, _config| {
            // The counter is example telemetry only; an async check may be recomputed if it crashes before the decision commits.
            checks.fetch_add(1, Ordering::SeqCst);
            retries.store(context.retry_count, Ordering::SeqCst);
            async move {
                if !response.tool_calls.is_empty() {
                    Ok(OutputStepDecision::Retry {
                        feedback: "No tools are needed for this task; please answer directly."
                            .into(),
                    })
                } else {
                    Ok(OutputStepDecision::Accept)
                }
            }
        },
    )?;

    registry.register_agent(
        AgentDefinition::new(
            "review-demo",
            "1",
            AgentModel::Scripted {
                turns: vec![
                    ScriptedTurn::text("This candidate will not be published.").with_tool_call(
                        "rejected-call",
                        "demo_tool",
                        json!({"value":"should not execute"}),
                    ),
                    ScriptedTurn::text("Answered directly without executing tools."),
                ],
            },
        )
        .with_tools(["demo_tool"])
        .with_max_steps(2)
        .with_max_processor_retries(1)
        .with_output_processors(vec![ProcessorRef::new("review", "1", json!({}))]),
    )?;

    let directory = tempfile::tempdir()?;
    let runtime = Runtime::open(directory.path().join("workspace.sqlite"), registry).await?;
    let result: ruza::Result<_> = async {
        let thread = runtime.create_thread(None, None).await?;
        let run = runtime
            .generate_agent(StartRun::new(
                "offline-review-example",
                thread.id,
                Target::new(TargetKind::Agent, "review-demo"),
                json!("Please answer directly without using tools."),
            ))
            .await?;
        if run.status != RunStatus::Success
            || tool_calls.load(Ordering::SeqCst) != 0
            || reviews.load(Ordering::SeqCst) != 2
            || observed_retry.load(Ordering::SeqCst) != 1
            || run.output != Some(json!("Answered directly without executing tools."))
        {
            return Err(ruza::Error::Internal(
                "offline candidate review example did not meet expectations".into(),
            ));
        }
        Ok(run)
    }
    .await;
    // Even when the check fails, shut the runtime down cleanly before releasing the temporary workspace.
    runtime.shutdown(Duration::from_secs(5)).await?;
    let run = result?;
    println!("Offline Scripted demo (not a real Provider):");
    println!("Reviewed 2 times, retried with feedback 1 time, rejected tool executions: 0.");
    println!("Result: {}", run.output.unwrap_or_default());
    Ok(())
}
