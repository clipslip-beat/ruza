use ruza::code_mode::WasmtimeBackend;
use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind,
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: code_mode_wasm COMPONENT")?;
    let backend = Arc::new(WasmtimeBackend::load(path)?);
    let mut registry = Registry::new();
    registry.register_code_mode_with_backend("execute_js", "1", backend)?;
    registry.register_tool::<Value, Value, _>("echo", "1", false, |_, input| Ok(input))?;
    registry.set_tool_read_only("echo", "1", true)?;
    let scripts = [
        "let sum=0; for(const x of [2,3,5]) {const r=await tools.call('echo',{x});sum+=r.x;}return {sum};",
        "const r=await tools.call('echo',{values:['beta','alpha']});return {sorted:r.values.sort()};",
    ];
    for (index, source) in scripts.iter().enumerate() {
        registry.register_agent(
            AgentDefinition::new(
                format!("script-{index}"),
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("program", "execute_js", json!({"code":source})),
                        ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["execute_js", "echo"]),
        )?;
    }
    let dir = tempfile::tempdir()?;
    let runtime = Runtime::open(dir.path().join("state.db"), registry).await?;
    for index in 0..scripts.len() {
        let thread = runtime.create_thread(None, None).await?;
        let request = StartRun::new(
            format!("request-{index}"),
            thread.id,
            Target::new(TargetKind::Agent, format!("script-{index}")),
            json!("execute"),
        );
        let run = runtime.start(request.clone()).await?;
        let done = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let run = runtime.get_run(&run.id).await?;
                if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                    break Ok::<_, ruza::Error>(run);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        assert!(done.status == RunStatus::Success, "run failed: {done:?}");
        let calls = runtime.list_code_mode_calls(&run.id, None).await?;
        assert!(
            calls.len() == if index == 0 { 3 } else { 1 },
            "unexpected ledger count: {calls:?}"
        );
        for call in &calls {
            assert!(
                serde_json::to_value(&call.status)? == json!("completed"),
                "call not completed"
            );
            assert!(
                call.tool_id == "echo" && call.version.as_deref() == Some("1"),
                "wrong frozen tool"
            );
        }
        let expected = if index == 0 {
            json!({"sum":10})
        } else {
            json!({"sorted":["alpha","beta"]})
        };
        let events = runtime.events(&run.id, 0, 1000).await?;
        assert!(
            events
                .events
                .iter()
                .any(|event| event.event_type == "tool-result"
                    && event.payload.get("result") == Some(&expected)),
            "script result missing from durable events"
        );
        let replay = runtime.start(request).await?;
        assert!(replay.id == run.id, "replay created another run");
        assert!(
            runtime.list_code_mode_calls(&run.id, None).await?.len() == calls.len(),
            "replay added calls"
        );
        println!(
            "script={index} result={expected} completed_calls={} replay_same_run=true",
            calls.len()
        );
    }
    runtime.shutdown(Duration::from_secs(2)).await?;
    Ok(())
}
