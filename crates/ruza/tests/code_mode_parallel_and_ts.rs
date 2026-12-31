#![cfg(feature = "code-mode")]
//! Tests bounded parallel read-only batching (`Promise.all` / `tools.all`), TypeScript stripping,
//! generated TypeScript tool declarations, and deterministic approval replay across batches.

#[path = "support/code_mode_fixture.rs"]
mod fixture;

use ruza::{AgentDefinition, Registry, RunStatus, Runtime, StartRun, Target, TargetKind};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Barrier;

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct ReadInput {
    key: String,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct WriteInput {
    summary: i64,
}

async fn settled(runtime: &Runtime, id: &ruza::RunId) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("run did not settle")
}

#[tokio::test]
async fn promise_all_executes_read_only_tools_concurrently_with_deterministic_ordinals() {
    // A 3-party barrier can only release if all three host calls are genuinely in-flight at once.
    let barrier = Arc::new(Barrier::new(3));
    let read_calls = Arc::new(AtomicUsize::new(0));
    let code = r#"
interface Entry { key: string; value: number }
const keys: string[] = ["a", "b", "c"];
const rows: Entry[] = (await Promise.all(
  keys.map((key: string): Promise<Entry> => tools.read_item({ key }))
)) as Entry[];
const total: number = rows.reduce((acc: number, row: Entry): number => acc + row.value, 0);
return { total, order: rows.map((r: Entry) => r.key) };
"#;
    let fixture = fixture::Fixture::start(code).await;
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    let b = barrier.clone();
    let count = read_calls.clone();
    registry
        .register_async_tool::<ReadInput, Value, _, _>("read_item", "1", false, move |_, input| {
            let b = b.clone();
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                b.wait().await;
                let value = match input.key.as_str() {
                    "a" => 10,
                    "b" => 20,
                    "c" => 30,
                    _ => 0,
                };
                // Stagger completion order to verify ordinals stay in deterministic request order.
                let delay = match input.key.as_str() {
                    "a" => 30,
                    "b" => 15,
                    _ => 0,
                };
                tokio::time::sleep(Duration::from_millis(delay)).await;
                Ok(json!({"key": input.key, "value": value}))
            }
        })
        .unwrap();
    registry.set_tool_read_only("read_item", "1", true).unwrap();
    registry
        .register_agent(
            AgentDefinition::new("programmer", "1", fixture::model(&fixture.base))
                .with_tools(["execute_js", "read_item"]),
        )
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "parallel-ts",
            thread.id,
            Target::new(TargetKind::Agent, "programmer"),
            json!("fetch all in parallel"),
        ))
        .await
        .unwrap();
    let done = settled(&runtime, &run.id).await;
    assert_eq!(done.status, RunStatus::Success, "{done:?}");
    assert_eq!(read_calls.load(Ordering::SeqCst), 3);

    // Check deterministic ordinal assignment regardless of finish order.
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0].ordinal, 0);
    assert_eq!(calls[0].input, json!({"key": "a"}));
    assert_eq!(calls[1].ordinal, 1);
    assert_eq!(calls[1].input, json!({"key": "b"}));
    assert_eq!(calls[2].ordinal, 2);
    assert_eq!(calls[2].input, json!({"key": "c"}));

    // Verify TypeScript declarations were advertised to the model in request 0.
    let requests = fixture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    let advertised = requests[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "execute_js")
        .unwrap()["description"]
        .as_str()
        .unwrap();
    assert!(
        advertised.contains("interface Tools") && advertised.contains("read_item(args:"),
        "expected TypeScript declarations in tool description: {advertised}"
    );

    let tool_result = requests[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|m| m["content"].as_array().into_iter().flatten())
        .find(|block| block["type"] == "tool_result")
        .unwrap();
    let text = tool_result["content"]
        .as_str()
        .or_else(|| tool_result["content"][0]["text"].as_str())
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(text).unwrap(),
        json!({"total": 60, "order": ["a", "b", "c"]})
    );

    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn parallel_reads_before_approved_write_replay_without_reexecuting_reads() {
    let read_invocations = Arc::new(AtomicUsize::new(0));
    let writes = Arc::new(Mutex::new(Vec::<i64>::new()));
    let code = r#"
type Pair = [number, number];
const results = await tools.all([
  { name: "read_item", args: { key: "x" } },
  ["read_item", { key: "y" }],
]);
const vals: Pair = [results[0].value, results[1].value];
const total: number = vals[0] + vals[1];
const saved = await tools.save_summary({ summary: total });
return saved;
"#;
    let fixture = fixture::Fixture::start(code).await;
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    let read_count = read_invocations.clone();
    registry
        .register_tool::<ReadInput, Value, _>("read_item", "1", false, move |_, input| {
            read_count.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"value": if input.key == "x" { 13 } else { 29 }}))
        })
        .unwrap();
    registry.set_tool_read_only("read_item", "1", true).unwrap();
    let seen_writes = writes.clone();
    registry
        .register_tool::<WriteInput, Value, _>("save_summary", "1", true, move |_, input| {
            seen_writes.lock().unwrap().push(input.summary);
            Ok(json!({"saved": input.summary}))
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("programmer", "1", fixture::model(&fixture.base)).with_tools([
                "execute_js",
                "read_item",
                "save_summary",
            ]),
        )
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "parallel-then-write",
            thread.id,
            Target::new(TargetKind::Agent, "programmer"),
            json!("read in parallel then write"),
        ))
        .await
        .unwrap();
    let suspended = settled(&runtime, &run.id).await;
    assert_eq!(suspended.status, RunStatus::Suspended, "{suspended:?}");
    assert_eq!(suspended.pending_approvals.len(), 1);
    assert_eq!(suspended.pending_approvals[0].tool_id, "save_summary");
    assert_eq!(suspended.pending_approvals[0].input, json!({"summary": 42}));
    assert_eq!(read_invocations.load(Ordering::SeqCst), 2);
    assert!(writes.lock().unwrap().is_empty());

    runtime
        .approve_tool_call(&run.id, &suspended.pending_approvals[0].call_id)
        .await
        .unwrap();
    let done = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if !matches!(
                current.status,
                RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
            ) {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(done.status, RunStatus::Success, "{done:?}");
    // Parallel reads were replayed from ledger — never executed a second time!
    assert_eq!(read_invocations.load(Ordering::SeqCst), 2);
    assert_eq!(*writes.lock().unwrap(), vec![42]);

    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0].ordinal, 0);
    assert_eq!(calls[1].ordinal, 1);
    assert_eq!(calls[2].ordinal, 2);
    assert_eq!(calls[2].tool_id, "save_summary");

    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn mixed_read_and_gated_write_in_promise_all_falls_back_sequentially_for_approval() {
    let read_invocations = Arc::new(AtomicUsize::new(0));
    let write_invocations = Arc::new(AtomicUsize::new(0));
    let code =
        "return await Promise.all([tools.read_item({key:'k'}), tools.save_summary({summary:7})]);";
    let fixture = fixture::Fixture::start(code).await;
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    let r = read_invocations.clone();
    registry
        .register_tool::<ReadInput, Value, _>("read_item", "1", false, move |_, _| {
            r.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"ok": true}))
        })
        .unwrap();
    registry.set_tool_read_only("read_item", "1", true).unwrap();
    let w = write_invocations.clone();
    registry
        .register_tool::<WriteInput, Value, _>("save_summary", "1", true, move |_, input| {
            w.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"saved": input.summary}))
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("programmer", "1", fixture::model(&fixture.base)).with_tools([
                "execute_js",
                "read_item",
                "save_summary",
            ]),
        )
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "mixed-batch",
            thread.id,
            Target::new(TargetKind::Agent, "programmer"),
            json!("mixed batch"),
        ))
        .await
        .unwrap();
    let suspended = settled(&runtime, &run.id).await;
    assert_eq!(suspended.status, RunStatus::Suspended, "{suspended:?}");
    assert_eq!(read_invocations.load(Ordering::SeqCst), 1);
    assert_eq!(write_invocations.load(Ordering::SeqCst), 0);
    assert_eq!(suspended.pending_approvals.len(), 1);
    assert_eq!(suspended.pending_approvals[0].tool_id, "save_summary");

    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
