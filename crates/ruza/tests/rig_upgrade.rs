//! Sessions left waiting by a release built on Rig 0.46 continue in this one. The fixtures are
//! checkpoints recorded from that release, not edited by hand.

use ruza::{
    AgentDefinition, AgentModel, Registry, Run, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind,
};
use serde_json::json;
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

const WAITING: &str = include_str!("fixtures/rig_0_46_waiting.json");
const PARTLY_ANSWERED: &str = include_str!("fixtures/rig_0_46_partly_answered.json");

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct In {
    n: u64,
}

type Calls = Arc<Mutex<Vec<String>>>;

async fn open(database: &Path, turn: ScriptedTurn, calls: &Calls) -> Runtime {
    let mut registry = Registry::new();
    for (id, approval) in [("ask", true), ("quick", false), ("slow", false)] {
        let calls = calls.clone();
        registry
            .register_tool::<In, String, _>(id, "1", approval, move |_, input| {
                calls.lock().unwrap().push(format!("{id}-{}", input.n));
                Ok(format!("{id}-{}", input.n))
            })
            .unwrap();
    }
    registry
        .register_agent(
            AgentDefinition::new(
                "agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![turn, ScriptedTurn::text("done")],
                },
            )
            .with_tools(["ask", "slow", "quick"])
            .with_max_steps(5),
        )
        .unwrap();
    Runtime::open(database, registry).await.unwrap()
}

async fn until(runtime: &Runtime, run: &ruza::RunId, status: RunStatus) -> Run {
    let mut last = None;
    for _ in 0..500 {
        let run = runtime.get_run(run).await.unwrap();
        if run.status == status {
            return run;
        }
        last = Some(run);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("run never became {status:?}: {last:?}");
}

/// Starts the same run with this build, then puts the recorded checkpoint in its place.
async fn upgraded(directory: &Path, turn: ScriptedTurn, saved: &str) -> (Runtime, Run, Calls) {
    let database = directory.join("workspace.sqlite");
    let calls = Calls::default();
    let runtime = open(&database, turn.clone(), &calls).await;
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "before-upgrade",
            thread.id,
            Target::new(TargetKind::Agent, "agent"),
            json!("prompt"),
        ))
        .await
        .unwrap();
    let run = until(&runtime, &run.id, RunStatus::Suspended).await;
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);

    let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", database.display()))
        .await
        .unwrap();
    let changed =
        sqlx::query("UPDATE agent_snapshots SET rig_version='0.46.0',snapshot=? WHERE run_id=?")
            .bind(saved.trim())
            .bind(&run.id)
            .execute(&pool)
            .await
            .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    // That release kept the messages in the checkpoint.
    sqlx::query("DELETE FROM agent_messages")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    (open(&database, turn, &calls).await, run, calls)
}

#[tokio::test]
async fn a_call_waiting_for_approval_can_be_approved_or_declined_after_the_upgrade() {
    for approve in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let turn = ScriptedTurn::tool_call("c1", "ask", json!({"n":3}));
        let (runtime, run, calls) = upgraded(directory.path(), turn, WAITING).await;
        let call = &run.pending_approvals[0].call_id;
        if approve {
            runtime.approve_tool_call(&run.id, call).await.unwrap();
        } else {
            runtime
                .decline_tool_call(&run.id, call, Some("not now".into()))
                .await
                .unwrap();
        }
        let run = until(&runtime, &run.id, RunStatus::Success).await;
        assert_eq!(run.output, Some(json!("done")));
        let expected: &[&str] = if approve { &["ask-3"] } else { &[] };
        assert_eq!(*calls.lock().unwrap(), expected);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn calls_answered_before_the_upgrade_are_not_run_again() {
    let directory = tempfile::tempdir().unwrap();
    let turn = ScriptedTurn::tool_call("c1", "quick", json!({"n":4})).with_tool_call(
        "c2",
        "ask",
        json!({"n":5}),
    );
    let (runtime, run, calls) = upgraded(directory.path(), turn, PARTLY_ANSWERED).await;
    runtime
        .approve_tool_call(&run.id, &run.pending_approvals[0].call_id)
        .await
        .unwrap();
    let run = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(run.output, Some(json!("done")));
    assert_eq!(*calls.lock().unwrap(), ["quick-4", "ask-5"]);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
