//! Version 25 stores the messages of agent runs one by one; a run that was waiting continues.

#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::{
    AgentDefinition, AgentModel, Registry, Run, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind,
};
use serde_json::{Value, json};
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};
use std::{path::Path, time::Duration};

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct In {
    n: u64,
}

async fn open(path: &Path) -> Runtime {
    let mut registry = Registry::new();
    for (id, approval) in [("quick", false), ("ask", true)] {
        registry
            .register_tool::<In, String, _>(id, "1", approval, move |_, input| {
                Ok(format!("{id}-{}", input.n))
            })
            .unwrap();
    }
    let turns = vec![
        ScriptedTurn::tool_call("c1", "quick", json!({"n":1})),
        ScriptedTurn::tool_call("c2", "ask", json!({"n":2})),
        ScriptedTurn::text("done"),
    ];
    registry
        .register_agent(
            AgentDefinition::new("agent", "1", AgentModel::Scripted { turns })
                .with_instructions("be brief")
                .with_tools(["quick", "ask"])
                .with_max_steps(5),
        )
        .unwrap();
    Runtime::open(path, registry).await.unwrap()
}

async fn close(runtime: Runtime, path: &Path) {
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(path).await;
}

async fn pool(path: &Path) -> SqlitePool {
    SqlitePool::connect_with(SqliteConnectOptions::new().filename(path))
        .await
        .unwrap()
}

async fn until(runtime: &Runtime, run: &ruza::RunId, done: impl Fn(&Run) -> bool) -> Run {
    for _ in 0..1000 {
        let run = runtime.get_run(run).await.unwrap();
        if done(&run) {
            return run;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("run {run} did not get there");
}

/// The snapshot as version 24 wrote it: every message in the state, and again in the step.
fn whole(snapshot: &str, rows: &[String]) -> String {
    let mut value: Value = serde_json::from_str(snapshot).unwrap();
    assert_eq!(value["format_version"], 4);
    let messages: Vec<Value> = rows
        .iter()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect();
    let history = value["messages"][0].as_u64().unwrap() as usize;
    value.as_object_mut().unwrap().remove("messages");
    if history > 0 {
        value["state"]["chat_history"] = messages[..history].into();
    }
    value["state"]["new_messages"] = messages[history..].into();
    let mut instructions = Value::Null;
    for part in ["input", "effective"] {
        let Some(request) = value["step"].get_mut(part) else {
            continue;
        };
        if request["instructions"].is_null() {
            request["instructions"] = instructions.clone();
        }
        instructions = request["instructions"].clone();
        let mut whole = Vec::new();
        for part in request["messages"].as_array().unwrap() {
            match (part[0].as_u64(), part[1].as_u64()) {
                (Some(start), Some(count)) => {
                    let start = start as usize;
                    whole.extend_from_slice(&messages[start..start + count as usize]);
                }
                _ => whole.push(part.clone()),
            }
        }
        request["messages"] = whole.into();
    }
    value["format_version"] = json!(2);
    value.to_string()
}

#[tokio::test]
async fn a_run_that_waited_in_version_24_continues_and_a_damaged_25_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v24.sqlite");
    let runtime = open(&path).await;
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "r1",
            &thread.id,
            Target::new(TargetKind::Agent, "agent"),
            json!("go"),
        ))
        .await
        .unwrap();
    let asked = |run: &Run| !run.pending_approvals.is_empty();
    until(&runtime, &run.id, asked).await;
    close(runtime, &path).await;

    let database = pool(&path).await;
    let snapshot: String = sqlx::query_scalar("SELECT snapshot FROM agent_snapshots")
        .fetch_one(&database)
        .await
        .unwrap();
    let rows: Vec<String> = sqlx::query_scalar("SELECT data FROM agent_messages ORDER BY position")
        .fetch_all(&database)
        .await
        .unwrap();
    assert!(rows.len() >= 3, "prompt, first call and its result");
    assert!(
        !snapshot.contains("quick-1"),
        "the snapshot leaves messages out: {snapshot}"
    );
    sqlx::query("UPDATE agent_snapshots SET snapshot=?")
        .bind(whole(&snapshot, &rows))
        .execute(&database)
        .await
        .unwrap();
    for sql in [
        "DROP TABLE agent_messages",
        "DROP INDEX runs_open",
        "PRAGMA user_version=24",
    ] {
        sqlx::query(sql).execute(&database).await.unwrap();
    }
    database.close().await;

    let runtime = open(&path).await;
    let waiting = until(&runtime, &run.id, asked).await;
    runtime
        .approve_tool_call(&run.id, &waiting.pending_approvals[0].call_id)
        .await
        .unwrap();
    let done = until(&runtime, &run.id, |run| run.status == RunStatus::Success).await;
    assert_eq!(done.output, Some(json!("done")));
    close(runtime, &path).await;

    let database = pool(&path).await;
    let version: i64 = sqlx::query_scalar("PRAGMA user_version")
        .fetch_one(&database)
        .await
        .unwrap();
    assert_eq!(version, 25);
    let stored: Vec<String> =
        sqlx::query_scalar("SELECT data FROM agent_messages ORDER BY position")
            .fetch_all(&database)
            .await
            .unwrap();
    assert_eq!(
        stored[..rows.len()],
        rows,
        "the converted messages are the same"
    );
    assert!(stored.iter().any(|message| message.contains("ask-2")));
    let finished: String = sqlx::query_scalar("SELECT snapshot FROM agent_snapshots")
        .fetch_one(&database)
        .await
        .unwrap();
    for said in ["quick-1", "ask-2"] {
        assert!(!finished.contains(said), "stored twice: {finished}");
    }
    let backups = std::fs::read_dir(dir.path())
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().contains(".pre-v25-")
        })
        .count();
    assert_eq!(backups, 1);
    let index: String = sqlx::query_scalar("SELECT sql FROM sqlite_master WHERE name='runs_open'")
        .fetch_one(&database)
        .await
        .unwrap();
    database.close().await;
    for (broken_by, missing) in [
        ("DROP INDEX runs_open".to_owned(), "index"),
        (format!("{index}; DROP TABLE agent_messages"), "table"),
    ] {
        let database = SqlitePool::connect_with(SqliteConnectOptions::new().filename(&path))
            .await
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(broken_by))
            .execute(&database)
            .await
            .unwrap();
        database.close().await;
        let refused = Runtime::open(&path, Registry::new()).await;
        assert!(refused.is_err(), "opened without the {missing}");
    }
}
