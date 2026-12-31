//! Images are measured as images, not by the length of their encoded data: one screenshot must
//! not push the conversation out of the history window or block the thread.

use ruza::{
    AgentDefinition, AgentModel, Message, Registry, RunStatus, Runtime, ScriptedTurn, StartRun,
    Target, TargetKind,
};
use serde_json::{Value, json};
use sqlx::Connection as _;
use std::path::Path;

fn image(bytes: usize) -> Value {
    json!([
        {"type": "text", "text": "what is this?"},
        {"type": "image", "data": "A".repeat(bytes), "media_type": "image/png"},
    ])
}

async fn open(path: &Path) -> Runtime {
    let mut registry = Registry::new();
    for (id, turns) in [
        ("answers", vec![ScriptedTurn::text("reply")]),
        // Has no turn to play, so its run fails.
        ("fails", vec![]),
    ] {
        registry
            .register_agent(AgentDefinition::new(
                id,
                "1",
                AgentModel::Scripted { turns },
            ))
            .unwrap();
    }
    Runtime::open(path, registry).await.unwrap()
}

async fn say(runtime: &Runtime, thread: &str, id: &str, agent: &str, input: Value) -> ruza::Run {
    runtime
        .generate_agent(StartRun::new(
            id,
            thread,
            Target::new(TargetKind::Agent, agent),
            input,
        ))
        .await
        .unwrap()
}

/// The messages a run was admitted with.
async fn history(path: &Path, run: &ruza::Run) -> Vec<Message> {
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(path);
    let mut db = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    let history: String = sqlx::query_scalar("SELECT history FROM run_contexts WHERE run_id=?")
        .bind(&run.id)
        .fetch_one(&mut db)
        .await
        .unwrap();
    serde_json::from_str(&history).unwrap()
}

#[tokio::test]
async fn a_large_image_stays_in_the_history_with_what_came_before() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let runtime = open(&path).await;
    let thread = runtime.create_thread(None, None).await.unwrap().id;
    say(&runtime, &thread, "name", "answers", json!("I am Ada")).await;
    say(&runtime, &thread, "image", "answers", image(300_000)).await;
    let run = say(&runtime, &thread, "next", "answers", json!("and left?")).await;
    let history = history(&path, &run).await;
    assert_eq!(history.len(), 4, "both earlier turns are in the window");
    assert_eq!(history[0].content, json!("I am Ada"));
    assert_eq!(history[2].content, image(300_000));
}

#[tokio::test]
async fn a_failed_run_with_an_image_does_not_block_the_thread() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let runtime = open(&path).await;
    let thread = runtime.create_thread(None, None).await.unwrap().id;
    let failed = say(&runtime, &thread, "image", "fails", image(300_000)).await;
    assert_eq!(failed.status, RunStatus::Failed);
    let run = say(&runtime, &thread, "again", "answers", json!("try again")).await;
    assert_eq!(run.status, RunStatus::Success);
    assert_eq!(history(&path, &run).await.len(), 1);
}

#[tokio::test]
async fn image_data_in_the_history_is_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let runtime = open(&path).await;
    let thread = runtime.create_thread(None, None).await.unwrap().id;
    for id in ["first", "second", "third"] {
        say(&runtime, &thread, id, "answers", image(1_900_000)).await;
    }
    let run = say(&runtime, &thread, "next", "answers", json!("compare")).await;
    // Two images fit into 4 MiB; the window ends before the third, oldest one.
    let history = history(&path, &run).await;
    let images = history.iter().filter(|message| message.content.is_array());
    assert_eq!(images.count(), 2);
}
