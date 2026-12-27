#[path = "support/guardrail_fixture.rs"]
#[allow(dead_code)]
mod fixture;
use fixture::{ModelFixture, model, sse};
use ruza::{
    AgentDefinition, ModelRef, Registry, RunStatus, Runtime, StartRun, Target, TargetKind,
    memory::{ContextWindow, ObservationMemoryConfig, ObservationScope, SemanticObservationConfig},
};
use serde_json::json;
use std::time::Duration;

fn registry(base: &str) -> Registry {
    registry_for_capacity(base, 2)
}
fn registry_for_capacity(base: &str, max_notes: usize) -> Registry {
    let mut registry = Registry::new();
    let reference = ModelRef {
        id: "memory-model".into(),
        version: "1".into(),
    };
    registry
        .register_model_source(reference.clone(), "Memory fixture", model(base))
        .unwrap();
    registry
        .register_agent(AgentDefinition::new("assistant", "1", model(base)))
        .unwrap();
    registry
        .set_semantic_observation_memory(SemanticObservationConfig {
            observer_model: reference.clone(),
            reflector_model: reference,
            limits: ObservationMemoryConfig {
                max_notes,
                ..Default::default()
            },
            scope: Default::default(),
        })
        .unwrap();
    registry
}
async fn completed(pool: &sqlx::SqlitePool, id: &str) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let status: Option<String> =
                sqlx::query_scalar("SELECT status FROM observation_jobs WHERE run_id=?")
                    .bind(id)
                    .fetch_optional(pool)
                    .await
                    .unwrap();
            assert_ne!(status.as_deref(), Some("failed"));
            if status.as_deref() == Some("completed") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
fn request(id: &str, thread: &str) -> StartRun {
    StartRun::new(
        id,
        thread,
        Target::new(TargetKind::Agent, "assistant"),
        json!("Remember my preferences."),
    )
    .with_context_window(ContextWindow {
        last_messages: 0,
        max_chars: 0,
    })
}
#[tokio::test]
async fn semantic_observer_reflector_context_and_recovery_use_loopback_model() {
    let fixture = ModelFixture::start(vec![
        sse("First conversation.", None, false),
        sse(r#"{"note":"Prefers Rust."}"#, None, false),
        sse("Second conversation.", None, false),
        sse(r#"{"note":"Release is Friday."}"#, None, false),
        sse(r#"{"note":"Prefers Rust; release Friday."}"#, None, false),
        sse("I remember.", None, false),
        sse(r#"{"note":"Preferences remain unchanged."}"#, None, false),
        sse(r#"{"note":"Prefers Rust; release Friday."}"#, None, false),
    ])
    .await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("semantic.sqlite");
    let runtime = Runtime::open(&path, registry(&fixture.base)).await.unwrap();
    let pool =
        sqlx::SqlitePool::connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
            .await
            .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let first = runtime
        .generate_agent(request("first", &thread.id))
        .await
        .unwrap();
    assert_eq!(first.status, RunStatus::Success);
    completed(&pool, &first.id).await;
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    // Simulate recovery between the observer model commit and applying its note.
    sqlx::query(
        "DELETE FROM observations WHERE source_run_id=? AND category='__ruza_semantic_note_v1'",
    )
    .bind(&first.id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE observation_jobs SET status='queued' WHERE run_id=?")
        .bind(&first.id)
        .execute(&pool)
        .await
        .unwrap();
    let paused = Runtime::open(&path, registry_for_capacity(&fixture.base, 3))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    let pending: String = sqlx::query_scalar("SELECT status FROM observation_jobs WHERE run_id=?")
        .bind(&first.id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(pending, "queued");
    assert_eq!(fixture.requests.lock().unwrap().len(), 2);
    paused.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(paused);
    let runtime = Runtime::open(&path, registry(&fixture.base)).await.unwrap();
    completed(&pool, &first.id).await;
    assert_eq!(fixture.requests.lock().unwrap().len(), 2);
    let second = runtime
        .generate_agent(request("second", &thread.id))
        .await
        .unwrap();
    assert_eq!(second.status, RunStatus::Success);
    completed(&pool, &second.id).await;
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM observations WHERE scope_id=? AND category='__ruza_semantic_note_v1'",
    )
    .bind(&thread.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    // Replaying an interrupted final application must reuse the durable model run.
    sqlx::query("UPDATE observation_jobs SET status='queued' WHERE run_id=?")
        .bind(&second.id)
        .execute(&pool)
        .await
        .unwrap();
    let runtime = Runtime::open(&path, registry(&fixture.base)).await.unwrap();
    completed(&pool, &second.id).await;
    assert_eq!(fixture.requests.lock().unwrap().len(), 5);
    let third = runtime
        .generate_agent(request("third", &thread.id))
        .await
        .unwrap();
    assert_eq!(third.status, RunStatus::Success);
    completed(&pool, &third.id).await;
    let requests = fixture.requests.lock().unwrap().clone();
    assert!(requests[2].to_string().contains("Prefers Rust."));
    assert!(requests[4].to_string().contains("Release is Friday."));
    assert!(
        requests[5]
            .to_string()
            .contains("Prefers Rust; release Friday.")
    );
    assert_eq!(requests.len(), 8);
    drop(requests);
    // Internal Agents and job threads cannot be started via the ordinary SDK admission path.
    let hidden_thread: String = sqlx::query_scalar(
        "SELECT id FROM threads WHERE json_extract(data,'$.resource_id') LIKE 'obsjob:%' LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        runtime
            .start(request("forbidden", &hidden_thread))
            .await
            .is_err()
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    pool.close().await;
}

#[tokio::test]
async fn resource_scoped_notes_follow_the_user_across_threads() {
    let fixture = ModelFixture::start(vec![
        sse("Noted.", None, false),
        sse(r#"{"note":"Prefers Rust."}"#, None, false),
        sse("Using Rust.", None, false),
        sse(r#"{"note":"Still prefers Rust."}"#, None, false),
    ])
    .await;
    let mut registry = Registry::new();
    let reference = ModelRef {
        id: "memory-model".into(),
        version: "1".into(),
    };
    registry
        .register_model_source(reference.clone(), "Memory fixture", model(&fixture.base))
        .unwrap();
    registry
        .register_agent(AgentDefinition::new("assistant", "1", model(&fixture.base)))
        .unwrap();
    registry
        .set_semantic_observation_memory(SemanticObservationConfig {
            observer_model: reference.clone(),
            reflector_model: reference,
            limits: ObservationMemoryConfig::default(),
            scope: ObservationScope::Resource,
        })
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("resource.sqlite");
    let runtime = Runtime::open(&path, registry).await.unwrap();
    let pool =
        sqlx::SqlitePool::connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
            .await
            .unwrap();
    let first_thread = runtime
        .create_thread(None, Some("user-1".into()))
        .await
        .unwrap();
    let first = runtime
        .generate_agent(request("first", &first_thread.id))
        .await
        .unwrap();
    completed(&pool, &first.id).await;
    // A different thread of the same user sees the note written in the first one.
    let second_thread = runtime
        .create_thread(None, Some("user-1".into()))
        .await
        .unwrap();
    let second = runtime
        .generate_agent(request("second", &second_thread.id))
        .await
        .unwrap();
    assert_eq!(second.status, RunStatus::Success);
    let requests = fixture.requests.lock().unwrap().clone();
    assert!(
        requests[2].to_string().contains("Prefers Rust."),
        "{}",
        requests[2]
    );
    let scope: (String, String) =
        sqlx::query_as("SELECT scope_kind,scope_id FROM observations WHERE source_run_id=?")
            .bind(&first.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(scope, ("resource".to_owned(), "user-1".to_owned()));
    completed(&pool, &second.id).await;
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
