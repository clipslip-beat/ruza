//! Deleting threads and people for good: nothing of them is left, and nothing else is touched.

use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Error, ModelRef, Registry,
    RunStatus, Runtime, ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
    eval::{LiveScoreStatus, LiveScoringConfig, Scorer, ScorerKind},
    memory::{
        MemoryScope, ThreadTitleConfig,
        observations::{NewObservation, ObservationQuery},
    },
};
use serde_json::{Value, json};
use sqlx::{Connection as _, Row as _};
use std::{path::Path, time::Duration};

fn scripted(turns: Vec<ScriptedTurn>) -> AgentModel {
    AgentModel::Scripted { turns }
}

fn reference(kind: DefinitionKind, id: &str) -> DefinitionRef {
    DefinitionRef {
        kind,
        id: id.into(),
        version: "1".into(),
    }
}

/// An agent whose runs leave rows in most tables: tools, one with approval, a subagent, background
/// work, a grader and a title.
fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("lookup", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("refund", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "later",
            "1",
            WorkflowNode::tool("work", "lookup"),
        ))
        .unwrap();
    registry
        .register_background_workflow("launch", "1", reference(DefinitionKind::Workflow, "later"))
        .unwrap();
    let verdict = r#"{"value":1.0,"reason":"fine"}"#;
    for (id, text) in [("helper", "helped"), ("judge", verdict)] {
        let model = scripted(vec![ScriptedTurn::text(text)]);
        registry
            .register_agent(AgentDefinition::new(id, "1", model).with_instructions("Answer."))
            .unwrap();
    }
    let helper = registry
        .local_delegate_binding("helper", &reference(DefinitionKind::Agent, "helper"))
        .unwrap();
    let turns = vec![
        ScriptedTurn::tool_call("c1", "lookup", json!({"q": "SECRET-argument"})),
        ScriptedTurn::tool_call("c2", "delegate_helper", json!({"input": "SECRET-task"})),
        // Before the launch, so that the run its result starts can be stopped there.
        ScriptedTurn::tool_call("c3", "refund", json!({"q": "SECRET-refund"})),
        ScriptedTurn::tool_call("c4", "launch", json!({"input": {"q": "SECRET-later"}})),
        ScriptedTurn::text("SECRET-answer"),
    ];
    registry
        .register_agent(
            AgentDefinition::new("clerk", "1", scripted(turns))
                .with_tools(["lookup", "launch", "refund"])
                .with_delegates(vec![helper])
                .with_max_steps(8),
        )
        .unwrap();
    let titler = ModelRef {
        id: "titler".into(),
        version: "1".into(),
    };
    let model = scripted(vec![ScriptedTurn::text(r#"{"title":"SECRET-title"}"#)]);
    registry
        .register_model_source(titler.clone(), "titler", model)
        .unwrap();
    registry
        .set_thread_titles(ThreadTitleConfig::new(titler))
        .unwrap();
    let judge = Scorer {
        id: "judge".into(),
        version: "1".into(),
        kind: ScorerKind::Judge {
            agent: reference(DefinitionKind::Agent, "judge"),
            rubric: "Is it fine?".into(),
        },
    };
    registry
        .set_live_scoring(LiveScoringConfig::new(vec![judge], 1.0))
        .unwrap();
    registry
}

async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    for _ in 0..1500 {
        if done().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what} did not happen");
}

async fn start(runtime: &Runtime, thread: &ruza::ThreadId, request: &str) -> ruza::RunId {
    let target = Target::new(TargetKind::Agent, "clerk");
    let input = json!("PRIVATE-question");
    let run = runtime
        .start(StartRun::new(request, thread, target, input))
        .await
        .unwrap();
    until("the approval", async || {
        runtime.get_run(&run.id).await.unwrap().status == RunStatus::Suspended
    })
    .await;
    run.id
}

/// A thread of `person` with a finished run, and notes about both.
async fn conversation(runtime: &Runtime, person: &str) -> ruza::ThreadId {
    let thread = runtime
        .create_thread(None, Some(person.into()))
        .await
        .unwrap()
        .id;
    let (_, second) = approved(runtime, &thread, &format!("{person}-1")).await;
    runtime.cancel(&second).await.unwrap();
    until("the end of all work", async || {
        settled(runtime, &thread).await
    })
    .await;
    for thread_id in [Some(thread.clone()), None] {
        let scope = MemoryScope {
            resource_id: person.into(),
            thread_id,
        };
        runtime
            .update_working_memory(&scope, 0, "PRIVATE-memory")
            .await
            .unwrap();
        runtime
            .add_observation(NewObservation::new(scope.clone(), "fact", "PRIVATE-note"))
            .await
            .unwrap();
        runtime
            .ingest_keyword_text(&scope, "file", "PRIVATE-document text", 200)
            .await
            .unwrap();
    }
    thread
}

/// A finished run, and the one that the result of its background work started, which waits.
async fn approved(
    runtime: &Runtime,
    thread: &ruza::ThreadId,
    request: &str,
) -> (ruza::RunId, ruza::RunId) {
    let first = start(runtime, thread, request).await;
    let approvals = runtime.list_approvals(&first, None).await.unwrap();
    let call = approvals[0].call_id.clone();
    runtime.approve_tool_call(&first, &call).await.unwrap();
    let mut second = None;
    until("the run for the background result", async || {
        let runs = runtime.list_runs(Some(thread)).await.unwrap();
        second = runs
            .get(1)
            .filter(|run| run.status == RunStatus::Suspended)
            .map(|run| run.id.clone());
        second.is_some()
    })
    .await;
    (first, second.unwrap())
}

/// Whether title and grades are written.
async fn settled(runtime: &Runtime, thread: &ruza::ThreadId) -> bool {
    let first = &runtime.list_runs(Some(thread)).await.unwrap()[0];
    runtime.get_thread(thread).await.unwrap().title == "SECRET-title"
        && runtime.run_scores(&first.id).await.unwrap()[0].status == LiveScoreStatus::Completed
}

/// Every value in the database that contains one of `needles`, as `table.column`. Definitions are left
/// out: the script of the agent is part of its own.
async fn mentions(path: &Path, needles: &[&str]) -> Vec<String> {
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .read_only(true);
    let mut db = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE 'retrieval_fts_%' AND name NOT LIKE 'registered_%'",
    )
    .fetch_all(&mut db)
    .await
    .unwrap();
    let mut found = Vec::new();
    for table in tables {
        let columns = sqlx::query(sqlx::AssertSqlSafe(format!("PRAGMA table_info({table})")))
            .fetch_all(&mut db)
            .await
            .unwrap();
        for column in columns {
            let column: String = column.get("name");
            for needle in needles {
                let sql = format!("SELECT COUNT(*) FROM {table} WHERE instr(\"{column}\",?)>0");
                let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                    .bind(needle)
                    .fetch_one(&mut db)
                    .await
                    .unwrap();
                if count > 0 {
                    found.push(format!("{table}.{column}: {needle}"));
                }
            }
        }
    }
    let broken: Vec<String> = sqlx::query_scalar("SELECT \"table\" FROM pragma_foreign_key_check")
        .fetch_all(&mut db)
        .await
        .unwrap();
    assert!(broken.is_empty(), "dangling references in {broken:?}");
    found
}

#[tokio::test]
async fn deleting_a_person_leaves_no_trace_and_others_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let thread = conversation(&runtime, "ann").await;
    let runs = runtime.list_runs(Some(&thread)).await.unwrap();
    // What the scripted model says is SECRET, what the person and the program wrote PRIVATE.
    let mut needles = vec!["SECRET", "PRIVATE", "ann", thread.as_str()];
    needles.extend(runs.iter().map(|run| run.id.as_str()));
    let before = mentions(&path, &needles).await;
    for table in [
        "agent_messages",
        "background_tasks",
        "calls",
        "child_invocations",
        "events",
        "inbound_invocations",
        "live_score_jobs",
        "observations",
        "retrieval_chunks",
        "retrieval_fts",
        "thread_jobs",
        "working_memory",
    ] {
        assert!(
            before.iter().any(|it| it.starts_with(&format!("{table}."))),
            "the test does not cover {table}: {before:?}"
        );
    }

    assert_eq!(runtime.delete_resource("ann").await.unwrap(), 1);
    assert_eq!(mentions(&path, &needles).await, Vec::<String>::new());
    // Not in the free space of the files either.
    for file in ["db", "db-wal"] {
        let bytes = std::fs::read(dir.path().join(file)).unwrap_or_default();
        assert!(!bytes.windows(7).any(|it| it == b"PRIVATE"), "{file}");
    }
    let gone = runtime.get_thread(&thread).await.unwrap_err();
    assert!(matches!(gone, Error::NotFound(_)));
    assert_eq!(runtime.delete_resource("ann").await.unwrap(), 0);

    // The same request may come again, and someone else's data stays.
    let thread = conversation(&runtime, "ann").await;
    let other = conversation(&runtime, "bob").await;
    runtime.delete_resource("ann").await.unwrap();
    assert!(runtime.get_thread(&thread).await.is_err());
    assert!(!runtime.messages(&other).await.unwrap().is_empty());
    let run = &runtime.list_runs(Some(&other)).await.unwrap()[0];
    assert!(
        !runtime
            .events(&run.id, 0, 10)
            .await
            .unwrap()
            .events
            .is_empty()
    );
    let scope = MemoryScope {
        resource_id: "bob".into(),
        thread_id: None,
    };
    let hits = runtime
        .search_keywords(&scope, "document", 5)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    // The workspace still opens and works.
    runtime.shutdown(Duration::from_secs(10)).await.unwrap();
    drop(runtime);
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    for (person, threads) in [("ann", 0), ("bob", 1)] {
        let left = runtime.list_threads_of(person, None).await.unwrap();
        assert_eq!(left.len(), threads, "{person}");
    }
}

#[tokio::test]
async fn a_deleted_thread_takes_its_notes_but_not_those_about_the_person() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry())
        .await
        .unwrap();
    let thread = conversation(&runtime, "ann").await;
    runtime.delete_thread(&thread).await.unwrap();
    assert!(
        runtime
            .list_threads_of("ann", None)
            .await
            .unwrap()
            .is_empty()
    );
    let person = MemoryScope {
        resource_id: "ann".into(),
        thread_id: None,
    };
    let notes = runtime
        .list_observations(&ObservationQuery::new(person.clone()))
        .await
        .unwrap();
    assert_eq!(notes.len(), 1);
    assert!(runtime.get_working_memory(&person).await.unwrap().is_some());
}

#[tokio::test]
async fn threads_that_something_depends_on_stay() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry())
        .await
        .unwrap();
    let thread = runtime
        .create_thread(None, Some("ann".into()))
        .await
        .unwrap()
        .id;
    let (first, waiting) = approved(&runtime, &thread, "first").await;
    for refused in [
        runtime.delete_thread(&thread).await.unwrap_err(),
        runtime.delete_resource("ann").await.unwrap_err(),
    ] {
        assert!(matches!(refused, Error::ThreadBusy), "{refused:?}");
    }
    assert_eq!(
        runtime.get_run(&waiting).await.unwrap().status,
        RunStatus::Suspended
    );

    // Background work goes with the thread that started it, not on its own.
    let tasks = runtime.list_background_tasks(Some(&first)).await.unwrap();
    let child = tasks[0].task.run_id.clone().unwrap();
    let child = runtime.get_run(&child).await.unwrap();
    let refused = runtime.delete_thread(&child.thread_id).await.unwrap_err();
    assert!(matches!(refused, Error::Conflict(_)), "{refused:?}");
    for internal in ["obsjob:x", "experiment:x", "judge:x", "child:x"] {
        let refused = runtime.delete_resource(internal).await.unwrap_err();
        assert!(matches!(refused, Error::Conflict(_)));
    }
    let missing = runtime.delete_thread(&"thr_missing".into()).await;
    assert!(matches!(missing, Err(Error::NotFound(_))));
}
