//! Live tool output and compaction against a real in-process server, with scripted models.

use ratatui::crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ruza::{AgentDefinition, AgentModel, Registry, Runtime, ScriptedTurn};
use ruza_client::{ApiClient, ConnectionConfig};
use ruza_tools::{ApprovalPolicy, Workspace};
use ruza_tui::{
    app::{App, AppEvent, CONTEXT_MARKER, Entry, StartMode},
    worker::Worker,
};
use serde_json::json;
use std::{
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

fn key(code: KeyCode) -> AppEvent {
    AppEvent::Input(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)))
}

fn typed(text: &str) -> Vec<AppEvent> {
    let mut keys: Vec<AppEvent> = text.chars().map(|c| key(KeyCode::Char(c))).collect();
    keys.push(key(KeyCode::Enter));
    keys
}

struct Server {
    client: ApiClient,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
    _data: tempfile::TempDir,
}

async fn serve(registry: Registry) -> Server {
    serve_with_token(registry, None).await
}

async fn serve_with_token(registry: Registry, token: Option<&str>) -> Server {
    let data = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(data.path().join("db.sqlite"), registry)
            .await
            .unwrap(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = oneshot::channel::<()>();
    let config = ruza_server::ServerConfig {
        token: token.map(str::to_owned),
        ..Default::default()
    };
    let task = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        runtime,
        config,
        async move {
            let _ = stopped.await;
        },
    ));
    let client = ApiClient::new(ConnectionConfig {
        base_url,
        token: token.unwrap_or_default().to_owned(),
    })
    .unwrap();
    Server {
        client,
        stop,
        task,
        _data: data,
    }
}

async fn drive(
    app: &mut App,
    client: ApiClient,
    mut react: impl FnMut(&mut App) -> Vec<AppEvent>,
    done: impl Fn(&App) -> bool,
) {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let worker = Worker::new(client, tx);
    tokio::spawn(worker.clone().bootstrap(true));
    let outcome = tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(event) = rx.recv().await {
            for command in app.update(event) {
                worker.spawn(command);
            }
            for input in react(app) {
                for command in app.update(input) {
                    worker.spawn(command);
                }
            }
            if done(app) {
                return;
            }
        }
    })
    .await;
    assert!(
        outcome.is_ok(),
        "transcript: {:#?}\nstatus: {}",
        app.transcript,
        app.status
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn shell_output_streams_into_the_running_tool_entry() {
    let project = tempfile::tempdir().unwrap();
    let workspace = Workspace::new(project.path()).unwrap();
    let mut registry = Registry::new();
    let tools = ruza_tools::register(&mut registry, &workspace, ApprovalPolicy::FullAuto).unwrap();
    let model = AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call(
                "c1",
                "shell",
                json!({"command": "sleep 0.5; echo progress-line; sleep 1"}),
            ),
            ScriptedTurn::text("Done."),
        ],
    };
    registry
        .register_agent(
            AgentDefinition::new("ruza", "1", model)
                .with_tools(tools)
                .with_max_steps(4),
        )
        .unwrap();
    let server = serve(registry).await;
    let mut app = App::new("test");
    let sent = Cell::new(false);
    let seen = Cell::new(false);
    drive(
        &mut app,
        server.client.clone(),
        |app| {
            if app.transcript.iter().any(|entry| matches!(entry, Entry::Tool { live, .. } if live.iter().any(|line| line == "progress-line"))) {
                seen.set(true);
            }
            if app.ready && !sent.get() {
                sent.set(true);
                return typed("run it");
            }
            Vec::new()
        },
        |app| sent.get() && !app.is_busy() && matches!(app.transcript.last(), Some(Entry::Assistant { .. })),
    )
    .await;
    assert!(seen.get(), "live output never reached the interface");
    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn compaction_continues_in_a_new_session_that_carries_the_summary() {
    let mut registry = Registry::new();
    let model = AgentModel::Scripted {
        turns: vec![ScriptedTurn::text("We fixed the parser and tests pass.")],
    };
    registry
        .register_agent(AgentDefinition::new("ruza", "1", model))
        .unwrap();
    let server = serve(registry).await;
    let mut app = App::new("test").with_compaction(Some(10));
    let step = Cell::new(0);
    drive(
        &mut app,
        server.client.clone(),
        |app| match step.get() {
            0 if app.ready => {
                step.set(1);
                typed("fix the parser")
            }
            1 if !app.is_busy() && app.history_chars > 10 => {
                step.set(2);
                typed("now add docs")
            }
            _ => Vec::new(),
        },
        |app| {
            step.get() == 2
                && !app.compacting
                && !app.is_busy()
                && app.queued.is_empty()
                && app
                    .thread
                    .as_ref()
                    .is_some_and(|t| t.title.ends_with("(continued)"))
                && matches!(app.transcript.last(), Some(Entry::Assistant { .. }))
        },
    )
    .await;
    assert!(app.transcript.iter().any(
        |entry| matches!(entry, Entry::Notice(text) if text.starts_with("Context compacted"))
    ));
    let thread = app.thread.clone().unwrap();
    let messages = server
        .client
        .messages(&thread.id, None)
        .await
        .unwrap()
        .messages;
    let first = messages[0].content.as_str().unwrap();
    assert!(
        first.starts_with(CONTEXT_MARKER) && first.contains("We fixed the parser"),
        "{first}"
    );
    assert!(first.ends_with("now add docs"));
    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn shell_output_streams_over_token_authenticated_server() {
    let project = tempfile::tempdir().unwrap();
    let workspace = Workspace::new(project.path()).unwrap();
    let mut registry = Registry::new();
    let tools = ruza_tools::register(&mut registry, &workspace, ApprovalPolicy::FullAuto).unwrap();
    let model = AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call(
                "c1",
                "shell",
                json!({"command": "sleep 0.5; echo authed-progress-line; sleep 1"}),
            ),
            ScriptedTurn::text("Authenticated run finished."),
        ],
    };
    registry
        .register_agent(
            AgentDefinition::new("ruza", "1", model)
                .with_tools(tools)
                .with_max_steps(4),
        )
        .unwrap();
    let server = serve_with_token(registry, Some("secret-bearer-token-for-ws")).await;
    let mut app = App::new("authed");
    let sent = Cell::new(false);
    let seen = Cell::new(false);
    drive(
        &mut app,
        server.client.clone(),
        |app| {
            if app.transcript.iter().any(|entry| {
                matches!(
                    entry,
                    Entry::Tool { live, .. } if live.iter().any(|line| line == "authed-progress-line")
                )
            }) {
                seen.set(true);
            }
            if app.ready && !sent.get() {
                sent.set(true);
                return typed("stream over token auth");
            }
            Vec::new()
        },
        |app| {
            sent.get()
                && !app.is_busy()
                && matches!(app.transcript.last(), Some(Entry::Assistant { .. }))
        },
    )
    .await;
    assert!(
        seen.get(),
        "authenticated live progress never reached the interface"
    );
    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn reconciles_outcome_unknown_tool_call_and_continues_session_without_conflict() {
    let invocations = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let counter = invocations.clone();
    let step = move |_: ruza::ToolContext, _: serde_json::Value| -> ruza::Result<String> {
        if counter.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(ruza::Error::Internal(
                "simulated connection drop mid-execution".into(),
            ))
        } else {
            Ok("step verified".into())
        }
    };
    registry
        .register_tool("uncertain_step", "1", false, step)
        .unwrap();
    let model = AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call("c1", "uncertain_step", json!({"target": "staging"})),
            ScriptedTurn::text("Recovered and completed."),
        ],
    };
    registry
        .register_agent(
            AgentDefinition::new("ruza", "1", model)
                .with_tools(["uncertain_step"])
                .with_max_steps(4),
        )
        .unwrap();
    let server = serve_with_token(registry, Some("reconcile-token")).await;

    let mut first = App::new("test");
    let sent = Cell::new(false);
    drive(
        &mut first,
        server.client.clone(),
        |app| {
            if app.ready && !sent.get() {
                sent.set(true);
                return typed("deploy staging");
            }
            Vec::new()
        },
        |app| sent.get() && !app.unknown_calls.is_empty() && app.status == "reconciliation needed",
    )
    .await;
    let thread_id = first.thread.as_ref().unwrap().id.clone();
    assert_eq!(first.unknown_calls[0].tool, "uncertain_step");

    // Reopen the session, reconcile the unknown call with `f` (safe default), and send a new turn.
    let mut resumed = App::new("test").with_start(StartMode::Latest);
    let step = Cell::new(0);
    drive(
        &mut resumed,
        server.client.clone(),
        |app| match step.get() {
            0 if !app.unknown_calls.is_empty() => {
                step.set(1);
                vec![key(KeyCode::Char('f'))]
            }
            1 if !app.is_busy() && app.unknown_calls.is_empty() => {
                step.set(2);
                typed("retry staging")
            }
            _ => Vec::new(),
        },
        |app| {
            step.get() == 2
                && !app.is_busy()
                && matches!(
                    app.transcript.last(),
                    Some(Entry::Assistant { text, stream_id: None }) if text == "Recovered and completed."
                )
        },
    )
    .await;
    assert_eq!(resumed.thread.as_ref().unwrap().id, thread_id);
    assert_eq!(invocations.load(Ordering::SeqCst), 2);

    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_goes_on_from_an_earlier_message_and_keeps_the_original() {
    let turns = vec![ScriptedTurn::text("Done.")];
    let mut registry = Registry::new();
    registry
        .register_agent(AgentDefinition::new(
            "ruza",
            "1",
            AgentModel::Scripted { turns },
        ))
        .unwrap();
    let server = serve(registry).await;
    let mut app = App::new("local");
    let mut lines = vec!["/fork 1", "/fork 1", "second", "first"];
    let mut sessions = Vec::new();
    drive(
        &mut app,
        server.client.clone(),
        |app| {
            let settled = app.active_run.is_none() && app.target.is_some();
            let ready = match lines.len() {
                4 => settled,
                // Each answer has arrived, and then the copy.
                3 | 2 => settled && app.status == "ready" && app.composer.is_empty(),
                1 => app.composer.text() == "second",
                _ => false,
            };
            if !ready {
                return Vec::new();
            }
            sessions.push(app.thread.as_ref().map(|it| it.id.clone()));
            app.composer.clear();
            app.status = "typing".into();
            typed(lines.pop().unwrap())
        },
        |app| app.composer.text() == "first",
    )
    .await;
    // One message back shows the first answer only, and one more back an empty session.
    assert!(app.thread.is_none() && app.transcript.is_empty());
    let (original, copy) = (sessions[2].clone().unwrap(), sessions[3].clone().unwrap());
    assert_ne!(original, copy);
    assert_eq!(server.client.runs(Some(&original)).await.unwrap().len(), 2);
    let left = server.client.runs(Some(&copy)).await.unwrap();
    assert_eq!((left.len(), &left[0].input), (1, &json!("first")));
    let _ = server.stop.send(());
    server.task.await.unwrap().unwrap();
}
