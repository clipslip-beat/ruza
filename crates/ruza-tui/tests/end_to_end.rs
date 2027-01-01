//! Drives the TUI state machine and worker against a real in-process server over HTTP/WS with the
//! built-in coding tools: ask for a change, approve the file write from the keyboard, and see the
//! answer. A second interface then resumes the session and must show the same history.
//! The agent uses the offline scripted model, so no provider or API key is involved.

use ratatui::crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ruza::{AgentDefinition, AgentModel, Registry, Runtime, ScriptedTurn};
use ruza_client::{ApiClient, ConnectionConfig};
use ruza_tools::{ApprovalPolicy, Workspace};
use ruza_tui::{
    app::{App, AppEvent, Entry, StartMode, ToolState},
    worker::Worker,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};

fn key(code: KeyCode) -> AppEvent {
    AppEvent::Input(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)))
}

/// Feeds worker events into the app until `done` holds, pressing keys through `react`.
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
async fn coding_session_with_approval_survives_a_restart_of_the_interface() {
    let project = tempfile::tempdir().unwrap();
    let workspace = Workspace::new(project.path()).unwrap();
    let mut registry = Registry::new();
    let tools = ruza_tools::register(&mut registry, &workspace, ApprovalPolicy::OnRequest).unwrap();
    let model = AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call(
                "c1",
                "write_file",
                json!({"path": "notes/hello.txt", "content": "hi\n"}),
            ),
            ScriptedTurn::tool_call("c2", "read_file", json!({"path": "notes/hello.txt"})),
            ScriptedTurn::text("Created `notes/hello.txt`."),
        ],
    };
    registry
        .register_agent(
            AgentDefinition::new("ruza", "1", model)
                .with_instructions(ruza_tools::coding_instructions(&workspace))
                .with_tools(tools)
                .with_max_steps(8),
        )
        .unwrap();

    let data = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(data.path().join("workspace.sqlite"), registry)
            .await
            .unwrap(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        runtime.clone(),
        ruza_server::ServerConfig::default(),
        async move {
            let _ = stopped.await;
        },
    ));
    let client = || {
        ApiClient::new(ConnectionConfig {
            base_url: base_url.clone(),
            token: String::new(),
        })
        .unwrap()
    };

    let mut app = App::new("test");
    let mut sent = false;
    let approved = std::cell::Cell::new(false);
    drive(
        &mut app,
        client(),
        |app| {
            let mut keys = Vec::new();
            if app.ready && !sent {
                sent = true;
                keys.extend(
                    "create a greeting file"
                        .chars()
                        .map(|c| key(KeyCode::Char(c))),
                );
                keys.push(key(KeyCode::Enter));
            }
            if let Some(pending) = app.approvals.front()
                && !approved.get()
            {
                approved.set(true);
                assert_eq!(pending.tool, "write_file");
                keys.push(key(KeyCode::Char('y')));
            }
            keys
        },
        |app| {
            approved.get()
                && !app.is_busy()
                && matches!(app.transcript.last(), Some(Entry::Assistant { .. }))
        },
    )
    .await;
    assert_eq!(
        std::fs::read_to_string(project.path().join("notes/hello.txt")).unwrap(),
        "hi\n"
    );
    let shown = app.transcript.clone();
    assert_eq!(shown[0], Entry::User("create a greeting file".into()));
    assert!(
        matches!(&shown[1], Entry::Tool { name, state: ToolState::Done, output: Some(out), .. }
        if name == "write_file" && out.starts_with("Created notes/hello.txt"))
    );
    assert!(
        matches!(&shown[2], Entry::Tool { name, state: ToolState::Done, output: Some(out), .. }
        if name == "read_file" && out.contains("1\thi"))
    );
    assert_eq!(
        shown[3],
        Entry::Assistant {
            text: "Created `notes/hello.txt`.".into(),
            stream_id: None
        }
    );

    // A fresh interface resumes the latest session from durable events alone.
    let mut resumed = App::new("test").with_start(StartMode::Latest);
    drive(
        &mut resumed,
        client(),
        |_| Vec::new(),
        |app| app.thread.is_some() && !app.transcript.is_empty(),
    )
    .await;
    assert_eq!(resumed.transcript, shown);
    assert_eq!(
        resumed.thread.as_ref().unwrap().title,
        "create a greeting file"
    );

    let _ = stop.send(());
    server.await.unwrap().unwrap();
}
