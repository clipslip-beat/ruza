//! Background-agent process contracts using the shared real QUIC process fixture.
use super::*;
#[allow(dead_code)]
#[path = "guardrail_fixture.rs"]
mod fixture;
use axum::{Json, Router, extract::State, routing::post};
use std::sync::Mutex;

pub(super) fn model(directory: &Path, role: &str) -> AgentModel {
    let config = read_json(&directory.join("background-parent"));
    fixture::model(&format!("{}/{}", config["base"].as_str().unwrap(), role))
}

pub(super) fn register(registry: &mut Registry, directory: &Path, binding: DelegateBinding) {
    registry
        .register_background_agent("launch", "1", binding)
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("parent", "1", model(directory, "parent")).with_tools(["launch"]),
        )
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("gate", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "foreground",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("gate", "gate", json!({})),
                        ScriptedTurn::text("Foreground finished"),
                    ],
                },
            )
            .with_tools(["gate"]),
        )
        .unwrap();
    registry
        .register_agent(AgentDefinition::new(
            "reply",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("Earlier queued message answered")],
            },
        ))
        .unwrap();
}

pub(super) async fn write_state(runtime: &Runtime, parent_id: &ruza::RunId, directory: &Path) {
    let parent = runtime.get_run(parent_id).await.unwrap();
    if directory.join("busy.start").exists() {
        fs::remove_file(directory.join("busy.start")).unwrap();
        let foreground = runtime
            .start(StartRun::new(
                "foreground",
                &parent.thread_id,
                Target::new(TargetKind::Agent, "foreground"),
                json!("unrelated request"),
            ))
            .await
            .unwrap();
        runtime
            .enqueue_thread_message(StartRun::new(
                "earlier",
                &parent.thread_id,
                Target::new(TargetKind::Agent, "reply"),
                json!("earlier message"),
            ))
            .await
            .unwrap();
        write_json(&directory.join("busy.started"), &foreground.id);
    }
    if directory.join("busy.release").exists() {
        fs::remove_file(directory.join("busy.release")).unwrap();
        let id = read_json(&directory.join("busy.started"));
        let foreground = runtime.get_run(&id.as_str().unwrap().into()).await.unwrap();
        runtime
            .approve_tool_call(&foreground.id, &foreground.pending_approvals[0].call_id)
            .await
            .unwrap();
    }
    let tasks = runtime
        .list_background_tasks(Some(parent_id))
        .await
        .unwrap();
    let mut children = Vec::new();
    for task in &tasks {
        if let Some(id) = &task.task.run_id {
            children.extend(runtime.child_invocations(id).await.unwrap());
        }
    }
    write_json(
        &directory.join("parent.state"),
        &json!({
            "run":parent,"tasks":tasks,"children":children,
            "runs":runtime.list_runs(None).await.unwrap(),
            "inbox":runtime.list_thread_inbox(&parent.thread_id).await.unwrap(),
        }),
    );
}

#[derive(Clone)]
struct HttpState {
    requests: Arc<Mutex<Vec<(String, Value)>>>,
    token: String,
}

async fn respond(role: &str, state: HttpState, body: Value) -> impl axum::response::IntoResponse {
    state
        .requests
        .lock()
        .unwrap()
        .push((role.into(), body.clone()));
    let messages = body["messages"].to_string();
    let response = if role == "child" {
        if messages.contains("tool_result") {
            assert!(messages.contains(&state.token));
            fixture::sse(&state.token, None, false)
        } else {
            fixture::sse(
                "",
                Some(("effect-call", json!({"text":state.token}))),
                false,
            )
        }
    } else if messages.contains("background_result") {
        // Derive the answer from the actual returned envelope, not from the fixture's expected token.
        let start = messages
            .find("remotevalue")
            .expect("remote output missing from continuation request");
        let token: String = messages[start..]
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric())
            .collect();
        fixture::sse(&token.chars().rev().collect::<String>(), None, false)
    } else if messages.contains("tool_result") {
        fixture::sse("Background launched", None, false)
    } else {
        fixture::sse(
            "",
            Some(("launch-call", json!({"input":"explicit task"}))),
            false,
        )
        .replace("\"name\":\"effect\"", "\"name\":\"launch\"")
    };
    ([("content-type", "text/event-stream")], response)
}

struct Harness {
    _runtime: tokio::runtime::Runtime,
    directory: tempfile::TempDir,
    state: HttpState,
}
impl Harness {
    fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let state = HttpState {
            requests: Arc::new(Mutex::new(Vec::new())),
            token: format!(
                "remotevalue{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ),
        };
        let base = runtime.block_on(async {
            let router = Router::new()
                .route(
                    "/parent/v1/messages",
                    post(
                        |State(state): State<HttpState>, Json(body): Json<Value>| async {
                            respond("parent", state, body).await
                        },
                    ),
                )
                .route(
                    "/child/v1/messages",
                    post(
                        |State(state): State<HttpState>, Json(body): Json<Value>| async {
                            respond("child", state, body).await
                        },
                    ),
                )
                .with_state(state.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            base
        });
        write_json(
            &directory.path().join("background-parent"),
            &json!({"base":base}),
        );
        Self {
            _runtime: runtime,
            directory,
            state,
        }
    }
    fn path(&self) -> &Path {
        self.directory.path()
    }
    fn complete(&self, busy: bool) -> Value {
        let state = until(self.path(), "parent", |v| {
            v["tasks"][0]["continuation_status"] == "success"
        });
        assert_eq!(state["run"]["status"], "success");
        assert_eq!(state["run"]["output"], "Background launched");
        assert_eq!(state["tasks"].as_array().unwrap().len(), 1);
        assert_eq!(state["children"].as_array().unwrap().len(), 1);
        assert_eq!(state["children"][0]["snapshot"]["output"], self.state.token);
        assert_eq!(
            state["inbox"].as_array().unwrap().len(),
            if busy { 2 } else { 1 }
        );
        assert!(
            state["inbox"]
                .as_array()
                .unwrap()
                .iter()
                .all(|item| item["status"] == "dispatched")
        );
        let continuation = state["runs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["id"] == state["tasks"][0]["continuation_run_id"])
            .unwrap();
        assert_eq!(
            continuation["output"],
            self.state.token.chars().rev().collect::<String>()
        );
        assert_eq!(
            state["runs"].as_array().unwrap().len(),
            if busy { 5 } else { 3 }
        );
        let child = until(self.path(), "child", |v| {
            v["runs"][0]["status"] == "success"
        });
        assert_eq!(child["runs"].as_array().unwrap().len(), 1);
        assert_eq!(child["runs"][0]["output"], self.state.token);
        assert_eq!(
            state["children"][0]["snapshot"]["receipt"]["child_run_id"],
            child["runs"][0]["id"]
        );
        assert_eq!(state["children"][0]["history_lost"], false);
        assert_eq!(effects(self.path()), 1);
        let requests = self.state.requests.lock().unwrap();
        assert_eq!(
            requests.iter().filter(|(role, _)| role == "parent").count(),
            3
        );
        assert_eq!(
            requests.iter().filter(|(role, _)| role == "child").count(),
            2
        );
        if busy {
            let (_, request) = requests
                .iter()
                .rev()
                .find(|(role, _)| role == "parent")
                .unwrap();
            assert!(
                request["messages"]
                    .to_string()
                    .contains("Earlier queued message answered")
            );
            assert_eq!(state["inbox"][0]["request_id"], "earlier");
        }
        state
    }
    fn reopen_twice(&self, child: &mut Worker, parent: &mut Worker, busy: bool, first: &Value) {
        for _ in 0..2 {
            parent.kill();
            child.kill();
            *child = spawn(self.path(), "child", "normal");
            *parent = spawn(self.path(), "parent", "normal");
            let next = self.complete(busy);
            assert_eq!(next["tasks"], first["tasks"]);
            assert_eq!(next["inbox"], first["inbox"]);
            assert_eq!(next["run"], first["run"]);
            assert_eq!(next["children"][0]["id"], first["children"][0]["id"]);
        }
    }
}

#[test]
fn background_remote_offline_rejoins_and_preserves_busy_parent_fifo() {
    let h = Harness::new();
    let mut child = spawn(h.path(), "child", "normal");
    child.kill();
    let mut parent = spawn(h.path(), "parent", "normal");
    let offline = until(h.path(), "parent", |v| {
        v["run"]["status"] == "success" && v["children"][0]["last_error"] == "unreachable"
    });
    assert_eq!(offline["children"][0]["may_have_submitted"], false);
    assert_eq!(effects(h.path()), 0);
    fs::write(h.path().join("busy.start"), "start").unwrap();
    wait_file(h.path(), "busy.started");
    child = spawn(h.path(), "child", "normal");
    let queued = until(h.path(), "parent", |v| {
        v["tasks"][0]["inbox_status"] == "queued"
    });
    assert_eq!(queued["inbox"].as_array().unwrap().len(), 2);
    assert!(
        queued["inbox"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v["status"] == "queued" && v["run_id"].is_null())
    );
    assert_eq!(
        h.state
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(r, _)| r == "parent")
            .count(),
        2
    );
    fs::write(h.path().join("busy.release"), "release").unwrap();
    let first = h.complete(true);
    assert_eq!(first["run"], offline["run"]);
    h.reopen_twice(&mut child, &mut parent, true, &first);
}

#[test]
fn background_remote_committed_reply_loss_recovers_without_reexecution() {
    let h = Harness::new();
    let mut child = spawn(h.path(), "child", "normal");
    let mut parent = spawn(h.path(), "parent", "after_result");
    wait_file(h.path(), "parent.barrier");
    until(h.path(), "child", |v| v["runs"][0]["status"] == "success");
    child.kill();
    let offline = until(h.path(), "parent", |v| {
        v["children"][0]["last_error"] == "unreachable"
    });
    assert_eq!(offline["run"]["status"], "success");
    assert_eq!(offline["children"][0]["applied"], false);
    assert!(offline["tasks"][0]["inbox_id"].is_null());
    // Restart both processes after the remote success was committed but its reply was withheld.
    parent.kill();
    child = spawn(h.path(), "child", "normal");
    parent = spawn(h.path(), "parent", "normal");
    let first = h.complete(false);
    h.reopen_twice(&mut child, &mut parent, false, &first);
}

#[test]
#[cfg(feature = "test-hooks")]
fn background_remote_local_result_and_inbox_sigkill_reopen_twice() {
    for stage in ["result_before", "delivery_after"] {
        let h = Harness::new();
        let mut child = spawn(h.path(), "child", "normal");
        let mut parent = spawn(h.path(), "parent", stage);
        wait_file(h.path(), "background-ready");
        parent.kill();
        let (tasks, inboxes, children, successful_children, continuations): (i64, i64, i64, i64, i64) = h._runtime.block_on(async {
            let pool = sqlx::SqlitePool::connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(h.path().join("parent.sqlite"))).await.unwrap();
            let counts = sqlx::query_as("SELECT (SELECT count(*) FROM background_tasks),(SELECT count(*) FROM thread_inbox),(SELECT count(*) FROM child_invocations WHERE applied=1),(SELECT count(*) FROM tasks t JOIN runs r ON r.id=t.run_id WHERE json_extract(r.data,'$.status')='success'),(SELECT count(*) FROM thread_inbox WHERE run_id IS NOT NULL)").fetch_one(&pool).await.unwrap();
            pool.close().await;
            counts
        });
        assert_eq!(tasks, 1);
        assert_eq!(children, 1);
        assert_eq!(successful_children, 1);
        assert_eq!(continuations, 0);
        assert_eq!(inboxes, i64::from(stage == "delivery_after"));
        parent = spawn(h.path(), "parent", "normal");
        let first = h.complete(false);
        h.reopen_twice(&mut child, &mut parent, false, &first);
    }
}

#[test]
fn background_remote_acceptance_receipt_loss_restarts_only_parent() {
    let h = Harness::new();
    let mut child = spawn(h.path(), "child", "normal");
    let mut parent = spawn(h.path(), "parent", "after_acceptance");
    wait_file(h.path(), "parent.barrier");
    until(h.path(), "child", |v| v["runs"][0]["status"] == "success");
    let before = until(h.path(), "parent", |v| {
        v["run"]["status"] == "success" && v["children"][0]["may_have_submitted"] == true
    });
    assert!(before["children"][0]["snapshot"]["receipt"].is_null());
    assert_eq!(before["children"][0]["applied"], false);
    assert!(before["tasks"][0]["inbox_id"].is_null());
    assert_eq!(effects(h.path()), 1);
    parent.kill();
    parent = spawn(h.path(), "parent", "normal");
    let first = h.complete(false);
    assert_eq!(first["children"][0]["id"], before["children"][0]["id"]);
    assert_eq!(first["children"][0]["history_lost"], false);
    h.reopen_twice(&mut child, &mut parent, false, &first);
}
