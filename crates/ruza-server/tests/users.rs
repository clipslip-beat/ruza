//! People with their own tokens on one server, over real HTTP.
use reqwest::{Method, StatusCode};
use ruza::{AgentDefinition, AgentModel, Registry, Runtime, ScriptedTurn};
use ruza_server::{ServerConfig, User};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

struct Server {
    url: String,
    http: reqwest::Client,
    _dir: tempfile::TempDir,
}

impl Server {
    async fn start() -> Self {
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("refund", "1", true, |_, input| Ok(input))
            .unwrap();
        let agent = AgentDefinition::new(
            "clerk",
            "1",
            AgentModel::Scripted {
                turns: vec![
                    ScriptedTurn::tool_call("c", "refund", json!({"order": 7})),
                    ScriptedTurn::text("done"),
                ],
            },
        );
        registry
            .register_agent(agent.with_tools(["refund"]))
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("users.db"), registry)
            .await
            .unwrap();
        let config = ServerConfig {
            token: Some("admin-token".into()),
            users: vec![
                User::new("ann", "ann-token").unwrap(),
                User::new("bob", "bob-token").unwrap(),
            ],
            ..ServerConfig::default()
        };
        config.validate().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(ruza_server::serve(listener, Arc::new(runtime), config));
        Self {
            url,
            http: reqwest::Client::new(),
            _dir: dir,
        }
    }

    async fn send(
        &self,
        who: &str,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut request = self
            .http
            .request(method, format!("{}{path}", self.url))
            .bearer_auth(format!("{who}-token"));
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.unwrap();
        let status = response.status();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    async fn get(&self, who: &str, path: &str) -> (StatusCode, Value) {
        self.send(who, Method::GET, path, None).await
    }

    async fn post(&self, who: &str, path: &str, body: Value) -> (StatusCode, Value) {
        self.send(who, Method::POST, path, Some(body)).await
    }

    /// A thread of `who` with a run that waits for approval.
    async fn waiting_run(&self, who: &str) -> (String, String) {
        let (status, thread) = self
            .post(who, "/v1/threads", json!({"title": format!("{who}'s")}))
            .await;
        assert_eq!(status, StatusCode::CREATED, "{thread}");
        let thread = thread["id"].as_str().unwrap().to_owned();
        let (status, run) = self
            .post(who, "/v1/runs", start(&format!("{who}-1"), &thread))
            .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{run}");
        let run = run["id"].as_str().unwrap().to_owned();
        for _ in 0..200 {
            if self.get(who, &format!("/v1/runs/{run}")).await.1["status"] == "suspended" {
                return (thread, run);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the run never waited for approval");
    }
}

fn start(request: &str, thread: &str) -> Value {
    json!({
        "request_id": request, "thread_id": thread, "input": "Refund order 7.",
        "target": {"kind": "agent", "id": "clerk", "version": "1"},
    })
}

fn ids(list: &Value) -> Vec<&str> {
    let list = list.as_array().unwrap();
    list.iter().map(|it| it["id"].as_str().unwrap()).collect()
}

#[tokio::test]
async fn users_work_in_their_own_threads_and_do_not_see_others() {
    let server = Server::start().await;
    let (ann_thread, ann_run) = server.waiting_run("ann").await;
    let (bob_thread, bob_run) = server.waiting_run("bob").await;

    // Lists show a user their own, and the administrator everything.
    for (who, threads, runs) in [
        ("ann", vec![&ann_thread], vec![&ann_run]),
        ("bob", vec![&bob_thread], vec![&bob_run]),
        (
            "admin",
            vec![&ann_thread, &bob_thread],
            vec![&ann_run, &bob_run],
        ),
    ] {
        let listed = server.get(who, "/v1/threads").await.1;
        assert_eq!(ids(&listed["threads"]), threads, "{who}");
        let listed = server.get(who, "/v1/runs").await.1;
        assert_eq!(ids(&listed["runs"]), runs, "{who}");
        // Asking for someone else's by name does not help.
        let path = "/v1/runs/suspended?resource_id=user:bob";
        let listed = server.get(who, path).await.1;
        let expected = if who == "ann" { &ann_run } else { &bob_run };
        assert_eq!(ids(&listed["runs"]), [expected], "{who}");
    }

    // What belongs to someone else answers exactly like what does not exist.
    for (method, path, body) in [
        (Method::GET, "/v1/threads/THREAD", None),
        (
            Method::PUT,
            "/v1/threads/THREAD",
            Some(json!({"archived": true})),
        ),
        (Method::DELETE, "/v1/threads/THREAD", None),
        (Method::GET, "/v1/threads/THREAD/export", None),
        (Method::POST, "/v1/threads/THREAD/fork", Some(json!({}))),
        (Method::GET, "/v1/threads/THREAD/messages", None),
        (Method::GET, "/v1/threads/THREAD/working-memory", None),
        (Method::GET, "/v1/threads/THREAD/documents", None),
        (
            Method::POST,
            "/v1/threads/THREAD/inbox",
            Some(json!({"request_id": "x", "input": "hi",
                "target": {"kind": "agent", "id": "clerk", "version": "1"}})),
        ),
        (Method::GET, "/v1/runs?thread_id=THREAD", None),
        (Method::POST, "/v1/runs", Some(start("ann-2", "THREAD"))),
        (Method::GET, "/v1/runs/RUN", None),
        (Method::GET, "/v1/runs/RUN/events", None),
        (Method::GET, "/v1/runs/RUN/trace", None),
        (Method::GET, "/v1/runs/RUN/approvals", None),
        (Method::POST, "/v1/runs/RUN/cancel", Some(json!({}))),
        (
            Method::POST,
            "/v1/ws-tickets",
            Some(json!({"run_id": "RUN"})),
        ),
    ] {
        let fill = |thread: &str, run: &str| {
            let text = |value: &str| value.replace("THREAD", thread).replace("RUN", run);
            let body = body
                .as_ref()
                .map(|body| serde_json::from_str(&text(&body.to_string())).unwrap());
            (text(path), body)
        };
        let (url, sent) = fill(&bob_thread, &bob_run);
        let theirs = server.send("ann", method.clone(), &url, sent).await;
        assert_eq!(theirs.0, StatusCode::NOT_FOUND, "{method} {path}");
        let (url, sent) = fill("thr_missing", "run_missing");
        assert_eq!(theirs, server.send("ann", method, &url, sent).await);
    }
    let bob = server.get("bob", &format!("/v1/runs/{bob_run}")).await.1;
    assert_eq!(bob["status"], "suspended");

    // Users decide about the calls of their own runs only.
    let calls = server
        .get("ann", &format!("/v1/runs/{ann_run}/approvals"))
        .await
        .1;
    let call = calls["approvals"][0]["call_id"].as_str().unwrap();
    let approve = format!("/v1/runs/{ann_run}/tool-calls/{call}/approve");
    assert_eq!(
        server.post("bob", &approve, json!({})).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        server.post("ann", &approve, json!({})).await.0,
        StatusCode::OK
    );
    for _ in 0..200 {
        let run = server.get("ann", &format!("/v1/runs/{ann_run}")).await.1;
        if run["status"] == "success" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // A person may copy their thread, and the copy is theirs too.
    let path = format!("/v1/threads/{ann_thread}/fork");
    let copy = server
        .post("ann", &path, json!({"through_run_id": ann_run}))
        .await;
    assert_eq!(copy.0, StatusCode::CREATED);
    assert_eq!(copy.1["resource_id"], "user:ann");

    // A person may take their thread along, but not take over one of someone else.
    let export = server
        .get("ann", &format!("/v1/threads/{ann_thread}/export"))
        .await;
    assert_eq!(export.0, StatusCode::OK);
    let import = async |who: &str, path: &str| server.post(who, path, export.1.clone()).await;
    let same = import("ann", "/v1/threads/import").await;
    assert_eq!(
        (same.0, &same.1["id"]),
        (StatusCode::OK, &json!(ann_thread))
    );
    let taken = import("bob", "/v1/threads/import").await;
    assert_eq!(taken.0, StatusCode::CONFLICT);
    let given = import("ann", "/v1/threads/import?resource_id=user:bob").await;
    assert_eq!(given.0, StatusCode::FORBIDDEN);

    // A person may delete all that is theirs, once nothing of it runs, and nothing else.
    let delete = async |who: &str, path: &str| server.send(who, Method::DELETE, path, None).await;
    let others = delete("ann", "/v1/resources/user:bob").await;
    assert_eq!(others.0, StatusCode::NOT_FOUND);
    let busy = delete("bob", "/v1/resources/user:bob").await;
    assert_eq!(busy.0, StatusCode::CONFLICT);
    assert_eq!(busy.1["error"]["code"], "thread_busy");
    let (status, answer) = delete("ann", "/v1/resources/user:ann").await;
    assert_eq!(
        (status, &answer["deleted_threads"]),
        (StatusCode::OK, &json!(2))
    );
    let left = server.get("admin", "/v1/threads").await.1;
    assert_eq!(ids(&left["threads"]), [&bob_thread]);
    let back = import("ann", "/v1/threads/import").await;
    assert_eq!(back.1["resource_id"], "user:ann");
    let runs = server.get("ann", "/v1/runs").await.1;
    assert_eq!(ids(&runs["runs"]), [&ann_run]);
    // What stayed behind, such as decisions on its calls, is empty and not an error.
    for part in [
        "",
        "/events",
        "/trace",
        "/usage",
        "/approvals",
        "/nodes",
        "/children",
        "/waits",
        "/background-tasks",
        "/code-mode-calls",
        "/scores",
    ] {
        let path = format!("/v1/runs/{ann_run}{part}");
        let read = server.get("ann", &path).await;
        assert_eq!(read.0, StatusCode::OK, "{path}: {}", read.1);
    }
}

#[tokio::test]
async fn users_cannot_claim_another_identity_or_administer_the_server() {
    let server = Server::start().await;
    let (status, thread) = server
        .post("ann", "/v1/threads", json!({"resource_id": "user:ann"}))
        .await;
    assert_eq!(status, StatusCode::CREATED);
    let id = thread["id"].as_str().unwrap();
    let forbidden = |answer: (StatusCode, Value)| {
        assert_eq!(answer.0, StatusCode::FORBIDDEN, "{}", answer.1);
        assert_eq!(answer.1["error"]["code"], "forbidden");
    };
    let claim = json!({"resource_id": "user:bob"});
    forbidden(server.post("ann", "/v1/threads", claim).await);
    let mut run = start("ann-1", id);
    run["request_context"] = json!({"tenant": "bob"});
    forbidden(server.post("ann", "/v1/runs", run.clone()).await);
    run.as_object_mut().unwrap().remove("thread_id");
    forbidden(
        server
            .post("ann", &format!("/v1/threads/{id}/inbox"), run)
            .await,
    );
    for path in [
        "/v1/tasks",
        "/v1/schedules",
        "/v1/datasets",
        "/v1/providers",
    ] {
        forbidden(server.get("ann", path).await);
    }

    // Notes of a person are theirs, however the path is written.
    for path in [
        "/v1/resources/user:ann/observations",
        "/v1/resources/user%3Aann/observations",
    ] {
        assert_eq!(server.get("ann", path).await.0, StatusCode::OK, "{path}");
        assert_eq!(server.get("bob", path).await.0, StatusCode::NOT_FOUND);
    }
    assert_eq!(server.get("ann", "/v1/catalog").await.0, StatusCode::OK);

    // Unknown tokens get nowhere, and the administrator can prepare a thread for a user.
    assert_eq!(
        server.get("eve", "/v1/threads").await.0,
        StatusCode::UNAUTHORIZED
    );
    let (_, prepared) = server
        .post("admin", "/v1/threads", json!({"resource_id": "user:bob"}))
        .await;
    let listed = server.get("bob", "/v1/threads").await.1;
    assert_eq!(ids(&listed["threads"]), [prepared["id"].as_str().unwrap()]);
}

#[tokio::test]
async fn the_live_events_of_a_run_need_a_ticket_of_its_owner() {
    use futures_util::StreamExt as _;
    let server = Server::start().await;
    let (_, run) = server.waiting_run("ann").await;
    let socket = |ticket: String| {
        let url = server.url.replacen("http", "ws", 1);
        tokio_tungstenite::connect_async(format!("{url}/v1/runs/{run}/events/ws?ticket={ticket}"))
    };
    assert!(socket("guess".into()).await.is_err());
    let (status, ticket) = server
        .post("ann", "/v1/ws-tickets", json!({"run_id": run}))
        .await;
    assert_eq!(status, StatusCode::OK);
    let ticket = ticket["ticket"].as_str().unwrap().to_owned();
    let (mut events, _) = socket(ticket).await.unwrap();
    assert!(events.next().await.unwrap().is_ok());
}
