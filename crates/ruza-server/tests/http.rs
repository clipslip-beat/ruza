#[path = "support/workspace.rs"]
mod workspace_support;
use futures_util::StreamExt;
use ruza::{Registry, Runtime, Workflow, WorkflowNode};
use ruza_server::{ServerConfig, serve};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;

#[path = "common/http_contract.rs"]
mod http_contract;

#[tokio::test]
async fn background_queries_return_not_found_for_unknown_records_and_parents() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("test.db"), Registry::new())
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let client = reqwest::Client::new();
    for path in [
        "/v1/background-tasks/missing",
        "/v1/runs/missing/background-tasks",
    ] {
        assert_eq!(
            client
                .get(format!("http://{address}{path}"))
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
    }
    server.abort();
}

#[tokio::test]
async fn code_mode_queries_require_authentication_and_existing_run() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("test.db"), Registry::new())
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let config = ServerConfig {
        token: Some("test-token".into()),
        ..Default::default()
    };
    let server = tokio::spawn(serve(listener, runtime, config));
    let url = format!("http://{address}/v1/runs/missing/code-mode-calls?outer_call_id=outer");
    let client = reqwest::Client::new();
    assert_eq!(client.get(&url).send().await.unwrap().status(), 401);
    assert_eq!(
        client
            .get(&url)
            .bearer_auth("test-token")
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    server.abort();
}

#[tokio::test]
async fn http_commands_and_websocket_replay_use_the_same_runtime() {
    http_contract::commands_and_websocket_contract(|listener, runtime, config| {
        let stop = tokio_util::sync::CancellationToken::new();
        let task = tokio::spawn(ruza_server::serve_with_shutdown(
            listener,
            runtime,
            config,
            stop.clone().cancelled_owned(),
        ));
        http_contract::ContractServer::new(task, stop)
    })
    .await;
}

#[tokio::test]
async fn local_mode_rejects_cross_origin_and_dns_rebinding() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("test.db"), Registry::new())
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let client = reqwest::Client::new();
    let url = format!("http://{address}/v1/catalog");
    assert_eq!(
        client
            .get(&url)
            .header("Origin", "https://attacker.example")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        client
            .get(&url)
            .header("Host", "attacker.example")
            .header("Origin", "http://attacker.example")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(client.get(&url).send().await.unwrap().status(), 200);
    server.abort();
}

#[tokio::test]
async fn scripted_agent_runs_through_http_and_waits_for_approval() {
    use ruza::ScriptedTurn;
    use ruza::{AgentDefinition, AgentModel};
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    #[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
    struct AgentToolInput {
        text: String,
    }
    registry
        .register_tool::<AgentToolInput, AgentToolInput, _>("confirm", "1", true, |_, input| {
            Ok(input)
        })
        .unwrap();
    let turns = vec![
        ScriptedTurn::tool_call("call", "confirm", json!({"text":"payload"})),
        ScriptedTurn::text("完成"),
    ];
    registry
        .register_agent(AgentDefinition {
            id: "scripted".into(),
            version: "1".into(),
            model: AgentModel::Scripted { turns },
            instructions: String::new(),
            tools: vec!["confirm".into()],
            max_steps: 3,
            model_settings: Default::default(),
            structured_output: None,
            ruza_max_output_retries: 0,
            max_processor_retries: 0,
            input_processors: vec![],
            output_processors: vec![],
            delegates: vec![],
            delegate_descriptions: Default::default(),
            max_concurrent_tools: 8,
            tool_result_processors: vec![],
            llm_response_processors: vec![],
            context_budget: None,
            response_cache: None,
            fallback_models: Vec::new(),
            tool_search: None,
        })
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("test.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let base = format!("http://{address}");
    let client = reqwest::Client::new();
    let thread: Value = client
        .post(format!("{base}/v1/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut request = json!({
        "request_id": "agent-request",
        "thread_id": thread["id"],
        "target": {"kind": "agent", "id": "scripted"},
        "input": "hello",
        "budget": {"max_model_dispatches": 2}
    });
    let start_url = format!("{base}/v1/runs");
    let started = client.post(&start_url).json(&request).send().await.unwrap();
    assert_eq!(started.status(), 202);
    let run: Value = started.json().await.unwrap();
    let id = run["id"].as_str().unwrap();
    let typed = ruza_client::ApiClient::new(ruza_client::ConnectionConfig {
        base_url: base.clone(),
        token: String::new(),
    })
    .unwrap();
    assert!(typed.code_mode_calls(id, None).await.unwrap().is_empty());
    assert!(
        typed
            .code_mode_calls(id, Some("outer /?&"))
            .await
            .unwrap()
            .is_empty()
    );
    request["budget"]["max_model_dispatches"] = json!(3);
    let conflict = client.post(&start_url).json(&request).send().await.unwrap();
    assert_eq!(conflict.status(), 409);
    let approval = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run: Value = client
                .get(format!("{base}/v1/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if run["status"] == "suspended"
                && !run["pending_approvals"].as_array().unwrap().is_empty()
            {
                break run["pending_approvals"][0]["call_id"]
                    .as_str()
                    .unwrap()
                    .to_owned();
            }
            if run["status"] == "failed" {
                panic!("agent run failed: {run}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let approval = match approval {
        Ok(id) => id,
        Err(_) => {
            let current: Value = client
                .get(format!("{base}/v1/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let events: Value = client
                .get(format!("{base}/v1/runs/{id}/events"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            panic!("agent approval timed out, run: {current}, events: {events}");
        }
    };
    assert_eq!(
        client
            .post(format!("{base}/v1/runs/{id}/tool-calls/{approval}/approve"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run: Value = client
                .get(format!("{base}/v1/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if run["status"] == "success" {
                assert_eq!(run["output"], "完成");
                break;
            }
            if run["status"] == "failed" {
                panic!("agent run failed: {run}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    server.abort();
}

#[tokio::test]
async fn shutdown_cancels_running_tool_and_closes_connections_without_leaking_lock() {
    use ruza::{StartRun, Target, TargetKind};
    use ruza_server::serve_with_shutdown;
    use tokio::io::AsyncWriteExt;
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("shutdown.db");
    let entered = Arc::new(tokio::sync::Notify::new());
    let make_registry = |entered: Arc<tokio::sync::Notify>| {
        let mut registry = Registry::new();
        registry
            .register_async_tool::<String, String, _, _>(
                "slow",
                "1",
                false,
                move |context, _: String| {
                    let entered = entered.clone();
                    async move {
                        entered.notify_one();
                        context.cancelled().await;
                        Err(ruza::Error::Internal("effect outcome unknown".into()))
                    }
                },
            )
            .unwrap();
        registry
            .register_workflow(Workflow {
                state: None,
                id: "slow".into(),
                version: "1".into(),
                root: WorkflowNode::Sequence {
                    id: "root".into(),
                    steps: vec![WorkflowNode::Tool {
                        id: "slow".into(),
                        tool_id: "slow".into(),
                        retry: Default::default(),
                    }],
                },
            })
            .unwrap();
        registry
    };
    let runtime = Arc::new(
        Runtime::open(&database, make_registry(entered.clone()))
            .await
            .unwrap(),
    );
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "shutdown",
            thread.id,
            Target::new(TargetKind::Workflow, "slow"),
            json!("input"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(serve_with_shutdown(
        listener,
        runtime.clone(),
        ServerConfig::default(),
        async {
            let _ = shutdown_rx.await;
        },
    ));
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{address}/v1/runs/{}/events/ws", run.id))
            .await
            .unwrap();
    let mut slow = tokio::net::TcpStream::connect(address).await.unwrap();
    slow.write_all(format!("POST /v1/threads HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: 100000\r\n\r\n{{").as_bytes()).await.unwrap();
    shutdown_tx.send(()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(12), server)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_ok(), "server shutdown failed: {result:?}");
    assert_eq!(
        runtime.get_run(&run.id).await.unwrap().status,
        ruza::RunStatus::OutcomeUnknown
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(Ok(message)) = socket.next().await {
            if message.is_close() {
                break;
            }
        }
    })
    .await
    .unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&database).await;
    let reopened = Arc::new(
        Runtime::open(
            &database,
            make_registry(Arc::new(tokio::sync::Notify::new())),
        )
        .await
        .unwrap(),
    );
    assert_eq!(
        reopened.get_run(&run.id).await.unwrap().status,
        ruza::RunStatus::OutcomeUnknown
    );
    let events = reopened.events(&run.id, 0, 100).await.unwrap();
    let call_id = events
        .events
        .iter()
        .find(|event| event.event_type == "ruza-tool-outcome-unknown")
        .unwrap()
        .payload["tool_call_id"]
        .as_str()
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, reopened, ServerConfig::default()));
    let response = reqwest::Client::new()
        .post(format!(
            "http://{address}/v1/runs/{}/calls/{call_id}/resolve",
            run.id
        ))
        .json(&ruza::Resolution::Failed {
            error: ruza::ErrorBody {
                code: ruza::ErrorCode::custom(" Host/故障 "),
                message: "manual confirmation failed".into(),
            },
        })
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let resolved: Value = response.json().await.unwrap();
    assert_eq!(resolved["error"]["code"], " Host/故障 ");
    server.abort();
    drop(slow);
}

#[cfg(unix)]
fn shutdown_fixture_registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_async_tool::<String, String, _, _>(
            "fixture_slow",
            "1",
            false,
            |context, _: String| async move {
                context.cancelled().await;
                Err(ruza::Error::Internal("effect outcome unknown".into()))
            },
        )
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "fixture".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "root".into(),
                steps: vec![WorkflowNode::Tool {
                    id: "slow".into(),
                    tool_id: "fixture_slow".into(),
                    retry: Default::default(),
                }],
            },
        })
        .unwrap();
    registry
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_process_fixture() {
    let Ok(database) = std::env::var("RUZA_SHUTDOWN_FIXTURE_DB") else {
        return;
    };
    let address = std::env::var("RUZA_SHUTDOWN_FIXTURE_ADDRESS").unwrap();
    let runtime = Arc::new(
        Runtime::open(database, shutdown_fixture_registry())
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind(address).await.unwrap();
    serve(listener, runtime, ServerConfig::default())
        .await
        .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_with_active_tool_websocket_and_slow_body_recovers_unknown() {
    use std::process::{Child, Command, Stdio};
    use tokio::io::AsyncWriteExt;
    struct ChildGuard(Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("fixture.db");
    let reserve = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reserve.local_addr().unwrap();
    drop(reserve);
    let mut child = ChildGuard(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "shutdown_process_fixture", "--nocapture"])
            .env("RUZA_SHUTDOWN_FIXTURE_DB", &database)
            .env("RUZA_SHUTDOWN_FIXTURE_ADDRESS", address.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::new();
    let base = format!("http://{address}");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if client
                .get(format!("{base}/v1/catalog"))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let thread: Value = client
        .post(format!("{base}/v1/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run: Value = client.post(format!("{base}/v1/runs")).json(&json!({"request_id":"fixture", "thread_id":thread["id"], "target":{"kind":"workflow", "id":"fixture"}, "input":"hello"})).send().await.unwrap().json().await.unwrap();
    let id = &ruza::RunId::from(run["id"].as_str().unwrap());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let events: Value = client
                .get(format!("{base}/v1/runs/{id}/events"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if events["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["type"] == "tool-call")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{address}/v1/runs/{id}/events/ws"))
            .await
            .unwrap();
    let mut slow = tokio::net::TcpStream::connect(address).await.unwrap();
    slow.write_all(format!("POST /v1/threads HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: 100000\r\n\r\n{{").as_bytes()).await.unwrap();
    assert!(
        Command::new("kill")
            .args(["-TERM", &child.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let status = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(status.success());
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(Ok(message)) = socket.next().await {
            if message.is_close() {
                break;
            }
        }
    })
    .await
    .unwrap();
    let runtime = Runtime::open(&database, shutdown_fixture_registry())
        .await
        .unwrap();
    assert_eq!(
        runtime.get_run(id).await.unwrap().status,
        ruza::RunStatus::OutcomeUnknown
    );
    drop(slow);
}

#[tokio::test]
async fn working_memory_http_uses_runtime_revision_and_scope() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("memory.db"), Registry::new())
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let base = format!("http://{address}");
    let client = reqwest::Client::new();
    let thread: Value = client
        .post(format!("{base}/v1/threads"))
        .json(&json!({"resource_id":"workspace"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = thread["id"].as_str().unwrap();
    let url = format!("{base}/v1/threads/{id}/working-memory");
    let initial: Value = client.get(&url).send().await.unwrap().json().await.unwrap();
    assert!(initial["memory"].is_null());
    let update: Value = client
        .put(&url)
        .json(&json!({"expected_revision":0,"content":"记忆内容"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(update["revision"], 1);
    assert_eq!(
        client
            .put(&url)
            .json(&json!({"expected_revision":0,"content":"过期"}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    let resource: Value = client
        .get(format!("{base}/v1/resources/workspace/working-memory"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(resource["memory"].is_null());
    assert_eq!(
        client
            .get(format!("{base}/v1/threads/missing/working-memory"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    server.abort();
}

#[tokio::test]
async fn retrieval_http_calls_sdk_and_requires_configured_embedder() {
    use std::{future::Future, pin::Pin};
    struct TestEmbedder;
    impl ruza::retrieval::Embedder for TestEmbedder {
        fn model_id(&self) -> &str {
            "test-v1"
        }
        fn embed<'a>(
            &'a self,
            text: &'a str,
        ) -> Pin<Box<dyn Future<Output = ruza::Result<Vec<f64>>> + Send + 'a>> {
            Box::pin(async move { Ok(vec![1.0, text.chars().count() as f64 + 1.0]) })
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("retrieval.db"), Registry::new())
            .await
            .unwrap(),
    );
    let thread = runtime.create_thread(None, None).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(
        listener,
        runtime,
        ServerConfig {
            embedder: Some(Arc::new(TestEmbedder)),
            ..Default::default()
        },
    ));
    let base = format!("http://{address}/v1/threads/{}", thread.id);
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base}/documents"))
        .json(&json!({"mode":"vector","source_id":"source","text":"hello world","chunk_size":5,"metadata":{"topic":"first"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    let saved: Value = response.json().await.unwrap();
    assert_eq!(saved["version"], 1);
    let docs: Value = client
        .get(format!("{base}/documents"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(docs["documents"][0]["source_id"], "source");
    assert_eq!(docs["documents"][0]["metadata"], json!({"topic":"first"}));
    let hits: Value = client
        .post(format!("{base}/retrieval/search"))
        .json(&json!({"mode":"vector","query":"hello"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hits["hits"][0]["source_id"], "source");
    assert_eq!(hits["hits"][0]["metadata"], json!({"topic":"first"}));
    let filtered: Value = client
        .post(format!("{base}/retrieval/search"))
        .json(&json!({"mode":"vector","query":"hello","metadata_filter":{"topic":"other"}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(filtered["hits"].as_array().unwrap().is_empty());
    assert_eq!(
        client
            .post(format!("{base}/retrieval/search"))
            .json(&json!({"mode":"vector","query":"hello","limit":101}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    let removed: Value = client
        .delete(format!("{base}/documents/source"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(removed["deleted"], true);
    server.abort();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("unconfigured.db"), Registry::new())
            .await
            .unwrap(),
    );
    let thread = runtime.create_thread(None, None).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let response = client
        .post(format!(
            "http://{address}/v1/threads/{}/retrieval/search",
            thread.id
        ))
        .json(&json!({"mode":"vector","query":"hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "embedding_unavailable");
    let base = format!("http://{address}/v1/threads/{}", thread.id);
    assert_eq!(
        client
            .post(format!("{base}/documents"))
            .json(&json!({"mode":"keyword", "source_id":"keyword", "text":"Ruza 工作记忆测试", "metadata":{"topic":"memory"}}))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    let hits: Value = client
        .post(format!("{base}/retrieval/search"))
        .json(&json!({"mode":"keyword", "query":"Ruza"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hits["hits"][0]["source_id"], "keyword");
    assert_eq!(hits["hits"][0]["metadata"], json!({"topic":"memory"}));
    let filtered: Value = client
        .post(format!("{base}/retrieval/search"))
        .json(&json!({"mode":"keyword", "query":"Ruza", "metadata_filter":{"topic":"other"}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(filtered["hits"].as_array().unwrap().is_empty());
    assert!(matches!(
        hits["hits"][0]["score_kind"].as_str(),
        Some("fts5_bm25" | "keyword_substring")
    ));
    assert_eq!(
        client
            .post(format!("{base}/retrieval/search"))
            .json(&json!({"query":"Ruza"}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    server.abort();
}

#[tokio::test]
async fn experiment_http_runs_versioned_dataset_through_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "evaluation".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "root".into(),
                steps: vec![WorkflowNode::Tool {
                    id: "echo".into(),
                    tool_id: "echo".into(),
                    retry: Default::default(),
                }],
            },
        })
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("eval.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let base = format!("http://{address}");
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base}/v1/datasets/example/versions"))
        .json(&json!({"items":[{"id":"case-1","input":"hello","expected":"hello"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    let dataset: Value = response.json().await.unwrap();
    assert_eq!(dataset["reference"]["version"], 1);
    assert_eq!(dataset["items"][0]["id"], "case-1");
    assert!(dataset.get("cases").is_none());
    let legacy = client
        .post(format!("{base}/v1/datasets/legacy/versions"))
        .json(&json!({"cases":[{"id":"old","input":null,"expected":null}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(legacy.status(), 201);
    let legacy: Value = legacy.json().await.unwrap();
    assert_eq!(legacy["items"][0]["id"], "old");
    assert_eq!(
        client
            .post(format!("{base}/v1/datasets/duplicate/versions"))
            .json(&json!({"items":[],"cases":[]}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    let response = client.post(format!("{base}/v1/experiments")).json(&json!({"request_id":"experiment-1", "dataset":{"id":"example","version":1}, "target":{"kind":"workflow","id":"evaluation","version":"1"}, "scorers":[{"id":"exact","version":"1","kind":{"kind":"exact"}}]})).send().await.unwrap();
    assert_eq!(response.status(), 202);
    let experiment: Value = response.json().await.unwrap();
    let id = experiment["id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/v1/experiments/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["status"] == "completed" {
                assert_eq!(state["cases"][0]["scores"][0]["value"], 1.0);
                break;
            }
            if state["status"] == "failed" {
                panic!("experiment failed: {state}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let comparison: Value = client
        .get(format!(
            "{base}/v1/experiments/compare?baseline={id}&candidate={id}"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(comparison["cases"].as_array().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn messages_are_paged_in_stable_order_with_scoped_cursors() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "echo".into(),
            version: "1".into(),
            root: WorkflowNode::Tool {
                id: "echo".into(),
                tool_id: "echo".into(),
                retry: Default::default(),
            },
        })
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("messages.db"), registry)
            .await
            .unwrap(),
    );
    let thread = runtime.create_thread(None, None).await.unwrap();
    let other = runtime.create_thread(None, None).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let client = reqwest::Client::new();
    let base = format!("http://{address}/v1");
    for n in 0..3 {
        let run: Value = client.post(format!("{base}/runs")).json(&json!({"request_id":format!("message-{n}"),"thread_id":thread.id,"target":{"kind":"workflow","id":"echo"},"input":format!("message-{n}")})).send().await.unwrap().json().await.unwrap();
        let id = run["id"].as_str().unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let state: Value = client
                    .get(format!("{base}/runs/{id}"))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if state["status"] == "success" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }
    let url = format!("{base}/threads/{}/messages", thread.id);
    let latest: Value = client
        .get(format!("{url}?limit=2"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(latest["messages"].as_array().unwrap().len(), 2);
    assert_eq!(latest["has_more"], true);
    let cursor = latest["next_cursor"].as_str().unwrap();
    let older: Value = client
        .get(format!("{url}?limit=2&before={cursor}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(older["messages"].as_array().unwrap().len(), 2);
    let after = older["messages"][1]["id"].as_str().unwrap();
    let newer: Value = client
        .get(format!("{url}?limit=2&after={after}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(newer["messages"], latest["messages"]);
    assert_eq!(
        client
            .get(format!(
                "{base}/threads/{}/messages?before={cursor}",
                other.id
            ))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    assert_eq!(
        client
            .get(format!("{url}?before={cursor}&after={cursor}"))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    assert_eq!(
        client
            .get(format!("{url}?limit=201"))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    server.abort();
}

#[tokio::test]
async fn definition_version_routes_return_registered_versions() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("versioned", "2", true, |_, value| Ok(value))
        .unwrap();
    registry
        .register_tool::<String, String, _>("versioned", "1", false, |_, value| Ok(value))
        .unwrap();
    registry.describe_tool("versioned", "1", "第一版").unwrap();
    registry
        .set_current_definition(&ruza::DefinitionRef {
            kind: ruza::DefinitionKind::Tool,
            id: "versioned".into(),
            version: "2".into(),
        })
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("definitions.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let client = reqwest::Client::new();
    let base = format!("http://{address}/v1/definitions");
    let versions: Value = client
        .get(format!("{base}/tool/versioned/versions"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(versions["definitions"].as_array().unwrap().len(), 2);
    assert_eq!(versions["definitions"][0]["version"], "1");
    assert_eq!(versions["definitions"][1]["version"], "2");
    assert_eq!(versions["definitions"][0]["require_approval"], false);
    assert_eq!(versions["definitions"][1]["require_approval"], true);
    assert!(!versions.to_string().contains("requires_approval"));
    let first: Value = client
        .get(format!("{base}/tool/versioned/versions/1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first["description"], "第一版");
    assert_eq!(first["require_approval"], false);
    assert!(first.get("requires_approval").is_none());
    let catalog: Value = client
        .get(format!("http://{address}/v1/catalog"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tool = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["id"] == "versioned")
        .unwrap();
    assert_eq!(tool["require_approval"], true);
    assert!(tool.get("requires_approval").is_none());
    assert_eq!(
        client
            .get(format!("{base}/tool/versioned/versions/3"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        client
            .get(format!("{base}/invalid/versioned/versions"))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    server.abort();
}

#[tokio::test]
async fn context_budget_is_rejected_before_run_is_persisted() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "echo".into(),
            version: "1".into(),
            root: WorkflowNode::Tool {
                id: "echo".into(),
                tool_id: "echo".into(),
                retry: Default::default(),
            },
        })
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("budget.db"), registry)
            .await
            .unwrap(),
    );
    let thread = runtime.create_thread(None, None).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let client = reqwest::Client::new();
    let base = format!("http://{address}/v1");
    assert_eq!(
        client
            .put(format!("{base}/threads/{}/working-memory", thread.id))
            .json(&json!({"expected_revision":0,"content":"界".repeat(6000)}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let response = client.post(format!("{base}/runs")).json(&json!({"request_id":"budget", "thread_id":thread.id,"target":{"kind":"workflow","id":"echo"},"input":"hello"})).send().await.unwrap();
    assert_eq!(response.status(), 422);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["message"], "context_budget_exceeded");
    let runs: Value = client
        .get(format!("{base}/runs?thread_id={}", thread.id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(runs["runs"].as_array().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn wait_http_schema_idempotency_and_restart_recovery() {
    use ruza_server::serve_with_shutdown;
    fn registry() -> Registry {
        let mut registry = Registry::new();
        registry
            .register_workflow(Workflow {
                state: None,
                id: "wait".into(),
                version: "1".into(),
                root: WorkflowNode::wait_input::<String>("input", "Please enter input"),
            })
            .unwrap();
        registry
    }
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("wait.db");
    let runtime = Arc::new(Runtime::open(&database, registry()).await.unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, signal) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(serve_with_shutdown(
        listener,
        runtime.clone(),
        ServerConfig::default(),
        async {
            let _ = signal.await;
        },
    ));
    let client = reqwest::Client::new();
    let base = format!("http://{address}/v1");
    let thread: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run: Value = client.post(format!("{base}/runs")).json(&json!({"request_id":"wait-request", "thread_id":thread["id"], "target":{"kind":"workflow","id":"wait"}, "input":null})).send().await.unwrap().json().await.unwrap();
    let id = run["id"].as_str().unwrap().to_owned();
    // The wait node commits before the workflow driver settles the run.
    let state = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["status"] == "suspended" {
                break state;
            }
            assert!(
                matches!(state["status"].as_str(), Some("waiting" | "running")),
                "{state}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let waits: Value = client
        .get(format!("{base}/runs/{id}/waits?status=pending"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let wait = waits["waits"][0]["id"].as_str().unwrap().to_owned();
    assert_eq!(state["suspended"], json!([["input"]]));
    assert_eq!(state["suspend_payload"]["suspensions"][0]["kind"], "input");
    assert_eq!(state["suspend_payload"]["suspensions"][0]["wait_id"], wait);
    let suspended: Value = client
        .get(format!("{base}/runs/suspended"))
        .query(&[("thread_id", thread["id"].as_str().unwrap())])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        suspended["runs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|run| run["id"] == id)
    );
    let filtered: Value = client
        .get(format!("{base}/runs/suspended?resource_id=missing"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(filtered["runs"].as_array().unwrap().is_empty());
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{address}/v1/runs/{id}/events/ws?after=0"))
            .await
            .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let event: Value =
                serde_json::from_str(&socket.next().await.unwrap().unwrap().into_text().unwrap())
                    .unwrap();
            if event["type"] == "ruza-run-status" && event["payload"]["status"] == "suspended" {
                assert_eq!(event["payload"]["suspended"], json!([["input"]]));
                assert_eq!(
                    event["payload"]["suspend_payload"]["suspensions"][0]["wait_id"],
                    wait
                );
                break;
            }
        }
    })
    .await
    .unwrap();
    drop(socket);
    assert_eq!(
        client
            .post(format!("{base}/runs/{id}/resume"))
            .json(&json!({"request_id":"invalid", "resume_data":123}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    let pending: Value = client
        .get(format!("{base}/runs/{id}/waits?status=pending"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pending["waits"].as_array().unwrap().len(), 1);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&database).await;
    let runtime = Arc::new(Runtime::open(&database, registry()).await.unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let base = format!("http://{address}/v1");
    let pending: Value = client
        .get(format!("{base}/runs/{id}/waits?status=pending"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pending["waits"][0]["id"], wait);
    for _ in 0..2 {
        assert_eq!(
            client
                .post(format!("{base}/runs/{id}/resume"))
                .json(&json!({"request_id":"resume-1", "step":["input"], "resume_data":"ok"}))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    let resumed: Value = client
        .get(format!("{base}/runs/{id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resumed["suspended"], json!([]));
    assert!(resumed["suspend_payload"].is_null());
    let other: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let second: Value = client.post(format!("{base}/runs"))
        .json(&json!({"request_id":"wait-cancel", "thread_id":other["id"], "target":{"kind":"workflow","id":"wait"}, "input":null}))
        .send().await.unwrap().json().await.unwrap();
    let second_id = second["id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/runs/{second_id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["status"] == "suspended" && !state["suspended"].as_array().unwrap().is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        client
            .post(format!("{base}/runs/{second_id}/cancel"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let canceled: Value = client
        .get(format!("{base}/runs/{second_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(canceled["suspended"], json!([]));
    assert!(canceled["suspend_payload"].is_null());
    assert_eq!(
        client
            .post(format!("{base}/runs/{id}/resume"))
            .json(&json!({"request_id":"resume-1", "step":["input"], "resume_data":"different"}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(
        client
            .get(format!("{base}/runs/{id}/waits?status=bad"))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    server.abort();
}

#[tokio::test]
async fn agent_config_http_publishes_and_runs_without_exposing_model_credentials() {
    use ruza::ScriptedTurn;
    use ruza::{AgentModel, config::ModelRef};
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    let turn = ScriptedTurn::text("完成");
    registry
        .register_model_source(
            ModelRef {
                id: "offline".into(),
                version: "1".into(),
            },
            "离线",
            AgentModel::Scripted { turns: vec![turn] },
        )
        .unwrap();
    registry
        .register_model_source(
            ModelRef {
                id: "private".into(),
                version: "1".into(),
            },
            "私有",
            AgentModel::router_with_key("openai/unused", "SECRET_SENTINEL"),
        )
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("config.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let base = format!("http://{address}/v1");
    let client = reqwest::Client::new();
    let models: Value = client
        .get(format!("{base}/model-sources"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(models["models"].as_array().unwrap().len(), 2);
    assert!(!models.to_string().contains("SECRET_SENTINEL"));
    let config = json!({"model_ref":{"id":"offline","version":"1"},"instructions":"测试","tool_refs":[],"limits":{"max_turns":3,"model_timeout_ms":5000,"max_output_tokens":128},"output_schema":null,"output_retries":0});
    let draft_url = format!("{base}/config/agents/configured/draft");
    assert_eq!(
        client
            .put(&draft_url)
            .json(&json!({"expected_revision":0,"config":config,"api_key":"reject"}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    let draft: Value = client
        .put(&draft_url)
        .json(&json!({"expected_revision":0,"config":config}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(draft["revision"], 1);
    assert_eq!(draft["config"]["max_steps"], 3);
    assert_eq!(draft["config"]["model_settings"]["max_output_tokens"], 128);
    assert_eq!(
        draft["config"]["model_settings"]["timeout"]["step_ms"],
        5000
    );
    assert!(draft["config"].get("limits").is_none());
    let mut conflicting_config = config.clone();
    conflicting_config["structured_output"] = Value::Null;
    assert_eq!(
        client
            .put(&draft_url)
            .json(&json!({"expected_revision":1,"config":conflicting_config}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    assert_eq!(
        client
            .put(&draft_url)
            .json(&json!({"expected_revision":0,"config":config}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    let published: Value = client
        .post(format!("{base}/config/agents/configured/publish"))
        .json(&json!({"expected_revision":1}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(published["id"], "configured");
    let catalog: Value = client
        .get(format!("{base}/catalog"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        catalog["agents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|agent| agent["id"] == "configured")
    );
    let thread: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run: Value = client.post(format!("{base}/runs")).json(&json!({"request_id":"configured","thread_id":thread["id"],"target":{"kind":"agent","id":"configured"},"input":"你好"})).send().await.unwrap().json().await.unwrap();
    let id = run["id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run: Value = client
                .get(format!("{base}/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if run["status"] == "success" {
                assert_eq!(run["output"], "完成");
                break;
            }
            if run["status"] == "failed" {
                panic!("agent failed: {run}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    server.abort();
}

#[tokio::test]
async fn task_http_is_idempotent_conflicts_and_cancels_queued_task() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "echo".into(),
            version: "1".into(),
            root: WorkflowNode::Tool {
                id: "echo".into(),
                tool_id: "echo".into(),
                retry: Default::default(),
            },
        })
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("tasks.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let base = format!("http://{address}/v1");
    let client = reqwest::Client::new();
    let spec = json!({"request_id":"task-1", "target":{"kind":"workflow","id":"echo","version":"1"},"input":"hello","due_at":"2099-01-01T00:00:00Z"});
    let response = client
        .post(format!("{base}/tasks"))
        .json(&spec)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    let first: Value = response.json().await.unwrap();
    let id = first["id"].as_str().unwrap();
    let second: Value = client
        .post(format!("{base}/tasks"))
        .json(&spec)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(second["id"], id);
    let mut conflict = spec.clone();
    conflict["input"] = json!("different");
    assert_eq!(
        client
            .post(format!("{base}/tasks"))
            .json(&conflict)
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    let list: Value = client
        .get(format!("{base}/tasks"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(
        client
            .get(format!("{base}/tasks/{id}"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let cancelled: Value = client
        .post(format!("{base}/tasks/{id}/cancel"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cancelled["enqueue_state"], "cancelled");
    assert!(cancelled["run_id"].is_null());
    assert_eq!(
        client
            .get(format!("{base}/tasks/missing"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    server.abort();
}

#[tokio::test]
async fn request_context_is_validated_idempotent_and_not_exposed() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "wait".into(),
            version: "1".into(),
            root: WorkflowNode::wait_input::<String>("input", "Please enter input"),
        })
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("context.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let base = format!("http://{address}/v1");
    let client = reqwest::Client::new();
    let thread: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut request = json!({"request_id":"context", "thread_id":thread["id"], "target":{"kind":"workflow","id":"wait"},"input":"hello"});
    request["request_context"] = json!("invalid");
    assert_eq!(
        client
            .post(format!("{base}/runs"))
            .json(&request)
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    request["request_context"] = json!({"value":"x".repeat(17000)});
    assert_eq!(
        client
            .post(format!("{base}/runs"))
            .json(&request)
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    request["request_context"] = json!({"private":"CONTEXT_SECRET_SENTINEL"});
    let response = client
        .post(format!("{base}/runs"))
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    let first: Value = response.json().await.unwrap();
    let id = first["id"].as_str().unwrap();
    let second: Value = client
        .post(format!("{base}/runs"))
        .json(&request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(second["id"], id);
    request["request_context"] = json!({"private":"different"});
    assert_eq!(
        client
            .post(format!("{base}/runs"))
            .json(&request)
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    let run: Value = client
        .get(format!("{base}/runs/{id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let events: Value = client
        .get(format!("{base}/runs/{id}/events"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!run.to_string().contains("CONTEXT_SECRET_SENTINEL"));
    assert!(!events.to_string().contains("CONTEXT_SECRET_SENTINEL"));
    server.abort();
}

#[tokio::test]
async fn signal_http_status_matrix_and_payload_privacy() {
    fn registry() -> Registry {
        let mut registry = Registry::new();
        registry
            .register_workflow(Workflow {
                state: None,
                id: "direct".into(),
                version: "1".into(),
                root: WorkflowNode::ruza_wait_signal::<String>("wait", "ready"),
            })
            .unwrap();
        registry
            .register_workflow(Workflow {
                state: None,
                id: "early".into(),
                version: "1".into(),
                root: WorkflowNode::sequence(
                    "root",
                    vec![
                        WorkflowNode::wait_input::<String>("gate", "Enter input first"),
                        WorkflowNode::ruza_wait_signal::<String>("wait", "ready"),
                    ],
                ),
            })
            .unwrap();
        registry
    }
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("signal.db"), registry())
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let client = reqwest::Client::new();
    let base = format!("http://{address}/v1");
    let thread: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let start = |request: &'static str, workflow: &'static str| {
        let client = client.clone();
        let base = base.clone();
        let thread = thread["id"].clone();
        async move {
            let run: Value = client
                .post(format!("{base}/runs"))
                .json(&json!({"request_id":request,"thread_id":thread,"target":{"kind":"workflow","id":workflow},"input":null}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let id = run["id"].as_str().unwrap().to_owned();
            let wait = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let waits: Value = client
                        .get(format!("{base}/runs/{id}/waits?status=pending"))
                        .send()
                        .await
                        .unwrap()
                        .json()
                        .await
                        .unwrap();
                    if let Some(wait) = waits["waits"].as_array().unwrap().first() {
                        break wait["id"].as_str().unwrap().to_owned();
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            (id, wait)
        }
    };
    let post = |id: String, body: Value| {
        let client = client.clone();
        let base = base.clone();
        async move {
            let response = client
                .post(format!("{base}/runs/{id}/ruza-signals"))
                .json(&body)
                .send()
                .await
                .unwrap();
            let status = response.status().as_u16();
            (
                status,
                response.json::<Value>().await.unwrap_or(Value::Null),
            )
        }
    };
    // A same-named Wait already exists: an invalid payload fails synchronously with 422 and does not claim the `signal_id`.
    let (direct, _) = start("direct", "direct").await;
    let invalid = json!({"signal_id":"one","name":"ready","payload":123});
    assert_eq!(post(direct.clone(), invalid).await.0, 422);
    let signals: Value = client
        .get(format!("{base}/runs/{direct}/ruza-signals"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(signals["signals"].as_array().unwrap().is_empty());
    let valid = json!({"signal_id":"one","name":"ready","payload":"SECRET-HTTP"});
    let (status, record) = post(direct.clone(), valid.clone()).await;
    assert_eq!((status, record["status"].as_str()), (202, Some("consumed")));
    assert_eq!(post(direct.clone(), valid).await.0, 200);
    assert_eq!(
        post(
            direct.clone(),
            json!({"signal_id":"one","name":"ready","payload":"other"})
        )
        .await
        .0,
        409
    );
    assert_eq!(
        post(
            direct.clone(),
            json!({"signal_id":"x","name":"ready","payload":"a","extra":1})
        )
        .await
        .0,
        422
    );
    assert_eq!(
        post(
            "missing".into(),
            json!({"signal_id":"x","name":"ready","payload":"a"})
        )
        .await
        .0,
        404
    );
    let events: Value = client
        .get(format!("{base}/runs/{direct}/events?after=0&limit=200"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let kinds: Vec<&str> = events["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| event["type"].as_str().unwrap())
        .collect();
    assert!(kinds.contains(&"ruza-signal-accepted") && kinds.contains(&"ruza-signal-consumed"));
    for event in events["events"].as_array().unwrap() {
        let kind = event["type"].as_str().unwrap();
        if kind.starts_with("signal.") || kind.starts_with("wait.") {
            assert!(
                !event.to_string().contains("SECRET-HTTP"),
                "event leaked: {event}"
            );
        }
    }
    // No Signal Wait yet: respond 202 pending first, then consume in FIFO order once the Wait appears.
    let (early, _gate) = start("early", "early").await;
    let (status, record) = post(
        early.clone(),
        json!({"signal_id":"pre","name":"ready","payload":"later"}),
    )
    .await;
    assert_eq!((status, record["status"].as_str()), (202, Some("pending")));
    assert_eq!(
        client
            .post(format!("{base}/runs/{early}/resume"))
            .json(&json!({"request_id":"gate-resume", "resume_data":"go"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let consumed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let signals: Value = client
                .get(format!("{base}/runs/{early}/ruza-signals"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if signals["signals"][0]["status"] == "consumed" {
                break signals;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(consumed["signals"][0]["payload"], "later");
    server.abort();
}

#[tokio::test]
async fn http_and_websocket_expose_waiting_canceled_and_tripwire() {
    use ruza::{
        AgentDefinition, AgentModel, ScriptedTurn,
        processors::{ProcessorRef, abort},
    };
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "timer".into(),
            version: "1".into(),
            root: WorkflowNode::sleep_until("timer", "2099-01-01T00:00:00Z"),
        })
        .unwrap();
    registry
        .register_processor("reject", "1", json!({}), |_, _, _| Err(abort()))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "rejecting",
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text("unused")],
                },
            )
            .with_input_processors(vec![ProcessorRef::new("reject", "1", json!({}))]),
        )
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("statuses.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let base = format!("http://{address}/v1");
    let client = reqwest::Client::new();
    let thread: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let timer: Value = client.post(format!("{base}/runs")).json(&json!({"request_id":"timer", "thread_id":thread["id"], "target":{"kind":"workflow","id":"timer"}, "input":null})).send().await.unwrap().json().await.unwrap();
    let id = timer["id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["status"] == "waiting" {
                let nodes: Value = client
                    .get(format!("{base}/runs/{id}/nodes"))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if nodes["nodes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|node| node["status"] == "waiting")
                {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        client
            .post(format!("{base}/runs/{id}/cancel"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["status"] == "canceled" {
                assert_eq!(state["suspended"], json!([]));
                assert!(state["suspend_payload"].is_null());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let request = json!({"request_id":"tripwire", "thread_id":thread["id"], "target":{"kind":"agent","id":"rejecting"}, "input":"hello"});
    let response = client
        .post(format!("{base}/runs"))
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    let run: Value = response.json().await.unwrap();
    let id = run["id"].as_str().unwrap();
    let again: Value = client
        .post(format!("{base}/runs"))
        .json(&request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(again["id"], id);
    let state: Value = client
        .get(format!("{base}/runs/{id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(state["status"], "tripwire");
    assert_eq!(state["finish_reason"], "tripwire");
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{address}/v1/runs/{id}/events/ws?after=0"))
            .await
            .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let event: Value = serde_json::from_str(&frame).unwrap();
            if event["type"] == "ruza-run-status" && event["payload"]["status"] == "tripwire" {
                assert_eq!(event["payload"]["finish_reason"], "tripwire");
                assert_eq!(event["payload"]["suspended"], json!([]));
                assert!(event["payload"]["suspend_payload"].is_null());
                break;
            }
        }
    })
    .await
    .unwrap();
    server.abort();
}

#[tokio::test]
async fn decline_http_is_idempotent_and_workflow_fails_while_agent_continues() {
    use ruza::{AgentDefinition, AgentModel, ScriptedTurn};
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let calls = count.clone();
    registry
        .register_tool::<Value, Value, _>("guarded", "1", true, move |_, input| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "workflow".into(),
            version: "1".into(),
            root: WorkflowNode::Tool {
                id: "tool".into(),
                tool_id: "guarded".into(),
                retry: Default::default(),
            },
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("call", "guarded", json!({"text":"hello"})),
                        ScriptedTurn::text("continued"),
                    ],
                },
            )
            .with_tools(["guarded"]),
        )
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("decline.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let client = reqwest::Client::new();
    let base = format!("http://{address}/v1");
    for (kind, expected) in [("workflow", "failed"), ("agent", "success")] {
        let thread: Value = client
            .post(format!("{base}/threads"))
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let input = if kind == "agent" {
            json!("hello")
        } else {
            json!({"text":"hello"})
        };
        let response = client.post(format!("{base}/runs")).json(&json!({"request_id":kind,"thread_id":thread["id"],"target":{"kind":kind,"id":kind},"input":input})).send().await.unwrap();
        let status = response.status();
        let run: Value = response.json().await.unwrap();
        assert_eq!(status, 202, "failed to create {kind} run: {run}");
        let id = run["id"].as_str().unwrap();
        let call = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let state: Value = client
                    .get(format!("{base}/runs/{id}"))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if let Some(approval) = state["pending_approvals"].as_array().unwrap().first() {
                    break approval["call_id"].as_str().unwrap().to_owned();
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let url = format!("{base}/runs/{id}/tool-calls/{call}/decline");
        for _ in 0..2 {
            let response = client
                .post(&url)
                .json(&json!({"reason":"不可执行"}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            let approval: Value = response.json().await.unwrap();
            assert_eq!(approval["reason"], "不可执行");
        }
        assert_eq!(
            client
                .post(&url)
                .json(&json!({"reason":"不同"}))
                .send()
                .await
                .unwrap()
                .status(),
            409
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let state: Value = client
                    .get(format!("{base}/runs/{id}"))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if state["status"] == expected {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let events: Value = client
            .get(format!("{base}/runs/{id}/events"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            events["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["type"] == "tool-output-denied"
                    && event["payload"]["approval"]["reason"] == "不可执行")
        );
    }
    assert_eq!(count.load(Ordering::SeqCst), 0);
    server.abort();
}

#[tokio::test]
async fn resume_http_requires_instance_for_parallel_iterations_and_replays_request() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "multiple".into(),
            version: "1".into(),
            root: WorkflowNode::for_each(
                "each",
                WorkflowNode::wait_input::<String>("input", "input"),
                2,
            ),
        })
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("multiple.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let client = reqwest::Client::new();
    let base = format!("http://{address}/v1");
    let thread: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run: Value = client.post(format!("{base}/runs")).json(&json!({"request_id":"multiple","thread_id":thread["id"],"target":{"kind":"workflow","id":"multiple"},"input":["a","b"]})).send().await.unwrap().json().await.unwrap();
    let id = run["id"].as_str().unwrap();
    let suspensions = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if let Some(items) = state["suspend_payload"]["suspensions"].as_array()
                && items.len() == 2
            {
                break items.clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(suspensions[0]["node_path"], suspensions[1]["node_path"]);
    let url = format!("{base}/runs/{id}/resume");
    assert_eq!(client.post(&url).json(&json!({"request_id":"ambiguous","step":suspensions[0]["node_path"],"resume_data":"one"})).send().await.unwrap().status(), 409);
    let request = json!({"request_id":"first","step":suspensions[0]["node_path"],"ruza_node_instance_id":suspensions[0]["node_instance_id"],"resume_data":"one"});
    for _ in 0..2 {
        assert_eq!(
            client
                .post(&url)
                .json(&request)
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    let state: Value = client
        .get(format!("{base}/runs/{id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        state["suspend_payload"]["suspensions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        state["suspend_payload"]["suspensions"][0]["node_instance_id"],
        suspensions[1]["node_instance_id"]
    );
    assert_eq!(client.post(&url).json(&json!({"request_id":"second","ruza_node_instance_id":suspensions[1]["node_instance_id"],"resume_data":"two"})).send().await.unwrap().status(), 200);
    server.abort();
}

#[tokio::test]
async fn api_framework_errors_preserve_status_codes_and_cors_headers() {
    let dir = tempfile::tempdir().unwrap();
    let assets = dir.path().join("assets");
    std::fs::create_dir(&assets).unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("errors.db"), Registry::new())
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(
        listener,
        runtime,
        ServerConfig {
            allowed_origin: Some("http://example.test".into()),
            assets: Some(assets),
            ..Default::default()
        },
    ));
    let client = reqwest::Client::new();
    let base = format!("http://{address}");
    let check = |response: reqwest::Response, status: u16, code: &'static str| async move {
        assert_eq!(response.status(), status);
        assert_eq!(
            response.headers()["access-control-allow-origin"],
            "http://example.test"
        );
        assert!(
            response.headers()["content-type"]
                .to_str()
                .unwrap()
                .starts_with("application/json")
        );
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["error"]["code"], code);
    };
    let response = client
        .get(format!("{base}/v1/missing"))
        .header("Origin", "http://example.test")
        .send()
        .await
        .unwrap();
    check(response, 404, "not_found").await;
    let response = client
        .post(format!("{base}/v1/catalog"))
        .header("Origin", "http://example.test")
        .send()
        .await
        .unwrap();
    assert!(
        response
            .headers()
            .get("allow")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("GET")
    );
    check(response, 405, "method_not_allowed").await;
    let response = client
        .post(format!("{base}/v1/threads"))
        .header("Origin", "http://example.test")
        .header("content-type", "application/json")
        .body("x".repeat(2 * 1024 * 1024 + 1))
        .send()
        .await
        .unwrap();
    check(response, 413, "payload_too_large").await;
    let response = client
        .post(format!("{base}/v1/threads"))
        .header("Origin", "http://example.test")
        .header("content-type", "application/json")
        .body("{")
        .send()
        .await
        .unwrap();
    check(response, 422, "invalid").await;
    let response = client
        .get(format!("{base}/v1/runs/missing"))
        .header("Origin", "http://example.test")
        .send()
        .await
        .unwrap();
    check(response, 404, "not_found").await;
    let response = client
        .get(format!("{base}/missing.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    assert!(
        !response
            .headers()
            .get("content-type")
            .is_some_and(|value| value.as_bytes().starts_with(b"application/json"))
    );
    server.abort();
}

#[tokio::test]
async fn static_assets_obey_token_host_and_origin_guards() {
    let dir = tempfile::tempdir().unwrap();
    let assets = dir.path().join("assets");
    std::fs::create_dir_all(assets.join("v1")).unwrap();
    std::fs::write(assets.join("index.html"), "首页内容").unwrap();
    std::fs::write(assets.join("v1/file"), "资源内容").unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("assets.db"), Registry::new())
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(
        listener,
        runtime.clone(),
        ServerConfig {
            token: Some("secret".into()),
            assets: Some(assets.clone()),
            ..Default::default()
        },
    ));
    let client = reqwest::Client::new();
    for (path, expected) in [("/", "首页内容"), ("/v1/file", "资源内容")] {
        let url = format!("http://{address}{path}");
        assert_eq!(client.get(&url).send().await.unwrap().status(), 401);
        let response = client.get(&url).bearer_auth("secret").send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.text().await.unwrap(), expected);
    }
    server.abort();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(
        listener,
        runtime,
        ServerConfig {
            assets: Some(assets),
            ..Default::default()
        },
    ));
    for path in ["/", "/v1/file"] {
        let url = format!("http://{address}{path}");
        assert_eq!(
            client
                .get(&url)
                .header("Host", "attacker.example")
                .send()
                .await
                .unwrap()
                .status(),
            403
        );
        assert_eq!(
            client
                .get(&url)
                .header("Origin", "https://attacker.example")
                .send()
                .await
                .unwrap()
                .status(),
            403
        );
        assert_eq!(client.get(&url).send().await.unwrap().status(), 200);
    }
    server.abort();
}

#[tokio::test]
async fn agent_preview_http_preserves_published_state_and_supports_approval() {
    use ruza::{AgentModel, ScriptedTurn, config::ModelRef};
    #[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
    struct Input {
        text: String,
    }
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<Input, Input, _>("confirm", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_model_source(
            ModelRef {
                id: "offline".into(),
                version: "1".into(),
            },
            "离线",
            AgentModel::Scripted {
                turns: vec![
                    ScriptedTurn::tool_call("call", "confirm", json!({"text":"payload"})),
                    ScriptedTurn::text("完成"),
                ],
            },
        )
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("preview.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime, ServerConfig::default()));
    let base = format!("http://{address}/v1");
    let client = reqwest::Client::new();
    let draft_url = format!("{base}/config/agents/configured/draft");
    let config = json!({"model_ref":{"id":"offline","version":"1"},"instructions":"测试","tool_refs":[{"kind":"tool","id":"confirm","version":"1"}],"limits":{"max_turns":3,"model_timeout_ms":5000,"max_output_tokens":128},"output_schema":null,"output_retries":0});
    assert_eq!(
        client
            .put(&draft_url)
            .json(&json!({"expected_revision":0,"config":config}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        client
            .post(format!("{base}/config/agents/configured/publish"))
            .json(&json!({"expected_revision":1}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        client
            .put(&draft_url)
            .json(&json!({"expected_revision":1,"config":config}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let catalog_before: Value = client
        .get(format!("{base}/catalog"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let versions_url = format!("{base}/definitions/agent/configured/versions");
    let versions_before: Value = client
        .get(&versions_url)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let preview_url = format!("{base}/config/agents/configured/preview");
    let request = json!({"request_id":"preview-request","expected_revision":2,"input":"你好"});
    assert_eq!(
        client
            .post(&preview_url)
            .header("Origin", "https://attacker.example")
            .json(&request)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        client
            .post(&preview_url)
            .header("Host", "attacker.example")
            .json(&request)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        client.post(&preview_url).json(&json!({"request_id":"invalid-context","expected_revision":2,"input":"你好","request_context":"invalid"})).send().await.unwrap().status(),
        422
    );
    assert_eq!(
        client
            .post(&preview_url)
            .json(&json!({"request_id":"stale","expected_revision":1,"input":"你好"}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    let response = client
        .post(&preview_url)
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let run: Value = response.json().await.unwrap();
    let id = run["id"].as_str().unwrap();
    let thread_id = run["thread_id"].as_str().unwrap();
    let repeated: Value = client
        .post(&preview_url)
        .json(&request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(repeated["id"], id);
    assert_eq!(
        client
            .post(&preview_url)
            .json(&json!({"request_id":"preview-request","expected_revision":2,"input":"不同"}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    let threads: Value = client
        .get(format!("{base}/threads"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !threads["threads"]
            .as_array()
            .unwrap()
            .iter()
            .any(|thread| thread["id"] == thread_id)
    );
    let runs: Value = client
        .get(format!("{base}/runs"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !runs["runs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|run| run["id"] == id)
    );
    let runs: Value = client
        .get(format!("{base}/runs?thread_id={thread_id}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // Naming a known preview thread is an explicit read, consistent with querying by run ID.
    assert!(
        runs["runs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|run| run["id"] == id)
    );
    assert_eq!(
        client
            .get(format!("{base}/catalog"))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap(),
        catalog_before
    );
    assert_eq!(
        client
            .get(&versions_url)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap(),
        versions_before
    );
    let approval = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current: Value = client
                .get(format!("{base}/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if let Some(call_id) = current["pending_approvals"][0]["call_id"].as_str() {
                break call_id.to_owned();
            }
            assert_ne!(current["status"], "failed", "preview failed: {current}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let events: Value = client
        .get(format!("{base}/runs/{id}/events?after=0"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!events["events"].as_array().unwrap().is_empty());
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{address}/v1/runs/{id}/events/ws?after=0"))
            .await
            .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let event: Value = serde_json::from_str(&first.into_text().unwrap()).unwrap();
    assert_eq!(event, events["events"][0]);
    assert_eq!(
        client
            .post(format!("{base}/runs/{id}/tool-calls/{approval}/approve"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current: Value = client
                .get(format!("{base}/runs/{id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if current["status"] == "success" {
                break;
            }
            assert_ne!(
                current["status"], "failed",
                "failed after approval: {current}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    server.abort();
}

#[tokio::test]
async fn agent_preview_http_requires_configured_token() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("auth.db"), Registry::new())
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(
        listener,
        runtime,
        ServerConfig {
            token: Some("secret".into()),
            ..Default::default()
        },
    ));
    let client = reqwest::Client::new();
    let url = format!("http://{address}/v1/config/agents/missing/preview");
    let request = json!({"request_id":"auth","expected_revision":1,"input":"你好"});
    assert_eq!(
        client
            .post(&url)
            .json(&request)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        client
            .post(&url)
            .bearer_auth("wrong")
            .json(&request)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        client
            .post(&url)
            .bearer_auth("secret")
            .json(&request)
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    server.abort();
}

#[tokio::test]
async fn child_http_projection_paginates_and_enforces_ownership() {
    use ruza::{AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, ScriptedTurn};
    #[derive(serde::Deserialize, schemars::JsonSchema)]
    struct Input {
        value: String,
    }
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<Input, String, _>("confirm-child", "1", true, |_, input| Ok(input.value))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "child",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call(
                            "confirm",
                            "confirm-child",
                            json!({"value":"secret"}),
                        ),
                        ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["confirm-child"]),
        )
        .unwrap();
    let binding = registry
        .local_delegate_binding(
            "child",
            &DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "child".into(),
                version: "1".into(),
            },
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "parent",
            "1",
            WorkflowNode::Parallel {
                id: "parallel".into(),
                branches: vec![
                    WorkflowNode::delegate("one", binding.clone()),
                    WorkflowNode::delegate("two", binding),
                ],
                max_concurrency: 2,
            },
        ))
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("test.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(listener, runtime.clone(), ServerConfig::default()));
    let client = reqwest::Client::new();
    let base = format!("http://{address}");
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(ruza::StartRun::new(
            "child-http",
            thread.id,
            ruza::Target::new(ruza::TargetKind::Workflow, "parent"),
            json!("task"),
        ))
        .await
        .unwrap();
    let url = format!("{base}/v1/runs/{}/children", run.id);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if runtime.child_invocations(&run.id).await.unwrap().len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let page: Value = client
        .get(&url)
        .query(&[("limit", "1")])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page["children"].as_array().unwrap().len(), 1);
    assert_eq!(page["has_more"], true);
    let first = page["children"][0]["id"].as_str().unwrap();
    assert_eq!(page["children"][0]["origin"]["kind"], "workflow_node");
    assert!(page["children"][0].get("request").is_none());
    let second: Value = client
        .get(&url)
        .query(&[("limit", "1"), ("after_cursor", first)])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(second["children"].as_array().unwrap().len(), 1);
    assert_ne!(second["children"][0]["id"], first);
    assert_eq!(second["has_more"], false);
    assert_eq!(
        client
            .get(&url)
            .query(&[("after_cursor", "foreign")])
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    assert_eq!(
        client
            .get(&url)
            .query(&[("limit", "0")])
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    assert_eq!(
        client
            .get(format!("{base}/v1/runs/foreign/children/{first}"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        client
            .post(format!("{url}/{first}/approvals/a"))
            .json(&json!({"command_id":"x","approved":true,"input":"injected"}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    let detail: Value = client
        .get(format!("{url}/{first}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail["parent_run_id"], run.id);
    assert_eq!(detail["origin"]["kind"], "workflow_node");
    let pending: Value = client
        .get(&url)
        .query(&[("pending_only", "true")])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pending["children"].as_array().unwrap().len(), 2);
    let (mut socket, _) = tokio_tungstenite::connect_async(format!(
        "ws://{address}/v1/runs/{}/events/ws?after=0",
        run.id
    ))
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let message = socket.next().await.unwrap().unwrap();
            if let Ok(event) = serde_json::from_str::<Value>(message.to_text().unwrap_or(""))
                && event["payload"]["child_invocation_id"] == first
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    server.abort();
}

#[cfg(feature = "mcp")]
#[tokio::test]
async fn mcp_http_uses_server_guards_and_executes_whitelisted_workflow() {
    #[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
    struct EchoInput {
        text: String,
    }
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<EchoInput, EchoInput, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "echo".into(),
            version: "1".into(),
            root: WorkflowNode::Tool {
                id: "echo-step".into(),
                tool_id: "echo".into(),
                retry: Default::default(),
            },
        })
        .unwrap();
    let database = dir.path().join("mcp-http.db");
    let runtime = Arc::new(Runtime::open(&database, registry).await.unwrap());
    let mcp =
        ruza::mcp::McpServer::new((*runtime).clone(), &["echo".into()], Duration::from_secs(5))
            .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let stop = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        runtime,
        ServerConfig {
            token: Some("test-token".into()),
            allowed_origin: Some("https://trusted.example".into()),
            mcp: Some(mcp),
            ..Default::default()
        },
        stop.clone().cancelled_owned(),
    ));
    let client = reqwest::Client::new();
    let preflight = client
        .request(reqwest::Method::OPTIONS, &url)
        .header("Origin", "https://trusted.example")
        .header("Access-Control-Request-Method", "POST")
        .header(
            "Access-Control-Request-Headers",
            "authorization,content-type,mcp-session-id,mcp-protocol-version,last-event-id",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(preflight.status(), 200);
    let allowed = preflight
        .headers()
        .get("access-control-allow-headers")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        allowed.contains("mcp-session-id")
            && allowed.contains("mcp-protocol-version")
            && allowed.contains("last-event-id")
    );
    let initialize = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"ruza-test","version":"1"}}});
    let request = || {
        client
            .post(&url)
            .header("Accept", "application/json, text/event-stream")
            .json(&initialize)
    };
    assert_eq!(request().send().await.unwrap().status(), 401);
    assert_eq!(
        client
            .post(format!("{url}/events/ws"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        request()
            .bearer_auth("test-token")
            .header("Origin", "https://attacker.example")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let response = request()
        .bearer_auth("test-token")
        .header("Origin", "https://trusted.example")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response
            .headers()
            .get("access-control-expose-headers")
            .unwrap(),
        "mcp-session-id"
    );
    let session = response
        .headers()
        .get("mcp-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(response.text().await.unwrap().contains("\"id\":1"));
    assert_eq!(
        client
            .get(&url)
            .header("mcp-session-id", &session)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        client
            .delete(&url)
            .header("mcp-session-id", &session)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let send = |body: Value| {
        client
            .post(&url)
            .bearer_auth("test-token")
            .header("Accept", "application/json, text/event-stream")
            .header("mcp-session-id", &session)
            .json(&body)
    };
    assert_eq!(
        send(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    let list = send(json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(list.contains("echo"), "{list}");
    let result = send(json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"echo","arguments":{"text":"hello"}}})).send().await.unwrap().text().await.unwrap();
    assert!(result.contains("hello"), "{result}");
    let denied = send(json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"not-exported","arguments":{}}})).send().await.unwrap().text().await.unwrap();
    assert!(denied.contains("error"), "{denied}");
    assert_eq!(
        client
            .delete(&url)
            .bearer_auth("test-token")
            .header("mcp-session-id", &session)
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    assert!(
        send(json!({"jsonrpc":"2.0","id":5,"method":"tools/list","params":{}}))
            .send()
            .await
            .unwrap()
            .status()
            .is_client_error()
    );
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let reopened = Runtime::open(&database, Registry::new()).await.unwrap();
    reopened.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn authenticated_progress_websocket_streams_per_run_tool_output() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message as WsFrame;

    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let mut registry = Registry::new();
    let entered_clone = entered.clone();
    let release_clone = release.clone();
    registry
        .register_async_tool::<String, String, _, _>(
            "streamer",
            "1",
            false,
            move |context, input: String| {
                let entered = entered_clone.clone();
                let release = release_clone.clone();
                async move {
                    if input == "watched" {
                        entered.notify_one();
                        release.notified().await;
                        context.progress("chunk-alpha");
                        context.progress("chunk-beta");
                        Ok("watched-done".into())
                    } else {
                        context.progress("unrelated-noise");
                        Ok("other-done".into())
                    }
                }
            },
        )
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "streamer".into(),
            version: "1".into(),
            root: WorkflowNode::Tool {
                id: "step".into(),
                tool_id: "streamer".into(),
                retry: Default::default(),
            },
        })
        .unwrap();

    let runtime = Arc::new(
        Runtime::open(dir.path().join("progress.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        runtime.clone(),
        ServerConfig {
            token: Some("progress-secret".into()),
            ..Default::default()
        },
        stop.clone().cancelled_owned(),
    ));
    let base = format!("http://{address}/v1");
    let client = reqwest::Client::new();

    let watched_thread: Value = client
        .post(format!("{base}/threads"))
        .bearer_auth("progress-secret")
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let other_thread: Value = client
        .post(format!("{base}/threads"))
        .bearer_auth("progress-secret")
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let watched_run: Value = client
        .post(format!("{base}/runs"))
        .bearer_auth("progress-secret")
        .json(&json!({
            "request_id": "watched-progress-run",
            "thread_id": watched_thread["id"],
            "target": {"kind": "workflow", "id": "streamer"},
            "input": "watched"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run_id = watched_run["id"].as_str().unwrap();

    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();

    // Unauthenticated or ticketless WebSocket upgrades must be rejected.
    assert!(
        tokio_tungstenite::connect_async(format!("ws://{address}/v1/runs/{run_id}/progress/ws"))
            .await
            .is_err()
    );

    // Issue a single-use ticket via `/v1/ws-tickets` and upgrade without Bearer header, matching `ruza-client`.
    let ticket_reply: Value = client
        .post(format!("{base}/ws-tickets"))
        .bearer_auth("progress-secret")
        .json(&json!({"run_id": run_id}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ticket = ticket_reply["ticket"].as_str().unwrap();
    let ws_url = format!("ws://{address}/v1/runs/{run_id}/progress/ws?ticket={ticket}");
    let (mut socket, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();

    // Ticket is single-use and cannot be replayed.
    assert!(tokio_tungstenite::connect_async(&ws_url).await.is_err());

    // Emit progress on an unrelated run to verify per-run channel isolation.
    let other_run: Value = client
        .post(format!("{base}/runs"))
        .bearer_auth("progress-secret")
        .json(&json!({
            "request_id": "other-progress-run",
            "thread_id": other_thread["id"],
            "target": {"kind": "workflow", "id": "streamer"},
            "input": "other"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let other_id = other_run["id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/runs/{other_id}"))
                .bearer_auth("progress-secret")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["status"] == "success" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    release.notify_one();

    let received = tokio::time::timeout(Duration::from_secs(5), async {
        let mut texts = Vec::new();
        while let Some(frame) = socket.next().await {
            match frame.unwrap() {
                WsFrame::Text(raw) => {
                    let item: Value = serde_json::from_str(&raw).unwrap();
                    assert_eq!(item["run_id"], run_id);
                    texts.push(item["text"].as_str().unwrap().to_owned());
                }
                WsFrame::Ping(payload) => {
                    socket.send(WsFrame::Pong(payload)).await.unwrap();
                }
                WsFrame::Close(_) => break,
                _ => {}
            }
        }
        texts
    })
    .await
    .unwrap();

    assert_eq!(received, vec!["chunk-alpha", "chunk-beta"]);

    stop.cancel();
    server.await.unwrap().unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn schedules_tasks_retry_and_thread_inbox_http_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "echo".into(),
            version: "1".into(),
            root: WorkflowNode::Tool {
                id: "echo-step".into(),
                tool_id: "echo".into(),
                retry: Default::default(),
            },
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "gate".into(),
            version: "1".into(),
            root: WorkflowNode::wait_input::<String>("gate", "Provide gate value"),
        })
        .unwrap();

    let runtime = Arc::new(
        Runtime::open(dir.path().join("schedules.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        runtime.clone(),
        ServerConfig::default(),
        stop.clone().cancelled_owned(),
    ));
    let base = format!("http://{address}/v1");
    let client = reqwest::Client::new();

    // 1. Schedules: create, list, get, pause, resume, delete.
    let create_resp = client
        .post(format!("{base}/schedules"))
        .json(&json!({
            "id": "hourly-sync",
            "target": {"kind": "workflow", "id": "echo", "version": "1"},
            "input": "scheduled-payload",
            "trigger": {"kind": "interval", "every_ms": 3_600_000}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), 201);
    let created: Value = create_resp.json().await.unwrap();
    assert_eq!(created["id"], "hourly-sync");
    assert_eq!(created["status"], "active");
    assert_eq!(created["paused"], false);
    assert_eq!(created["target"]["id"], "echo");
    assert!(created["next_fire_at"].is_string());
    assert!(created["next_run_at"].is_string());

    // Auto-generated ID when `id` is omitted.
    let auto_resp = client
        .post(format!("{base}/schedules"))
        .json(&json!({
            "target": {"kind": "workflow", "id": "echo", "version": "1"},
            "input": "auto-payload",
            "trigger": {"kind": "cron", "expression": "0 12 * * *"}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(auto_resp.status(), 201);
    let auto_sched: Value = auto_resp.json().await.unwrap();
    let auto_id = auto_sched["id"].as_str().unwrap().to_owned();
    assert!(auto_id.starts_with("sch_"));

    let listed: Value = client
        .get(format!("{base}/schedules"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["schedules"].as_array().unwrap().len(), 2);

    let fetched: Value = client
        .get(format!("{base}/schedules/hourly-sync"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fetched["id"], "hourly-sync");

    let paused: Value = client
        .post(format!("{base}/schedules/hourly-sync/pause"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(paused["status"], "paused");
    assert_eq!(paused["paused"], true);
    assert!(paused["next_fire_at"].is_null());

    let resumed: Value = client
        .post(format!("{base}/schedules/hourly-sync/resume"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resumed["status"], "active");
    assert_eq!(resumed["paused"], false);
    assert!(resumed["next_fire_at"].is_string());

    let deleted: Value = client
        .delete(format!("{base}/schedules/hourly-sync"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(deleted["deleted"], true);
    assert_eq!(
        client
            .get(format!("{base}/schedules/hourly-sync"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        client
            .delete(format!("{base}/schedules/{auto_id}"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    // 2. Tasks retry: due task targeting a missing version transitions to `blocked`, then `/retry` requeues it.
    let blocked_spec = json!({
        "request_id": "retryable-task",
        "target": {"kind": "workflow", "id": "echo", "version": "999"},
        "input": "hello",
        "due_at": "2020-01-01T00:00:00Z"
    });
    let task_created: Value = client
        .post(format!("{base}/tasks"))
        .json(&blocked_spec)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let task_id = task_created["id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/tasks/{task_id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["enqueue_state"] == "blocked" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    let retried_resp = client
        .post(format!("{base}/tasks/{task_id}/retry"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(retried_resp.status(), 200);
    let retried: Value = retried_resp.json().await.unwrap();
    assert_eq!(retried["id"], task_id);

    // 3. Thread FIFO inbox: enqueue while thread is busy, then dispatch automatically upon completion.
    let thread: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({"title": "inbox-session"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let thread_id = thread["id"].as_str().unwrap();
    let blocking_run: Value = client
        .post(format!("{base}/runs"))
        .json(&json!({
            "request_id": "blocking-gate-run",
            "thread_id": thread_id,
            "target": {"kind": "workflow", "id": "gate"},
            "input": null
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let gate_run_id = blocking_run["id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let r: Value = client
                .get(format!("{base}/runs/{gate_run_id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if r["status"] == "suspended" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    let inbox_resp = client
        .post(format!("{base}/threads/{thread_id}/inbox"))
        .json(&json!({
            "request_id": "queued-inbox-1",
            "target": {"kind": "workflow", "id": "echo"},
            "input": "after-gate"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(inbox_resp.status(), 202);
    let inbox_item: Value = inbox_resp.json().await.unwrap();
    assert_eq!(inbox_item["status"], "queued");

    let inbox_list: Value = client
        .get(format!("{base}/threads/{thread_id}/inbox"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(inbox_list["items"].as_array().unwrap().len(), 1);
    assert_eq!(inbox_list["items"][0]["request_id"], "queued-inbox-1");

    assert_eq!(
        client
            .post(format!("{base}/runs/{gate_run_id}/resume"))
            .json(&json!({"request_id": "resume-gate", "step": ["gate"], "resume_data": "unblock"}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    let dispatched_run_id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let list: Value = client
                .get(format!("{base}/threads/{thread_id}/inbox"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if list["items"][0]["status"] == "dispatched"
                && let Some(rid) = list["items"][0]["run_id"].as_str()
            {
                break rid.to_owned();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let r: Value = client
                .get(format!("{base}/runs/{dispatched_run_id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if r["status"] == "success" {
                assert_eq!(r["output"], "after-gate");
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    stop.cancel();
    server.await.unwrap().unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn observations_and_hybrid_retrieval_http_lifecycle() {
    use std::{future::Future, pin::Pin};

    struct HybridEmbedder;
    impl ruza::retrieval::Embedder for HybridEmbedder {
        fn model_id(&self) -> &str {
            "test-hybrid-v1"
        }
        fn embed<'a>(
            &'a self,
            text: &'a str,
        ) -> Pin<Box<dyn Future<Output = ruza::Result<Vec<f64>>> + Send + 'a>> {
            Box::pin(async move {
                if text.contains("SQLite") || text.contains("transactions") {
                    Ok(vec![1.0, 0.1])
                } else {
                    Ok(vec![0.1, 1.0])
                }
            })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("observations.db"), Registry::new())
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        runtime.clone(),
        ServerConfig {
            embedder: Some(Arc::new(HybridEmbedder)),
            ..Default::default()
        },
        stop.clone().cancelled_owned(),
    ));
    let base = format!("http://{address}/v1");
    let client = reqwest::Client::new();

    let thread: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({"title": "memory-thread", "resource_id": "team-alpha"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let thread_id = thread["id"].as_str().unwrap();

    // Thread observations: add (default + explicit fields), list, prune.
    let obs_default = client
        .post(format!("{base}/threads/{thread_id}/observations"))
        .json(&json!({"content": "Uses Rust 2024 edition"}))
        .send()
        .await
        .unwrap();
    assert_eq!(obs_default.status(), 201);
    let obs_default_body: Value = obs_default.json().await.unwrap();
    assert_eq!(obs_default_body["thread_id"], thread_id);
    assert_eq!(obs_default_body["resource_id"], "team-alpha");
    assert_eq!(obs_default_body["importance"], 50);

    client
        .post(format!("{base}/threads/{thread_id}/observations"))
        .json(&json!({"category": "preference", "importance": 10, "content": "Minor formatting note"}))
        .send()
        .await
        .unwrap();
    client
        .post(format!("{base}/threads/{thread_id}/observations"))
        .json(&json!({"category": "invariant", "importance": 95, "content": "Never execute side-effecting tools twice"}))
        .send()
        .await
        .unwrap();

    let listed: Value = client
        .get(format!("{base}/threads/{thread_id}/observations"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let items = listed["observations"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(items[0]["importance"], 95);
    assert_eq!(items[1]["importance"], 50);
    assert_eq!(items[2]["importance"], 10);

    let prune_resp: Value = client
        .post(format!("{base}/threads/{thread_id}/observations/prune"))
        .json(&json!({"max_keep": 2}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(prune_resp["pruned"], 1);
    assert_eq!(prune_resp["remaining"], 2);

    let after_prune: Value = client
        .get(format!("{base}/threads/{thread_id}/observations"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_prune["observations"].as_array().unwrap().len(), 2);

    // Resource observations: add, list, prune.
    assert_eq!(
        client
            .post(format!("{base}/resources/team-alpha/observations"))
            .json(&json!({"category": "org", "importance": 70, "content": "Shared workspace convention"}))
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    let res_obs: Value = client
        .get(format!("{base}/resources/team-alpha/observations"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res_obs["observations"].as_array().unwrap().len(), 1);
    let res_pruned: Value = client
        .post(format!("{base}/resources/team-alpha/observations/prune"))
        .json(&json!({"max_keep": 0}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(res_pruned["pruned"], 1);
    assert_eq!(res_pruned["remaining"], 0);

    // Rich Markdown ingestion & hybrid search with lexical reranking.
    let doc_resp = client
        .post(format!("{base}/threads/{thread_id}/documents"))
        .json(&json!({
            "mode": "hybrid",
            "source_id": "arch-guide",
            "format": "markdown",
            "chunk_strategy": "markdown",
            "chunk_size": 120,
            "chunk_overlap": 8,
            "text": "# Storage\n\nDurable SQLite transactions commit snapshots atomically.\n\n# Networking\n\nGraceful socket draining bounds shutdown latency."
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(doc_resp.status(), 201);

    let hybrid_hits: Value = client
        .post(format!("{base}/threads/{thread_id}/retrieval/search"))
        .json(&json!({
            "mode": "hybrid",
            "query": "Durable SQLite transactions",
            "limit": 2
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hybrid_hits["hits"][0]["score_kind"], "hybrid_rrf");

    let reranked_hits: Value = client
        .post(format!("{base}/threads/{thread_id}/retrieval/search"))
        .json(&json!({
            "mode": "hybrid",
            "query": "Durable SQLite transactions",
            "limit": 2,
            "rerank": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(reranked_hits["hits"][0]["score_kind"], "rerank_lexical");
    assert!(
        reranked_hits["hits"][0]["text"]
            .as_str()
            .unwrap()
            .contains("Durable SQLite transactions")
    );

    stop.cancel();
    server.await.unwrap().unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn live_run_scores_unknown_calls_and_extended_providers_http() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("scores_unknown.db");
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("echo_json", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("uncertain_effect", "1", false, |_, _| {
            Err(ruza::Error::Internal(
                "transport disconnected after sending request".into(),
            ))
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "echo_json".into(),
            version: "1".into(),
            root: WorkflowNode::Tool {
                id: "step".into(),
                tool_id: "echo_json".into(),
                retry: Default::default(),
            },
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "uncertain_wf".into(),
            version: "1".into(),
            root: WorkflowNode::Tool {
                id: "step".into(),
                tool_id: "uncertain_effect".into(),
                retry: Default::default(),
            },
        })
        .unwrap();

    let providers_path = ruza_server::providers::ProviderStore::default_path(&db_path);
    let mut provider_store = ruza_server::providers::ProviderStore::open(&providers_path).unwrap();
    provider_store.register(&mut registry).unwrap();

    let runtime = Arc::new(Runtime::open(&db_path, registry).await.unwrap());
    provider_store.activate_all(&runtime).await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        runtime.clone(),
        ServerConfig {
            providers: Some(Arc::new(tokio::sync::Mutex::new(provider_store))),
            ..Default::default()
        },
        stop.clone().cancelled_owned(),
    ));
    let base = format!("http://{address}/v1");
    let client = reqwest::Client::new();

    // 1. Async live scoring via `POST /v1/runs/{id}/scores` and `GET /v1/runs/{id}/scores`.
    let thread_a: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let completed_run: Value = client
        .post(format!("{base}/runs"))
        .json(&json!({
            "request_id": "score-target-run",
            "thread_id": thread_a["id"],
            "target": {"kind": "workflow", "id": "echo_json"},
            "input": {"answer": "build-42"}
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let completed_id = completed_run["id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/runs/{completed_id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["status"] == "success" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    let score_post = client
        .post(format!("{base}/runs/{completed_id}/scores"))
        .json(&json!({
            "scorers": [{
                "id": "answer_format",
                "version": "1",
                "kind": {
                    "kind": "regex",
                    "pattern": "^build-\\d+$",
                    "pointer": "/answer"
                }
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(score_post.status(), 202);
    let score_ack: Value = score_post.json().await.unwrap();
    assert_eq!(score_ack["scorer_id"], "answer_format");

    let settled_scores = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let body: Value = client
                .get(format!("{base}/runs/{completed_id}/scores"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let scores = body["scores"].as_array().unwrap();
            if scores.len() == 1 && scores[0]["status"] == "completed" {
                break body;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(settled_scores["scores"][0]["value"], 1.0);
    assert_eq!(settled_scores["scores"][0]["score"]["value"], 1.0);

    // 2. `Run.unknown_calls` populated on `GET /v1/runs/{id}` when a tool enters `OutcomeUnknown`.
    let thread_b: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let unknown_run: Value = client
        .post(format!("{base}/runs"))
        .json(&json!({
            "request_id": "unknown-target-run",
            "thread_id": thread_b["id"],
            "target": {"kind": "workflow", "id": "uncertain_wf"},
            "input": {"invoice": 7}
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let unknown_id = unknown_run["id"].as_str().unwrap();

    let unknown_snapshot = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/runs/{unknown_id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["status"] == "outcome_unknown" {
                break state;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    let unknown_calls = unknown_snapshot["unknown_calls"].as_array().unwrap();
    assert_eq!(unknown_calls.len(), 1);
    assert_eq!(unknown_calls[0]["tool_id"], "uncertain_effect");
    assert_eq!(unknown_calls[0]["definition_version"], "1");
    assert_eq!(unknown_calls[0]["input"], json!({"invoice": 7}));
    assert_eq!(unknown_calls[0]["kind"], "tool");
    let call_id = unknown_calls[0]["call_id"].as_str().unwrap();

    assert_eq!(
        client
            .post(format!("{base}/runs/{unknown_id}/calls/{call_id}/resolve"))
            .json(&json!({"resolution": "completed", "output": {"settled": true}}))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let state: Value = client
                .get(format!("{base}/runs/{unknown_id}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if state["status"] == "success" {
                assert!(state.get("unknown_calls").is_none());
                assert_eq!(state["output"], json!({"settled": true}));
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();

    // 3. Extended providers (`ollama` keyless + `base_url`) over `/v1/providers/{id}`.
    #[cfg(unix)]
    {
        let ollama_resp = client
            .put(format!("{base}/providers/ollama"))
            .json(&json!({
                "model_id": "llama3.2",
                "base_url": "http://127.0.0.1:11434/v1"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(ollama_resp.status(), 200);
        let ollama_status: Value = ollama_resp.json().await.unwrap();
        assert_eq!(ollama_status["provider"], "ollama");
        assert_eq!(ollama_status["active"], true);
        assert_eq!(ollama_status["credential_configured"], false);
        assert_eq!(ollama_status["base_url"], "http://127.0.0.1:11434/v1");
    }

    stop.cancel();
    server.await.unwrap().unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn webhook_authentication_delivery_and_idempotency() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("hook-echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "hook-flow".into(),
            version: "1".into(),
            root: WorkflowNode::Tool {
                id: "step".into(),
                tool_id: "hook-echo".into(),
                retry: Default::default(),
            },
        })
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("hook.db"), registry)
            .await
            .unwrap(),
    );
    let thread = runtime.create_thread(None, None).await.unwrap();
    let binding = ruza_server::WebhookBinding::new(
        "bot".into(),
        "hook-secret".into(),
        thread.id,
        ruza::Target::new(ruza::TargetKind::Workflow, "hook-flow").with_version("1"),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        runtime.clone(),
        ServerConfig {
            token: Some("admin-secret".into()),
            webhooks: vec![binding],
            ..Default::default()
        },
        stop.clone().cancelled_owned(),
    ));
    let client = reqwest::Client::new();
    let url = format!("http://{address}/v1/hooks/bot");
    let payload = json!({"event_id":"event-1", "input":"hello"});
    assert_eq!(
        client
            .post(&url)
            .bearer_auth("admin-secret")
            .json(&payload)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        client
            .get(format!("http://{address}/v1/catalog"))
            .bearer_auth("hook-secret")
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        client
            .post(&url)
            .bearer_auth("hook-secret")
            .header("Origin", "https://attacker.example")
            .json(&payload)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        client
            .post(&url)
            .bearer_auth("hook-secret")
            .json(&json!({"event_id":"event-1", "input":"hello", "target":{}}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    let response = client
        .post(&url)
        .bearer_auth("hook-secret")
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    let first: Value = response.json().await.unwrap();
    assert_eq!(first.as_object().unwrap().len(), 4);
    let replay: Value = client
        .post(&url)
        .bearer_auth("hook-secret")
        .json(&payload)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(first["id"], replay["id"]);
    assert_eq!(
        client
            .post(&url)
            .bearer_auth("hook-secret")
            .json(&json!({"event_id":"event-1", "input":"different"}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    let local_binding = ruza_server::WebhookBinding::new(
        "bot".into(),
        "local-secret".into(),
        runtime.create_thread(None, None).await.unwrap().id,
        ruza::Target::new(ruza::TargetKind::Workflow, "hook-flow").with_version("1"),
    )
    .unwrap();
    let local_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_address = local_listener.local_addr().unwrap();
    let local_stop = tokio_util::sync::CancellationToken::new();
    let local_server = tokio::spawn(ruza_server::serve_with_shutdown(
        local_listener,
        runtime,
        ServerConfig {
            webhooks: vec![local_binding],
            ..Default::default()
        },
        local_stop.clone().cancelled_owned(),
    ));
    assert_eq!(
        client
            .post(format!("http://{local_address}/v1/hooks/%62ot"))
            .json(&payload)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    local_stop.cancel();
    local_server.await.unwrap().unwrap();
    stop.cancel();
    server.await.unwrap().unwrap();
}

/// The server takes what the runtime takes: an image near the 4 MiB input limit is well above the
/// default body limit of the HTTP framework.
#[tokio::test]
async fn runs_and_the_inbox_accept_input_up_to_the_runtime_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_agent(ruza::AgentDefinition::new(
            "chat",
            "1",
            ruza::AgentModel::Scripted {
                turns: vec![ruza::ScriptedTurn::text("seen")],
            },
        ))
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("input.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(serve(listener, runtime.clone(), ServerConfig::default()));
    let client = reqwest::Client::new();
    let limit = ruza::MAX_AGENT_INPUT_BYTES;
    let image = |bytes: usize| json!([{"type": "image", "data": "A".repeat(bytes), "media_type": "image/png"}]);
    for (route, input, status) in [
        ("runs", image(limit - 1024), 202),
        ("inbox", image(limit - 1024), 202),
        // Every character is escaped, so the body is twice as long as the text.
        ("runs", json!("\n".repeat(limit)), 202),
        // Slightly too long: the runtime says what the limit is.
        ("runs", image(limit), 422),
        ("inbox", image(limit), 422),
        // Twice as long: refused while reading. Only just, or the refusal would race the upload.
        ("runs", image(2 * limit + 64 * 1024), 413),
    ] {
        let thread = runtime.create_thread(None, None).await.unwrap().id;
        let path = match route {
            "runs" => "runs".to_owned(),
            _ => format!("threads/{thread}/inbox"),
        };
        let response = client
            .post(format!("{base}/{path}"))
            .json(&json!({
                "request_id": thread,
                "thread_id": thread,
                "target": {"kind": "agent", "id": "chat"},
                "input": input,
            }))
            .send()
            .await
            .unwrap_or_else(|error| panic!("{route}, expecting {status}: {error:?}"));
        assert_eq!(response.status(), status, "{route}");
        let body: Value = response.json().await.unwrap();
        if status == 422 {
            let message = body["error"]["message"].as_str().unwrap();
            assert!(message.contains("4 MiB"), "{message}");
        }
    }
    server.abort();
}
