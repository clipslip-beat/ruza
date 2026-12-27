#![cfg(feature = "iroh")]
//! Partial check: after the service, Runtime and Endpoint are all rebuilt, iroh only backfills persisted events.
//! This test reopens in-process with offline model responses; it does not cover SIGKILL, network changes or NAT traversal.
#[path = "support/workspace.rs"]
mod workspace_support;

#[path = "common/iroh_support.rs"]
mod iroh_support;

use futures_util::StreamExt;
use iroh_support::Fixture;
use ruza::{AgentDefinition, AgentModel, LanguageModel, Registry, Runtime};
use ruza_server::ServerConfig;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

const TOKEN: &str = "recovery-test-token";

/// Count at the physical send boundary of the model client so comparing run status alone cannot hide a model re-execution.
#[derive(Clone)]
struct CountingTransport(Arc<AtomicUsize>);

impl<W> rig_core::driver::Transport<W> for CountingTransport
where
    W: rig_core::wire::Wire<Payload = rig_core::wire::Encoded, Frame = rig_core::wire::WireFrame>,
{
    fn send(
        &self,
        payload: rig_core::wire::Encoded,
        _: rig_core::driver::Exchange,
    ) -> rig_core::driver::Opening<rig_core::wire::WireFrame> {
        let index = self.0.fetch_add(1, Ordering::SeqCst);
        let mut events = vec![json!({
            "type":"message_start",
            "message":{"id":format!("message-{index}"),"type":"message","role":"assistant",
                "model":"offline","content":[],"usage":{"input_tokens":3,"output_tokens":1}}
        })];
        if index == 0 {
            events.extend([
                json!({"type":"content_block_start","index":0,"content_block":{
                    "type":"tool_use","id":"physical-call","name":"effect","input":{}}}),
                json!({"type":"content_block_delta","index":0,"delta":{
                    "type":"input_json_delta","partial_json":"{\"text\":\"持久结果\"}"}}),
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},
                    "usage":{"output_tokens":5}}),
            ]);
        } else {
            events.extend([
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"完成"}}),
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},
                    "usage":{"output_tokens":5}}),
            ]);
        }
        events.push(json!({"type":"message_stop"}));
        let bytes = events
            .into_iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect::<String>();
        let mut framer = payload.framing.framer().unwrap();
        let mut frames = framer
            .push(bytes.as_bytes())
            .map(|frame| frame.unwrap())
            .collect::<Vec<_>>();
        frames.extend(framer.finish());
        rig_core::driver::Opening::ready(rig_core::driver::Opened::new(futures_util::stream::iter(
            frames.into_iter().map(Ok),
        )))
    }
}

fn registry(model_calls: Arc<AtomicUsize>, tool_calls: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("effect", "1", true, move |_, input| {
            tool_calls.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    let model = rig_core::driver::Model::new(
        rig_core::providers::anthropic::AnthropicConfig::new("unused").completion("offline"),
        CountingTransport(model_calls),
    );
    registry
        .register_agent(
            AgentDefinition::new(
                "agent",
                "1",
                AgentModel::instance("anthropic/offline", LanguageModel::from_rig(model)),
            )
            .with_tools(["effect"]),
        )
        .unwrap();
    registry
}

fn config() -> ServerConfig {
    ServerConfig {
        token: Some(TOKEN.into()),
        ..Default::default()
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap()
}

async fn request(client: &reqwest::Client, url: String, body: Option<&Value>) -> Value {
    let request = match body {
        Some(body) => client.post(url).json(body),
        None => client.get(url),
    };
    let response = request.bearer_auth(TOKEN).send().await.unwrap();
    let status = response.status();
    let body: Value = response.json().await.unwrap();
    assert!(status.is_success(), "HTTP error: {status}, {body}");
    body
}

async fn wait_status(client: &reqwest::Client, base: &str, id: &str, status: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let run = request(client, format!("{base}/v1/runs/{id}"), None).await;
            if run["status"] == status {
                return run;
            }
            assert_ne!(run["status"], "failed", "run failed: {run}");
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for run status")
}

async fn ticket(client: &reqwest::Client, base: &str, id: &str) -> String {
    request(
        client,
        format!("{base}/v1/ws-tickets"),
        Some(&json!({"run_id":id})),
    )
    .await["ticket"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn ws_url(base: &str, id: &str, cursor: u64, ticket: &str) -> String {
    format!(
        "{}/v1/runs/{id}/events/ws?after={cursor}&ticket={ticket}",
        base.replacen("http://", "ws://", 1)
    )
}

type WebSocket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn ws_event(socket: &mut WebSocket) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = socket.next().await.unwrap().unwrap();
            if frame.is_text() {
                return serde_json::from_str(frame.to_text().unwrap()).unwrap();
            }
        }
    })
    .await
    .expect("timed out waiting for WS event")
}

#[tokio::test]
async fn reopened_runtime_and_new_iroh_endpoints_replay_cursor_without_model_or_tool_reexecution() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("workspace.sqlite");
    let model_calls = Arc::new(AtomicUsize::new(0));
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let runtime = Arc::new(
        Runtime::open(&db, registry(model_calls.clone(), tool_calls.clone()))
            .await
            .unwrap(),
    );
    let old_runtime = Arc::downgrade(&runtime);
    let fixture = Fixture::start(runtime.clone(), config()).await;
    let old_server_id = fixture.server_endpoint.id();
    let old_client_id = fixture.client_endpoint.id();
    let http = client();
    let base = &fixture.iroh_base;
    let thread = request(&http, format!("{base}/v1/threads"), Some(&json!({}))).await;
    let start = json!({"request_id":"cold-reopen","thread_id":thread["id"],
        "target":{"kind":"agent","id":"agent"},"input":"执行一次"});
    let run = request(&http, format!("{base}/v1/runs"), Some(&start)).await;
    let id = run["id"].as_str().unwrap();
    let pending = wait_status(&http, base, id, "suspended").await;
    let call_id = pending["pending_approvals"][0]["call_id"].as_str().unwrap();
    assert_eq!(model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(tool_calls.load(Ordering::SeqCst), 0);
    let key = ticket(&http, base, id).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(ws_url(base, id, 0, &key))
        .await
        .unwrap();
    assert_eq!(ws_event(&mut socket).await["seq"], 1);
    let cursor = ws_event(&mut socket).await["seq"].as_u64().unwrap();
    assert_eq!(cursor, 2);
    socket.close(None).await.unwrap();
    drop(socket);
    request(
        &http,
        format!("{base}/v1/runs/{id}/tool-calls/{call_id}/approve"),
        Some(&json!({})),
    )
    .await;
    let completed = wait_status(&http, base, id, "success").await;
    assert_eq!(completed["output"], "完成");
    assert_eq!(model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(tool_calls.load(Ordering::SeqCst), 1);
    let persisted = request(
        &http,
        format!("{base}/v1/runs/{id}/events?after=0&limit=200"),
        None,
    )
    .await;
    let events = persisted["events"].as_array().unwrap();
    assert_eq!(events.len() as u64, completed["last_seq"]);
    assert_eq!(
        events.iter().filter(|e| e["type"] == "tool-result").count(),
        1
    );
    let expected: Vec<Value> = events
        .iter()
        .filter(|event| event["seq"].as_u64().unwrap() > cursor)
        .cloned()
        .collect();
    assert!(!expected.is_empty());
    // Leave an old, never-consumed service ticket behind; a new one must be issued after reopening.
    let stale_ticket = ticket(&http, base, id).await;
    drop(http);
    fixture.shutdown().await;
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    assert!(
        old_runtime.upgrade().is_none(),
        "old Runtime outer wrapper is still held"
    );

    // Rebuild the Registry, Runtime and both Endpoints; recovery may only use the same SQLite database.
    let recovered = Arc::new(
        Runtime::open(&db, registry(model_calls.clone(), tool_calls.clone()))
            .await
            .unwrap(),
    );
    let fixture = Fixture::start(recovered.clone(), config()).await;
    assert_ne!(fixture.server_endpoint.id(), old_server_id);
    assert_ne!(fixture.client_endpoint.id(), old_client_id);
    let base = &fixture.iroh_base;
    let http = client();
    assert!(
        tokio_tungstenite::connect_async(ws_url(base, id, cursor, &stale_ticket))
            .await
            .is_err(),
        "wrongly accepted old server ticket after reopen"
    );
    assert_eq!(
        request(&http, format!("{base}/v1/runs/{id}"), None).await,
        completed
    );
    let key = ticket(&http, base, id).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(ws_url(base, id, cursor, &key))
        .await
        .unwrap();
    for (offset, expected) in expected.iter().enumerate() {
        let replayed = ws_event(&mut socket).await;
        assert_eq!(replayed["seq"], cursor + offset as u64 + 1);
        assert_eq!(
            &replayed, expected,
            "replayed events must match persisted originals before shutdown"
        );
    }
    socket.close(None).await.unwrap();
    drop(socket);
    // Neither the idempotent entry point nor a stale approval may re-execute a recovered successful tool or model call.
    assert_eq!(
        request(&http, format!("{base}/v1/runs"), Some(&start)).await,
        completed
    );
    request(
        &http,
        format!("{base}/v1/runs/{id}/tool-calls/{call_id}/approve"),
        Some(&json!({})),
    )
    .await;
    assert_eq!(
        request(
            &http,
            format!("{base}/v1/runs/{id}/events?after=0&limit=200"),
            None,
        )
        .await,
        persisted,
        "reconnect and idempotent replay must not append events"
    );
    drop(http);
    fixture.shutdown().await;
    drop(recovered);
    assert_eq!(model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(tool_calls.load(Ordering::SeqCst), 1);
}
