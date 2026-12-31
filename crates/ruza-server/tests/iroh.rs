#![cfg(feature = "iroh")]
//! Real loopback QUIC carries raw HTTP/WS bytes, reusing the TCP protocol acceptance tests.
#[path = "common/http_contract.rs"]
mod http_contract;
#[path = "common/iroh_support.rs"]
mod iroh_support;
#[path = "support/workspace.rs"]
mod workspace_support;
use futures_util::StreamExt;
use iroh_support::Fixture;
use ruza::{Registry, Runtime, Workflow, WorkflowNode};
use ruza_server::ServerConfig;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::io::AsyncWriteExt;
const TOKEN: &str = "secret";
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
async fn get(client: &reqwest::Client, url: String) -> Value {
    let response = client.get(url).bearer_auth(TOKEN).send().await.unwrap();
    assert!(
        response.status().is_success(),
        "HTTP error: {}",
        response.status()
    );
    response.json().await.unwrap()
}
async fn post(client: &reqwest::Client, url: String, data: Value) -> Value {
    let response = client
        .post(url)
        .bearer_auth(TOKEN)
        .json(&data)
        .send()
        .await
        .unwrap();
    assert!(
        response.status().is_success(),
        "HTTP error: {}",
        response.status()
    );
    response.json().await.unwrap()
}
async fn wait_status(client: &reqwest::Client, base: &str, id: &str, status: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let run = get(client, format!("{base}/v1/runs/{id}")).await;
            if run["status"] == status {
                return run;
            }
            assert_ne!(run["status"], "failed", "run failed: {run}");
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}
async fn ticket(client: &reqwest::Client, base: &str, id: &str) -> String {
    post(
        client,
        format!("{base}/v1/ws-tickets"),
        json!({"run_id":id}),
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
    .unwrap()
}

#[tokio::test]
async fn existing_http_commands_and_ws_contract_over_real_iroh_bytes() {
    http_contract::commands_and_websocket_contract(|listener, runtime, config| {
        let stop = tokio_util::sync::CancellationToken::new();
        let task = tokio::spawn(iroh_support::serve_contract_over_iroh(
            listener,
            runtime,
            config,
            stop.clone(),
        ));
        http_contract::ContractServer::new(task, stop)
    })
    .await;
}

#[tokio::test]
async fn tcp_and_iroh_share_tickets_resume_crud_and_cursor_replay_without_reexecution() {
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("effect", "1", true, move |_, value| {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::wait_input::<String>("ask", "Please enter input"),
                    WorkflowNode::tool("effect", "effect"),
                ],
            ),
        ))
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("db.sqlite"), registry)
            .await
            .unwrap(),
    );
    let fixture = Fixture::start(runtime.clone(), config()).await;
    let client = client();
    let thread = post(
        &client,
        format!("{}/v1/threads", fixture.iroh_base),
        json!({}),
    )
    .await;
    let thread_id = thread["id"].as_str().unwrap();
    let run=post(&client,format!("{}/v1/runs",fixture.tcp_base),json!({"request_id":"cross","thread_id":thread_id,"target":{"kind":"workflow","id":"flow"},"input":"initial"})).await;
    let id = run["id"].as_str().unwrap();
    wait_status(&client, &fixture.iroh_base, id, "suspended").await;
    let tcp_ticket = ticket(&client, &fixture.tcp_base, id).await;
    let (mut socket, _) =
        tokio_tungstenite::connect_async(ws_url(&fixture.iroh_base, id, 0, &tcp_ticket))
            .await
            .unwrap();
    let initial = ws_event(&mut socket).await;
    let cursor = initial["seq"].as_u64().unwrap();
    assert_eq!(cursor, 1);
    // A ticket issued over TCP and consumed over iroh cannot be replayed over TCP.
    assert!(
        tokio_tungstenite::connect_async(ws_url(&fixture.tcp_base, id, 0, &tcp_ticket))
            .await
            .is_err()
    );
    socket.close(None).await.unwrap();
    let waits = get(
        &client,
        format!("{}/v1/runs/{id}/waits?status=pending", fixture.iroh_base),
    )
    .await;
    let wait = &waits["waits"][0];
    let resume = json!({"request_id":"resume-once","ruza_node_instance_id":wait["node_instance_id"],"resume_data":"恢复内容"});
    post(
        &client,
        format!("{}/v1/runs/{id}/resume", fixture.iroh_base),
        resume.clone(),
    )
    .await;
    let approval = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = get(&client, format!("{}/v1/runs/{id}", fixture.tcp_base)).await;
            if let Some(approval) = run["pending_approvals"].as_array().unwrap().first() {
                return approval.clone();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    post(
        &client,
        format!(
            "{}/v1/runs/{id}/tool-calls/{}/approve",
            fixture.iroh_base,
            approval["call_id"].as_str().unwrap()
        ),
        json!({}),
    )
    .await;
    let completed = wait_status(&client, &fixture.tcp_base, id, "success").await;
    assert_eq!(completed["output"], "恢复内容");
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let replay = post(
        &client,
        format!("{}/v1/runs/{id}/resume", fixture.tcp_base),
        resume,
    )
    .await;
    assert_eq!(replay["last_seq"], completed["last_seq"]);
    let final_seq = completed["last_seq"].as_u64().unwrap();
    let reverse_ticket = ticket(&client, &fixture.iroh_base, id).await;
    let (mut reverse, _) =
        tokio_tungstenite::connect_async(ws_url(&fixture.tcp_base, id, cursor, &reverse_ticket))
            .await
            .unwrap();
    let mut first_page = Vec::new();
    for expected in cursor + 1..=cursor + 2 {
        let event = ws_event(&mut reverse).await;
        assert_eq!(event["seq"], expected);
        first_page.push(event);
    }
    reverse.close(None).await.unwrap();
    let resumed_cursor = first_page.last().unwrap()["seq"].as_u64().unwrap();
    let reconnect_ticket = ticket(&client, &fixture.tcp_base, id).await;
    let (mut reconnect, _) = tokio_tungstenite::connect_async(ws_url(
        &fixture.iroh_base,
        id,
        resumed_cursor,
        &reconnect_ticket,
    ))
    .await
    .unwrap();
    for expected in resumed_cursor + 1..=final_seq {
        let event = ws_event(&mut reconnect).await;
        assert_eq!(event["seq"], expected);
    }
    reconnect.close(None).await.unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let docs = format!("{}/v1/threads/{thread_id}/documents", fixture.iroh_base);
    let saved = post(
        &client,
        docs.clone(),
        json!({"mode":"keyword","source_id":"source","text":"中文 document","chunk_size":32}),
    )
    .await;
    assert_eq!(saved["version"], 1);
    assert_eq!(
        get(&client, docs.clone()).await["documents"][0]["source_id"],
        "source"
    );
    let removed = client
        .delete(format!("{docs}/source"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(removed.status(), 200);
    assert_eq!(removed.json::<Value>().await.unwrap()["deleted"], true);
    assert!(
        get(&client, docs).await["documents"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(count.load(Ordering::SeqCst), 1);
    drop(client);
    fixture.shutdown().await;
}

#[tokio::test]
async fn unauthorized_peer_and_wrong_alpn_never_reach_router() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("db.sqlite"), Registry::new())
            .await
            .unwrap(),
    );
    let fixture = Fixture::start(runtime.clone(), config()).await;
    let _ = get(&client(), format!("{}/v1/catalog", fixture.iroh_base)).await;
    let intruder = iroh_support::endpoint().await;
    let connection = tokio::time::timeout(
        Duration::from_secs(5),
        intruder.connect(fixture.server_addr.clone(), b"ruza/v1/http"),
    )
    .await
    .unwrap();
    match connection {
        Err(error) => assert!(
            error.to_string().contains("unauthorized"),
            "unauthorized handshake produced unexpected error: {error}"
        ),
        Ok(connection) => {
            let request=b"POST /v1/threads HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
            if let Ok((mut send, mut recv)) = connection.open_bi().await {
                let _ = send.write_all(request).await;
                let _ = send.shutdown().await;
                let mut response = Vec::new();
                let result = tokio::time::timeout(
                    Duration::from_secs(5),
                    tokio::io::AsyncReadExt::read_to_end(&mut recv, &mut response),
                )
                .await
                .unwrap();
                assert!(
                    result.is_err() || response.is_empty(),
                    "unauthorized public key received Router response"
                );
            }
            let closed = tokio::time::timeout(Duration::from_secs(5), connection.closed())
                .await
                .unwrap();
            assert!(closed.to_string().contains("unauthorized"));
        }
    }
    assert!(
        tokio::time::timeout(
            Duration::from_secs(5),
            fixture
                .client_endpoint
                .connect(fixture.server_addr.clone(), b"wrong/alpn")
        )
        .await
        .unwrap()
        .is_err()
    );
    assert!(runtime.list_threads().await.unwrap().is_empty());
    intruder.close().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn half_close_keeps_response_readable_and_second_quic_stream_serves_http() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("db.sqlite"), Registry::new())
            .await
            .unwrap(),
    );
    let fixture = Fixture::start(runtime, config()).await;
    let connection = fixture
        .client_endpoint
        .connect(fixture.server_addr.clone(), b"ruza/v1/http")
        .await
        .unwrap();
    for path in ["/v1/catalog", "/v1/threads"] {
        let (mut send, mut recv) = connection.open_bi().await.unwrap();
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret\r\nConnection: close\r\n\r\n"
        );
        send.write_all(request.as_bytes()).await.unwrap();
        send.shutdown().await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(5),
            tokio::io::AsyncReadExt::read_to_end(&mut recv, &mut response),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            response.starts_with(b"HTTP/1.1 200"),
            "half-close lost HTTP response: {}",
            String::from_utf8_lossy(&response)
        );
        assert!(response.windows(4).any(|w| w == b"\r\n\r\n"));
    }
    drop(connection);
    fixture.shutdown().await;
}

#[tokio::test]
async fn upgraded_ws_survives_second_stream_and_shutdown_drains_tool_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db.sqlite");
    let entered = Arc::new(tokio::sync::Notify::new());
    let starts = Arc::new(AtomicUsize::new(0));
    let cancels = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let began = entered.clone();
    let executions = starts.clone();
    let canceled = cancels.clone();
    registry
        .register_async_tool::<String, String, _, _>("slow", "1", false, move |context, _| {
            let began = began.clone();
            let executions = executions.clone();
            let canceled = canceled.clone();
            async move {
                executions.fetch_add(1, Ordering::SeqCst);
                began.notify_one();
                context.cancelled().await;
                canceled.fetch_add(1, Ordering::SeqCst);
                Err(ruza::Error::Internal(
                    "outcome unknown after shutdown".into(),
                ))
            }
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "slow",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::wait_input::<String>("ask", "Please enter input"),
                    WorkflowNode::tool("slow", "slow"),
                ],
            ),
        ))
        .unwrap();
    let runtime = Arc::new(Runtime::open(&db, registry.clone()).await.unwrap());
    let fixture = Fixture::start(runtime.clone(), config()).await;
    let connection = fixture
        .client_endpoint
        .connect(fixture.server_addr.clone(), b"ruza/v1/http")
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let stop = tokio_util::sync::CancellationToken::new();
    let bridge = tokio::spawn(iroh_support::bridge_existing_connection(
        listener,
        connection.clone(),
        stop.clone(),
    ));
    let client = client();
    let thread = post(&client, format!("{base}/v1/threads"), json!({})).await;
    let run=post(&client,format!("{base}/v1/runs"),json!({"request_id":"slow","thread_id":thread["id"],"target":{"kind":"workflow","id":"slow"},"input":"initial"})).await;
    let id = ruza::RunId::from(run["id"].as_str().unwrap().to_owned());
    wait_status(&client, &base, &id, "suspended").await;
    let key = ticket(&client, &base, &id).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(ws_url(&base, &id, 0, &key))
        .await
        .unwrap();
    let _ = ws_event(&mut socket).await;
    // Opening another bi stream on the same QUIC connection after an upgrade must not terminate the earlier WebSocket.
    let (mut send, mut recv) = connection.open_bi().await.unwrap();
    send.write_all(b"GET /v1/catalog HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret\r\nConnection: close\r\n\r\n").await.unwrap();
    send.shutdown().await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(5),
        tokio::io::AsyncReadExt::read_to_end(&mut recv, &mut response),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(response.starts_with(b"HTTP/1.1 200"));
    let waits = get(&client, format!("{base}/v1/runs/{id}/waits?status=pending")).await;
    post(&client,format!("{base}/v1/runs/{id}/resume"),json!({"request_id":"resume-slow","ruza_node_instance_id":waits["waits"][0]["node_instance_id"],"resume_data":"ready"})).await;
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if ws_event(&mut socket).await["type"] == "ruza-wait-resumed" {
                break;
            }
        }
    })
    .await
    .unwrap();
    fixture.shutdown().await;
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert_eq!(cancels.load(Ordering::SeqCst), 1);
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(frame) = socket.next().await {
            match frame {
                Ok(frame) if frame.is_close() => break,
                Err(_) => break,
                _ => {}
            }
        }
    })
    .await
    .expect("active WS did not close with shutdown");
    stop.cancel();
    bridge.await.unwrap().unwrap();
    drop(connection);
    drop(client);
    drop(socket);
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let recovered = Runtime::open(&db, registry).await.unwrap();
    assert_eq!(
        recovered.get_run(&id).await.unwrap().status,
        ruza::RunStatus::OutcomeUnknown
    );
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    recovered.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn externally_closed_endpoint_bounds_missing_tcp_body() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db.sqlite");
    let runtime = Arc::new(Runtime::open(&db, Registry::new()).await.unwrap());
    let mut fixture = Fixture::start(runtime.clone(), config()).await;
    let address = fixture.tcp_base.trim_start_matches("http://");
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(b"POST /v1/threads HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret\r\nContent-Type: application/json\r\nContent-Length: 2\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n").await.unwrap();
    let mut interim = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !interim.ends_with(b"\r\n\r\n") {
            let mut byte = [0u8; 1];
            tokio::io::AsyncReadExt::read_exact(&mut socket, &mut byte)
                .await
                .unwrap();
            interim.extend_from_slice(&byte);
        }
    })
    .await
    .unwrap();
    assert!(interim.starts_with(b"HTTP/1.1 100"));
    fixture.server_endpoint.close().await;
    let error = tokio::time::timeout(Duration::from_secs(5), fixture.wait_server())
        .await
        .expect("missing request body must not block shutdown")
        .unwrap_err();
    assert!(error.to_string().contains("iroh"));
    assert!(runtime.list_threads().await.unwrap().is_empty());
    fixture.shutdown().await;
}

#[tokio::test]
async fn externally_closed_endpoint_returns_error_after_draining_tcp_request() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db.sqlite");
    let runtime = Arc::new(Runtime::open(&db, Registry::new()).await.unwrap());
    let mut fixture = Fixture::start(runtime.clone(), config()).await;
    let address = fixture.tcp_base.trim_start_matches("http://");
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(b"POST /v1/threads HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret\r\nContent-Type: application/json\r\nContent-Length: 2\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n").await.unwrap();
    // `100 Continue` proves the Router admitted the request and the extractor started reading the body, so no sleep is needed to guess the window.
    let mut interim = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !interim.ends_with(b"\r\n\r\n") {
            let mut byte = [0u8; 1];
            tokio::io::AsyncReadExt::read_exact(&mut socket, &mut byte)
                .await
                .unwrap();
            interim.extend_from_slice(&byte);
        }
    })
    .await
    .unwrap();
    assert!(interim.starts_with(b"HTTP/1.1 100"));
    fixture.server_endpoint.close().await;
    socket.write_all(b"{}").await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(5),
        tokio::io::AsyncReadExt::read_to_end(&mut socket, &mut response),
    )
    .await
    .unwrap()
    .unwrap();
    let header_end = response
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .expect("full HTTP response headers must be drained on shutdown");
    let headers = std::str::from_utf8(&response[..header_end]).unwrap();
    let status = headers
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let content_length = headers
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .expect("JSON response must include Content-Length")
        .1
        .trim()
        .parse::<usize>()
        .unwrap();
    let body = &response[header_end + 4..];
    assert_eq!(
        body.len(),
        content_length,
        "response body must not be truncated or appended on shutdown"
    );
    let body: Value =
        serde_json::from_slice(body).expect("shutdown response must be valid complete JSON");
    let error = fixture.wait_server().await.unwrap_err();
    assert!(error.to_string().contains("iroh"));
    let threads = runtime.list_threads().await.unwrap();
    // When shutdown cancellation wins nothing is committed; if the request already completed, return and persist the same Thread.
    match status {
        503 => {
            assert_eq!(body["error"]["code"], "shutting_down");
            assert!(
                threads.is_empty(),
                "cancelled request must not create Thread"
            );
        }
        200 | 201 => {
            assert_eq!(
                threads.len(),
                1,
                "successful response must commit one and only one Thread"
            );
            assert_eq!(body["id"], threads[0].id);
        }
        _ => panic!("shutdown returned unexpected status {status}: {body}"),
    }
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
    fixture.shutdown().await;
    drop(socket);
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    // After the server ends and releases every holder, a new Runtime must be able to acquire the database lock again.
    let recovered = Runtime::open(&db, Registry::new()).await.unwrap();
    assert_eq!(recovered.list_threads().await.unwrap().len(), threads.len());
    assert!(recovered.list_runs(None).await.unwrap().is_empty());
    recovered.shutdown(Duration::from_secs(2)).await.unwrap();
}
