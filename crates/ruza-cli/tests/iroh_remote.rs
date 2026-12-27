#![cfg(all(feature = "iroh", unix))]
//! Local acceptance of a real QUIC byte proxy; it does not replace cross-device or NAT acceptance.

#[path = "common/iroh_support.rs"]
mod iroh_support;
#[allow(dead_code)]
#[path = "../src/remote.rs"]
mod remote;

use futures_util::{SinkExt, StreamExt};
use iroh_support::Fixture;
use ruza::{Registry, Runtime, Workflow, WorkflowNode};
use ruza_server::ServerConfig;
use serde_json::{Value, json};
use std::{process::Command, sync::Arc, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

#[test]
fn identity_cli_reuses_private_key_and_creates_no_database() {
    let dir = tempfile::tempdir().unwrap();
    let key = dir.path().join("client.key");
    let first = Command::new(env!("CARGO_BIN_EXE_ruza"))
        .args(["iroh-id", "--key"])
        .arg(&key)
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert!(first.stderr.is_empty());
    let public: iroh::EndpointId = std::str::from_utf8(&first.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(first.stdout, format!("{public}\n").as_bytes());
    let stored = std::fs::read(&key).unwrap();
    let second = Command::new(env!("CARGO_BIN_EXE_ruza"))
        .args(["iroh-id", "--key"])
        .arg(&key)
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(second.status.success());
    assert_eq!(first.stdout, second.stdout);
    assert!(
        stored == std::fs::read(&key).unwrap(),
        "identity key must not be overwritten"
    );
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn remote_cli_rejects_nonloopback_and_missing_arguments_before_creating_files() {
    let dir = tempfile::tempdir().unwrap();
    let id = iroh::SecretKey::generate().public().to_string();
    for args in [
        vec![
            "remote",
            "--endpoint",
            &id,
            "--key",
            "new.key",
            "--bind",
            "0.0.0.0:0",
        ],
        vec![
            "remote",
            "--endpoint",
            &id,
            "--key",
            "new.key",
            "--bind",
            "[::]:0",
        ],
        vec![
            "remote",
            "--endpoint",
            "",
            "--key",
            "new.key",
            "--bind",
            "127.0.0.1:0",
        ],
        vec!["remote", "--endpoint", &id, "--bind", "127.0.0.1:0"],
        vec![
            "remote",
            "--endpoint",
            &id,
            "--key",
            "",
            "--bind",
            "127.0.0.1:0",
        ],
        vec!["remote", "--endpoint", &id, "--key", "new.key"],
        vec!["iroh-id", "--key", ""],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_ruza"))
            .args(&args)
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(
            !output.status.success(),
            "arguments must be rejected: {args:?}"
        );
        assert!(output.stdout.is_empty());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn remote_bytes_preserve_http_auth_tickets_websocket_and_half_close() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry.register_workflow(Workflow::new(
            "wait", "1", WorkflowNode::wait_input::<String>("ask", "input"),
        )).unwrap();
        let runtime = Arc::new(Runtime::open(dir.path().join("db.sqlite"), registry).await.unwrap());
        let fixture = Fixture::start(runtime.clone(), ServerConfig {
            token: Some("remote-secret".into()),
            ..Default::default()
        }).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let base = format!("http://{address}");
        let stop = CancellationToken::new();
        let proxy = tokio::spawn(remote::serve(
            listener, fixture.client_endpoint.clone(), fixture.server_addr.clone(), stop.clone().cancelled_owned(),
        ));
        let client = reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(5)).build().unwrap();
        // The proxy adds no Bearer token; missing or wrong credentials are still rejected by the original Router.
        for token in [None, Some("wrong")] {
            let mut request = client.get(format!("{base}/v1/catalog"));
            if let Some(token) = token { request = request.bearer_auth(token); }
            assert_eq!(request.send().await.unwrap().status(), 401);
        }
        let thread: Value = client.post(format!("{base}/v1/threads")).bearer_auth("remote-secret")
            .json(&json!({"title":"中文原始字节 🦀"})).send().await.unwrap().json().await.unwrap();
        assert_eq!(thread["title"], "中文原始字节 🦀");
        let run: Value = client.post(format!("{base}/v1/runs")).bearer_auth("remote-secret")
            .json(&json!({"request_id":"remote-ws","thread_id":thread["id"],"target":{"kind":"workflow","id":"wait"},"input":"初始"}))
            .send().await.unwrap().json().await.unwrap();
        let id = run["id"].as_str().unwrap();
        let ticket: Value = client.post(format!("{}/v1/ws-tickets", fixture.tcp_base)).bearer_auth("remote-secret")
            .json(&json!({"run_id":id})).send().await.unwrap().json().await.unwrap();
        let ticket = ticket["ticket"].as_str().unwrap();
        let ws_url = format!("ws://{address}/v1/runs/{id}/events/ws?after=0&ticket={ticket}");
        let (mut socket, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
        let event = loop {
            let frame = socket.next().await.unwrap().unwrap();
            if frame.is_text() { break serde_json::from_str::<Value>(frame.to_text().unwrap()).unwrap(); }
        };
        assert_eq!(event["seq"], 1);
        assert!(tokio_tungstenite::connect_async(&ws_url).await.is_err(), "ticket must not be duplicated or reused by proxy");
        assert_eq!(client.get(format!("{base}/v1/catalog")).bearer_auth("remote-secret").send().await.unwrap().status(), 200);
        let ping = vec![0, 255, 42, 128];
        socket.send(Message::Ping(ping.clone().into())).await.unwrap();
        loop {
            if let Message::Pong(value) = socket.next().await.unwrap().unwrap() {
                assert_eq!(value.as_ref(), ping);
                break;
            }
        }
        // After a TCP half-close the full HTTP response must still arrive, and Authorization must arrive unchanged.
        let mut raw = tokio::net::TcpStream::connect(address).await.unwrap();
        raw.write_all(b"GET /v1/catalog HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer remote-secret\r\nConnection: close\r\n\r\n").await.unwrap();
        raw.shutdown().await.unwrap();
        let mut bytes = Vec::new();
        raw.read_to_end(&mut bytes).await.unwrap();
        assert!(bytes.starts_with(b"HTTP/1.1 200"));
        let split = bytes.windows(4).position(|part| part == b"\r\n\r\n").unwrap();
        let headers = std::str::from_utf8(&bytes[..split]).unwrap();
        let length: usize = headers.lines().filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length")).unwrap().1.trim().parse().unwrap();
        assert_eq!(bytes.len() - split - 4, length);
        serde_json::from_slice::<Value>(&bytes[split + 4..]).unwrap();
        drop(raw);
        drop(client);
        // Keep a WebSocket active: shutdown must drain within a bound instead of hanging because normal connections have no lifetime.
        stop.cancel();
        tokio::time::timeout(Duration::from_secs(9), proxy)
            .await
            .expect("active WS caused proxy shutdown timeout")
            .unwrap()
            .unwrap();
        loop {
            match socket.next().await {
                None | Some(Err(_)) => break,
                Some(Ok(frame)) if frame.is_close() => break,
                _ => {},
            }
        }
        drop(socket);
        assert!(tokio::net::TcpStream::connect(address).await.is_err());
        fixture.shutdown().await;
        assert_eq!(runtime.list_threads().await.unwrap().len(), 1);
        assert_eq!(runtime.list_runs(None).await.unwrap().len(), 1);
    }).await.expect("local real remote HTTP/WS acceptance test timed out");
}
