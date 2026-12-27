#![cfg(feature = "iroh")]

use futures_util::StreamExt;
use reqwest::{Client, Response};
use ruza::{Registry, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use ruza_server::ServerConfig;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::{Error as WsError, client::IntoClientRequest};

#[path = "common/iroh_support.rs"]
mod iroh_support;

const TOKEN: &str = "guard-test-token";
const ORIGIN: &str = "http://client.example";

async fn assert_error(response: Response, status: u16, code: &str) -> Value {
    assert_eq!(response.status(), status);
    assert!(
        response.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("application/json")
    );
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], code);
    assert!(body["error"]["message"].is_string());
    body
}

async fn runtime(dir: &tempfile::TempDir) -> Arc<Runtime> {
    Arc::new(
        Runtime::open(dir.path().join("guards.db"), Registry::new())
            .await
            .unwrap(),
    )
}

#[tokio::test]
async fn bearer_host_origin_and_static_guards_match_tcp() {
    let dir = tempfile::tempdir().unwrap();
    let assets = dir.path().join("assets");
    std::fs::create_dir_all(assets.join("v1")).unwrap();
    std::fs::write(assets.join("index.html"), "首页内容").unwrap();
    std::fs::write(assets.join("v1/file"), "受保护静态资源").unwrap();
    let fixture = iroh_support::Fixture::start(
        runtime(&dir).await,
        ServerConfig {
            token: Some(TOKEN.into()),
            allowed_origin: Some(ORIGIN.into()),
            assets: Some(assets),
            ..Default::default()
        },
    )
    .await;
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    for base in [&fixture.tcp_base, &fixture.iroh_base] {
        for path in ["/v1/catalog", "/", "/v1/file"] {
            for authorization in [None, Some("Bearer wrong"), Some("bearer guard-test-token")] {
                let mut request = client.get(format!("{base}{path}"));
                if let Some(value) = authorization {
                    request = request.header("Authorization", value);
                }
                assert_error(request.send().await.unwrap(), 401, "unauthorized").await;
            }
            assert_error(
                client
                    .get(format!("{base}{path}"))
                    .bearer_auth(TOKEN)
                    .header("Origin", "https://attacker.example")
                    .send()
                    .await
                    .unwrap(),
                403,
                "forbidden",
            )
            .await;
            // With a configured token, Host is not limited to loopback; Origin must still match Host or be explicitly allowlisted.
            for origin in [None, Some("http://remote.example"), Some(ORIGIN)] {
                let mut request = client
                    .get(format!("{base}{path}"))
                    .bearer_auth(TOKEN)
                    .header("Host", "remote.example");
                if let Some(origin) = origin {
                    request = request.header("Origin", origin);
                }
                let response = request.send().await.unwrap();
                assert_eq!(response.status(), 200);
                if path == "/" {
                    assert_eq!(response.text().await.unwrap(), "首页内容");
                } else if path == "/v1/file" {
                    assert_eq!(response.text().await.unwrap(), "受保护静态资源");
                } else {
                    let catalog: Value = response.json().await.unwrap();
                    assert!(catalog["tools"].is_array());
                }
            }
            assert_error(
                client
                    .get(format!("{base}{path}"))
                    .bearer_auth(TOKEN)
                    .header("Host", "remote.example")
                    .header("Origin", "http://different.example")
                    .send()
                    .await
                    .unwrap(),
                403,
                "forbidden",
            )
            .await;
        }
        let missing = client
            .get(format!("{base}/missing.txt"))
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(missing.status(), 404);
        assert!(
            !missing
                .headers()
                .get("content-type")
                .is_some_and(|value| { value.as_bytes().starts_with(b"application/json") })
        );
    }
    fixture.shutdown().await;
}

#[tokio::test]
async fn framework_error_codes_cors_and_allow_match_tcp() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = iroh_support::Fixture::start(
        runtime(&dir).await,
        ServerConfig {
            token: Some(TOKEN.into()),
            allowed_origin: Some(ORIGIN.into()),
            ..Default::default()
        },
    )
    .await;
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let mut results = Vec::new();
    for base in [&fixture.tcp_base, &fixture.iroh_base] {
        let mut observed = Vec::new();
        for (method, path, content_type, body, status, code) in [
            ("GET", "/v1/missing", None, String::new(), 404, "not_found"),
            (
                "POST",
                "/v1/catalog",
                None,
                String::new(),
                405,
                "method_not_allowed",
            ),
            (
                "POST",
                "/v1/threads",
                Some("application/json"),
                "x".repeat(2 * 1024 * 1024 + 1),
                413,
                "payload_too_large",
            ),
            (
                "POST",
                "/v1/threads",
                Some("application/json"),
                "{".into(),
                422,
                "invalid",
            ),
            (
                "POST",
                "/v1/threads",
                Some("text/plain"),
                "{}".into(),
                422,
                "invalid",
            ),
            (
                "GET",
                "/v1/runs/missing",
                None,
                String::new(),
                404,
                "not_found",
            ),
        ] {
            let mut request = client
                .request(method.parse().unwrap(), format!("{base}{path}"))
                .bearer_auth(TOKEN)
                .header("Origin", ORIGIN)
                .body(body);
            if let Some(content_type) = content_type {
                request = request.header("Content-Type", content_type);
            }
            let response = request.send().await.unwrap();
            assert_eq!(response.headers()["access-control-allow-origin"], ORIGIN);
            if status == 405 {
                assert!(
                    response.headers()["allow"]
                        .to_str()
                        .unwrap()
                        .contains("GET")
                );
            }
            assert!(response.headers().get("content-encoding").is_none());
            observed.push(assert_error(response, status, code).await);
        }
        results.push(observed);
    }
    assert_eq!(results[0], results[1]);
    fixture.shutdown().await;
}

async fn assert_ws_unauthorized(url: &str) {
    match tokio::time::timeout(
        Duration::from_secs(10),
        tokio_tungstenite::connect_async(url),
    )
    .await
    .expect("WebSocket auth handshake timed out")
    {
        Err(WsError::Http(response)) => {
            assert_eq!(response.status(), 401);
            let body: Value = serde_json::from_slice(response.body().as_ref().unwrap()).unwrap();
            assert_eq!(body["error"]["code"], "unauthorized");
        }
        Err(error) => panic!("handshake did not return expected auth response: {error}"),
        Ok((mut socket, _)) => {
            let _ = socket.close(None).await;
            panic!("invalid ticket must not upgrade to WebSocket");
        }
    }
}

// Collect raw response headers only when the standard handshake check fails; this never replaces protocol validation.
async fn raw_upgrade_headers(url: &str) -> String {
    tokio::time::timeout(Duration::from_secs(5), async {
        let request = url.into_client_request().unwrap();
        assert_eq!(request.headers()["connection"], "Upgrade");
        assert_eq!(request.headers()["upgrade"], "websocket");
        let host = request.uri().host().unwrap();
        let port = request.uri().port_u16().unwrap();
        let mut socket = tokio::net::TcpStream::connect((host, port)).await.unwrap();
        let mut wire = format!(
            "GET {} HTTP/1.1\r\n",
            request.uri().path_and_query().unwrap()
        );
        for (name, value) in request.headers() {
            wire.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
        }
        wire.push_str("\r\n");
        socket.write_all(wire.as_bytes()).await.unwrap();
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") && headers.len() < 16 * 1024 {
            let mut byte = [0];
            if socket.read(&mut byte).await.unwrap() == 0 {
                break;
            }
            headers.push(byte[0]);
        }
        String::from_utf8_lossy(&headers).into_owned()
    })
    .await
    .expect("diagnostic response header read timed out")
}

async fn ticket(client: &Client, base: &str, run_id: &str) -> String {
    let response = client
        .post(format!("{base}/v1/ws-tickets"))
        .bearer_auth(TOKEN)
        .json(&json!({"run_id":run_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let ticket: Value = response.json().await.unwrap();
    assert!(ticket["expires_at"].is_string());
    ticket["ticket"].as_str().unwrap().into()
}

#[tokio::test]
async fn websocket_tickets_are_required_bound_to_run_and_single_use() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow::new("echo", "1", WorkflowNode::map("echo", "")))
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("tickets.db"), registry)
            .await
            .unwrap(),
    );
    let mut ids = Vec::new();
    for index in 0..2 {
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                format!("ticket-request-{index}"),
                thread.id,
                Target::new(TargetKind::Workflow, "echo"),
                json!({"text":"票据测试"}),
            ))
            .await
            .unwrap();
        ids.push(run.id);
    }
    let fixture = iroh_support::Fixture::start(
        runtime.clone(),
        ServerConfig {
            token: Some(TOKEN.into()),
            ..Default::default()
        },
    )
    .await;
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    for base in [&fixture.tcp_base, &fixture.iroh_base] {
        let ws_base = base.replacen("http://", "ws://", 1);
        let path = format!("{ws_base}/v1/runs/{}/events/ws", ids[0]);
        assert_ws_unauthorized(&path).await;
        assert_ws_unauthorized(&format!("{path}?ticket=unknown-ticket")).await;
        assert_error(
            client
                .post(format!("{base}/v1/ws-tickets"))
                .json(&json!({"run_id":ids[0]}))
                .send()
                .await
                .unwrap(),
            401,
            "unauthorized",
        )
        .await;
        let wrong_run = ticket(&client, base, &ids[0]).await;
        assert_ws_unauthorized(&format!(
            "{ws_base}/v1/runs/{}/events/ws?ticket={wrong_run}",
            ids[1]
        ))
        .await;
        assert_ws_unauthorized(&format!("{path}?ticket={wrong_run}")).await;
        let valid = ticket(&client, base, &ids[0]).await;
        let url = format!("{path}?after=0&ticket={valid}");
        let handshake = tokio::time::timeout(
            Duration::from_secs(10),
            tokio_tungstenite::connect_async(&url),
        )
        .await
        .expect("valid ticket handshake timed out");
        let (mut socket, response) = match handshake {
            Ok(connection) => connection,
            Err(error) => {
                let diagnostic_ticket = ticket(&client, base, &ids[0]).await;
                let headers =
                    raw_upgrade_headers(&format!("{path}?ticket={diagnostic_ticket}")).await;
                panic!(
                    "standard WebSocket handshake failed for transport {base}: {error:?}; raw response headers:\n{headers}"
                );
            }
        };
        assert_eq!(response.status(), 101);
        let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        let event: Value = serde_json::from_str(&frame).unwrap();
        let page = runtime.events(&ids[0], 0, 1).await.unwrap();
        assert_eq!(event, serde_json::to_value(&page.events[0]).unwrap());
        assert_ws_unauthorized(&url).await;
        socket.close(None).await.unwrap();
    }
    fixture.shutdown().await;
}
