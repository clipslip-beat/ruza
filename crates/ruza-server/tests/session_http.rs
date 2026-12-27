use ruza::{Registry, Runtime};
use ruza_server::{ServerConfig, serve_with_shutdown};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn session_updates_filter_and_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("sessions.db");
    let client = reqwest::Client::new();
    let runtime = Arc::new(Runtime::open(&db, Registry::new()).await.unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve_with_shutdown(
        listener,
        runtime,
        ServerConfig::default(),
        stop.clone().cancelled_owned(),
    ));
    let thread: Value = client
        .post(format!("{base}/threads"))
        .json(&json!({"title":"原名"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = thread["id"].as_str().unwrap();
    let updated: Value = client
        .put(format!("{base}/threads/{id}"))
        .json(&json!({"title":"新名字","archived":true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(updated["title"], "新名字");
    assert_eq!(updated["archived"], true);
    let active: Value = client
        .get(format!("{base}/threads"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(active["threads"].as_array().unwrap().is_empty());
    for filter in ["true", "all"] {
        let listed: Value = client
            .get(format!("{base}/threads?archived={filter}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(listed["threads"][0]["id"], id);
    }
    assert_eq!(
        client
            .put(format!("{base}/threads/{id}"))
            .json(&json!({"title":"  "}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    assert_eq!(
        client
            .put(format!("{base}/threads/missing"))
            .json(&json!({"archived":false}))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        client
            .get(format!("{base}/threads?archived=invalid"))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    assert_eq!(
        client
            .get(format!("{base}/threads/{id}/working-memory"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        client
            .put(format!("{base}/threads/{id}"))
            .header("origin", "https://evil.example")
            .json(&json!({"archived":false}))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    stop.cancel();
    server.await.unwrap().unwrap();

    let runtime = Arc::new(Runtime::open(&db, Registry::new()).await.unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve_with_shutdown(
        listener,
        runtime,
        ServerConfig::default(),
        stop.clone().cancelled_owned(),
    ));
    let listed: Value = client
        .get(format!("{base}/threads?archived=true"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["threads"][0]["title"], "新名字");
    let restored: Value = client
        .put(format!("{base}/threads/{id}"))
        .json(&json!({"archived":false}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(restored["archived"], false);
    stop.cancel();
    server.await.unwrap().unwrap();
}
