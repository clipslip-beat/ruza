use ruza::{Registry, Runtime};
use ruza_server::{ServerConfig, providers::ProviderStore, serve_with_shutdown};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn provider_configuration_is_private_and_restored() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("provider.db");
    let path = ProviderStore::default_path(&db);
    let mut store = ProviderStore::open(&path).unwrap();
    let mut registry = Registry::new();
    store.register(&mut registry).unwrap();
    let runtime = Arc::new(Runtime::open(&db, registry).await.unwrap());
    store.activate_all(&runtime).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve_with_shutdown(
        listener,
        runtime,
        ServerConfig {
            token: Some("workspace-token".into()),
            providers: Some(Arc::new(tokio::sync::Mutex::new(store))),
            ..Default::default()
        },
        stop.clone().cancelled_owned(),
    ));
    let client = reqwest::Client::new();
    let endpoint = format!("{base}/providers/openai");
    let request = json!({"model_id":"explicit-model", "api_key":"private-sentinel"});
    assert_eq!(
        client
            .put(&endpoint)
            .json(&request)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        client
            .put(&endpoint)
            .bearer_auth("workspace-token")
            .header("origin", "https://evil.example")
            .json(&request)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let response = client
        .put(&endpoint)
        .bearer_auth("workspace-token")
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = response.text().await.unwrap();
    assert!(!body.contains("private-sentinel"));
    let saved: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(saved["active"], true);
    assert_eq!(saved["restart_required"], false);
    let response = client
        .put(&endpoint)
        .bearer_auth("workspace-token")
        .json(&json!({"model_id":"explicit-model", "private-sentinel":true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    assert!(!response.text().await.unwrap().contains("private-sentinel"));
    let response = client
        .get(format!("{base}/providers"))
        .bearer_auth("workspace-token")
        .send()
        .await
        .unwrap();
    let body = response.text().await.unwrap();
    assert!(!body.contains("private-sentinel"));
    let status: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(status["can_configure"], true);
    stop.cancel();
    server.await.unwrap().unwrap();

    let mut store = ProviderStore::open(&path).unwrap();
    let mut registry = Registry::new();
    store.register(&mut registry).unwrap();
    let runtime = Runtime::open(&db, registry).await.unwrap();
    store.activate_all(&runtime).await.unwrap();
    let status = store.status(&runtime).await.unwrap();
    assert!(
        status
            .iter()
            .any(|item| item.provider == ruza_server::providers::ProviderId::Openai && item.active)
    );
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
}
