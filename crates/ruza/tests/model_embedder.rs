//! Embedding through an OpenAI-compatible endpoint: request sizes, order, and what a failure says.

use axum::{Json, Router, extract::State, http::StatusCode, routing::post};
use ruza::{
    Error,
    retrieval::{Embedder, ModelEmbedder},
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

type Requests = Arc<Mutex<Vec<Vec<String>>>>;

/// Answers with the length of each text, or with `status` and a body that must stay private.
async fn embeddings(
    State((requests, status)): State<(Requests, StatusCode)>,
    Json(request): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if status != StatusCode::OK {
        return (
            status,
            Json(json!({"error": {"message": "private detail"}})),
        );
    }
    let texts: Vec<String> = serde_json::from_value(request["input"].clone()).unwrap();
    let data: Vec<Value> = texts
        .iter()
        .enumerate()
        .map(|(index, text)| {
            json!({"object": "embedding", "index": index, "embedding": [text.len() as f64, 1.0]})
        })
        .collect();
    requests.lock().unwrap().push(texts);
    let body = json!({
        "object": "list", "model": "fixture", "data": data,
        "usage": {"prompt_tokens": 1, "total_tokens": 1},
    });
    (StatusCode::OK, Json(body))
}

async fn embedder(status: StatusCode) -> (ModelEmbedder, Requests) {
    let requests = Requests::default();
    let router = Router::new()
        .route("/v1/embeddings", post(embeddings))
        .layer(axum::extract::DefaultBodyLimit::disable())
        .with_state((requests.clone(), status));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let embedder = ModelEmbedder::openai_compatible(
        "fixture/embedding",
        Some(&base),
        "fixture-key",
        "fixture",
        Some(2),
    )
    .unwrap();
    (embedder, requests)
}

#[tokio::test]
async fn long_texts_are_spread_over_requests_and_come_back_in_order() {
    let (embedder, requests) = embedder(StatusCode::OK).await;
    const KIB: usize = 1024;
    // 16 texts of 16 KiB fill a request; the one of 300 KiB is alone; then 64 short ones at most.
    let mut lengths = vec![16 * KIB; 17];
    lengths.push(300 * KIB);
    lengths.extend(1..=65);
    let texts: Vec<String> = lengths.iter().map(|length| "a".repeat(*length)).collect();
    let vectors = embedder.embed_batch(&texts).await.unwrap();
    let returned: Vec<usize> = vectors.iter().map(|vector| vector[0] as usize).collect();
    assert_eq!(returned, lengths);
    let sizes: Vec<usize> = requests.lock().unwrap().iter().map(Vec::len).collect();
    assert_eq!(sizes, [16, 1, 1, 64, 1]);
    assert!(embedder.embed_batch(&[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_failure_names_its_cause_and_repeats_nothing_from_the_provider() {
    for (status, code) in [
        (StatusCode::UNAUTHORIZED, "provider_auth"),
        (StatusCode::PAYMENT_REQUIRED, "provider_quota"),
        (StatusCode::BAD_REQUEST, "provider_error"),
    ] {
        let (embedder, _) = embedder(status).await;
        let single = embedder.embed("text").await.unwrap_err();
        let batch = embedder.embed_batch(&["text".into()]).await.unwrap_err();
        for error in [single, batch] {
            assert!(matches!(error, Error::Provider { .. }), "{error:?}");
            assert_eq!(error.code().as_str(), code);
            let message = error.to_string();
            assert!(message.starts_with("embedding"), "{message}");
            assert!(!message.contains("private"), "{message}");
        }
    }
}
