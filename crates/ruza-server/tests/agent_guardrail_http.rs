//! Isolation of the real public HTTP/WS surface; the local model fixture does not pose as a real vendor.
#[path = "../../ruza/tests/support/guardrail_fixture.rs"]
mod fixture;

use fixture::*;
use futures_util::StreamExt;
use ruza::{
    AgentDefinition, Registry, Runtime,
    processors::{OutputStepDecision, ProcessorRef},
};
use ruza_server::ServerConfig;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct EffectInput {
    text: String,
}

async fn get(client: &reqwest::Client, base: &str, path: &str) -> Value {
    let response = client.get(format!("{base}{path}")).send().await.unwrap();
    assert!(response.status().is_success());
    response.json().await.unwrap()
}

async fn status(client: &reqwest::Client, base: &str, id: &str, expected: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = get(client, base, &format!("/v1/runs/{id}")).await;
            if run["status"] == expected {
                return run;
            }
            assert_ne!(run["status"], "failed", "run failed: {run}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn rejected_candidates_never_reach_http_trace_messages_or_live_and_replayed_websocket() {
    let model_fixture = ModelFixture::start(vec![
        sse(
            REJECTED_TEXT,
            Some(("rejected-call", json!({"text":REJECTED_ARGUMENT}))),
            true,
        ),
        sse(
            "safe candidate",
            Some(("safe-call", json!({"text":"safe input"}))),
            false,
        ),
        sse("safe final", None, false),
    ])
    .await;
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let counter = effects.clone();
    registry
        .register_tool::<EffectInput, String, _>("effect", "1", true, move |_, input| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(input.text)
        })
        .unwrap();
    let (guard_entered, guard_release) = (entered.clone(), release.clone());
    registry
        .processors_mut()
        .register_output_step("review", "1", json!({}), move |_, response, _| {
            let (entered, release) = (guard_entered.clone(), guard_release.clone());
            async move {
                if response.text.contains(REJECTED_TEXT) {
                    entered.add_permits(1);
                    release.acquire().await.unwrap().forget();
                    Ok(OutputStepDecision::Retry {
                        feedback: FEEDBACK.into(),
                    })
                } else {
                    Ok(OutputStepDecision::Accept)
                }
            }
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("guarded", "1", model(&model_fixture.base))
                .with_tools(["effect"])
                .with_max_steps(4)
                .with_max_processor_retries(1)
                .with_output_processors(vec![ProcessorRef::new("review", "1", json!({}))]),
        )
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(directory.path().join("db.sqlite"), registry)
            .await
            .unwrap(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let base = format!("http://{address}");
    let shutdown = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        runtime,
        ServerConfig::default(),
        shutdown.clone().cancelled_owned(),
    ));
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let thread: Value = client
        .post(format!("{base}/v1/threads"))
        .json(&json!({"title":"guardrail wire"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let run: Value = client.post(format!("{base}/v1/runs")).json(&json!({"request_id":"guardrail-http","thread_id":thread["id"],"target":{"kind":"agent","id":"guarded"},"input":"explicit input"})).send().await.unwrap().json().await.unwrap();
    let id = run["id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(10), entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    for path in [
        format!("/v1/runs/{id}"),
        format!("/v1/runs/{id}/trace"),
        format!("/v1/runs/{id}/events?after=0&limit=200"),
        format!("/v1/threads/{}/messages", thread["id"].as_str().unwrap()),
    ] {
        assert_no_rejected(&get(&client, &base, &path).await);
    }
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{address}/v1/runs/{id}/events/ws?after=0"))
            .await
            .unwrap();
    release.add_permits(1);
    let pending = status(&client, &base, id, "suspended").await;
    assert_eq!(pending["pending_approvals"].as_array().unwrap().len(), 1);
    assert_eq!(
        pending["pending_approvals"][0]["input"],
        json!({"text":"safe input"})
    );
    let call_id = pending["pending_approvals"][0]["call_id"].as_str().unwrap();
    let response = client
        .post(format!("{base}/v1/runs/{id}/tool-calls/{call_id}/approve"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let finished = status(&client, &base, id, "success").await;
    let last = finished["last_seq"].as_u64().unwrap();
    let mut live = Vec::new();
    while live
        .last()
        .is_none_or(|event: &Value| event["seq"].as_u64().unwrap() < last)
    {
        let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if message.is_text() {
            live.push(serde_json::from_str::<Value>(message.to_text().unwrap()).unwrap());
        }
    }
    socket.close(None).await.unwrap();
    assert_no_rejected(&live);
    let cursor = live.first().unwrap()["seq"].as_u64().unwrap();
    assert!(cursor > 0);
    let replay = get(
        &client,
        &base,
        &format!("/v1/runs/{id}/events?after={cursor}&limit=200"),
    )
    .await;
    let (mut socket, _) = tokio_tungstenite::connect_async(format!(
        "ws://{address}/v1/runs/{id}/events/ws?after={cursor}"
    ))
    .await
    .unwrap();
    let mut recovered = Vec::new();
    while recovered
        .last()
        .is_none_or(|event: &Value| event["seq"].as_u64().unwrap() < last)
    {
        let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if message.is_text() {
            recovered.push(serde_json::from_str::<Value>(message.to_text().unwrap()).unwrap());
        }
    }
    socket.close(None).await.unwrap();
    assert_eq!(recovered, replay["events"].as_array().unwrap().clone());
    assert_no_rejected(&recovered);
    for path in [
        format!("/v1/runs/{id}/trace"),
        format!("/v1/threads/{}/messages", thread["id"].as_str().unwrap()),
    ] {
        assert_no_rejected(&get(&client, &base, &path).await);
    }
    let requests = model_fixture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[1].to_string().matches(FEEDBACK).count(), 1);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    shutdown.cancel();
    server.await.unwrap().unwrap();
}
