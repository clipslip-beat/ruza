#[allow(dead_code)]
#[path = "../../ruza/tests/support/guardrail_fixture.rs"]
mod fixture;

use futures_util::StreamExt;
use ruza::{
    AgentDefinition, DefinitionKind, DefinitionRef, Registry, Runtime, Workflow, WorkflowNode,
};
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

#[tokio::test]
async fn background_result_and_websocket_reconnect_share_persisted_runs() {
    let launch = fixture::sse(
        "",
        Some(("launch-call", json!({"input":{"secret":"private-input"}}))),
        false,
    )
    .replace("\"name\":\"effect\"", "\"name\":\"launch\"");
    let model = fixture::ModelFixture::start(vec![
        launch,
        fixture::sse("queued", None, false),
        fixture::sse("delivered", None, false),
    ])
    .await;
    let effects = Arc::new(AtomicUsize::new(0));
    let count = effects.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("work", "1", false, move |_, input| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "work",
            "1",
            WorkflowNode::tool("work", "work"),
        ))
        .unwrap();
    registry
        .register_background_workflow(
            "launch",
            "1",
            DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "work".into(),
                version: "1".into(),
            },
        )
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("parent", "1", fixture::model(&model.base)).with_tools(["launch"]),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("test.db"), registry)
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
    let base = format!("http://{address}");
    let client = reqwest::Client::new();
    let thread: Value = client
        .post(format!("{base}/v1/threads"))
        .bearer_auth("secret")
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let response = client.post(format!("{base}/v1/runs")).bearer_auth("secret").json(&json!({"request_id":"initial", "thread_id":thread["id"], "target":{"kind":"agent", "id":"parent"}, "input":"start"})).send().await.unwrap();
    assert_eq!(response.status(), 202);
    let parent: Value = response.json().await.unwrap();
    let parent_id = parent["id"].as_str().unwrap();
    let task = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let tasks: Value = client
                .get(format!("{base}/v1/runs/{parent_id}/background-tasks"))
                .bearer_auth("secret")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let tasks = tasks["tasks"].as_array().unwrap();
            if tasks.len() == 1 && tasks[0]["continuation_status"] == "success" {
                break tasks[0].clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("background continuation did not complete");
    let task_id = task["task"]["id"].as_str().unwrap();
    let continuation = task["continuation_run_id"].as_str().unwrap();
    assert_ne!(parent_id, continuation);
    assert!(task["task"]["spec"].get("input").is_none());
    let direct: Value = client
        .get(format!("{base}/v1/background-tasks/{task_id}"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(direct, task);
    let run: Value = client
        .get(format!("{base}/v1/runs/{continuation}"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(run["output"], "delivered");
    let events: Value = client
        .get(format!("{base}/v1/runs/{continuation}/events?after=0"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let expected = events["events"].as_array().unwrap();
    assert!(expected.len() > 1);
    let mut observed = Vec::new();
    let mut cursor = 0;
    for first in [true, false] {
        let ticket: Value = client
            .post(format!("{base}/v1/ws-tickets"))
            .bearer_auth("secret")
            .json(&json!({"run_id":continuation}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let url = format!(
            "ws://{address}/v1/runs/{continuation}/events/ws?after={cursor}&ticket={}",
            ticket["ticket"].as_str().unwrap()
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        while observed.len() < expected.len() {
            let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            let event: Value = serde_json::from_str(&frame).unwrap();
            cursor = event["seq"].as_u64().unwrap();
            observed.push(event);
            if first {
                break;
            }
        }
        drop(socket);
        assert!(tokio_tungstenite::connect_async(&url).await.is_err());
    }
    assert_eq!(&observed, expected);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(model.requests.lock().unwrap().len(), 3);
    let tasks: Value = client
        .get(format!("{base}/v1/runs/{parent_id}/background-tasks"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tasks["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(tasks["tasks"][0]["continuation_run_id"], continuation);
    server.abort();
}
