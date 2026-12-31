use futures_util::StreamExt;
use ruza::{Registry, Runtime, Workflow, WorkflowNode};
use ruza_server::ServerConfig;
#[cfg(feature = "otel")]
use ruza_server::serve;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;

pub struct ContractServer {
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
    stop: tokio_util::sync::CancellationToken,
}
impl ContractServer {
    pub fn new(
        task: tokio::task::JoinHandle<std::io::Result<()>>,
        stop: tokio_util::sync::CancellationToken,
    ) -> Self {
        Self {
            task: Some(task),
            stop,
        }
    }
    pub async fn shutdown(mut self) {
        self.stop.cancel();
        tokio::time::timeout(Duration::from_secs(15), self.task.take().unwrap())
            .await
            .expect("protocol fixture shutdown timed out")
            .unwrap()
            .unwrap();
    }
}
impl Drop for ContractServer {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

pub async fn commands_and_websocket_contract<F>(start: F)
where
    F: FnOnce(TcpListener, Arc<Runtime>, ServerConfig) -> ContractServer,
{
    let dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let counter = calls.clone();
    registry
        .register_tool::<String, String, _>("confirm", "1", true, move |_, input| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "test".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "root".into(),
                steps: vec![WorkflowNode::Tool {
                    id: "one".into(),
                    tool_id: "confirm".into(),
                    retry: Default::default(),
                }],
            },
        })
        .unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("test.db"), registry)
            .await
            .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = start(
        listener,
        runtime.clone(),
        ServerConfig {
            token: Some("secret".into()),
            ..Default::default()
        },
    );
    let base = format!("http://{address}");
    let client = reqwest::Client::new();
    assert_eq!(
        client
            .get(format!("{base}/v1/catalog"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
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
    let request = json!({"request_id":"request-1", "thread_id":thread["id"], "target":{"kind":"workflow", "id":"test"}, "input":"hello"});
    let first = client
        .post(format!("{base}/v1/runs"))
        .bearer_auth("secret")
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 202);
    let run: Value = first.json().await.unwrap();
    let id = &ruza::RunId::from(run["id"].as_str().unwrap());
    let again: Value = client
        .post(format!("{base}/v1/runs"))
        .bearer_auth("secret")
        .json(&request)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(again["id"], id);
    let approval = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run: Value = client
                .get(format!("{base}/v1/runs/{id}"))
                .bearer_auth("secret")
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
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let conflicting = json!({"request_id":"request-2", "thread_id":thread["id"], "target":{"kind":"workflow", "id":"test"}, "input":"other"});
    assert_eq!(
        client
            .post(format!("{base}/v1/runs"))
            .bearer_auth("secret")
            .json(&conflicting)
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(
        client
            .post(format!("{base}/v1/runs/{id}/scores/exact"))
            .bearer_auth("secret")
            .json(&json!({"scorer_id":"exact","expected":"hello"}))
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    let nodes: Value = client
        .get(format!("{base}/v1/runs/{id}/nodes"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!nodes["nodes"].as_array().unwrap().is_empty());
    let approvals: Value = client
        .get(format!("{base}/v1/runs/{id}/approvals?status=pending"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(approvals["approvals"].as_array().unwrap().len(), 1);
    assert_eq!(approvals["approvals"][0]["call_id"], approval);
    assert_eq!(
        client
            .get(format!("{base}/v1/runs/missing/nodes"))
            .bearer_auth("secret")
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    for _ in 0..2 {
        assert_eq!(
            client
                .post(format!("{base}/v1/runs/{id}/tool-calls/{approval}/approve"))
                .bearer_auth("secret")
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    let approved: Value = client
        .get(format!("{base}/v1/runs/{id}/approvals?status=approved"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(approved["approvals"].as_array().unwrap().len(), 1);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run: Value = client
                .get(format!("{base}/v1/runs/{id}"))
                .bearer_auth("secret")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if run["status"] == "success" {
                assert!(run.get("finish_reason").is_some());
                assert_eq!(run["suspended"], json!([]));
                assert!(run["suspend_payload"].is_null());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let trace: Value = client
        .get(format!("{base}/v1/runs/{id}/trace"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(trace["run_id"], id);
    assert!(!trace["spans"].as_array().unwrap().is_empty());
    let usage: Value = client
        .get(format!("{base}/v1/runs/{id}/usage"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(usage["run_id"], id);
    assert_eq!(usage["runs"][0]["run_id"], id);
    assert_eq!(usage["total"]["cost_usd"], Value::Null);
    let missing = client
        .get(format!("{base}/v1/runs/missing/usage"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);
    #[cfg(feature = "otel")]
    assert_eq!(
        client
            .post(format!("{base}/v1/runs/{id}/trace/export"))
            .bearer_auth("secret")
            .send()
            .await
            .unwrap()
            .status(),
        503
    );
    #[cfg(feature = "otel")]
    {
        let export_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let export_address = export_listener.local_addr().unwrap();
        let export_server = tokio::spawn(serve(
            export_listener,
            runtime.clone(),
            ServerConfig {
                otlp_endpoint: Some("http://127.0.0.1:1/v1/traces".into()),
                ..Default::default()
            },
        ));
        let response = client
            .post(format!("http://{export_address}/v1/runs/{id}/trace/export"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 502);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["error"]["code"], "export_failed");
        assert_eq!(
            runtime.get_run(id).await.unwrap().status,
            ruza::RunStatus::Success
        );
        export_server.abort();
    }
    let score: Value = client
        .post(format!("{base}/v1/runs/{id}/scores/exact"))
        .bearer_auth("secret")
        .json(&json!({"scorer_id":"exact","expected":"hello"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(score["value"], 1.0);
    let scored: Value = client
        .get(format!("{base}/v1/runs/{id}/events"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        scored["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["type"] == "ruza-score")
    );

    assert_eq!(
        client
            .get(format!("{base}/v1/runs/{id}/events?after=999999"))
            .bearer_auth("secret")
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    assert!(
        tokio_tungstenite::connect_async(format!("ws://{address}/v1/runs/{id}/events/ws?after=0"))
            .await
            .is_err()
    );
    let wrong_ticket: Value = client
        .post(format!("{base}/v1/ws-tickets"))
        .bearer_auth("secret")
        .json(&json!({"run_id":id}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let wrong_ticket = wrong_ticket["ticket"].as_str().unwrap();
    assert!(
        tokio_tungstenite::connect_async(format!(
            "ws://{address}/v1/runs/other/events/ws?ticket={wrong_ticket}"
        ))
        .await
        .is_err()
    );
    assert!(
        tokio_tungstenite::connect_async(format!(
            "ws://{address}/v1/runs/{id}/events/ws?ticket={wrong_ticket}"
        ))
        .await
        .is_err()
    );
    let page: Value = client
        .get(format!("{base}/v1/runs/{id}/events?after=0&limit=1"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cursor = page["next_seq"].as_u64().unwrap();
    let ticket: Value = client
        .post(format!("{base}/v1/ws-tickets"))
        .bearer_auth("secret")
        .json(&json!({"run_id":id}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ticket = ticket["ticket"].as_str().unwrap();
    let url = format!("ws://{address}/v1/runs/{id}/events/ws?after={cursor}&ticket={ticket}");
    let (mut socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let event: Value = serde_json::from_str(&frame).unwrap();
    assert!(event["seq"].as_u64().unwrap() > cursor);
    assert!(tokio_tungstenite::connect_async(&url).await.is_err());
    let runs: Value = client
        .get(format!("{base}/v1/runs"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(runs["runs"].as_array().unwrap().len(), 1);
    let next: Value = client
        .post(format!("{base}/v1/runs"))
        .bearer_auth("secret")
        .json(&conflicting)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let next_id = next["id"].as_str().unwrap();
    let cancelled = client
        .post(format!("{base}/v1/runs/{next_id}/cancel"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap();
    assert_eq!(cancelled.status(), 200);
    let runs: Value = client
        .get(format!("{base}/v1/runs"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(runs["runs"].as_array().unwrap().len(), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    server.shutdown().await;
}
