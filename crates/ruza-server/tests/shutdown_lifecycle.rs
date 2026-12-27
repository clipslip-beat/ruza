//! While a connection is still alive on the client, shutdown must wait for every server-side Runtime holder to drop.
#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::{Registry, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use ruza_server::{ServerConfig, serve_with_shutdown};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
};
use tokio_util::sync::CancellationToken;

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow::new(
            "wait",
            "1",
            WorkflowNode::wait_input::<String>("input", "Waiting for input"),
        ))
        .unwrap();
    registry
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_releases_router_states_before_immediate_workspace_reopen() {
    let directory = tempfile::tempdir().unwrap();
    // With multiple threads a connection's completion notice can precede the Hyper service drop; repeated reopens cover that window.
    for iteration in 0..8 {
        let database = directory.path().join(format!("lifecycle-{iteration}.db"));
        let runtime = Arc::new(Runtime::open(&database, registry()).await.unwrap());
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "lifecycle",
                thread.id,
                Target::new(TargetKind::Workflow, "wait"),
                serde_json::json!("task"),
            ))
            .await
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let server = tokio::spawn(serve_with_shutdown(
            listener,
            runtime.clone(),
            ServerConfig::default(),
            shutdown.clone().cancelled_owned(),
        ));
        let mut sockets = Vec::new();
        let mut slow_requests = Vec::new();
        for _ in 0..4 {
            let (socket, _) = tokio_tungstenite::connect_async(format!(
                "ws://{address}/v1/runs/{}/events/ws",
                run.id
            ))
            .await
            .unwrap();
            sockets.push(socket);
            let mut request = TcpStream::connect(address).await.unwrap();
            request.write_all(format!("POST /v1/threads HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: 100000\r\n\r\n{{").as_bytes()).await.unwrap();
            slow_requests.push(request);
        }
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(12), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        drop(runtime);
        workspace_support::wait_for_release(&database).await;
        // Do not wait for the client to disconnect, do not retry open, and do not add scheduler yields that would mask dangling references.
        let reopened = Runtime::open(&database, registry()).await.unwrap();
        reopened.shutdown(Duration::from_secs(5)).await.unwrap();
        drop(sockets);
        drop(slow_requests);
    }
}
