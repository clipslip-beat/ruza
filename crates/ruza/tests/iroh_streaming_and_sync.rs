#![cfg(feature = "iroh")]
//! Real dual-Endpoint iroh QUIC tests covering native streaming observation (`AGENT_STREAM_ALPN`),
//! pairing tickets (`PairingTicket`), and content-addressed workspace bundle sync (`WORKSPACE_SYNC_ALPN`).

use iroh::{Endpoint, RelayMode, SecretKey, endpoint::presets, protocol::Router};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, RunStatus, Runtime,
    ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
    delegation::RemoteStreamChunk,
    network::{
        AgentClient, AgentGrant, AgentProtocol, AgentVerb, PairingTicket, SyncGrant, SyncVerb,
        WorkspaceSyncClient, WorkspaceSyncProtocol, apply_workspace_bundle, pack_workspace_files,
    },
};
use serde_json::{Value, json};
use std::{fs, sync::Arc, time::Duration};

async fn loopback_endpoint(seed: u8) -> Endpoint {
    Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::from_bytes(&[seed; 32]))
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .unwrap()
        .bind()
        .await
        .unwrap()
}

#[tokio::test]
async fn iroh_streaming_observation_pushes_live_progress_and_snapshot_via_pairing_ticket() {
    let worker_dir = tempfile::tempdir().unwrap();
    let parent_dir = tempfile::tempdir().unwrap();

    // 1. Setup remote worker with a tool that emits live progress lines before completing.
    let mut worker_registry = Registry::new();
    worker_registry
        .register_async_tool::<Value, Value, _, _>("build", "1", false, |ctx, _| async move {
            ctx.progress("compiling step 1/2\n");
            tokio::time::sleep(Duration::from_millis(150)).await;
            ctx.progress("compiling step 2/2\n");
            Ok(json!({"artifact": "ok"}))
        })
        .unwrap();
    worker_registry
        .register_agent(
            AgentDefinition::new(
                "builder",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("build-1", "build", json!({})),
                        ScriptedTurn::text("remote build succeeded"),
                    ],
                },
            )
            .with_tools(["build"]),
        )
        .unwrap();
    let worker_runtime = Arc::new(
        Runtime::open(worker_dir.path().join("worker.db"), worker_registry)
            .await
            .unwrap(),
    );

    let worker_ep = loopback_endpoint(41).await;
    let parent_ep = loopback_endpoint(42).await;

    let agent_ref = DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "builder".into(),
        version: "1".into(),
    };
    let protocol = AgentProtocol::new(
        worker_runtime.clone(),
        &worker_ep,
        vec![AgentGrant {
            peer: parent_ep.id(),
            agent: agent_ref.clone(),
            verbs: vec![
                AgentVerb::Describe,
                AgentVerb::Submit,
                AgentVerb::Query,
                AgentVerb::Observe,
                AgentVerb::Cancel,
            ],
        }],
    )
    .await
    .unwrap();
    let router = protocol
        .register(Router::builder(worker_ep.clone()))
        .unwrap()
        .spawn();

    // 2. Worker generates a self-contained pairing ticket containing its pinned agent description.
    let description = worker_runtime.describe_agent(&agent_ref).await.unwrap();
    let worker_addrs: Vec<_> = worker_ep.addr().ip_addrs().copied().collect();
    let encoded_ticket = PairingTicket::for_endpoint(worker_ep.id(), worker_addrs, None)
        .with_agent_description(description)
        .encode()
        .unwrap();

    // 3. Parent decodes ticket offline, creates pinned DelegateBinding, and wires AgentClient.
    let decoded = PairingTicket::decode(&encoded_ticket).unwrap();
    let binding = decoded.into_delegate_binding("builder").unwrap();
    let client = Arc::new(AgentClient::new(parent_ep.clone()));
    client.set_route(decoded.endpoint_addr().unwrap()).unwrap();

    let mut parent_registry = Registry::new();
    parent_registry
        .register_workflow(Workflow::new(
            "remote-build",
            "1",
            WorkflowNode::delegate("run-builder", binding),
        ))
        .unwrap();
    let parent_runtime = Runtime::open(parent_dir.path().join("parent.db"), parent_registry)
        .await
        .unwrap();
    parent_runtime
        .set_delegation_transport(client.clone())
        .await
        .unwrap();

    let thread = parent_runtime.create_thread(None, None).await.unwrap();
    let run = parent_runtime
        .start(StartRun::new(
            "stream-req",
            thread.id,
            Target::new(TargetKind::Workflow, "remote-build"),
            json!("build project"),
        ))
        .await
        .unwrap();
    let mut progress_rx = parent_runtime.subscribe_run_progress(&run.id);

    // Wait for parent run to finish while collecting forwarded remote progress/events.
    let mut streamed_lines = Vec::new();
    let settled = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            while let Ok(update) = progress_rx.try_recv() {
                streamed_lines.push(update.text);
            }
            let current = parent_runtime.get_run(&run.id).await.unwrap();
            if !matches!(current.status, RunStatus::Waiting | RunStatus::Running) {
                while let Ok(update) = progress_rx.try_recv() {
                    streamed_lines.push(update.text);
                }
                break current;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    assert_eq!(settled.status, RunStatus::Success, "{settled:?}");
    assert_eq!(settled.output, Some(json!("remote build succeeded")));
    let combined_progress = streamed_lines.join("");
    assert!(
        combined_progress.contains("compiling step")
            || combined_progress.contains("[remote:builder] tool build"),
        "expected remote progress or tool event forwarded to parent ProgressHub, got: {combined_progress:?}"
    );

    // Also verify direct `AgentClient::observe_stream` receives typed chunks over `AGENT_STREAM_ALPN`.
    let children = parent_runtime.child_invocations(&run.id).await.unwrap();
    assert_eq!(children.len(), 1);
    let node = match &children[0].request.binding.address {
        ruza::delegation::AgentAddress::Remote { node, .. } => node.clone(),
        _ => panic!("expected remote binding"),
    };
    let mut direct_stream = client
        .observe_stream(&node, children[0].request.key.clone(), 0, false)
        .await
        .unwrap();
    let mut saw_tool_event = false;
    let mut saw_final_snapshot = false;
    while let Some(chunk) = tokio::time::timeout(Duration::from_secs(5), direct_stream.next())
        .await
        .unwrap()
    {
        match chunk.unwrap() {
            RemoteStreamChunk::Event { tool_name, .. } => {
                if tool_name.as_deref() == Some("build") {
                    saw_tool_event = true;
                }
            }
            RemoteStreamChunk::Snapshot { snapshot } => {
                if snapshot.status == Some(RunStatus::Success) {
                    saw_final_snapshot = true;
                }
            }
            RemoteStreamChunk::Progress { .. } => {}
        }
    }
    assert!(
        saw_tool_event,
        "expected projected tool-call event on stream"
    );
    assert!(
        saw_final_snapshot,
        "expected terminal snapshot on direct observe_stream"
    );

    parent_runtime
        .shutdown(Duration::from_secs(3))
        .await
        .unwrap();
    router.shutdown().await.unwrap();
    parent_ep.close().await;
    worker_runtime
        .shutdown(Duration::from_secs(3))
        .await
        .unwrap();
}

#[tokio::test]
async fn iroh_workspace_sync_pushes_pulls_verifies_digests_and_enforces_peer_acl() {
    let remote_ws = tempfile::tempdir().unwrap();
    let local_ws = tempfile::tempdir().unwrap();
    let pulled_ws = tempfile::tempdir().unwrap();

    fs::create_dir_all(local_ws.path().join("src")).unwrap();
    fs::write(
        local_ws.path().join("src/patch.rs"),
        "pub fn answer() -> i32 { 42 }\n",
    )
    .unwrap();
    fs::write(remote_ws.path().join("artifact.txt"), "build-artifact-v1\n").unwrap();

    let server_ep = loopback_endpoint(51).await;
    let allowed_ep = loopback_endpoint(52).await;
    let stranger_ep = loopback_endpoint(53).await;

    let sync_protocol = WorkspaceSyncProtocol::new(
        remote_ws.path(),
        &server_ep,
        vec![SyncGrant {
            peer: allowed_ep.id(),
            verbs: vec![SyncVerb::Pull, SyncVerb::Push],
        }],
    )
    .unwrap();
    let router = sync_protocol
        .register(Router::builder(server_ep.clone()))
        .unwrap()
        .spawn();

    let server_addr = server_ep.addr();

    // Authorized peer pushes local patch bundle to remote workspace.
    let bundle = pack_workspace_files(local_ws.path(), &["src/patch.rs".into()]).unwrap();
    let client = WorkspaceSyncClient::new(allowed_ep.clone());
    let receipt = client
        .push_bundle(server_addr.clone(), bundle.clone())
        .await
        .unwrap();
    assert_eq!(receipt.file_count, 1);
    assert_eq!(receipt.manifest_sha256, bundle.manifest_sha256);
    assert_eq!(
        fs::read_to_string(remote_ws.path().join("src/patch.rs")).unwrap(),
        "pub fn answer() -> i32 { 42 }\n"
    );

    // Authorized peer pulls remote artifact and applies it cleanly locally.
    let pulled = client
        .pull_bundle(server_addr.clone(), vec!["artifact.txt".into()])
        .await
        .unwrap();
    let apply_receipt = apply_workspace_bundle(pulled_ws.path(), &pulled).unwrap();
    assert_eq!(apply_receipt.file_count, 1);
    assert_eq!(
        fs::read_to_string(pulled_ws.path().join("artifact.txt")).unwrap(),
        "build-artifact-v1\n"
    );

    // Unauthorized stranger peer is rejected at the QUIC peer allowlist.
    let stranger_client = WorkspaceSyncClient::new(stranger_ep.clone());
    assert!(
        stranger_client
            .pull_bundle(server_addr, vec!["artifact.txt".into()])
            .await
            .is_err()
    );

    router.shutdown().await.unwrap();
    allowed_ep.close().await;
    stranger_ep.close().await;
}
