//! Real-database regression for inbound admission, cancellation tombstones and durable control originals.
#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::delegation::*;
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, Runtime, ScriptedTurn,
};
use std::time::Duration;

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_agent(AgentDefinition::new(
            "child",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("done")],
            },
        ))
        .unwrap();
    registry
}

fn agent() -> DefinitionRef {
    DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "child".into(),
        version: "1".into(),
    }
}

async fn request(runtime: &Runtime, id: &str) -> SubmitRequest {
    let description = runtime.describe_agent(&agent()).await.unwrap();
    SubmitRequest {
        key: InvocationKey {
            caller: WorkspaceIdentity {
                workspace_id: "caller".into(),
                incarnation: "incarnation".into(),
            },
            invocation_id: id.into(),
            target: description.workspace.clone(),
            agent: agent(),
        },
        parent_run_id: "parent-run".into(),
        parent_node_id: "parent-node".into(),
        binding: DelegateBinding {
            alias: "child".into(),
            address: AgentAddress::Remote {
                node: NodeIdentity {
                    public_key: "target-key".into(),
                    workspace: description.workspace,
                },
                agent: agent(),
            },
            definition_hash: description.definition_hash,
            max_steps: description.max_steps,
        },
        input: "task".into(),
    }
}

async fn submit(runtime: &Runtime, peer: &str, request: SubmitRequest) -> ChildSnapshot {
    let response = runtime
        .handle_delegation(
            peer,
            DelegationRequest::Submit { request },
            DelegationPermissions::default(),
        )
        .await
        .unwrap();
    let DelegationResponse::Snapshot { snapshot } = response else {
        panic!("admission must return a snapshot")
    };
    snapshot
}

#[tokio::test]
async fn durable_receipt_reopens_without_another_run_and_isolates_resource() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let identity = runtime.workspace_identity().await.unwrap();
    let request = request(&runtime, "invocation").await;
    let first = submit(&runtime, "peer-a", request.clone())
        .await
        .receipt
        .unwrap();
    let duplicate = submit(&runtime, "peer-a", request.clone())
        .await
        .receipt
        .unwrap();
    assert_eq!(first, duplicate);
    let other = submit(&runtime, "peer-b", request.clone())
        .await
        .receipt
        .unwrap();
    assert_ne!(first.child_run_id, other.child_run_id);
    let threads = runtime.list_threads().await.unwrap();
    assert_ne!(threads[0].resource_id, threads[1].resource_id);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    assert_eq!(runtime.workspace_identity().await.unwrap(), identity);
    assert_eq!(
        submit(&runtime, "peer-a", request.clone())
            .await
            .receipt
            .unwrap(),
        first
    );
    assert_eq!(runtime.list_runs(None).await.unwrap().len(), 2);
    let mut changed = request;
    changed.input = "different".into();
    assert!(
        runtime
            .handle_delegation(
                "peer-a",
                DelegationRequest::Submit { request: changed },
                DelegationPermissions::default()
            )
            .await
            .is_err()
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn cancel_before_submit_is_a_durable_tombstone_and_command_body_cannot_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let request = request(&runtime, "cancelled").await;
    let command = DelegationRequest::Cancel {
        key: request.key.clone(),
        command_id: "stop".into(),
        request_hash: request.request_hash().unwrap(),
    };
    runtime
        .handle_delegation("peer", command.clone(), DelegationPermissions::default())
        .await
        .unwrap();
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let snapshot = submit(&runtime, "peer", request.clone()).await;
    assert!(snapshot.canceled_before_acceptance);
    assert!(snapshot.receipt.is_none());
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
    runtime
        .handle_delegation("peer", command, DelegationPermissions::default())
        .await
        .unwrap();
    assert!(
        runtime
            .handle_delegation(
                "peer",
                DelegationRequest::Cancel {
                    key: request.key,
                    command_id: "stop".into(),
                    request_hash: "0".repeat(64)
                },
                DelegationPermissions::default()
            )
            .await
            .is_err()
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn identity_scope_and_limits_are_checked_before_any_admission() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry())
        .await
        .unwrap();
    let original = request(&runtime, "limits").await;
    let mut changed = original.clone();
    changed.key.target.incarnation = "restored".into();
    assert_eq!(
        runtime
            .handle_delegation(
                "peer",
                DelegationRequest::Submit { request: changed },
                DelegationPermissions::default()
            )
            .await
            .unwrap(),
        DelegationResponse::HistoryLost
    );
    let mut changed = original.clone();
    changed.input = "x".repeat(16385);
    assert!(
        runtime
            .handle_delegation(
                "peer",
                DelegationRequest::Submit { request: changed },
                DelegationPermissions::default()
            )
            .await
            .is_err()
    );
    let mut changed = original.clone();
    changed.binding.definition_hash = "0".repeat(64);
    assert!(
        runtime
            .handle_delegation(
                "peer",
                DelegationRequest::Submit { request: changed },
                DelegationPermissions::default()
            )
            .await
            .is_err()
    );
    let mut value = serde_json::to_value(DelegationRequest::Submit { request: original }).unwrap();
    value["request"]["request_context"] = serde_json::json!({"secret":"private"});
    assert!(serde_json::from_value::<DelegationRequest>(value).is_err());
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn observe_returns_scan_watermark_even_when_event_projection_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry())
        .await
        .unwrap();
    let request = request(&runtime, "events").await;
    let receipt = submit(&runtime, "peer", request.clone())
        .await
        .receipt
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if runtime.get_run(&receipt.child_run_id).await.unwrap().status
                == ruza::RunStatus::Success
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let response = runtime
        .handle_delegation(
            "peer",
            DelegationRequest::Observe {
                key: request.key.clone(),
                after_cursor: 0,
                wait_ms: 0,
            },
            DelegationPermissions::default(),
        )
        .await
        .unwrap();
    let DelegationResponse::Observed { snapshot, events } = response else {
        panic!("must return observation page")
    };
    assert!(snapshot.next_cursor > 0);
    assert!(!snapshot.has_more);
    assert!(events.len() <= 64);
    assert_eq!(snapshot.output, Some(serde_json::json!("done")));
    assert_eq!(
        runtime
            .handle_delegation(
                "another-peer",
                DelegationRequest::Query { key: request.key },
                DelegationPermissions::default()
            )
            .await
            .unwrap(),
        DelegationResponse::NotAccepted
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn workspace_node_key_is_immutable_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("identity.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    runtime.bind_delegation_identity("sender-a").await.unwrap();
    assert!(runtime.bind_delegation_identity("sender-b").await.is_err());
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    assert!(runtime.bind_delegation_identity("sender-b").await.is_err());
    runtime.bind_delegation_identity("sender-a").await.unwrap();
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn peer_activity_quota_is_retryable_without_allocating_a_ninth_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_dynamic_tool(
            ruza::ToolDefinition {
                id: "confirm".into(),
                title: None,
                request_context_schema: None,
                version: "1".into(),
                description: String::new(),
                input_schema: serde_json::json!({"type":"object"}),
                output_schema: serde_json::json!({}),
                require_approval: true,
                read_only: false,
                strict: false,
            },
            |_, input| async move { Ok(input) },
        )
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "child",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("confirm", "confirm", serde_json::json!({})),
                        ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["confirm"]),
        )
        .unwrap();
    let runtime = Runtime::open(dir.path().join("quota.sqlite"), registry)
        .await
        .unwrap();
    let mut requests = vec![];
    for index in 0..8 {
        let next = request(&runtime, &format!("child-{index}")).await;
        submit(&runtime, "peer", next.clone()).await;
        requests.push(next);
    }
    let ninth = request(&runtime, "ninth").await;
    assert!(matches!(
        runtime
            .handle_delegation(
                "peer",
                DelegationRequest::Submit {
                    request: ninth.clone()
                },
                DelegationPermissions::default()
            )
            .await,
        Err(ruza::Error::DelegationBusy)
    ));
    assert_eq!(runtime.list_runs(None).await.unwrap().len(), 8);
    runtime
        .handle_delegation(
            "peer",
            DelegationRequest::Cancel {
                key: requests[0].key.clone(),
                command_id: "cancel".into(),
                request_hash: requests[0].request_hash().unwrap(),
            },
            DelegationPermissions::default(),
        )
        .await
        .unwrap();
    let accepted = submit(&runtime, "peer", ninth).await;
    assert!(accepted.receipt.is_some());
    assert_eq!(runtime.list_runs(None).await.unwrap().len(), 9);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}
