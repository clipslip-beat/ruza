#![cfg(feature = "iroh")]
//! Acceptance of real HTTP and Agent RPC sharing one Endpoint, with permission isolation.

use iroh::{Endpoint, EndpointAddr};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, RunStatus, Runtime,
    ScriptedTurn,
    delegation::{
        AgentAddress, DelegateBinding, DelegationRequest, DelegationResponse,
        DelegationTransportError, InvocationKey, NodeIdentity, SubmitRequest, WorkspaceIdentity,
    },
    network::{AgentClient, AgentGrant, AgentProtocol, AgentVerb},
};
use ruza_server::{IrohTransport, ServerConfig, serve_with_iroh_shutdown};
use std::{sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[path = "common/iroh_support.rs"]
mod iroh_support;

const TOKEN: &str = "node-owner-token";

fn agent_ref(version: &str) -> DefinitionRef {
    DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "worker".into(),
        version: version.into(),
    }
}

async fn http(client: &Endpoint, address: EndpointAddr, token: Option<&str>) -> String {
    tokio::time::timeout(Duration::from_secs(5), async {
        let connection = client
            .connect(address, ruza_server::iroh::ALPN)
            .await
            .unwrap();
        let (mut send, mut recv) = connection.open_bi().await.unwrap();
        let auth = token
            .map(|token| format!("Authorization: Bearer {token}\r\n"))
            .unwrap_or_default();
        send.write_all(
            format!(
                "GET /v1/catalog HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{auth}\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        send.finish().unwrap();
        let response = recv.read_to_end(2 * 1024 * 1024).await.unwrap();
        String::from_utf8(response).unwrap()
    })
    .await
    .expect("same-Endpoint HTTP timed out")
}

async fn rpc(
    client: &AgentClient,
    node: &NodeIdentity,
    request: DelegationRequest,
) -> Result<DelegationResponse, DelegationTransportError> {
    tokio::time::timeout(Duration::from_secs(5), client.request(node, request))
        .await
        .expect("agent RPC timed out")
}

#[tokio::test]
async fn one_endpoint_serves_http_and_native_agent_with_separate_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    for version in ["1", "2"] {
        registry
            .register_agent(AgentDefinition::new(
                "worker",
                version,
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text(format!("子版本{version}已完成"))],
                },
            ))
            .unwrap();
    }
    let runtime = Arc::new(
        Runtime::open(dir.path().join("node.db"), registry)
            .await
            .unwrap(),
    );
    let endpoint = iroh_support::endpoint().await;
    let address = endpoint.addr();
    let http_peer = iroh_support::endpoint().await;
    let agent_peer = iroh_support::endpoint().await;
    let stranger = iroh_support::endpoint().await;
    let node = NodeIdentity {
        public_key: endpoint.id().to_string(),
        workspace: runtime.workspace_identity().await.unwrap(),
    };
    let agent_client = AgentClient::new(agent_peer.clone());
    let http_client = AgentClient::new(http_peer.clone());
    let stranger_client = AgentClient::new(stranger.clone());
    for client in [&agent_client, &http_client, &stranger_client] {
        client.set_route(address.clone()).unwrap();
    }
    let handler = AgentProtocol::new(
        runtime.clone(),
        &endpoint,
        vec![AgentGrant {
            peer: agent_peer.id(),
            agent: agent_ref("1"),
            verbs: vec![AgentVerb::Describe, AgentVerb::Submit, AgentVerb::Query],
        }],
    )
    .await
    .unwrap();
    let transport = IrohTransport::new(endpoint.clone(), vec![http_peer.id()])
        .unwrap()
        .with_agent_handler(handler)
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stop = CancellationToken::new();
    let task = tokio::spawn(serve_with_iroh_shutdown(
        listener,
        runtime.clone(),
        ServerConfig {
            token: Some(TOKEN.into()),
            ..Default::default()
        },
        transport,
        stop.clone().cancelled_owned(),
    ));
    // TCP readiness only means the server started; QUIC registration must also be confirmed by a real HTTP request.
    tokio::task::yield_now().await;
    assert!(
        http(&http_peer, address.clone(), Some(TOKEN))
            .await
            .starts_with("HTTP/1.1 200")
    );
    assert!(
        http(&http_peer, address.clone(), None)
            .await
            .starts_with("HTTP/1.1 401")
    );
    let description = match rpc(
        &agent_client,
        &node,
        DelegationRequest::Describe {
            agent: agent_ref("1"),
        },
    )
    .await
    .unwrap()
    {
        DelegationResponse::Description { description } => description,
        value => panic!("invalid response type: {value:?}"),
    };
    let key = InvocationKey {
        caller: WorkspaceIdentity {
            workspace_id: "caller-workspace".into(),
            incarnation: "caller-incarnation".into(),
        },
        invocation_id: "same-endpoint-invocation".into(),
        target: description.workspace.clone(),
        agent: agent_ref("1"),
    };
    let submit = SubmitRequest {
        key: key.clone(),
        parent_run_id: "parent-run".into(),
        parent_node_id: "parent-node".into(),
        binding: DelegateBinding {
            alias: "child".into(),
            address: AgentAddress::Remote {
                node: NodeIdentity {
                    public_key: endpoint.id().to_string(),
                    workspace: description.workspace,
                },
                agent: agent_ref("1"),
            },
            definition_hash: description.definition_hash,
            max_steps: description.max_steps,
        },
        input: "仅传送明确任务".into(),
    };
    let accepted = rpc(
        &agent_client,
        &node,
        DelegationRequest::Submit {
            request: submit.clone(),
        },
    )
    .await
    .unwrap();
    let receipt = match accepted {
        DelegationResponse::Snapshot { snapshot } => snapshot.receipt.unwrap(),
        value => panic!("invalid admission response type: {value:?}"),
    };
    let replay = rpc(
        &agent_client,
        &node,
        DelegationRequest::Submit { request: submit },
    )
    .await
    .unwrap();
    match replay {
        DelegationResponse::Snapshot { snapshot } => assert_eq!(snapshot.receipt.unwrap(), receipt),
        value => panic!("invalid replay response type: {value:?}"),
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match rpc(
                &agent_client,
                &node,
                DelegationRequest::Query { key: key.clone() },
            )
            .await
            .unwrap()
            {
                DelegationResponse::Snapshot { snapshot }
                    if snapshot.status == Some(RunStatus::Success) =>
                {
                    assert!(
                        snapshot
                            .output
                            .unwrap()
                            .to_string()
                            .contains("子版本1已完成")
                    );
                    break;
                }
                DelegationResponse::Snapshot { .. } => tokio::task::yield_now().await,
                value => panic!("invalid query response type: {value:?}"),
            }
        }
    })
    .await
    .unwrap();
    // The HTTP owner key does not gain Agent permissions, and an Agent key cannot reach the owner HTTP API.
    assert!(
        rpc(
            &http_client,
            &node,
            DelegationRequest::Describe {
                agent: agent_ref("1")
            }
        )
        .await
        .is_err()
    );
    let denied_http = agent_peer
        .connect(address.clone(), ruza_server::iroh::ALPN)
        .await;
    let denial = match denied_http {
        Ok(connection) => tokio::time::timeout(Duration::from_secs(5), connection.closed())
            .await
            .unwrap()
            .to_string(),
        Err(error) => error.to_string(),
    };
    assert!(
        denial.contains("unauthorized"),
        "invalid isolation denial response: {denial}"
    );
    assert!(
        rpc(
            &stranger_client,
            &node,
            DelegationRequest::Describe {
                agent: agent_ref("1")
            }
        )
        .await
        .is_err()
    );
    let denied = rpc(
        &agent_client,
        &node,
        DelegationRequest::Describe {
            agent: agent_ref("2"),
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(denied, DelegationTransportError::Rejected(code) if code == "forbidden"));
    let denied = rpc(
        &agent_client,
        &node,
        DelegationRequest::DecideApproval {
            key,
            command_id: "unauthorized-decision".into(),
            approval_id: "not-exposed".into(),
            approved: true,
            reason: None,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(denied, DelegationTransportError::Rejected(code) if code == "forbidden"));
    // HTTP is still served by the same Endpoint after Agent RPC operations.
    assert!(
        http(&http_peer, address, Some(TOKEN))
            .await
            .starts_with("HTTP/1.1 200")
    );
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(12), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(endpoint.is_closed());
    tokio::join!(http_peer.close(), agent_peer.close(), stranger.close());
}

#[tokio::test]
async fn agent_handler_cannot_attach_to_another_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(
        Runtime::open(dir.path().join("identity.db"), Registry::new())
            .await
            .unwrap(),
    );
    let bound = iroh_support::endpoint().await;
    let other = iroh_support::endpoint().await;
    let http_peer = iroh_support::endpoint().await;
    let handler = AgentProtocol::new(runtime.clone(), &bound, Vec::new())
        .await
        .unwrap();
    let transport = IrohTransport::new(other.clone(), vec![http_peer.id()]).unwrap();
    let error = match transport.with_agent_handler(handler) {
        Ok(_) => panic!("agent handler from a different Endpoint must not be mounted"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    tokio::join!(bound.close(), other.close(), http_peer.close());
}
