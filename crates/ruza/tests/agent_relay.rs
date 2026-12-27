#![cfg(feature = "iroh")]
//! Explicit public-relay smoke test; the scripted model does not validate external providers.

use iroh::{
    Endpoint, RelayMode,
    endpoint::{Connection, presets},
    protocol::{AcceptError, ProtocolHandler, Router},
};
use ruza::delegation::*;
use ruza::network::{AGENT_ALPN, AgentClient, AgentGrant, AgentProtocol, AgentVerb};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, RunStatus, Runtime,
    ScriptedTurn,
};
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[derive(Debug, Clone)]
struct ObservedProtocol {
    inner: AgentProtocol,
    connections: Arc<Mutex<Vec<Connection>>>,
}

impl ProtocolHandler for ObservedProtocol {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        self.connections.lock().unwrap().push(connection.clone());
        self.inner.accept(connection).await
    }

    async fn shutdown(&self) {
        self.inner.shutdown().await;
    }
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct EffectInput {
    text: String,
}

type TestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[tokio::test]
#[ignore = "requires public relay access; run explicitly with --ignored --nocapture"]
async fn public_relay_preserves_authorized_agent_admission_and_replay() -> TestResult<()> {
    let directory = tempfile::tempdir()?;
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let counter = effects.clone();
    registry.register_async_tool::<EffectInput, String, _, _>(
        "effect",
        "1",
        false,
        move |_, input| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(input.text)
            }
        },
    )?;
    registry.register_agent(
        AgentDefinition::new(
            "child",
            "1",
            AgentModel::Scripted {
                turns: vec![
                    ScriptedTurn::tool_call("effect-call", "effect", json!({"text":"relay task"})),
                    ScriptedTurn::text("done"),
                ],
            },
        )
        .with_tools(["effect"]),
    )?;
    let runtime = Arc::new(Runtime::open(directory.path().join("child.sqlite"), registry).await?);
    let server = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Default)
        .clear_ip_transports()
        .bind()
        .await?;
    let caller = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Default)
        .clear_ip_transports()
        .bind()
        .await?;
    let agent = DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "child".into(),
        version: "1".into(),
    };
    let protocol = AgentProtocol::new(
        runtime.clone(),
        &server,
        vec![AgentGrant {
            peer: caller.id(),
            agent: agent.clone(),
            verbs: vec![AgentVerb::Describe, AgentVerb::Submit, AgentVerb::Observe],
        }],
    )
    .await?;
    let connections = Arc::new(Mutex::new(Vec::new()));
    let router = Router::builder(server.clone())
        .accept(
            AGENT_ALPN,
            ObservedProtocol {
                inner: protocol.clone(),
                connections: connections.clone(),
            },
        )
        .spawn();
    let exercise = async {
        let ready = async { tokio::join!(server.online(), caller.online()) };
        tokio::time::timeout(Duration::from_secs(25), ready).await?;
        assert_eq!(server.addr().ip_addrs().count(), 0);
        assert_eq!(caller.addr().ip_addrs().count(), 0);
        println!(
            "TRANSPORT ip_transports=disabled server_relay={:?} caller_relay={:?}",
            server.addr().relay_urls().next(),
            caller.addr().relay_urls().next()
        );
        let client = AgentClient::new(caller.clone());
        client.set_route(server.addr())?;
        let description = client.describe(server.id(), agent.clone()).await?;
        println!("DESCRIBE authorized=true exact_agent_version=true");
        let node = NodeIdentity {
            public_key: server.id().to_string(),
            workspace: description.workspace.clone(),
        };
        let key = InvocationKey {
            caller: WorkspaceIdentity {
                workspace_id: "relay-smoke".into(),
                incarnation: "temporary".into(),
            },
            invocation_id: "stable-invocation".into(),
            target: description.workspace,
            agent: agent.clone(),
        };
        let request = SubmitRequest {
            key: key.clone(),
            parent_run_id: "parent-run".into(),
            parent_node_id: "parent-node".into(),
            binding: DelegateBinding {
                alias: "child".into(),
                address: AgentAddress::Remote {
                    node: node.clone(),
                    agent,
                },
                definition_hash: description.definition_hash,
                max_steps: description.max_steps,
            },
            input: "relay task".into(),
        };
        let DelegationResponse::Snapshot { snapshot: first } = client
            .request(
                &node,
                DelegationRequest::Submit {
                    request: request.clone(),
                },
            )
            .await?
        else {
            return Err("missing admission snapshot".into());
        };
        let receipt = first.receipt.ok_or("missing receipt")?;
        let mut cursor = first.next_cursor;
        loop {
            let response = client
                .request(
                    &node,
                    DelegationRequest::Observe {
                        key: key.clone(),
                        after_cursor: cursor,
                        wait_ms: 1000,
                    },
                )
                .await?;
            let DelegationResponse::Observed { snapshot, .. } = response else {
                return Err("missing observation".into());
            };
            assert!(snapshot.next_cursor >= cursor);
            cursor = snapshot.next_cursor;
            if snapshot.status == Some(RunStatus::Success) && !snapshot.has_more {
                assert_eq!(snapshot.output, Some(json!("done")));
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let DelegationResponse::Snapshot { snapshot: replay } = client
            .request(&node, DelegationRequest::Submit { request })
            .await?
        else {
            return Err("missing replay snapshot".into());
        };
        assert_eq!(replay.receipt.as_ref(), Some(&receipt));
        assert_eq!(runtime.list_runs(None).await?.len(), 1);
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        let connections = connections.lock().unwrap();
        assert!(!connections.is_empty());
        for connection in connections.iter() {
            let paths = connection.paths();
            let selected = paths
                .iter()
                .find(|path| path.is_selected())
                .ok_or("no selected path")?;
            println!(
                "PATH selected=true relay={} ip={} address={:?}",
                selected.is_relay(),
                selected.is_ip(),
                selected.remote_addr()
            );
            assert!(selected.is_relay());
            assert!(!selected.is_ip());
        }
        println!(
            "RESULT status=success runs=1 effects=1 duplicate_submit=same_receipt observation_cursor={cursor} scope=same_host_public_relay"
        );
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    };
    let outcome = tokio::time::timeout(Duration::from_secs(90), exercise).await;
    protocol.drain().await?;
    runtime.shutdown(Duration::from_secs(5)).await?;
    router.shutdown().await?;
    caller.close().await;
    outcome??;
    Ok(())
}
