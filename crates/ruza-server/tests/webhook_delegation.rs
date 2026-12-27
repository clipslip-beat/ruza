#![cfg(feature = "iroh")]

#[path = "common/iroh_support.rs"]
mod iroh_support;

use iroh::protocol::Router;
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, Runtime, ScriptedTurn,
    Target, TargetKind, Workflow, WorkflowNode,
    delegation::{AgentAddress, DelegateBinding, NodeIdentity},
    network::{AgentClient, AgentGrant, AgentProtocol, AgentVerb},
};
use ruza_server::{ServerConfig, WebhookBinding};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct EffectInput {
    value: String,
}

#[tokio::test]
async fn webhook_dispatches_one_remote_delegation() {
    let dir = tempfile::tempdir().unwrap();
    let effects = Arc::new(AtomicUsize::new(0));
    let mut remote_registry = Registry::new();
    let counter = effects.clone();
    remote_registry
        .register_tool::<EffectInput, String, _>("effect", "1", false, move |_, input| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(input.value)
        })
        .unwrap();
    remote_registry
        .register_agent(
            AgentDefinition::new(
                "child",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("effect-call", "effect", json!({"value":"once"})),
                        ScriptedTurn::text("remote completed"),
                    ],
                },
            )
            .with_tools(["effect"]),
        )
        .unwrap();
    let remote = Arc::new(
        Runtime::open(dir.path().join("remote.db"), remote_registry)
            .await
            .unwrap(),
    );
    let (server_endpoint, caller_endpoint) =
        tokio::join!(iroh_support::endpoint(), iroh_support::endpoint());
    let agent = DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "child".into(),
        version: "1".into(),
    };
    let handler = AgentProtocol::new(
        remote.clone(),
        &server_endpoint,
        vec![AgentGrant {
            peer: caller_endpoint.id(),
            agent: agent.clone(),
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
    let router = handler
        .register(Router::builder(server_endpoint.clone()))
        .unwrap()
        .spawn();
    let peer = AgentClient::new(caller_endpoint.clone());
    peer.set_route(server_endpoint.addr()).unwrap();
    let description = peer
        .describe(server_endpoint.id(), agent.clone())
        .await
        .unwrap();
    let binding = DelegateBinding {
        alias: "child".into(),
        address: AgentAddress::Remote {
            node: NodeIdentity {
                public_key: server_endpoint.id().to_string(),
                workspace: description.workspace,
            },
            agent,
        },
        definition_hash: description.definition_hash,
        max_steps: description.max_steps,
    };
    let mut local_registry = Registry::new();
    local_registry
        .register_workflow(Workflow::new(
            "parent",
            "1",
            WorkflowNode::delegate("child", binding),
        ))
        .unwrap();
    let local = Arc::new(
        Runtime::open(dir.path().join("local.db"), local_registry)
            .await
            .unwrap(),
    );
    local
        .set_delegation_transport(Arc::new(peer))
        .await
        .unwrap();
    let thread = local.create_thread(None, None).await.unwrap();
    let hook = WebhookBinding::new(
        "bot".into(),
        "hook-secret".into(),
        thread.id.clone(),
        Target::new(TargetKind::Workflow, "parent").with_version("1"),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        local.clone(),
        ServerConfig {
            token: Some("admin-secret".into()),
            webhooks: vec![hook],
            ..Default::default()
        },
        stop.clone().cancelled_owned(),
    ));
    let http = reqwest::Client::new();
    let payload = json!({"event_id":"one", "input":"task"});
    let deliver = || {
        http.post(format!("{base}/v1/hooks/bot"))
            .bearer_auth("hook-secret")
            .json(&payload)
            .send()
    };
    let first = deliver().await.unwrap();
    assert_eq!(first.status(), 202);
    let first: Value = first.json().await.unwrap();
    let item_id = first["id"].as_str().unwrap();
    let run_id = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let items: Value = http
                .get(format!("{base}/v1/threads/{}/inbox", thread.id))
                .bearer_auth("admin-secret")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if let Some(id) = items["items"][0]["run_id"].as_str() {
                break id.to_owned();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let run: Value = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let run: Value = http
                .get(format!("{base}/v1/runs/{run_id}"))
                .bearer_auth("admin-secret")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            match run["status"].as_str() {
                Some("success") => break run,
                Some("failed") => panic!("parent failed: {run}"),
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(run["output"], json!("remote completed"));
    let events: Value = http
        .get(format!("{base}/v1/runs/{run_id}/events?after=0&limit=200"))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let last_seq = run["last_seq"].as_u64().unwrap();
    assert_eq!(
        events["events"].as_array().unwrap().last().unwrap()["seq"],
        last_seq
    );
    assert_eq!(events["next_seq"], last_seq);
    let resumed: Value = http
        .get(format!(
            "{base}/v1/runs/{run_id}/events?after={last_seq}&limit=200"
        ))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(resumed["events"].as_array().unwrap().is_empty());
    let replay: Value = deliver().await.unwrap().json().await.unwrap();
    assert_eq!(replay["id"], item_id);
    assert_eq!(replay["run_id"], run_id);
    assert_eq!(remote.list_runs(None).await.unwrap().len(), 1);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    stop.cancel();
    server.await.unwrap().unwrap();
    router.shutdown().await.unwrap();
    caller_endpoint.close().await;
}
