#![cfg(feature = "iroh")]

#[allow(dead_code)]
#[path = "../../ruza/tests/support/guardrail_fixture.rs"]
mod fixture;
#[path = "common/iroh_support.rs"]
mod iroh_support;

use iroh::protocol::Router;
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, Runtime, ScriptedTurn,
    StartRun, Target, TargetKind,
    delegation::{AgentAddress, DelegateBinding, NodeIdentity},
    network::{AgentClient, AgentGrant, AgentProtocol, AgentVerb},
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
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct EffectInput {
    value: String,
}

#[tokio::test]
async fn background_remote_result_exposes_carrier_and_verified_remote_identity() {
    check_remote_result(false).await;
}

#[tokio::test]
async fn background_remote_tripwire_preserves_both_statuses_and_delivers_once() {
    check_remote_result(true).await;
}

async fn check_remote_result(tripwire: bool) {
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
        .processors_mut()
        .register_output_step("guard", "1", json!({}), |_, _, _| async {
            Ok(OutputStepDecision::Abort)
        })
        .unwrap();
    let mut child = AgentDefinition::new(
        "child",
        "1",
        AgentModel::Scripted {
            turns: vec![
                ScriptedTurn::tool_call("effect-call", "effect", json!({"value":"once"})),
                ScriptedTurn::text("remote completed"),
            ],
        },
    )
    .with_tools(["effect"]);
    if tripwire {
        child = child.with_output_processors(vec![ProcessorRef::new("guard", "1", json!({}))]);
    }
    remote_registry.register_agent(child).unwrap();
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
        .register_background_agent("launch", "1", binding)
        .unwrap();
    let launch = fixture::sse("", Some(("launch-call", json!({"input":"task"}))), false)
        .replace("\"name\":\"effect\"", "\"name\":\"launch\"");
    let model = fixture::ModelFixture::start(vec![
        launch,
        fixture::sse("queued", None, false),
        fixture::sse("delivered", None, false),
    ])
    .await;
    local_registry
        .register_agent(
            AgentDefinition::new("parent", "1", fixture::model(&model.base)).with_tools(["launch"]),
        )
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
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        local.clone(),
        ServerConfig {
            token: Some("admin-secret".into()),
            ..Default::default()
        },
        stop.clone().cancelled_owned(),
    ));
    let http = reqwest::Client::new();
    let parent = local
        .start(StartRun::new(
            "parent",
            &thread.id,
            Target::new(TargetKind::Agent, "parent"),
            json!("start"),
        ))
        .await
        .unwrap();
    let task: Value = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let tasks: Value = http
                .get(format!("{base}/v1/runs/{}/background-tasks", parent.id))
                .bearer_auth("admin-secret")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if tasks["tasks"][0]["continuation_status"] == "success" {
                break tasks["tasks"][0].clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let carrier = task["task"]["run_id"].as_str().unwrap();
    let remote_run = &ruza::RunId::from(
        task["remote_child"]["run_id"]
            .as_str()
            .unwrap_or_else(|| panic!("missing remote identity: {task}")),
    );
    assert_ne!(carrier, remote_run);
    let remote_status = if tripwire { "tripwire" } else { "success" };
    let local_status = if tripwire { "failed" } else { "success" };
    assert_eq!(task["remote_child"]["status"], remote_status);
    assert_eq!(task["child_status"], local_status);
    let remote_result = remote.get_run(remote_run).await.unwrap();
    assert_eq!(
        serde_json::to_value(&remote_result.status).unwrap(),
        remote_status
    );
    if tripwire {
        assert!(remote_result.output.is_none());
        assert!(remote_result.error.is_some());
    } else {
        assert_eq!(remote_result.output, Some(json!("remote completed")));
        assert!(remote_result.error.is_none());
    }
    let children: Value = http
        .get(format!("{base}/v1/runs/{carrier}/children"))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        children["children"][0]["id"],
        task["remote_child"]["invocation_id"]
    );
    let detail: Value = http
        .get(format!(
            "{base}/v1/runs/{carrier}/children/{}",
            task["remote_child"]["invocation_id"].as_str().unwrap()
        ))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(detail["snapshot"]["receipt"]["child_run_id"], remote_run);
    let inbox = local.list_thread_inbox(&thread.id).await.unwrap();
    assert_eq!(inbox.len(), 1);
    let envelope: Value = serde_json::from_str(inbox[0].request.input.as_str().unwrap()).unwrap();
    assert_eq!(envelope["run_id"], carrier);
    assert_eq!(envelope["remote_child"], task["remote_child"]);
    assert_eq!(envelope["output"], json!(remote_result.output));
    assert_eq!(envelope["error"], detail["snapshot"]["error"]);
    if tripwire {
        assert_eq!(
            envelope["error"]["code"],
            json!(remote_result.error.as_ref().unwrap().code)
        );
        assert_eq!(
            envelope["error"]["message"],
            "child run failed; check details on the child node"
        );
    }
    assert_eq!(envelope["status"], local_status);
    assert_eq!(envelope["remote_child"]["status"], remote_status);
    assert_eq!(effects.load(Ordering::SeqCst), usize::from(!tripwire));
    assert_eq!(local.list_runs(Some(&thread.id)).await.unwrap().len(), 2);
    assert_eq!(
        inbox[0].run_id.as_deref(),
        task["continuation_run_id"].as_str()
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(local.list_thread_inbox(&thread.id).await.unwrap().len(), 1);
    assert_eq!(local.list_runs(Some(&thread.id)).await.unwrap().len(), 2);
    assert_eq!(remote.list_runs(None).await.unwrap().len(), 1);
    assert_eq!(model.requests.lock().unwrap().len(), 3);
    stop.cancel();
    server.await.unwrap().unwrap();
    router.shutdown().await.unwrap();
    caller_endpoint.close().await;
}
