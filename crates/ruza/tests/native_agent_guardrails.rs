#![cfg(feature = "iroh")]
//! Same-host real QUIC, two SDK databases and a cold reopen of the parent Runtime; not NAT traversal, separate processes or a real provider.

#[path = "support/guardrail_fixture.rs"]
mod fixture;

use fixture::*;
use iroh::{Endpoint, RelayMode, SecretKey, endpoint::presets, protocol::Router};
use ruza::delegation::{
    AgentAddress, ChildInvocation, ChildSnapshot, DelegateBinding, DelegationRequest,
    DelegationResponse, NodeIdentity,
};
use ruza::network::{AgentClient, AgentGrant, AgentProtocol, AgentVerb};
use ruza::processors::{OutputStepDecision, ProcessorRef};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, RunStatus, Runtime,
    StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

const DEADLINE: Duration = Duration::from_secs(20);
const PARENT_PRIVATE: &str = "private-parent-context-not-delegated";
const ACCEPTED_CANDIDATE: &str = "accepted-but-not-reviewed-yet";

fn agent() -> DefinitionRef {
    DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "child".into(),
        version: "1".into(),
    }
}

#[derive(Default)]
struct ReviewControl {
    audit: AtomicUsize,
    review: AtomicUsize,
    completed: AtomicUsize,
    effects: AtomicUsize,
    rejected_entered: Notify,
    rejected_release: Notify,
    accepted_entered: Notify,
    accepted_release: Notify,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct EffectInput {
    text: String,
}

fn child_registry(model: AgentModel, control: Arc<ReviewControl>, retry: bool) -> Registry {
    let mut registry = Registry::new();
    let effect = control.clone();
    registry
        .register_tool::<EffectInput, String, _>("effect", "1", true, move |context, input| {
            assert_eq!(context.request_context(), &json!({}));
            effect.effects.fetch_add(1, Ordering::SeqCst);
            assert_eq!(input.text, "safe");
            Ok(input.text)
        })
        .unwrap();
    let audit = control.clone();
    registry
        .processors_mut()
        .register_output_step("audit", "1", json!({}), move |context, _, _| {
            let control = audit.clone();
            async move {
                assert_eq!(context.request_context, json!({}));
                control.audit.fetch_add(1, Ordering::SeqCst);
                Ok(OutputStepDecision::Accept)
            }
        })
        .unwrap();
    registry
        .processors_mut()
        .register_output_step("review", "1", json!({}), move |_, response, config| {
            let control = control.clone();
            async move {
                control.review.fetch_add(1, Ordering::SeqCst);
                let decision = if response.text.contains(REJECTED_TEXT) {
                    control.rejected_entered.notify_one();
                    control.rejected_release.notified().await;
                    if config["retry"] == true {
                        OutputStepDecision::Retry {
                            feedback: FEEDBACK.into(),
                        }
                    } else {
                        OutputStepDecision::Accept
                    }
                } else {
                    if !response.tool_calls.is_empty() {
                        control.accepted_entered.notify_one();
                        control.accepted_release.notified().await;
                    }
                    OutputStepDecision::Accept
                };
                control.completed.fetch_add(1, Ordering::SeqCst);
                Ok(decision)
            }
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("child", "1", model)
                .with_tools(["effect"])
                .with_max_steps(4)
                .with_max_processor_retries(1)
                .with_output_processors(vec![
                    ProcessorRef::new("audit", "1", json!({})),
                    ProcessorRef::new("review", "1", json!({"retry":retry})),
                ]),
        )
        .unwrap();
    registry
}

fn parent_registry(binding: &DelegateBinding) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow::new(
            "parent",
            "1",
            WorkflowNode::delegate("child", binding.clone()),
        ))
        .unwrap();
    registry
}

async fn endpoint(key: Option<SecretKey>) -> Endpoint {
    let builder = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")
        .unwrap();
    let builder = match key {
        Some(key) => builder.secret_key(key),
        None => builder,
    };
    builder.bind().await.unwrap()
}

struct Network {
    server: Endpoint,
    caller: Endpoint,
    router: Router,
    client: AgentClient,
    node: NodeIdentity,
    binding: DelegateBinding,
}

impl Network {
    async fn new(child: Arc<Runtime>) -> Self {
        let (server, caller) = tokio::join!(endpoint(None), endpoint(None));
        let handler = AgentProtocol::new(
            child,
            &server,
            vec![AgentGrant {
                peer: caller.id(),
                agent: agent(),
                verbs: vec![
                    AgentVerb::Describe,
                    AgentVerb::Submit,
                    AgentVerb::Query,
                    AgentVerb::Observe,
                    AgentVerb::Cancel,
                    AgentVerb::DecideApproval,
                ],
            }],
        )
        .await
        .unwrap();
        let router = handler
            .register(Router::builder(server.clone()))
            .unwrap()
            .spawn();
        let client = AgentClient::new(caller.clone());
        client.set_route(server.addr()).unwrap();
        let descriptor = client.describe(server.id(), agent()).await.unwrap();
        let node = NodeIdentity {
            public_key: server.id().to_string(),
            workspace: descriptor.workspace,
        };
        let binding = DelegateBinding {
            alias: "child".into(),
            address: AgentAddress::Remote {
                node: node.clone(),
                agent: agent(),
            },
            definition_hash: descriptor.definition_hash,
            max_steps: descriptor.max_steps,
        };
        Self {
            server,
            caller,
            router,
            client,
            node,
            binding,
        }
    }

    async fn reconnect(&mut self) {
        // Only reuses the test Endpoint's temporary identity; user credentials are never read.
        let key = self.caller.secret_key().clone();
        self.caller = endpoint(Some(key)).await;
        self.client = AgentClient::new(self.caller.clone());
        self.client.set_route(self.server.addr()).unwrap();
    }

    async fn snapshot(&self, child: &ChildInvocation, observe: bool) -> ChildSnapshot {
        let request = if observe {
            DelegationRequest::Observe {
                key: child.request.key.clone(),
                after_cursor: 0,
                wait_ms: 0,
            }
        } else {
            DelegationRequest::Query {
                key: child.request.key.clone(),
            }
        };
        let response = self.client.request(&self.node, request).await.unwrap();
        assert_no_rejected(&response);
        match response {
            DelegationResponse::Snapshot { snapshot }
            | DelegationResponse::Observed { snapshot, .. } => snapshot,
            response => panic!("expected original invocation snapshot: {response:?}"),
        }
    }

    async fn close(self) {
        self.router.shutdown().await.unwrap();
        self.caller.close().await;
    }
}

async fn entered(signal: &Notify) {
    tokio::time::timeout(DEADLINE, signal.notified())
        .await
        .unwrap();
}

async fn until_status(runtime: &Runtime, id: &ruza::RunId, expected: RunStatus) -> ruza::Run {
    tokio::time::timeout(DEADLINE, async {
        let mut watch = runtime.watch_run(id);
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == expected {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Success
                        | RunStatus::Failed
                        | RunStatus::Canceled
                        | RunStatus::Tripwire
                ),
                "expected {expected:?}, got {run:?}"
            );
            assert!(watch.changed().await);
        }
    })
    .await
    .unwrap()
}

async fn with_receipt(parent: &Runtime, run_id: &ruza::RunId) -> ChildInvocation {
    tokio::time::timeout(DEADLINE, async {
        let mut watch = parent.watch_run(run_id);
        loop {
            let children = parent.child_invocations(run_id).await.unwrap();
            assert!(children.len() <= 1);
            if let Some(child) = children.into_iter().find(|child| {
                child
                    .snapshot
                    .as_ref()
                    .is_some_and(|snapshot| snapshot.receipt.is_some())
            }) {
                return child;
            }
            assert!(watch.changed().await);
        }
    })
    .await
    .unwrap()
}

async fn start(parent: &Runtime, id: &str) -> (ruza::Run, StartRun) {
    let thread = parent.create_thread(None, None).await.unwrap();
    let request = StartRun::new(
        id,
        thread.id,
        Target::new(TargetKind::Workflow, "parent"),
        json!("explicit delegated task"),
    )
    .with_request_context(json!({"private":PARENT_PRIVATE}));
    (parent.start(request.clone()).await.unwrap(), request)
}

async fn assert_reviewing(network: &Network, child: &ChildInvocation, control: &ReviewControl) {
    for observe in [false, true] {
        let snapshot = network.snapshot(child, observe).await;
        assert_eq!(snapshot.status, Some(RunStatus::Running));
        assert!(
            snapshot.output.is_none()
                && snapshot.approvals.is_empty()
                && snapshot.unknown_call_ids.is_empty()
        );
        assert_eq!(snapshot.receipt, child.snapshot.as_ref().unwrap().receipt);
        assert_no_rejected(&snapshot);
        assert!(
            !serde_json::to_string(&snapshot)
                .unwrap()
                .contains(ACCEPTED_CANDIDATE)
        );
    }
    assert_eq!(control.effects.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn remote_review_retry_and_approval_survive_parent_connection_and_runtime_reopen() {
    let fixture = ModelFixture::start(vec![
        sse(
            REJECTED_TEXT,
            Some(("rejected", json!({"text":REJECTED_ARGUMENT}))),
            true,
        ),
        sse(
            ACCEPTED_CANDIDATE,
            Some(("accepted", json!({"text":"safe"}))),
            false,
        ),
        sse("safe final", None, false),
    ])
    .await;
    let directory = tempfile::tempdir().unwrap();
    let control = Arc::new(ReviewControl::default());
    let child_runtime = Arc::new(
        Runtime::open(
            directory.path().join("child.sqlite"),
            child_registry(model(&fixture.base), control.clone(), true),
        )
        .await
        .unwrap(),
    );
    let mut network = Network::new(child_runtime.clone()).await;
    let parent_path = directory.path().join("parent.sqlite");
    let parent = Runtime::open(&parent_path, parent_registry(&network.binding))
        .await
        .unwrap();
    parent
        .set_delegation_transport(Arc::new(network.client.clone()))
        .await
        .unwrap();
    let (run, request) = start(&parent, "guarded-child").await;
    entered(&control.rejected_entered).await;
    let child = with_receipt(&parent, &run.id).await;
    let receipt = child.snapshot.as_ref().unwrap().receipt.clone().unwrap();
    assert_reviewing(&network, &child, &control).await;
    assert_eq!(control.audit.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);

    network.caller.close().await;
    parent.shutdown(DEADLINE).await.unwrap();
    drop(parent);
    network.reconnect().await;
    let parent = Runtime::open(&parent_path, parent_registry(&network.binding))
        .await
        .unwrap();
    parent
        .set_delegation_transport(Arc::new(network.client.clone()))
        .await
        .unwrap();
    assert_eq!(parent.start(request).await.unwrap().id, run.id);
    let restored = with_receipt(&parent, &run.id).await;
    assert_eq!(restored.id, child.id);
    assert_eq!(
        network.snapshot(&restored, false).await.receipt,
        Some(receipt.clone())
    );
    assert_eq!(control.audit.load(Ordering::SeqCst), 1);
    assert_eq!(control.review.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);

    control.rejected_release.notify_one();
    entered(&control.accepted_entered).await;
    assert_reviewing(&network, &restored, &control).await;
    assert_eq!(fixture.requests.lock().unwrap().len(), 2);
    assert_eq!(control.audit.load(Ordering::SeqCst), 2);
    control.accepted_release.notify_one();
    until_status(&child_runtime, &receipt.child_run_id, RunStatus::Suspended).await;
    let approved_candidate = network.snapshot(&restored, false).await;
    assert_eq!(approved_candidate.approvals.len(), 1);
    assert_eq!(
        approved_candidate.approvals[0].input,
        json!({"text":"safe"})
    );
    assert_eq!(control.effects.load(Ordering::SeqCst), 0);
    parent
        .decide_child_approval(
            &child.id,
            "approve-accepted-candidate".into(),
            approved_candidate.approvals[0].id.clone(),
            true,
            None,
        )
        .await
        .unwrap();
    let completed = until_status(&parent, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!("safe final")));
    assert_eq!(control.effects.load(Ordering::SeqCst), 1);
    assert_eq!(control.audit.load(Ordering::SeqCst), 3);
    assert_eq!(control.review.load(Ordering::SeqCst), 3);
    assert_eq!(fixture.requests.lock().unwrap().len(), 3);
    assert_eq!(child_runtime.list_runs(None).await.unwrap().len(), 1);
    let children = parent.child_invocations(&run.id).await.unwrap();
    assert_eq!(children.len(), 1);
    assert!(children[0].applied);
    assert_eq!(
        children[0].snapshot.as_ref().unwrap().receipt,
        Some(receipt.clone())
    );
    assert_no_rejected(&children);
    assert_no_rejected(
        &child_runtime
            .events(&receipt.child_run_id, 0, 1000)
            .await
            .unwrap(),
    );
    {
        let requests = fixture.requests.lock().unwrap();
        let retry = requests[1].to_string();
        assert_eq!(retry.matches(FEEDBACK).count(), 1);
        for marker in [REJECTED_TEXT, REJECTED_ARGUMENT, REJECTED_REASONING] {
            assert!(!retry.contains(marker));
        }
        assert!(
            !requests
                .iter()
                .any(|request| request.to_string().contains(PARENT_PRIVATE))
        );
    }
    parent.shutdown(DEADLINE).await.unwrap();
    child_runtime.shutdown(DEADLINE).await.unwrap();
    network.close().await;
}

#[tokio::test]
async fn remote_cancel_during_output_review_never_publishes_or_dispatches_candidate_tool() {
    let fixture = ModelFixture::start(vec![sse(
        REJECTED_TEXT,
        Some(("cancelled", json!({"text":REJECTED_ARGUMENT}))),
        true,
    )])
    .await;
    let directory = tempfile::tempdir().unwrap();
    let control = Arc::new(ReviewControl::default());
    let child_runtime = Arc::new(
        Runtime::open(
            directory.path().join("child.sqlite"),
            child_registry(model(&fixture.base), control.clone(), false),
        )
        .await
        .unwrap(),
    );
    let network = Network::new(child_runtime.clone()).await;
    let parent = Runtime::open(
        directory.path().join("parent.sqlite"),
        parent_registry(&network.binding),
    )
    .await
    .unwrap();
    parent
        .set_delegation_transport(Arc::new(network.client.clone()))
        .await
        .unwrap();
    let (run, _) = start(&parent, "cancel-guarded-child").await;
    entered(&control.rejected_entered).await;
    let child = with_receipt(&parent, &run.id).await;
    let receipt = child.snapshot.as_ref().unwrap().receipt.as_ref().unwrap();
    assert_reviewing(&network, &child, &control).await;
    parent.cancel(&run.id).await.unwrap();
    until_status(&child_runtime, &receipt.child_run_id, RunStatus::Canceled).await;
    control.rejected_release.notify_one();
    until_status(&parent, &run.id, RunStatus::Canceled).await;
    let snapshot = network.snapshot(&child, false).await;
    assert_eq!(snapshot.status, Some(RunStatus::Canceled));
    assert!(snapshot.approvals.is_empty() && snapshot.output.is_none());
    assert_eq!(control.effects.load(Ordering::SeqCst), 0);
    assert_eq!(control.audit.load(Ordering::SeqCst), 1);
    assert_eq!(control.review.load(Ordering::SeqCst), 1);
    assert_eq!(control.completed.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);
    let events = child_runtime
        .events(&receipt.child_run_id, 0, 1000)
        .await
        .unwrap();
    assert!(events.events.iter().all(|event| !matches!(
        event.event_type.as_str(),
        "tool-call" | "tool-call-approval" | "tool-result"
    )));
    assert_no_rejected(&events);
    assert_no_rejected(&snapshot);
    parent.shutdown(DEADLINE).await.unwrap();
    child_runtime.shutdown(DEADLINE).await.unwrap();
    network.close().await;
}
