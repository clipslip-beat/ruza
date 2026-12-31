//! Only exercises a real local SDK child agent and a transport stub; it does not stand in for real providers or cross-device networking.
#[path = "support/workspace.rs"]
mod workspace_support;

use futures::future::BoxFuture;
use ruza::delegation::{
    AcceptanceReceipt, AgentAddress, ChildInvocation, ChildSnapshot, DelegateBinding,
    DelegationRequest, DelegationResponse, DelegationTransport, DelegationTransportError,
    NodeIdentity, SubmitRequest, WorkspaceIdentity,
};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, NodeStatus, Registry, RunStatus,
    Runtime, ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::json;
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

fn agent_ref() -> DefinitionRef {
    DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "child".into(),
        version: "1".into(),
    }
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct ConfirmInput {
    value: String,
}

fn local_registry(effects: Arc<AtomicUsize>, binding: Option<&DelegateBinding>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<ConfirmInput, String, _>("confirm", "1", true, move |context, input| {
            assert_eq!(context.request_context(), &json!({}));
            assert_eq!(context.workflow_id(), None);
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(input.value)
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "child",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("confirm", "confirm", json!({"value":"task"})),
                        ScriptedTurn::text("local done"),
                    ],
                },
            )
            .with_tools(["confirm"]),
        )
        .unwrap();
    if let Some(binding) = binding {
        registry
            .register_workflow(Workflow::new(
                "inner",
                "1",
                WorkflowNode::for_each("each", WorkflowNode::delegate("child", binding.clone()), 1),
            ))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "outer",
                "1",
                WorkflowNode::Workflow {
                    id: "nested".into(),
                    workflow_id: "inner".into(),
                    version: "1".into(),
                },
            ))
            .unwrap();
    }
    registry
}

async fn until_status(runtime: &Runtime, id: &ruza::RunId, expected: RunStatus) -> ruza::Run {
    let result = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == expected {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    match result {
        Ok(run) => run,
        Err(_) => panic!(
            "run did not reach {expected:?}: {:?}",
            runtime.get_run(id).await.unwrap()
        ),
    }
}

async fn until_receipt(
    runtime: &Runtime,
    parent: &ruza::RunId,
    id: &str,
    transport: Option<&RemoteStub>,
) -> AcceptanceReceipt {
    let result = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let children = runtime.child_invocations(parent).await.unwrap();
            let child = children.iter().find(|child| child.id == id).unwrap();
            if let Some(receipt) = child
                .snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.receipt.as_ref())
            {
                return receipt.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    match result {
        Ok(receipt) => receipt,
        Err(_) => {
            let run = runtime.get_run(parent).await;
            let children = runtime.child_invocations(parent).await;
            let nodes = runtime.nodes(parent).await;
            let requests = transport.map(|stub| stub.calls.lock().unwrap().clone());
            panic!(
                "child invocation timed out waiting for admission receipt: id={id}; run={run:?}; children={children:?}; nodes={nodes:?}; transport_requests={requests:?}"
            );
        }
    }
}

async fn until_children(
    runtime: &Runtime,
    parent: &ruza::RunId,
    count: usize,
) -> Vec<ChildInvocation> {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let children = runtime.child_invocations(parent).await.unwrap();
            if children.len() >= count {
                return children;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn nested_foreach_local_children_are_bounded_and_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let effects = Arc::new(AtomicUsize::new(0));
    let descriptor = Runtime::open(
        dir.path().join("descriptor.sqlite"),
        local_registry(effects.clone(), None),
    )
    .await
    .unwrap();
    let description = descriptor.describe_agent(&agent_ref()).await.unwrap();
    descriptor.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(descriptor);
    let binding = DelegateBinding {
        alias: "child".into(),
        address: AgentAddress::Local { agent: agent_ref() },
        definition_hash: description.definition_hash,
        max_steps: description.max_steps,
    };
    let db = dir.path().join("parent.sqlite");
    let runtime = Runtime::open(&db, local_registry(effects.clone(), Some(&binding)))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = StartRun::new(
        "nested-delegate",
        thread.id,
        Target::new(TargetKind::Workflow, "outer"),
        json!(["same", "same"]),
    )
    .with_request_context(json!({"private":"parent-only-secret"}));
    let parent = runtime.start(request.clone()).await.unwrap();
    let first = until_children(&runtime, &parent.id, 1).await.remove(0);
    let first_receipt = until_receipt(&runtime, &parent.id, &first.id, None).await;
    let child = until_status(&runtime, &first_receipt.child_run_id, RunStatus::Suspended).await;
    assert_eq!(
        runtime.child_invocations(&parent.id).await.unwrap().len(),
        1
    );
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    runtime
        .approve_tool_call(&child.id, &child.pending_approvals[0].call_id)
        .await
        .unwrap();
    let children = until_children(&runtime, &parent.id, 2).await;
    assert_ne!(children[0].id, children[1].id);
    assert_ne!(children[0].parent_node_id, children[1].parent_node_id);
    let first = children.iter().find(|child| child.id == first.id).unwrap();
    assert!(first.applied);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    let ids: Vec<_> = children.iter().map(|child| child.id.clone()).collect();
    if let Err(error) = runtime.shutdown(Duration::from_secs(3)).await {
        let runs = runtime.list_runs(None).await;
        let children = runtime.child_invocations(&parent.id).await;
        let nodes = runtime.nodes(&parent.id).await;
        panic!(
            "shutdown failed during local child invocation admission: {error:?}; runs={runs:?}; children={children:?}; nodes={nodes:?}"
        );
    }
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, local_registry(effects.clone(), Some(&binding)))
        .await
        .unwrap();
    assert_eq!(runtime.start(request).await.unwrap().id, parent.id);
    let children = until_children(&runtime, &parent.id, 2).await;
    assert!(children.iter().all(|child| ids.contains(&child.id)));
    let second = children.iter().find(|child| !child.applied).unwrap();
    let receipt = until_receipt(&runtime, &parent.id, &second.id, None).await;
    let child = until_status(&runtime, &receipt.child_run_id, RunStatus::Suspended).await;
    runtime
        .approve_tool_call(&child.id, &child.pending_approvals[0].call_id)
        .await
        .unwrap();
    let completed = until_status(&runtime, &parent.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!(["local done", "local done"])));
    assert_eq!(effects.load(Ordering::SeqCst), 2);
    assert_eq!(runtime.list_runs(None).await.unwrap().len(), 3);
    let nodes = runtime.nodes(&parent.id).await.unwrap();
    let children: Vec<_> = nodes
        .iter()
        .filter(|node| node.kind == ruza::NodeKind::Delegate)
        .collect();
    assert_eq!(children.len(), 2);
    assert!(
        children
            .iter()
            .all(|node| node.key.node_path == ["nested", "each", "child"])
    );
    assert_ne!(
        children[0].key.iteration_path,
        children[1].key.iteration_path
    );
    assert!(
        runtime
            .child_invocations(&parent.id)
            .await
            .unwrap()
            .iter()
            .all(|child| child.applied)
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

struct RemoteStub {
    node: NodeIdentity,
    online: AtomicBool,
    status: Mutex<RunStatus>,
    requests: Mutex<HashMap<String, SubmitRequest>>,
    calls: Mutex<Vec<DelegationRequest>>,
    submits: AtomicUsize,
    cancels: AtomicUsize,
}

impl RemoteStub {
    fn new() -> Self {
        Self {
            node: NodeIdentity {
                public_key: "remote-test-peer".into(),
                workspace: WorkspaceIdentity {
                    workspace_id: "remote-workspace".into(),
                    incarnation: "remote-incarnation".into(),
                },
            },
            online: AtomicBool::new(true),
            status: Mutex::new(RunStatus::Running),
            requests: Mutex::new(HashMap::new()),
            calls: Mutex::new(vec![]),
            submits: AtomicUsize::new(0),
            cancels: AtomicUsize::new(0),
        }
    }

    fn binding(&self) -> DelegateBinding {
        DelegateBinding {
            alias: "remote".into(),
            address: AgentAddress::Remote {
                node: self.node.clone(),
                agent: agent_ref(),
            },
            definition_hash: "a".repeat(64),
            max_steps: 3,
        }
    }

    fn snapshot(&self, request: &SubmitRequest) -> ChildSnapshot {
        let status = self.status.lock().unwrap().clone();
        ChildSnapshot {
            receipt: Some(AcceptanceReceipt {
                key: request.key.clone(),
                child_run_id: format!("remote-{}", request.key.invocation_id).into(),
                child_thread_id: format!("thread-{}", request.key.invocation_id).into(),
                definition_hash: request.binding.definition_hash.clone(),
                accepted_seq: 1,
            }),
            canceled_before_acceptance: false,
            output: (status == RunStatus::Success).then(|| json!("remote done")),
            unknown_call_ids: if status == RunStatus::OutcomeUnknown {
                vec!["unknown-call".into()]
            } else {
                vec![]
            },
            status: Some(status),
            error: None,
            approvals: vec![],
            next_cursor: 2,
            has_more: false,
        }
    }
}

impl DelegationTransport for RemoteStub {
    fn local_peer(&self) -> String {
        "parent-test-peer".into()
    }

    fn request<'a>(
        &'a self,
        node: &'a NodeIdentity,
        request: DelegationRequest,
    ) -> BoxFuture<'a, Result<DelegationResponse, DelegationTransportError>> {
        Box::pin(async move {
            assert_eq!(node, &self.node);
            self.calls.lock().unwrap().push(request.clone());
            if !self.online.load(Ordering::SeqCst) {
                return Err(DelegationTransportError::Unreachable);
            }
            match request {
                DelegationRequest::Describe { agent } => Ok(DelegationResponse::Description {
                    description: ruza::delegation::AgentDescription {
                        workspace: self.node.workspace.clone(),
                        agent,
                        definition_hash: self.binding().definition_hash,
                        max_steps: 3,
                    },
                }),
                DelegationRequest::Submit { request } => {
                    let mut requests = self.requests.lock().unwrap();
                    if let Some(prior) = requests.get(&request.key.invocation_id) {
                        assert_eq!(prior, &request);
                    } else {
                        requests.insert(request.key.invocation_id.clone(), request.clone());
                        self.submits.fetch_add(1, Ordering::SeqCst);
                    }
                    Ok(DelegationResponse::Snapshot {
                        snapshot: self.snapshot(&request),
                    })
                }
                DelegationRequest::Cancel { key, .. } => {
                    self.cancels.fetch_add(1, Ordering::SeqCst);
                    let requests = self.requests.lock().unwrap();
                    let Some(request) = requests.get(&key.invocation_id) else {
                        return Ok(DelegationResponse::NotAccepted);
                    };
                    Ok(DelegationResponse::Snapshot {
                        snapshot: self.snapshot(request),
                    })
                }
                DelegationRequest::Query { key } | DelegationRequest::Observe { key, .. } => {
                    let requests = self.requests.lock().unwrap();
                    let Some(request) = requests.get(&key.invocation_id) else {
                        return Ok(DelegationResponse::NotAccepted);
                    };
                    Ok(DelegationResponse::Snapshot {
                        snapshot: self.snapshot(request),
                    })
                }
                _ => Err(DelegationTransportError::Rejected("invalid_request".into())),
            }
        })
    }
}

/// The first send has crossed the durable boundary, but the response is paused before the receiver admits it.
struct SubmitBarrier {
    remote: RemoteStub,
    first_submit: AtomicBool,
    submit_attempts: Mutex<Vec<SubmitRequest>>,
    queries: AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl SubmitBarrier {
    fn new() -> Self {
        Self {
            remote: RemoteStub::new(),
            first_submit: AtomicBool::new(true),
            submit_attempts: Mutex::new(vec![]),
            queries: AtomicUsize::new(0),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }

    fn attempts(&self) -> usize {
        self.submit_attempts.lock().unwrap().len()
    }
}

impl DelegationTransport for SubmitBarrier {
    fn local_peer(&self) -> String {
        self.remote.local_peer()
    }

    fn request<'a>(
        &'a self,
        node: &'a NodeIdentity,
        request: DelegationRequest,
    ) -> BoxFuture<'a, Result<DelegationResponse, DelegationTransportError>> {
        Box::pin(async move {
            if matches!(&request, DelegationRequest::Query { .. }) {
                self.queries.fetch_add(1, Ordering::SeqCst);
            }
            if let DelegationRequest::Submit { request: submit } = &request {
                self.submit_attempts.lock().unwrap().push(submit.clone());
                if self.first_submit.swap(false, Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.release.notified().await;
                    // The request never reached the receiver, so the next query must explicitly return NotAccepted.
                    return Err(DelegationTransportError::Unreachable);
                }
            }
            self.remote.request(node, request).await
        })
    }
}

fn remote_registry(binding: &DelegateBinding) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow::new(
            "remote",
            "1",
            WorkflowNode::delegate("delegate", binding.clone()),
        ))
        .unwrap();
    registry
}

#[tokio::test]
async fn remote_partition_and_reopen_keep_one_child_and_private_context_local() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("remote.sqlite");
    let transport = Arc::new(RemoteStub::new());
    transport.online.store(false, Ordering::SeqCst);
    let binding = transport.binding();
    let runtime = Runtime::open(&db, remote_registry(&binding)).await.unwrap();
    runtime
        .set_delegation_transport(transport.clone())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = StartRun::new(
        "remote-request",
        thread.id,
        Target::new(TargetKind::Workflow, "remote"),
        json!("task"),
    )
    .with_request_context(json!({"private":"parent-only-secret"}));
    let parent = runtime.start(request.clone()).await.unwrap();
    let child = until_children(&runtime, &parent.id, 1).await.remove(0);
    until_status(&runtime, &parent.id, RunStatus::Waiting).await;
    assert_eq!(transport.submits.load(Ordering::SeqCst), 0);
    assert!(!child.applied);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, remote_registry(&binding)).await.unwrap();
    runtime
        .set_delegation_transport(transport.clone())
        .await
        .unwrap();
    transport.online.store(true, Ordering::SeqCst);
    assert_eq!(runtime.start(request.clone()).await.unwrap().id, parent.id);
    until_receipt(&runtime, &parent.id, &child.id, Some(&transport)).await;
    transport.online.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let child = runtime
                .child_invocations(&parent.id)
                .await
                .unwrap()
                .remove(0);
            if !child.observable {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_ne!(
        runtime.get_run(&parent.id).await.unwrap().status,
        RunStatus::OutcomeUnknown
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, remote_registry(&binding)).await.unwrap();
    runtime
        .set_delegation_transport(transport.clone())
        .await
        .unwrap();
    assert_eq!(runtime.start(request).await.unwrap().id, parent.id);
    *transport.status.lock().unwrap() = RunStatus::Success;
    transport.online.store(true, Ordering::SeqCst);
    let completed = until_status(&runtime, &parent.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!("remote done")));
    assert_eq!(transport.submits.load(Ordering::SeqCst), 1);
    let children = runtime.child_invocations(&parent.id).await.unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].id, child.id);
    assert!(children[0].applied);
    assert_eq!(runtime.list_runs(None).await.unwrap().len(), 1);
    {
        let submitted = transport.requests.lock().unwrap();
        assert!(submitted.values().all(|request| request.input == "task"));
        assert!(submitted.values().all(|request| {
            !serde_json::to_string(request)
                .unwrap()
                .contains("parent-only-secret")
        }));
    }
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn parent_cancel_waits_for_remote_fact_and_preserves_completed_child() {
    let dir = tempfile::tempdir().unwrap();
    let transport = Arc::new(RemoteStub::new());
    let runtime = Runtime::open(
        dir.path().join("cancel.sqlite"),
        remote_registry(&transport.binding()),
    )
    .await
    .unwrap();
    runtime
        .set_delegation_transport(transport.clone())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let parent = runtime
        .start(StartRun::new(
            "cancel-parent",
            thread.id,
            Target::new(TargetKind::Workflow, "remote"),
            json!("task"),
        ))
        .await
        .unwrap();
    let child = until_children(&runtime, &parent.id, 1).await.remove(0);
    until_receipt(&runtime, &parent.id, &child.id, Some(&transport)).await;
    transport.online.store(false, Ordering::SeqCst);
    let parent = runtime.cancel(&parent.id).await.unwrap();
    assert!(matches!(
        parent.status,
        RunStatus::Waiting | RunStatus::Running
    ));
    let children = runtime.child_invocations(&parent.id).await.unwrap();
    assert!(children[0].cancel_requested);
    assert!(!children[0].applied);
    assert_ne!(
        runtime.get_run(&parent.id).await.unwrap().status,
        RunStatus::Canceled
    );
    // Cancellation races with a completed fact; canceling the parent must not erase the child's success.
    *transport.status.lock().unwrap() = RunStatus::Success;
    transport.online.store(true, Ordering::SeqCst);
    until_status(&runtime, &parent.id, RunStatus::Canceled).await;
    let node = runtime.nodes(&parent.id).await.unwrap().remove(0);
    assert_eq!(node.status, NodeStatus::Success);
    assert_eq!(node.output, Some(json!("remote done")));
    assert!(runtime.child_invocations(&parent.id).await.unwrap()[0].applied);
    assert_eq!(transport.submits.load(Ordering::SeqCst), 1);
    // An already in-flight observation may return success before a cancel RPC is needed.
    assert!(runtime.child_invocations(&parent.id).await.unwrap()[0].cancel_requested);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn child_unknown_drains_started_sibling_and_later_reconciles() {
    let dir = tempfile::tempdir().unwrap();
    let transport = Arc::new(RemoteStub::new());
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let tool_started = started.clone();
    let tool_release = release.clone();
    let tool_effects = effects.clone();
    registry
        .register_async_tool::<String, String, _, _>(
            "sibling",
            "1",
            false,
            move |context, value| {
                let started = tool_started.clone();
                let release = tool_release.clone();
                let effects = tool_effects.clone();
                async move {
                    started.notify_one();
                    release.notified().await;
                    assert!(!context.is_cancelled());
                    effects.fetch_add(1, Ordering::SeqCst);
                    Ok(value)
                }
            },
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "parallel",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                branches: vec![
                    WorkflowNode::delegate("remote", transport.binding()),
                    WorkflowNode::tool("sibling", "sibling"),
                ],
                max_concurrency: 2,
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("unknown.sqlite"), registry)
        .await
        .unwrap();
    runtime
        .set_delegation_transport(transport.clone())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let parent = runtime
        .start(StartRun::new(
            "unknown-parent",
            thread.id,
            Target::new(TargetKind::Workflow, "parallel"),
            json!("task"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(12), started.notified())
        .await
        .unwrap();
    let child = until_children(&runtime, &parent.id, 1).await.remove(0);
    until_receipt(&runtime, &parent.id, &child.id, Some(&transport)).await;
    *transport.status.lock().unwrap() = RunStatus::OutcomeUnknown;
    until_status(&runtime, &parent.id, RunStatus::OutcomeUnknown).await;
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if runtime.nodes(&parent.id).await.unwrap().iter().any(|node| {
                node.key.node_path == ["root", "sibling"] && node.status == NodeStatus::Success
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert!(!runtime.child_invocations(&parent.id).await.unwrap()[0].applied);
    *transport.status.lock().unwrap() = RunStatus::Success;
    let completed = until_status(&runtime, &parent.id, RunStatus::Success).await;
    assert_eq!(
        completed.output,
        Some(json!({"remote":"remote done","sibling":"task"}))
    );
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(transport.submits.load(Ordering::SeqCst), 1);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn parent_unknown_queries_unaccepted_child_without_resubmit_until_resolved() {
    let dir = tempfile::tempdir().unwrap();
    let transport = Arc::new(SubmitBarrier::new());
    let fail_sibling = Arc::new(tokio::sync::Notify::new());
    let sibling_call = Arc::new(Mutex::new(None::<String>));
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let tool_failure = fail_sibling.clone();
    let tool_call = sibling_call.clone();
    let tool_effects = effects.clone();
    registry
        .register_async_tool::<String, String, _, _>("sibling", "1", false, move |context, _| {
            let failure = tool_failure.clone();
            let call = tool_call.clone();
            let effects = tool_effects.clone();
            async move {
                *call.lock().unwrap() = Some(context.tool_call_id().into());
                effects.fetch_add(1, Ordering::SeqCst);
                failure.notified().await;
                Err(ruza::Error::Internal(
                    "test tool effect pending manual verification".into(),
                ))
            }
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "unaccepted",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                branches: vec![
                    WorkflowNode::delegate("remote", transport.remote.binding()),
                    WorkflowNode::tool("sibling", "sibling"),
                ],
                max_concurrency: 2,
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("unaccepted.sqlite"), registry)
        .await
        .unwrap();
    runtime
        .set_delegation_transport(transport.clone())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let parent = runtime
        .start(StartRun::new(
            "unaccepted-parent",
            thread.id,
            Target::new(TargetKind::Workflow, "unaccepted"),
            json!("task"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(12), transport.entered.notified())
        .await
        .unwrap();
    let child = runtime
        .child_invocations(&parent.id)
        .await
        .unwrap()
        .remove(0);
    assert!(child.may_have_submitted);
    assert!(child.snapshot.is_none());
    assert_eq!(transport.attempts(), 1);
    assert_eq!(transport.remote.submits.load(Ordering::SeqCst), 0);

    fail_sibling.notify_one();
    until_status(&runtime, &parent.id, RunStatus::OutcomeUnknown).await;
    let queries = transport.queries.load(Ordering::SeqCst);
    transport.release.notify_one();
    // Observe several full reconciliation rounds instead of asserting only in the instant before a resend.
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            assert_eq!(
                transport.attempts(),
                1,
                "must not resend Submit when parent run is unknown"
            );
            if transport.queries.load(Ordering::SeqCst) >= queries + 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        runtime.get_run(&parent.id).await.unwrap().status,
        RunStatus::OutcomeUnknown
    );
    let pending = runtime
        .child_invocations(&parent.id)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(pending.id, child.id);
    assert!(pending.may_have_submitted);
    assert!(!pending.applied);
    assert!(pending.snapshot.is_none());
    assert_eq!(transport.remote.submits.load(Ordering::SeqCst), 0);

    *transport.remote.status.lock().unwrap() = RunStatus::Success;
    let call_id = ruza::CallId::from(sibling_call.lock().unwrap().clone().unwrap());
    runtime
        .resolve(
            &parent.id,
            &call_id,
            ruza::Resolution::Completed {
                output: json!("reconciled"),
            },
        )
        .await
        .unwrap();
    let completed = until_status(&runtime, &parent.id, RunStatus::Success).await;
    assert_eq!(
        completed.output,
        Some(json!({"remote":"remote done","sibling":"reconciled"}))
    );
    let children = runtime.child_invocations(&parent.id).await.unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].id, child.id);
    assert!(children[0].applied);
    {
        let attempts = transport.submit_attempts.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[0], attempts[1]);
        assert_eq!(attempts[1].key.invocation_id, child.id);
    }
    assert_eq!(transport.remote.submits.load(Ordering::SeqCst), 1);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}
