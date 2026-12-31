//! Transport-stub contracts; these tests do not claim real-provider or network acceptance.
#[allow(dead_code)]
#[path = "support/guardrail_fixture.rs"]
mod fixture;

use futures::future::BoxFuture;
use ruza::delegation::{
    AcceptanceReceipt, AgentAddress, ChildSnapshot, DelegateBinding, DelegationRequest,
    DelegationResponse, DelegationTransport, DelegationTransportError, NodeIdentity, SubmitRequest,
    WorkspaceIdentity,
};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, RunStatus, Runtime,
    ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn binding() -> DelegateBinding {
    DelegateBinding {
        alias: "worker".into(),
        address: AgentAddress::Remote {
            node: NodeIdentity {
                public_key: "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
                    .into(),
                workspace: WorkspaceIdentity {
                    workspace_id: "remote-workspace".into(),
                    incarnation: "fixed-incarnation".into(),
                },
            },
            agent: DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "worker".into(),
                version: "7".into(),
            },
        },
        definition_hash: "b".repeat(64),
        max_steps: 3,
    }
}
fn carrier(binding: &DelegateBinding) -> DefinitionRef {
    let digest: String = Sha256::digest(serde_json::to_vec(&("launch", "1", binding)).unwrap())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    DefinitionRef {
        kind: DefinitionKind::Workflow,
        id: format!("__ruza_background_agent_{digest}"),
        version: "1".into(),
    }
}
fn registry(input: Value, hold: bool) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_background_agent("launch", "1", binding())
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("hold", "1", true, |_, input| Ok(input))
        .unwrap();
    let mut turns = vec![ScriptedTurn::tool_call("launch", "launch", input)];
    if hold {
        turns.push(ScriptedTurn::tool_call("hold", "hold", json!({})));
    }
    turns.push(ScriptedTurn::text("queued"));
    registry
        .register_agent(
            AgentDefinition::new("parent", "1", AgentModel::Scripted { turns })
                .with_tools(["launch", "hold"]),
        )
        .unwrap();
    registry
}

#[test]
fn invalid_bindings_and_conflicts_leave_registry_unchanged() {
    let mut invalid = vec![];
    let mut local = binding();
    local.address = AgentAddress::Local {
        agent: local.address.agent().clone(),
    };
    invalid.push(local);
    let mut wrong_kind = binding();
    if let AgentAddress::Remote { agent, .. } = &mut wrong_kind.address {
        agent.kind = DefinitionKind::Workflow;
    }
    invalid.push(wrong_kind);
    let mut preview = binding();
    if let AgentAddress::Remote { agent, .. } = &mut preview.address {
        agent.version = "preview-7".into();
    }
    invalid.push(preview);
    let mut unfrozen = binding();
    if let AgentAddress::Remote { node, .. } = &mut unfrozen.address {
        node.workspace.incarnation.clear();
    }
    invalid.push(unfrozen);
    let mut bad_key = binding();
    if let AgentAddress::Remote { node, .. } = &mut bad_key.address {
        node.public_key = "z".repeat(64);
    }
    invalid.push(bad_key);
    let mut long_workspace = binding();
    if let AgentAddress::Remote { node, .. } = &mut long_workspace.address {
        node.workspace.workspace_id = "x".repeat(257);
    }
    invalid.push(long_workspace);
    let mut bad_hash = binding();
    bad_hash.definition_hash.clear();
    invalid.push(bad_hash);
    for bad in invalid {
        let mut registry = Registry::new();
        assert!(
            registry
                .register_background_agent("launch", "1", bad)
                .is_err()
        );
        assert!(registry.catalog().tools.is_empty());
        assert!(registry.catalog().workflows.is_empty());
        registry
            .register_background_agent("launch", "1", binding())
            .unwrap();
    }
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("launch", "1", false, |_, value| Ok(value))
        .unwrap();
    let before = serde_json::to_value(registry.catalog()).unwrap();
    assert!(
        registry
            .register_background_agent("launch", "1", binding())
            .is_err()
    );
    assert_eq!(serde_json::to_value(registry.catalog()).unwrap(), before);
    // A failed staged registration must not reserve the hidden workflow version.
    registry
        .register_background_agent("other", "1", binding())
        .unwrap();
    let before = serde_json::to_value(registry.catalog()).unwrap();
    assert!(
        registry
            .register_background_agent("other", "1", binding())
            .is_err()
    );
    assert_eq!(serde_json::to_value(registry.catalog()).unwrap(), before);
}

#[tokio::test]
async fn internal_carrier_is_hidden_and_cannot_be_rebound_or_started() {
    let mut registry = registry(json!({"input":"work"}), false);
    let hidden = carrier(&binding());
    assert!(registry.catalog().workflows.is_empty());
    assert!(
        registry
            .register_background_workflow("escape", "1", hidden.clone())
            .is_err()
    );
    assert!(
        registry
            .register_workflow(Workflow::new(&hidden.id, "2", WorkflowNode::map("map", "")))
            .is_err()
    );
    assert!(
        registry
            .register_workflow(Workflow::new(
                "escape",
                "1",
                WorkflowNode::Workflow {
                    id: "nested".into(),
                    workflow_id: hidden.id.clone(),
                    version: "1".into()
                }
            ))
            .is_err()
    );
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("carrier.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    assert!(
        runtime
            .start(StartRun::new(
                "escape",
                &thread.id,
                Target::new(TargetKind::Workflow, &hidden.id).with_version("1"),
                json!("work")
            ))
            .await
            .is_err()
    );
    assert!(
        runtime
            .invoke_tool(
                "direct-launch",
                &thread.id,
                "launch",
                json!({"input":"work"})
            )
            .await
            .is_err()
    );
    let escaped = runtime
        .enqueue_task(ruza::harness::TaskSpec::new(
            "escape-task",
            hidden,
            json!("work"),
            chrono::Utc::now(),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let current = runtime.get_task(&escaped.id).await.unwrap();
            if current.enqueue_state == Some(ruza::harness::EnqueueState::Blocked) {
                assert!(current.run_id.is_none());
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

// Mode 0 waits, 1 returns unknown, 2 loses history, and 3 returns a known result.
struct Remote {
    mode: AtomicUsize,
    calls: Mutex<Vec<SubmitRequest>>,
    queries: AtomicUsize,
    known_results: AtomicUsize,
}
impl Remote {
    fn new(mode: usize) -> Self {
        Self {
            mode: AtomicUsize::new(mode),
            calls: Mutex::new(vec![]),
            queries: AtomicUsize::new(0),
            known_results: AtomicUsize::new(0),
        }
    }
    fn snapshot(&self, request: &SubmitRequest) -> ChildSnapshot {
        let status = match self.mode.load(Ordering::SeqCst) {
            1 => RunStatus::OutcomeUnknown,
            3 => RunStatus::Success,
            _ => RunStatus::Running,
        };
        if status == RunStatus::Success {
            self.known_results.fetch_add(1, Ordering::SeqCst);
        }
        ChildSnapshot {
            receipt: Some(AcceptanceReceipt {
                key: request.key.clone(),
                child_run_id: "remote-run".into(),
                child_thread_id: "remote-thread".into(),
                definition_hash: request.binding.definition_hash.clone(),
                accepted_seq: 1,
            }),
            canceled_before_acceptance: false,
            output: (status == RunStatus::Success).then(|| json!("late result")),
            unknown_call_ids: if status == RunStatus::OutcomeUnknown {
                vec!["unknown".into()]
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
impl DelegationTransport for Remote {
    fn local_peer(&self) -> String {
        "parent-peer".into()
    }
    fn request<'a>(
        &'a self,
        node: &'a NodeIdentity,
        operation: DelegationRequest,
    ) -> BoxFuture<'a, Result<DelegationResponse, DelegationTransportError>> {
        Box::pin(async move {
            let expected = binding();
            let AgentAddress::Remote { node: frozen, .. } = &expected.address else {
                unreachable!()
            };
            assert_eq!(node, frozen);
            if self.mode.load(Ordering::SeqCst) == 4 {
                self.queries.fetch_add(1, Ordering::SeqCst);
                return Err(DelegationTransportError::Rejected("unauthorized".into()));
            }
            match operation {
                DelegationRequest::Submit { request } => {
                    request.validate().unwrap();
                    assert_eq!(request.binding, expected);
                    assert_eq!(request.key.target, frozen.workspace);
                    self.calls.lock().unwrap().push(request.clone());
                    Ok(DelegationResponse::Snapshot {
                        snapshot: self.snapshot(&request),
                    })
                }
                DelegationRequest::Query { .. }
                | DelegationRequest::Observe { .. }
                | DelegationRequest::Cancel { .. } => {
                    self.queries.fetch_add(1, Ordering::SeqCst);
                    let Some(request) = self.calls.lock().unwrap().first().cloned() else {
                        return Ok(DelegationResponse::NotAccepted);
                    };
                    if self.mode.load(Ordering::SeqCst) == 2 {
                        return Ok(DelegationResponse::HistoryLost);
                    }
                    Ok(DelegationResponse::Snapshot {
                        snapshot: self.snapshot(&request),
                    })
                }
                _ => Err(DelegationTransportError::Rejected("unexpected".into())),
            }
        })
    }
}
async fn until<F: FnMut() -> bool>(mut predicate: F) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
async fn parent(runtime: &Runtime) -> ruza::Run {
    let thread = runtime.create_thread(None, None).await.unwrap();
    runtime
        .start(
            StartRun::new(
                "parent",
                thread.id,
                Target::new(TargetKind::Agent, "parent"),
                json!("start"),
            )
            .with_request_context(json!({"private":"not-forwarded"})),
        )
        .await
        .unwrap()
}
async fn wait_status(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if runtime.get_run(id).await.unwrap().status == status {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
async fn background(
    runtime: &Runtime,
    parent: &ruza::RunId,
) -> ruza::harness::BackgroundTaskRecord {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(record) = runtime
                .list_background_tasks(Some(parent))
                .await
                .unwrap()
                .into_iter()
                .find(|record| record.task.run_id.is_some())
            {
                break record;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn frozen_remote_binding_receives_actual_text_including_utf8_limit() {
    for input in [
        "actual text with \"quotes\" and 中文".to_string(),
        "中".repeat(5461) + "x",
    ] {
        let remote = Arc::new(Remote::new(0));
        let dir = tempfile::tempdir().unwrap();
        let mut registry = registry(json!({"input": input}), false);
        let mut replacement = binding();
        if let AgentAddress::Remote { agent, node } = &mut replacement.address {
            agent.version = "8".into();
            node.workspace.incarnation = "replacement-incarnation".into();
        }
        replacement.definition_hash = "c".repeat(64);
        registry
            .register_background_agent("launch", "2", replacement)
            .unwrap();
        let runtime = Runtime::open(dir.path().join("text.sqlite"), registry)
            .await
            .unwrap();
        runtime
            .set_delegation_transport(remote.clone())
            .await
            .unwrap();
        let parent = parent(&runtime).await;
        until(|| !remote.calls.lock().unwrap().is_empty()).await;
        assert_eq!(remote.calls.lock().unwrap()[0].input, input);
        assert_eq!(remote.calls.lock().unwrap().len(), 1);
        wait_status(&runtime, &parent.id, RunStatus::Success).await;
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}

#[tokio::test]
async fn invalid_model_arguments_never_create_background_work() {
    for input in [
        json!({"input": "中".repeat(5462)}),
        json!({"input":"x".repeat(16385)}),
        json!({"input": {"text":"wrong"}}),
        json!({"input":"work", "node":"attacker"}),
    ] {
        let remote = Arc::new(Remote::new(0));
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("invalid.sqlite"), registry(input, false))
            .await
            .unwrap();
        runtime
            .set_delegation_transport(remote.clone())
            .await
            .unwrap();
        let parent = parent(&runtime).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let run = runtime.get_run(&parent.id).await.unwrap();
                if matches!(run.status, RunStatus::Success | RunStatus::Failed) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            runtime
                .list_background_tasks(Some(&parent.id))
                .await
                .unwrap()
                .is_empty()
        );
        assert!(remote.calls.lock().unwrap().is_empty());
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}

#[tokio::test]
async fn unknown_or_lost_remote_history_cannot_resume_parent() {
    for mode in [1, 2] {
        let remote = Arc::new(Remote::new(mode));
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(
            dir.path().join("unknown.sqlite"),
            registry(json!({"input":"work"}), false),
        )
        .await
        .unwrap();
        runtime
            .set_delegation_transport(remote.clone())
            .await
            .unwrap();
        let parent = parent(&runtime).await;
        let task = background(&runtime, &parent.id).await;
        let child = task.task.run_id.as_ref().unwrap();
        wait_status(&runtime, &parent.id, RunStatus::Success).await;
        if mode == 1 {
            wait_status(&runtime, child, RunStatus::OutcomeUnknown).await;
        } else {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if runtime
                        .child_invocations(child)
                        .await
                        .unwrap()
                        .first()
                        .is_some_and(|invocation| invocation.history_lost)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            runtime
                .get_background_task(&task.task.id)
                .await
                .unwrap()
                .inbox_id
                .is_none()
        );
        assert!(
            runtime
                .list_thread_inbox(&parent.thread_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            runtime
                .list_runs(Some(&parent.thread_id))
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(remote.calls.lock().unwrap().len(), 1);
        if mode == 2 {
            assert!(runtime.child_invocations(child).await.unwrap()[0].history_lost);
        }
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}

#[tokio::test]
async fn cancel_parent_before_late_remote_result_never_wakes_continuation() {
    let remote = Arc::new(Remote::new(0));
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(
        dir.path().join("cancel.sqlite"),
        registry(json!({"input":"work"}), true),
    )
    .await
    .unwrap();
    runtime
        .set_delegation_transport(remote.clone())
        .await
        .unwrap();
    let parent = parent(&runtime).await;
    wait_status(&runtime, &parent.id, RunStatus::Suspended).await;
    let task = background(&runtime, &parent.id).await;
    until(|| !remote.calls.lock().unwrap().is_empty()).await;
    runtime.cancel(&parent.id).await.unwrap();
    remote.mode.store(3, Ordering::SeqCst);
    until(|| remote.known_results.load(Ordering::SeqCst) > 0).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let current = runtime.get_background_task(&task.task.id).await.unwrap();
            if current.inbox_id.is_some() {
                assert!(current.cancel_requested);
                assert!(current.continuation_run_id.is_none());
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        runtime.get_run(&parent.id).await.unwrap().status,
        RunStatus::Canceled
    );
    assert_eq!(
        runtime
            .list_runs(Some(&parent.thread_id))
            .await
            .unwrap()
            .len(),
        1
    );
    let inbox = runtime.list_thread_inbox(&parent.thread_id).await.unwrap();
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].status, ruza::harness::ThreadInboxStatus::Cancelled);
    assert!(inbox[0].run_id.is_none());
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn missing_tool_grant_or_nested_agent_cannot_launch_background_work() {
    for nested in [false, true] {
        let mut registry = registry(json!({"input":"work"}), false);
        let target = if nested {
            registry
                .register_workflow(Workflow::new(
                    "outer",
                    "1",
                    WorkflowNode::Agent {
                        id: "nested-agent".into(),
                        agent_id: "parent".into(),
                        version: "1".into(),
                    },
                ))
                .unwrap();
            Target::new(TargetKind::Workflow, "outer")
        } else {
            registry
                .register_agent(AgentDefinition::new(
                    "ungranted",
                    "1",
                    AgentModel::Scripted {
                        turns: vec![ScriptedTurn::tool_call(
                            "launch",
                            "launch",
                            json!({"input":"work"}),
                        )],
                    },
                ))
                .unwrap();
            Target::new(TargetKind::Agent, "ungranted")
        };
        let remote = Arc::new(Remote::new(0));
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("ungranted.sqlite"), registry)
            .await
            .unwrap();
        runtime
            .set_delegation_transport(remote.clone())
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new("ungranted", thread.id, target, json!("work")))
            .await
            .unwrap();
        wait_status(&runtime, &run.id, RunStatus::Failed).await;
        assert!(
            runtime
                .list_background_tasks(Some(&run.id))
                .await
                .unwrap()
                .is_empty()
        );
        assert!(remote.calls.lock().unwrap().is_empty());
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}

#[tokio::test]
async fn revoked_remote_permission_holds_result_until_same_invocation_is_observable_again() {
    let launch = fixture::sse("", Some(("launch-call", json!({"input":"work"}))), false)
        .replace("\"name\":\"effect\"", "\"name\":\"launch\"");
    let model = fixture::ModelFixture::start(vec![
        launch,
        fixture::sse("queued", None, false),
        fixture::sse("delivered", None, false),
    ])
    .await;
    let mut registry = Registry::new();
    registry
        .register_background_agent("launch", "1", binding())
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("parent", "1", fixture::model(&model.base)).with_tools(["launch"]),
        )
        .unwrap();
    let remote = Arc::new(Remote::new(0));
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("revoked.sqlite"), registry)
        .await
        .unwrap();
    runtime
        .set_delegation_transport(remote.clone())
        .await
        .unwrap();
    let parent = parent(&runtime).await;
    wait_status(&runtime, &parent.id, RunStatus::Success).await;
    let task = background(&runtime, &parent.id).await;
    let child = task.task.run_id.as_ref().unwrap();
    until(|| !remote.calls.lock().unwrap().is_empty()).await;
    let original = remote.calls.lock().unwrap()[0].clone();
    remote.mode.store(4, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let invocations = runtime.child_invocations(child).await.unwrap();
            if invocations
                .first()
                .is_some_and(|invocation| !invocation.observable && invocation.last_error.is_some())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        runtime
            .get_background_task(&task.task.id)
            .await
            .unwrap()
            .inbox_id
            .is_none()
    );
    assert!(
        runtime
            .list_thread_inbox(&parent.thread_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(model.requests.lock().unwrap().len(), 2);
    assert_eq!(remote.calls.lock().unwrap().len(), 1);
    remote.mode.store(3, Ordering::SeqCst);
    let continuation = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let current = runtime.get_background_task(&task.task.id).await.unwrap();
            if let Some(run) = current.continuation_run_id {
                break run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    wait_status(&runtime, &continuation, RunStatus::Success).await;
    assert_eq!(
        runtime.get_run(&continuation).await.unwrap().output,
        Some(json!("delivered"))
    );
    assert_eq!(
        runtime
            .list_thread_inbox(&parent.thread_id)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        runtime
            .list_runs(Some(&parent.thread_id))
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(model.requests.lock().unwrap().len(), 3);
    assert_eq!(*remote.calls.lock().unwrap(), vec![original]);
    let invocations = runtime.child_invocations(child).await.unwrap();
    assert!(invocations[0].applied);
    assert_eq!(
        invocations[0]
            .snapshot
            .as_ref()
            .unwrap()
            .receipt
            .as_ref()
            .unwrap()
            .child_run_id,
        "remote-run"
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}
