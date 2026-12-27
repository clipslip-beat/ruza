use ruza::{
    Event, NodeInstance, NodeKey, NodeKind, NodeStatus, Run, RunStatus, Target, TargetKind,
    observability::{SpanStatus, TraceProjection},
};
use serde_json::json;

#[test]
fn replay_preserves_identity_and_omits_private_data() {
    let run = Run {
        id: "run".into(),
        thread_id: "thread".into(),
        target: Target::new(TargetKind::Agent, "agent"),
        status: RunStatus::Success,
        finish_reason: None,
        suspended: vec![],
        suspend_payload: None,
        last_seq: 3,
        input: json!("secret prompt"),
        output: Some(json!("secret output")),
        error: None,
        pending_approvals: vec![],
        unknown_calls: vec![],
        created_at: "1".into(),
        updated_at: "4".into(),
    };
    let node = NodeInstance {
        id: "node".into(),
        key: NodeKey {
            run_id: run.id.clone(),
            node_path: vec!["root".into()],
            iteration_path: vec![],
        },
        kind: NodeKind::Agent,
        status: NodeStatus::Success,
        revision: 1,
        input: json!("secret input"),
        output: None,
        error: None,
        created_at: "1".into(),
        updated_at: "4".into(),
    };
    let event = |seq, kind: &str, payload| Event {
        id: format!("evt_{}_{seq}", run.id),
        run_id: run.id.clone(),
        seq,
        created_at: seq.to_string(),
        event_type: kind.into(),
        from: "AGENT".into(),
        payload,
    };
    let events = vec![
        event(
            1,
            "step-start",
            json!({"node_instance_id":"node", "attempt_id":"model-attempt"}),
        ),
        event(
            2,
            "step-finish",
            json!({"node_instance_id":"node", "attempt_id":"model-attempt", "usage":{"input_tokens":12,"provider_body":"secret"}}),
        ),
        event(
            3,
            "tool-call",
            json!({"node_instance_id":"node", "attempt_id":"tool-attempt", "tool_call_id":"call", "args":"secret"}),
        ),
    ];
    let first = TraceProjection::from_committed(&run, std::slice::from_ref(&node), &events);
    assert_eq!(
        first,
        TraceProjection::from_committed(&run, &[node], &events)
    );
    let model = first.spans.iter().find(|s| s.kind == "model").unwrap();
    assert_eq!(model.status, SpanStatus::Completed);
    assert_eq!(model.usage, Some(json!({"input_tokens":12})));
    let tool = first.spans.iter().find(|s| s.kind == "tool").unwrap();
    assert_eq!(tool.status, SpanStatus::Running);
    assert_eq!(tool.usage, None);
    assert_eq!(tool.parent_span_id, model.parent_span_id);
    assert!(!serde_json::to_string(&first).unwrap().contains("secret"));
}

#[tokio::test]
async fn runtime_trace_projects_committed_workflow() {
    use ruza::{Registry, Runtime, StartRun, Workflow, WorkflowNode};
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::tool("step", "echo"),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "request",
            thread.id,
            Target::new(TargetKind::Workflow, "flow"),
            json!("secret"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if runtime.get_run(&run.id).await.unwrap().status == RunStatus::Success {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let trace = runtime.trace(&run.id).await.unwrap();
    assert_eq!(trace.spans[0].status, SpanStatus::Completed);
    let tool = trace.spans.iter().find(|span| span.kind == "tool").unwrap();
    assert_eq!(tool.status, SpanStatus::Completed);
    assert!(
        trace
            .spans
            .iter()
            .any(|span| Some(&span.span_id) == tool.parent_span_id.as_ref())
    );
    assert_eq!(tool.usage, None);
    assert!(!serde_json::to_string(&trace).unwrap().contains("secret"));
    assert_eq!(trace, runtime.trace(&run.id).await.unwrap());
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn otlp_http_receiver_decodes_trace_and_failure_does_not_change_run() {
    use axum::{Router, body::Bytes, extract::State, routing::post};
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use prost::Message;
    use ruza::{Registry, Runtime, StartRun, Workflow, WorkflowNode};
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::tool("step", "echo"),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "request",
            thread.id,
            Target::new(TargetKind::Workflow, "flow"),
            json!("secret"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if runtime.get_run(&run.id).await.unwrap().status == RunStatus::Success {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let trace = runtime.trace(&run.id).await.unwrap();
    // When explicitly configured, the same real run can verify a local official Collector.
    if let Ok(endpoint) = std::env::var("RUZA_TEST_OTEL_COLLECTOR") {
        let report = trace.export_otlp(&endpoint).await.unwrap();
        assert!(report.exported > 0);
        assert_eq!(report.skipped_open, 0);
    }
    let (sender, receiver) = tokio::sync::oneshot::channel::<Bytes>();
    let sender = std::sync::Arc::new(tokio::sync::Mutex::new(Some(sender)));
    let app = Router::new()
        .route(
            "/v1/traces",
            post(
                |State(sender): State<
                    std::sync::Arc<tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<Bytes>>>>,
                >,
                 body: Bytes| async move {
                    if let Some(sender) = sender.lock().await.take() {
                        let _ = sender.send(body);
                    }
                },
            ),
        )
        .with_state(sender);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    trace
        .export_otlp(&format!("http://{address}/v1/traces"))
        .await
        .unwrap();
    let body = receiver.await.unwrap();
    assert!(!body.windows(6).any(|part| part == b"secret"));
    let request = ExportTraceServiceRequest::decode(body).unwrap();
    let spans: Vec<_> = request
        .resource_spans
        .iter()
        .flat_map(|r| &r.scope_spans)
        .flat_map(|s| &s.spans)
        .collect();
    assert_eq!(spans.len(), trace.spans.len());
    assert!(spans.iter().any(|s| !s.parent_span_id.is_empty()));
    server.abort();
    assert!(
        trace
            .export_otlp(&format!("http://{address}/v1/traces"))
            .await
            .is_err()
    );
    assert_eq!(
        runtime.get_run(&run.id).await.unwrap().status,
        RunStatus::Success
    );
}

#[tokio::test]
async fn runtime_trace_keeps_unknown_attempt_open() {
    use ruza::{Registry, Runtime, StartRun, Workflow, WorkflowNode};
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("unknown", "1", false, |_, _| {
            Err(ruza::Error::Internal("private error".into()))
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::tool("step", "unknown"),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "request",
            thread.id,
            Target::new(TargetKind::Workflow, "flow"),
            json!("secret"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if runtime.get_run(&run.id).await.unwrap().status == RunStatus::OutcomeUnknown {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let trace = runtime.trace(&run.id).await.unwrap();
    let tool = trace.spans.iter().find(|span| span.kind == "tool").unwrap();
    assert_eq!(tool.status, SpanStatus::OutcomeUnknown);
    assert_eq!(tool.end, None);
    assert!(
        !serde_json::to_string(&trace)
            .unwrap()
            .contains("private error")
    );
}

#[tokio::test]
async fn runtime_trace_preserves_failed_and_cancelled_status() {
    use ruza::{Registry, Runtime, StartRun, Workflow, WorkflowNode};
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("fail", "1", false, |_, _| {
            Err(ruza::Error::KnownToolFailure {
                code: ruza::ErrorCode::custom("failure"),
                message: "private failure".into(),
                retryable: false,
            })
        })
        .unwrap();
    registry
        .register_tool::<String, String, _>("approval", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "failure",
            "1",
            WorkflowNode::tool("step", "fail"),
        ))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "cancel",
            "1",
            WorkflowNode::tool("step", "approval"),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    for (flow, desired) in [
        ("failure", RunStatus::Failed),
        ("cancel", RunStatus::Suspended),
    ] {
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                flow,
                thread.id,
                Target::new(TargetKind::Workflow, flow),
                json!("secret"),
            ))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if runtime.get_run(&run.id).await.unwrap().status == desired {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        if flow == "cancel" {
            runtime.cancel(&run.id).await.unwrap();
        }
        let trace = runtime.trace(&run.id).await.unwrap();
        assert_eq!(
            trace.spans[0].status,
            if flow == "failure" {
                SpanStatus::Failed
            } else {
                SpanStatus::Cancelled
            }
        );
        assert!(trace.spans[0].end.is_some());
        assert!(
            !serde_json::to_string(&trace)
                .unwrap()
                .contains("private failure")
        );
    }
}

#[test]
fn unfinished_model_attempt_follows_failed_or_cancelled_node() {
    for (node_status, expected) in [
        (NodeStatus::Failed, SpanStatus::Failed),
        (NodeStatus::Canceled, SpanStatus::Cancelled),
    ] {
        let run = Run {
            id: "run".into(),
            thread_id: "thread".into(),
            target: Target::new(TargetKind::Agent, "agent"),
            status: RunStatus::Running,
            finish_reason: None,
            suspended: vec![],
            suspend_payload: None,
            last_seq: 1,
            input: json!(null),
            output: None,
            error: None,
            pending_approvals: vec![],
            unknown_calls: vec![],
            created_at: "1".into(),
            updated_at: "3".into(),
        };
        let node = NodeInstance {
            id: "node".into(),
            key: NodeKey {
                run_id: run.id.clone(),
                node_path: vec!["root".into()],
                iteration_path: vec![],
            },
            kind: NodeKind::Agent,
            status: node_status,
            revision: 1,
            input: json!(null),
            output: None,
            error: None,
            created_at: "1".into(),
            updated_at: "3".into(),
        };
        let event = Event {
            id: format!("evt_{}_1", run.id),
            run_id: run.id.clone(),
            seq: 1,
            created_at: "2".into(),
            event_type: "step-start".into(),
            from: "AGENT".into(),
            payload: json!({"node_instance_id":"node","attempt_id":"attempt"}),
        };
        let trace = TraceProjection::from_committed(&run, &[node], &[event]);
        let model = trace.spans.iter().find(|s| s.kind == "model").unwrap();
        assert_eq!(model.status, expected);
        assert_eq!(model.end.as_deref(), Some("3"));
    }
}

#[test]
fn suspended_wait_node_remains_open() {
    let run = Run {
        id: "run".into(),
        thread_id: "thread".into(),
        target: Target::new(TargetKind::Workflow, "flow"),
        status: RunStatus::Suspended,
        finish_reason: None,
        suspended: vec![],
        suspend_payload: None,
        last_seq: 0,
        input: json!(null),
        output: None,
        error: None,
        pending_approvals: vec![],
        unknown_calls: vec![],
        created_at: "1".into(),
        updated_at: "2".into(),
    };
    let node = NodeInstance {
        id: "wait".into(),
        key: NodeKey {
            run_id: run.id.clone(),
            node_path: vec!["wait".into()],
            iteration_path: vec![],
        },
        kind: NodeKind::Wait,
        status: NodeStatus::Suspended,
        revision: 1,
        input: json!(null),
        output: None,
        error: None,
        created_at: "1".into(),
        updated_at: "2".into(),
    };
    let trace = TraceProjection::from_committed(&run, &[node], &[]);
    assert_eq!(trace.spans[0].status, SpanStatus::Suspended);
    assert!(trace.spans[0].end.is_none());
    let wait = trace
        .spans
        .iter()
        .find(|span| span.kind == "node.wait")
        .unwrap();
    assert_eq!(wait.status, SpanStatus::Suspended);
    assert!(wait.end.is_none());
}

#[test]
fn waiting_approval_span_transitions_and_omits_private_arguments() {
    let mut run = Run {
        id: "run-approval".into(),
        thread_id: "thread".into(),
        target: Target::new(TargetKind::Agent, "agent"),
        status: RunStatus::Suspended,
        finish_reason: None,
        suspended: vec![],
        suspend_payload: None,
        last_seq: 1,
        input: json!("private-prompt"),
        output: None,
        error: None,
        pending_approvals: vec![],
        unknown_calls: vec![],
        created_at: "2026-11-18T00:00:01Z".into(),
        updated_at: "2026-11-18T00:00:02Z".into(),
    };
    let node = NodeInstance {
        id: "node-1".into(),
        key: NodeKey {
            run_id: run.id.clone(),
            node_path: vec!["root".into()],
            iteration_path: vec![],
        },
        kind: NodeKind::Agent,
        status: NodeStatus::Suspended,
        revision: 1,
        input: json!("private-input"),
        output: None,
        error: None,
        created_at: "2026-11-18T00:00:01Z".into(),
        updated_at: "2026-11-18T00:00:02Z".into(),
    };
    let make_event = |seq: u64, kind: &str, payload| Event {
        id: format!("evt_{}_{seq}", run.id),
        run_id: run.id.clone(),
        seq,
        created_at: format!("2026-11-18T00:00:0{seq}Z"),
        event_type: kind.into(),
        from: "AGENT".into(),
        payload,
    };
    let pending_approval = make_event(
        1,
        "tool-call-approval",
        json!({
            "node_instance_id": "node-1",
            "tool_call_id": "call-1",
            "tool_name": "deploy",
            "args": { "secret": "private-arg" }
        }),
    );
    let pending = TraceProjection::from_committed(
        &run,
        std::slice::from_ref(&node),
        std::slice::from_ref(&pending_approval),
    );
    let node_span = pending
        .spans
        .iter()
        .find(|span| span.kind == "node.agent")
        .unwrap();
    let tool = pending
        .spans
        .iter()
        .find(|span| span.kind == "tool")
        .unwrap();
    assert_eq!(tool.status, SpanStatus::WaitingApproval);
    assert!(tool.end.is_none());
    assert_eq!(tool.call_id.as_deref(), Some("call-1"));
    assert_eq!(tool.tool_name.as_deref(), Some("deploy"));
    assert_eq!(tool.parent_span_id.as_ref(), Some(&node_span.span_id));
    assert!(
        !serde_json::to_string(&pending)
            .unwrap()
            .contains("private-arg")
    );

    run.last_seq = 2;
    let approved = make_event(
        2,
        "ruza-approval-decided",
        json!({
            "approval": {
                "call_id": "call-1",
                "tool_id": "deploy",
                "status": "approved",
                "input": { "secret": "private-arg" }
            }
        }),
    );
    let approved_events = [pending_approval.clone(), approved.clone()];
    let approved_trace =
        TraceProjection::from_committed(&run, std::slice::from_ref(&node), &approved_events);
    let approved_tool = approved_trace
        .spans
        .iter()
        .find(|span| span.kind == "tool")
        .unwrap();
    assert_eq!(approved_tool.status, SpanStatus::Pending);
    assert!(approved_tool.end.is_none());

    run.status = RunStatus::Success;
    run.last_seq = 4;
    let started = make_event(
        3,
        "tool-call",
        json!({
            "node_instance_id": "node-1",
            "attempt_id": "att-1",
            "tool_call_id": "call-1",
            "tool_name": "deploy",
            "args": { "secret": "private-arg" }
        }),
    );
    let finished = make_event(
        4,
        "tool-result",
        json!({
            "tool_call_id": "call-1",
            "result": "private-result",
            "error": null
        }),
    );
    let all_events = [pending_approval.clone(), approved, started, finished];
    let completed = TraceProjection::from_committed(&run, std::slice::from_ref(&node), &all_events);
    let tool_spans: Vec<_> = completed
        .spans
        .iter()
        .filter(|span| span.kind == "tool")
        .collect();
    assert_eq!(tool_spans.len(), 1);
    assert_eq!(tool_spans[0].status, SpanStatus::Completed);
    assert_eq!(tool_spans[0].attempt_id.as_deref(), Some("att-1"));
    assert_eq!(tool_spans[0].tool_name.as_deref(), Some("deploy"));
    assert_eq!(tool_spans[0].end.as_deref(), Some("2026-11-18T00:00:04Z"));
    let completed_json = serde_json::to_string(&completed).unwrap();
    assert!(!completed_json.contains("private-arg"));
    assert!(!completed_json.contains("private-result"));

    run.status = RunStatus::Suspended;
    run.last_seq = 2;
    let decided_rejected = make_event(
        2,
        "ruza-approval-decided",
        json!({
            "approval": {
                "call_id": "call-1",
                "tool_id": "deploy",
                "status": "rejected",
                "reason": "private-rejection"
            }
        }),
    );
    let rejected_events = [pending_approval, decided_rejected];
    let rejected = TraceProjection::from_committed(&run, &[node], &rejected_events);
    let rejected_tool = rejected
        .spans
        .iter()
        .find(|span| span.kind == "tool")
        .unwrap();
    assert_eq!(rejected_tool.status, SpanStatus::Failed);
    assert_eq!(rejected_tool.end.as_deref(), Some("2026-11-18T00:00:02Z"));
    assert!(
        !serde_json::to_string(&rejected)
            .unwrap()
            .contains("private-rejection")
    );
}

#[tokio::test]
async fn runtime_trace_projects_waiting_approval_and_approved_completion() {
    use ruza::{Registry, Runtime, StartRun, Workflow, WorkflowNode};
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("gate", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "gated",
            "1",
            WorkflowNode::tool("step", "gate"),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "req-gated",
            thread.id,
            Target::new(TargetKind::Workflow, "gated"),
            json!("secret-payload"),
        ))
        .await
        .unwrap();
    let suspended = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::Suspended {
                break current;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let waiting_trace = runtime.trace(&run.id).await.unwrap();
    let waiting_tool = waiting_trace
        .spans
        .iter()
        .find(|span| span.kind == "tool")
        .unwrap();
    assert_eq!(waiting_tool.status, SpanStatus::WaitingApproval);
    assert_eq!(waiting_tool.tool_name.as_deref(), Some("gate"));
    assert!(waiting_tool.end.is_none());
    let tool_node = waiting_trace
        .spans
        .iter()
        .find(|span| span.kind == "node.tool")
        .unwrap();
    assert_eq!(
        waiting_tool.parent_span_id.as_ref(),
        Some(&tool_node.span_id)
    );
    assert!(
        !serde_json::to_string(&waiting_trace)
            .unwrap()
            .contains("secret-payload")
    );

    runtime
        .approve_tool_call(&run.id, &suspended.pending_approvals[0].call_id)
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if runtime.get_run(&run.id).await.unwrap().status == RunStatus::Success {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let done_trace = runtime.trace(&run.id).await.unwrap();
    let done_tools: Vec<_> = done_trace
        .spans
        .iter()
        .filter(|span| span.kind == "tool")
        .collect();
    assert_eq!(done_tools.len(), 1);
    assert_eq!(done_tools[0].status, SpanStatus::Completed);
    assert_eq!(done_tools[0].tool_name.as_deref(), Some("gate"));
    assert!(done_tools[0].end.is_some());

    runtime
        .shutdown(std::time::Duration::from_secs(3))
        .await
        .unwrap();
}

#[test]
fn deep_and_wide_node_hierarchy_projects_exact_parents() {
    let run = Run {
        id: "hierarchy".into(),
        thread_id: "thread".into(),
        target: Target::new(TargetKind::Workflow, "flow"),
        status: RunStatus::Success,
        finish_reason: None,
        suspended: vec![],
        suspend_payload: None,
        last_seq: 0,
        input: json!(null),
        output: Some(json!(null)),
        error: None,
        pending_approvals: vec![],
        unknown_calls: vec![],
        created_at: "2026-11-18T00:00:01Z".into(),
        updated_at: "2026-11-18T00:00:09Z".into(),
    };

    let depth = 64usize;
    let width = 512u32;
    let mut nodes = Vec::with_capacity(depth + width as usize + 2);
    for d in 0..depth {
        let path: Vec<String> = (0..=d).map(|k| format!("step-{k}")).collect();
        nodes.push(NodeInstance {
            id: format!("chain-{d}"),
            key: NodeKey {
                run_id: run.id.clone(),
                node_path: path,
                iteration_path: vec![],
            },
            kind: if d + 1 == depth {
                NodeKind::ForEach
            } else {
                NodeKind::Sequence
            },
            status: NodeStatus::Success,
            revision: 1,
            input: json!(null),
            output: Some(json!(null)),
            error: None,
            created_at: "2026-11-18T00:00:01Z".into(),
            updated_at: "2026-11-18T00:00:09Z".into(),
        });
    }

    let deepest_path = nodes[depth - 1].key.node_path.clone();
    for item in 0..width {
        let mut path = deepest_path.clone();
        path.push("item".into());
        nodes.push(NodeInstance {
            id: format!("wide-{item}"),
            key: NodeKey {
                run_id: run.id.clone(),
                node_path: path,
                iteration_path: vec![item],
            },
            kind: NodeKind::DoUntil,
            status: NodeStatus::Success,
            revision: 1,
            input: json!(null),
            output: Some(json!(null)),
            error: None,
            created_at: "2026-11-18T00:00:01Z".into(),
            updated_at: "2026-11-18T00:00:09Z".into(),
        });
    }

    let mut nested_path = deepest_path.clone();
    nested_path.push("item".into());
    nested_path.push("sub".into());
    nodes.push(NodeInstance {
        id: "nested-7-3".into(),
        key: NodeKey {
            run_id: run.id.clone(),
            node_path: nested_path,
            iteration_path: vec![7, 3],
        },
        kind: NodeKind::Tool,
        status: NodeStatus::Success,
        revision: 1,
        input: json!(null),
        output: Some(json!(null)),
        error: None,
        created_at: "2026-11-18T00:00:01Z".into(),
        updated_at: "2026-11-18T00:00:09Z".into(),
    });

    let mut gapped_path = deepest_path;
    gapped_path.push("item".into());
    gapped_path.push("unmaterialized".into());
    gapped_path.push("leaf".into());
    nodes.push(NodeInstance {
        id: "gapped-7-9".into(),
        key: NodeKey {
            run_id: run.id.clone(),
            node_path: gapped_path,
            iteration_path: vec![7, 9],
        },
        kind: NodeKind::Tool,
        status: NodeStatus::Success,
        revision: 1,
        input: json!(null),
        output: Some(json!(null)),
        error: None,
        created_at: "2026-11-18T00:00:01Z".into(),
        updated_at: "2026-11-18T00:00:09Z".into(),
    });

    let trace = TraceProjection::from_committed(&run, &nodes, &[]);
    let root_span_id = trace.spans[0].span_id.clone();
    let by_node: std::collections::HashMap<&str, _> = trace
        .spans
        .iter()
        .filter_map(|span| span.node_instance_id.as_deref().map(|id| (id, span)))
        .collect();

    assert_eq!(
        by_node["chain-0"].parent_span_id.as_deref(),
        Some(root_span_id.as_str())
    );
    for d in 1..depth {
        let child_key = format!("chain-{d}");
        let parent_key = format!("chain-{}", d - 1);
        assert_eq!(
            by_node[child_key.as_str()].parent_span_id.as_deref(),
            Some(by_node[parent_key.as_str()].span_id.as_str())
        );
    }
    let fanout_parent = by_node["chain-63"].span_id.as_str();
    for item in 0..width {
        let key = format!("wide-{item}");
        assert_eq!(
            by_node[key.as_str()].parent_span_id.as_deref(),
            Some(fanout_parent)
        );
    }
    let wide_7_span = by_node["wide-7"].span_id.as_str();
    assert_eq!(
        by_node["nested-7-3"].parent_span_id.as_deref(),
        Some(wide_7_span)
    );
    assert_eq!(
        by_node["gapped-7-9"].parent_span_id.as_deref(),
        Some(wide_7_span)
    );
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn otlp_export_with_options_sets_service_name_and_headers_safely() {
    use axum::{Router, body::Bytes, extract::State, http::HeaderMap, routing::post};
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use prost::Message;
    use ruza::{Registry, Runtime, StartRun, Workflow, WorkflowNode};
    use std::sync::Arc;
    use tokio::sync::{Mutex, oneshot};

    let options = ruza::observability::ExportOptions::new()
        .with_service_name("ruza-test-service")
        .with_header("authorization", "Bearer private-otlp-token");
    assert!(!format!("{options:?}").contains("private-otlp-token"));

    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::tool("step", "echo"),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "req-otel-options",
            thread.id,
            Target::new(TargetKind::Workflow, "flow"),
            json!("secret"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if runtime.get_run(&run.id).await.unwrap().status == RunStatus::Success {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let trace = runtime.trace(&run.id).await.unwrap();

    type SharedSender = Arc<Mutex<Option<oneshot::Sender<(HeaderMap, Bytes)>>>>;
    async fn capture(State(sender): State<SharedSender>, headers: HeaderMap, body: Bytes) {
        if let Some(sender) = sender.lock().await.take() {
            let _ = sender.send((headers, body));
        }
    }

    let (sender, receiver) = oneshot::channel();
    let sender = Arc::new(Mutex::new(Some(sender)));
    let app = Router::new()
        .route("/v1/traces", post(capture))
        .with_state(sender);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let report = trace
        .export_otlp_with_options(&format!("http://{address}/v1/traces"), &options)
        .await
        .unwrap();
    assert_eq!(report.exported, trace.spans.len());
    assert_eq!(report.skipped_open, 0);

    let (headers, body) = receiver.await.unwrap();
    assert_eq!(
        headers.get("authorization").and_then(|v| v.to_str().ok()),
        Some("Bearer private-otlp-token")
    );
    assert!(!body.windows(6).any(|part| part == b"secret"));
    let request = ExportTraceServiceRequest::decode(body).unwrap();
    let has_service = request
        .resource_spans
        .iter()
        .filter_map(|rs| rs.resource.as_ref())
        .flat_map(|res| &res.attributes)
        .any(|kv| {
            kv.key == "service.name" && format!("{:?}", kv.value).contains("ruza-test-service")
        });
    assert!(has_service);

    server.abort();
    runtime
        .shutdown(std::time::Duration::from_secs(3))
        .await
        .unwrap();
}
