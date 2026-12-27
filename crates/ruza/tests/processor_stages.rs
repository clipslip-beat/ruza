use ruza::{
    Error,
    processors::{
        ProcessorContent, ProcessorContext, ProcessorMessage, ProcessorRef, ProcessorRegistry,
        ProcessorRequest, ProcessorRole, ProcessorSnapshot, ProcessorStage,
    },
};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

fn context(stage: ProcessorStage) -> ProcessorContext {
    ProcessorContext {
        run_id: "private-run".into(),
        node_instance_id: "node".into(),
        stage,
        request_context: json!({"secret":"private-context"}),
    }
}

fn request() -> ProcessorRequest {
    ProcessorRequest {
        instructions: "initial instructions".into(),
        messages: vec![
            ProcessorMessage {
                role: ProcessorRole::User,
                content: vec![ProcessorContent::Text {
                    text: "hello".into(),
                }],
            },
            ProcessorMessage {
                role: ProcessorRole::Assistant,
                content: vec![
                    ProcessorContent::Preserved {
                        id: "message:1:block:0".into(),
                    },
                    ProcessorContent::Text {
                        text: "tool narration".into(),
                    },
                ],
            },
        ],
    }
}

#[test]
fn legacy_registration_keeps_old_snapshot_and_skips_new_stages() {
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let mut registry = ProcessorRegistry::new();
    registry
        .register("legacy", "1", json!({}), move |_, value, _| {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    let references = [ProcessorRef::new("legacy", "1", Value::Null)];
    let snapshot = registry.snapshot(&references).unwrap();
    let prior =
        json!([{"reference":{"id":"legacy","version":"1","config":null},"config_schema":{}}]);
    assert_eq!(serde_json::to_value(&snapshot).unwrap(), prior);
    assert_eq!(
        serde_json::from_value::<Vec<ProcessorSnapshot>>(prior).unwrap(),
        snapshot
    );
    for stage in [ProcessorStage::InputStep, ProcessorStage::LlmRequest] {
        assert!(!registry.has_stage(&references, stage).unwrap());
        assert_eq!(
            registry
                .process_request_bounded(&context(stage), &references, request(), 4096)
                .unwrap(),
            request()
        );
    }
    for stage in [ProcessorStage::Input, ProcessorStage::Output] {
        assert!(registry.has_stage(&references, stage).unwrap());
        assert_eq!(
            registry
                .process(&context(stage), &references, json!("old value"))
                .unwrap(),
            json!("old value")
        );
    }
    assert_eq!(count.load(Ordering::SeqCst), 2);
}

#[test]
fn shared_pipeline_runs_only_declared_stages_in_reference_order() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut registry = ProcessorRegistry::new();
    for (id, stage) in [
        ("step-first", ProcessorStage::InputStep),
        ("request-only", ProcessorStage::LlmRequest),
        ("step-last", ProcessorStage::InputStep),
    ] {
        let seen = calls.clone();
        registry
            .register_stages(id, "1", [stage], json!({}), move |context, mut value, _| {
                seen.lock().unwrap().push((id, context.stage));
                let text = value["instructions"].as_str().unwrap();
                value["instructions"] = json!(format!("{text}/{id}"));
                Ok(value)
            })
            .unwrap();
    }
    let references = ["step-first", "request-only", "step-last"]
        .map(|id| ProcessorRef::new(id, "1", Value::Null));
    let stepped = registry
        .process_request_bounded(
            &context(ProcessorStage::InputStep),
            &references,
            request(),
            4096,
        )
        .unwrap();
    assert_eq!(
        stepped.instructions,
        "initial instructions/step-first/step-last"
    );
    let effective = registry
        .process_request_bounded(
            &context(ProcessorStage::LlmRequest),
            &references,
            stepped.clone(),
            4096,
        )
        .unwrap();
    assert_eq!(
        effective.instructions,
        "initial instructions/step-first/step-last/request-only"
    );
    assert_eq!(stepped.messages, request().messages);
    assert_eq!(
        *calls.lock().unwrap(),
        vec![
            ("step-first", ProcessorStage::InputStep),
            ("step-last", ProcessorStage::InputStep),
            ("request-only", ProcessorStage::LlmRequest),
        ]
    );
}

#[test]
fn snapshots_freeze_canonical_stage_capabilities() {
    let mut registry = ProcessorRegistry::new();
    registry
        .register_stages(
            "staged",
            "1",
            [
                ProcessorStage::LlmRequest,
                ProcessorStage::InputStep,
                ProcessorStage::LlmRequest,
            ],
            json!({}),
            |_, value, _| Ok(value),
        )
        .unwrap();
    let references = [ProcessorRef::new("staged", "1", Value::Null)];
    let snapshots = registry.snapshot(&references).unwrap();
    assert_eq!(
        snapshots[0].stages,
        vec![ProcessorStage::InputStep, ProcessorStage::LlmRequest]
    );
    assert_eq!(
        serde_json::to_value(&snapshots).unwrap()[0]["stages"],
        json!(["input_step", "llm_request"])
    );
    let mut changed = ProcessorRegistry::new();
    changed
        .register_stages(
            "staged",
            "1",
            [ProcessorStage::InputStep],
            json!({}),
            |_, value, _| Ok(value),
        )
        .unwrap();
    assert_ne!(changed.snapshot(&references).unwrap(), snapshots);
    assert!(
        registry
            .register_stages("empty", "1", [], json!({}), |_, value, _| Ok(value))
            .is_err()
    );
}

#[test]
fn typed_projection_edits_text_without_exposing_private_blocks() {
    let mut registry = ProcessorRegistry::new();
    registry
        .register_stages(
            "edit",
            "1",
            [ProcessorStage::InputStep],
            json!({}),
            |_, value, _| {
                let mut input: ProcessorRequest = serde_json::from_value(value)?;
                input.instructions = "new instructions".into();
                input.messages[0].content[0] = ProcessorContent::Text {
                    text: "rewritten input".into(),
                };
                Ok(serde_json::to_value(input)?)
            },
        )
        .unwrap();
    let output = registry
        .process_request_bounded(
            &context(ProcessorStage::InputStep),
            &[ProcessorRef::new("edit", "1", Value::Null)],
            request(),
            4096,
        )
        .unwrap();
    assert_eq!(output.instructions, "new instructions");
    assert_eq!(
        output.messages[0].content[0],
        ProcessorContent::Text {
            text: "rewritten input".into()
        }
    );
    assert_eq!(output.messages[1], request().messages[1]);
    assert!(
        !serde_json::to_string(&output)
            .unwrap()
            .contains("tool_arguments")
    );
}

#[test]
fn malformed_or_reordered_projection_stops_before_later_processor() {
    let invalid = [
        json!("private-invalid-request"),
        {
            let mut value = serde_json::to_value(request()).unwrap();
            value["messages"][1]["content"][0]["id"] = json!("private-forged-reference");
            value
        },
        {
            let mut value = serde_json::to_value(request()).unwrap();
            value["messages"][1]["content"]
                .as_array_mut()
                .unwrap()
                .reverse();
            value
        },
        {
            let mut value = serde_json::to_value(request()).unwrap();
            value["messages"][0]["role"] = json!("assistant");
            value
        },
        {
            let mut value = serde_json::to_value(request()).unwrap();
            value["messages"].as_array_mut().unwrap().pop();
            value
        },
    ];
    for output in invalid {
        let count = Arc::new(AtomicUsize::new(0));
        let seen = count.clone();
        let mut registry = ProcessorRegistry::new();
        registry
            .register_stages(
                "bad",
                "1",
                [ProcessorStage::InputStep],
                json!({}),
                move |_, _, _| Ok(output.clone()),
            )
            .unwrap();
        registry
            .register_stages(
                "later",
                "1",
                [ProcessorStage::InputStep],
                json!({}),
                move |_, value, _| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    Ok(value)
                },
            )
            .unwrap();
        let error = registry
            .process_request_bounded(
                &context(ProcessorStage::InputStep),
                &[
                    ProcessorRef::new("bad", "1", Value::Null),
                    ProcessorRef::new("later", "1", Value::Null),
                ],
                request(),
                4096,
            )
            .unwrap_err();
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert_eq!(error.to_string(), "processor bad@1 execution failed");
        assert!(!error.to_string().contains("private"));
    }
}

#[test]
fn request_limits_apply_before_callback_and_after_each_stage() {
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let mut registry = ProcessorRegistry::new();
    registry
        .register_stages(
            "expand",
            "1",
            [ProcessorStage::LlmRequest],
            json!({}),
            move |_, mut value, _| {
                seen.fetch_add(1, Ordering::SeqCst);
                value["instructions"] = json!("x".repeat(4096));
                Ok(value)
            },
        )
        .unwrap();
    let references = [ProcessorRef::new("expand", "1", Value::Null)];
    assert!(
        registry
            .process_request_bounded(
                &context(ProcessorStage::LlmRequest),
                &references,
                request(),
                1
            )
            .is_err()
    );
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(
        registry
            .process_request_bounded(
                &context(ProcessorStage::LlmRequest),
                &references,
                request(),
                1024
            )
            .is_err()
    );
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[test]
fn explicit_abort_remains_bound_and_never_retries_new_stages() {
    for stage in [ProcessorStage::InputStep, ProcessorStage::LlmRequest] {
        let count = Arc::new(AtomicUsize::new(0));
        let seen = count.clone();
        let mut registry = ProcessorRegistry::new();
        registry
            .register_stages("actual", "1", [stage], json!({}), move |_, _, _| {
                seen.fetch_add(1, Ordering::SeqCst);
                Err(Error::ProcessorAbort {
                    processor_id: "private-forged-id".into(),
                })
            })
            .unwrap();
        let error = registry
            .process_request_bounded(
                &context(stage),
                &[ProcessorRef::new("actual", "1", Value::Null)],
                request(),
                4096,
            )
            .unwrap_err();
        assert!(
            matches!(error, Error::ProcessorAbort { processor_id } if processor_id == "actual")
        );
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn ordinary_request_errors_stay_private_and_do_not_become_abort() {
    let mut registry = ProcessorRegistry::new();
    registry
        .register_stages(
            "error",
            "1",
            [ProcessorStage::LlmRequest],
            json!({}),
            |_, _, _| Err(Error::Invalid("private-request-or-context".into())),
        )
        .unwrap();
    let error = registry
        .process_request_bounded(
            &context(ProcessorStage::LlmRequest),
            &[ProcessorRef::new("error", "1", Value::Null)],
            request(),
            4096,
        )
        .unwrap_err();
    assert_eq!(error.to_string(), "processor error@1 execution failed");
    assert!(error.processor_abort_body().is_none());
}
