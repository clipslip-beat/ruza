//! Local HTTP/SSE fixtures validate fragment publication and durable canonical text, not upstream vendors.
#[allow(dead_code)]
#[path = "support/guardrail_fixture.rs"]
mod fixture;
#[path = "support/workspace.rs"]
mod workspace;

use axum::{Json, Router, body::Body, routing::post};
use ruza::{
    AgentDefinition, AgentModel, ErrorCode, Registry, RunStatus, Runtime, ScriptedTurn, StartRun,
    Target, TargetKind,
    processors::{OutputStepDecision, ProcessorRef, ProcessorStage, StreamText, abort},
};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

struct StreamingFixture {
    base: String,
    release: Arc<Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl StreamingFixture {
    async fn start() -> Self {
        let release = Arc::new(Notify::new());
        let gate = release.clone();
        let app = Router::new().route("/v1/messages", post(move |Json(_): Json<Value>| {
            let release = gate.clone();
            async move {
                let packets = VecDeque::from([
                    json!({"type":"message_start","message":{"id":"stream-message","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":7,"output_tokens":0}}}),
                    json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"raw-first"}}),
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"drop-this"}}),
                    json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"raw-last"}}),
                    json!({"type":"content_block_stop","index":0}),
                    json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":11}}),
                    json!({"type":"message_stop"}),
                ]);
                let stream = futures::stream::unfold((0usize, packets, release), |(index, mut packets, release)| async move {
                    if index == 3 { release.notified().await; }
                    let packet = packets.pop_front()?;
                    Some((Ok::<_, Infallible>(format!("data: {packet}\n\n")), (index + 1, packets, release)))
                });
                ([("content-type", "text/event-stream")], Body::from_stream(stream))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            base,
            release,
            task,
        }
    }
}

impl Drop for StreamingFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn start(runtime: &Runtime) -> ruza::Run {
    let thread = runtime.create_thread(None, None).await.unwrap();
    runtime
        .start(
            StartRun::new(
                "stream",
                thread.id,
                Target::new(TargetKind::Agent, "assistant"),
                json!("hello"),
            )
            .with_request_context(json!({"tenant":"private-stream-tenant"})),
        )
        .await
        .unwrap()
}

async fn boundary(runtime: &Runtime, id: &ruza::RunId) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if matches!(
                run.status,
                RunStatus::Success | RunStatus::Failed | RunStatus::Tripwire
            ) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

async fn public(runtime: &Runtime, run: &ruza::Run) -> String {
    serde_json::to_string(&json!({
        "run":runtime.get_run(&run.id).await.unwrap(),
        "events":runtime.events(&run.id, 0, 100).await.unwrap(),
        "messages":runtime.messages(&run.thread_id).await.unwrap(),
        "trace":runtime.trace(&run.id).await.unwrap(),
    }))
    .unwrap()
}

#[tokio::test]
async fn rewritten_fragments_publish_before_finish_and_match_cold_reopened_result() {
    let fixture = StreamingFixture::start().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let build = || {
        let mut registry = Registry::new();
        let calls = calls.clone();
        registry
            .processors_mut()
            .register_output_stream("rewrite", "1", json!({}), move |context, fragment, _| {
                assert_eq!(context.stage, ProcessorStage::OutputStream);
                assert_eq!(
                    context.request_context,
                    json!({"tenant":"private-stream-tenant"})
                );
                assert_eq!(fragment.part_index, 0);
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(match fragment.text.as_str() {
                    "raw-first" => "你好".into(),
                    "drop-this" => String::new(),
                    "raw-last" => "世界".into(),
                    _ => panic!("unexpected fragment"),
                })
            })
            .unwrap();
        registry
            .register_agent(
                AgentDefinition::new("assistant", "1", fixture::model(&fixture.base))
                    .with_output_processors(vec![ProcessorRef::new("rewrite", "1", json!({}))]),
            )
            .unwrap();
        registry
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stream.sqlite");
    let runtime = Runtime::open(&path, build()).await.unwrap();
    let run = start(&runtime).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let events = runtime.events(&run.id, 0, 100).await.unwrap();
            if events
                .events
                .iter()
                .any(|event| event.event_type == "text-delta")
            {
                let text = serde_json::to_string(&events).unwrap();
                assert!(text.contains("你好"));
                assert!(!text.contains("raw-first"));
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        runtime.get_run(&run.id).await.unwrap().status,
        RunStatus::Running
    );
    fixture.release.notify_one();
    let completed = boundary(&runtime, &run.id).await;
    assert_eq!(
        completed.status,
        RunStatus::Success,
        "{:?}",
        completed.error
    );
    assert_eq!(completed.output, Some(json!("你好世界")));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let snapshot = public(&runtime, &run).await;
    for secret in [
        "raw-first",
        "drop-this",
        "raw-last",
        "private-stream-tenant",
    ] {
        assert!(!snapshot.contains(secret));
    }
    let deltas = runtime
        .events(&run.id, 0, 100)
        .await
        .unwrap()
        .events
        .into_iter()
        .filter(|event| event.event_type == "text-delta")
        .map(|event| event.payload["text"].as_str().unwrap().to_owned())
        .collect::<String>();
    assert_eq!(deltas, "你好世界");
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace::wait_for_release(&path).await;
    let reopened = Runtime::open(&path, build()).await.unwrap();
    assert_eq!(public(&reopened, &run).await, snapshot);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    reopened.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct EffectInput {
    text: String,
}

#[tokio::test]
async fn stream_rewrite_preserves_signed_native_tool_roundtrip_and_review_boundary() {
    let fixture = fixture::ModelFixture::start(vec![
        fixture::sse(
            "raw-tool-text",
            Some(("tool-one", json!({"text":"effect"}))),
            true,
        ),
        fixture::sse("raw-final-text", None, false),
    ])
    .await;
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let count = effects.clone();
    registry
        .register_tool::<EffectInput, String, _>("effect", "1", false, move |_, input| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(input.text)
        })
        .unwrap();
    registry
        .processors_mut()
        .register_output_stream("rewrite", "1", json!({}), |_, fragment, _| {
            Ok(fragment.text.replace("raw-", "safe-"))
        })
        .unwrap();
    let reviews = Arc::new(AtomicUsize::new(0));
    let seen = reviews.clone();
    registry
        .processors_mut()
        .register_output_step("review", "1", json!({}), move |_, response, _| {
            seen.fetch_add(1, Ordering::SeqCst);
            assert!(!response.text.contains("raw-"));
            async { Ok(OutputStepDecision::Accept) }
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("assistant", "1", fixture::model(&fixture.base))
                .with_tools(["effect"])
                .with_max_steps(3)
                .with_output_processors(vec![
                    ProcessorRef::new("rewrite", "1", json!({})),
                    ProcessorRef::new("review", "1", json!({})),
                ]),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("tools.sqlite"), registry)
        .await
        .unwrap();
    let run = start(&runtime).await;
    let completed = boundary(&runtime, &run.id).await;
    assert_eq!(
        completed.status,
        RunStatus::Success,
        "{:?}",
        completed.error
    );
    assert_eq!(completed.output, Some(json!("safe-final-text")));
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(reviews.load(Ordering::SeqCst), 2);
    {
        let requests = fixture.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        let replay = serde_json::to_string(&requests[1]).unwrap();
        assert!(replay.contains("private-rejected-signature"));
        assert!(replay.contains("tool-one"));
        assert!(replay.contains("safe-tool-text"));
        assert!(!replay.contains("raw-tool-text"));
    }
    let public = public(&runtime, &run).await;
    for secret in [
        "raw-tool-text",
        "raw-final-text",
        "private-rejected-signature",
        "private-rejected-reasoning",
    ] {
        assert!(!public.contains(secret));
    }
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn aborted_stream_and_rejected_review_never_publish_candidate_or_dispatch_tool() {
    for reject_in_stream in [true, false] {
        let fixture = fixture::ModelFixture::start(vec![fixture::sse(
            "private-candidate",
            Some(("tool-one", json!({"text":"effect"}))),
            false,
        )])
        .await;
        let effects = Arc::new(AtomicUsize::new(0));
        let mut registry = Registry::new();
        let count = effects.clone();
        registry
            .register_tool::<EffectInput, String, _>("effect", "1", false, move |_, input| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(input.text)
            })
            .unwrap();
        registry
            .processors_mut()
            .register_output_stream("rewrite", "1", json!({}), move |_, _, _| {
                if reject_in_stream {
                    Err(abort())
                } else {
                    Ok("rewritten-candidate".into())
                }
            })
            .unwrap();
        registry
            .processors_mut()
            .register_output_step("review", "1", json!({}), |_, response, _| async move {
                assert_eq!(response.text, "rewritten-candidate");
                Ok(OutputStepDecision::Abort)
            })
            .unwrap();
        registry
            .register_agent(
                AgentDefinition::new("assistant", "1", fixture::model(&fixture.base))
                    .with_tools(["effect"])
                    .with_output_processors(vec![
                        ProcessorRef::new("rewrite", "1", json!({})),
                        ProcessorRef::new("review", "1", json!({})),
                    ]),
            )
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("abort.sqlite"), registry)
            .await
            .unwrap();
        let run = start(&runtime).await;
        let completed = boundary(&runtime, &run.id).await;
        assert_eq!(
            completed.status,
            RunStatus::Tripwire,
            "{:?}",
            completed.error
        );
        assert_eq!(completed.error.unwrap().code, ErrorCode::ProcessorAborted);
        assert_eq!(effects.load(Ordering::SeqCst), 0);
        let public = public(&runtime, &run).await;
        assert!(!public.contains("private-candidate"));
        assert!(!public.contains("rewritten-candidate"));
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}

#[tokio::test]
async fn final_only_text_is_transformed_and_fragment_metadata_cannot_change() {
    let mut registry = Registry::new();
    registry
        .processors_mut()
        .register_output_stream("rewrite", "1", json!({}), |_, _, _| Ok("safe".into()))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "assistant",
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text("raw-final")],
                },
            )
            .with_output_processors(vec![ProcessorRef::new("rewrite", "1", json!({}))]),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("final.sqlite"), registry)
        .await
        .unwrap();
    let run = start(&runtime).await;
    assert_eq!(
        boundary(&runtime, &run.id).await.output,
        Some(json!("safe"))
    );
    assert!(!public(&runtime, &run).await.contains("raw-final"));
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();

    let mut processors = ruza::processors::ProcessorRegistry::new();
    processors
        .register_stages(
            "invalid",
            "1",
            [ProcessorStage::OutputStream],
            json!({}),
            |_, _, _| Ok(json!({"part_index":99,"text":"bypass"})),
        )
        .unwrap();
    let context = ruza::processors::ProcessorContext {
        run_id: "run".into(),
        node_instance_id: "node".into(),
        stage: ProcessorStage::OutputStream,
        request_context: json!({}),
    };
    assert!(
        processors
            .process(
                &context,
                &[ProcessorRef::new("invalid", "1", json!({}))],
                serde_json::to_value(StreamText {
                    part_index: 0,
                    text: "raw".into()
                })
                .unwrap()
            )
            .is_err()
    );
}

#[tokio::test]
async fn complete_suppression_is_empty_and_expansion_limit_is_enforced() {
    for expand in [false, true] {
        let fixture =
            fixture::ModelFixture::start(vec![fixture::sse("private-text", None, false)]).await;
        let mut registry = Registry::new();
        registry
            .processors_mut()
            .register_output_stream("rewrite", "1", json!({}), move |_, _, _| {
                Ok(if expand {
                    "x".repeat(1024 * 1024 + 1)
                } else {
                    String::new()
                })
            })
            .unwrap();
        registry
            .register_agent(
                AgentDefinition::new("assistant", "1", fixture::model(&fixture.base))
                    .with_output_processors(vec![ProcessorRef::new("rewrite", "1", json!({}))]),
            )
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("bounded.sqlite"), registry)
            .await
            .unwrap();
        let run = start(&runtime).await;
        let completed = boundary(&runtime, &run.id).await;
        if expand {
            assert_eq!(completed.status, RunStatus::Failed);
        } else {
            assert_eq!(
                completed.status,
                RunStatus::Success,
                "{:?}",
                completed.error
            );
            assert_eq!(completed.output, Some(json!("")));
        }
        assert!(!public(&runtime, &run).await.contains("private-text"));
        assert!(
            !runtime
                .events(&run.id, 0, 100)
                .await
                .unwrap()
                .events
                .iter()
                .any(|event| event.event_type == "text-delta")
        );
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}
