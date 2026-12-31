//! Asynchronous checks of a run's input, before any model sees it.
#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::processors::{ProcessorRef, ProcessorStage, abort};
use ruza::{
    AgentDefinition, AgentModel, EventKind, InputReviewDecision, Registry, Run, RunStatus, Runtime,
    ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
    memory::{ContextWindow, MemoryScope},
};
use serde_json::{Value, json};
use std::{
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Semaphore;

type Seen = Arc<Mutex<Vec<(String, Value, Value)>>>;

fn registry<F, Fut>(review: F) -> Registry
where
    F: Fn(ruza::processors::ProcessorContext, Value, Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ruza::Result<InputReviewDecision>> + Send + 'static,
{
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .processors_mut()
        .register_stages(
            "mask",
            "1",
            [ProcessorStage::Input],
            json!({}),
            |_, value, _| {
                Ok(value
                    .as_str()
                    .map_or(value.clone(), |text| text.replace("4111", "****").into()))
            },
        )
        .unwrap();
    registry
        .processors_mut()
        .register_input_review("review", "1", json!({}), review)
        .unwrap();
    registry
        .register_agent({
            let mut agent = AgentDefinition::new(
                "agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::text("").with_tool_call("call", "echo", json!({"n": 1})),
                        ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["echo"])
            .with_input_processors(vec![
                ProcessorRef::new("review", "1", json!({"level": "strict"})),
                ProcessorRef::new("mask", "1", json!({})),
            ]);
            agent.model_settings.timeout.step_ms = 500;
            agent
        })
        .unwrap();
    registry
}

async fn start(runtime: &Runtime, id: &str, input: &str) -> Run {
    let thread = runtime.create_thread(None, None).await.unwrap();
    let target = Target::new(TargetKind::Agent, "agent");
    let request = StartRun::new(id, thread.id, target, json!(input))
        .with_request_context(json!({"tenant": "acme"}));
    runtime.start(request).await.unwrap()
}

async fn finished(runtime: &Runtime, run: &Run) -> Run {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the run ends")
}

async fn model_calls(runtime: &Runtime, run: &Run) -> u64 {
    let events = runtime.events(&run.id, 0, 500).await.unwrap().events;
    let starts = events
        .iter()
        .filter(|e| e.kind() == Some(EventKind::StepStart));
    starts.count() as u64
}

#[tokio::test]
async fn the_reviewer_sees_the_transformed_input_once_per_run() {
    let seen = Seen::default();
    let log = seen.clone();
    let registry = registry(move |context, input, config| {
        assert_eq!(context.request_context, json!({"tenant": "acme"}));
        let entry = (context.run_id.to_string(), input, config);
        log.lock().unwrap().push(entry);
        async { Ok(InputReviewDecision::Accept) }
    });
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let run = start(&runtime, "one", "card 4111").await;
    let done = finished(&runtime, &run).await;
    assert_eq!(done.status, RunStatus::Success, "{:?}", done.error);
    assert_eq!(model_calls(&runtime, &run).await, 2);
    let expected = (
        run.id.to_string(),
        json!("card ****"),
        json!({"level": "strict"}),
    );
    assert_eq!(*seen.lock().unwrap(), [expected]);
}

#[tokio::test]
async fn a_refused_or_failed_review_ends_the_run_before_any_model_call() {
    for (case, status) in [
        ("refuse", RunStatus::Tripwire),
        ("error", RunStatus::Failed),
        ("abort error", RunStatus::Failed),
        ("panic", RunStatus::Failed),
        ("timeout", RunStatus::Failed),
    ] {
        let registry = registry(move |_, _, _| async move {
            match case {
                "refuse" => Ok(InputReviewDecision::Abort),
                "error" => Err(ruza::Error::Internal("private detail".into())),
                "abort error" => Err(abort()),
                "panic" => panic!("private detail"),
                _ => std::future::pending().await,
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db"), registry)
            .await
            .unwrap();
        let run = start(&runtime, "one", "hello").await;
        let done = finished(&runtime, &run).await;
        assert_eq!(done.status, status, "{case}: {:?}", done.error);
        let error = serde_json::to_string(&done.error).unwrap();
        assert!(!error.contains("private detail"), "{error}");
        assert_eq!(model_calls(&runtime, &run).await, 0, "{case}");
        let usage = runtime.get_run_usage(&run.id).await.unwrap();
        assert_eq!(usage.total.calls, 0, "{case}");
        // The thread is free for the next message.
        let next = StartRun::new("two", &run.thread_id, run.target.clone(), json!("again"));
        let next = runtime.start(next).await.unwrap();
        assert_eq!(finished(&runtime, &next).await.status, status, "{case}");
    }
}

#[tokio::test]
async fn a_slow_review_holds_up_nothing_else_and_can_be_cancelled() {
    let started = Arc::new(Semaphore::new(0));
    let signal = started.clone();
    let registry = registry(move |_, input, _| {
        let signal = signal.clone();
        async move {
            if input == "slow" {
                signal.add_permits(1);
                std::future::pending::<()>().await;
            }
            Ok(InputReviewDecision::Accept)
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let slow = start(&runtime, "slow", "slow").await;
    let _permit = started.acquire().await.unwrap();
    let quick = start(&runtime, "quick", "quick").await;
    assert_eq!(finished(&runtime, &quick).await.status, RunStatus::Success);
    runtime.cancel(&slow.id).await.unwrap();
    let slow = finished(&runtime, &slow).await;
    assert_eq!(slow.status, RunStatus::Canceled);
    assert_eq!(model_calls(&runtime, &slow).await, 0);
}

#[tokio::test]
async fn an_interrupted_review_is_repeated_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let started = Arc::new(Semaphore::new(0));
    let signal = started.clone();
    let hanging = registry(move |_, _, _| {
        signal.add_permits(1);
        std::future::pending()
    });
    let runtime = Runtime::open(&path, hanging).await.unwrap();
    let run = start(&runtime, "one", "card 4111").await;
    let _permit = started.acquire().await.unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;

    let seen = Seen::default();
    let log = seen.clone();
    let answering = registry(move |context, input, config| {
        let entry = (context.run_id.to_string(), input, config);
        log.lock().unwrap().push(entry);
        async { Ok(InputReviewDecision::Accept) }
    });
    let runtime = Runtime::open(&path, answering).await.unwrap();
    let done = finished(&runtime, &run).await;
    assert_eq!(done.status, RunStatus::Success, "{:?}", done.error);
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].1, "card ****");
}

#[tokio::test]
async fn an_agent_step_of_a_workflow_is_reviewed_too() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut registry = registry(move |_, input, _| {
        counter.fetch_add(1, Ordering::SeqCst);
        async move {
            Ok(if input == "bad" {
                InputReviewDecision::Abort
            } else {
                InputReviewDecision::Accept
            })
        }
    });
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::agent("ask", "agent", None),
        ))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    for (input, ok) in [("good", true), ("bad", false)] {
        let thread = runtime.create_thread(None, None).await.unwrap();
        let target = Target::new(TargetKind::Workflow, "flow");
        let run = runtime
            .start(StartRun::new(input, thread.id, target, json!(input)))
            .await
            .unwrap();
        let done = finished(&runtime, &run).await;
        assert_eq!(done.status == RunStatus::Success, ok, "{done:?}");
        assert_eq!(model_calls(&runtime, &run).await > 0, ok);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn an_input_review_belongs_to_the_input_processors_only() {
    let mut registry = registry(|_, _, _| async { Ok(InputReviewDecision::Accept) });
    let reference = || vec![ProcessorRef::new("review", "1", json!({}))];
    let agent = |id| AgentDefinition::new(id, "1", AgentModel::Scripted { turns: vec![] });
    for agent in [
        agent("output").with_output_processors(reference()),
        agent("tool").with_tool_result_processors(reference()),
        agent("response").with_llm_response_processors(reference()),
    ] {
        assert!(matches!(
            registry.register_agent(agent),
            Err(ruza::Error::Invalid(_))
        ));
    }
    let synchronous = registry.processors_mut().register_stages(
        "sync",
        "1",
        [ProcessorStage::InputReview],
        json!({}),
        |_, value, _| Ok(value),
    );
    assert!(matches!(synchronous, Err(ruza::Error::Invalid(_))));
}

/// The user messages that the model of a thread's next run would read.
async fn history(runtime: &Runtime, run: &Run) -> Vec<Value> {
    let scope = MemoryScope {
        resource_id: "local".into(),
        thread_id: Some(run.thread_id.clone()),
    };
    let window = ContextWindow::default();
    let messages = runtime.context_messages(&scope, window).await.unwrap();
    let users = messages
        .into_iter()
        .filter(|message| message.role == "user");
    users.map(|message| message.content).collect()
}

#[tokio::test]
async fn an_input_reaches_no_later_model_unless_it_was_accepted() {
    let registry = registry(|_, input, _| async move {
        match input.as_str().unwrap() {
            "refuse" => Ok(InputReviewDecision::Abort),
            "error" => Err(ruza::Error::Internal("no answer".into())),
            "hang" => std::future::pending().await,
            _ => Ok(InputReviewDecision::Accept),
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap().id;
    for input in ["first", "refuse", "error", "hang", "second"] {
        let target = Target::new(TargetKind::Agent, "agent");
        let request = StartRun::new(input, &thread, target, json!(input));
        let run = runtime.start(request).await.unwrap();
        if input == "hang" {
            runtime.cancel(&run.id).await.unwrap();
        }
        let run = finished(&runtime, &run).await;
        let accepted = matches!(input, "first" | "second");
        assert_eq!(run.status == RunStatus::Success, accepted, "{input}");
        let expected = match input {
            "second" => json!(["first", "second"]),
            _ => json!(["first"]),
        };
        assert_eq!(json!(history(&runtime, &run).await), expected, "{input}");
    }
    // People still see every message.
    let messages = runtime.messages(&thread).await.unwrap();
    let inputs = messages.iter().filter(|message| message.role == "user");
    assert_eq!(inputs.count(), 5);
}

#[tokio::test]
async fn an_input_refused_by_a_synchronous_processor_reaches_no_later_model() {
    let mut registry = Registry::new();
    registry.register_builtin_processors().unwrap();
    let block = json!({"action": "block"});
    registry
        .register_agent(
            AgentDefinition::new(
                "agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text("done")],
                },
            )
            .with_input_processors(vec![ProcessorRef::new("ruza.redact", "1", block)]),
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::agent("ask", "agent", None),
        ))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    for target in [
        Target::new(TargetKind::Agent, "agent"),
        Target::new(TargetKind::Workflow, "flow"),
    ] {
        let thread = runtime.create_thread(None, None).await.unwrap().id;
        for (input, status) in [
            ("write to ann@example.com", RunStatus::Tripwire),
            // Without the refused message in its history, the thread goes on.
            ("hello", RunStatus::Success),
        ] {
            let id = format!("{thread}{input}");
            let request = StartRun::new(id, &thread, target.clone(), json!(input));
            let run = runtime.start(request).await.unwrap();
            let run = finished(&runtime, &run).await;
            assert_eq!(run.status, status, "{:?}", run.error);
            let seen = history(&runtime, &run).await;
            assert!(!json!(seen).to_string().contains("ann@"), "{seen:?}");
        }
    }
}

#[tokio::test]
async fn one_accepting_node_does_not_speak_for_another() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    // Of the two nodes that review the input "split", only one gets an answer.
    let mut registry = registry(move |_, input, _| {
        let hang = input == "split" && counter.fetch_add(1, Ordering::SeqCst) == 1;
        async move {
            if hang {
                std::future::pending::<()>().await;
            }
            Ok(InputReviewDecision::Accept)
        }
    });
    let ask = |id| WorkflowNode::agent(id, "agent", None);
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::parallel("both", 2, vec![ask("a"), ask("b")]),
        ))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    for (input, status, seen) in [
        ("agreed", RunStatus::Success, json!(["agreed"])),
        ("split", RunStatus::Failed, json!([])),
    ] {
        let thread = runtime.create_thread(None, None).await.unwrap();
        let target = Target::new(TargetKind::Workflow, "flow");
        let request = StartRun::new(input, thread.id, target, json!(input));
        let run = runtime.start(request).await.unwrap();
        let run = finished(&runtime, &run).await;
        assert_eq!(run.status, status, "{input}: {:?}", run.error);
        assert_eq!(json!(history(&runtime, &run).await), seen, "{input}");
    }
}
