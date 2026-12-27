//! Real local HTTP failures exercise the public hook; this fixture does not represent an upstream vendor.
#[path = "support/workspace.rs"]
mod workspace;

use axum::{Router, http::StatusCode, routing::post};
use ruza::{
    AgentDefinition, AgentModel, ErrorCode, LanguageModel, Registry, RunStatus, Runtime, StartRun,
    Target, TargetKind,
    processors::{ApiError, ProcessorContext, ProcessorRef, ProcessorStage, abort},
};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

fn definition(base: &str) -> AgentDefinition {
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(base)
        .client()
        .completion("fixture");
    AgentDefinition::new(
        "assistant",
        "1",
        AgentModel::instance("anthropic/error-fixture", LanguageModel::from_rig(model)),
    )
    .with_output_processors(vec![ProcessorRef::new("api-error", "1", json!({}))])
    .with_model_settings(ruza::ModelSettings::default().with_max_retries(0))
}

async fn exercise(abort_failure: bool, timeout: bool) {
    let requests = Arc::new(AtomicUsize::new(0));
    let count = requests.clone();
    let router = Router::new().route("/v1/messages", post(move || {
        let count = count.clone();
        async move {
            count.fetch_add(1, Ordering::SeqCst);
            if timeout { tokio::time::sleep(Duration::from_secs(30)).await; }
            (StatusCode::TOO_MANY_REQUESTS,
                r#"{"type":"error","error":{"type":"rate_limit_error","message":"private-provider-body"}}"#)
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let seen = Arc::new(Mutex::new(Vec::<(ProcessorContext, ApiError)>::new()));
    let build = || {
        let mut registry = Registry::new();
        let seen = seen.clone();
        registry
            .processors_mut()
            .register_api_error("api-error", "1", json!({}), move |context, error, _| {
                seen.lock().unwrap().push((context.clone(), error.clone()));
                if abort_failure { Err(abort()) } else { Ok(()) }
            })
            .unwrap();
        let mut agent = definition(&base);
        if timeout {
            agent.model_settings.timeout.step_ms = 150;
        }
        registry.register_agent(agent).unwrap();
        registry
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, build()).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = tokio::time::timeout(
        Duration::from_secs(10),
        runtime.generate_agent(
            StartRun::new(
                "api-failure",
                thread.id,
                Target::new(TargetKind::Agent, "assistant"),
                json!("hello"),
            )
            .with_request_context(json!({"tenant":"private-tenant"})),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        run.status,
        if abort_failure {
            RunStatus::Tripwire
        } else {
            RunStatus::Failed
        }
    );
    let expected_code = if timeout {
        ErrorCode::ProviderTimeout
    } else {
        ErrorCode::ProviderRateLimit
    };
    assert_eq!(
        run.error.as_ref().unwrap().code,
        if abort_failure {
            ErrorCode::ProcessorAborted
        } else {
            expected_code.clone()
        }
    );
    {
        let observed = seen.lock().unwrap();
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].0.stage, ProcessorStage::ApiError);
        assert_eq!(observed[0].0.run_id, run.id);
        assert_eq!(
            observed[0].0.request_context,
            json!({"tenant":"private-tenant"})
        );
        assert_eq!(observed[0].1.code, expected_code);
        assert!(
            !serde_json::to_string(&observed[0].1)
                .unwrap()
                .contains("private-provider-body")
        );
    }
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "hooks never retry the model request"
    );
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    let public = serde_json::to_string(&(run.clone(), events)).unwrap();
    for private in ["private-provider-body", "private-tenant", "fixture-key"] {
        assert!(!public.contains(private));
    }
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace::wait_for_release(&path).await;
    let reopened = Runtime::open(&path, build()).await.unwrap();
    assert_eq!(reopened.get_run(&run.id).await.unwrap().status, run.status);
    assert_eq!(
        seen.lock().unwrap().len(),
        1,
        "committed failure does not replay the hook"
    );
    assert_eq!(requests.load(Ordering::SeqCst), 1);
    reopened.shutdown(Duration::from_secs(5)).await.unwrap();
    task.abort();
}

#[tokio::test]
async fn api_error_hook_preserves_sanitized_provider_failure_without_retry() {
    exercise(false, false).await;
}

#[tokio::test]
async fn api_error_hook_can_abort_without_retrying() {
    exercise(true, false).await;
}

#[tokio::test]
async fn api_error_hook_receives_model_deadline_failure() {
    exercise(false, true).await;
}

#[tokio::test]
async fn api_error_hook_does_not_run_on_success() {
    let mut registry = Registry::new();
    registry
        .processors_mut()
        .register_api_error("api-error", "1", json!({}), |_, _, _| Err(abort()))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "assistant",
                "1",
                AgentModel::Scripted {
                    turns: vec![ruza::ScriptedTurn::text("success")],
                },
            )
            .with_output_processors(vec![ProcessorRef::new(
                "api-error",
                "1",
                json!({}),
            )]),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .generate_agent(StartRun::new(
            "success",
            thread.id,
            Target::new(TargetKind::Agent, "assistant"),
            json!("hello"),
        ))
        .await
        .unwrap();
    assert_eq!(run.status, RunStatus::Success);
    assert_eq!(run.output, Some(json!("success")));
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[test]
fn api_error_hook_rejects_input_binding_and_error_rewrites() {
    let mut registry = Registry::new();
    registry
        .processors_mut()
        .register_api_error("api-error", "1", json!({}), |_, _, _| Ok(()))
        .unwrap();
    let mut agent = definition("http://127.0.0.1:1");
    agent.input_processors = agent.output_processors.clone();
    agent.output_processors.clear();
    assert!(registry.register_agent(agent).is_err());

    registry
        .processors_mut()
        .register_stages(
            "rewrite",
            "1",
            [ProcessorStage::ApiError],
            json!({}),
            |_, _, _| Ok(Value::Null),
        )
        .unwrap();
    let context = ProcessorContext {
        run_id: "run".into(),
        node_instance_id: "node".into(),
        stage: ProcessorStage::ApiError,
        request_context: json!({}),
    };
    assert!(
        registry
            .processors_mut()
            .process(
                &context,
                &[ProcessorRef::new("rewrite", "1", json!({}))],
                json!({"code":"provider_error","message":"model provider request failed"})
            )
            .is_err()
    );
}
