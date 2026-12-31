use ruza::{
    AgentConfig, AgentModel, Error, ModelRef, Registry, RunStatus, Runtime, ScriptedTurn, StartRun,
    Target, TargetKind,
};
use serde_json::json;
use std::time::Duration;

fn reference(version: &str) -> ModelRef {
    ModelRef {
        id: "configured".into(),
        version: version.into(),
    }
}

fn model(text: &str) -> AgentModel {
    AgentModel::Scripted {
        turns: vec![ScriptedTurn::text(text)],
    }
}

fn config(version: &str) -> AgentConfig {
    AgentConfig {
        model_ref: reference(version),
        instructions: "测试".into(),
        tool_refs: vec![],
        delegates: Vec::new(),
        max_steps: 4,
        model_settings: Default::default(),
        structured_output: None,
        ruza_max_output_retries: 0,
        max_processor_retries: 0,
        input_processors: vec![],
        output_processors: vec![],
        tool_result_processors: vec![],
        llm_response_processors: vec![],
        context_budget: None,
        response_cache: None,
    }
}

async fn run(runtime: &Runtime, request: &str, version: &str) -> ruza::Run {
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            request,
            thread.id,
            Target::new(TargetKind::Agent, "assistant").with_version(version),
            json!("你好"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let value = runtime.get_run(&run.id).await.unwrap();
            if value.status == RunStatus::Success {
                return value;
            }
            assert_ne!(value.status, RunStatus::Failed, "{:?}", value.error);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn appended_models_preserve_published_versions_after_cold_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    runtime
        .register_model_source(reference("1"), "model 1", model("old answer"))
        .await
        .unwrap();
    runtime
        .save_agent_draft("assistant", 0, config("1"))
        .await
        .unwrap();
    let first = runtime.publish_agent_config("assistant", 1).await.unwrap();
    runtime
        .register_model_source(reference("2"), "model 2", model("new answer"))
        .await
        .unwrap();
    runtime
        .save_agent_draft("assistant", 1, config("2"))
        .await
        .unwrap();
    let second = runtime.publish_agent_config("assistant", 2).await.unwrap();
    assert_eq!(
        run(&runtime, "old", &first.version).await.output,
        Some(json!("old answer"))
    );
    assert_eq!(
        run(&runtime, "new", &second.version).await.output,
        Some(json!("new answer"))
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    let mut registry = Registry::new();
    registry
        .register_model_source(reference("1"), "model 1", model("old answer"))
        .unwrap();
    registry
        .register_model_source(reference("2"), "model 2", model("new answer"))
        .unwrap();
    let runtime = Runtime::open(&path, registry).await.unwrap();
    assert_eq!(
        run(&runtime, "old-reopened", &first.version).await.output,
        Some(json!("old answer"))
    );
    assert_eq!(
        run(&runtime, "new-reopened", &second.version).await.output,
        Some(json!("new answer"))
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn concurrent_registration_cannot_replace_an_existing_model_reference() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), Registry::new())
        .await
        .unwrap();
    let (first, second) = tokio::join!(
        runtime.register_model_source(reference("1"), "model 1", model("one")),
        runtime.register_model_source(reference("1"), "model 2", model("two")),
    );
    assert_ne!(first.is_ok(), second.is_ok());
    assert!(matches!(
        if first.is_err() { first } else { second },
        Err(Error::Conflict(_))
    ));
    assert_eq!(runtime.model_sources().len(), 1);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn model_credentials_never_enter_public_sources_or_durable_descriptors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let secret = "PRIVATE_MODEL_KEY_SENTINEL";
    let source = runtime
        .register_model_source(
            reference("1"),
            "real model",
            AgentModel::router_with_key("openai/example-model", secret),
        )
        .await
        .unwrap();
    assert!(source.available);
    assert!(
        !serde_json::to_string(&runtime.model_sources())
            .unwrap()
            .contains(secret)
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    let pool =
        sqlx::SqlitePool::connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
            .await
            .unwrap();
    let descriptor: String =
        sqlx::query_scalar("SELECT descriptor FROM registered_models WHERE id='configured'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!descriptor.contains(secret));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&descriptor).unwrap(),
        json!({"provider":"openai","model":"example-model"})
    );
    pool.close().await;
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert!(matches!(
        runtime
            .register_model_source(reference("1"), "replaced", model("other model"))
            .await,
        Err(Error::Conflict(_))
    ));
    runtime
        .register_model_source(
            reference("1"),
            "real model",
            AgentModel::router_with_key("openai/example-model", secret),
        )
        .await
        .unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn suspended_run_keeps_its_original_model_after_publish_and_restart() {
    fn tools() -> Registry {
        let mut registry = Registry::new();
        registry
            .register_tool::<serde_json::Value, serde_json::Value, _>(
                "confirm",
                "1",
                true,
                |_, value| Ok(value),
            )
            .unwrap();
        registry
    }
    fn original() -> AgentModel {
        AgentModel::Scripted {
            turns: vec![
                ScriptedTurn::tool_call("call", "confirm", json!({})),
                ScriptedTurn::text("old approval result"),
            ],
        }
    }
    fn configured(version: &str) -> AgentConfig {
        let mut config = config(version);
        config.tool_refs.push(ruza::DefinitionRef {
            kind: ruza::DefinitionKind::Tool,
            id: "confirm".into(),
            version: "1".into(),
        });
        config
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, tools()).await.unwrap();
    runtime
        .register_model_source(reference("1"), "old model", original())
        .await
        .unwrap();
    runtime
        .save_agent_draft("assistant", 0, configured("1"))
        .await
        .unwrap();
    let first = runtime.publish_agent_config("assistant", 1).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let started = runtime
        .start(StartRun::new(
            "pending",
            thread.id,
            Target::new(TargetKind::Agent, "assistant"),
            json!("execute"),
        ))
        .await
        .unwrap();
    let waiting = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&started.id).await.unwrap();
            if current.status == RunStatus::Suspended {
                return current;
            }
            assert_ne!(current.status, RunStatus::Failed, "{:?}", current.error);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    runtime
        .register_model_source(reference("2"), "new model", model("new model result"))
        .await
        .unwrap();
    runtime
        .save_agent_draft("assistant", 1, configured("2"))
        .await
        .unwrap();
    let second = runtime.publish_agent_config("assistant", 2).await.unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    let mut registry = tools();
    registry
        .register_model_source(reference("1"), "old model", original())
        .unwrap();
    registry
        .register_model_source(reference("2"), "new model", model("new model result"))
        .unwrap();
    let runtime = Runtime::open(&path, registry).await.unwrap();
    runtime
        .approve_tool_call(&started.id, &waiting.pending_approvals[0].call_id)
        .await
        .unwrap();
    let finished = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&started.id).await.unwrap();
            if current.status == RunStatus::Success {
                return current;
            }
            assert_ne!(current.status, RunStatus::Failed, "{:?}", current.error);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        finished.target.version.as_deref(),
        Some(first.version.as_str())
    );
    assert_eq!(finished.output, Some(json!("old approval result")));
    assert_eq!(
        run(&runtime, "new-after-resume", &second.version)
            .await
            .output,
        Some(json!("new model result"))
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
