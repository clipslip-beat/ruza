//! Datasets, experiments and scorers against a deterministic workflow:
//! `cargo run --locked -p ruza --example evaluation`.

use ruza::{
    DefinitionKind, DefinitionRef, Registry, Runtime, Workflow, WorkflowNode,
    eval::{DatasetItem, ExperimentSpec, ExperimentStatus, Scorer, ScorerKind},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Duration;

#[derive(Deserialize, JsonSchema)]
struct Question {
    text: String,
}
#[derive(Serialize, JsonSchema)]
struct Answer {
    text: String,
}

#[tokio::main]
async fn main() -> ruza::Result<()> {
    let mut registry = Registry::new();
    // The system under test: a workflow that upper-cases its input.
    registry.register_tool::<Question, Answer, _>("shout", "1", false, |_, input| {
        Ok(Answer {
            text: input.text.to_uppercase(),
        })
    })?;
    registry.register_workflow(Workflow::new(
        "shouter",
        "1",
        WorkflowNode::tool("shout", "shout"),
    ))?;
    // A custom scorer is a pure function of input, output and expected value. Changing it
    // requires a new version so stored scores stay comparable.
    registry.register_custom_scorer("length_ratio", "1", |case| {
        let produced = case.output["text"].as_str().unwrap_or_default().len() as f64;
        let wanted = case.expected["text"].as_str().unwrap_or_default().len() as f64;
        Ok(if wanted == 0.0 {
            0.0
        } else {
            (produced / wanted).min(1.0)
        })
    })?;

    let directory = tempfile::tempdir()?;
    let runtime = Runtime::open(directory.path().join("evaluation.sqlite"), registry).await?;

    // Each save creates a new immutable dataset version.
    let dataset = runtime
        .save_dataset_version(
            "greetings",
            vec![
                DatasetItem {
                    id: "hello".into(),
                    input: json!({"text": "hello"}),
                    expected: json!({"text": "HELLO"}),
                },
                DatasetItem {
                    id: "typo".into(),
                    input: json!({"text": "helo"}),
                    expected: json!({"text": "HELLO"}),
                },
            ],
        )
        .await?;

    let scorer = |id: &str, kind| Scorer {
        id: id.into(),
        version: "1".into(),
        kind,
    };
    // The request ID makes the call idempotent: repeating it returns the same experiment.
    let experiment = runtime
        .start_experiment(ExperimentSpec {
            request_id: "greetings-v1".into(),
            dataset: dataset.reference.clone(),
            target: DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "shouter".into(),
                version: "1".into(),
            },
            scorers: vec![
                scorer("exact", ScorerKind::Exact),
                scorer(
                    "has_text",
                    ScorerKind::Schema {
                        schema: json!({"type": "object", "required": ["text"]}),
                    },
                ),
                scorer("length_ratio", ScorerKind::Custom { config: json!({}) }),
            ],
        })
        .await?;

    // Cases run as durable runs in the background; poll until the experiment settles.
    let finished = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let current = runtime.get_experiment(&experiment.id).await?;
            if current.status != ExperimentStatus::Running {
                return Ok::<_, ruza::Error>(current);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(|_| ruza::Error::Internal("the experiment did not finish".into()))??;

    println!("experiment {:?}", finished.status);
    for case in &finished.cases {
        let scores: Vec<String> = case
            .scores
            .iter()
            .map(|score| format!("{}={:.2}", score.scorer_id, score.value))
            .collect();
        println!("  {}: {}", case.case_id, scores.join(" "));
    }
    runtime.shutdown(Duration::from_secs(5)).await?;
    Ok(())
}
