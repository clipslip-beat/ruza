//! Resumable async four-stage scoring pipeline. Intermediate results are stored only in private case JSON and do not enter public experiment projections.
use super::*;
use std::collections::BTreeMap;

/// Fixed execution order; once a stage commits, recovery skips it.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum PipelineStage {
    Preprocess,
    Analyze,
    Score,
    Reason,
}

impl PipelineStage {
    fn name(self) -> &'static str {
        match self {
            Self::Preprocess => "preprocess",
            Self::Analyze => "analyze",
            Self::Score => "score",
            Self::Reason => "reason",
        }
    }
}

/// Each stage reads the fixed case and accumulated results from previously committed stages.
#[derive(Clone, Debug)]
pub struct PipelineContext {
    pub sample: ScorerInput,
    pub results: BTreeMap<PipelineStage, Value>,
}

/// Any stage may independently terminate as unscorable; reasons are author-provided public content.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PipelineOutput {
    Continue { value: Value },
    NotScorable { reason: String },
}

type StageFuture = Pin<Box<dyn Future<Output = Result<PipelineOutput>> + Send>>;
type StageHandler = dyn Fn(PipelineContext) -> StageFuture + Send + Sync;

/// `score` returns a finite JSON number; `reason` returns a JSON string.
/// Serialized output per stage is capped at 1 MiB, and public reasons at 16 KiB.
/// Uncommitted stages may be recomputed, so repeatable read-only I/O is allowed; model calls may be billed again.
/// External side effects or spawning detached tasks are forbidden, and single-invocation model calls are not guaranteed.
/// Changing the closure, timeout, or output format requires bumping the registered version.
#[derive(Clone)]
pub struct ScorerPipeline {
    stages: [Arc<StageHandler>; 4],
}

impl ScorerPipeline {
    /// All four stages share the same input/output contract and may capture author dependencies such as read-only model clients.
    pub fn new<P, A, S, R, PF, AF, SF, RF>(preprocess: P, analyze: A, score: S, reason: R) -> Self
    where
        P: Fn(PipelineContext) -> PF + Send + Sync + 'static,
        A: Fn(PipelineContext) -> AF + Send + Sync + 'static,
        S: Fn(PipelineContext) -> SF + Send + Sync + 'static,
        R: Fn(PipelineContext) -> RF + Send + Sync + 'static,
        PF: Future<Output = Result<PipelineOutput>> + Send + 'static,
        AF: Future<Output = Result<PipelineOutput>> + Send + 'static,
        SF: Future<Output = Result<PipelineOutput>> + Send + 'static,
        RF: Future<Output = Result<PipelineOutput>> + Send + 'static,
    {
        Self {
            stages: [
                Arc::new(move |input| Box::pin(preprocess(input))),
                Arc::new(move |input| Box::pin(analyze(input))),
                Arc::new(move |input| Box::pin(score(input))),
                Arc::new(move |input| Box::pin(reason(input))),
            ],
        }
    }
}

#[derive(Clone)]
pub(super) struct RegisteredPipeline {
    pipeline: ScorerPipeline,
    timeout: Duration,
}

impl crate::Registry {
    /// Registers an exact pipeline version in the non-overwritable namespace shared with sync and single-stage async scorers.
    /// `timeout_ms` is the per-stage timeout in the range `1..=86_400_000` ms.
    pub fn register_scorer_pipeline(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        timeout_ms: u64,
        pipeline: ScorerPipeline,
    ) -> Result<()> {
        let key = (id.into(), version.into());
        if key.0.trim().is_empty()
            || key.1.trim().is_empty()
            || !(1..=86_400_000).contains(&timeout_ms)
        {
            return Err(Error::Invalid(
                "scorer ID, version, and timeout must be valid".into(),
            ));
        }
        if self.custom_scorers.contains(&key) {
            return Err(Error::Conflict(
                "scorer version is already registered".into(),
            ));
        }
        self.custom_scorers.pipelines.insert(
            key,
            RegisteredPipeline {
                pipeline,
                timeout: Duration::from_millis(timeout_ms),
            },
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum CommittedStage {
    Output { output: PipelineOutput },
    Failed { message: String },
}

pub(super) async fn execute_registered_pipeline<Active, ActiveFut, Commit, CommitFut>(
    runtime: &Runtime,
    scorer: &Scorer,
    input: ScorerInput,
    mut committed: BTreeMap<PipelineStage, CommittedStage>,
    mut is_active: Active,
    mut persist_stage: Commit,
) -> Result<CustomOutcome>
where
    Active: FnMut() -> ActiveFut,
    ActiveFut: Future<Output = Result<bool>>,
    Commit: FnMut(BTreeMap<PipelineStage, CommittedStage>) -> CommitFut,
    CommitFut: Future<Output = Result<bool>>,
{
    let key = (scorer.id.clone(), scorer.version.clone());
    let registered = runtime
        .inner
        .registry
        .custom_scorers
        .pipelines
        .get(&key)
        .ok_or_else(|| Error::Conflict("scoring pipeline version is unavailable".into()))?;
    let mut results = BTreeMap::new();
    for (index, stage) in [
        PipelineStage::Preprocess,
        PipelineStage::Analyze,
        PipelineStage::Score,
        PipelineStage::Reason,
    ]
    .into_iter()
    .enumerate()
    {
        if runtime.inner.shutdown.is_cancelled() || !is_active().await? {
            return Ok(CustomOutcome::Interrupted);
        }
        if let std::collections::btree_map::Entry::Vacant(entry) = committed.entry(stage) {
            let handler = registered.pipeline.stages[index].clone();
            let context = PipelineContext {
                sample: input.clone(),
                results: results.clone(),
            };
            let future =
                std::panic::AssertUnwindSafe(async move { handler(context).await }).catch_unwind();
            tokio::pin!(future);
            let deadline = tokio::time::sleep(registered.timeout);
            tokio::pin!(deadline);
            let mut check = tokio::time::interval(Duration::from_millis(20));
            let output = loop {
                tokio::select! {
                    biased;
                    _ = runtime.inner.shutdown.cancelled() => return Ok(CustomOutcome::Interrupted),
                    _ = &mut deadline => break Err("timeout"),
                    result = &mut future => break match result {
                        Ok(Ok(output)) => Ok(output),
                        Ok(Err(_)) => Err("execution_failed"),
                        Err(_) => Err("panic"),
                    },
                    _ = check.tick() => {
                        if !is_active().await? {
                            return Ok(CustomOutcome::Interrupted);
                        }
                    }
                }
            };
            let output = output.and_then(|output| {
                let valid_size =
                    serde_json::to_vec(&output).is_ok_and(|bytes| bytes.len() <= 1_048_576);
                let valid_reason = match &output {
                    PipelineOutput::NotScorable { reason } => reason.len() <= 16_384,
                    PipelineOutput::Continue { value } if stage == PipelineStage::Reason => {
                        value.as_str().is_none_or(|reason| reason.len() <= 16_384)
                    }
                    _ => true,
                };
                if !valid_size || !valid_reason {
                    return Err("invalid_output");
                }
                match &output {
                    PipelineOutput::Continue { value }
                        if stage == PipelineStage::Score
                            && !value.as_f64().is_some_and(f64::is_finite) =>
                    {
                        Err("invalid_output")
                    }
                    PipelineOutput::Continue { value }
                        if stage == PipelineStage::Reason && !value.is_string() =>
                    {
                        Err("invalid_output")
                    }
                    _ => Ok(output),
                }
            });
            entry.insert(match output {
                Ok(output) => CommittedStage::Output { output },
                Err(category) => CommittedStage::Failed {
                    message: format!("{}: {category}", stage.name()),
                },
            });
            if !persist_stage(committed.clone()).await? {
                return Ok(CustomOutcome::Interrupted);
            }
        }
        match &committed[&stage] {
            CommittedStage::Output {
                output: PipelineOutput::Continue { value },
            } => {
                results.insert(stage, value.clone());
            }
            CommittedStage::Output {
                output: PipelineOutput::NotScorable { reason },
            } => {
                return Ok(CustomOutcome::Finished(Ok(ScorerOutcome::NotScorable {
                    reason: reason.clone(),
                })));
            }
            CommittedStage::Failed { message } => {
                return Ok(CustomOutcome::Finished(Err(Error::Conflict(
                    message.clone(),
                ))));
            }
        }
    }
    Ok(CustomOutcome::Finished(Ok(ScorerOutcome::Score {
        value: results[&PipelineStage::Score]
            .as_f64()
            .ok_or_else(|| Error::Internal("invalid submitted score format".into()))?,
        reason: results[&PipelineStage::Reason].as_str().map(str::to_owned),
    })))
}

pub(super) async fn run_pipeline(
    runtime: &Runtime,
    experiment_id: &str,
    scorer: &Scorer,
    case: &ExperimentCase,
    input: ScorerInput,
) -> Result<CustomOutcome> {
    let key = (scorer.id.clone(), scorer.version.clone());
    if !runtime
        .inner
        .registry
        .custom_scorers
        .pipelines
        .contains_key(&key)
    {
        return Err(Error::Conflict(
            "scoring pipeline version is unavailable".into(),
        ));
    }
    let state_key = serde_json::to_string(&key)?;
    let raw: String =
        sqlx::query_scalar("SELECT data FROM eval_cases WHERE experiment_id=? AND case_id=?")
            .bind(experiment_id)
            .bind(&case.case_id)
            .fetch_one(&runtime.inner.pool)
            .await?;
    let raw: Value = serde_json::from_str(&raw)?;
    let committed: BTreeMap<PipelineStage, CommittedStage> = raw
        .get("_scorer_pipeline")
        .and_then(|value| value.get(&state_key))
        .cloned()
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default();
    let case_id = case.case_id.clone();
    execute_registered_pipeline(
        runtime,
        scorer,
        input,
        committed,
        || async {
            Ok(runtime.get_experiment(experiment_id).await?.status == ExperimentStatus::Running)
        },
        |stages| {
            let state_key = state_key.clone();
            let case_id = case_id.clone();
            async move {
                let _guard = runtime.inner.gate.lock().await;
                if runtime.inner.shutdown.is_cancelled()
                    || runtime.get_experiment(experiment_id).await?.status
                        != ExperimentStatus::Running
                {
                    return Ok(false);
                }
                // Commit the entire private field together to avoid JSON path escaping ambiguities for scorer IDs.
                let raw: String = sqlx::query_scalar(
                    "SELECT data FROM eval_cases WHERE experiment_id=? AND case_id=?",
                )
                .bind(experiment_id)
                .bind(&case_id)
                .fetch_one(&runtime.inner.pool)
                .await?;
                let mut raw: Value = serde_json::from_str(&raw)?;
                if raw.get("_scorer_pipeline").is_none() {
                    raw["_scorer_pipeline"] = serde_json::json!({});
                }
                raw["_scorer_pipeline"][&state_key] = serde_json::to_value(&stages)?;
                sqlx::query("UPDATE eval_cases SET data=? WHERE experiment_id=? AND case_id=?")
                    .bind(encode(&raw)?)
                    .bind(experiment_id)
                    .bind(&case_id)
                    .execute(&runtime.inner.pool)
                    .await?;
                Ok(true)
            }
        },
    )
    .await
}
