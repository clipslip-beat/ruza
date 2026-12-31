pub mod live;
mod pipeline;
pub mod scorers;

pub use live::{
    LiveScoreEligibility, LiveScoreFilter, LiveScoreRecord, LiveScoreStatus, LiveScoringConfig,
    should_sample_run,
};
#[allow(unused_imports)]
pub(crate) use live::{enqueue_for_completed_run_in_tx, recover_live_scores};
pub use pipeline::{PipelineContext, PipelineOutput, PipelineStage, ScorerPipeline};
pub use scorers::{
    ExperimentComparison, ScorerComparisonStats, SimilarityMetric, summarize_case_comparisons,
};

use crate::runtime::{IdKind, decode, encode, typed_id};
use crate::{
    DefinitionKind, DefinitionRef, Error, ErrorBody, ErrorCode, Result, RunStatus, Runtime,
    StartRun, Target, TargetKind,
};
use futures::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::Row;
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    pin::Pin,
    sync::Arc,
    time::Duration,
};

/// Custom scorers receive fixed case data and do not get runtime or network handles.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ScorerInput {
    pub input: Value,
    pub output: Value,
    pub expected: Value,
    pub config: Value,
}

/// Unscorable outcomes are distinct from execution failures; once either commits, the scorer is not invoked again.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScorerOutcome {
    Score { value: f64, reason: Option<String> },
    NotScorable { reason: String },
}

type ScorerFuture = Pin<Box<dyn Future<Output = Result<ScorerOutcome>> + Send>>;
type ScorerHandler = dyn Fn(ScorerInput) -> ScorerFuture + Send + Sync;

#[derive(Clone)]
struct RegisteredScorer {
    handler: Arc<ScorerHandler>,
    timeout: Duration,
}

#[derive(Clone, Default)]
pub(crate) struct ScorerRegistry {
    handlers: HashMap<(String, String), RegisteredScorer>,
    pipelines: HashMap<(String, String), pipeline::RegisteredPipeline>,
    pub(crate) live_scoring: Option<live::LiveScoringConfig>,
    pub(crate) live_runtime_state: live::LiveRuntimeState,
}

impl ScorerRegistry {
    pub(super) fn contains(&self, key: &(String, String)) -> bool {
        self.handlers.contains_key(key) || self.pipelines.contains_key(key)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct DatasetItem {
    pub id: String,
    pub input: Value,
    pub expected: Value,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DatasetRef {
    pub id: String,
    pub version: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct DatasetVersion {
    pub reference: DatasetRef,
    #[serde(alias = "cases")]
    pub items: Vec<DatasetItem>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScorerKind {
    Exact,
    Contains,
    Schema {
        schema: Value,
    },
    Regex {
        pattern: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pointer: Option<String>,
        #[serde(default)]
        case_insensitive: bool,
    },
    PatternMatch {
        terms: Vec<String>,
        #[serde(default)]
        match_all: bool,
        #[serde(default)]
        case_insensitive: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pointer: Option<String>,
    },
    Similarity {
        metric: SimilarityMetric,
        #[serde(default)]
        case_insensitive: bool,
        #[serde(default)]
        normalize_whitespace: bool,
    },
    JsonMatch {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pointer: Option<String>,
        #[serde(default)]
        allow_extra_fields: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        numeric_tolerance: Option<f64>,
    },
    ToolTrajectory {
        expected_tools: Vec<String>,
        #[serde(default)]
        exact_order: bool,
    },
    Budget {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_tool_calls: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_total_tokens: Option<u64>,
    },
    Custom {
        config: Value,
    },
    Judge {
        agent: DefinitionRef,
        rubric: String,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Scorer {
    pub id: String,
    pub version: String,
    pub kind: ScorerKind,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct EvalScore {
    pub scorer_id: String,
    pub scorer_version: String,
    pub value: f64,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub judge_run_id: Option<crate::RunId>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ScorerError {
    pub scorer_id: String,
    pub scorer_version: String,
    pub error: ErrorBody,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct NotScorable {
    pub scorer_id: String,
    pub scorer_version: String,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ExperimentSpec {
    pub request_id: String,
    pub dataset: DatasetRef,
    pub target: DefinitionRef,
    pub scorers: Vec<Scorer>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExperimentStatus {
    Running,
    Completed,
    Cancelled,
    Blocked,
    Failed,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CaseStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
    Blocked,
    OutcomeUnknown,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct JudgeRun {
    pub scorer_index: usize,
    pub scorer_id: String,
    pub scorer_version: String,
    pub agent: DefinitionRef,
    pub thread_id: crate::ThreadId,
    pub request_id: String,
    pub run_id: Option<crate::RunId>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ExperimentCase {
    pub case_id: String,
    pub thread_id: crate::ThreadId,
    pub run_id: Option<crate::RunId>,
    pub input: Value,
    pub expected: Value,
    pub output: Option<Value>,
    pub error: Option<ErrorBody>,
    pub status: CaseStatus,
    pub scores: Vec<EvalScore>,
    #[serde(default)]
    pub scorer_errors: Vec<ScorerError>,
    #[serde(default)]
    pub not_scorable: Vec<NotScorable>,
    #[serde(default)]
    pub judge_runs: Vec<JudgeRun>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Experiment {
    pub id: String,
    pub spec: ExperimentSpec,
    pub status: ExperimentStatus,
    pub error: Option<ErrorBody>,
    pub cases: Vec<ExperimentCase>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct CaseComparison {
    pub case_id: String,
    pub baseline: Option<ExperimentCase>,
    pub candidate: Option<ExperimentCase>,
}

impl crate::Registry {
    /// Registers a pure synchronous scoring function; the same ID and version cannot be overwritten.
    /// The function must have no external side effects and may be re-evaluated with the same input on crash recovery.
    /// Changing the implementation requires a new version; may only return finite numbers.
    pub fn register_custom_scorer<F>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(&ScorerInput) -> Result<f64> + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        self.register_async_scorer(id, version, 30_000, move |input| {
            let handler = handler.clone();
            async move {
                handler(&input).map(|value| ScorerOutcome::Score {
                    value,
                    reason: None,
                })
            }
        })
    }

    /// Registers a pure async scoring function; timeout is `1..=86_400_000` ms, and the same ID and version cannot be overwritten.
    /// Implementation or timeout policy changes require bumping the version. Pre-commit crashes may recompute; external side effects are forbidden.
    /// Cancellation, shutdown, or timeout drops the future; callers must not spawn tasks detached from it.
    /// The future must yield cooperatively; synchronous blocking code cannot be preempted by cooperative timeouts.
    pub fn register_async_scorer<F, Fut>(
        &mut self,
        id: impl Into<String>,
        version: impl Into<String>,
        timeout_ms: u64,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(ScorerInput) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<ScorerOutcome>> + Send + 'static,
    {
        let id = id.into();
        let version = version.into();
        if id.trim().is_empty()
            || version.trim().is_empty()
            || !(1..=86_400_000).contains(&timeout_ms)
        {
            return Err(Error::Invalid(
                "scorer ID, version, and timeout must be valid".into(),
            ));
        }
        let key = (id, version);
        if self.custom_scorers.contains(&key) {
            return Err(Error::Conflict(
                "scorer version is already registered".into(),
            ));
        }
        self.custom_scorers.handlers.insert(
            key,
            RegisteredScorer {
                handler: Arc::new(move |input| Box::pin(handler(input))),
                timeout: Duration::from_millis(timeout_ms),
            },
        );
        Ok(())
    }
}

impl Runtime {
    pub async fn save_dataset_version(
        &self,
        id: &str,
        items: Vec<DatasetItem>,
    ) -> Result<DatasetVersion> {
        if id.is_empty()
            || items.is_empty()
            || items.iter().any(|c| c.id.is_empty())
            || items.iter().map(|c| &c.id).collect::<HashSet<_>>().len() != items.len()
        {
            return Err(Error::Invalid(
                "dataset and case IDs must be non-empty and unique".into(),
            ));
        }
        let _guard = self.inner.gate.lock().await;
        let version: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX(version),0)+1 FROM eval_datasets WHERE id=?")
                .bind(id)
                .fetch_one(&self.inner.pool)
                .await?;
        let dataset = DatasetVersion {
            reference: DatasetRef {
                id: id.into(),
                version,
            },
            items,
        };
        sqlx::query("INSERT INTO eval_datasets VALUES (?,?,?)")
            .bind(id)
            .bind(version)
            .bind(encode(&dataset)?)
            .execute(&self.inner.pool)
            .await?;
        Ok(dataset)
    }
    pub async fn get_dataset_version(&self, reference: &DatasetRef) -> Result<DatasetVersion> {
        let row = sqlx::query("SELECT data FROM eval_datasets WHERE id=? AND version=?")
            .bind(&reference.id)
            .bind(reference.version)
            .fetch_optional(&self.inner.pool)
            .await?
            .ok_or_else(|| Error::NotFound("dataset version does not exist".into()))?;
        decode(row.get(0))
    }
    pub async fn list_dataset_versions(&self) -> Result<Vec<DatasetVersion>> {
        sqlx::query("SELECT data FROM eval_datasets ORDER BY id,version")
            .fetch_all(&self.inner.pool)
            .await?
            .iter()
            .map(|r| decode(r.get(0)))
            .collect()
    }
    pub async fn start_experiment(&self, spec: ExperimentSpec) -> Result<Experiment> {
        if let Some(row) = sqlx::query("SELECT id,spec FROM eval_experiments WHERE request_id=?")
            .bind(&spec.request_id)
            .fetch_optional(&self.inner.pool)
            .await?
        {
            let old: ExperimentSpec = decode(row.get(1))?;
            if old != spec {
                return Err(Error::Conflict(
                    "experiment request_id is already used for a different request".into(),
                ));
            }
            return self.get_experiment(row.get(0)).await;
        }
        if spec.request_id.is_empty()
            || spec.scorers.is_empty()
            || spec
                .scorers
                .iter()
                .any(|s| s.id.is_empty() || s.version.is_empty())
            || spec
                .scorers
                .iter()
                .map(|s| &s.id)
                .collect::<HashSet<_>>()
                .len()
                != spec.scorers.len()
        {
            return Err(Error::Invalid(
                "invalid experiment request and scorer ID".into(),
            ));
        }
        scorers::compile_scorers(&spec.scorers)?;
        for scorer in &spec.scorers {
            if matches!(scorer.kind, ScorerKind::Custom { .. })
                && !self
                    .inner
                    .registry
                    .custom_scorers
                    .contains(&(scorer.id.clone(), scorer.version.clone()))
            {
                return Err(Error::Conflict(format!(
                    "custom scorer version is unavailable: {}@{}",
                    scorer.id, scorer.version
                )));
            }
        }
        for scorer in &spec.scorers {
            if let ScorerKind::Judge { agent, .. } = &scorer.kind {
                if agent.kind != DefinitionKind::Agent {
                    return Err(Error::Invalid("judge target must be an agent".into()));
                }
                if self.requires_interaction(agent).await? {
                    return Err(Error::Conflict(
                        "judge agent requires human interaction".into(),
                    ));
                }
            }
        }
        let dataset = self.get_dataset_version(&spec.dataset).await?;
        if !matches!(
            spec.target.kind,
            DefinitionKind::Agent | DefinitionKind::Workflow
        ) {
            return Err(Error::Invalid(
                "experiment target must be an agent or workflow".into(),
            ));
        }
        if self.requires_interaction(&spec.target).await? {
            return Err(Error::Conflict(
                "experiment target contains nodes requiring human approval or interactive wait"
                    .into(),
            ));
        }
        let _guard = self.inner.gate.lock().await;
        if let Some(row) = sqlx::query("SELECT id,spec FROM eval_experiments WHERE request_id=?")
            .bind(&spec.request_id)
            .fetch_optional(&self.inner.pool)
            .await?
        {
            let old: ExperimentSpec = decode(row.get(1))?;
            if old != spec {
                return Err(Error::Conflict(
                    "experiment request_id is already used for a different request".into(),
                ));
            }
            let existing_id: String = row.get(0);
            drop(_guard);
            return self.get_experiment(&existing_id).await;
        }
        for row in sqlx::query("SELECT spec FROM eval_experiments")
            .fetch_all(&self.inner.pool)
            .await?
        {
            let previous: ExperimentSpec = decode(row.get(0))?;
            for scorer in &spec.scorers {
                if previous.scorers.iter().any(|old| {
                    old.id == scorer.id && old.version == scorer.version && old != scorer
                }) {
                    return Err(Error::Conflict(
                        "scorer version is already bound to another config".into(),
                    ));
                }
            }
        }
        let experiment_id = typed_id(IdKind::Experiment);
        let cases = dataset
            .items
            .into_iter()
            .map(|case| ExperimentCase {
                case_id: case.id.clone(),
                thread_id: typed_id(IdKind::Thread).into(),
                run_id: None,
                input: case.input,
                expected: case.expected,
                output: None,
                error: None,
                status: CaseStatus::Pending,
                scores: vec![],
                scorer_errors: vec![],
                not_scorable: vec![],
                judge_runs: spec
                    .scorers
                    .iter()
                    .enumerate()
                    .filter_map(|(index, scorer)| {
                        if let ScorerKind::Judge { agent, .. } = &scorer.kind {
                            Some(JudgeRun {
                                scorer_index: index,
                                scorer_id: scorer.id.clone(),
                                scorer_version: scorer.version.clone(),
                                agent: agent.clone(),
                                thread_id: typed_id(IdKind::Thread).into(),
                                request_id: format!("eval-judge:{}", typed_id(IdKind::Request)),
                                run_id: None,
                            })
                        } else {
                            None
                        }
                    })
                    .collect(),
            })
            .collect::<Vec<_>>();
        let experiment = Experiment {
            id: experiment_id.clone(),
            spec: spec.clone(),
            status: ExperimentStatus::Running,
            error: None,
            cases,
        };
        let mut tx = self
            .inner
            .pool
            .begin_with(crate::runtime::BEGIN_WRITE)
            .await?;
        sqlx::query("INSERT INTO eval_experiments VALUES (?,?,?,?)")
            .bind(&experiment_id)
            .bind(&spec.request_id)
            .bind(encode(&spec)?)
            .bind(encode(&experiment)?)
            .execute(&mut *tx)
            .await?;
        for case in &experiment.cases {
            let time = crate::runtime::now();
            let thread = crate::Thread {
                id: case.thread_id.clone(),
                title: format!("experiment {} / {}", experiment_id, case.case_id),
                archived: false,
                resource_id: format!("experiment:{experiment_id}"),
                created_at: time.clone(),
                updated_at: time,
            };
            sqlx::query("INSERT INTO threads VALUES (?,?)")
                .bind(&thread.id)
                .bind(encode(&thread)?)
                .execute(&mut *tx)
                .await?;
            for judge in &case.judge_runs {
                let time = crate::runtime::now();
                let thread = crate::Thread {
                    id: judge.thread_id.clone(),
                    title: format!("experiment judge {} / {}", experiment_id, case.case_id),
                    archived: false,
                    resource_id: format!("experiment:{experiment_id}"),
                    created_at: time.clone(),
                    updated_at: time,
                };
                sqlx::query("INSERT INTO threads VALUES (?,?)")
                    .bind(&thread.id)
                    .bind(encode(&thread)?)
                    .execute(&mut *tx)
                    .await?;
            }
            sqlx::query("INSERT INTO eval_cases VALUES (?,?,?)")
                .bind(&experiment_id)
                .bind(&case.case_id)
                .bind(encode(case)?)
                .execute(&mut *tx)
                .await?;
            for judge in &case.judge_runs {
                sqlx::query("INSERT INTO judge_reservations (request_id,thread_id,experiment_id,case_id,scorer_index) VALUES (?,?,?,?,?)")
                    .bind(&judge.request_id).bind(&judge.thread_id).bind(&experiment_id).bind(&case.case_id)
                    .bind(i64::try_from(judge.scorer_index).map_err(|_| Error::Invalid("scorer index out of range".into()))?)
                    .execute(&mut *tx).await?;
            }
        }
        tx.commit().await?;
        drop(_guard);
        schedule(self.clone(), experiment_id);
        Ok(experiment)
    }
    pub async fn get_experiment(&self, experiment_id: &str) -> Result<Experiment> {
        let row = sqlx::query("SELECT data FROM eval_experiments WHERE id=?")
            .bind(experiment_id)
            .fetch_optional(&self.inner.pool)
            .await?
            .ok_or_else(|| Error::NotFound("experiment does not exist".into()))?;
        let mut experiment: Experiment = decode(row.get(0))?;
        experiment.cases =
            sqlx::query("SELECT data FROM eval_cases WHERE experiment_id=? ORDER BY rowid")
                .bind(experiment_id)
                .fetch_all(&self.inner.pool)
                .await?
                .iter()
                .map(|r| decode(r.get(0)))
                .collect::<Result<_>>()?;
        Ok(experiment)
    }
    pub async fn list_experiments(&self) -> Result<Vec<Experiment>> {
        let ids: Vec<String> = sqlx::query_scalar("SELECT id FROM eval_experiments ORDER BY rowid")
            .fetch_all(&self.inner.pool)
            .await?;
        let mut result = Vec::with_capacity(ids.len());
        for id in ids {
            result.push(self.get_experiment(&id).await?);
        }
        Ok(result)
    }
    pub async fn cancel_experiment(&self, experiment_id: &str) -> Result<Experiment> {
        let mut tx = self.write_tx().await?;
        let mut experiment = self.get_experiment(experiment_id).await?;
        if matches!(
            experiment.status,
            ExperimentStatus::Running | ExperimentStatus::Blocked
        ) {
            experiment.status = ExperimentStatus::Cancelled;
            sqlx::query("UPDATE eval_experiments SET data=? WHERE id=?")
                .bind(encode(&experiment)?)
                .bind(experiment_id)
                .execute(tx.db())
                .await?;
            for case in &experiment.cases {
                for run_id in case.run_id.iter().chain(
                    case.judge_runs
                        .iter()
                        .filter_map(|judge| judge.run_id.as_ref()),
                ) {
                    let run = tx.get_run(run_id).await?;
                    if matches!(
                        run.status,
                        RunStatus::Waiting
                            | RunStatus::Running
                            | RunStatus::Suspended
                            | RunStatus::OutcomeUnknown
                    ) {
                        tx.request_stop(
                            run_id,
                            &crate::StopIntent {
                                kind: crate::StopKind::Canceled,
                                error: None,
                                requested_at: crate::runtime::now(),
                            },
                        )
                        .await?;
                    }
                }
            }
        }
        tx.commit().await?;
        for case in &experiment.cases {
            for run_id in case.run_id.iter().chain(
                case.judge_runs
                    .iter()
                    .filter_map(|judge| judge.run_id.as_ref()),
            ) {
                match self.cancel(run_id).await {
                    Ok(_) | Err(Error::Conflict(_)) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        for case in &mut experiment.cases {
            reconcile_cancelled_case(self, experiment_id, case).await?;
        }
        Ok(experiment)
    }
    /// Re-reads the existing run after manual reconciliation without re-dispatching unknown effects.
    pub async fn resume_experiment(&self, experiment_id: &str) -> Result<Experiment> {
        let _guard = self.inner.gate.lock().await;
        let mut experiment = self.get_experiment(experiment_id).await?;
        if experiment.status != ExperimentStatus::Blocked {
            return Err(Error::Conflict(
                "experiment is not awaiting reconciliation".into(),
            ));
        }
        for case in &mut experiment.cases {
            if matches!(
                case.status,
                CaseStatus::Blocked | CaseStatus::OutcomeUnknown
            ) {
                let run_id = case
                    .run_id
                    .as_ref()
                    .ok_or_else(|| Error::Conflict("case is missing run ID".into()))?;
                let run = self.get_run(run_id).await?;
                if matches!(run.status, RunStatus::OutcomeUnknown | RunStatus::Suspended) {
                    return Err(Error::Conflict(
                        "run still requires manual reconciliation".into(),
                    ));
                }
                for judge in &case.judge_runs {
                    if let Some(run_id) = &judge.run_id {
                        let judge_run = self.get_run(run_id).await?;
                        if matches!(
                            judge_run.status,
                            RunStatus::OutcomeUnknown | RunStatus::Suspended
                        ) {
                            return Err(Error::Conflict(
                                "judge run still requires manual reconciliation".into(),
                            ));
                        }
                    }
                }
                case.status = CaseStatus::Running;
            }
        }
        let mut tx = self
            .inner
            .pool
            .begin_with(crate::runtime::BEGIN_WRITE)
            .await?;
        for case in &experiment.cases {
            sqlx::query("UPDATE eval_cases SET data=? WHERE experiment_id=? AND case_id=?")
                .bind(encode(case)?)
                .bind(experiment_id)
                .bind(&case.case_id)
                .execute(&mut *tx)
                .await?;
        }
        experiment.status = ExperimentStatus::Running;
        sqlx::query("UPDATE eval_experiments SET data=? WHERE id=?")
            .bind(encode(&experiment)?)
            .bind(experiment_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        drop(_guard);
        schedule(self.clone(), experiment_id.to_owned());
        Ok(experiment)
    }
    pub async fn compare_experiments(
        &self,
        baseline: &str,
        candidate: &str,
    ) -> Result<Vec<CaseComparison>> {
        let baseline = self.get_experiment(baseline).await?;
        let candidate = self.get_experiment(candidate).await?;
        if baseline.spec.dataset != candidate.spec.dataset {
            return Err(Error::Conflict(
                "can only compare runs on the same dataset version".into(),
            ));
        }
        let mut ids = baseline
            .cases
            .iter()
            .chain(candidate.cases.iter())
            .map(|c| c.case_id.clone())
            .collect::<Vec<_>>();
        ids.sort();
        ids.dedup();
        Ok(ids
            .into_iter()
            .map(|id| CaseComparison {
                baseline: baseline.cases.iter().find(|c| c.case_id == id).cloned(),
                candidate: candidate.cases.iter().find(|c| c.case_id == id).cloned(),
                case_id: id,
            })
            .collect())
    }

    pub async fn compare_experiment_summary(
        &self,
        baseline: &str,
        candidate: &str,
    ) -> Result<ExperimentComparison> {
        Ok(ExperimentComparison::new(
            self.compare_experiments(baseline, candidate).await?,
        ))
    }
}
async fn save_experiment(runtime: &Runtime, experiment: &Experiment) -> Result<()> {
    sqlx::query("UPDATE eval_experiments SET data=? WHERE id=?")
        .bind(encode(experiment)?)
        .bind(&experiment.id)
        .execute(&runtime.inner.pool)
        .await?;
    Ok(())
}
async fn save_case(runtime: &Runtime, experiment_id: &str, case: &ExperimentCase) -> Result<()> {
    let raw: String =
        sqlx::query_scalar("SELECT data FROM eval_cases WHERE experiment_id=? AND case_id=?")
            .bind(experiment_id)
            .bind(&case.case_id)
            .fetch_one(&runtime.inner.pool)
            .await?;
    let old: Value = decode(&raw)?;
    let mut value = serde_json::to_value(case)?;
    if let Some(state) = old.get("_scorer_pipeline") {
        value["_scorer_pipeline"] = state.clone();
    }
    sqlx::query("UPDATE eval_cases SET data=? WHERE experiment_id=? AND case_id=?")
        .bind(encode(&value)?)
        .bind(experiment_id)
        .bind(&case.case_id)
        .execute(&runtime.inner.pool)
        .await?;
    Ok(())
}
async fn save_case_if_active(
    runtime: &Runtime,
    experiment_id: &str,
    case: &ExperimentCase,
) -> Result<bool> {
    let _guard = runtime.inner.gate.lock().await;
    if runtime.get_experiment(experiment_id).await?.status != ExperimentStatus::Running {
        return Ok(false);
    }
    save_case(runtime, experiment_id, case).await?;
    Ok(true)
}
fn schedule(runtime: Runtime, id: String) {
    let tasks = runtime.inner.tasks.clone();
    tasks.spawn(async move {
        if let Err(error) = execute(&runtime, &id).await {
            let _guard = runtime.inner.gate.lock().await;
            if let Ok(mut experiment) = runtime.get_experiment(&id).await {
                if experiment.status != ExperimentStatus::Running {
                    return;
                }
                experiment.status = ExperimentStatus::Failed;
                experiment.error = Some(ErrorBody {
                    code: ErrorCode::ExperimentFailed,
                    message: error.to_string(),
                });
                let _ = save_experiment(&runtime, &experiment).await;
            }
        }
    });
}
impl Runtime {
    pub(crate) async fn recover_experiments(&self) -> Result<()> {
        for experiment in self.list_experiments().await? {
            if experiment.status == ExperimentStatus::Running {
                schedule(self.clone(), experiment.id);
            } else if experiment.status == ExperimentStatus::Cancelled {
                for mut case in experiment.cases {
                    reconcile_cancelled_case(self, &experiment.id, &mut case).await?;
                }
            }
        }
        self.recover_live_scores().await?;
        Ok(())
    }
}
async fn execute(runtime: &Runtime, experiment_id: &str) -> Result<()> {
    let initial = runtime.get_experiment(experiment_id).await?;
    let compiled = scorers::compile_scorers(&initial.spec.scorers)?;
    for mut case in initial.cases {
        if runtime.inner.shutdown.is_cancelled() {
            return Ok(());
        }
        if runtime.get_experiment(experiment_id).await?.status != ExperimentStatus::Running {
            break;
        }
        if !matches!(case.status, CaseStatus::Pending | CaseStatus::Running) {
            continue;
        }
        let run = runtime
            .start_experiment_case(
                experiment_id,
                &case.case_id,
                StartRun::new(
                    format!("eval:{experiment_id}:{}", case.case_id),
                    case.thread_id.clone(),
                    Target {
                        kind: match initial.spec.target.kind {
                            DefinitionKind::Agent => TargetKind::Agent,
                            DefinitionKind::Workflow => TargetKind::Workflow,
                            _ => {
                                return Err(Error::Invalid(
                                    "invalid experiment target type".into(),
                                ));
                            }
                        },
                        id: initial.spec.target.id.clone(),
                        version: Some(initial.spec.target.version.clone()),
                    },
                    case.input.clone(),
                )
                .with_context_window(crate::memory::ContextWindow {
                    last_messages: 0,
                    max_chars: 0,
                }),
            )
            .await;
        let run = match run {
            Ok(run) => run,
            Err(error) => {
                if runtime.get_experiment(experiment_id).await?.status != ExperimentStatus::Running
                {
                    return Ok(());
                }
                case.status = CaseStatus::Failed;
                case.error = Some(ErrorBody {
                    code: ErrorCode::StartFailed,
                    message: error.to_string(),
                });
                if !save_case_if_active(runtime, experiment_id, &case).await? {
                    return Ok(());
                }
                continue;
            }
        };
        case.run_id = Some(run.id.clone());
        case.status = CaseStatus::Running;
        if !save_case_if_active(runtime, experiment_id, &case).await? {
            return Ok(());
        }
        loop {
            if runtime.inner.shutdown.is_cancelled() {
                return Ok(());
            }
            if runtime.get_experiment(experiment_id).await?.status != ExperimentStatus::Running {
                return Ok(());
            }
            let current = runtime.get_run(&run.id).await?;
            match current.status {
                RunStatus::Waiting | RunStatus::Running => {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await
                }
                RunStatus::Success => {
                    case.output = current.completed_output();
                    // Persist target output first; judge admission only accepts completed target runs.
                    if !save_case_if_active(runtime, experiment_id, &case).await? {
                        return Ok(());
                    }
                    match score_case(
                        runtime,
                        experiment_id,
                        &initial.spec.scorers,
                        &compiled,
                        &mut case,
                    )
                    .await?
                    {
                        ScoreProgress::Finished => case.status = CaseStatus::Completed,
                        ScoreProgress::Blocked => case.status = CaseStatus::OutcomeUnknown,
                        ScoreProgress::Interrupted => return Ok(()),
                    }
                    if !save_case_if_active(runtime, experiment_id, &case).await? {
                        return Ok(());
                    }
                    break;
                }
                status => {
                    case.status = match status {
                        RunStatus::Suspended => CaseStatus::Blocked,
                        RunStatus::OutcomeUnknown => CaseStatus::OutcomeUnknown,
                        RunStatus::Canceled => CaseStatus::Cancelled,
                        _ => CaseStatus::Failed,
                    };
                    case.error = current.error;
                    if !save_case_if_active(runtime, experiment_id, &case).await? {
                        return Ok(());
                    }
                    break;
                }
            }
        }
        if matches!(
            case.status,
            CaseStatus::Blocked | CaseStatus::OutcomeUnknown
        ) {
            break;
        }
    }
    let _guard = runtime.inner.gate.lock().await;
    let mut experiment = runtime.get_experiment(experiment_id).await?;
    if experiment.status == ExperimentStatus::Running {
        experiment.status = if experiment
            .cases
            .iter()
            .any(|c| matches!(c.status, CaseStatus::Blocked | CaseStatus::OutcomeUnknown))
        {
            ExperimentStatus::Blocked
        } else {
            ExperimentStatus::Completed
        };
        save_experiment(runtime, &experiment).await?;
    }
    Ok(())
}

async fn reconcile_cancelled_case(
    runtime: &Runtime,
    experiment_id: &str,
    case: &mut ExperimentCase,
) -> Result<()> {
    let mut unknown = false;
    let mut active = false;
    if let Some(run_id) = &case.run_id {
        let run = runtime.get_run(run_id).await?;
        unknown |= run.status == RunStatus::OutcomeUnknown;
        active |= matches!(
            run.status,
            RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
        );
        case.output = run.completed_output().or(run.output);
        case.error = run.error;
    }
    for judge in &case.judge_runs {
        if let Some(run_id) = &judge.run_id {
            let run = runtime.get_run(run_id).await?;
            unknown |= run.status == RunStatus::OutcomeUnknown;
            active |= matches!(
                run.status,
                RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
            );
        }
    }
    case.status = if unknown {
        CaseStatus::OutcomeUnknown
    } else if active {
        CaseStatus::Running
    } else if matches!(case.status, CaseStatus::Completed | CaseStatus::Failed) {
        case.status.clone()
    } else {
        CaseStatus::Cancelled
    };
    save_case(runtime, experiment_id, case).await
}

enum ScoreProgress {
    Finished,
    Blocked,
    Interrupted,
}

enum JudgeOutcome {
    Completed(Value, crate::RunId),
    Failed(Error),
    Blocked,
    Interrupted,
}

pub(super) enum CustomOutcome {
    Finished(Result<ScorerOutcome>),
    Interrupted,
}

pub(super) async fn execute_custom_handler<Active, ActiveFut>(
    runtime: &Runtime,
    scorer: &Scorer,
    input: ScorerInput,
    mut is_active: Active,
) -> Result<CustomOutcome>
where
    Active: FnMut() -> ActiveFut,
    ActiveFut: Future<Output = Result<bool>>,
{
    if runtime.inner.shutdown.is_cancelled() || !is_active().await? {
        return Ok(CustomOutcome::Interrupted);
    }
    let Some(registered) = runtime
        .inner
        .registry
        .custom_scorers
        .handlers
        .get(&(scorer.id.clone(), scorer.version.clone()))
    else {
        return Ok(CustomOutcome::Finished(Err(Error::Conflict(
            "custom scorer version is unavailable".into(),
        ))));
    };
    // Include future construction inside catch_unwind so a single scorer panic does not abort the entire experiment.
    let future =
        std::panic::AssertUnwindSafe(async { (registered.handler)(input).await }).catch_unwind();
    tokio::pin!(future);
    let deadline = tokio::time::sleep(registered.timeout);
    tokio::pin!(deadline);
    let mut check = tokio::time::interval(Duration::from_millis(20));
    loop {
        tokio::select! {
            biased;
            _ = runtime.inner.shutdown.cancelled() => return Ok(CustomOutcome::Interrupted),
            _ = &mut deadline => return Ok(CustomOutcome::Finished(Err(Error::Conflict("custom scorer timed out".into())))),
            result = &mut future => return Ok(CustomOutcome::Finished(match result {
                Ok(Ok(outcome)) => Ok(outcome),
                // Host errors may contain private sample data; public experiment results retain only a stable summary.
                Ok(Err(_)) => Err(Error::Conflict("custom scorer execution failed".into())),
                Err(_) => Err(Error::Internal("custom scorer terminated abnormally".into())),
            })),
            _ = check.tick() => {
                if !is_active().await? {
                    return Ok(CustomOutcome::Interrupted);
                }
            }
        }
    }
}

async fn run_custom_scorer(
    runtime: &Runtime,
    experiment_id: &str,
    scorer: &Scorer,
    input: ScorerInput,
) -> Result<CustomOutcome> {
    execute_custom_handler(runtime, scorer, input, || async {
        Ok(runtime.get_experiment(experiment_id).await?.status == ExperimentStatus::Running)
    })
    .await
}

async fn score_case(
    runtime: &Runtime,
    experiment_id: &str,
    scorers_list: &[Scorer],
    compiled_list: &[scorers::CompiledScorer],
    case: &mut ExperimentCase,
) -> Result<ScoreProgress> {
    let output = case.output.clone().unwrap_or(Value::Null);
    for (index, (scorer, compiled)) in scorers_list.iter().zip(compiled_list).enumerate() {
        if case
            .scores
            .iter()
            .any(|score| score.scorer_id == scorer.id && score.scorer_version == scorer.version)
            || case
                .scorer_errors
                .iter()
                .any(|error| error.scorer_id == scorer.id && error.scorer_version == scorer.version)
            || case
                .not_scorable
                .iter()
                .any(|item| item.scorer_id == scorer.id && item.scorer_version == scorer.version)
        {
            continue;
        }
        let mut judge_run_id = None;
        let outcome = match &scorer.kind {
            ScorerKind::Custom { config } => {
                let input = ScorerInput {
                    input: case.input.clone(),
                    output: output.clone(),
                    expected: case.expected.clone(),
                    config: config.clone(),
                };
                let result = if runtime
                    .inner
                    .registry
                    .custom_scorers
                    .pipelines
                    .contains_key(&(scorer.id.clone(), scorer.version.clone()))
                {
                    pipeline::run_pipeline(runtime, experiment_id, scorer, case, input).await?
                } else {
                    run_custom_scorer(runtime, experiment_id, scorer, input).await?
                };
                match result {
                    CustomOutcome::Finished(outcome) => outcome,
                    CustomOutcome::Interrupted => return Ok(ScoreProgress::Interrupted),
                }
            }
            ScorerKind::Judge { .. } => {
                match run_judge(runtime, experiment_id, index, scorer, case).await? {
                    JudgeOutcome::Completed(value, run_id) => {
                        judge_run_id = Some(run_id);
                        parse_judge_result(value).map(|(value, reason)| ScorerOutcome::Score {
                            value,
                            reason: Some(reason),
                        })
                    }
                    JudgeOutcome::Failed(error) => Err(error),
                    JudgeOutcome::Blocked => return Ok(ScoreProgress::Blocked),
                    JudgeOutcome::Interrupted => return Ok(ScoreProgress::Interrupted),
                }
            }
            _ => {
                let ctx = scorers::BuiltinEvalContext {
                    runtime,
                    run_id: case.run_id.as_ref(),
                    output: &output,
                    expected: &case.expected,
                };
                scorers::evaluate_builtin_scorer(&ctx, scorer, compiled).await
            }
        }
        .and_then(|outcome| match outcome {
            ScorerOutcome::Score { value, .. } if !value.is_finite() => {
                Err(Error::Invalid("score must be a finite number".into()))
            }
            outcome => Ok(outcome),
        });
        match outcome {
            Ok(ScorerOutcome::Score { value, reason }) => case.scores.push(EvalScore {
                scorer_id: scorer.id.clone(),
                scorer_version: scorer.version.clone(),
                value,
                reason,
                judge_run_id,
            }),
            Ok(ScorerOutcome::NotScorable { reason }) => case.not_scorable.push(NotScorable {
                scorer_id: scorer.id.clone(),
                scorer_version: scorer.version.clone(),
                reason,
            }),
            Err(error) => case.scorer_errors.push(ScorerError {
                scorer_id: scorer.id.clone(),
                scorer_version: scorer.version.clone(),
                error: ErrorBody {
                    code: ErrorCode::ScorerFailed,
                    message: error.to_string(),
                },
            }),
        }
        if !save_case_if_active(runtime, experiment_id, case).await? {
            return Ok(ScoreProgress::Interrupted);
        }
    }
    Ok(ScoreProgress::Finished)
}

async fn run_judge(
    runtime: &Runtime,
    experiment_id: &str,
    index: usize,
    scorer: &Scorer,
    case: &mut ExperimentCase,
) -> Result<JudgeOutcome> {
    let ScorerKind::Judge { agent, .. } = &scorer.kind else {
        return Err(Error::Internal("invalid scorer type".into()));
    };
    let mapping = case
        .judge_runs
        .iter()
        .find(|judge| judge.scorer_index == index)
        .cloned()
        .ok_or_else(|| Error::Conflict("judge run mapping does not exist".into()))?;
    let request = StartRun::new(
        mapping.request_id.clone(),
        mapping.thread_id.clone(),
        Target {
            kind: TargetKind::Agent,
            id: agent.id.clone(),
            version: Some(agent.version.clone()),
        },
        judge_input(scorer, case)?,
    )
    .with_context_window(crate::memory::ContextWindow {
        last_messages: 0,
        max_chars: 0,
    });
    let run = match runtime
        .start_judge_if_active(experiment_id, &case.case_id, index, request)
        .await
    {
        Ok(run) => run,
        Err(error) => {
            if runtime.inner.shutdown.is_cancelled()
                || runtime.get_experiment(experiment_id).await?.status != ExperimentStatus::Running
            {
                return Ok(JudgeOutcome::Interrupted);
            }
            return Ok(JudgeOutcome::Failed(error));
        }
    };
    if let Some(judge) = case
        .judge_runs
        .iter_mut()
        .find(|judge| judge.scorer_index == index)
    {
        judge.run_id = Some(run.id.clone());
    }
    loop {
        if runtime.inner.shutdown.is_cancelled() {
            return Ok(JudgeOutcome::Interrupted);
        }
        if runtime.get_experiment(experiment_id).await?.status != ExperimentStatus::Running {
            return Ok(JudgeOutcome::Interrupted);
        }
        let current = runtime.get_run(&run.id).await?;
        match current.status {
            RunStatus::Waiting | RunStatus::Running => {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await
            }
            RunStatus::Success => {
                return Ok(JudgeOutcome::Completed(
                    current.completed_output().unwrap_or(Value::Null),
                    current.id,
                ));
            }
            RunStatus::OutcomeUnknown | RunStatus::Suspended => {
                return Ok(JudgeOutcome::Blocked);
            }
            RunStatus::Failed | RunStatus::Canceled | RunStatus::Tripwire => {
                return Ok(JudgeOutcome::Failed(Error::Conflict(
                    current
                        .error
                        .map(|e| e.message)
                        .unwrap_or_else(|| "judge run did not complete".into()),
                )));
            }
        }
    }
}

pub(super) fn judge_input_values(
    scorer: &Scorer,
    input: &Value,
    output: &Value,
    expected: &Value,
) -> Result<Value> {
    let ScorerKind::Judge { rubric, .. } = &scorer.kind else {
        return Err(Error::Invalid("scorer is not a model judge".into()));
    };
    let value = serde_json::json!({
        "instruction": "Evaluate the case according to the rubric and return a JSON object with a finite numeric value and a string reason.",
        "rubric": rubric,
        "input": input,
        "output": output,
        "expected": expected,
    });
    Ok(Value::String(serde_json::to_string(&value)?))
}

/// Builds replayable judge input, treating both rubric and case as ordinary input data.
pub(crate) fn judge_input(scorer: &Scorer, case: &ExperimentCase) -> Result<Value> {
    let output = case.output.clone().unwrap_or(Value::Null);
    judge_input_values(scorer, &case.input, &output, &case.expected)
}

pub(super) fn parse_judge_result(output: Value) -> Result<(f64, String)> {
    let value = match output {
        Value::String(text) => serde_json::from_str::<Value>(&text)
            .map_err(|_| Error::Invalid("judge output is not valid JSON".into()))?,
        value => value,
    };
    let object = value
        .as_object()
        .ok_or_else(|| Error::Invalid("judge output must be a JSON object".into()))?;
    let score = object
        .get("value")
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite())
        .ok_or_else(|| Error::Invalid("judge score must be a finite number".into()))?;
    let reason = object
        .get("reason")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Invalid("judge reason must be a string".into()))?;
    Ok((score, reason.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn dataset_legacy_cases_preserve_item_identity_order_and_version() {
        let items = json!([
            {"id": "second", "input": {"cases": [1]}, "expected": null},
            {"id": "first", "input": "中文", "expected": {"items": [2]}}
        ]);
        let dataset: DatasetVersion = serde_json::from_value(json!({
            "reference": {"id": "dataset", "version": 4},
            "cases": items.clone()
        }))
        .unwrap();
        assert_eq!(dataset.reference.version, 4);
        assert_eq!(dataset.items[0].id, "second");
        assert_eq!(dataset.items[1].id, "first");
        let current = json!({
            "reference": {"id": "dataset", "version": 4},
            "items": items.clone()
        });
        assert_eq!(serde_json::to_value(&dataset).unwrap(), current);
        assert_eq!(
            serde_json::from_value::<DatasetVersion>(current).unwrap(),
            dataset
        );
        for legacy in [items.clone(), Value::Null] {
            assert!(
                serde_json::from_value::<DatasetVersion>(json!({
                    "reference": {"id": "dataset", "version": 4},
                    "items": items.clone(),
                    "cases": legacy
                }))
                .is_err()
            );
        }
    }

    #[test]
    fn judge_output_accepts_object_or_strict_json_only() {
        assert_eq!(
            parse_judge_result(json!({"value": 0.5, "reason": "ok"})).unwrap(),
            (0.5, "ok".into())
        );
        assert_eq!(
            parse_judge_result(json!(r#"{"value":0.5,"reason":"ok"}"#)).unwrap(),
            (0.5, "ok".into())
        );
        assert!(parse_judge_result(json!("prefix {\"value\":0,\"reason\":\"ok\"}")).is_err());
        assert!(parse_judge_result(json!({"value":0})).is_err());
        assert!(parse_judge_result(json!({"value":"0", "reason":"ok"})).is_err());
    }

    #[test]
    fn schema_scorer_accepts_local_references_and_rejects_external_references() {
        let scorer = |schema| Scorer {
            id: "schema".into(),
            version: "1".into(),
            kind: ScorerKind::Schema { schema },
        };
        let local =
            scorer(json!({"$defs": {"answer": {"type": "integer"}}, "$ref": "#/$defs/answer"}));
        let validators = scorers::compile_scorers(&[local]).unwrap();
        let validator = validators[0].schema.as_ref().unwrap();
        assert!(validator.is_valid(&json!(1)));
        assert!(!validator.is_valid(&json!("wrong")));
        let external = scorer(json!({"$ref": "http://127.0.0.1:9/private?token=secret"}));
        let error = match scorers::compile_scorers(&[external]) {
            Err(error) => error,
            Ok(_) => panic!("external references must be rejected"),
        };
        assert!(!error.to_string().contains("secret"));
    }

    #[test]
    fn scorer_kind_preserves_wire_compatibility_for_all_variants() {
        assert_eq!(
            serde_json::to_value(ScorerKind::Exact).unwrap(),
            json!({"kind": "exact"})
        );
        assert_eq!(
            serde_json::to_value(ScorerKind::Contains).unwrap(),
            json!({"kind": "contains"})
        );
        let regex = ScorerKind::Regex {
            pattern: "^ok$".into(),
            pointer: None,
            case_insensitive: false,
        };
        let encoded = serde_json::to_value(&regex).unwrap();
        assert_eq!(
            encoded,
            json!({"kind": "regex", "pattern": "^ok$", "case_insensitive": false})
        );
        assert_eq!(
            serde_json::from_value::<ScorerKind>(encoded).unwrap(),
            regex
        );
    }

    #[tokio::test]
    async fn builtin_scorers_trajectory_budget_and_schema_privacy_work_in_experiments() {
        use crate::{Registry, Workflow, WorkflowNode};
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("step_a", "1", false, |_, input| Ok(input))
            .unwrap();
        registry
            .register_tool::<Value, Value, _>("step_b", "1", false, |_, input| Ok(input))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "pipeline",
                "1",
                WorkflowNode::sequence(
                    "seq",
                    vec![
                        WorkflowNode::tool("a", "step_a"),
                        WorkflowNode::tool("b", "step_b"),
                    ],
                ),
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("builtin.sqlite"), registry)
            .await
            .unwrap();
        let dataset = runtime
            .save_dataset_version(
                "builtin",
                vec![DatasetItem {
                    id: "c1".into(),
                    input: json!({"msg": "Hello   World", "val": 1.005, "secret": "private-value-xyz"}),
                    expected: json!({"val": 1.0}),
                }],
            )
            .await
            .unwrap();
        let exp = runtime
            .start_experiment(ExperimentSpec {
                request_id: "builtin-exp".into(),
                dataset: dataset.reference,
                target: DefinitionRef {
                    kind: DefinitionKind::Workflow,
                    id: "pipeline".into(),
                    version: "1".into(),
                },
                scorers: vec![
                    Scorer {
                        id: "pattern".into(),
                        version: "1".into(),
                        kind: ScorerKind::PatternMatch {
                            terms: vec!["hello".into(), "world".into()],
                            match_all: true,
                            case_insensitive: true,
                            pointer: Some("/msg".into()),
                        },
                    },
                    Scorer {
                        id: "json".into(),
                        version: "1".into(),
                        kind: ScorerKind::JsonMatch {
                            pointer: None,
                            allow_extra_fields: true,
                            numeric_tolerance: Some(0.01),
                        },
                    },
                    Scorer {
                        id: "traj".into(),
                        version: "1".into(),
                        kind: ScorerKind::ToolTrajectory {
                            expected_tools: vec!["step_a".into(), "step_b".into()],
                            exact_order: true,
                        },
                    },
                    Scorer {
                        id: "call_budget".into(),
                        version: "1".into(),
                        kind: ScorerKind::Budget {
                            max_tool_calls: Some(2),
                            max_total_tokens: None,
                        },
                    },
                    Scorer {
                        id: "token_budget".into(),
                        version: "1".into(),
                        kind: ScorerKind::Budget {
                            max_tool_calls: Some(2),
                            max_total_tokens: Some(100),
                        },
                    },
                    Scorer {
                        id: "bad_schema".into(),
                        version: "1".into(),
                        kind: ScorerKind::Schema {
                            schema: json!({
                                "type": "object",
                                "properties": { "secret": { "type": "integer" } }
                            }),
                        },
                    },
                ],
            })
            .await
            .unwrap();

        let done = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let cur = runtime.get_experiment(&exp.id).await.unwrap();
                if cur.status != ExperimentStatus::Running {
                    break cur;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        assert_eq!(done.status, ExperimentStatus::Completed);
        let case = &done.cases[0];
        assert_eq!(case.not_scorable.len(), 1);
        assert_eq!(case.not_scorable[0].scorer_id, "token_budget");

        let by_id: HashMap<_, _> = case
            .scores
            .iter()
            .map(|s| (s.scorer_id.as_str(), s))
            .collect();
        assert_eq!(by_id["pattern"].value, 1.0);
        assert_eq!(by_id["json"].value, 1.0);
        assert_eq!(by_id["traj"].value, 1.0);
        assert_eq!(by_id["call_budget"].value, 1.0);
        assert_eq!(by_id["bad_schema"].value, 0.0);
        let schema_reason = by_id["bad_schema"].reason.as_deref().unwrap();
        assert!(schema_reason.contains("/secret"));
        assert!(!schema_reason.contains("private-value-xyz"));

        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}
