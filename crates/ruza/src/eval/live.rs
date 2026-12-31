//! Online run sampling and durable background scoring over completed runs.
use super::pipeline::{CommittedStage, PipelineStage, execute_registered_pipeline};
use super::scorers::{
    BuiltinEvalContext, compile_scorers, compile_single_scorer, evaluate_builtin_scorer,
};
use super::{
    CustomOutcome, EvalScore, Scorer, ScorerInput, ScorerKind, ScorerOutcome,
    execute_custom_handler, judge_input_values, parse_judge_result,
};
use crate::runtime::{BEGIN_WRITE, IdKind, decode, encode, now, project_run, typed_id};
use crate::{
    DefinitionKind, Error, EventKind, Result, Run, RunStatus, Runtime, StartRun, Target,
    TargetKind, Thread,
};
use futures::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection};
use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

const DISPATCH_BATCH: i64 = 64;
const IDLE_POLL: Duration = Duration::from_secs(30);

/// Online sampling configuration for scoring completed runs in the background.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct LiveScoringConfig {
    pub scorers: Vec<Scorer>,
    pub sample_rate: f64,
    /// Which runs are eligible before sampling; every run when empty.
    #[serde(default, skip_serializing_if = "LiveScoreEligibility::is_empty")]
    pub eligibility: LiveScoreEligibility,
}

/// Conditions a completed run must meet to be scored; all set conditions must hold.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct LiveScoreEligibility {
    /// Agent or workflow IDs to score; any target when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub targets: Vec<String>,
    /// Only agents or only workflows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_kind: Option<crate::TargetKind>,
    /// Top-level request-context entries the run must carry with exactly these values.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub request_context: serde_json::Map<String, serde_json::Value>,
}

impl LiveScoreEligibility {
    pub fn is_empty(&self) -> bool {
        self.targets.is_empty() && self.target_kind.is_none() && self.request_context.is_empty()
    }

    fn matches(&self, run: &Run, request_context: &serde_json::Value) -> bool {
        (self.targets.is_empty() || self.targets.contains(&run.target.id))
            && self
                .target_kind
                .as_ref()
                .is_none_or(|kind| *kind == run.target.kind)
            && self
                .request_context
                .iter()
                .all(|(key, value)| request_context.get(key) == Some(value))
    }
}

impl LiveScoringConfig {
    pub fn new(scorers: Vec<Scorer>, sample_rate: f64) -> Self {
        Self {
            scorers,
            sample_rate,
            eligibility: LiveScoreEligibility::default(),
        }
    }

    /// Scores only runs that meet `eligibility`.
    pub fn with_eligibility(mut self, eligibility: LiveScoreEligibility) -> Self {
        self.eligibility = eligibility;
        self
    }

    /// Validates sample rate bounds, scorer uniqueness, and local scorer syntax/schemas.
    pub fn validate(&self) -> Result<()> {
        if !self.sample_rate.is_finite() || !(0.0..=1.0).contains(&self.sample_rate) {
            return Err(Error::Invalid(
                "sample_rate must be a finite number in [0.0, 1.0]".into(),
            ));
        }
        validate_scorer_list(&self.scorers)?;
        Ok(())
    }

    pub(crate) fn validate_with_registry(&self, registry: &crate::Registry) -> Result<()> {
        self.validate()?;
        for scorer in &self.scorers {
            match &scorer.kind {
                ScorerKind::Custom { .. } => {
                    if !registry
                        .custom_scorers
                        .contains(&(scorer.id.clone(), scorer.version.clone()))
                    {
                        return Err(Error::Conflict(format!(
                            "custom scorer version is unavailable: {}@{}",
                            scorer.id, scorer.version
                        )));
                    }
                }
                ScorerKind::Judge { agent, .. } => {
                    if agent.kind != DefinitionKind::Agent {
                        return Err(Error::Invalid("judge target must be an agent".into()));
                    }
                    if registry.has_static_agent_id(&agent.id)
                        && registry.requires_interaction(agent)?
                    {
                        return Err(Error::Conflict(
                            "judge agent requires human interaction".into(),
                        ));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub async fn validate_with_runtime(&self, runtime: &Runtime) -> Result<()> {
        self.validate()?;
        validate_scorers_with_runtime(runtime, &self.scorers).await
    }
}

/// Deterministically maps `SHA-256("ruza:live-score:<run_id>")[..8]` into `[0.0, 1.0)` against `sample_rate`.
pub fn should_sample_run(run_id: &crate::RunId, sample_rate: f64) -> bool {
    if !sample_rate.is_finite() || sample_rate <= 0.0 {
        return false;
    }
    if sample_rate >= 1.0 {
        return true;
    }
    let digest = Sha256::digest(format!("ruza:live-score:{run_id}").as_bytes());
    let bucket = u64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ]);
    let unit = ((bucket >> 11) as f64) / ((1u64 << 53) as f64);
    unit < sample_rate
}

/// Durable lifecycle state of a live run scoring job.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum LiveScoreStatus {
    Queued,
    Running,
    Completed,
    NotScorable,
    Failed,
    OutcomeUnknown,
    #[serde(alias = "cancelled")]
    Canceled,
}

impl LiveScoreStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::NotScorable => "not_scorable",
            Self::Failed => "failed",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::Canceled => "canceled",
        }
    }

    pub(crate) fn parse(raw: &str) -> Result<Self> {
        match raw {
            "queued" => Ok(Self::Queued),
            "running" => Ok(Self::Running),
            "completed" => Ok(Self::Completed),
            "not_scorable" => Ok(Self::NotScorable),
            "failed" => Ok(Self::Failed),
            "outcome_unknown" => Ok(Self::OutcomeUnknown),
            "canceled" | "cancelled" => Ok(Self::Canceled),
            _ => Err(Error::Internal("invalid live score job status".into())),
        }
    }
}

/// Public projection of an online run scoring job.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct LiveScoreRecord {
    pub run_id: crate::RunId,
    pub scorer_id: String,
    pub scorer_version: String,
    pub status: LiveScoreStatus,
    #[serde(default)]
    pub score: Option<EvalScore>,
    #[serde(default)]
    pub not_scorable_reason: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub judge_run_id: Option<crate::RunId>,
    pub created_at: String,
    pub updated_at: String,
}

fn default_live_score_limit() -> usize {
    100
}

/// Query filter for listing persisted live score records.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct LiveScoreFilter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<crate::RunId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<LiveScoreStatus>,
    #[serde(default = "default_live_score_limit")]
    pub limit: usize,
}

impl Default for LiveScoreFilter {
    fn default() -> Self {
        Self {
            run_id: None,
            status: None,
            limit: default_live_score_limit(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredLiveScoreJob {
    scorer: Scorer,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    judge_request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    score: Option<EvalScore>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    not_scorable_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pipeline_stages: BTreeMap<PipelineStage, CommittedStage>,
}

#[derive(Default)]
struct LiveCoordinatorInner {
    watcher_started: bool,
    scheduled_runs: HashSet<crate::RunId>,
    dirty_runs: HashSet<crate::RunId>,
}

#[derive(Default)]
pub(crate) struct LiveRuntimeState {
    inner: Arc<Mutex<LiveCoordinatorInner>>,
}

impl Clone for LiveRuntimeState {
    /// Each cloned Registry passed to a separate Runtime::open receives isolated in-memory coordination state.
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl crate::Registry {
    /// Configures online sampling and background scoring for completed runs.
    pub fn set_live_scoring(&mut self, config: LiveScoringConfig) -> Result<()> {
        config.validate_with_registry(self)?;
        self.custom_scorers.live_scoring = Some(config);
        Ok(())
    }

    pub fn live_scoring(&self) -> Option<&LiveScoringConfig> {
        self.custom_scorers.live_scoring.as_ref()
    }
}

fn validate_scorer_list(scorers: &[Scorer]) -> Result<()> {
    let mut seen = HashSet::with_capacity(scorers.len());
    for scorer in scorers {
        if scorer.id.trim().is_empty() || scorer.version.trim().is_empty() {
            return Err(Error::Invalid(
                "scorer ID and version must be non-empty".into(),
            ));
        }
        if !seen.insert((scorer.id.as_str(), scorer.version.as_str())) {
            return Err(Error::Invalid(
                "duplicate (scorer_id, scorer_version) in scorer list".into(),
            ));
        }
        if let ScorerKind::Judge { agent, .. } = &scorer.kind
            && agent.kind != DefinitionKind::Agent
        {
            return Err(Error::Invalid("judge target must be an agent".into()));
        }
    }
    compile_scorers(scorers)?;
    Ok(())
}

async fn validate_scorers_with_runtime(runtime: &Runtime, scorers: &[Scorer]) -> Result<()> {
    for scorer in scorers {
        match &scorer.kind {
            ScorerKind::Custom { .. } => {
                if !runtime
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
            ScorerKind::Judge { agent, .. } => {
                if agent.kind != DefinitionKind::Agent {
                    return Err(Error::Invalid("judge target must be an agent".into()));
                }
                if runtime.requires_interaction(agent).await? {
                    return Err(Error::Conflict(
                        "judge agent requires human interaction".into(),
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn is_excluded_resource(resource_id: &str) -> bool {
    resource_id.starts_with("experiment:")
        || resource_id.starts_with("judge:")
        || resource_id.starts_with("obsjob:")
        || resource_id.starts_with("preview:")
}

async fn is_excluded_thread_in_tx(
    db: &mut SqliteConnection,
    thread_id: &crate::ThreadId,
) -> Result<bool> {
    let row = sqlx::query("SELECT data FROM threads WHERE id=?")
        .bind(thread_id)
        .fetch_optional(&mut *db)
        .await?
        .ok_or_else(|| Error::NotFound("thread does not exist".into()))?;
    let thread: Thread = decode(row.get(0))?;
    if is_excluded_resource(&thread.resource_id) {
        return Ok(true);
    }
    let is_preview: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agent_previews WHERE thread_id=?)")
            .bind(thread_id)
            .fetch_one(&mut *db)
            .await?;
    Ok(is_preview)
}

async fn insert_live_jobs_in_tx(
    db: &mut SqliteConnection,
    run_id: &crate::RunId,
    scorers: &[Scorer],
    enforce_version_binding: bool,
) -> Result<()> {
    for scorer in scorers {
        if enforce_version_binding
            && let Some(existing_raw) = sqlx::query_scalar::<_, String>(
                "SELECT data FROM live_score_jobs WHERE scorer_id=? AND scorer_version=? LIMIT 1",
            )
            .bind(&scorer.id)
            .bind(&scorer.version)
            .fetch_optional(&mut *db)
            .await?
        {
            let existing: StoredLiveScoreJob = decode(&existing_raw)?;
            if existing.scorer != *scorer {
                return Err(Error::Conflict(
                    "scorer version is already bound to another config".into(),
                ));
            }
        }
        let is_judge = matches!(scorer.kind, ScorerKind::Judge { .. });
        let judge_thread_id = is_judge.then(|| crate::ThreadId::from(typed_id(IdKind::Thread)));
        let judge_request_id =
            is_judge.then(|| format!("live-judge:{run_id}:{}:{}", scorer.id, scorer.version));
        let stored = StoredLiveScoreJob {
            scorer: scorer.clone(),
            judge_request_id,
            score: None,
            not_scorable_reason: None,
            error: None,
            pipeline_stages: BTreeMap::new(),
        };
        let timestamp = now();
        let inserted = sqlx::query(
            "INSERT OR IGNORE INTO live_score_jobs(run_id,scorer_id,scorer_version,status,judge_thread_id,judge_run_id,data,created_at,updated_at) VALUES (?,?,?,'queued',?,NULL,?,?,?)",
        )
        .bind(run_id)
        .bind(&scorer.id)
        .bind(&scorer.version)
        .bind(&judge_thread_id)
        .bind(encode(&stored)?)
        .bind(&timestamp)
        .bind(&timestamp)
        .execute(&mut *db)
        .await?;

        if inserted.rows_affected() == 1 {
            if let Some(thread_id) = judge_thread_id {
                let thread = Thread {
                    id: thread_id,
                    title: format!("live judge {run_id} / {}@{}", scorer.id, scorer.version),
                    archived: false,
                    resource_id: format!("judge:{run_id}:{}:{}", scorer.id, scorer.version),
                    created_at: timestamp.clone(),
                    updated_at: timestamp,
                };
                sqlx::query("INSERT INTO threads VALUES (?,?)")
                    .bind(&thread.id)
                    .bind(encode(&thread)?)
                    .execute(&mut *db)
                    .await?;
            }
        } else if enforce_version_binding {
            let row_raw: String = sqlx::query_scalar(
                "SELECT data FROM live_score_jobs WHERE run_id=? AND scorer_id=? AND scorer_version=?",
            )
            .bind(run_id)
            .bind(&scorer.id)
            .bind(&scorer.version)
            .fetch_one(&mut *db)
            .await?;
            let existing: StoredLiveScoreJob = decode(&row_raw)?;
            if existing.scorer != *scorer {
                return Err(Error::Conflict(
                    "scorer version is already bound to another config".into(),
                ));
            }
        }
    }
    Ok(())
}

/// Deterministically samples a completed run inside the caller's write transaction and enqueues `queued` jobs idempotently.
#[allow(dead_code)]
pub(crate) async fn enqueue_for_completed_run_in_tx(
    db: &mut SqliteConnection,
    run: &Run,
    config: &LiveScoringConfig,
) -> Result<bool> {
    if run.status != RunStatus::Success || config.scorers.is_empty() {
        return Ok(false);
    }
    config.validate()?;
    if is_excluded_thread_in_tx(db, &run.thread_id).await? {
        return Ok(false);
    }
    if !config.eligibility.is_empty() {
        let raw: String = sqlx::query_scalar("SELECT request FROM runs WHERE id=?")
            .bind(&run.id)
            .fetch_one(&mut *db)
            .await?;
        let request: crate::StartRun = decode(&raw)?;
        if !config.eligibility.matches(run, &request.request_context) {
            return Ok(false);
        }
    }
    if !should_sample_run(&run.id, config.sample_rate) {
        return Ok(false);
    }
    insert_live_jobs_in_tx(db, &run.id, &config.scorers, false).await?;
    Ok(true)
}

fn record_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<LiveScoreRecord> {
    let status = LiveScoreStatus::parse(row.get("status"))?;
    let stored: StoredLiveScoreJob = decode(row.get("data"))?;
    let judge_run_id: Option<crate::RunId> = row.get("judge_run_id");
    let mut score = stored.score;
    if let Some(eval_score) = &mut score
        && eval_score.judge_run_id.is_none()
    {
        eval_score.judge_run_id = judge_run_id.clone();
    }
    Ok(LiveScoreRecord {
        run_id: row.get("run_id"),
        scorer_id: row.get("scorer_id"),
        scorer_version: row.get("scorer_version"),
        status,
        score,
        not_scorable_reason: stored.not_scorable_reason,
        error: stored.error,
        judge_run_id,
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    })
}

/// Resumes unfinished `queued`/`running` live score jobs on startup and starts the background watcher.
pub(crate) async fn recover_live_scores(runtime: &Runtime) -> Result<()> {
    ensure_watcher_started(runtime)?;
    let run_ids: Vec<crate::RunId> = sqlx::query_scalar(
        "SELECT DISTINCT run_id FROM live_score_jobs WHERE status IN ('queued','running') ORDER BY created_at ASC, rowid ASC",
    )
    .fetch_all(&runtime.inner.pool)
    .await?;
    for run_id in run_ids {
        schedule_live_run(runtime, run_id)?;
    }
    Ok(())
}

fn ensure_watcher_started(runtime: &Runtime) -> Result<()> {
    {
        let mut guard = runtime
            .inner
            .registry
            .custom_scorers
            .live_runtime_state
            .inner
            .lock()
            .unwrap();
        if guard.watcher_started {
            return Ok(());
        }
        guard.watcher_started = true;
    }
    let weak = Arc::downgrade(&runtime.inner);
    let shutdown = runtime.inner.shutdown.clone();
    let pool = runtime.inner.pool.clone();
    let mut commits = runtime.subscribe();
    if let Err(err) = runtime.spawn_tracked(async move {
        loop {
            if weak.strong_count() == 0 || shutdown.is_cancelled() {
                break;
            }
            let pending_runs: Vec<crate::RunId> = match pool.acquire().await {
                Ok(mut db) => sqlx::query_scalar(
                    "SELECT DISTINCT run_id FROM live_score_jobs WHERE status IN ('queued','running') ORDER BY created_at ASC LIMIT ?",
                )
                .bind(DISPATCH_BATCH)
                .fetch_all(&mut *db)
                .await
                .unwrap_or_else(|error| {
                    tracing::warn!(error = %error, "live score lookup failed");
                    Vec::new()
                }),
                Err(error) => {
                    tracing::warn!(error = %error, "live scoring cannot reach the database");
                    Vec::new()
                }
            };
            let has_more = pending_runs.len() as i64 == DISPATCH_BATCH;
            for run_id in pending_runs {
                if shutdown.is_cancelled() {
                    break;
                }
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                let rt = Runtime { inner };
                if let Err(error) = schedule_live_run(&rt, run_id) {
                    tracing::warn!(error = %error, "live scoring deferred");
                }
            }
            if has_more && !shutdown.is_cancelled() {
                tokio::task::yield_now().await;
                continue;
            }
            tokio::select! {
                _ = shutdown.cancelled() => break,
                res = commits.recv() => {
                    if matches!(res, Err(tokio::sync::broadcast::error::RecvError::Closed)) {
                        break;
                    }
                },
                _ = tokio::time::sleep(IDLE_POLL) => {},
            }
        }
    }) {
        runtime
            .inner
            .registry
            .custom_scorers
            .live_runtime_state
            .inner
            .lock()
            .unwrap()
            .watcher_started = false;
        return Err(err);
    }
    Ok(())
}

fn schedule_live_run(runtime: &Runtime, run_id: crate::RunId) -> Result<()> {
    if runtime.inner.shutdown.is_cancelled() {
        return Err(Error::ShuttingDown);
    }
    let state = runtime
        .inner
        .registry
        .custom_scorers
        .live_runtime_state
        .inner
        .clone();
    {
        let mut guard = state.lock().unwrap();
        if guard.scheduled_runs.contains(&run_id) {
            guard.dirty_runs.insert(run_id);
            return Ok(());
        }
        guard.scheduled_runs.insert(run_id.clone());
    }
    let rt = runtime.clone();
    let tracked_id = run_id.clone();
    if let Err(err) = runtime.spawn_tracked(async move {
        loop {
            state.lock().unwrap().dirty_runs.remove(&tracked_id);
            match std::panic::AssertUnwindSafe(drive_live_scores_for_run(&rt, &tracked_id))
                .catch_unwind()
                .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => {
                    tracing::warn!(run_id = %tracked_id, error = %error, "live scoring deferred");
                }
                Err(_) => tracing::error!(run_id = %tracked_id, "live scoring panicked"),
            }
            let mut guard = state.lock().unwrap();
            if rt.inner.shutdown.is_cancelled() || !guard.dirty_runs.remove(&tracked_id) {
                guard.scheduled_runs.remove(&tracked_id);
                break;
            }
        }
    }) {
        let mut guard = runtime
            .inner
            .registry
            .custom_scorers
            .live_runtime_state
            .inner
            .lock()
            .unwrap();
        guard.scheduled_runs.remove(&run_id);
        guard.dirty_runs.remove(&run_id);
        return Err(err);
    }
    Ok(())
}

struct ClaimedJob {
    scorer_id: String,
    scorer_version: String,
    judge_thread_id: Option<String>,
    judge_run_id: Option<crate::RunId>,
    stored: StoredLiveScoreJob,
}

async fn job_is_running(
    runtime: &Runtime,
    run_id: &crate::RunId,
    scorer_id: &str,
    scorer_version: &str,
) -> Result<bool> {
    let status: Option<String> = sqlx::query_scalar(
        "SELECT status FROM live_score_jobs WHERE run_id=? AND scorer_id=? AND scorer_version=?",
    )
    .bind(run_id)
    .bind(scorer_id)
    .bind(scorer_version)
    .fetch_optional(&runtime.inner.pool)
    .await?;
    Ok(status.as_deref() == Some("running"))
}

async fn drive_live_scores_for_run(runtime: &Runtime, run_id: &crate::RunId) -> Result<()> {
    if runtime.inner.shutdown.is_cancelled() {
        return Ok(());
    }
    let target_run = runtime.get_run(run_id).await?;
    if target_run.status != RunStatus::Success {
        return Ok(());
    }
    let output = target_run.completed_output().unwrap_or(Value::Null);

    let keys: Vec<(String, String)> = sqlx::query_as(
        "SELECT scorer_id,scorer_version FROM live_score_jobs WHERE run_id=? AND status IN ('queued','running') ORDER BY created_at ASC, rowid ASC",
    )
    .bind(run_id)
    .fetch_all(&runtime.inner.pool)
    .await?;

    for (scorer_id, scorer_version) in keys {
        if runtime.inner.shutdown.is_cancelled() {
            return Ok(());
        }
        let Some(job) = claim_live_job(runtime, run_id, &scorer_id, &scorer_version).await? else {
            continue;
        };
        let compiled = match compile_single_scorer(&job.stored.scorer) {
            Ok(compiled) => compiled,
            Err(err) => {
                commit_terminal_job(
                    runtime,
                    run_id,
                    &job.scorer_id,
                    &job.scorer_version,
                    job.judge_run_id.as_ref(),
                    Err(err),
                )
                .await?;
                continue;
            }
        };

        let mut observed_judge_run_id = job.judge_run_id.clone();
        let outcome = match &job.stored.scorer.kind {
            ScorerKind::Custom { config } => {
                let sample = ScorerInput {
                    input: target_run.input.clone(),
                    output: output.clone(),
                    expected: Value::Null,
                    config: config.clone(),
                };
                let custom_key = (job.scorer_id.clone(), job.scorer_version.clone());
                let res = if runtime
                    .inner
                    .registry
                    .custom_scorers
                    .pipelines
                    .contains_key(&custom_key)
                {
                    run_live_pipeline(runtime, run_id, &job, sample).await?
                } else {
                    let s_id = job.scorer_id.clone();
                    let s_ver = job.scorer_version.clone();
                    execute_custom_handler(runtime, &job.stored.scorer, sample, || {
                        job_is_running(runtime, run_id, &s_id, &s_ver)
                    })
                    .await?
                };
                match res {
                    CustomOutcome::Finished(outcome) => outcome,
                    CustomOutcome::Interrupted => return Ok(()),
                }
            }
            ScorerKind::Judge { .. } => {
                match execute_live_judge(runtime, &target_run, &output, &job).await? {
                    LiveJudgeStep::Completed {
                        value,
                        judge_run_id,
                    } => {
                        observed_judge_run_id = Some(judge_run_id);
                        parse_judge_result(value).map(|(score, reason)| ScorerOutcome::Score {
                            value: score,
                            reason: Some(reason),
                        })
                    }
                    LiveJudgeStep::Failed {
                        error,
                        judge_run_id,
                    } => {
                        if judge_run_id.is_some() {
                            observed_judge_run_id = judge_run_id;
                        }
                        Err(error)
                    }
                    LiveJudgeStep::OutcomeUnknown { judge_run_id } => {
                        commit_unknown_job(
                            runtime,
                            run_id,
                            &job.scorer_id,
                            &job.scorer_version,
                            &judge_run_id,
                        )
                        .await?;
                        continue;
                    }
                    LiveJudgeStep::Interrupted => return Ok(()),
                }
            }
            _ => {
                let ctx = BuiltinEvalContext {
                    runtime,
                    run_id: Some(run_id),
                    output: &output,
                    expected: &Value::Null,
                };
                evaluate_builtin_scorer(&ctx, &job.stored.scorer, &compiled).await
            }
        }
        .and_then(|outcome| match outcome {
            ScorerOutcome::Score { value, .. } if !value.is_finite() => {
                Err(Error::Invalid("score must be a finite number".into()))
            }
            other => Ok(other),
        });

        commit_terminal_job(
            runtime,
            run_id,
            &job.scorer_id,
            &job.scorer_version,
            observed_judge_run_id.as_ref(),
            outcome,
        )
        .await?;
    }
    Ok(())
}

async fn claim_live_job(
    runtime: &Runtime,
    run_id: &crate::RunId,
    scorer_id: &str,
    scorer_version: &str,
) -> Result<Option<ClaimedJob>> {
    let _guard = runtime.inner.gate.lock().await;
    if runtime.inner.shutdown.is_cancelled() {
        return Ok(None);
    }
    let mut tx = runtime.inner.pool.begin_with(BEGIN_WRITE).await?;
    let row = sqlx::query(
        "SELECT status,judge_thread_id,judge_run_id,data FROM live_score_jobs WHERE run_id=? AND scorer_id=? AND scorer_version=?",
    )
    .bind(run_id)
    .bind(scorer_id)
    .bind(scorer_version)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let status = LiveScoreStatus::parse(row.get(0))?;
    if !matches!(status, LiveScoreStatus::Queued | LiveScoreStatus::Running) {
        return Ok(None);
    }
    if status == LiveScoreStatus::Queued {
        sqlx::query(
            "UPDATE live_score_jobs SET status='running',updated_at=? WHERE run_id=? AND scorer_id=? AND scorer_version=? AND status='queued'",
        )
        .bind(now())
        .bind(run_id)
        .bind(scorer_id)
        .bind(scorer_version)
        .execute(&mut *tx)
        .await?;
    }
    let claim = ClaimedJob {
        scorer_id: scorer_id.to_owned(),
        scorer_version: scorer_version.to_owned(),
        judge_thread_id: row.get(1),
        judge_run_id: row.get(2),
        stored: decode(row.get(3))?,
    };
    tx.commit().await?;
    drop(_guard);
    if status == LiveScoreStatus::Queued {
        runtime.wake();
    }
    Ok(Some(claim))
}

async fn run_live_pipeline(
    runtime: &Runtime,
    run_id: &crate::RunId,
    job: &ClaimedJob,
    sample: ScorerInput,
) -> Result<CustomOutcome> {
    let s_id = job.scorer_id.clone();
    let s_ver = job.scorer_version.clone();
    let s_id_commit = job.scorer_id.clone();
    let s_ver_commit = job.scorer_version.clone();
    execute_registered_pipeline(
        runtime,
        &job.stored.scorer,
        sample,
        job.stored.pipeline_stages.clone(),
        || job_is_running(runtime, run_id, &s_id, &s_ver),
        |stages| {
            let s_id = s_id_commit.clone();
            let s_ver = s_ver_commit.clone();
            async move {
                let _guard = runtime.inner.gate.lock().await;
                if runtime.inner.shutdown.is_cancelled() {
                    return Ok(false);
                }
                let mut tx = runtime.inner.pool.begin_with(BEGIN_WRITE).await?;
                let row = sqlx::query(
                    "SELECT status,data FROM live_score_jobs WHERE run_id=? AND scorer_id=? AND scorer_version=?",
                )
                .bind(run_id)
                .bind(&s_id)
                .bind(&s_ver)
                .fetch_optional(&mut *tx)
                .await?;
                let Some(row) = row else {
                    return Ok(false);
                };
                if row.get::<&str, _>(0) != "running" {
                    return Ok(false);
                }
                let mut stored: StoredLiveScoreJob = decode(row.get(1))?;
                stored.pipeline_stages = stages;
                sqlx::query(
                    "UPDATE live_score_jobs SET data=?,updated_at=? WHERE run_id=? AND scorer_id=? AND scorer_version=?",
                )
                .bind(encode(&stored)?)
                .bind(now())
                .bind(run_id)
                .bind(&s_id)
                .bind(&s_ver)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(true)
            }
        },
    )
    .await
}

enum LiveJudgeStep {
    Completed {
        value: Value,
        judge_run_id: crate::RunId,
    },
    Failed {
        error: Error,
        judge_run_id: Option<crate::RunId>,
    },
    OutcomeUnknown {
        judge_run_id: crate::RunId,
    },
    Interrupted,
}

async fn execute_live_judge(
    runtime: &Runtime,
    target_run: &Run,
    output: &Value,
    job: &ClaimedJob,
) -> Result<LiveJudgeStep> {
    let ScorerKind::Judge { agent, .. } = &job.stored.scorer.kind else {
        return Err(Error::Internal("invalid judge scorer kind".into()));
    };
    match runtime.requires_interaction(agent).await {
        Ok(true) => {
            return Ok(LiveJudgeStep::Failed {
                error: Error::Conflict("judge agent requires human interaction".into()),
                judge_run_id: job.judge_run_id.clone(),
            });
        }
        Err(err) => {
            return Ok(LiveJudgeStep::Failed {
                error: err,
                judge_run_id: job.judge_run_id.clone(),
            });
        }
        Ok(false) => {}
    }

    let judge_run = if let Some(existing_id) = &job.judge_run_id {
        runtime.get_run(existing_id).await?
    } else {
        let Some(thread_id) = job.judge_thread_id.clone() else {
            return Ok(LiveJudgeStep::Failed {
                error: Error::Conflict("live judge job is missing isolated thread".into()),
                judge_run_id: None,
            });
        };
        let request_id = job.stored.judge_request_id.clone().unwrap_or_else(|| {
            format!(
                "live-judge:{}:{}:{}",
                target_run.id, job.scorer_id, job.scorer_version
            )
        });
        let input =
            judge_input_values(&job.stored.scorer, &target_run.input, output, &Value::Null)?;
        let start = StartRun::new(
            request_id,
            thread_id,
            Target {
                kind: TargetKind::Agent,
                id: agent.id.clone(),
                version: Some(agent.version.clone()),
            },
            input,
        )
        .with_context_window(crate::memory::ContextWindow {
            last_messages: 0,
            max_chars: 0,
        });
        match runtime.start(start).await {
            Ok(started) => {
                let _guard = runtime.inner.gate.lock().await;
                if runtime.inner.shutdown.is_cancelled() {
                    return Ok(LiveJudgeStep::Interrupted);
                }
                sqlx::query(
                    "UPDATE live_score_jobs SET judge_run_id=?,updated_at=? WHERE run_id=? AND scorer_id=? AND scorer_version=? AND status='running'",
                )
                .bind(&started.id)
                .bind(now())
                .bind(&target_run.id)
                .bind(&job.scorer_id)
                .bind(&job.scorer_version)
                .execute(&runtime.inner.pool)
                .await?;
                started
            }
            Err(err) => {
                if runtime.inner.shutdown.is_cancelled()
                    || !job_is_running(runtime, &target_run.id, &job.scorer_id, &job.scorer_version)
                        .await?
                {
                    return Ok(LiveJudgeStep::Interrupted);
                }
                return Ok(LiveJudgeStep::Failed {
                    error: err,
                    judge_run_id: None,
                });
            }
        }
    };

    let mut watch = runtime.watch_run(&judge_run.id);
    loop {
        if runtime.inner.shutdown.is_cancelled()
            || !job_is_running(runtime, &target_run.id, &job.scorer_id, &job.scorer_version).await?
        {
            return Ok(LiveJudgeStep::Interrupted);
        }
        let current = runtime.get_run(&judge_run.id).await?;
        match current.status {
            RunStatus::Waiting | RunStatus::Running => {
                tokio::select! {
                    biased;
                    _ = runtime.inner.shutdown.cancelled() => return Ok(LiveJudgeStep::Interrupted),
                    open = watch.changed() => {
                        if !open {
                            return Ok(LiveJudgeStep::Interrupted);
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
            RunStatus::Success => {
                return Ok(LiveJudgeStep::Completed {
                    value: current.completed_output().unwrap_or(Value::Null),
                    judge_run_id: current.id,
                });
            }
            RunStatus::OutcomeUnknown | RunStatus::Suspended => {
                return Ok(LiveJudgeStep::OutcomeUnknown {
                    judge_run_id: current.id,
                });
            }
            RunStatus::Failed | RunStatus::Canceled | RunStatus::Tripwire => {
                return Ok(LiveJudgeStep::Failed {
                    error: Error::Conflict(
                        current
                            .error
                            .map(|body| body.message)
                            .unwrap_or_else(|| "judge run did not complete".into()),
                    ),
                    judge_run_id: Some(current.id),
                });
            }
        }
    }
}

async fn commit_unknown_job(
    runtime: &Runtime,
    run_id: &crate::RunId,
    scorer_id: &str,
    scorer_version: &str,
    judge_run_id: &crate::RunId,
) -> Result<()> {
    let _guard = runtime.inner.gate.lock().await;
    if runtime.inner.shutdown.is_cancelled() {
        return Ok(());
    }
    let mut tx = runtime.inner.pool.begin_with(BEGIN_WRITE).await?;
    sqlx::query(
        "UPDATE live_score_jobs SET status='outcome_unknown',judge_run_id=?,updated_at=? WHERE run_id=? AND scorer_id=? AND scorer_version=? AND status IN ('queued','running')",
    )
    .bind(judge_run_id)
    .bind(now())
    .bind(run_id)
    .bind(scorer_id)
    .bind(scorer_version)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    drop(_guard);
    runtime.wake();
    Ok(())
}

async fn commit_terminal_job(
    runtime: &Runtime,
    run_id: &crate::RunId,
    scorer_id: &str,
    scorer_version: &str,
    judge_run_id: Option<&crate::RunId>,
    outcome: Result<ScorerOutcome>,
) -> Result<()> {
    let _guard = runtime.inner.gate.lock().await;
    if runtime.inner.shutdown.is_cancelled() {
        return Ok(());
    }
    let mut tx = runtime.inner.pool.begin_with(BEGIN_WRITE).await?;
    let row = sqlx::query(
        "SELECT status,data FROM live_score_jobs WHERE run_id=? AND scorer_id=? AND scorer_version=?",
    )
    .bind(run_id)
    .bind(scorer_id)
    .bind(scorer_version)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Ok(());
    };
    let current_status = LiveScoreStatus::parse(row.get(0))?;
    if !matches!(
        current_status,
        LiveScoreStatus::Queued | LiveScoreStatus::Running
    ) {
        return Ok(());
    }
    let mut stored: StoredLiveScoreJob = decode(row.get(1))?;
    stored.pipeline_stages.clear();

    let (next_status, emit_score) = match outcome {
        Ok(ScorerOutcome::Score { value, reason }) => {
            let eval_score = EvalScore {
                scorer_id: scorer_id.to_owned(),
                scorer_version: scorer_version.to_owned(),
                value,
                reason,
                judge_run_id: judge_run_id.cloned(),
            };
            stored.score = Some(eval_score.clone());
            stored.not_scorable_reason = None;
            stored.error = None;
            (LiveScoreStatus::Completed, Some(eval_score))
        }
        Ok(ScorerOutcome::NotScorable { reason }) => {
            stored.score = None;
            stored.not_scorable_reason = Some(reason);
            stored.error = None;
            (LiveScoreStatus::NotScorable, None)
        }
        Err(err) => {
            stored.score = None;
            stored.not_scorable_reason = None;
            stored.error = Some(err.to_string());
            (LiveScoreStatus::Failed, None)
        }
    };

    sqlx::query(
        "UPDATE live_score_jobs SET status=?,judge_run_id=COALESCE(?,judge_run_id),data=?,updated_at=? WHERE run_id=? AND scorer_id=? AND scorer_version=?",
    )
    .bind(next_status.as_str())
    .bind(judge_run_id)
    .bind(encode(&stored)?)
    .bind(now())
    .bind(run_id)
    .bind(scorer_id)
    .bind(scorer_version)
    .execute(&mut *tx)
    .await?;

    if let Some(eval_score) = emit_score {
        let run_row = sqlx::query("SELECT data FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_one(&mut *tx)
            .await?;
        let mut run: Run = decode(run_row.get(0))?;
        project_run(&mut tx, &mut run).await?;
        Runtime::save(
            &mut tx,
            &mut run,
            EventKind::RuzaScore,
            json!({
                "scorer_id": eval_score.scorer_id,
                "scorer_version": eval_score.scorer_version,
                "value": eval_score.value,
                "reason": eval_score.reason.unwrap_or_default(),
                "judge_run_id": eval_score.judge_run_id,
            }),
        )
        .await?;
    }

    tx.commit().await?;
    drop(_guard);
    runtime.wake();
    Ok(())
}

impl Runtime {
    /// Enqueues online scoring jobs for a completed successful run in a single write transaction and schedules background execution.
    pub async fn score_run_async(
        &self,
        run_id: &crate::RunId,
        scorers: Vec<Scorer>,
    ) -> Result<Vec<LiveScoreRecord>> {
        if scorers.is_empty() {
            return Err(Error::Invalid("at least one scorer is required".into()));
        }
        validate_scorer_list(&scorers)?;
        validate_scorers_with_runtime(self, &scorers).await?;

        let _guard = self.inner.gate.lock().await;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let mut tx = self.inner.pool.begin_with(BEGIN_WRITE).await?;
        let run_row = sqlx::query("SELECT data FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| Error::NotFound("run does not exist".into()))?;
        let mut run: Run = decode(run_row.get(0))?;
        project_run(&mut tx, &mut run).await?;
        if run.status != RunStatus::Success {
            return Err(Error::Conflict(
                "can only score completed successful runs".into(),
            ));
        }
        if is_excluded_thread_in_tx(&mut tx, &run.thread_id).await? {
            return Err(Error::Conflict(
                "cannot live-score experiment, judge, or preview runs".into(),
            ));
        }

        insert_live_jobs_in_tx(&mut tx, run_id, &scorers, true).await?;

        let mut records = Vec::with_capacity(scorers.len());
        for scorer in &scorers {
            let row = sqlx::query(
                "SELECT run_id,scorer_id,scorer_version,status,judge_thread_id,judge_run_id,data,created_at,updated_at FROM live_score_jobs WHERE run_id=? AND scorer_id=? AND scorer_version=?",
            )
            .bind(run_id)
            .bind(&scorer.id)
            .bind(&scorer.version)
            .fetch_one(&mut *tx)
            .await?;
            records.push(record_from_row(&row)?);
        }
        let needs_dispatch = records.iter().any(|rec| {
            matches!(
                rec.status,
                LiveScoreStatus::Queued | LiveScoreStatus::Running
            )
        });
        tx.commit().await?;
        drop(_guard);
        self.wake();

        ensure_watcher_started(self)?;
        if needs_dispatch {
            schedule_live_run(self, run_id.to_owned())?;
        }
        Ok(records)
    }

    /// Lists all live score records associated with a run in creation order.
    pub async fn run_scores(&self, run_id: &crate::RunId) -> Result<Vec<LiveScoreRecord>> {
        self.get_run(run_id).await?;
        let rows = sqlx::query(
            "SELECT run_id,scorer_id,scorer_version,status,judge_thread_id,judge_run_id,data,created_at,updated_at FROM live_score_jobs WHERE run_id=? ORDER BY created_at ASC, rowid ASC",
        )
        .bind(run_id)
        .fetch_all(&self.inner.pool)
        .await?;
        rows.iter().map(record_from_row).collect()
    }

    /// Queries live score records across the workspace with optional run and status filters.
    pub async fn list_live_scores(&self, filter: &LiveScoreFilter) -> Result<Vec<LiveScoreRecord>> {
        if !(1..=1000).contains(&filter.limit) {
            return Err(Error::Invalid("limit must be between 1 and 1000".into()));
        }
        let status_str = filter.status.map(LiveScoreStatus::as_str);
        let rows = sqlx::query(
            "SELECT run_id,scorer_id,scorer_version,status,judge_thread_id,judge_run_id,data,created_at,updated_at FROM live_score_jobs WHERE (? IS NULL OR run_id=?) AND (? IS NULL OR status=?) ORDER BY created_at ASC, rowid ASC LIMIT ?",
        )
        .bind(filter.run_id.as_deref())
        .bind(filter.run_id.as_deref())
        .bind(status_str)
        .bind(status_str)
        .bind(i64::try_from(filter.limit).map_err(|_| Error::Invalid("limit out of range".into()))?)
        .fetch_all(&self.inner.pool)
        .await?;
        rows.iter().map(record_from_row).collect()
    }

    /// Cooperatively cancels queued or running live score jobs for a run without altering already settled scores.
    pub async fn cancel_live_scores(&self, run_id: &crate::RunId) -> Result<Vec<LiveScoreRecord>> {
        self.get_run(run_id).await?;
        let judge_ids: Vec<(String, String, Option<crate::RunId>)> = {
            let mut tx = self.write_tx().await?;
            let rows = sqlx::query(
                "SELECT scorer_id,scorer_version,judge_run_id FROM live_score_jobs WHERE run_id=? AND status IN ('queued','running')",
            )
            .bind(run_id)
            .fetch_all(tx.db())
            .await?;
            let mut pending = Vec::with_capacity(rows.len());
            for row in rows {
                let s_id: String = row.get(0);
                let s_ver: String = row.get(1);
                let j_run: Option<crate::RunId> = row.get(2);
                if j_run.is_none() {
                    sqlx::query(
                        "UPDATE live_score_jobs SET status='canceled',updated_at=? WHERE run_id=? AND scorer_id=? AND scorer_version=? AND status IN ('queued','running')",
                    )
                    .bind(now())
                    .bind(run_id)
                    .bind(&s_id)
                    .bind(&s_ver)
                    .execute(tx.db())
                    .await?;
                }
                pending.push((s_id, s_ver, j_run));
            }
            tx.commit().await?;
            pending
        };

        for (s_id, s_ver, j_run) in judge_ids {
            let Some(judge_run_id) = j_run else {
                continue;
            };
            match self.cancel(&judge_run_id).await {
                Ok(_) | Err(Error::Conflict(_)) => {}
                Err(err) => return Err(err),
            }
            let judge_run = self.get_run(&judge_run_id).await?;
            let next_status = if judge_run.status == RunStatus::OutcomeUnknown {
                LiveScoreStatus::OutcomeUnknown
            } else {
                LiveScoreStatus::Canceled
            };
            let mut tx = self.write_tx().await?;
            sqlx::query(
                "UPDATE live_score_jobs SET status=?,updated_at=? WHERE run_id=? AND scorer_id=? AND scorer_version=? AND status IN ('queued','running')",
            )
            .bind(next_status.as_str())
            .bind(now())
            .bind(run_id)
            .bind(&s_id)
            .bind(&s_ver)
            .execute(tx.db())
            .await?;
            tx.commit().await?;
        }
        self.run_scores(run_id).await
    }

    pub(crate) async fn recover_live_scores(&self) -> Result<()> {
        recover_live_scores(self).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AgentDefinition, AgentModel, Registry, ScriptedTurn, Workflow, WorkflowNode};

    #[test]
    fn deterministic_sampling_respects_boundaries_and_monotonicity() {
        for i in 0..50 {
            let id = crate::RunId::from(format!("run_{i}"));
            assert!(!should_sample_run(&id, 0.0));
            assert!(!should_sample_run(&id, -0.5));
            assert!(!should_sample_run(&id, f64::NAN));
            assert!(should_sample_run(&id, 1.0));
            assert_eq!(should_sample_run(&id, 0.35), should_sample_run(&id, 0.35));
            if should_sample_run(&id, 0.25) {
                assert!(should_sample_run(&id, 0.75));
            }
        }
    }

    #[tokio::test]
    async fn live_scoring_executes_emits_score_event_blocks_recursion_and_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("live.sqlite");
        let entered = Arc::new(tokio::sync::Notify::new());
        let signal = entered.clone();

        let build_registry = |hang: bool| {
            let mut registry = Registry::new();
            registry
                .register_tool::<Value, Value, _>("echo", "1", false, |_, input| Ok(input))
                .unwrap();
            registry
                .register_workflow(Workflow::new(
                    "echo",
                    "1",
                    WorkflowNode::tool("step", "echo"),
                ))
                .unwrap();
            let mut judge = AgentDefinition::new(
                "judge",
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text(r#"{"value":0.9,"reason":"solid"}"#)],
                },
            );
            judge.instructions = "score output".into();
            registry.register_agent(judge).unwrap();
            let sig = signal.clone();
            registry
                .register_async_scorer("slow", "1", 30_000, move |_| {
                    let sig = sig.clone();
                    async move {
                        if hang {
                            sig.notify_one();
                            std::future::pending().await
                        } else {
                            Ok(ScorerOutcome::Score {
                                value: 0.8,
                                reason: Some("recovered".into()),
                            })
                        }
                    }
                })
                .unwrap();
            registry
        };

        let runtime = Runtime::open(&path, build_registry(true)).await.unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "live-target",
                thread.id,
                Target::new(TargetKind::Workflow, "echo"),
                json!({"msg": "hello-42"}),
            ))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if runtime.get_run(&run.id).await.unwrap().status == RunStatus::Success {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();

        let scorers = vec![
            Scorer {
                id: "regex".into(),
                version: "1".into(),
                kind: ScorerKind::Regex {
                    pattern: r"^hello-\d+$".into(),
                    pointer: Some("/msg".into()),
                    case_insensitive: false,
                },
            },
            Scorer {
                id: "judge".into(),
                version: "1".into(),
                kind: ScorerKind::Judge {
                    agent: crate::DefinitionRef {
                        kind: DefinitionKind::Agent,
                        id: "judge".into(),
                        version: "1".into(),
                    },
                    rubric: "evaluate".into(),
                },
            },
            Scorer {
                id: "slow".into(),
                version: "1".into(),
                kind: ScorerKind::Custom { config: json!({}) },
            },
        ];

        let initial = runtime
            .score_run_async(&run.id, scorers.clone())
            .await
            .unwrap();
        assert_eq!(initial.len(), 3);
        tokio::time::timeout(Duration::from_secs(3), entered.notified())
            .await
            .unwrap();

        let mid = runtime.run_scores(&run.id).await.unwrap();
        assert_eq!(mid[0].status, LiveScoreStatus::Completed);
        assert_eq!(mid[0].score.as_ref().unwrap().value, 1.0);
        assert_eq!(mid[1].status, LiveScoreStatus::Completed);
        let judge_run_id = mid[1].judge_run_id.clone().unwrap();
        assert!(matches!(
            runtime
                .score_run_async(&judge_run_id, vec![scorers[0].clone()])
                .await,
            Err(Error::Conflict(_))
        ));

        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
        drop(runtime);

        crate::workspace_files::wait_for_release(&path).await;
        let reopened = Runtime::open(&path, build_registry(false)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let all = reopened.run_scores(&run.id).await.unwrap();
                if all.iter().all(|r| r.status == LiveScoreStatus::Completed) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let final_scores = reopened.run_scores(&run.id).await.unwrap();
        assert_eq!(final_scores[2].score.as_ref().unwrap().value, 0.8);
        let completed_only = reopened
            .list_live_scores(&LiveScoreFilter {
                run_id: Some(run.id.clone()),
                status: Some(LiveScoreStatus::Completed),
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(completed_only.len(), 3);

        let events = reopened.events(&run.id, 0, 100).await.unwrap();
        let score_events: Vec<_> = events
            .events
            .iter()
            .filter(|e| e.event_type == EventKind::RuzaScore.as_str())
            .collect();
        assert_eq!(score_events.len(), 3);

        let completed_run = reopened.get_run(&run.id).await.unwrap();
        let judge_run = reopened.get_run(&judge_run_id).await.unwrap();
        let config = LiveScoringConfig::new(
            vec![Scorer {
                id: "sampled-exact".into(),
                version: "1".into(),
                kind: ScorerKind::JsonMatch {
                    pointer: Some("/msg".into()),
                    allow_extra_fields: false,
                    numeric_tolerance: None,
                },
            }],
            1.0,
        );
        {
            let mut tx = reopened.write_tx().await.unwrap();
            assert!(
                enqueue_for_completed_run_in_tx(tx.db(), &completed_run, &config)
                    .await
                    .unwrap()
            );
            assert!(
                !enqueue_for_completed_run_in_tx(tx.db(), &judge_run, &config)
                    .await
                    .unwrap()
            );
            tx.commit().await.unwrap();
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let scores = reopened.run_scores(&run.id).await.unwrap();
                if scores.len() == 4
                    && scores.iter().all(|r| {
                        r.status != LiveScoreStatus::Queued && r.status != LiveScoreStatus::Running
                    })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        reopened.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}
