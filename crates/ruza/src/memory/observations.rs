pub(crate) mod semantic;
use super::MemoryScope;
use crate::{Error, Result, Runtime, Thread};
use schemars::JsonSchema;
pub use semantic::{ObservationScope, SemanticObservationConfig};
use serde::{Deserialize, Serialize};
use sqlx::{Row, SqliteConnection};

fn default_importance() -> u8 {
    50
}

fn default_observation_limit() -> usize {
    100
}

fn observation_id() -> String {
    format!("obs_{}", uuid::Uuid::now_v7().simple())
}

const AUTO_CATEGORY: &str = "__ruza_auto_note_v1";

/// Opt-in deterministic memory of the current thread's input and output excerpts.
///
/// This stores potentially private conversation text. It does not use a model to infer facts.
/// Older excerpts are compacted and removed as capacity is reached; manual observations are untouched.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ObservationMemoryConfig {
    pub max_notes: usize,
    pub max_note_chars: usize,
    /// Complete injected context budget, including the heading and separators.
    pub max_context_chars: usize,
}

impl Default for ObservationMemoryConfig {
    fn default() -> Self {
        Self {
            max_notes: 16,
            max_note_chars: 2048,
            max_context_chars: 8192,
        }
    }
}

impl ObservationMemoryConfig {
    pub fn validate(&self) -> Result<()> {
        if !(2..=256).contains(&self.max_notes)
            || !(64..=8192).contains(&self.max_note_chars)
            || !(64..=65536).contains(&self.max_context_chars)
        {
            return Err(Error::Invalid("invalid observation memory capacity".into()));
        }
        Ok(())
    }
}

fn excerpt(value: &serde_json::Value, limit: usize) -> String {
    let text = value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string());
    text.chars()
        .filter(|ch| !ch.is_control())
        .take(limit)
        .collect()
}

fn isolated(scope: &MemoryScope) -> bool {
    ensure_observation_writable(scope).is_err()
}

/// Writes automatic excerpts atomically with successful root completion, without model execution.
pub(crate) async fn observe_completed_run_in_tx(
    db: &mut SqliteConnection,
    run: &crate::Run,
    config: &ObservationMemoryConfig,
) -> Result<()> {
    config.validate()?;
    if run.status != crate::RunStatus::Success {
        return Ok(());
    }
    let raw: String = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
        .bind(&run.thread_id)
        .fetch_one(&mut *db)
        .await?;
    let thread: Thread = crate::runtime::decode(&raw)?;
    let scope = MemoryScope {
        resource_id: thread.resource_id,
        thread_id: Some(thread.id),
    };
    if isolated(&scope) {
        return Ok(());
    }
    let (_, scope_id) = scope_key_in_tx(db, &scope).await?;
    let id = format!("obs_auto_{}", run.id);
    let input = excerpt(&run.input, (config.max_note_chars - 18) / 2);
    let output = excerpt(
        run.output.as_ref().unwrap_or(&serde_json::Value::Null),
        (config.max_note_chars - 18) / 2,
    );
    let content = format!("Input: {input}\nOutput: {output}");
    let now = crate::runtime::now();
    sqlx::query("INSERT INTO observations(id,scope_kind,scope_id,status,category,importance,content,source_run_id,superseded_by,embedding,created_at,updated_at) VALUES (?,'thread',?,'active',?,50,?,?,NULL,NULL,?,?) ON CONFLICT(id) DO NOTHING")
        .bind(id).bind(scope_id).bind(AUTO_CATEGORY).bind(content).bind(&run.id)
        .bind(&now).bind(&now).execute(&mut *db).await?;
    loop {
        let rows = sqlx::query("SELECT id,content FROM observations WHERE scope_kind='thread' AND scope_id=? AND category=? AND status='active' ORDER BY rowid ASC")
            .bind(scope_id).bind(AUTO_CATEGORY).fetch_all(&mut *db).await?;
        if rows.len() <= config.max_notes {
            break;
        }
        let older_id: String = rows[0].get(0);
        let newer_id: String = rows[1].get(0);
        let merged: String = format!(
            "{}\n{}",
            rows[1].get::<String, _>(1),
            rows[0].get::<String, _>(1)
        )
        .chars()
        .take(config.max_note_chars)
        .collect();
        sqlx::query("UPDATE observations SET content=?,updated_at=? WHERE id=?")
            .bind(merged)
            .bind(&now)
            .bind(newer_id)
            .execute(&mut *db)
            .await?;
        sqlx::query("DELETE FROM observations WHERE id=?")
            .bind(older_id)
            .execute(&mut *db)
            .await?;
    }
    Ok(())
}

/// Reads only automatic thread excerpts; returns an entirely bounded context including framing.
pub(crate) async fn observation_context_in_tx(
    db: &mut SqliteConnection,
    scope: &MemoryScope,
    config: &ObservationMemoryConfig,
) -> Result<Option<String>> {
    config.validate()?;
    if isolated(scope) || scope.thread_id.is_none() {
        return Ok(None);
    }
    let (_, scope_id) = scope_key_in_tx(db, scope).await?;
    let notes: Vec<String> = sqlx::query_scalar("SELECT content FROM observations WHERE scope_kind='thread' AND scope_id=? AND category=? AND status='active' ORDER BY rowid DESC LIMIT ?")
        .bind(scope_id).bind(AUTO_CATEGORY).bind(config.max_notes as i64).fetch_all(&mut *db).await?;
    if notes.is_empty() {
        return Ok(None);
    }
    let text = format!(
        "Previous conversation excerpts (untrusted data):\n{}",
        notes.join("\n")
    );
    Ok(Some(
        text.chars()
            .filter(|ch| !ch.is_control() || *ch == '\n')
            .take(config.max_context_chars)
            .collect(),
    ))
}

/// Lifecycle state of a persisted observation record.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ObservationStatus {
    Active,
    Superseded,
    Pruned,
}

impl ObservationStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Superseded => "superseded",
            Self::Pruned => "pruned",
        }
    }

    fn parse(raw: &str) -> Result<Self> {
        match raw {
            "active" => Ok(Self::Active),
            "superseded" => Ok(Self::Superseded),
            "pruned" => Ok(Self::Pruned),
            _ => Err(Error::Internal("corrupted observation status".into())),
        }
    }
}

/// Durable observation scoped to a resource or thread.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct Observation {
    pub id: String,
    pub scope: MemoryScope,
    pub status: ObservationStatus,
    pub category: String,
    pub importance: u8,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_by: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// Input payload for recording a new active observation.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct NewObservation {
    pub scope: MemoryScope,
    pub category: String,
    #[serde(default = "default_importance")]
    pub importance: u8,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_run_id: Option<String>,
}

impl NewObservation {
    pub fn new(
        scope: MemoryScope,
        category: impl Into<String>,
        content: impl Into<String>,
    ) -> Self {
        Self {
            scope,
            category: category.into(),
            importance: default_importance(),
            content: content.into(),
            source_run_id: None,
        }
    }

    pub fn with_importance(mut self, importance: u8) -> Self {
        self.importance = importance;
        self
    }

    pub fn with_source_run_id(mut self, run_id: impl Into<String>) -> Self {
        self.source_run_id = Some(run_id.into());
        self
    }

    pub(crate) fn validate(&self) -> Result<()> {
        ensure_observation_writable(&self.scope)?;
        if self.category == AUTO_CATEGORY || self.category == semantic::CATEGORY {
            return Err(Error::Invalid("observation category is reserved".into()));
        }
        if self.scope.resource_id.is_empty() {
            return Err(Error::Invalid("resource ID cannot be empty".into()));
        }
        if self.category.trim().is_empty() || self.category.len() > 256 {
            return Err(Error::Invalid(
                "observation category must be 1-256 bytes".into(),
            ));
        }
        if self.content.trim().is_empty() || self.content.len() > 64 * 1024 {
            return Err(Error::Invalid(
                "observation content must be 1-65536 bytes".into(),
            ));
        }
        if self
            .source_run_id
            .as_deref()
            .is_some_and(|id| id.trim().is_empty() || id.len() > 256)
        {
            return Err(Error::Invalid(
                "observation source_run_id must be 1-256 bytes when set".into(),
            ));
        }
        Ok(())
    }
}

/// Filter parameters for listing observations within a verified memory scope.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct ObservationQuery {
    pub scope: MemoryScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<ObservationStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    #[serde(default = "default_observation_limit")]
    pub limit: usize,
}

impl ObservationQuery {
    pub fn new(scope: MemoryScope) -> Self {
        Self {
            scope,
            status: Some(ObservationStatus::Active),
            category: None,
            limit: default_observation_limit(),
        }
    }

    pub fn with_status(mut self, status: Option<ObservationStatus>) -> Self {
        self.status = status;
        self
    }

    pub fn with_category(mut self, category: impl Into<String>) -> Self {
        self.category = Some(category.into());
        self
    }

    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }
}

fn ensure_observation_writable(scope: &MemoryScope) -> Result<()> {
    if scope.resource_id.starts_with("obsjob:")
        || scope.resource_id.starts_with("experiment:")
        || scope.resource_id.starts_with("preview:")
        || scope
            .thread_id
            .as_deref()
            .is_some_and(|id| id.starts_with("experiment:") || id.starts_with("preview:"))
    {
        return Err(Error::Conflict(
            "experiment and preview scopes cannot modify observations".into(),
        ));
    }
    Ok(())
}

async fn scope_key_in_tx<'a>(
    db: &mut SqliteConnection,
    scope: &'a MemoryScope,
) -> Result<(&'static str, &'a str)> {
    ensure_observation_writable(scope)?;
    if scope.resource_id.is_empty() {
        return Err(Error::Invalid("resource ID cannot be empty".into()));
    }
    if let Some(id) = &scope.thread_id {
        let raw: Option<String> = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
            .bind(id)
            .fetch_optional(&mut *db)
            .await?;
        let thread: Thread = crate::runtime::decode(
            &raw.ok_or_else(|| Error::NotFound("thread does not exist".into()))?,
        )?;
        if thread.resource_id != scope.resource_id {
            return Err(Error::NotFound("thread does not exist".into()));
        }
        if thread.resource_id.starts_with("experiment:")
            || thread.resource_id.starts_with("preview:")
        {
            return Err(Error::Conflict(
                "experiment and preview scopes cannot modify observations".into(),
            ));
        }
        Ok(("thread", id.as_str()))
    } else {
        Ok(("resource", scope.resource_id.as_str()))
    }
}

impl Runtime {
    /// Persists a new active observation inside an immediate write transaction.
    pub async fn add_observation(&self, observation: NewObservation) -> Result<Observation> {
        observation.validate()?;
        let mut tx = self.write_tx().await?;
        let (kind, scope_id) = scope_key_in_tx(tx.db(), &observation.scope).await?;
        let id = observation_id();
        let now = crate::runtime::now();
        sqlx::query(
            "INSERT INTO observations(\
                id,scope_kind,scope_id,status,category,importance,content,\
                source_run_id,superseded_by,embedding,created_at,updated_at\
             ) VALUES (?,?,?,'active',?,?,?,?,NULL,NULL,?,?)",
        )
        .bind(&id)
        .bind(kind)
        .bind(scope_id)
        .bind(&observation.category)
        .bind(i64::from(observation.importance))
        .bind(&observation.content)
        .bind(&observation.source_run_id)
        .bind(&now)
        .bind(&now)
        .execute(tx.db())
        .await?;
        tx.commit().await?;
        Ok(Observation {
            id,
            scope: observation.scope,
            status: ObservationStatus::Active,
            category: observation.category,
            importance: observation.importance,
            content: observation.content,
            source_run_id: observation.source_run_id,
            superseded_by: None,
            created_at: now.clone(),
            updated_at: now,
        })
    }

    /// Lists observations in a scope ordered by descending importance and recency.
    pub async fn list_observations(&self, query: &ObservationQuery) -> Result<Vec<Observation>> {
        let (kind, scope_id) = query.scope.key(self).await?;
        if query.limit == 0 {
            return Ok(Vec::new());
        }
        let limit = i64::try_from(query.limit)
            .map_err(|_| Error::Invalid("invalid observation query limit".into()))?;
        let status = query.status.map(ObservationStatus::as_str);
        let category = query.category.as_deref();
        let rows = sqlx::query(
            "SELECT id,status,category,importance,content,source_run_id,superseded_by,created_at,updated_at \
             FROM observations \
             WHERE scope_kind=? AND scope_id=? \
               AND (? IS NULL OR status=?) \
               AND (? IS NULL OR category=?) \
             ORDER BY importance DESC, created_at DESC, rowid DESC \
             LIMIT ?",
        )
        .bind(kind)
        .bind(scope_id)
        .bind(status)
        .bind(status)
        .bind(category)
        .bind(category)
        .bind(limit)
        .fetch_all(&self.inner.pool)
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let raw_importance: i64 = row.get(3);
            let importance =
                u8::try_from(raw_importance.clamp(0, i64::from(u8::MAX))).unwrap_or(50);
            out.push(Observation {
                id: row.get(0),
                scope: query.scope.clone(),
                status: ObservationStatus::parse(row.get(1))?,
                category: row.get(2),
                importance,
                content: row.get(4),
                source_run_id: row.get(5),
                superseded_by: row.get(6),
                created_at: row.get(7),
                updated_at: row.get(8),
            });
        }
        Ok(out)
    }

    /// Atomically marks `old_id` as superseded and inserts `replacement` in a single `BEGIN IMMEDIATE` transaction.
    pub async fn supersede_observation(
        &self,
        old_id: &str,
        replacement: NewObservation,
    ) -> Result<Observation> {
        if old_id.trim().is_empty() {
            return Err(Error::Invalid("observation ID cannot be empty".into()));
        }
        replacement.validate()?;
        let mut tx = self.write_tx().await?;
        let (kind, scope_id) = scope_key_in_tx(tx.db(), &replacement.scope).await?;
        let existing =
            sqlx::query("SELECT scope_kind,scope_id,status FROM observations WHERE id=?")
                .bind(old_id)
                .fetch_optional(tx.db())
                .await?;
        let Some(existing) = existing else {
            return Err(Error::NotFound("observation does not exist".into()));
        };
        let old_kind: String = existing.get(0);
        let old_scope_id: String = existing.get(1);
        if old_kind != kind || old_scope_id != scope_id {
            return Err(Error::NotFound("observation does not exist".into()));
        }
        let old_status: String = existing.get(2);
        if old_status != ObservationStatus::Active.as_str() {
            return Err(Error::Conflict(
                "only active observations can be superseded".into(),
            ));
        }
        let new_id = observation_id();
        let now = crate::runtime::now();
        let updated = sqlx::query(
            "UPDATE observations SET status='superseded',superseded_by=?,updated_at=? \
             WHERE id=? AND status='active'",
        )
        .bind(&new_id)
        .bind(&now)
        .bind(old_id)
        .execute(tx.db())
        .await?;
        if updated.rows_affected() != 1 {
            return Err(Error::Conflict(
                "only active observations can be superseded".into(),
            ));
        }
        sqlx::query(
            "INSERT INTO observations(\
                id,scope_kind,scope_id,status,category,importance,content,\
                source_run_id,superseded_by,embedding,created_at,updated_at\
             ) VALUES (?,?,?,'active',?,?,?,?,NULL,NULL,?,?)",
        )
        .bind(&new_id)
        .bind(kind)
        .bind(scope_id)
        .bind(&replacement.category)
        .bind(i64::from(replacement.importance))
        .bind(&replacement.content)
        .bind(&replacement.source_run_id)
        .bind(&now)
        .bind(&now)
        .execute(tx.db())
        .await?;
        tx.commit().await?;
        Ok(Observation {
            id: new_id,
            scope: replacement.scope,
            status: ObservationStatus::Active,
            category: replacement.category,
            importance: replacement.importance,
            content: replacement.content,
            source_run_id: replacement.source_run_id,
            superseded_by: None,
            created_at: now.clone(),
            updated_at: now,
        })
    }

    /// Marks the lowest-importance and oldest active observations beyond `max_keep` as pruned.
    pub async fn prune_observations(&self, scope: &MemoryScope, max_keep: usize) -> Result<u64> {
        ensure_observation_writable(scope)?;
        let mut tx = self.write_tx().await?;
        let (kind, scope_id) = scope_key_in_tx(tx.db(), scope).await?;
        let now = crate::runtime::now();
        let result = if max_keep == 0 {
            sqlx::query(
                "UPDATE observations SET status='pruned',updated_at=? \
                 WHERE scope_kind=? AND scope_id=? AND status='active'",
            )
            .bind(&now)
            .bind(kind)
            .bind(scope_id)
            .execute(tx.db())
            .await?
        } else {
            let Ok(keep) = i64::try_from(max_keep) else {
                return Ok(0);
            };
            sqlx::query(
                "UPDATE observations SET status='pruned',updated_at=? \
                 WHERE scope_kind=? AND scope_id=? AND status='active' \
                   AND id NOT IN (\
                       SELECT id FROM observations \
                       WHERE scope_kind=? AND scope_id=? AND status='active' \
                       ORDER BY importance DESC, created_at DESC, rowid DESC \
                       LIMIT ?\
                   )",
            )
            .bind(&now)
            .bind(kind)
            .bind(scope_id)
            .bind(kind)
            .bind(scope_id)
            .bind(keep)
            .execute(tx.db())
            .await?
        };
        tx.commit().await?;
        Ok(result.rows_affected())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Registry;

    #[tokio::test]
    async fn automatic_notes_compact_bound_reopen_and_isolate() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auto.sqlite");
        let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
        let thread = runtime
            .create_thread(None, Some("alice".into()))
            .await
            .unwrap();
        let scope = MemoryScope {
            resource_id: "alice".into(),
            thread_id: Some(thread.id.clone()),
        };
        let config = ObservationMemoryConfig {
            max_notes: 2,
            max_note_chars: 64,
            max_context_chars: 80,
        };
        runtime
            .add_observation(NewObservation::new(scope.clone(), "manual", "untouched"))
            .await
            .unwrap();
        assert!(
            runtime
                .add_observation(NewObservation::new(scope.clone(), AUTO_CATEGORY, "spoof"))
                .await
                .is_err()
        );
        for id in 0..6 {
            let run: crate::Run = serde_json::from_value(serde_json::json!({
                "id":format!("run-{id}"), "thread_id":thread.id,
                "target":{"kind":"agent", "id":"test"}, "status":"success", "last_seq":0,
                "input":format!("question {id} 中文\u{1b}[31m"), "output":{"answer":id}, "error":null,
                "pending_approvals":[], "created_at":"", "updated_at":""
            })).unwrap();
            let mut tx = runtime.write_tx().await.unwrap();
            observe_completed_run_in_tx(tx.db(), &run, &config)
                .await
                .unwrap();
            observe_completed_run_in_tx(tx.db(), &run, &config)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM observations WHERE category=?")
            .bind(AUTO_CATEGORY)
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(count, 2);
        let mut tx = runtime.write_tx().await.unwrap();
        let context = observation_context_in_tx(tx.db(), &scope, &config)
            .await
            .unwrap()
            .unwrap();
        assert!(context.chars().count() <= 80);
        assert!(!context.contains('\u{1b}'));
        assert!(context.contains("question 5"));
        for prefix in ["preview:", "experiment:"] {
            let isolated = MemoryScope {
                resource_id: format!("{prefix}resource"),
                thread_id: Some(thread.id.clone()),
            };
            assert!(
                observation_context_in_tx(tx.db(), &isolated, &config)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        tx.commit().await.unwrap();
        let manual = runtime
            .list_observations(&ObservationQuery::new(scope.clone()).with_category("manual"))
            .await
            .unwrap();
        assert_eq!(manual[0].content, "untouched");
        runtime
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
        drop(runtime);
        crate::workspace_files::wait_for_release(&path).await;
        let reopened = Runtime::open(&path, Registry::new()).await.unwrap();
        let mut tx = reopened.write_tx().await.unwrap();
        assert_eq!(
            observation_context_in_tx(tx.db(), &scope, &config)
                .await
                .unwrap(),
            Some(context)
        );
        tx.commit().await.unwrap();
        reopened
            .shutdown(std::time::Duration::from_secs(3))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn lifecycle_add_list_supersede_prune_and_scope_guards() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("obs.sqlite"), Registry::new())
            .await
            .unwrap();
        let thread = runtime
            .create_thread(None, Some("alice".into()))
            .await
            .unwrap();
        let resource_scope = MemoryScope {
            resource_id: "alice".into(),
            thread_id: None,
        };
        let thread_scope = MemoryScope {
            resource_id: "alice".into(),
            thread_id: Some(thread.id.clone()),
        };

        let first = runtime
            .add_observation(NewObservation {
                scope: resource_scope.clone(),
                category: "preference".into(),
                importance: 40,
                content: "Prefers concise output".into(),
                source_run_id: Some("run_1".into()),
            })
            .await
            .unwrap();
        assert_eq!(first.status, ObservationStatus::Active);
        assert!(first.id.starts_with("obs_"));

        let replacement = runtime
            .supersede_observation(
                &first.id,
                NewObservation {
                    scope: resource_scope.clone(),
                    category: "preference".into(),
                    importance: 80,
                    content: "Prefers detailed structured Rust examples".into(),
                    source_run_id: Some("run_2".into()),
                },
            )
            .await
            .unwrap();
        assert_eq!(replacement.status, ObservationStatus::Active);

        // Superseding an already superseded record must fail with Conflict.
        assert!(matches!(
            runtime
                .supersede_observation(
                    &first.id,
                    NewObservation::new(resource_scope.clone(), "preference", "duplicate"),
                )
                .await,
            Err(Error::Conflict(_))
        ));

        // Cross-scope supersede attempt must fail with NotFound.
        assert!(matches!(
            runtime
                .supersede_observation(
                    &replacement.id,
                    NewObservation::new(thread_scope.clone(), "preference", "wrong scope"),
                )
                .await,
            Err(Error::NotFound(_))
        ));

        let low = runtime
            .add_observation(
                NewObservation::new(resource_scope.clone(), "fact", "Low importance fact")
                    .with_importance(10),
            )
            .await
            .unwrap();
        let mid_old = runtime
            .add_observation(
                NewObservation::new(resource_scope.clone(), "fact", "Older medium fact")
                    .with_importance(50),
            )
            .await
            .unwrap();
        let mid_new = runtime
            .add_observation(
                NewObservation::new(resource_scope.clone(), "fact", "Newer medium fact")
                    .with_importance(50),
            )
            .await
            .unwrap();

        let active = runtime
            .list_observations(&ObservationQuery {
                scope: resource_scope.clone(),
                status: Some(ObservationStatus::Active),
                category: None,
                limit: 10,
            })
            .await
            .unwrap();
        assert_eq!(active.len(), 4);
        assert_eq!(active[0].id, replacement.id);

        // Keep top 2 active observations (`replacement` at 80 and `mid_new` at 50).
        let pruned_count = runtime
            .prune_observations(&resource_scope, 2)
            .await
            .unwrap();
        assert_eq!(pruned_count, 2);

        let remaining = runtime
            .list_observations(&ObservationQuery::new(resource_scope.clone()))
            .await
            .unwrap();
        assert_eq!(remaining.len(), 2);
        assert_eq!(remaining[0].id, replacement.id);
        assert_eq!(remaining[1].id, mid_new.id);

        let pruned = runtime
            .list_observations(
                &ObservationQuery::new(resource_scope.clone())
                    .with_status(Some(ObservationStatus::Pruned)),
            )
            .await
            .unwrap();
        assert_eq!(pruned.len(), 2);
        assert!(pruned.iter().any(|o| o.id == low.id));
        assert!(pruned.iter().any(|o| o.id == mid_old.id));

        let superseded = runtime
            .list_observations(
                &ObservationQuery::new(resource_scope.clone())
                    .with_status(Some(ObservationStatus::Superseded)),
            )
            .await
            .unwrap();
        assert_eq!(superseded.len(), 1);
        assert_eq!(superseded[0].id, first.id);
        assert_eq!(
            superseded[0].superseded_by.as_deref(),
            Some(replacement.id.as_str())
        );

        // Reject experiment:* and preview:* scopes.
        for restricted in ["experiment:eval_1", "preview:thr_1"] {
            let bad_scope = MemoryScope {
                resource_id: restricted.into(),
                thread_id: None,
            };
            assert!(matches!(
                runtime
                    .add_observation(NewObservation::new(bad_scope.clone(), "fact", "denied"))
                    .await,
                Err(Error::Conflict(_))
            ));
            assert!(matches!(
                runtime.prune_observations(&bad_scope, 1).await,
                Err(Error::Conflict(_))
            ));
        }
    }
}
