use super::{MemoryScope, WorkingMemoryTarget};
use crate::retrieval::{Embedder, RetrievalRef, RetrievalSnapshot};
use crate::{Error, Result, Thread};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashSet;

const MAX_CANDIDATES: usize = 10_000;

/// Automatic recall accesses only host-listed immutable document versions without implicitly expanding to other sources.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SemanticRecallSource {
    pub source_id: String,
    pub version: u64,
}

/// Host-bound automatic recall policy; scope is always derived from the current thread and cannot target arbitrary resources.
/// Up to 32 sources, 100 results, and 100,000 Unicode characters. Results that exceed `max_chars`
/// fail the run rather than being dropped. The first 16 KiB of a prompt are compared; a prompt
/// without text, such as an image alone, recalls nothing.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SemanticRecallPolicy {
    pub id: String,
    pub version: String,
    pub target: WorkingMemoryTarget,
    pub sources: Vec<SemanticRecallSource>,
    pub top_k: usize,
    pub max_chars: usize,
}

impl SemanticRecallPolicy {
    /// Validates explicit limits; errors omit policy, query, and document text.
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty()
            || self.id.len() > 256
            || self.version.trim().is_empty()
            || self.version.len() > 256
        {
            return Err(Error::Invalid(
                "recall policy ID and version must be 1-256 bytes".into(),
            ));
        }
        if self.sources.is_empty()
            || self.sources.len() > 32
            || !(1..=100).contains(&self.top_k)
            || !(1..=100_000).contains(&self.max_chars)
        {
            return Err(Error::Invalid(
                "invalid recall limits: sources 1-32, top_k 1-100, max_chars 1-100000".into(),
            ));
        }
        let mut seen = HashSet::new();
        for source in &self.sources {
            if source.source_id.trim().is_empty()
                || source.source_id.len() > 1024
                || source.version == 0
                || source.version > i64::MAX as u64
                || !seen.insert(&source.source_id)
            {
                return Err(Error::Invalid(
                    "invalid recall source ID, version, or uniqueness".into(),
                ));
            }
        }
        Ok(())
    }
}

/// Freezes the complete policy, model identity, and selected text; recovery reads only this snapshot.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SemanticRecallSnapshot {
    pub policy: SemanticRecallPolicy,
    pub model_id: String,
    pub hits: Vec<RetrievalSnapshot>,
}

/// Query vector is used only at admission and excluded from the durable snapshot.
pub(crate) struct PreparedSemanticRecall {
    policy: SemanticRecallPolicy,
    model_id: String,
    vector: Vec<f64>,
    /// The result for this scope, when it was ranked ahead of the write transaction.
    ranked: Option<(MemoryScope, SemanticRecallSnapshot)>,
}

pub(super) fn normalized(vector: &[f64]) -> Result<Vec<f64>> {
    if vector.is_empty() || vector.len() > 4096 || vector.iter().any(|v| !v.is_finite()) {
        return Err(Error::Invalid(
            "recall vector must be a finite non-zero vector of 1-4096 dimensions".into(),
        ));
    }
    let scale = vector.iter().map(|v| v.abs()).fold(0.0, f64::max);
    if scale == 0.0 {
        return Err(Error::Invalid(
            "recall vector must be a finite non-zero vector of 1-4096 dimensions".into(),
        ));
    }
    let norm = vector
        .iter()
        .map(|v| (v / scale).powi(2))
        .sum::<f64>()
        .sqrt();
    Ok(vector.iter().map(|v| (v / scale) / norm).collect())
}

/// Must be called outside a write transaction so embedding network requests never hold the SQLite write lock.
pub(crate) async fn prepare_semantic_recall(
    policy: &SemanticRecallPolicy,
    embedder: &dyn Embedder,
    query: &str,
) -> Result<PreparedSemanticRecall> {
    policy.validate()?;
    if query.trim().is_empty() || query.len() > 16 * 1024 {
        return Err(Error::Invalid("recall query must be 1-16384 bytes".into()));
    }
    let model_id = embedder.model_id().to_owned();
    if model_id.trim().is_empty() || model_id.len() > 1024 {
        return Err(Error::Invalid(
            "recall model ID must be 1-1024 bytes".into(),
        ));
    }
    let vector = normalized(&embedder.embed(query).await?)?;
    Ok(PreparedSemanticRecall {
        policy: policy.clone(),
        model_id,
        vector,
        ranked: None,
    })
}

impl PreparedSemanticRecall {
    fn scope(&self, thread: &Thread) -> MemoryScope {
        MemoryScope {
            resource_id: thread.resource_id.clone(),
            thread_id: match self.policy.target {
                WorkingMemoryTarget::Thread => Some(thread.id.clone()),
                WorkingMemoryTarget::Resource => None,
            },
        }
    }

    /// Ranks the chunks before the write lock is taken, so that a large document does not hold up
    /// other runs. A stored document version never changes, so the result stays right once every
    /// source was found; anything else is left to `recall_in_tx`, which also reports the errors.
    pub(crate) async fn rank_ahead(&mut self, runtime: &crate::Runtime, thread: &crate::ThreadId) {
        let ranked = async {
            let mut db = runtime.inner.pool.acquire().await?;
            let raw: Option<String> = sqlx::query_scalar("SELECT data FROM threads WHERE id=?")
                .bind(thread)
                .fetch_optional(&mut *db)
                .await?;
            let Some(raw) = raw else {
                return Ok(None);
            };
            let scope = self.scope(&crate::runtime::decode(&raw)?);
            let (snapshot, complete) = rank(&mut db, &scope, self).await?;
            Ok::<_, Error>(complete.then_some((scope, snapshot)))
        };
        self.ranked = ranked.await.unwrap_or_default();
    }
}

/// Runs inside the admission transaction; callers commit results atomically with the run.
/// Returns empty hits when the source is absent in the current scope; missing versions, model mismatches, or limit overflows are rejected explicitly.
pub(crate) async fn recall_in_tx(
    db: &mut sqlx::SqliteConnection,
    thread: &Thread,
    prepared: &PreparedSemanticRecall,
) -> Result<SemanticRecallSnapshot> {
    let scope = prepared.scope(thread);
    if let Some((ranked, snapshot)) = &prepared.ranked
        && *ranked == scope
    {
        return Ok(snapshot.clone());
    }
    Ok(rank(db, &scope, prepared).await?.0)
}

/// Also tells whether every source was found.
async fn rank(
    db: &mut sqlx::SqliteConnection,
    scope: &MemoryScope,
    prepared: &PreparedSemanticRecall,
) -> Result<(SemanticRecallSnapshot, bool)> {
    let (kind, id) = match &scope.thread_id {
        Some(id) => ("thread", id.as_str()),
        None => ("resource", scope.resource_id.as_str()),
    };
    let vector = crate::retrieval::encode_vector(&prepared.vector)?;
    let mut candidates = Vec::new();
    let mut total = 0;
    let mut complete = true;
    for source in &prepared.policy.sources {
        let document = sqlx::query("SELECT model,dimensions,mode,deleted,metadata FROM retrieval_documents WHERE scope_kind=? AND scope_id=? AND source_id=? AND version=?")
            .bind(kind).bind(id).bind(&source.source_id).bind(source.version as i64)
            .fetch_optional(&mut *db).await?;
        let Some(document) = document else {
            let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM retrieval_documents WHERE scope_kind=? AND scope_id=? AND source_id=?)")
                .bind(kind).bind(id).bind(&source.source_id).fetch_one(&mut *db).await?;
            if exists {
                return Err(Error::NotFound(
                    "recall document version does not exist".into(),
                ));
            }
            complete = false;
            continue;
        };
        if document.get::<i64, _>(3) != 0 {
            return Err(Error::NotFound(
                "recall document version does not exist".into(),
            ));
        }
        if document.get::<String, _>(2) != "vector"
            || document.get::<Option<String>, _>(0).as_deref() != Some(&prepared.model_id)
            || document.get::<Option<i64>, _>(1) != Some(prepared.vector.len() as i64)
        {
            return Err(Error::Conflict(
                "recall document mode, model, or dimension mismatch".into(),
            ));
        }
        let metadata = serde_json::from_str::<crate::retrieval::DocumentMetadata>(document.get(4))?;
        let (chunks, corrupted): (i64, i64) = sqlx::query_as("SELECT count(*),count(CASE WHEN length(embedding) IS NOT ? THEN 1 END) FROM retrieval_chunks WHERE scope_kind=? AND scope_id=? AND source_id=? AND version=?")
            .bind(vector.len() as i64)
            .bind(kind).bind(id).bind(&source.source_id).bind(source.version as i64)
            .fetch_one(&mut *db).await?;
        total += chunks as usize;
        if total > MAX_CANDIDATES {
            return Err(Error::Invalid(
                "auto-recall candidates cannot exceed 10000 chunks".into(),
            ));
        }
        if corrupted > 0 {
            return Err(Error::Conflict(
                "recall document vector dimensions are corrupted".into(),
            ));
        }
        // Scored inside SQLite, so only the chunks that can still be chosen are read into memory.
        let rows = sqlx::query("SELECT chunk_index,text,1.0-vec_distance_cosine(embedding,?) AS score FROM retrieval_chunks WHERE scope_kind=? AND scope_id=? AND source_id=? AND version=? ORDER BY score DESC,chunk_index LIMIT ?")
            .bind(&vector)
            .bind(kind).bind(id).bind(&source.source_id).bind(source.version as i64)
            .bind(prepared.policy.top_k as i64)
            .fetch_all(&mut *db).await?;
        for row in rows {
            let score: f64 = row.try_get(2).unwrap_or(f64::NAN);
            if !score.is_finite() {
                return Err(Error::Conflict(
                    "recall document vector values are corrupted".into(),
                ));
            }
            candidates.push((
                score,
                RetrievalSnapshot {
                    reference: RetrievalRef {
                        scope: scope.clone(),
                        source_id: source.source_id.clone(),
                        version: source.version,
                        chunk_index: row.get::<i64, _>(0) as usize,
                    },
                    mode: "vector".into(),
                    text: row.get(1),
                    metadata: metadata.clone(),
                },
            ));
        }
    }
    candidates.sort_by(|(a, left), (b, right)| {
        b.total_cmp(a)
            .then_with(|| left.reference.source_id.cmp(&right.reference.source_id))
            .then_with(|| left.reference.chunk_index.cmp(&right.reference.chunk_index))
    });
    let mut remaining = prepared.policy.max_chars;
    let mut hits = Vec::new();
    for (_, hit) in candidates.into_iter().take(prepared.policy.top_k) {
        let chars = hit.text.chars().count();
        if chars > remaining {
            return Err(Error::Invalid(
                "auto-recall body exceeds max_chars budget".into(),
            ));
        }
        remaining -= chars;
        hits.push(hit);
    }
    let snapshot = SemanticRecallSnapshot {
        policy: prepared.policy.clone(),
        model_id: prepared.model_id.clone(),
        hits,
    };
    Ok((snapshot, complete))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Registry, Runtime};
    use std::{future::Future, pin::Pin};

    struct Embedding;
    impl Embedder for Embedding {
        fn model_id(&self) -> &str {
            "test/semantic-v1"
        }
        fn embed<'a>(
            &'a self,
            text: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<f64>>> + Send + 'a>> {
            Box::pin(async move {
                Ok(if text.contains('猫') {
                    vec![1.0, 0.0]
                } else {
                    vec![0.0, 1.0]
                })
            })
        }
    }

    fn policy(target: WorkingMemoryTarget) -> SemanticRecallPolicy {
        SemanticRecallPolicy {
            id: "pets".into(),
            version: "1".into(),
            target,
            sources: vec![SemanticRecallSource {
                source_id: "profile".into(),
                version: 1,
            }],
            top_k: 1,
            max_chars: 100,
        }
    }

    #[test]
    fn validates_bounded_policy_and_stable_normalization() {
        let mut policy = policy(WorkingMemoryTarget::Resource);
        policy.validate().unwrap();
        policy.sources.push(policy.sources[0].clone());
        assert!(policy.validate().is_err());
        policy.sources.pop();
        policy.top_k = 101;
        assert!(policy.validate().is_err());
        assert!(normalized(&[0.0, 0.0]).is_err());
        assert!(normalized(&[f64::NAN]).is_err());
        assert!(normalized(&vec![1.0; 4097]).is_err());
        let vector = normalized(&[f64::MAX, f64::MAX]).unwrap();
        assert!((vector[0] - std::f64::consts::FRAC_1_SQRT_2).abs() < 1e-15);
        assert_eq!(
            normalized(&[f64::MIN_POSITIVE, 0.0]).unwrap(),
            vec![1.0, 0.0]
        );
    }

    #[tokio::test]
    async fn recall_uses_exact_version_and_scope_and_freezes_original_content() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), Registry::new())
            .await
            .unwrap();
        let thread = runtime
            .create_thread(None, Some("alice".into()))
            .await
            .unwrap();
        let other = runtime
            .create_thread(None, Some("bob".into()))
            .await
            .unwrap();
        let scope = MemoryScope {
            resource_id: thread.resource_id.clone(),
            thread_id: None,
        };
        runtime
            .ingest_text(&scope, "profile", "猫喜欢睡觉", 100, &Embedding)
            .await
            .unwrap();
        runtime
            .ingest_text(&scope, "profile", "new version content", 100, &Embedding)
            .await
            .unwrap();
        let prepared =
            prepare_semantic_recall(&policy(WorkingMemoryTarget::Resource), &Embedding, "猫")
                .await
                .unwrap();
        let mut tx = runtime.write_tx().await.unwrap();
        let snapshot = recall_in_tx(tx.db(), &thread, &prepared).await.unwrap();
        assert_eq!(snapshot.hits[0].text, "猫喜欢睡觉");
        assert_eq!(snapshot.hits[0].reference.version, 1);
        assert_eq!(snapshot.model_id, "test/semantic-v1");
        let mut missing = policy(WorkingMemoryTarget::Resource);
        missing.sources[0].version = 3;
        let missing = prepare_semantic_recall(&missing, &Embedding, "猫")
            .await
            .unwrap();
        assert!(matches!(
            recall_in_tx(tx.db(), &thread, &missing).await,
            Err(Error::NotFound(_))
        ));
        assert!(
            recall_in_tx(tx.db(), &other, &prepared)
                .await
                .unwrap()
                .hits
                .is_empty()
        );
        let encoded = serde_json::to_string(&snapshot).unwrap();
        assert_eq!(
            serde_json::from_str::<SemanticRecallSnapshot>(&encoded).unwrap(),
            snapshot
        );
    }

    #[tokio::test]
    async fn a_result_ranked_ahead_is_used_only_when_it_cannot_change() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), Registry::new())
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let other = runtime
            .create_thread(None, Some("bob".into()))
            .await
            .unwrap();
        let scope = MemoryScope {
            resource_id: thread.resource_id.clone(),
            thread_id: None,
        };
        let ingest = |source: &'static str, text: &'static str| {
            let (runtime, scope) = (runtime.clone(), scope.clone());
            async move {
                runtime
                    .ingest_text(&scope, source, text, 100, &Embedding)
                    .await
                    .unwrap()
            }
        };
        ingest("profile", "猫喜欢睡觉").await;
        let recall = async |prepared: &PreparedSemanticRecall, thread: &Thread| {
            let mut tx = runtime.write_tx().await.unwrap();
            recall_in_tx(tx.db(), thread, prepared).await
        };

        let mut prepared =
            prepare_semantic_recall(&policy(WorkingMemoryTarget::Resource), &Embedding, "猫")
                .await
                .unwrap();
        let expected = recall(&prepared, &thread).await.unwrap();
        assert_eq!(expected.hits.len(), 1);
        prepared.rank_ahead(&runtime, &thread.id).await;
        assert!(prepared.ranked.is_some());
        // The policy names version 1, which neither a new version nor a deletion touches.
        ingest("profile", "new version content").await;
        runtime.delete_document(&scope, "profile").await.unwrap();
        assert_eq!(recall(&prepared, &thread).await.unwrap(), expected);
        assert!(recall(&prepared, &other).await.unwrap().hits.is_empty());

        // A source that is still missing may appear before the run is admitted.
        let mut both = policy(WorkingMemoryTarget::Resource);
        both.top_k = 2;
        both.sources.push(SemanticRecallSource {
            source_id: "later".into(),
            version: 1,
        });
        let mut prepared = prepare_semantic_recall(&both, &Embedding, "猫")
            .await
            .unwrap();
        prepared.rank_ahead(&runtime, &thread.id).await;
        assert!(prepared.ranked.is_none());
        ingest("later", "猫 added later").await;
        let hits = recall(&prepared, &thread).await.unwrap().hits;
        // Equally close chunks are ordered by source.
        let sources: Vec<_> = hits.iter().map(|h| &h.reference.source_id).collect();
        assert_eq!(sources, ["later", "profile"]);

        // Errors are reported by the admission transaction.
        sqlx::query("UPDATE retrieval_chunks SET embedding=x'00000000' WHERE source_id='later'")
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        prepared.rank_ahead(&runtime, &thread.id).await;
        assert!(prepared.ranked.is_none());
        assert!(matches!(
            recall(&prepared, &thread).await,
            Err(Error::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn recall_sorts_semantics_and_rejects_budget_model_and_thread_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), Registry::new())
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let scope = MemoryScope {
            resource_id: thread.resource_id.clone(),
            thread_id: Some(thread.id.clone()),
        };
        runtime
            .ingest_text(&scope, "profile", "狗猫", 1, &Embedding)
            .await
            .unwrap();
        let mut selected = policy(WorkingMemoryTarget::Thread);
        let prepared = prepare_semantic_recall(&selected, &Embedding, "猫")
            .await
            .unwrap();
        let mut tx = runtime.write_tx().await.unwrap();
        assert_eq!(
            recall_in_tx(tx.db(), &thread, &prepared)
                .await
                .unwrap()
                .hits[0]
                .text,
            "猫"
        );
        selected.max_chars = 1;
        selected.top_k = 2;
        let prepared = prepare_semantic_recall(&selected, &Embedding, "猫")
            .await
            .unwrap();
        assert!(matches!(
            recall_in_tx(tx.db(), &thread, &prepared).await,
            Err(Error::Invalid(_))
        ));
        selected.target = WorkingMemoryTarget::Resource;
        let prepared = prepare_semantic_recall(&selected, &Embedding, "猫")
            .await
            .unwrap();
        assert!(
            recall_in_tx(tx.db(), &thread, &prepared)
                .await
                .unwrap()
                .hits
                .is_empty()
        );
        selected.target = WorkingMemoryTarget::Thread;
        let mut prepared = prepare_semantic_recall(&selected, &Embedding, "猫")
            .await
            .unwrap();
        prepared.model_id = "wrong".into();
        assert!(matches!(
            recall_in_tx(tx.db(), &thread, &prepared).await,
            Err(Error::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn invalid_query_is_rejected_before_embedding() {
        assert!(
            prepare_semantic_recall(&policy(WorkingMemoryTarget::Thread), &Embedding, " ")
                .await
                .is_err()
        );
        assert!(
            prepare_semantic_recall(
                &policy(WorkingMemoryTarget::Thread),
                &Embedding,
                &"a".repeat(16385)
            )
            .await
            .is_err()
        );
    }
}
