use crate::{Error, Result, Runtime, memory::MemoryScope};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sqlx::Row;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future::Future,
    pin::Pin,
};

/// Document metadata and exact filters are JSON objects, at most 16 KiB when compactly encoded.
pub type DocumentMetadata = Map<String, Value>;
/// Exact metadata filter matching top-level keys of [`DocumentMetadata`].
pub type MetadataFilter = DocumentMetadata;
pub const MAX_METADATA_BYTES: usize = 16 * 1024;

fn metadata_json(metadata: &DocumentMetadata) -> Result<String> {
    let encoded = serde_json::to_string(metadata)?;
    if encoded.len() > MAX_METADATA_BYTES {
        return Err(Error::Invalid(
            "document metadata or filter cannot exceed 16 KiB".into(),
        ));
    }
    Ok(encoded)
}

/// Top-level keys match literally and all values must be equal; missing keys do not match, nested values compare as a whole.
fn matches_metadata(metadata: &DocumentMetadata, filters: &DocumentMetadata) -> bool {
    filters
        .iter()
        .all(|(key, value)| metadata.get(key) == Some(value))
}

/// Boxed future returning a batch of embedding vectors.
pub type EmbedBatchFuture<'a> = Pin<Box<dyn Future<Output = Result<Vec<Vec<f64>>>> + Send + 'a>>;

/// The caller supplies the model identifier; the same identifier must always denote the same model and version.
pub trait Embedder: Send + Sync {
    fn model_id(&self) -> &str;
    fn embed<'a>(
        &'a self,
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<f64>>> + Send + 'a>>;
    fn embed_batch<'a>(&'a self, texts: &'a [String]) -> EmbedBatchFuture<'a> {
        Box::pin(async move {
            let mut vectors = Vec::with_capacity(texts.len());
            for text in texts {
                vectors.push(self.embed(text).await?);
            }
            Ok(vectors)
        })
    }
}

/// What one embedding request may carry; providers limit both the number of texts and their tokens.
const MAX_BATCH_TEXTS: usize = 64;
const MAX_BATCH_BYTES: usize = 256 * 1024;

/// Splits `texts`, in order, into requests of a size that providers accept. A text that is larger
/// than that gets a request of its own.
pub(crate) fn embedding_batches(mut texts: &[String]) -> impl Iterator<Item = &[String]> {
    std::iter::from_fn(move || {
        let mut bytes = 0;
        let fitting = texts.iter().take(MAX_BATCH_TEXTS).take_while(|text| {
            bytes += text.len();
            bytes <= MAX_BATCH_BYTES
        });
        let count = fitting.count().max(1).min(texts.len());
        let (batch, rest) = texts.split_at(count);
        texts = rest;
        (count > 0).then_some(batch)
    })
}

/// Says what went wrong without repeating anything the provider sent.
fn embedding_error(error: rig_core::error::ProviderError) -> Error {
    use crate::ErrorCode;
    let code = crate::agent::safe_provider_error(error).code();
    let message = match code {
        ErrorCode::ProviderAuth => "embedding provider authentication failed",
        ErrorCode::ProviderQuota => "embedding provider quota or balance exceeded",
        ErrorCode::ProviderRateLimit => "embedding provider rate limit exceeded",
        ErrorCode::ProviderTimeout => "embedding provider request timed out",
        _ => "embedding request failed",
    };
    Error::Provider { code, message }
}

/// Real embedding model; `id` uses `provider/model` (for example
/// `openai/text-embedding-3-small`), and the same ID must always denote the same model and dimensions.
/// Built from a Rig model ([`ModelEmbedder::from_rig`]) or an OpenAI-compatible endpoint ([`ModelEmbedder::openai_compatible`]).
pub struct ModelEmbedder {
    id: String,
    model: rig_core::DynModel<rig_core::operation::Embedding>,
}

impl ModelEmbedder {
    pub fn from_rig(
        id: impl Into<String>,
        model: impl Into<rig_core::DynModel<rig_core::operation::Embedding>>,
    ) -> Self {
        Self {
            id: id.into(),
            model: model.into(),
        }
    }

    /// Builds an OpenAI-compatible HTTP embedder without requiring callers to depend on `rig-core`.
    pub fn openai_compatible(
        id: impl Into<String>,
        base_url: Option<&str>,
        api_key: impl Into<String>,
        model: impl Into<String>,
        dimensions: Option<usize>,
    ) -> Result<Self> {
        let id = id.into();
        let api_key = api_key.into();
        let model = model.into();
        if id.trim().is_empty() {
            return Err(Error::Invalid("embedder ID cannot be empty".into()));
        }
        if model.trim().is_empty() {
            return Err(Error::Invalid("embedding model cannot be empty".into()));
        }
        if dimensions == Some(0) {
            return Err(Error::Invalid(
                "embedding dimensions must be greater than zero".into(),
            ));
        }
        let mut config = rig_core::providers::openai::OpenAIConfig::new(api_key)
            .with_auth(rig_core::providers::openai::wire::Auth::OptionalBearer);
        config.dialect.quirks.embedding.requires_usage = false;
        if let Some(url) = base_url {
            if url.trim().is_empty() {
                return Err(Error::Invalid("embedding base URL cannot be empty".into()));
            }
            config = config.with_base_url(url);
        }
        let rig_model = config.client().embedding(model, dimensions).erase();
        Ok(Self {
            id,
            model: rig_model,
        })
    }
}

impl Embedder for ModelEmbedder {
    fn model_id(&self) -> &str {
        &self.id
    }
    fn embed<'a>(
        &'a self,
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<f64>>> + Send + 'a>> {
        Box::pin(async move {
            self.model
                .embed_text(text)
                .await
                .map(|e| e.vec)
                .map_err(embedding_error)
        })
    }
    fn embed_batch<'a>(&'a self, texts: &'a [String]) -> EmbedBatchFuture<'a> {
        Box::pin(async move {
            let mut vectors = Vec::with_capacity(texts.len());
            for batch in embedding_batches(texts) {
                let response = self
                    .model
                    .call(batch.to_vec())
                    .await
                    .map_err(embedding_error)?;
                if response.embeddings.len() != batch.len() {
                    return Err(Error::Internal("embedding batch count mismatch".into()));
                }
                vectors.extend(response.embeddings.into_iter().map(|e| e.vec));
            }
            Ok(vectors)
        })
    }
}

fn default_rrf_k() -> u32 {
    60
}

/// Score fusion strategy combining vector similarity and keyword search rankings.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HybridFusion {
    Rrf {
        #[serde(default = "default_rrf_k")]
        k: u32,
    },
    Weighted {
        vector_weight: f64,
        keyword_weight: f64,
    },
}

impl Default for HybridFusion {
    fn default() -> Self {
        Self::Rrf { k: default_rrf_k() }
    }
}

impl HybridFusion {
    fn validate(self) -> Result<()> {
        match self {
            Self::Rrf { k } => {
                if k == 0 {
                    return Err(Error::Invalid(
                        "hybrid RRF constant k must be greater than zero".into(),
                    ));
                }
            }
            Self::Weighted {
                vector_weight,
                keyword_weight,
            } => {
                if !vector_weight.is_finite()
                    || !keyword_weight.is_finite()
                    || vector_weight < 0.0
                    || keyword_weight < 0.0
                    || (vector_weight == 0.0 && keyword_weight == 0.0)
                {
                    return Err(Error::Invalid(
                        "hybrid fusion weights must be finite non-negative numbers with positive sum"
                            .into(),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Query specification for hybrid vector + keyword retrieval.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct HybridSearchQuery {
    pub scope: MemoryScope,
    pub query: String,
    pub top_k: usize,
    #[serde(default)]
    pub fusion: HybridFusion,
    #[serde(default)]
    pub filter: MetadataFilter,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_versions: Option<BTreeMap<String, i64>>,
}

impl HybridSearchQuery {
    pub fn new(scope: MemoryScope, query: impl Into<String>, top_k: usize) -> Self {
        Self {
            scope,
            query: query.into(),
            top_k,
            fusion: HybridFusion::default(),
            filter: MetadataFilter::new(),
            source_versions: None,
        }
    }

    pub fn with_fusion(mut self, fusion: HybridFusion) -> Self {
        self.fusion = fusion;
        self
    }

    pub fn with_filter(mut self, filter: MetadataFilter) -> Self {
        self.filter = filter;
        self
    }

    pub fn with_source_versions(mut self, source_versions: BTreeMap<String, i64>) -> Self {
        self.source_versions = Some(source_versions);
        self
    }
}

/// Object-safe second-stage reranker over retrieved chunks.
pub trait Reranker: Send + Sync {
    fn id(&self) -> &str;
    fn rerank<'a>(
        &'a self,
        query: &'a str,
        hits: Vec<RetrievalHit>,
        top_n: usize,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<RetrievalHit>>> + Send + 'a>>;
}

/// Deterministic offline reranker blending exact phrase match, IDF-weighted token overlap,
/// early position bonus, and normalized initial retrieval score.
#[derive(Clone, Debug)]
pub struct LexicalReranker {
    id: String,
    initial_weight: f64,
}

impl Default for LexicalReranker {
    fn default() -> Self {
        Self::new()
    }
}

impl LexicalReranker {
    pub fn new() -> Self {
        Self {
            id: "lexical/v1".into(),
            initial_weight: 0.25,
        }
    }

    pub fn with_initial_weight(id: impl Into<String>, initial_weight: f64) -> Result<Self> {
        let id = id.into();
        if id.trim().is_empty() {
            return Err(Error::Invalid("reranker ID cannot be empty".into()));
        }
        if !initial_weight.is_finite() || !(0.0..=1.0).contains(&initial_weight) {
            return Err(Error::Invalid(
                "initial_weight must be a finite number in 0.0..=1.0".into(),
            ));
        }
        Ok(Self { id, initial_weight })
    }
}

fn is_cjk(ch: char) -> bool {
    matches!(
        ch,
        '\u{3040}'..='\u{30FF}'
            | '\u{3400}'..='\u{4DBF}'
            | '\u{4E00}'..='\u{9FFF}'
            | '\u{AC00}'..='\u{D7AF}'
    )
}

fn lexical_tokens(text: &str) -> Vec<String> {
    let lower = text.to_lowercase();
    let mut tokens = Vec::new();
    let mut word = String::new();
    let mut prev_cjk: Option<char> = None;
    for ch in lower.chars() {
        if is_cjk(ch) {
            if !word.is_empty() {
                tokens.push(std::mem::take(&mut word));
            }
            tokens.push(ch.to_string());
            if let Some(prev) = prev_cjk {
                let mut bigram = String::with_capacity(prev.len_utf8() + ch.len_utf8());
                bigram.push(prev);
                bigram.push(ch);
                tokens.push(bigram);
            }
            prev_cjk = Some(ch);
        } else if ch.is_alphanumeric() || ch == '_' {
            prev_cjk = None;
            word.push(ch);
        } else {
            prev_cjk = None;
            if !word.is_empty() {
                tokens.push(std::mem::take(&mut word));
            }
        }
    }
    if !word.is_empty() {
        tokens.push(word);
    }
    tokens
}

impl Reranker for LexicalReranker {
    fn id(&self) -> &str {
        &self.id
    }

    fn rerank<'a>(
        &'a self,
        query: &'a str,
        mut hits: Vec<RetrievalHit>,
        top_n: usize,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<RetrievalHit>>> + Send + 'a>> {
        Box::pin(async move {
            if query.trim().is_empty() {
                return Err(Error::Invalid("rerank query cannot be empty".into()));
            }
            if top_n == 0 || hits.is_empty() {
                return Ok(Vec::new());
            }
            let min_init = hits.iter().map(|h| h.score).fold(f64::INFINITY, f64::min);
            let max_init = hits
                .iter()
                .map(|h| h.score)
                .fold(f64::NEG_INFINITY, f64::max);
            let span_init = max_init - min_init;

            let query_lower = query.trim().to_lowercase();
            let q_tokens_ordered = lexical_tokens(&query_lower);
            let q_unique: Vec<String> = {
                let mut seen = HashSet::new();
                q_tokens_ordered
                    .iter()
                    .filter(|t| seen.insert((*t).clone()))
                    .cloned()
                    .collect()
            };
            let doc_lowers: Vec<String> = hits.iter().map(|h| h.text.to_lowercase()).collect();
            let doc_token_sets: Vec<HashSet<String>> = doc_lowers
                .iter()
                .map(|d| lexical_tokens(d).into_iter().collect())
                .collect();

            let n_docs = hits.len() as f64;
            let q_idfs: HashMap<&str, f64> = q_unique
                .iter()
                .map(|token| {
                    let df = doc_token_sets
                        .iter()
                        .filter(|set| set.contains(token.as_str()))
                        .count() as f64;
                    let idf = ((n_docs + 1.0) / (df + 1.0)).ln() + 1.0;
                    (token.as_str(), idf)
                })
                .collect();
            let total_q_idf: f64 = q_idfs.values().sum();
            let q_set: HashSet<&str> = q_unique.iter().map(String::as_str).collect();

            for (idx, hit) in hits.iter_mut().enumerate() {
                let init_norm = if span_init > f64::EPSILON && span_init.is_finite() {
                    ((hit.score - min_init) / span_init).clamp(0.0, 1.0)
                } else {
                    1.0
                };
                let doc_lower = &doc_lowers[idx];
                let d_set = &doc_token_sets[idx];

                let phrase_score = if !query_lower.is_empty() && doc_lower.contains(&query_lower) {
                    1.0
                } else if q_tokens_ordered.len() >= 2 {
                    let pairs = q_tokens_ordered.len() - 1;
                    let matched_pairs = q_tokens_ordered
                        .windows(2)
                        .filter(|w| {
                            let joined = format!("{} {}", w[0], w[1]);
                            let compact = format!("{}{}", w[0], w[1]);
                            doc_lower.contains(&joined) || doc_lower.contains(&compact)
                        })
                        .count();
                    matched_pairs as f64 / pairs as f64
                } else {
                    0.0
                };

                let matched_idf: f64 = q_unique
                    .iter()
                    .filter(|t| d_set.contains(t.as_str()))
                    .filter_map(|t| q_idfs.get(t.as_str()).copied())
                    .sum();
                let idf_coverage = if total_q_idf > 0.0 {
                    matched_idf / total_q_idf
                } else {
                    0.0
                };
                let intersection = q_set.iter().filter(|&&t| d_set.contains(t)).count();
                let union = q_set.len() + d_set.len() - intersection;
                let jaccard = if union > 0 {
                    intersection as f64 / union as f64
                } else {
                    0.0
                };
                let overlap_score = 0.7 * idf_coverage + 0.3 * jaccard;

                let earliest_byte = doc_lower.find(&query_lower).or_else(|| {
                    q_unique
                        .iter()
                        .filter_map(|t| doc_lower.find(t.as_str()))
                        .min()
                });
                let position_bonus = if let Some(byte_pos) = earliest_byte {
                    let char_pos = doc_lower[..byte_pos].chars().count();
                    1.0 / (1.0 + (char_pos as f64 / 64.0))
                } else {
                    0.0
                };

                let lexical = 0.35 * phrase_score + 0.50 * overlap_score + 0.15 * position_bonus;
                hit.score = (1.0 - self.initial_weight) * lexical + self.initial_weight * init_norm;
                hit.score_kind = "rerank_lexical".into();
            }

            hits.sort_by(|a, b| {
                b.score
                    .total_cmp(&a.score)
                    .then_with(|| a.source_id.cmp(&b.source_id))
                    .then_with(|| a.version.cmp(&b.version))
                    .then_with(|| a.chunk_index.cmp(&b.chunk_index))
            });
            hits.truncate(top_n);
            Ok(hits)
        })
    }
}

/// Provider-backed reranker wrapping a Rig `Rerank` model.
pub struct ModelReranker {
    id: String,
    model: rig_core::DynModel<rig_core::operation::Rerank>,
}

impl ModelReranker {
    pub fn from_rig(
        id: impl Into<String>,
        model: impl Into<rig_core::DynModel<rig_core::operation::Rerank>>,
    ) -> Self {
        Self {
            id: id.into(),
            model: model.into(),
        }
    }
}

impl Reranker for ModelReranker {
    fn id(&self) -> &str {
        &self.id
    }

    fn rerank<'a>(
        &'a self,
        query: &'a str,
        hits: Vec<RetrievalHit>,
        top_n: usize,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<RetrievalHit>>> + Send + 'a>> {
        Box::pin(async move {
            if self.id.trim().is_empty() || query.trim().is_empty() {
                return Err(Error::Invalid(
                    "rerank query and model ID cannot be empty".into(),
                ));
            }
            if top_n == 0 || hits.is_empty() {
                return Ok(Vec::new());
            }
            let documents: Vec<String> = hits.iter().map(|h| h.text.clone()).collect();
            let response = self
                .model
                .call(rig_core::operation::RerankRequest {
                    query: query.to_owned(),
                    documents,
                })
                .await
                .map_err(|_| Error::Internal("rerank request failed".into()))?;
            let mut seen = HashSet::with_capacity(response.results.len());
            let mut ranked = Vec::with_capacity(response.results.len().min(hits.len()));
            for item in response.results {
                if item.index >= hits.len()
                    || !item.relevance_score.is_finite()
                    || !seen.insert(item.index)
                {
                    return Err(Error::Internal("invalid rerank response payload".into()));
                }
                let mut hit = hits[item.index].clone();
                hit.score = item.relevance_score;
                hit.score_kind = "rerank_model".into();
                ranked.push(hit);
            }
            ranked.sort_by(|a, b| {
                b.score
                    .total_cmp(&a.score)
                    .then_with(|| a.source_id.cmp(&b.source_id))
                    .then_with(|| a.version.cmp(&b.version))
                    .then_with(|| a.chunk_index.cmp(&b.chunk_index))
            });
            ranked.truncate(top_n);
            Ok(ranked)
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct RetrievalHit {
    pub source_id: String,
    pub version: u64,
    pub chunk_index: usize,
    pub text: String,
    pub score: f64,
    pub score_kind: String,
    #[serde(default)]
    pub metadata: DocumentMetadata,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DocumentSummary {
    pub source_id: String,
    pub version: u64,
    pub model_id: Option<String>,
    pub dimensions: Option<usize>,
    pub mode: String,
    pub chunk_count: usize,
    #[serde(default)]
    pub metadata: DocumentMetadata,
}

/// Durable chunk reference that can be passed to run admission after retrieval.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetrievalRef {
    pub scope: MemoryScope,
    pub source_id: String,
    pub version: u64,
    pub chunk_index: usize,
}

/// Content pinned for the run, so recovery does not need to retrieve again.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetrievalSnapshot {
    pub reference: RetrievalRef,
    pub mode: String,
    pub text: String,
    #[serde(default)]
    pub metadata: DocumentMetadata,
}

/// Verifies ownership and pins chunks inside the run admission transaction; no embedding or network requests.
pub(crate) async fn snapshot_in_tx(
    db: &mut sqlx::SqliteConnection,
    thread: &crate::Thread,
    references: &[RetrievalRef],
) -> Result<Vec<RetrievalSnapshot>> {
    let mut snapshots = Vec::with_capacity(references.len());
    for reference in references {
        if reference.scope.resource_id != thread.resource_id
            || reference
                .scope
                .thread_id
                .as_ref()
                .is_some_and(|id| id != &thread.id)
        {
            return Err(Error::NotFound("retrieval chunk does not exist".into()));
        }
        let (kind, id) = match &reference.scope.thread_id {
            Some(id) => ("thread", id.as_str()),
            None => ("resource", thread.resource_id.as_str()),
        };
        let version = i64::try_from(reference.version)
            .map_err(|_| Error::Invalid("invalid version number".into()))?;
        let index = i64::try_from(reference.chunk_index)
            .map_err(|_| Error::Invalid("invalid chunk index".into()))?;
        let row = sqlx::query("SELECT c.text,d.mode,d.metadata FROM retrieval_chunks c JOIN retrieval_documents d ON d.scope_kind=c.scope_kind AND d.scope_id=c.scope_id AND d.source_id=c.source_id AND d.version=c.version WHERE c.scope_kind=? AND c.scope_id=? AND c.source_id=? AND c.version=? AND c.chunk_index=? AND d.deleted=0")
            .bind(kind).bind(id).bind(&reference.source_id).bind(version).bind(index).fetch_optional(&mut *db).await?
            .ok_or_else(|| Error::NotFound("retrieval chunk does not exist".into()))?;
        snapshots.push(RetrievalSnapshot {
            reference: reference.clone(),
            mode: row.get(1),
            text: row.get(0),
            metadata: serde_json::from_str(row.get(2))?,
        });
    }
    Ok(snapshots)
}

/// An embedding as it is stored: 32-bit little-endian floats, the format of the vector extension.
pub(crate) fn encode_vector(vector: &[f64]) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(vector.len() * size_of::<f32>());
    for value in vector {
        let value = *value as f32;
        if !value.is_finite() {
            return Err(Error::Invalid("invalid embedding value range".into()));
        }
        bytes.extend(value.to_le_bytes());
    }
    Ok(bytes)
}

pub(crate) fn decode_vector(bytes: &[u8]) -> Result<Vec<f64>> {
    let (values, rest) = bytes.as_chunks();
    if !rest.is_empty() {
        return Err(Error::Conflict("stored embedding is corrupted".into()));
    }
    Ok(values
        .iter()
        .map(|value| f64::from(f32::from_le_bytes(*value)))
        .collect())
}

fn validate_vector(vector: &[f64]) -> Result<()> {
    if vector.is_empty()
        || vector.iter().any(|v| !v.is_finite())
        || vector.iter().all(|v| *v == 0.0)
    {
        return Err(Error::Invalid("invalid embedding vector".into()));
    }
    Ok(())
}

/// Splits deterministically by Unicode characters; no implicit overlap or changes to the source text.
pub fn chunk_text(text: &str, size: usize) -> Result<Vec<String>> {
    if size == 0 || text.is_empty() {
        return Err(Error::Invalid(
            "text and chunk size must be non-empty".into(),
        ));
    }
    let mut result = Vec::new();
    let mut part = String::new();
    let mut count = 0;
    for ch in text.chars() {
        part.push(ch);
        count += 1;
        if count == size {
            result.push(std::mem::take(&mut part));
            count = 0;
        }
    }
    if !part.is_empty() {
        result.push(part);
    }
    Ok(result)
}

/// Original document format; conversion stores text chunks, explicit metadata and an immutable source version.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DocumentFormat {
    Text,
    Markdown,
    Html,
    Json,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Document {
    pub source_id: String,
    pub format: DocumentFormat,
    pub content: String,
    #[serde(default)]
    pub metadata: DocumentMetadata,
}

/// Chunking strategy; sizes are Unicode characters except for [`ChunkStrategy::Token`].
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ChunkStrategy {
    /// Fixed character window that ignores content boundaries.
    Character,
    /// Within the window, cut at the last break by priority "paragraph → newline → sentence end → clause → space", falling back to a hard cut.
    #[default]
    Recursive,
    /// Markdown only: split into sections by headings first so chunks never cross sections; long sections fall back to Recursive.
    Markdown,
    /// Splits on Western and CJK sentence boundaries while preserving paragraphs.
    Sentence,
    /// Splits on top-level Rust/TypeScript/Python/Go item boundaries before falling back to line splits.
    Code,
    /// Fixed windows of `max_size` tokens (`o200k_base`) with `overlap` tokens shared between
    /// neighbors, cut only at character boundaries.
    Token,
}

/// Chunk parameters are counted in Unicode characters, or in tokens for [`ChunkStrategy::Token`];
/// `overlap < max_size` guarantees progress.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ChunkOptions {
    #[serde(alias = "max_chars")]
    pub max_size: usize,
    #[serde(alias = "overlap_chars")]
    pub overlap: usize,
    pub strategy: ChunkStrategy,
}

/// Recursive break priority, earlier entries first; breaks land after the separator.
const SEPARATORS: &[&str] = &[
    "\n\n", "\n", "。", "！", "？", ". ", "! ", "? ", "；", "; ", "，", ", ", " ",
];

/// Converts caller-supplied content into searchable text without network or file reads.
pub fn document_text(document: &Document) -> Result<String> {
    let text = match document.format {
        DocumentFormat::Text => document.content.clone(),
        DocumentFormat::Json => {
            let value: serde_json::Value = serde_json::from_str(&document.content)
                .map_err(|_| Error::Invalid("invalid JSON document".into()))?;
            serde_json::to_string_pretty(&value)?
        }
        DocumentFormat::Html => html2text::from_read(document.content.as_bytes(), 120)
            .map_err(|_| Error::Invalid("HTML document conversion failed".into()))?,
        DocumentFormat::Markdown => markdown_sections(&document.content)?.concat(),
    };
    if text.trim().is_empty() {
        return Err(Error::Invalid("document content is empty".into()));
    }
    Ok(text)
}

/// Converts Markdown from parser events; every real heading starts a new section, and `#` inside code blocks is not a heading.
fn markdown_sections(content: &str) -> Result<Vec<String>> {
    use pulldown_cmark::{Event, HeadingLevel, Parser, Tag, TagEnd};
    let mut sections = vec![String::new()];
    for event in Parser::new(content) {
        let out = sections.last_mut().expect("at least one section");
        match event {
            Event::Start(Tag::Heading { level, .. }) => {
                if !out.trim().is_empty() {
                    sections.push(String::new());
                }
                let out = sections.last_mut().expect("at least one section");
                let depth = match level {
                    HeadingLevel::H1 => 1,
                    HeadingLevel::H2 => 2,
                    HeadingLevel::H3 => 3,
                    HeadingLevel::H4 => 4,
                    HeadingLevel::H5 => 5,
                    HeadingLevel::H6 => 6,
                };
                out.push_str(&"#".repeat(depth));
                out.push(' ');
            }
            Event::Text(text)
            | Event::Code(text)
            | Event::InlineMath(text)
            | Event::DisplayMath(text) => out.push_str(&text),
            Event::Html(html) | Event::InlineHtml(html) => {
                let rendered = html2text::from_read(html.as_bytes(), 120)
                    .map_err(|_| Error::Invalid("failed to convert HTML in Markdown".into()))?;
                out.push_str(&rendered);
            }
            Event::SoftBreak | Event::HardBreak => out.push('\n'),
            Event::End(TagEnd::Heading(_) | TagEnd::Paragraph | TagEnd::CodeBlock) => {
                out.push_str("\n\n")
            }
            _ => {}
        }
    }
    sections.retain(|section| !section.trim().is_empty());
    Ok(sections)
}

/// Cuts overlapping windows over `chars[start..]`; when `recursive` is true, prefer cutting after a separator.
fn window_chunks(chars: &[char], options: ChunkOptions, recursive: bool) -> Vec<String> {
    let separators: Vec<Vec<char>> = SEPARATORS.iter().map(|s| s.chars().collect()).collect();
    let mut parts = Vec::new();
    let mut start = 0;
    while start < chars.len() {
        let mut end = start.saturating_add(options.max_size).min(chars.len());
        if recursive && end < chars.len() {
            // Cut point p must satisfy p - overlap > start so the next window advances.
            let lowest = start + options.overlap + 1;
            if let Some(cut) = separators.iter().find_map(|sep| {
                (lowest.max(sep.len())..=end)
                    .rev()
                    .find(|&p| chars[p - sep.len()..p] == sep[..])
            }) {
                end = cut;
            }
        }
        parts.push(chars[start..end].iter().collect());
        if end == chars.len() {
            break;
        }
        start = end - options.overlap;
    }
    parts
}

fn pack_units_with_sep(units: &[String], sep: &str, options: ChunkOptions) -> Vec<String> {
    let sep_len = sep.chars().count();
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut current_len = 0usize;

    for unit in units {
        if unit.is_empty() {
            continue;
        }
        let unit_len = unit.chars().count();
        if unit_len > options.max_size {
            if !current.is_empty() {
                chunks.push(std::mem::take(&mut current));
            }
            let unit_chars: Vec<char> = unit.chars().collect();
            chunks.extend(window_chunks(&unit_chars, options, true));
            continue;
        }
        if current.is_empty() {
            current.clone_from(unit);
            current_len = unit_len;
        } else if current_len + sep_len + unit_len <= options.max_size {
            current.push_str(sep);
            current.push_str(unit);
            current_len += sep_len + unit_len;
        } else {
            let flushed = std::mem::take(&mut current);
            if options.overlap > 0 && unit_len + sep_len < options.max_size {
                let max_carry = options.overlap.min(options.max_size - unit_len - sep_len);
                let flushed_chars: Vec<char> = flushed.chars().collect();
                let carry = max_carry.min(flushed_chars.len());
                if carry > 0 {
                    let tail: String = flushed_chars[flushed_chars.len() - carry..]
                        .iter()
                        .collect();
                    let trimmed_tail = tail.trim_start();
                    if !trimmed_tail.is_empty() {
                        let tail_len = trimmed_tail.chars().count();
                        current.reserve(trimmed_tail.len() + sep.len() + unit.len());
                        current.push_str(trimmed_tail);
                        current.push_str(sep);
                        current.push_str(unit);
                        current_len = tail_len + sep_len + unit_len;
                    } else {
                        current.clone_from(unit);
                        current_len = unit_len;
                    }
                } else {
                    current.clone_from(unit);
                    current_len = unit_len;
                }
            } else {
                current.clone_from(unit);
                current_len = unit_len;
            }
            chunks.push(flushed);
        }
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

fn is_closing_quote_or_bracket(ch: char) -> bool {
    matches!(
        ch,
        '"' | '\'' | '”' | '’' | '」' | '』' | '）' | ')' | ']' | '}'
    )
}

/// Windows of `max_size` tokens overlapping by `overlap` tokens, snapped to character boundaries.
fn chunk_tokens(text: &str, options: ChunkOptions) -> Vec<String> {
    let ends = crate::context::token_end_offsets(text);
    let snap = |mut offset: usize| {
        while offset < text.len() && !text.is_char_boundary(offset) {
            offset += 1;
        }
        offset
    };
    let step = options.max_size - options.overlap;
    let mut chunks = Vec::new();
    let mut first = 0usize;
    while first < ends.len() {
        let start = if first == 0 { 0 } else { snap(ends[first - 1]) };
        let last = (first + options.max_size).min(ends.len()) - 1;
        let end = snap(ends[last]);
        if end > start {
            let chunk = text[start..end].trim();
            if !chunk.is_empty() {
                chunks.push(chunk.to_owned());
            }
        }
        if last + 1 == ends.len() {
            break;
        }
        first += step;
    }
    chunks
}

fn split_paragraph_sentences(paragraph: &str) -> Vec<String> {
    let chars: Vec<char> = paragraph.chars().collect();
    let mut sentences = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < chars.len() {
        let ch = chars[i];
        let cjk_end = matches!(ch, '。' | '！' | '？' | '；');
        let western_punct = matches!(ch, '.' | '!' | '?');
        if cjk_end || western_punct {
            let mut end = i + 1;
            while end < chars.len() && is_closing_quote_or_bracket(chars[end]) {
                end += 1;
            }
            let is_boundary = cjk_end || end == chars.len() || chars[end].is_whitespace();
            if is_boundary {
                while end < chars.len() && matches!(chars[end], ' ' | '\t') {
                    end += 1;
                }
                let slice: String = chars[start..end].iter().collect();
                if !slice.trim().is_empty() {
                    sentences.push(slice);
                }
                start = end;
                i = end;
                continue;
            }
        }
        i += 1;
    }
    if start < chars.len() {
        let rest: String = chars[start..].iter().collect();
        if !rest.trim().is_empty() {
            sentences.push(rest);
        }
    }
    sentences
}

fn chunk_sentences(text: &str, options: ChunkOptions) -> Vec<String> {
    let normalized = text.replace("\r\n", "\n");
    let paragraphs: Vec<&str> = normalized
        .split("\n\n")
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .collect();
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut current_len = 0usize;

    for paragraph in paragraphs {
        let para_len = paragraph.chars().count();
        if para_len <= options.max_size {
            if current.is_empty() {
                current.push_str(paragraph);
                current_len = para_len;
            } else if current_len + 2 + para_len <= options.max_size {
                current.push_str("\n\n");
                current.push_str(paragraph);
                current_len += 2 + para_len;
            } else {
                chunks.push(std::mem::take(&mut current));
                current.push_str(paragraph);
                current_len = para_len;
            }
        } else {
            if !current.is_empty() {
                chunks.push(std::mem::take(&mut current));
            }
            let sentences = split_paragraph_sentences(paragraph);
            let packed = pack_units_with_sep(&sentences, "", options);
            for part in packed {
                let trimmed = part.trim_end().to_owned();
                if !trimmed.is_empty() {
                    chunks.push(trimmed);
                }
            }
        }
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

const CODE_ITEM_PREFIXES: &[&str] = &[
    "pub async fn ",
    "pub(crate) async fn ",
    "pub(super) async fn ",
    "pub fn ",
    "pub(crate) fn ",
    "pub(super) fn ",
    "async fn ",
    "fn ",
    "impl ",
    "impl<",
    "pub struct ",
    "pub(crate) struct ",
    "struct ",
    "pub enum ",
    "pub(crate) enum ",
    "enum ",
    "pub trait ",
    "pub(crate) trait ",
    "trait ",
    "pub mod ",
    "mod ",
    "export default async function ",
    "export default function ",
    "export async function ",
    "export function ",
    "async function ",
    "function ",
    "export abstract class ",
    "abstract class ",
    "export class ",
    "class ",
    "export interface ",
    "interface ",
    "export type ",
    "async def ",
    "def ",
    "func ",
    "type ",
];

fn is_top_level_code_item(line: &str) -> bool {
    if line.is_empty() || line != line.trim_start() {
        return false;
    }
    CODE_ITEM_PREFIXES
        .iter()
        .any(|prefix| line.starts_with(prefix))
}

fn is_code_preamble(line: &str) -> bool {
    if line.is_empty() || line != line.trim_start() {
        return false;
    }
    line.starts_with("///")
        || line.starts_with("//")
        || line.starts_with("#[")
        || line.starts_with('@')
}

fn chunk_code(text: &str, options: ChunkOptions) -> Vec<String> {
    let normalized = text.replace("\r\n", "\n");
    let raw_lines: Vec<&str> = normalized.lines().collect();
    let mut blocks: Vec<String> = Vec::new();
    let mut current_lines: Vec<&str> = Vec::new();
    let mut preamble_lines: Vec<&str> = Vec::new();

    for line in raw_lines {
        if is_code_preamble(line) {
            preamble_lines.push(line);
            continue;
        }
        if is_top_level_code_item(line) {
            if !current_lines.is_empty() {
                let block = current_lines.join("\n");
                let trimmed = block.trim_end();
                if !trimmed.is_empty() {
                    blocks.push(trimmed.to_owned());
                }
                current_lines.clear();
            }
            current_lines.append(&mut preamble_lines);
            current_lines.push(line);
        } else {
            if !preamble_lines.is_empty() {
                current_lines.append(&mut preamble_lines);
            }
            current_lines.push(line);
        }
    }
    if !preamble_lines.is_empty() {
        current_lines.append(&mut preamble_lines);
    }
    if !current_lines.is_empty() {
        let block = current_lines.join("\n");
        let trimmed = block.trim_end();
        if !trimmed.is_empty() {
            blocks.push(trimmed.to_owned());
        }
    }

    let mut chunks = Vec::new();
    let mut acc = String::new();
    let mut acc_len = 0usize;

    for block in blocks {
        let block_len = block.chars().count();
        if block_len <= options.max_size {
            if acc.is_empty() {
                acc = block;
                acc_len = block_len;
            } else if acc_len + 2 + block_len <= options.max_size {
                acc.push_str("\n\n");
                acc.push_str(&block);
                acc_len += 2 + block_len;
            } else {
                chunks.push(std::mem::take(&mut acc));
                acc = block;
                acc_len = block_len;
            }
        } else {
            if !acc.is_empty() {
                chunks.push(std::mem::take(&mut acc));
            }
            let lines: Vec<String> = block.lines().map(str::to_owned).collect();
            chunks.extend(pack_units_with_sep(&lines, "\n", options));
        }
    }
    if !acc.is_empty() {
        chunks.push(acc);
    }
    chunks
}

fn json_child_path(parent: &str, key: &str) -> Result<String> {
    let is_simple = !key.is_empty()
        && key
            .chars()
            .all(|ch| ch.is_alphanumeric() || ch == '_' || ch == '-');
    if is_simple {
        Ok(format!("{parent}.{key}"))
    } else {
        Ok(format!("{parent}[{}]", serde_json::to_string(key)?))
    }
}

fn collect_json_entries(
    path: &str,
    value: &Value,
    options: ChunkOptions,
    out: &mut Vec<String>,
) -> Result<()> {
    let compact = serde_json::to_string(value)?;
    let formatted = if path == "$" {
        compact
    } else {
        format!("{path}: {compact}")
    };
    if formatted.chars().count() <= options.max_size {
        out.push(formatted);
        return Ok(());
    }
    match value {
        Value::Object(map) if !map.is_empty() => {
            for (key, child) in map {
                let child_path = json_child_path(path, key)?;
                collect_json_entries(&child_path, child, options, out)?;
            }
        }
        Value::Array(items) if !items.is_empty() => {
            for (idx, child) in items.iter().enumerate() {
                let child_path = format!("{path}[{idx}]");
                collect_json_entries(&child_path, child, options, out)?;
            }
        }
        _ => {
            let chars: Vec<char> = formatted.chars().collect();
            out.extend(window_chunks(&chars, options, true));
        }
    }
    Ok(())
}

fn chunk_json_document(content: &str, options: ChunkOptions) -> Result<Vec<String>> {
    let value: Value = serde_json::from_str(content)
        .map_err(|_| Error::Invalid("invalid JSON document".into()))?;
    let mut entries = Vec::new();
    match &value {
        Value::Object(map) if !map.is_empty() => {
            for (key, child) in map {
                let child_path = json_child_path("$", key)?;
                collect_json_entries(&child_path, child, options, &mut entries)?;
            }
        }
        Value::Array(items) if !items.is_empty() => {
            for (idx, child) in items.iter().enumerate() {
                let child_path = format!("$[{idx}]");
                collect_json_entries(&child_path, child, options, &mut entries)?;
            }
        }
        _ => {
            collect_json_entries("$", &value, options, &mut entries)?;
        }
    }
    let no_token_slice = ChunkOptions {
        max_size: options.max_size,
        overlap: 0,
        strategy: options.strategy,
    };
    let chunks = pack_units_with_sep(&entries, "\n", no_token_slice);
    if chunks.is_empty() {
        return Err(Error::Invalid("document content is empty".into()));
    }
    Ok(chunks)
}

/// Produces chunks by strategy; a pure function yielding the same sequence for the same input without splitting UTF-8 characters.
pub fn chunk_document(document: &Document, options: ChunkOptions) -> Result<Vec<String>> {
    if options.max_size == 0 || options.overlap >= options.max_size {
        return Err(Error::Invalid("invalid chunk size or overlap".into()));
    }
    if document.format == DocumentFormat::Json && options.strategy != ChunkStrategy::Character {
        if options.strategy == ChunkStrategy::Markdown {
            return Err(Error::Invalid(
                "Markdown chunking only applies to Markdown documents".into(),
            ));
        }
        return chunk_json_document(&document.content, options);
    }
    let parts = match options.strategy {
        ChunkStrategy::Character | ChunkStrategy::Recursive => {
            let chars: Vec<char> = document_text(document)?.chars().collect();
            window_chunks(
                &chars,
                options,
                options.strategy == ChunkStrategy::Recursive,
            )
        }
        ChunkStrategy::Markdown => {
            if document.format != DocumentFormat::Markdown {
                return Err(Error::Invalid(
                    "Markdown chunking only applies to Markdown documents".into(),
                ));
            }
            let sections = markdown_sections(&document.content)?;
            if sections.is_empty() {
                return Err(Error::Invalid("document content is empty".into()));
            }
            sections
                .iter()
                .flat_map(|section| {
                    let chars: Vec<char> = section.trim_end().chars().collect();
                    window_chunks(&chars, options, true)
                })
                .collect()
        }
        ChunkStrategy::Sentence => {
            let text = document_text(document)?;
            chunk_sentences(&text, options)
        }
        ChunkStrategy::Code => {
            let text = document_text(document)?;
            chunk_code(&text, options)
        }
        ChunkStrategy::Token => {
            let text = document_text(document)?;
            chunk_tokens(&text, options)
        }
    };
    Ok(parts)
}

impl Runtime {
    /// Converts a document and ingests it in explicit vector mode, publishing atomically after all embeddings succeed.
    pub async fn ingest_document<E: Embedder + ?Sized>(
        &self,
        scope: &MemoryScope,
        document: &Document,
        options: ChunkOptions,
        embedder: &E,
    ) -> Result<u64> {
        let parts = chunk_document(document, options)?;
        scope.ensure_writable()?;
        let scope_key = scope.key(self).await?;
        self.ingest_vector_parts(
            scope_key,
            &document.source_id,
            parts,
            &document.metadata,
            embedder,
        )
        .await
    }

    /// Converts a document and ingests it in explicit keyword mode.
    pub async fn ingest_keyword_document(
        &self,
        scope: &MemoryScope,
        document: &Document,
        options: ChunkOptions,
    ) -> Result<u64> {
        let parts = chunk_document(document, options)?;
        scope.ensure_writable()?;
        let scope_key = scope.key(self).await?;
        self.ingest_keyword_parts(scope_key, &document.source_id, parts, &document.metadata)
            .await
    }

    /// Completes all embeddings before publishing in one transaction; failures never replace the old version.
    pub async fn ingest_text<E: Embedder + ?Sized>(
        &self,
        scope: &MemoryScope,
        source_id: &str,
        text: &str,
        chunk_size: usize,
        embedder: &E,
    ) -> Result<u64> {
        self.ingest_text_with_metadata(
            scope,
            source_id,
            text,
            chunk_size,
            &DocumentMetadata::new(),
            embedder,
        )
        .await
    }

    /// Explicit-metadata entry for text ingestion; the legacy entry uses an empty object.
    pub async fn ingest_text_with_metadata<E: Embedder + ?Sized>(
        &self,
        scope: &MemoryScope,
        source_id: &str,
        text: &str,
        chunk_size: usize,
        metadata: &DocumentMetadata,
        embedder: &E,
    ) -> Result<u64> {
        scope.ensure_writable()?;
        let scope_key = scope.key(self).await?;
        if source_id.is_empty() || embedder.model_id().is_empty() {
            return Err(Error::Invalid("source and model ID cannot be empty".into()));
        }
        let parts = chunk_text(text, chunk_size)?;
        self.ingest_vector_parts(scope_key, source_id, parts, metadata, embedder)
            .await
    }

    async fn ingest_vector_parts<E: Embedder + ?Sized>(
        &self,
        (kind, id): (&'static str, &str),
        source_id: &str,
        parts: Vec<String>,
        metadata: &DocumentMetadata,
        embedder: &E,
    ) -> Result<u64> {
        if source_id.is_empty() || embedder.model_id().is_empty() || parts.is_empty() {
            return Err(Error::Invalid(
                "source, content, and model ID cannot be empty".into(),
            ));
        }
        let metadata = metadata_json(metadata)?;
        let vectors = embedder.embed_batch(&parts).await?;
        if vectors.len() != parts.len() {
            return Err(Error::Internal("embedding batch count mismatch".into()));
        }
        let mut expected_dim = None;
        for vector in &vectors {
            validate_vector(vector)?;
            if let Some(dim) = expected_dim {
                if vector.len() != dim {
                    return Err(Error::Invalid("embedding dimensions do not match".into()));
                }
            } else {
                expected_dim = Some(vector.len());
            }
        }
        let mut tx = self.write_tx().await?;
        let old: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(version), 0) FROM retrieval_documents WHERE scope_kind=? AND scope_id=? AND source_id=?")
            .bind(kind).bind(id).bind(source_id).fetch_one(tx.db()).await?;
        let version = old
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("document version overflow".into()))?;
        sqlx::query("INSERT INTO retrieval_documents (scope_kind,scope_id,source_id,version,model,dimensions,deleted,mode,metadata) VALUES (?,?,?,?,?,?,0,'vector',?)")
            .bind(kind).bind(id).bind(source_id).bind(version).bind(embedder.model_id()).bind(vectors[0].len() as i64).bind(&metadata).execute(tx.db()).await?;
        for (index, (part, vector)) in parts.iter().zip(vectors.iter()).enumerate() {
            let inserted = sqlx::query("INSERT INTO retrieval_chunks VALUES (?,?,?,?,?,?,?)")
                .bind(kind)
                .bind(id)
                .bind(source_id)
                .bind(version)
                .bind(index as i64)
                .bind(part)
                .bind(encode_vector(vector)?)
                .execute(tx.db())
                .await?;
            sqlx::query("INSERT INTO retrieval_fts(rowid,text) VALUES (?,?)")
                .bind(inserted.last_insert_rowid())
                .bind(part)
                .execute(tx.db())
                .await?;
        }
        tx.commit().await?;
        Ok(version as u64)
    }

    /// Explicit keyword document that needs no embedding.
    pub async fn ingest_keyword_text(
        &self,
        scope: &MemoryScope,
        source_id: &str,
        text: &str,
        chunk_size: usize,
    ) -> Result<u64> {
        self.ingest_keyword_text_with_metadata(
            scope,
            source_id,
            text,
            chunk_size,
            &DocumentMetadata::new(),
        )
        .await
    }

    /// Explicit-metadata entry for keyword ingestion; metadata and chunks publish in the same transaction.
    pub async fn ingest_keyword_text_with_metadata(
        &self,
        scope: &MemoryScope,
        source_id: &str,
        text: &str,
        chunk_size: usize,
        metadata: &DocumentMetadata,
    ) -> Result<u64> {
        scope.ensure_writable()?;
        let scope_key = scope.key(self).await?;
        if source_id.is_empty() {
            return Err(Error::Invalid("source ID cannot be empty".into()));
        }
        let parts = chunk_text(text, chunk_size)?;
        self.ingest_keyword_parts(scope_key, source_id, parts, metadata)
            .await
    }

    async fn ingest_keyword_parts(
        &self,
        (kind, id): (&'static str, &str),
        source_id: &str,
        parts: Vec<String>,
        metadata: &DocumentMetadata,
    ) -> Result<u64> {
        if source_id.is_empty() || parts.is_empty() {
            return Err(Error::Invalid("source and content cannot be empty".into()));
        }
        let metadata = metadata_json(metadata)?;
        let mut tx = self.write_tx().await?;
        let old: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(version),0) FROM retrieval_documents WHERE scope_kind=? AND scope_id=? AND source_id=?")
            .bind(kind).bind(id).bind(source_id).fetch_one(tx.db()).await?;
        let version = old
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("document version overflow".into()))?;
        sqlx::query("INSERT INTO retrieval_documents (scope_kind,scope_id,source_id,version,model,dimensions,deleted,mode,metadata) VALUES (?,?,?,?,NULL,NULL,0,'keyword',?)")
            .bind(kind).bind(id).bind(source_id).bind(version).bind(&metadata).execute(tx.db()).await?;
        for (index, part) in parts.iter().enumerate() {
            let inserted = sqlx::query("INSERT INTO retrieval_chunks (scope_kind,scope_id,source_id,version,chunk_index,text,embedding) VALUES (?,?,?,?,?,?,NULL)")
                .bind(kind).bind(id).bind(source_id).bind(version).bind(index as i64).bind(part).execute(tx.db()).await?;
            sqlx::query("INSERT INTO retrieval_fts(rowid,text) VALUES (?,?)")
                .bind(inserted.last_insert_rowid())
                .bind(part)
                .execute(tx.db())
                .await?;
        }
        tx.commit().await?;
        Ok(version as u64)
    }

    /// Long queries use FTS5 trigram; queries under three characters use literal substring matching.
    pub async fn search_keywords(
        &self,
        scope: &MemoryScope,
        query: &str,
        limit: usize,
    ) -> Result<Vec<RetrievalHit>> {
        self.search_keywords_filtered(scope, query, limit, &DocumentMetadata::new())
            .await
    }

    /// Exact filters apply before the result count is truncated; an empty object means no filtering.
    pub async fn search_keywords_filtered(
        &self,
        scope: &MemoryScope,
        query: &str,
        limit: usize,
        filters: &DocumentMetadata,
    ) -> Result<Vec<RetrievalHit>> {
        metadata_json(filters)?;
        let (kind, id) = scope.key(self).await?;
        if query.is_empty() {
            return Err(Error::Invalid("query cannot be empty".into()));
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let sql_limit = if filters.is_empty() {
            i64::try_from(limit).map_err(|_| Error::Invalid("invalid query limit".into()))?
        } else {
            // Fetch candidates by scope and keyword first, then compare JSON values; candidates must not be truncated before filtering.
            -1
        };
        let short = query.chars().count() < 3;
        let sql = if short {
            "SELECT c.source_id,c.version,c.chunk_index,c.text,0.0,d.metadata FROM retrieval_chunks c JOIN retrieval_documents d ON c.scope_kind=d.scope_kind AND c.scope_id=d.scope_id AND c.source_id=d.source_id AND c.version=d.version WHERE c.scope_kind=? AND c.scope_id=? AND d.mode='keyword' AND d.deleted=0 AND c.version=(SELECT MAX(d2.version) FROM retrieval_documents d2 WHERE d2.scope_kind=c.scope_kind AND d2.scope_id=c.scope_id AND d2.source_id=c.source_id) AND instr(c.text,?)>0 ORDER BY c.source_id,c.chunk_index LIMIT ?"
        } else {
            "SELECT c.source_id,c.version,c.chunk_index,c.text,bm25(retrieval_fts),d.metadata FROM retrieval_fts JOIN retrieval_chunks c ON c.rowid=retrieval_fts.rowid JOIN retrieval_documents d ON c.scope_kind=d.scope_kind AND c.scope_id=d.scope_id AND c.source_id=d.source_id AND c.version=d.version WHERE c.scope_kind=? AND c.scope_id=? AND d.mode='keyword' AND d.deleted=0 AND c.version=(SELECT MAX(d2.version) FROM retrieval_documents d2 WHERE d2.scope_kind=c.scope_kind AND d2.scope_id=c.scope_id AND d2.source_id=c.source_id) AND retrieval_fts MATCH ? ORDER BY bm25(retrieval_fts),c.source_id,c.chunk_index LIMIT ?"
        };
        let literal = if short {
            query.to_owned()
        } else {
            format!("\"{}\"", query.replace('"', "\"\""))
        };
        let rows = sqlx::query(sql)
            .bind(kind)
            .bind(id)
            .bind(literal)
            .bind(sql_limit)
            .fetch_all(&self.inner.pool)
            .await?;
        let hits = rows
            .into_iter()
            .map(|row| {
                Ok(RetrievalHit {
                    source_id: row.get(0),
                    version: row.get::<i64, _>(1) as u64,
                    chunk_index: row.get::<i64, _>(2) as usize,
                    text: row.get(3),
                    score: row.get(4),
                    score_kind: if short {
                        "keyword_substring"
                    } else {
                        "fts5_bm25"
                    }
                    .into(),
                    metadata: serde_json::from_str(row.get(5))?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(hits
            .into_iter()
            .filter(|hit| matches_metadata(&hit.metadata, filters))
            .take(limit)
            .collect())
    }

    pub async fn list_documents(&self, scope: &MemoryScope) -> Result<Vec<DocumentSummary>> {
        let (kind, id) = scope.key(self).await?;
        let rows = sqlx::query("SELECT d.source_id,d.version,d.model,d.dimensions,COUNT(c.chunk_index),d.mode,d.metadata FROM retrieval_documents d LEFT JOIN retrieval_chunks c ON c.scope_kind=d.scope_kind AND c.scope_id=d.scope_id AND c.source_id=d.source_id AND c.version=d.version WHERE d.scope_kind=? AND d.scope_id=? AND d.deleted=0 AND d.version=(SELECT MAX(d2.version) FROM retrieval_documents d2 WHERE d2.scope_kind=d.scope_kind AND d2.scope_id=d.scope_id AND d2.source_id=d.source_id) GROUP BY d.source_id,d.version,d.model,d.dimensions,d.mode,d.metadata ORDER BY d.source_id")
            .bind(kind).bind(id).fetch_all(&self.inner.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok(DocumentSummary {
                    source_id: row.get(0),
                    version: row.get::<i64, _>(1) as u64,
                    model_id: row.get(2),
                    dimensions: row.get::<Option<i64>, _>(3).map(|v| v as usize),
                    mode: row.get(5),
                    chunk_count: row.get::<i64, _>(4) as usize,
                    metadata: serde_json::from_str(row.get(6))?,
                })
            })
            .collect::<Result<Vec<_>>>()
    }

    pub async fn delete_document(&self, scope: &MemoryScope, source_id: &str) -> Result<bool> {
        scope.ensure_writable()?;
        let mut tx = self.write_tx().await?;
        let (kind, id) = scope.key(self).await?;
        let latest = sqlx::query("SELECT version, deleted FROM retrieval_documents WHERE scope_kind=? AND scope_id=? AND source_id=? ORDER BY version DESC LIMIT 1")
            .bind(kind).bind(id).bind(source_id).fetch_optional(tx.db()).await?;
        let Some(latest) = latest else {
            return Ok(false);
        };
        if latest.get::<i64, _>(1) != 0 {
            return Ok(false);
        }
        let version = latest
            .get::<i64, _>(0)
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("document version overflow".into()))?;
        sqlx::query("INSERT INTO retrieval_documents (scope_kind,scope_id,source_id,version,model,dimensions,deleted) VALUES (?,?,?,?,?,0,1)")
            .bind(kind).bind(id).bind(source_id).bind(version).bind("").execute(tx.db()).await?;
        tx.commit().await?;
        Ok(true)
    }

    pub async fn search<E: Embedder + ?Sized>(
        &self,
        scope: &MemoryScope,
        query: &str,
        limit: usize,
        embedder: &E,
    ) -> Result<Vec<RetrievalHit>> {
        self.search_version(scope, query, limit, embedder, None)
            .await
    }

    pub async fn search_filtered<E: Embedder + ?Sized>(
        &self,
        scope: &MemoryScope,
        query: &str,
        limit: usize,
        embedder: &E,
        filters: &DocumentMetadata,
    ) -> Result<Vec<RetrievalHit>> {
        self.search_version_filtered(scope, query, limit, embedder, None, filters)
            .await
    }

    /// A given source and version queries a pinned corpus; None queries the latest version of each source.
    pub async fn search_version<E: Embedder + ?Sized>(
        &self,
        scope: &MemoryScope,
        query: &str,
        limit: usize,
        embedder: &E,
        version: Option<(&str, u64)>,
    ) -> Result<Vec<RetrievalHit>> {
        self.search_version_filtered(
            scope,
            query,
            limit,
            embedder,
            version,
            &DocumentMetadata::new(),
        )
        .await
    }

    /// A pinned immutable version uses that version's metadata; when the latest version does not match, older versions are not used.
    pub async fn search_version_filtered<E: Embedder + ?Sized>(
        &self,
        scope: &MemoryScope,
        query: &str,
        limit: usize,
        embedder: &E,
        version: Option<(&str, u64)>,
        filters: &DocumentMetadata,
    ) -> Result<Vec<RetrievalHit>> {
        metadata_json(filters)?;
        let (kind, id) = scope.key(self).await?;
        if query.is_empty() || embedder.model_id().is_empty() {
            return Err(Error::Invalid("query and model ID cannot be empty".into()));
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let vector = embedder.embed(query).await?;
        validate_vector(&vector)?;
        let query_norm = vector.iter().map(|x| x * x).sum::<f64>().sqrt();
        if !query_norm.is_finite() || query_norm == 0.0 {
            return Err(Error::Invalid("invalid embedding value range".into()));
        }
        let requested_version = version
            .map(|(_, v)| {
                i64::try_from(v).map_err(|_| Error::Invalid("invalid version number".into()))
            })
            .transpose()?;
        const CANDIDATES: &str = "FROM retrieval_chunks c JOIN retrieval_documents d ON c.scope_kind=d.scope_kind AND c.scope_id=d.scope_id AND c.source_id=d.source_id AND c.version=d.version WHERE c.scope_kind=? AND c.scope_id=? AND d.mode='vector' AND ((? IS NULL AND c.version=(SELECT MAX(d2.version) FROM retrieval_documents d2 WHERE d2.scope_kind=c.scope_kind AND d2.scope_id=c.scope_id AND d2.source_id=c.source_id)) OR (c.source_id=? AND c.version=?))";
        let mismatch: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT 1 {CANDIDATES} AND (d.model!=? OR d.dimensions!=?) LIMIT 1"
        )))
        .bind(kind)
        .bind(id)
        .bind(version.map(|v| v.0))
        .bind(version.map(|v| v.0))
        .bind(requested_version)
        .bind(embedder.model_id())
        .bind(vector.len() as i64)
        .fetch_optional(&self.inner.pool)
        .await?;
        if mismatch.is_some() {
            return Err(Error::Conflict(
                "index embedding model or dimension mismatch".into(),
            ));
        }
        // Cosine similarity is computed inside SQLite by the vector extension, so embeddings never
        // leave the database and only as many rows are read as it takes to fill `limit`.
        let query_vector = encode_vector(&vector)?;
        let sql = format!(
            "SELECT c.source_id,c.version,c.chunk_index,c.text,d.metadata,1.0-vec_distance_cosine(c.embedding,?) AS score {CANDIDATES} ORDER BY score DESC,c.source_id,c.chunk_index"
        );
        let mut rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(&query_vector)
            .bind(kind)
            .bind(id)
            .bind(version.map(|v| v.0))
            .bind(version.map(|v| v.0))
            .bind(requested_version)
            .fetch(&self.inner.pool);
        let mut metadata_cache: HashMap<(String, i64), Option<DocumentMetadata>> = HashMap::new();
        let mut hits = Vec::with_capacity(limit.min(256));
        while let Some(row) = rows.try_next().await? {
            let source_id: String = row.get(0);
            let row_version: i64 = row.get(1);
            let Some(metadata) = resolve_cached_metadata(
                &mut metadata_cache,
                &source_id,
                row_version,
                row.get(4),
                filters,
            )?
            else {
                continue;
            };
            let score: f64 = row.get(5);
            if !score.is_finite() {
                return Err(Error::Invalid("invalid embedding value range".into()));
            }
            hits.push(RetrievalHit {
                source_id,
                version: row_version as u64,
                chunk_index: row.get::<i64, _>(2) as usize,
                text: row.get(3),
                score,
                score_kind: "cosine".into(),
                metadata,
            });
            if hits.len() == limit {
                break;
            }
        }
        Ok(hits)
    }

    /// Executes hybrid retrieval fusing vector similarity with FTS5/substring keyword scoring.
    pub async fn search_hybrid(
        &self,
        embedder: &dyn Embedder,
        query: &HybridSearchQuery,
    ) -> Result<Vec<RetrievalHit>> {
        metadata_json(&query.filter)?;
        query.fusion.validate()?;
        if let Some(versions) = &query.source_versions {
            for (src, &ver) in versions {
                if src.is_empty() || ver <= 0 {
                    return Err(Error::Invalid("invalid source version filter".into()));
                }
            }
        }
        let (kind, id) = query.scope.key(self).await?;
        if query.query.trim().is_empty() || embedder.model_id().trim().is_empty() {
            return Err(Error::Invalid("query and model ID cannot be empty".into()));
        }
        if query.top_k == 0 {
            return Ok(Vec::new());
        }
        if query
            .source_versions
            .as_ref()
            .is_some_and(BTreeMap::is_empty)
        {
            return Ok(Vec::new());
        }

        let query_vec = embedder.embed(&query.query).await?;
        validate_vector(&query_vec)?;
        let query_norm = query_vec.iter().map(|x| x * x).sum::<f64>().sqrt();
        if !query_norm.is_finite() || query_norm == 0.0 {
            return Err(Error::Invalid("invalid embedding value range".into()));
        }

        let mut metadata_cache: HashMap<(String, i64), Option<DocumentMetadata>> = HashMap::new();
        type ChunkKey = (String, u64, usize);
        let mut chunk_payloads: HashMap<ChunkKey, (String, DocumentMetadata)> = HashMap::new();

        // 1. Vector branch over latest (or pinned) non-deleted vector chunks.
        let mismatch: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM retrieval_chunks c JOIN retrieval_documents d \
               ON c.scope_kind=d.scope_kind AND c.scope_id=d.scope_id \
              AND c.source_id=d.source_id AND c.version=d.version \
             WHERE c.scope_kind=? AND c.scope_id=? AND d.mode='vector' AND d.deleted=0 \
               AND (d.model!=? OR d.dimensions!=?) LIMIT 1",
        )
        .bind(kind)
        .bind(id)
        .bind(embedder.model_id())
        .bind(query_vec.len() as i64)
        .fetch_optional(&self.inner.pool)
        .await?;
        if mismatch.is_some() {
            return Err(Error::Conflict(
                "index embedding model or dimension mismatch".into(),
            ));
        }
        // Similarity is computed by the vector extension; embeddings are not read into memory.
        let query_vector = encode_vector(&query_vec)?;
        let vec_rows = if query.source_versions.is_some() {
            sqlx::query(
                "SELECT c.source_id,c.version,c.chunk_index,c.text,1.0-vec_distance_cosine(c.embedding,?),d.model,d.dimensions,d.metadata \
                 FROM retrieval_chunks c \
                 JOIN retrieval_documents d \
                   ON c.scope_kind=d.scope_kind AND c.scope_id=d.scope_id \
                  AND c.source_id=d.source_id AND c.version=d.version \
                 WHERE c.scope_kind=? AND c.scope_id=? AND d.mode='vector' AND d.deleted=0",
            )
            .bind(&query_vector)
            .bind(kind)
            .bind(id)
            .fetch_all(&self.inner.pool)
            .await?
        } else {
            sqlx::query(
                "SELECT c.source_id,c.version,c.chunk_index,c.text,1.0-vec_distance_cosine(c.embedding,?),d.model,d.dimensions,d.metadata \
                 FROM retrieval_chunks c \
                 JOIN retrieval_documents d \
                   ON c.scope_kind=d.scope_kind AND c.scope_id=d.scope_id \
                  AND c.source_id=d.source_id AND c.version=d.version \
                 WHERE c.scope_kind=? AND c.scope_id=? AND d.mode='vector' AND d.deleted=0 \
                   AND c.version=(SELECT MAX(d2.version) FROM retrieval_documents d2 \
                                  WHERE d2.scope_kind=c.scope_kind AND d2.scope_id=c.scope_id \
                                    AND d2.source_id=c.source_id)",
            )
            .bind(&query_vector)
            .bind(kind)
            .bind(id)
            .fetch_all(&self.inner.pool)
            .await?
        };

        let mut vec_candidates: Vec<(ChunkKey, f64)> = Vec::with_capacity(vec_rows.len());
        for row in vec_rows {
            let source_id: String = row.get(0);
            let row_version: i64 = row.get(1);
            if let Some(versions) = &query.source_versions
                && versions.get(&source_id) != Some(&row_version)
            {
                continue;
            }
            let Some(metadata) = resolve_cached_metadata(
                &mut metadata_cache,
                &source_id,
                row_version,
                row.get(7),
                &query.filter,
            )?
            else {
                continue;
            };
            let model: String = row.get(5);
            let dimensions: i64 = row.get(6);
            if model != embedder.model_id() || dimensions != query_vec.len() as i64 {
                return Err(Error::Conflict(
                    "index embedding model or dimension mismatch".into(),
                ));
            }
            let score: f64 = row.get(4);
            if !score.is_finite() {
                return Err(Error::Invalid("invalid embedding value range".into()));
            }
            let chunk_index = row.get::<i64, _>(2) as usize;
            let text: String = row.get(3);
            let key = (source_id, row_version as u64, chunk_index);
            chunk_payloads.insert(key.clone(), (text, metadata));
            vec_candidates.push((key, score));
        }
        vec_candidates.sort_by(|(ka, sa), (kb, sb)| sb.total_cmp(sa).then_with(|| ka.cmp(kb)));

        // 2. Keyword FTS5 + short-term fallback branch across both 'keyword' and 'vector' modes.
        let (fts_terms, short_terms) = extract_keyword_terms(&query.query);
        let mut kw_scores: HashMap<ChunkKey, f64> = HashMap::new();

        if !fts_terms.is_empty() {
            let match_expr = fts_terms
                .iter()
                .map(|term| format!("\"{}\"", term.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(" OR ");
            let fts_rows = if query.source_versions.is_some() {
                sqlx::query(
                    "SELECT c.source_id,c.version,c.chunk_index,c.text,-bm25(retrieval_fts),d.metadata \
                     FROM retrieval_fts \
                     JOIN retrieval_chunks c ON c.rowid=retrieval_fts.rowid \
                     JOIN retrieval_documents d \
                       ON c.scope_kind=d.scope_kind AND c.scope_id=d.scope_id \
                      AND c.source_id=d.source_id AND c.version=d.version \
                     WHERE c.scope_kind=? AND c.scope_id=? AND d.deleted=0 \
                       AND retrieval_fts MATCH ?",
                )
                .bind(kind)
                .bind(id)
                .bind(&match_expr)
                .fetch_all(&self.inner.pool)
                .await?
            } else {
                sqlx::query(
                    "SELECT c.source_id,c.version,c.chunk_index,c.text,-bm25(retrieval_fts),d.metadata \
                     FROM retrieval_fts \
                     JOIN retrieval_chunks c ON c.rowid=retrieval_fts.rowid \
                     JOIN retrieval_documents d \
                       ON c.scope_kind=d.scope_kind AND c.scope_id=d.scope_id \
                      AND c.source_id=d.source_id AND c.version=d.version \
                     WHERE c.scope_kind=? AND c.scope_id=? AND d.deleted=0 \
                       AND c.version=(SELECT MAX(d2.version) FROM retrieval_documents d2 \
                                      WHERE d2.scope_kind=c.scope_kind AND d2.scope_id=c.scope_id \
                                        AND d2.source_id=c.source_id) \
                       AND retrieval_fts MATCH ?",
                )
                .bind(kind)
                .bind(id)
                .bind(&match_expr)
                .fetch_all(&self.inner.pool)
                .await?
            };
            for row in fts_rows {
                let source_id: String = row.get(0);
                let row_version: i64 = row.get(1);
                if let Some(versions) = &query.source_versions
                    && versions.get(&source_id) != Some(&row_version)
                {
                    continue;
                }
                let Some(metadata) = resolve_cached_metadata(
                    &mut metadata_cache,
                    &source_id,
                    row_version,
                    row.get(5),
                    &query.filter,
                )?
                else {
                    continue;
                };
                let chunk_index = row.get::<i64, _>(2) as usize;
                let text: String = row.get(3);
                let raw_bm25: f64 = row.get(4);
                let positive_bm25 = if raw_bm25.is_finite() {
                    raw_bm25.max(1e-9)
                } else {
                    1e-9
                };
                let key = (source_id, row_version as u64, chunk_index);
                chunk_payloads
                    .entry(key.clone())
                    .or_insert((text, metadata));
                *kw_scores.entry(key).or_insert(0.0) += positive_bm25;
            }
        }

        if !short_terms.is_empty() {
            let mut predicates = Vec::with_capacity(short_terms.len() * 2);
            let mut bind_terms = Vec::with_capacity(short_terms.len() * 2);
            for term in &short_terms {
                predicates.push("instr(lower(c.text), ?)>0");
                bind_terms.push(term.clone());
                let upper = term.to_uppercase();
                if upper != *term && !term.is_ascii() {
                    predicates.push("instr(c.text, ?)>0");
                    bind_terms.push(upper);
                }
            }
            let match_clause = predicates.join(" OR ");
            let sql = if query.source_versions.is_some() {
                format!(
                    "SELECT c.source_id,c.version,c.chunk_index,c.text,d.metadata \
                     FROM retrieval_chunks c \
                     JOIN retrieval_documents d \
                       ON c.scope_kind=d.scope_kind AND c.scope_id=d.scope_id \
                      AND c.source_id=d.source_id AND c.version=d.version \
                     WHERE c.scope_kind=? AND c.scope_id=? AND d.deleted=0 \
                       AND ({match_clause})"
                )
            } else {
                format!(
                    "SELECT c.source_id,c.version,c.chunk_index,c.text,d.metadata \
                     FROM retrieval_chunks c \
                     JOIN retrieval_documents d \
                       ON c.scope_kind=d.scope_kind AND c.scope_id=d.scope_id \
                      AND c.source_id=d.source_id AND c.version=d.version \
                     WHERE c.scope_kind=? AND c.scope_id=? AND d.deleted=0 \
                       AND c.version=(SELECT MAX(d2.version) FROM retrieval_documents d2 \
                                      WHERE d2.scope_kind=c.scope_kind AND d2.scope_id=c.scope_id \
                                        AND d2.source_id=c.source_id) \
                       AND ({match_clause})"
                )
            };
            let mut q = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(kind).bind(id);
            for term in &bind_terms {
                q = q.bind(term);
            }
            let short_rows = q.fetch_all(&self.inner.pool).await?;
            for row in short_rows {
                let source_id: String = row.get(0);
                let row_version: i64 = row.get(1);
                if let Some(versions) = &query.source_versions
                    && versions.get(&source_id) != Some(&row_version)
                {
                    continue;
                }
                let Some(metadata) = resolve_cached_metadata(
                    &mut metadata_cache,
                    &source_id,
                    row_version,
                    row.get(4),
                    &query.filter,
                )?
                else {
                    continue;
                };
                let chunk_index = row.get::<i64, _>(2) as usize;
                let text: String = row.get(3);
                let s_score = short_term_score(&text, &short_terms);
                if s_score <= 0.0 {
                    continue;
                }
                let key = (source_id, row_version as u64, chunk_index);
                chunk_payloads
                    .entry(key.clone())
                    .or_insert((text, metadata));
                *kw_scores.entry(key).or_insert(0.0) += s_score;
            }
        }

        let mut kw_candidates: Vec<(ChunkKey, f64)> = kw_scores.into_iter().collect();
        kw_candidates.sort_by(|(ka, sa), (kb, sb)| sb.total_cmp(sa).then_with(|| ka.cmp(kb)));

        // 3. Fuse vector and keyword rankings by (source_id, version, chunk_index).
        let vec_map: HashMap<&ChunkKey, (usize, f64)> = vec_candidates
            .iter()
            .enumerate()
            .map(|(idx, (k, s))| (k, (idx + 1, *s)))
            .collect();
        let kw_map: HashMap<&ChunkKey, (usize, f64)> = kw_candidates
            .iter()
            .enumerate()
            .map(|(idx, (k, s))| (k, (idx + 1, *s)))
            .collect();
        let max_kw = kw_candidates.first().map_or(0.0, |(_, s)| *s);

        let mut hits = match query.fusion {
            HybridFusion::Rrf { k } => {
                let mut fused = Vec::with_capacity(chunk_payloads.len());
                for (key, (text, metadata)) in &chunk_payloads {
                    let vec_rrf = vec_map
                        .get(key)
                        .map_or(0.0, |(rank, _)| 1.0 / (f64::from(k) + *rank as f64));
                    let kw_rrf = kw_map
                        .get(key)
                        .map_or(0.0, |(rank, _)| 1.0 / (f64::from(k) + *rank as f64));
                    let score = vec_rrf + kw_rrf;
                    if score <= 0.0 {
                        continue;
                    }
                    fused.push(RetrievalHit {
                        source_id: key.0.clone(),
                        version: key.1,
                        chunk_index: key.2,
                        text: text.clone(),
                        score,
                        score_kind: "hybrid_rrf".into(),
                        metadata: metadata.clone(),
                    });
                }
                fused
            }
            HybridFusion::Weighted {
                vector_weight,
                keyword_weight,
            } => {
                let mut fused = Vec::with_capacity(chunk_payloads.len());
                for (key, (text, metadata)) in &chunk_payloads {
                    let vec_norm = vec_map
                        .get(key)
                        .map_or(0.0, |(_, raw_cos)| raw_cos.clamp(0.0, 1.0));
                    let kw_norm = kw_map.get(key).map_or(0.0, |(_, raw_kw)| {
                        if max_kw > 0.0 {
                            (raw_kw / max_kw).clamp(0.0, 1.0)
                        } else {
                            1.0
                        }
                    });
                    let score = vector_weight * vec_norm + keyword_weight * kw_norm;
                    fused.push(RetrievalHit {
                        source_id: key.0.clone(),
                        version: key.1,
                        chunk_index: key.2,
                        text: text.clone(),
                        score,
                        score_kind: "hybrid_weighted".into(),
                        metadata: metadata.clone(),
                    });
                }
                fused
            }
        };

        hits.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.source_id.cmp(&b.source_id))
                .then_with(|| a.version.cmp(&b.version))
                .then_with(|| a.chunk_index.cmp(&b.chunk_index))
        });
        hits.truncate(query.top_k);
        Ok(hits)
    }

    /// Executes hybrid retrieval over `candidate_pool` candidates followed by second-stage reranking.
    pub async fn search_hybrid_reranked(
        &self,
        embedder: &dyn Embedder,
        reranker: &dyn Reranker,
        query: &HybridSearchQuery,
        candidate_pool: usize,
    ) -> Result<Vec<RetrievalHit>> {
        if reranker.id().trim().is_empty() {
            return Err(Error::Invalid("reranker ID cannot be empty".into()));
        }
        if query.top_k > 0 && candidate_pool == 0 {
            return Err(Error::Invalid(
                "rerank candidate_pool must be greater than zero".into(),
            ));
        }
        let pool_top_k = if query.top_k == 0 {
            0
        } else {
            candidate_pool.max(query.top_k)
        };
        let mut pool_query = query.clone();
        pool_query.top_k = pool_top_k;
        let candidates = self.search_hybrid(embedder, &pool_query).await?;
        if candidates.is_empty() || query.top_k == 0 {
            return Ok(Vec::new());
        }
        let mut reranked = reranker
            .rerank(&query.query, candidates, query.top_k)
            .await?;
        reranked.truncate(query.top_k);
        Ok(reranked)
    }
}

fn resolve_cached_metadata(
    cache: &mut HashMap<(String, i64), Option<DocumentMetadata>>,
    source_id: &str,
    version: i64,
    raw_metadata: &str,
    filters: &DocumentMetadata,
) -> Result<Option<DocumentMetadata>> {
    let key = (source_id.to_owned(), version);
    if let Some(cached) = cache.get(&key) {
        return Ok(cached.clone());
    }
    let parsed: DocumentMetadata = serde_json::from_str(raw_metadata)?;
    let matched = matches_metadata(&parsed, filters).then_some(parsed);
    cache.insert(key, matched.clone());
    Ok(matched)
}

const QUERY_TRIM_PUNCT: &[char] = &[
    '"', '\'', '(', ')', '[', ']', '{', '}', ',', '.', ';', '!', '?', '。', '！', '？', '，', '；',
    '：', '“', '”', '‘', '’', '（', '）', '【', '】',
];

fn extract_keyword_terms(query: &str) -> (Vec<String>, Vec<String>) {
    let mut fts_terms = Vec::new();
    let mut short_terms = Vec::new();
    let mut seen = HashSet::new();

    for raw in query.split_whitespace() {
        let cleaned = raw.trim_matches(QUERY_TRIM_PUNCT);
        if cleaned.is_empty() {
            continue;
        }
        let lower = cleaned.to_lowercase();
        if seen.insert(lower.clone()) {
            if lower.chars().count() >= 3 {
                fts_terms.push(lower);
            } else {
                short_terms.push(lower);
            }
        }
        if fts_terms.len() + short_terms.len() >= 32 {
            break;
        }
    }

    if fts_terms.is_empty() && short_terms.is_empty() {
        let fallback = query.trim().to_lowercase();
        if !fallback.is_empty() {
            if fallback.chars().count() >= 3 {
                fts_terms.push(fallback);
            } else {
                short_terms.push(fallback);
            }
        }
    }

    (fts_terms, short_terms)
}

fn short_term_score(text: &str, short_terms: &[String]) -> f64 {
    let lower = text.to_lowercase();
    let mut score = 0.0;
    for term in short_terms {
        if term.is_empty() {
            continue;
        }
        let count = lower.matches(term.as_str()).count();
        if count > 0 {
            let tf = count as f64;
            score += 1.0 + (tf / (tf + 1.2));
        }
    }
    score
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_chunks_respect_the_budget_overlap_and_character_boundaries() {
        let text: String = (0..300)
            .map(|i| format!("sentence {i} about retrieval; 检索第{i}句。 "))
            .collect();
        let document = Document {
            source_id: "doc".into(),
            format: DocumentFormat::Text,
            content: text.clone(),
            metadata: Default::default(),
        };
        let options = ChunkOptions {
            max_size: 64,
            overlap: 16,
            strategy: ChunkStrategy::Token,
        };
        let chunks = chunk_document(&document, options).unwrap();
        assert!(chunks.len() > 10);
        for chunk in &chunks {
            // Snapping to a character boundary can add the rest of one character.
            assert!(crate::context::count_tokens(chunk) <= 66, "{chunk}");
        }
        // Neighbors share text, and nothing is lost between them.
        for pair in chunks.windows(2) {
            let tail: String = pair[0]
                .chars()
                .rev()
                .take(8)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
            assert!(
                pair[1].contains(tail.trim()),
                "{:?} / {:?}",
                pair[0],
                pair[1]
            );
        }
        assert!(chunks[0].starts_with("sentence 0"));
        assert!(chunks.last().unwrap().contains("299"));
        // Every chunk is valid text taken from the document.
        assert!(chunks.iter().all(|chunk| text.contains(chunk.as_str())));
        let invalid = ChunkOptions {
            max_size: 8,
            overlap: 8,
            strategy: ChunkStrategy::Token,
        };
        assert!(chunk_document(&document, invalid).is_err());
    }
    use crate::Registry;

    #[test]
    fn public_chunking_preserves_unicode_and_rejects_invalid_input() {
        assert_eq!(chunk_text("中🙂ab字", 2).unwrap(), vec!["中🙂", "ab", "字"]);
        assert!(chunk_text("", 2).is_err());
        assert!(chunk_text("text", 0).is_err());
    }

    #[test]
    fn chunk_options_read_old_fields_and_write_new_fields() {
        let options: ChunkOptions = serde_json::from_value(serde_json::json!({
            "max_chars": 3, "overlap_chars": 1, "strategy": "character"
        }))
        .unwrap();
        assert_eq!(options.max_size, 3);
        assert_eq!(options.overlap, 1);
        assert_eq!(
            serde_json::to_value(options).unwrap(),
            serde_json::json!({"max_size": 3, "overlap": 1, "strategy": "character"})
        );
        let document = Document {
            source_id: "unicode".into(),
            metadata: Default::default(),
            format: DocumentFormat::Text,
            content: "中🙂ab字".into(),
        };
        assert_eq!(
            chunk_document(&document, options).unwrap(),
            vec!["中🙂a", "ab字"]
        );
    }

    #[test]
    fn chunk_options_reject_duplicate_aliases_and_unsupported_options() {
        for (new, old) in [("max_size", "max_chars"), ("overlap", "overlap_chars")] {
            for value in [serde_json::json!(1), serde_json::Value::Null] {
                let mut request = serde_json::json!({
                    "max_size": 3, "overlap": 1, "strategy": "character"
                });
                request[old] = value.clone();
                assert!(serde_json::from_value::<ChunkOptions>(request.clone()).is_err());
                request[new] = value;
                request[old] = serde_json::json!(1);
                assert!(serde_json::from_value::<ChunkOptions>(request).is_err());
            }
        }
        assert!(
            serde_json::from_value::<ChunkOptions>(serde_json::json!({
                "max_size": 3, "overlap": 1, "strategy": "recursive", "separators": [" "]
            }))
            .is_err()
        );
    }

    #[test]
    fn old_and_new_chunk_options_produce_identical_fragments() {
        let document = Document {
            source_id: "same-source".into(),
            metadata: Default::default(),
            format: DocumentFormat::Markdown,
            content: "# 标题🙂\n\n第一段 Unicode 内容。第二句继续。\n\n## 下一节\n\n第三段结尾。"
                .into(),
        };
        for strategy in ["character", "recursive", "markdown"] {
            let old: ChunkOptions = serde_json::from_value(serde_json::json!({
                "max_chars": 12, "overlap_chars": 3, "strategy": strategy
            }))
            .unwrap();
            let new: ChunkOptions = serde_json::from_value(serde_json::json!({
                "max_size": 12, "overlap": 3, "strategy": strategy
            }))
            .unwrap();
            assert_eq!(old, new);
            assert_eq!(
                chunk_document(&document, old).unwrap(),
                chunk_document(&document, new).unwrap()
            );
        }
    }

    #[tokio::test]
    async fn snapshot_checks_scope_and_copies_immutable_text_and_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), Registry::new())
            .await
            .unwrap();
        let thread = runtime
            .create_thread(None, Some("owner".into()))
            .await
            .unwrap();
        let scope = MemoryScope {
            resource_id: "owner".into(),
            thread_id: Some(thread.id.clone()),
        };
        let metadata = serde_json::json!({"revision":"original"})
            .as_object()
            .unwrap()
            .clone();
        runtime
            .ingest_keyword_text_with_metadata(&scope, "doc", "original text", 20, &metadata)
            .await
            .unwrap();
        let reference = RetrievalRef {
            scope: scope.clone(),
            source_id: "doc".into(),
            version: 1,
            chunk_index: 0,
        };
        let mut tx = runtime.write_tx().await.unwrap();
        let snapshot = snapshot_in_tx(tx.db(), &thread, std::slice::from_ref(&reference))
            .await
            .unwrap();
        assert_eq!(snapshot[0].text, "original text");
        assert_eq!(snapshot[0].metadata, metadata);
        let mut invalid = reference.clone();
        invalid.scope.resource_id = "other".into();
        assert!(snapshot_in_tx(tx.db(), &thread, &[invalid]).await.is_err());
        tx.commit().await.unwrap();
        runtime
            .ingest_keyword_text(&scope, "doc", "new text", 20)
            .await
            .unwrap();
        assert_eq!(snapshot[0].text, "original text");
        assert_eq!(snapshot[0].metadata, metadata);
        let mut old = serde_json::to_value(&snapshot[0]).unwrap();
        old.as_object_mut().unwrap().remove("metadata");
        assert!(
            serde_json::from_value::<RetrievalSnapshot>(old)
                .unwrap()
                .metadata
                .is_empty()
        );
    }

    #[test]
    fn sentence_code_and_json_chunking_respect_semantic_boundaries() {
        // Sentence strategy preserves paragraphs and splits on Western & CJK punctuation.
        let prose = Document {
            source_id: "prose".into(),
            metadata: Default::default(),
            format: DocumentFormat::Text,
            content: "Rust is fast. Memory safety is guaranteed!\n\n第一句说明检索。第二句继续说明？第三句结束。"
                .into(),
        };
        let sentence_chunks = chunk_document(
            &prose,
            ChunkOptions {
                max_size: 46,
                overlap: 0,
                strategy: ChunkStrategy::Sentence,
            },
        )
        .unwrap();
        assert!(sentence_chunks.len() >= 2);
        assert!(sentence_chunks.iter().all(|c| c.chars().count() <= 46));
        assert_eq!(
            sentence_chunks[0],
            "Rust is fast. Memory safety is guaranteed!"
        );
        assert!(sentence_chunks[1].starts_with("第一句说明检索。"));

        // Code strategy splits on top-level item declarations and keeps doc/attribute preambles attached.
        let code = Document {
            source_id: "code".into(),
            metadata: Default::default(),
            format: DocumentFormat::Text,
            content: "/// Primary record.\n#[derive(Debug)]\npub struct Config {\n    pub port: u16,\n}\n\npub fn start_server(cfg: &Config) -> bool {\n    cfg.port > 0\n}\n\ndef helper(x):\n    return x + 1\n"
                .into(),
        };
        let code_chunks = chunk_document(
            &code,
            ChunkOptions {
                max_size: 80,
                overlap: 0,
                strategy: ChunkStrategy::Code,
            },
        )
        .unwrap();
        assert_eq!(code_chunks.len(), 3);
        assert!(code_chunks[0].starts_with("/// Primary record."));
        assert!(code_chunks[0].contains("pub struct Config"));
        assert!(code_chunks[1].starts_with("pub fn start_server"));
        assert!(code_chunks[2].starts_with("def helper"));

        // JSON format splits top-level object keys and array items with preserved paths.
        let json_doc = Document {
            source_id: "cfg.json".into(),
            metadata: Default::default(),
            format: DocumentFormat::Json,
            content:
                r#"{"database":{"host":"127.0.0.1","port":5432},"features":["hybrid","rerank"]}"#
                    .into(),
        };
        let json_chunks = chunk_document(
            &json_doc,
            ChunkOptions {
                max_size: 55,
                overlap: 4,
                strategy: ChunkStrategy::Recursive,
            },
        )
        .unwrap();
        assert_eq!(json_chunks.len(), 2);
        assert!(json_chunks.iter().all(|c| c.chars().count() <= 55));
        assert!(json_chunks.iter().any(|c| c.starts_with("$.database:")));
        assert!(json_chunks.iter().any(|c| c.starts_with("$.features:")));
    }

    struct HybridTestEmbedder;
    impl Embedder for HybridTestEmbedder {
        fn model_id(&self) -> &str {
            "test/hybrid-v1"
        }
        fn embed<'a>(
            &'a self,
            text: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<f64>>> + Send + 'a>> {
            Box::pin(async move {
                if text.contains("semantic") || text.contains("durable") {
                    Ok(vec![1.0, 0.0])
                } else if text.contains("猫") {
                    Ok(vec![0.0, 1.0])
                } else {
                    Ok(vec![0.6, 0.8])
                }
            })
        }
    }

    #[tokio::test]
    async fn hybrid_search_fuses_vector_and_keyword_modes_and_reranks_offline() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("hybrid.sqlite"), Registry::new())
            .await
            .unwrap();
        let scope = MemoryScope {
            resource_id: "acct".into(),
            thread_id: None,
        };
        let tag_a = serde_json::json!({"tier":"prod"})
            .as_object()
            .unwrap()
            .clone();
        let tag_b = serde_json::json!({"tier":"dev"})
            .as_object()
            .unwrap()
            .clone();

        runtime
            .ingest_text_with_metadata(
                &scope,
                "vec-doc",
                "semantic durable execution guarantees atomic recovery",
                200,
                &tag_a,
                &HybridTestEmbedder,
            )
            .await
            .unwrap();
        runtime
            .ingest_keyword_text_with_metadata(
                &scope,
                "kw-doc",
                "atomic recovery ledger and error_code_429 reference",
                200,
                &tag_a,
            )
            .await
            .unwrap();
        runtime
            .ingest_text_with_metadata(
                &scope,
                "cjk-doc",
                "猫喜欢晒太阳",
                200,
                &tag_b,
                &HybridTestEmbedder,
            )
            .await
            .unwrap();

        // RRF hybrid query matches both vector-mode and keyword-mode documents.
        let rrf_hits = runtime
            .search_hybrid(
                &HybridTestEmbedder,
                &HybridSearchQuery::new(scope.clone(), "durable atomic recovery", 5)
                    .with_filter(tag_a.clone()),
            )
            .await
            .unwrap();
        assert_eq!(rrf_hits.len(), 2);
        assert_eq!(rrf_hits[0].source_id, "vec-doc");
        assert_eq!(rrf_hits[0].score_kind, "hybrid_rrf");
        assert_eq!(rrf_hits[1].source_id, "kw-doc");

        // Weighted fusion boosts exact keyword-only identifier match.
        let weighted_hits = runtime
            .search_hybrid(
                &HybridTestEmbedder,
                &HybridSearchQuery::new(scope.clone(), "error_code_429", 5).with_fusion(
                    HybridFusion::Weighted {
                        vector_weight: 0.2,
                        keyword_weight: 0.8,
                    },
                ),
            )
            .await
            .unwrap();
        assert_eq!(weighted_hits[0].source_id, "kw-doc");
        assert_eq!(weighted_hits[0].score_kind, "hybrid_weighted");

        // Short 1-2 char CJK query falls back to case-insensitive instr scoring.
        let cjk_hits = runtime
            .search_hybrid(
                &HybridTestEmbedder,
                &HybridSearchQuery::new(scope.clone(), "猫 太阳", 2),
            )
            .await
            .unwrap();
        assert_eq!(cjk_hits[0].source_id, "cjk-doc");

        // Offline lexical reranker promotes exact phrase match to top-1.
        let reranker = LexicalReranker::new();
        let reranked = runtime
            .search_hybrid_reranked(
                &HybridTestEmbedder,
                &reranker,
                &HybridSearchQuery::new(scope.clone(), "atomic recovery ledger", 2),
                10,
            )
            .await
            .unwrap();
        assert_eq!(reranked.len(), 2);
        assert_eq!(reranked[0].source_id, "kw-doc");
        assert_eq!(reranked[0].score_kind, "rerank_lexical");
    }

    #[tokio::test]
    async fn openai_compatible_embedder_batches_requests_in_chunks_of_64() {
        use axum::{Json, Router, extract::State, routing::post};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        #[derive(Clone)]
        struct MockState {
            calls: Arc<AtomicUsize>,
            batch_sizes: Arc<std::sync::Mutex<Vec<usize>>>,
        }

        async fn embeddings_endpoint(
            State(state): State<MockState>,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            state.calls.fetch_add(1, Ordering::SeqCst);
            let inputs = body["input"].as_array().expect("batch array input");
            state.batch_sizes.lock().unwrap().push(inputs.len());
            let data: Vec<Value> = inputs
                .iter()
                .enumerate()
                .map(|(index, item)| {
                    let s = item.as_str().unwrap_or_default();
                    serde_json::json!({
                        "object": "embedding",
                        "index": index,
                        "embedding": [1.0, (s.len() as f64) + 1.0]
                    })
                })
                .collect();
            Json(serde_json::json!({
                "object": "list",
                "model": body["model"],
                "data": data
            }))
        }

        let state = MockState {
            calls: Arc::new(AtomicUsize::new(0)),
            batch_sizes: Arc::new(std::sync::Mutex::new(Vec::new())),
        };
        let app = Router::new()
            .route("/v1/embeddings", post(embeddings_endpoint))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let embedder = ModelEmbedder::openai_compatible(
            "compat/test-embed",
            Some(&base_url),
            "test-key",
            "custom-embed-v1",
            Some(2),
        )
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("batch.sqlite"), Registry::new())
            .await
            .unwrap();
        let scope = MemoryScope {
            resource_id: "acct".into(),
            thread_id: None,
        };
        // 70 chunks of 2 characters -> 2 HTTP round-trips (64 + 6).
        let text = "ab".repeat(70);
        let version = runtime
            .ingest_text(&scope, "batched-doc", &text, 2, &embedder)
            .await
            .unwrap();
        assert_eq!(version, 1);
        assert_eq!(state.calls.load(Ordering::SeqCst), 2);
        assert_eq!(*state.batch_sizes.lock().unwrap(), vec![64, 6]);

        server.abort();
    }
}
