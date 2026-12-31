//! Built-in deterministic scorers, structural schema diagnostics, and experiment comparison statistics.
use super::{CaseComparison, Scorer, ScorerKind, ScorerOutcome};
use crate::observability::SpanRecord;
use crate::{Error, Result, Runtime};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

const MAX_PATTERN_BYTES: usize = 4096;
const MAX_PARSE_DEPTH: usize = 64;
const MAX_REPEAT_BOUND: usize = 128;
const MAX_NFA_STATES: usize = 2048;
const MAX_SIMILARITY_CHARS: usize = 8192;
const COMPARISON_EPSILON: f64 = 1e-12;

/// Continuous string similarity metric producing scores in `[0.0, 1.0]`.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SimilarityMetric {
    Levenshtein,
    TokenJaccard,
    JaroWinkler,
}

/// Per-scorer aggregate statistics between a baseline and candidate experiment.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ScorerComparisonStats {
    pub mean_baseline: Option<f64>,
    pub mean_candidate: Option<f64>,
    pub delta: Option<f64>,
    pub improved_cases: usize,
    pub regressed_cases: usize,
    pub unchanged_cases: usize,
}

/// Experiment comparison projection preserving the `{ "cases": [...] }` wire shape.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ExperimentComparison {
    pub cases: Vec<CaseComparison>,
}

impl From<Vec<CaseComparison>> for ExperimentComparison {
    fn from(cases: Vec<CaseComparison>) -> Self {
        Self { cases }
    }
}

impl ExperimentComparison {
    pub fn new(cases: Vec<CaseComparison>) -> Self {
        Self { cases }
    }

    /// Computes per-scorer means, deltas, and case-level win/loss/tie counts.
    pub fn summary(&self) -> BTreeMap<String, ScorerComparisonStats> {
        summarize_case_comparisons(&self.cases)
    }
}

/// Computes per-scorer aggregate comparison statistics over aligned case pairs.
pub fn summarize_case_comparisons(
    cases: &[CaseComparison],
) -> BTreeMap<String, ScorerComparisonStats> {
    #[derive(Default)]
    struct Accumulator {
        baseline_sum: f64,
        baseline_count: usize,
        candidate_sum: f64,
        candidate_count: usize,
        improved_cases: usize,
        regressed_cases: usize,
        unchanged_cases: usize,
    }

    let mut acc: BTreeMap<String, Accumulator> = BTreeMap::new();
    for pair in cases {
        let mut baseline_map: BTreeMap<&str, f64> = BTreeMap::new();
        let mut candidate_map: BTreeMap<&str, f64> = BTreeMap::new();
        if let Some(base) = &pair.baseline {
            for score in &base.scores {
                if score.value.is_finite() {
                    baseline_map.insert(&score.scorer_id, score.value);
                    let entry = acc.entry(score.scorer_id.clone()).or_default();
                    entry.baseline_sum += score.value;
                    entry.baseline_count += 1;
                }
            }
            for unscorable in &base.not_scorable {
                acc.entry(unscorable.scorer_id.clone()).or_default();
            }
            for err in &base.scorer_errors {
                acc.entry(err.scorer_id.clone()).or_default();
            }
        }
        if let Some(cand) = &pair.candidate {
            for score in &cand.scores {
                if score.value.is_finite() {
                    candidate_map.insert(&score.scorer_id, score.value);
                    let entry = acc.entry(score.scorer_id.clone()).or_default();
                    entry.candidate_sum += score.value;
                    entry.candidate_count += 1;
                }
            }
            for unscorable in &cand.not_scorable {
                acc.entry(unscorable.scorer_id.clone()).or_default();
            }
            for err in &cand.scorer_errors {
                acc.entry(err.scorer_id.clone()).or_default();
            }
        }
        for (scorer_id, base_val) in &baseline_map {
            if let Some(cand_val) = candidate_map.get(scorer_id) {
                let entry = acc.entry((*scorer_id).to_owned()).or_default();
                let diff = *cand_val - *base_val;
                if diff.abs() <= COMPARISON_EPSILON {
                    entry.unchanged_cases += 1;
                } else if diff > 0.0 {
                    entry.improved_cases += 1;
                } else {
                    entry.regressed_cases += 1;
                }
            }
        }
    }

    acc.into_iter()
        .map(|(scorer_id, item)| {
            let mean_baseline =
                (item.baseline_count > 0).then(|| item.baseline_sum / item.baseline_count as f64);
            let mean_candidate = (item.candidate_count > 0)
                .then(|| item.candidate_sum / item.candidate_count as f64);
            let delta = match (mean_baseline, mean_candidate) {
                (Some(base), Some(cand)) => Some(cand - base),
                _ => None,
            };
            (
                scorer_id,
                ScorerComparisonStats {
                    mean_baseline,
                    mean_candidate,
                    delta,
                    improved_cases: item.improved_cases,
                    regressed_cases: item.regressed_cases,
                    unchanged_cases: item.unchanged_cases,
                },
            )
        })
        .collect()
}

pub(super) struct CompiledScorer {
    pub(super) schema: Option<jsonschema::Validator>,
    pub(super) regex: Option<CompiledRegex>,
}

pub(super) fn compile_single_scorer(scorer: &Scorer) -> Result<CompiledScorer> {
    match &scorer.kind {
        ScorerKind::Exact | ScorerKind::Contains | ScorerKind::Custom { .. } => {
            Ok(CompiledScorer {
                schema: None,
                regex: None,
            })
        }
        ScorerKind::Judge { rubric, .. } => {
            if rubric.trim().is_empty() {
                return Err(Error::Invalid("judge rubric cannot be empty".into()));
            }
            Ok(CompiledScorer {
                schema: None,
                regex: None,
            })
        }
        ScorerKind::Schema { schema } => Ok(CompiledScorer {
            schema: Some(crate::schema::compile(schema)?),
            regex: None,
        }),
        ScorerKind::Regex {
            pattern,
            pointer,
            case_insensitive,
        } => {
            if let Some(ptr) = pointer {
                validate_pointer(ptr)?;
            }
            let regex = CompiledRegex::compile(pattern, *case_insensitive)?;
            Ok(CompiledScorer {
                schema: None,
                regex: Some(regex),
            })
        }
        ScorerKind::PatternMatch { terms, pointer, .. } => {
            if terms.is_empty() || terms.iter().any(|term| term.is_empty()) {
                return Err(Error::Invalid(
                    "pattern_match terms must be non-empty".into(),
                ));
            }
            if let Some(ptr) = pointer {
                validate_pointer(ptr)?;
            }
            Ok(CompiledScorer {
                schema: None,
                regex: None,
            })
        }
        ScorerKind::Similarity { .. } => Ok(CompiledScorer {
            schema: None,
            regex: None,
        }),
        ScorerKind::JsonMatch {
            pointer,
            numeric_tolerance,
            ..
        } => {
            if let Some(ptr) = pointer {
                validate_pointer(ptr)?;
            }
            if let Some(tol) = numeric_tolerance
                && (!tol.is_finite() || *tol < 0.0)
            {
                return Err(Error::Invalid(
                    "numeric_tolerance must be a non-negative finite number".into(),
                ));
            }
            Ok(CompiledScorer {
                schema: None,
                regex: None,
            })
        }
        ScorerKind::ToolTrajectory { expected_tools, .. } => {
            if expected_tools.iter().any(|name| name.trim().is_empty()) {
                return Err(Error::Invalid(
                    "expected_tools entries must be non-empty".into(),
                ));
            }
            Ok(CompiledScorer {
                schema: None,
                regex: None,
            })
        }
        ScorerKind::Budget {
            max_tool_calls,
            max_total_tokens,
        } => {
            if max_tool_calls.is_none() && max_total_tokens.is_none() {
                return Err(Error::Invalid(
                    "budget scorer requires max_tool_calls or max_total_tokens".into(),
                ));
            }
            Ok(CompiledScorer {
                schema: None,
                regex: None,
            })
        }
    }
}

pub(super) fn compile_scorers(scorers: &[Scorer]) -> Result<Vec<CompiledScorer>> {
    scorers.iter().map(compile_single_scorer).collect()
}

pub(super) struct BuiltinEvalContext<'a> {
    pub runtime: &'a Runtime,
    pub run_id: Option<&'a crate::RunId>,
    pub output: &'a Value,
    pub expected: &'a Value,
}

pub(super) async fn evaluate_builtin_scorer(
    ctx: &BuiltinEvalContext<'_>,
    scorer: &Scorer,
    compiled: &CompiledScorer,
) -> Result<ScorerOutcome> {
    match &scorer.kind {
        ScorerKind::Exact => Ok(ScorerOutcome::Score {
            value: if ctx.output == ctx.expected { 1.0 } else { 0.0 },
            reason: None,
        }),
        ScorerKind::Contains => {
            let matched = matches!(
                (ctx.output.as_str(), ctx.expected.as_str()),
                (Some(actual), Some(expected)) if actual.contains(expected)
            );
            Ok(ScorerOutcome::Score {
                value: if matched { 1.0 } else { 0.0 },
                reason: None,
            })
        }
        ScorerKind::Schema { schema } => {
            let valid = compiled
                .schema
                .as_ref()
                .is_some_and(|validator| validator.is_valid(ctx.output));
            if valid {
                Ok(ScorerOutcome::Score {
                    value: 1.0,
                    reason: None,
                })
            } else {
                Ok(ScorerOutcome::Score {
                    value: 0.0,
                    reason: Some(describe_schema_mismatch(schema, ctx.output)),
                })
            }
        }
        ScorerKind::Regex { pointer, .. } => {
            let regex = compiled
                .regex
                .as_ref()
                .ok_or_else(|| Error::Internal("compiled regex is missing".into()))?;
            let Some(target) = resolve_pointer(ctx.output, pointer.as_deref()) else {
                return Ok(ScorerOutcome::Score {
                    value: 0.0,
                    reason: Some("JSON Pointer did not match output".into()),
                });
            };
            let Some(text) = target.as_str() else {
                return Ok(ScorerOutcome::Score {
                    value: 0.0,
                    reason: Some("target output value is not a string".into()),
                });
            };
            let matched = regex.is_match(text);
            Ok(ScorerOutcome::Score {
                value: if matched { 1.0 } else { 0.0 },
                reason: Some(
                    if matched {
                        "output matched pattern"
                    } else {
                        "output did not match pattern"
                    }
                    .into(),
                ),
            })
        }
        ScorerKind::PatternMatch {
            terms,
            match_all,
            case_insensitive,
            pointer,
        } => {
            let Some(target) = resolve_pointer(ctx.output, pointer.as_deref()) else {
                return Ok(ScorerOutcome::Score {
                    value: 0.0,
                    reason: Some("JSON Pointer did not match output".into()),
                });
            };
            let Some(text) = target.as_str() else {
                return Ok(ScorerOutcome::Score {
                    value: 0.0,
                    reason: Some("target output value is not a string".into()),
                });
            };
            let haystack = if *case_insensitive {
                text.to_lowercase()
            } else {
                text.to_owned()
            };
            let matched = terms
                .iter()
                .filter(|term| {
                    if *case_insensitive {
                        haystack.contains(&term.to_lowercase())
                    } else {
                        haystack.contains(term.as_str())
                    }
                })
                .count();
            let passed = if *match_all {
                matched == terms.len()
            } else {
                matched > 0
            };
            Ok(ScorerOutcome::Score {
                value: if passed { 1.0 } else { 0.0 },
                reason: Some(format!("matched {matched}/{} terms", terms.len())),
            })
        }
        ScorerKind::Similarity {
            metric,
            case_insensitive,
            normalize_whitespace,
        } => {
            let Some(expected_str) = ctx.expected.as_str() else {
                return Ok(ScorerOutcome::NotScorable {
                    reason: "similarity scorer requires a string expected reference".into(),
                });
            };
            let Some(actual_str) = ctx.output.as_str() else {
                return Ok(ScorerOutcome::Score {
                    value: 0.0,
                    reason: Some("output is not a string".into()),
                });
            };
            let actual_norm = normalize_text(actual_str, *case_insensitive, *normalize_whitespace);
            let expected_norm =
                normalize_text(expected_str, *case_insensitive, *normalize_whitespace);
            let value = compute_similarity(*metric, &actual_norm, &expected_norm);
            Ok(ScorerOutcome::Score {
                value,
                reason: Some(format!("similarity ({metric:?}): {value:.4}")),
            })
        }
        ScorerKind::JsonMatch {
            pointer,
            allow_extra_fields,
            numeric_tolerance,
        } => Ok(evaluate_json_match(
            ctx.output,
            ctx.expected,
            pointer.as_deref(),
            *allow_extra_fields,
            *numeric_tolerance,
        )),
        ScorerKind::ToolTrajectory {
            expected_tools,
            exact_order,
        } => {
            let Some(run_id) = ctx.run_id else {
                return Ok(ScorerOutcome::NotScorable {
                    reason: "run ID is unavailable for tool trajectory scoring".into(),
                });
            };
            evaluate_tool_trajectory(ctx.runtime, run_id, expected_tools, *exact_order).await
        }
        ScorerKind::Budget {
            max_tool_calls,
            max_total_tokens,
        } => {
            let Some(run_id) = ctx.run_id else {
                return Ok(ScorerOutcome::NotScorable {
                    reason: "run ID is unavailable for budget scoring".into(),
                });
            };
            evaluate_budget(ctx.runtime, run_id, *max_tool_calls, *max_total_tokens).await
        }
        ScorerKind::Custom { .. } | ScorerKind::Judge { .. } => Err(Error::Internal(
            "non-builtin scorer dispatched to builtin evaluator".into(),
        )),
    }
}

fn validate_pointer(pointer: &str) -> Result<()> {
    if pointer.is_empty() {
        return Ok(());
    }
    if !pointer.starts_with('/') {
        return Err(Error::Invalid("invalid JSON Pointer format".into()));
    }
    let mut chars = pointer.chars();
    while let Some(ch) = chars.next() {
        if ch == '~' && !matches!(chars.next(), Some('0' | '1')) {
            return Err(Error::Invalid("invalid JSON Pointer format".into()));
        }
    }
    Ok(())
}

fn resolve_pointer<'a>(value: &'a Value, pointer: Option<&str>) -> Option<&'a Value> {
    match pointer {
        None | Some("") => Some(value),
        Some(ptr) => value.pointer(ptr),
    }
}

fn normalize_text(input: &str, case_insensitive: bool, normalize_whitespace: bool) -> String {
    let collapsed = if normalize_whitespace {
        input.split_whitespace().collect::<Vec<_>>().join(" ")
    } else {
        input.to_owned()
    };
    if case_insensitive {
        collapsed.to_lowercase()
    } else {
        collapsed
    }
}

pub(crate) fn compute_similarity(metric: SimilarityMetric, a: &str, b: &str) -> f64 {
    match metric {
        SimilarityMetric::Levenshtein => levenshtein_similarity(a, b),
        SimilarityMetric::TokenJaccard => token_jaccard_similarity(a, b),
        SimilarityMetric::JaroWinkler => jaro_winkler_similarity(a, b),
    }
}

fn levenshtein_similarity(a: &str, b: &str) -> f64 {
    if a == b {
        return 1.0;
    }
    let s1: Vec<char> = a.chars().take(MAX_SIMILARITY_CHARS).collect();
    let s2: Vec<char> = b.chars().take(MAX_SIMILARITY_CHARS).collect();
    if s1.is_empty() && s2.is_empty() {
        return 1.0;
    }
    if s1.is_empty() || s2.is_empty() {
        return 0.0;
    }
    let (short, long) = if s1.len() <= s2.len() {
        (&s1, &s2)
    } else {
        (&s2, &s1)
    };
    let mut prev: Vec<usize> = (0..=short.len()).collect();
    let mut curr = vec![0usize; short.len() + 1];
    for (i, &lc) in long.iter().enumerate() {
        curr[0] = i + 1;
        for (j, &sc) in short.iter().enumerate() {
            let cost = usize::from(lc != sc);
            curr[j + 1] = (prev[j + 1] + 1).min(curr[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    let max_len = long.len() as f64;
    (1.0 - (prev[short.len()] as f64 / max_len)).clamp(0.0, 1.0)
}

fn token_jaccard_similarity(a: &str, b: &str) -> f64 {
    let set_a: BTreeSet<&str> = a.split_whitespace().collect();
    let set_b: BTreeSet<&str> = b.split_whitespace().collect();
    if set_a.is_empty() && set_b.is_empty() {
        return if a == b { 1.0 } else { 0.0 };
    }
    if set_a.is_empty() || set_b.is_empty() {
        return 0.0;
    }
    let intersection = set_a.intersection(&set_b).count() as f64;
    let union = set_a.union(&set_b).count() as f64;
    (intersection / union).clamp(0.0, 1.0)
}

fn jaro_winkler_similarity(a: &str, b: &str) -> f64 {
    if a == b {
        return 1.0;
    }
    let s1: Vec<char> = a.chars().take(MAX_SIMILARITY_CHARS).collect();
    let s2: Vec<char> = b.chars().take(MAX_SIMILARITY_CHARS).collect();
    if s1.is_empty() && s2.is_empty() {
        return 1.0;
    }
    if s1.is_empty() || s2.is_empty() {
        return 0.0;
    }
    let match_distance = (s1.len().max(s2.len()) / 2).saturating_sub(1);
    let mut s1_matches = vec![false; s1.len()];
    let mut s2_matches = vec![false; s2.len()];
    let mut matches = 0usize;
    for (i, &ch) in s1.iter().enumerate() {
        let start = i.saturating_sub(match_distance);
        let end = (i + match_distance + 1).min(s2.len());
        for j in start..end {
            if !s2_matches[j] && ch == s2[j] {
                s1_matches[i] = true;
                s2_matches[j] = true;
                matches += 1;
                break;
            }
        }
    }
    if matches == 0 {
        return 0.0;
    }
    let mut k = 0usize;
    let mut transpositions = 0usize;
    for (i, &matched) in s1_matches.iter().enumerate() {
        if !matched {
            continue;
        }
        while !s2_matches[k] {
            k += 1;
        }
        if s1[i] != s2[k] {
            transpositions += 1;
        }
        k += 1;
    }
    let m = matches as f64;
    let t = (transpositions as f64) / 2.0;
    let jaro = ((m / s1.len() as f64) + (m / s2.len() as f64) + ((m - t) / m)) / 3.0;
    let prefix = s1
        .iter()
        .zip(&s2)
        .take(4)
        .take_while(|(c1, c2)| c1 == c2)
        .count() as f64;
    (jaro + prefix * 0.1 * (1.0 - jaro)).clamp(0.0, 1.0)
}

fn evaluate_json_match(
    output: &Value,
    expected: &Value,
    pointer: Option<&str>,
    allow_extra_fields: bool,
    numeric_tolerance: Option<f64>,
) -> ScorerOutcome {
    let has_non_root_pointer = pointer.is_some_and(|ptr| !ptr.is_empty());
    let parsed_storage: Value;
    let root = match output {
        Value::String(raw) if has_non_root_pointer || !expected.is_string() => {
            match serde_json::from_str::<Value>(raw) {
                Ok(parsed) => {
                    parsed_storage = parsed;
                    &parsed_storage
                }
                Err(_) => {
                    return ScorerOutcome::Score {
                        value: 0.0,
                        reason: Some("output is not valid JSON".into()),
                    };
                }
            }
        }
        other => other,
    };
    let Some(target) = resolve_pointer(root, pointer) else {
        return ScorerOutcome::Score {
            value: 0.0,
            reason: Some("JSON Pointer did not match output".into()),
        };
    };
    match json_value_matches(target, expected, allow_extra_fields, numeric_tolerance, "$") {
        Ok(()) => ScorerOutcome::Score {
            value: 1.0,
            reason: Some("JSON matched expected structure".into()),
        },
        Err(reason) => ScorerOutcome::Score {
            value: 0.0,
            reason: Some(reason),
        },
    }
}

fn json_value_matches(
    actual: &Value,
    expected: &Value,
    allow_extra_fields: bool,
    numeric_tolerance: Option<f64>,
    path: &str,
) -> std::result::Result<(), String> {
    match (actual, expected) {
        (Value::Null, Value::Null) => Ok(()),
        (Value::Bool(a), Value::Bool(b)) if a == b => Ok(()),
        (Value::String(a), Value::String(b)) if a == b => Ok(()),
        (Value::Number(a), Value::Number(b)) => {
            if a == b {
                return Ok(());
            }
            if let (Some(tol), Some(af), Some(bf)) = (numeric_tolerance, a.as_f64(), b.as_f64())
                && (af - bf).abs() <= tol
            {
                return Ok(());
            }
            Err(format!("numeric mismatch at {path}"))
        }
        (Value::Array(a), Value::Array(b)) => {
            if a.len() != b.len() {
                return Err(format!(
                    "array length mismatch at {path}: expected {}, got {}",
                    b.len(),
                    a.len()
                ));
            }
            for (idx, (av, bv)) in a.iter().zip(b).enumerate() {
                json_value_matches(
                    av,
                    bv,
                    allow_extra_fields,
                    numeric_tolerance,
                    &format!("{path}/{idx}"),
                )?;
            }
            Ok(())
        }
        (Value::Object(a), Value::Object(b)) => {
            for (key, bv) in b {
                let Some(av) = a.get(key) else {
                    return Err(format!("missing expected field '{key}' at {path}"));
                };
                json_value_matches(
                    av,
                    bv,
                    allow_extra_fields,
                    numeric_tolerance,
                    &format!("{path}/{key}"),
                )?;
            }
            if !allow_extra_fields && a.len() != b.len() {
                return Err(format!("unexpected additional fields at {path}"));
            }
            Ok(())
        }
        _ => Err(format!(
            "type or value mismatch at {path}: expected {}, got {}",
            json_type_name(expected),
            json_type_name(actual)
        )),
    }
}

async fn committed_tool_sequence(runtime: &Runtime, run_id: &crate::RunId) -> Result<Vec<String>> {
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT c.tool_id FROM calls c LEFT JOIN node_instances n ON n.id=c.node_instance_id WHERE c.run_id=? AND c.status IN ('completed','failed') ORDER BY COALESCE(n.rowid,c.rowid), COALESCE(c.turn_id,0), COALESCE(c.call_index,c.step_index), c.rowid",
    )
    .bind(run_id)
    .fetch_all(&runtime.inner.pool)
    .await?;
    Ok(names)
}

async fn evaluate_tool_trajectory(
    runtime: &Runtime,
    run_id: &crate::RunId,
    expected_tools: &[String],
    exact_order: bool,
) -> Result<ScorerOutcome> {
    let actual_tools = committed_tool_sequence(runtime, run_id).await?;
    Ok(score_tool_sequence(
        &actual_tools,
        expected_tools,
        exact_order,
    ))
}

pub(crate) fn score_tool_sequence(
    actual_tools: &[String],
    expected_tools: &[String],
    exact_order: bool,
) -> ScorerOutcome {
    if expected_tools.is_empty() {
        return if actual_tools.is_empty() {
            ScorerOutcome::Score {
                value: 1.0,
                reason: Some("no tool calls executed as expected".into()),
            }
        } else {
            ScorerOutcome::Score {
                value: 0.0,
                reason: Some(format!(
                    "expected 0 tool calls, observed {}",
                    actual_tools.len()
                )),
            }
        };
    }
    let denominator = expected_tools.len().max(actual_tools.len()) as f64;
    let matched = if exact_order {
        lcs_length(expected_tools, actual_tools)
    } else {
        multiset_intersection_count(expected_tools, actual_tools)
    };
    let value = (matched as f64 / denominator).clamp(0.0, 1.0);
    ScorerOutcome::Score {
        value,
        reason: Some(format!(
            "matched {matched}/{} trajectory steps (observed {})",
            expected_tools.len(),
            actual_tools.len()
        )),
    }
}

fn lcs_length(a: &[String], b: &[String]) -> usize {
    if a.is_empty() || b.is_empty() {
        return 0;
    }
    let mut prev = vec![0usize; b.len() + 1];
    let mut curr = vec![0usize; b.len() + 1];
    for ai in a {
        for (j, bj) in b.iter().enumerate() {
            curr[j + 1] = if ai == bj {
                prev[j] + 1
            } else {
                prev[j + 1].max(curr[j])
            };
        }
        std::mem::swap(&mut prev, &mut curr);
        curr.fill(0);
    }
    prev[b.len()]
}

fn multiset_intersection_count(a: &[String], b: &[String]) -> usize {
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for item in b {
        *counts.entry(item.as_str()).or_default() += 1;
    }
    let mut matched = 0usize;
    for item in a {
        if let Some(remaining) = counts.get_mut(item.as_str())
            && *remaining > 0
        {
            *remaining -= 1;
            matched += 1;
        }
    }
    matched
}

fn span_total_tokens(span: &SpanRecord) -> Option<u64> {
    let usage = span.usage.as_ref()?.as_object()?;
    if let Some(total) = usage.get("total_tokens").and_then(Value::as_u64) {
        return Some(total);
    }
    let input = usage.get("input_tokens").and_then(Value::as_u64)?;
    let output = usage.get("output_tokens").and_then(Value::as_u64)?;
    input.checked_add(output)
}

async fn evaluate_budget(
    runtime: &Runtime,
    run_id: &crate::RunId,
    max_tool_calls: Option<usize>,
    max_total_tokens: Option<u64>,
) -> Result<ScorerOutcome> {
    let call_count_raw: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM calls WHERE run_id=? AND status IN ('completed','failed')",
    )
    .bind(run_id)
    .fetch_one(&runtime.inner.pool)
    .await?;
    let call_count = usize::try_from(call_count_raw)
        .map_err(|_| Error::Internal("invalid committed tool call count".into()))?;

    if let Some(limit) = max_tool_calls
        && call_count > limit
    {
        return Ok(ScorerOutcome::Score {
            value: 0.0,
            reason: Some(format!(
                "tool calls {call_count} exceeded max_tool_calls {limit}"
            )),
        });
    }

    let mut summary_parts = Vec::new();
    if let Some(limit) = max_tool_calls {
        summary_parts.push(format!("calls: {call_count}/{limit}"));
    }

    if let Some(token_limit) = max_total_tokens {
        let trace = runtime.trace(run_id).await?;
        let model_spans: Vec<&SpanRecord> = trace
            .spans
            .iter()
            .filter(|span| span.kind == "model")
            .collect();
        if model_spans.is_empty() {
            return Ok(ScorerOutcome::NotScorable {
                reason: "provider token usage is unavailable".into(),
            });
        }
        let mut total_tokens = 0u64;
        for span in model_spans {
            let Some(span_tokens) = span_total_tokens(span) else {
                return Ok(ScorerOutcome::NotScorable {
                    reason: "provider token usage is unavailable".into(),
                });
            };
            total_tokens = total_tokens
                .checked_add(span_tokens)
                .ok_or_else(|| Error::Internal("token usage sum overflowed".into()))?;
        }
        if total_tokens > token_limit {
            return Ok(ScorerOutcome::Score {
                value: 0.0,
                reason: Some(format!(
                    "total tokens {total_tokens} exceeded max_total_tokens {token_limit}"
                )),
            });
        }
        summary_parts.push(format!("tokens: {total_tokens}/{token_limit}"));
    }

    Ok(ScorerOutcome::Score {
        value: 1.0,
        reason: Some(format!("within budget ({})", summary_parts.join(", "))),
    })
}

fn json_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(num) => {
            if num.is_i64() || num.is_u64() {
                "integer"
            } else {
                "number"
            }
        }
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Produces a structural JSON Schema mismatch summary without echoing instance values or unknown keys.
pub(crate) fn describe_schema_mismatch(root_schema: &Value, instance: &Value) -> String {
    describe_schema_node(root_schema, root_schema, instance, "$", 0).unwrap_or_else(|| {
        format!(
            "schema validation failed at $ (got {})",
            json_type_name(instance)
        )
    })
}

fn describe_schema_node(
    root_schema: &Value,
    schema: &Value,
    instance: &Value,
    path: &str,
    depth: usize,
) -> Option<String> {
    if depth > 16 {
        return None;
    }
    if let Some(boolean) = schema.as_bool() {
        return (!boolean).then(|| format!("schema disallowed value at {path}"));
    }
    let obj = schema.as_object()?;
    if let Some(ref_str) = obj.get("$ref").and_then(Value::as_str)
        && let Some(pointer) = ref_str.strip_prefix('#')
        && let Some(target) = resolve_pointer(root_schema, Some(pointer))
        && let Some(reason) = describe_schema_node(root_schema, target, instance, path, depth + 1)
    {
        return Some(reason);
    }
    if let Some(expected_type) = obj.get("type") {
        let type_matches = match expected_type {
            Value::String(expected) => matches_json_schema_type(expected, instance),
            Value::Array(types) => types
                .iter()
                .filter_map(Value::as_str)
                .any(|expected| matches_json_schema_type(expected, instance)),
            _ => true,
        };
        if !type_matches {
            let label = match expected_type {
                Value::String(expected) => expected.as_str(),
                _ => "union type",
            };
            return Some(format!(
                "schema type mismatch at {path}: expected {label}, got {}",
                json_type_name(instance)
            ));
        }
    }
    if let Some(const_val) = obj.get("const")
        && instance != const_val
    {
        return Some(format!("schema const constraint failed at {path}"));
    }
    if let Some(enum_vals) = obj.get("enum").and_then(Value::as_array)
        && !enum_vals.iter().any(|candidate| candidate == instance)
    {
        return Some(format!("schema enum constraint failed at {path}"));
    }
    match instance {
        Value::Object(map) => {
            if let Some(required) = obj.get("required").and_then(Value::as_array) {
                for req in required.iter().filter_map(Value::as_str) {
                    if !map.contains_key(req) {
                        return Some(format!("missing required property '{req}' at {path}"));
                    }
                }
            }
            let props = obj.get("properties").and_then(Value::as_object);
            if let Some(props) = props {
                for (prop_name, prop_schema) in props {
                    if let Some(prop_val) = map.get(prop_name)
                        && let Some(reason) = describe_schema_node(
                            root_schema,
                            prop_schema,
                            prop_val,
                            &format!("{path}/{prop_name}"),
                            depth + 1,
                        )
                    {
                        return Some(reason);
                    }
                }
            }
            if obj.get("additionalProperties") == Some(&Value::Bool(false)) {
                let allowed_len = map
                    .keys()
                    .filter(|key| props.is_some_and(|p| p.contains_key(*key)))
                    .count();
                if allowed_len < map.len() {
                    return Some(format!("unexpected additional property at {path}"));
                }
            }
        }
        Value::Array(items) => {
            if let Some(min_items) = obj.get("minItems").and_then(Value::as_u64)
                && (items.len() as u64) < min_items
            {
                return Some(format!(
                    "array length {} is less than minItems {min_items} at {path}",
                    items.len()
                ));
            }
            if let Some(max_items) = obj.get("maxItems").and_then(Value::as_u64)
                && (items.len() as u64) > max_items
            {
                return Some(format!(
                    "array length {} exceeds maxItems {max_items} at {path}",
                    items.len()
                ));
            }
            if let Some(item_schema) = obj.get("items") {
                for (idx, item) in items.iter().enumerate() {
                    if let Some(reason) = describe_schema_node(
                        root_schema,
                        item_schema,
                        item,
                        &format!("{path}/{idx}"),
                        depth + 1,
                    ) {
                        return Some(reason);
                    }
                }
            }
        }
        Value::String(text) => {
            let char_len = text.chars().count() as u64;
            if let Some(min_len) = obj.get("minLength").and_then(Value::as_u64)
                && char_len < min_len
            {
                return Some(format!("string shorter than minLength {min_len} at {path}"));
            }
            if let Some(max_len) = obj.get("maxLength").and_then(Value::as_u64)
                && char_len > max_len
            {
                return Some(format!("string exceeds maxLength {max_len} at {path}"));
            }
            if obj.get("pattern").is_some() {
                return Some(format!("string failed pattern constraint at {path}"));
            }
        }
        Value::Number(num) => {
            if let Some(val) = num.as_f64() {
                if let Some(min) = obj.get("minimum").and_then(Value::as_f64)
                    && val < min
                {
                    return Some(format!("number is less than minimum at {path}"));
                }
                if let Some(max) = obj.get("maximum").and_then(Value::as_f64)
                    && val > max
                {
                    return Some(format!("number exceeds maximum at {path}"));
                }
            }
        }
        _ => {}
    }
    Some(format!(
        "schema validation failed at {path} (got {})",
        json_type_name(instance)
    ))
}

fn matches_json_schema_type(expected: &str, value: &Value) -> bool {
    match expected {
        "null" => value.is_null(),
        "boolean" => value.is_boolean(),
        "integer" => {
            value.is_i64()
                || value.is_u64()
                || value
                    .as_f64()
                    .is_some_and(|n| n.is_finite() && n.fract() == 0.0)
        }
        "number" => value.is_number(),
        "string" => value.is_string(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        _ => true,
    }
}

#[derive(Clone, Debug)]
enum ClassItem {
    Single(char),
    Range(char, char),
    Digit(bool),
    Word(bool),
    Whitespace(bool),
}

impl ClassItem {
    fn matches(&self, ch: char, case_insensitive: bool) -> bool {
        match self {
            Self::Single(expected) => chars_equal(ch, *expected, case_insensitive),
            Self::Range(lo, hi) => {
                if case_insensitive {
                    let c = fold_char(ch);
                    let l = fold_char(*lo);
                    let h = fold_char(*hi);
                    (c >= l && c <= h) || (ch >= *lo && ch <= *hi)
                } else {
                    ch >= *lo && ch <= *hi
                }
            }
            Self::Digit(positive) => ch.is_ascii_digit() == *positive,
            Self::Word(positive) => (ch.is_ascii_alphanumeric() || ch == '_') == *positive,
            Self::Whitespace(positive) => ch.is_whitespace() == *positive,
        }
    }
}

#[derive(Clone, Debug)]
enum CharMatcher {
    AnyNonNewline,
    Single(char),
    Shorthand(ClassItem),
    Class {
        negated: bool,
        items: Vec<ClassItem>,
    },
}

impl CharMatcher {
    fn matches(&self, ch: char, case_insensitive: bool) -> bool {
        match self {
            Self::AnyNonNewline => ch != '\n',
            Self::Single(expected) => chars_equal(ch, *expected, case_insensitive),
            Self::Shorthand(item) => item.matches(ch, case_insensitive),
            Self::Class { negated, items } => {
                let any = items.iter().any(|item| item.matches(ch, case_insensitive));
                if *negated { !any } else { any }
            }
        }
    }
}

fn fold_char(ch: char) -> char {
    if ch.is_ascii() {
        ch.to_ascii_lowercase()
    } else {
        let mut lower = ch.to_lowercase();
        let first = lower.next().unwrap_or(ch);
        if lower.next().is_none() { first } else { ch }
    }
}

fn chars_equal(a: char, b: char, case_insensitive: bool) -> bool {
    if case_insensitive {
        fold_char(a) == fold_char(b)
    } else {
        a == b
    }
}

#[derive(Clone, Debug)]
enum RegexAst {
    Empty,
    AnchorStart,
    AnchorEnd,
    Matcher(CharMatcher),
    Seq(Vec<RegexAst>),
    Alt(Box<RegexAst>, Box<RegexAst>),
    Repeat {
        node: Box<RegexAst>,
        min: usize,
        max: Option<usize>,
    },
}

struct RegexParser {
    chars: Vec<char>,
    pos: usize,
}

impl RegexParser {
    fn new(pattern: &str) -> Self {
        Self {
            chars: pattern.chars().collect(),
            pos: 0,
        }
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn next(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.pos += 1;
        Some(ch)
    }

    fn parse_full(&mut self) -> Result<RegexAst> {
        let ast = self.parse_alt(0)?;
        if self.peek().is_some() {
            return Err(Error::Invalid(
                "unexpected closing delimiter in regex".into(),
            ));
        }
        Ok(ast)
    }

    fn parse_alt(&mut self, depth: usize) -> Result<RegexAst> {
        if depth > MAX_PARSE_DEPTH {
            return Err(Error::Invalid("regex nesting depth exceeded".into()));
        }
        let mut left = self.parse_seq(depth)?;
        while self.peek() == Some('|') {
            self.next();
            let right = self.parse_seq(depth)?;
            left = RegexAst::Alt(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_seq(&mut self, depth: usize) -> Result<RegexAst> {
        let mut items = Vec::new();
        while let Some(ch) = self.peek() {
            if ch == '|' || ch == ')' {
                break;
            }
            let atom = self.parse_atom(depth)?;
            let quantified = self.parse_quantifier(atom)?;
            items.push(quantified);
        }
        Ok(match items.len() {
            0 => RegexAst::Empty,
            1 => items.pop().unwrap_or(RegexAst::Empty),
            _ => RegexAst::Seq(items),
        })
    }

    fn parse_atom(&mut self, depth: usize) -> Result<RegexAst> {
        let Some(ch) = self.next() else {
            return Ok(RegexAst::Empty);
        };
        match ch {
            '^' => Ok(RegexAst::AnchorStart),
            '$' => Ok(RegexAst::AnchorEnd),
            '.' => Ok(RegexAst::Matcher(CharMatcher::AnyNonNewline)),
            '*' | '+' | '?' | '{' => {
                Err(Error::Invalid("quantifier has no target in regex".into()))
            }
            '(' => {
                if self.peek() == Some('?') {
                    self.next();
                    if self.next() != Some(':') {
                        return Err(Error::Invalid("unsupported group modifier in regex".into()));
                    }
                }
                let inner = self.parse_alt(depth + 1)?;
                if self.next() != Some(')') {
                    return Err(Error::Invalid("unclosed group in regex".into()));
                }
                Ok(inner)
            }
            '[' => self.parse_class(),
            '\\' => {
                let item = self.parse_escape()?;
                Ok(match item {
                    ClassItem::Single(lit) => RegexAst::Matcher(CharMatcher::Single(lit)),
                    other => RegexAst::Matcher(CharMatcher::Shorthand(other)),
                })
            }
            literal => Ok(RegexAst::Matcher(CharMatcher::Single(literal))),
        }
    }

    fn parse_escape(&mut self) -> Result<ClassItem> {
        let Some(esc) = self.next() else {
            return Err(Error::Invalid("trailing escape in regex".into()));
        };
        Ok(match esc {
            'd' => ClassItem::Digit(true),
            'D' => ClassItem::Digit(false),
            'w' => ClassItem::Word(true),
            'W' => ClassItem::Word(false),
            's' => ClassItem::Whitespace(true),
            'S' => ClassItem::Whitespace(false),
            'n' => ClassItem::Single('\n'),
            'r' => ClassItem::Single('\r'),
            't' => ClassItem::Single('\t'),
            '0' => ClassItem::Single('\0'),
            other if !other.is_ascii_alphanumeric() => ClassItem::Single(other),
            _ => {
                return Err(Error::Invalid(
                    "unsupported escape sequence in regex".into(),
                ));
            }
        })
    }

    fn parse_class(&mut self) -> Result<RegexAst> {
        let negated = if self.peek() == Some('^') {
            self.next();
            true
        } else {
            false
        };
        let mut items = Vec::new();
        let mut first = true;
        loop {
            let Some(ch) = self.next() else {
                return Err(Error::Invalid("unclosed character class in regex".into()));
            };
            if ch == ']' && !first {
                break;
            }
            first = false;
            let start_item = if ch == '\\' {
                self.parse_escape()?
            } else {
                ClassItem::Single(ch)
            };
            if let ClassItem::Single(lo) = start_item {
                if self.peek() == Some('-') && self.chars.get(self.pos + 1).copied() != Some(']') {
                    self.next();
                    let Some(end_raw) = self.next() else {
                        return Err(Error::Invalid(
                            "unclosed character class range in regex".into(),
                        ));
                    };
                    let end_item = if end_raw == '\\' {
                        self.parse_escape()?
                    } else {
                        ClassItem::Single(end_raw)
                    };
                    let ClassItem::Single(hi) = end_item else {
                        return Err(Error::Invalid(
                            "invalid character class range endpoint in regex".into(),
                        ));
                    };
                    if lo > hi {
                        return Err(Error::Invalid(
                            "descending character class range in regex".into(),
                        ));
                    }
                    items.push(ClassItem::Range(lo, hi));
                } else {
                    items.push(ClassItem::Single(lo));
                }
            } else {
                items.push(start_item);
            }
        }
        if items.is_empty() {
            return Err(Error::Invalid("empty character class in regex".into()));
        }
        Ok(RegexAst::Matcher(CharMatcher::Class { negated, items }))
    }

    fn parse_quantifier(&mut self, atom: RegexAst) -> Result<RegexAst> {
        let (min, max) = match self.peek() {
            Some('*') => {
                self.next();
                (0, None)
            }
            Some('+') => {
                self.next();
                (1, None)
            }
            Some('?') => {
                self.next();
                (0, Some(1))
            }
            Some('{') => {
                self.next();
                self.parse_braced_bounds()?
            }
            _ => return Ok(atom),
        };
        if matches!(atom, RegexAst::AnchorStart | RegexAst::AnchorEnd) {
            return Err(Error::Invalid("cannot quantify anchor in regex".into()));
        }
        // Optional lazy modifier (e.g. `.*?`) is equivalent for boolean existence matching.
        if self.peek() == Some('?') {
            self.next();
        }
        if matches!(self.peek(), Some('*' | '+' | '?' | '{')) {
            return Err(Error::Invalid("nested quantifier requires grouping".into()));
        }
        Ok(RegexAst::Repeat {
            node: Box::new(atom),
            min,
            max,
        })
    }

    fn parse_braced_bounds(&mut self) -> Result<(usize, Option<usize>)> {
        let min = self
            .parse_decimal()?
            .ok_or_else(|| Error::Invalid("invalid repetition lower bound in regex".into()))?;
        if min > MAX_REPEAT_BOUND {
            return Err(Error::Invalid("repetition bound exceeds limit".into()));
        }
        let max = if self.peek() == Some(',') {
            self.next();
            if self.peek() == Some('}') {
                None
            } else {
                let upper = self.parse_decimal()?.ok_or_else(|| {
                    Error::Invalid("invalid repetition upper bound in regex".into())
                })?;
                if upper > MAX_REPEAT_BOUND || upper < min {
                    return Err(Error::Invalid("invalid repetition range in regex".into()));
                }
                Some(upper)
            }
        } else {
            Some(min)
        };
        if self.next() != Some('}') {
            return Err(Error::Invalid("unclosed repetition quantifier".into()));
        }
        Ok((min, max))
    }

    fn parse_decimal(&mut self) -> Result<Option<usize>> {
        let mut value: usize = 0;
        let mut digits = 0usize;
        while let Some(ch) = self.peek() {
            let Some(digit) = ch.to_digit(10) else {
                break;
            };
            self.next();
            digits += 1;
            value = value
                .checked_mul(10)
                .and_then(|v| v.checked_add(digit as usize))
                .ok_or_else(|| Error::Invalid("repetition quantifier overflow".into()))?;
        }
        Ok((digits > 0).then_some(value))
    }
}

#[derive(Clone, Debug)]
enum NfaState {
    Accept,
    Jump(usize),
    Split(usize, usize),
    AnchorStart(usize),
    AnchorEnd(usize),
    Match { matcher: CharMatcher, out: usize },
}

/// Linear-time Thompson NFA regular expression matcher without backtracking.
#[derive(Clone, Debug)]
pub(crate) struct CompiledRegex {
    states: Vec<NfaState>,
    start: usize,
    accept: usize,
    case_insensitive: bool,
}

impl CompiledRegex {
    pub(crate) fn compile(pattern: &str, case_insensitive: bool) -> Result<Self> {
        if pattern.is_empty() {
            return Err(Error::Invalid("regex pattern cannot be empty".into()));
        }
        if pattern.len() > MAX_PATTERN_BYTES {
            return Err(Error::Invalid("regex pattern exceeds 4096 bytes".into()));
        }
        let mut parser = RegexParser::new(pattern);
        let ast = parser.parse_full()?;
        let mut states = vec![NfaState::Accept];
        let accept = 0;
        let start = build_nfa(&ast, accept, &mut states)?;
        Ok(Self {
            states,
            start,
            accept,
            case_insensitive,
        })
    }

    pub(crate) fn is_match(&self, text: &str) -> bool {
        let chars: Vec<char> = text.chars().collect();
        let n = chars.len();
        let num_states = self.states.len();
        let mut curr = vec![false; num_states];
        let mut next = vec![false; num_states];
        let mut stack = Vec::with_capacity(num_states);

        self.add_state(&mut curr, &mut stack, self.start, true, n == 0);
        if curr[self.accept] {
            return true;
        }
        for (idx, &ch) in chars.iter().enumerate() {
            next.fill(false);
            let next_at_start = false;
            let next_at_end = idx + 1 == n;
            for (state_idx, &active) in curr.iter().enumerate() {
                if !active {
                    continue;
                }
                if let NfaState::Match { matcher, out } = &self.states[state_idx]
                    && matcher.matches(ch, self.case_insensitive)
                {
                    self.add_state(&mut next, &mut stack, *out, next_at_start, next_at_end);
                }
            }
            self.add_state(
                &mut next,
                &mut stack,
                self.start,
                next_at_start,
                next_at_end,
            );
            if next[self.accept] {
                return true;
            }
            std::mem::swap(&mut curr, &mut next);
        }
        curr[self.accept]
    }

    fn add_state(
        &self,
        set: &mut [bool],
        stack: &mut Vec<usize>,
        initial: usize,
        at_start: bool,
        at_end: bool,
    ) {
        if set[initial] {
            return;
        }
        set[initial] = true;
        stack.push(initial);
        while let Some(idx) = stack.pop() {
            match &self.states[idx] {
                NfaState::Jump(target) => {
                    if !set[*target] {
                        set[*target] = true;
                        stack.push(*target);
                    }
                }
                NfaState::Split(left, right) => {
                    for &target in &[*left, *right] {
                        if !set[target] {
                            set[target] = true;
                            stack.push(target);
                        }
                    }
                }
                NfaState::AnchorStart(target) if at_start && !set[*target] => {
                    set[*target] = true;
                    stack.push(*target);
                }
                NfaState::AnchorEnd(target) if at_end && !set[*target] => {
                    set[*target] = true;
                    stack.push(*target);
                }
                _ => {}
            }
        }
    }
}

fn push_state(states: &mut Vec<NfaState>, state: NfaState) -> Result<usize> {
    if states.len() >= MAX_NFA_STATES {
        return Err(Error::Invalid(
            "regex complexity exceeds state limit".into(),
        ));
    }
    let idx = states.len();
    states.push(state);
    Ok(idx)
}

fn build_nfa(ast: &RegexAst, out: usize, states: &mut Vec<NfaState>) -> Result<usize> {
    match ast {
        RegexAst::Empty => Ok(out),
        RegexAst::AnchorStart => push_state(states, NfaState::AnchorStart(out)),
        RegexAst::AnchorEnd => push_state(states, NfaState::AnchorEnd(out)),
        RegexAst::Matcher(matcher) => push_state(
            states,
            NfaState::Match {
                matcher: matcher.clone(),
                out,
            },
        ),
        RegexAst::Seq(items) => {
            let mut next = out;
            for item in items.iter().rev() {
                next = build_nfa(item, next, states)?;
            }
            Ok(next)
        }
        RegexAst::Alt(left, right) => {
            let l_entry = build_nfa(left, out, states)?;
            let r_entry = build_nfa(right, out, states)?;
            push_state(states, NfaState::Split(l_entry, r_entry))
        }
        RegexAst::Repeat { node, min, max } => {
            let tail = match max {
                None => {
                    let split_idx = push_state(states, NfaState::Jump(out))?;
                    let body_entry = build_nfa(node, split_idx, states)?;
                    states[split_idx] = NfaState::Split(body_entry, out);
                    split_idx
                }
                Some(upper) => {
                    let mut next = out;
                    let optional_copies = upper.saturating_sub(*min);
                    for _ in 0..optional_copies {
                        let body_entry = build_nfa(node, next, states)?;
                        next = push_state(states, NfaState::Split(body_entry, next))?;
                    }
                    next
                }
            };
            let mut entry = tail;
            for _ in 0..*min {
                entry = build_nfa(node, entry, states)?;
            }
            Ok(entry)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eval::{CaseStatus, EvalScore, ExperimentCase};
    use serde_json::json;

    #[test]
    fn regex_nfa_handles_anchors_classes_quantifiers_and_pathological_inputs() {
        let re = CompiledRegex::compile(r"^item-[0-9]{2,4}: (?:ok|pass)+$", true).unwrap();
        assert!(re.is_match("ITEM-42: okPASS"));
        assert!(!re.is_match("prefix item-42: ok"));
        assert!(!re.is_match("item-4: ok"));
        assert!(!re.is_match("item-42: fail"));

        let redos = CompiledRegex::compile("(a+)+b", false).unwrap();
        let long = "a".repeat(2000) + "c";
        assert!(!redos.is_match(&long));

        let lazy = CompiledRegex::compile(r"start.*?end", false).unwrap();
        assert!(lazy.is_match("xx start middle end yy"));
        assert!(CompiledRegex::compile("[", false).is_err());
        assert!(CompiledRegex::compile("", false).is_err());
    }

    #[test]
    fn similarity_metrics_return_continuous_unit_interval_scores() {
        assert_eq!(
            compute_similarity(SimilarityMetric::Levenshtein, "kitten", "kitten"),
            1.0
        );
        let lev = compute_similarity(SimilarityMetric::Levenshtein, "kitten", "sitting");
        assert!((lev - 4.0 / 7.0).abs() < 1e-9);

        let jaccard = compute_similarity(
            SimilarityMetric::TokenJaccard,
            "the quick brown fox",
            "the fast brown fox",
        );
        assert!((jaccard - 0.6).abs() < 1e-9);

        let jw = compute_similarity(SimilarityMetric::JaroWinkler, "martha", "marhta");
        assert!((jw - 173.0 / 180.0).abs() < 1e-9);
    }

    #[test]
    fn json_match_supports_subsets_pointers_and_numeric_tolerance() {
        let out = json!({"meta": {"latency": 1.004, "extra": "ignored"}, "tag": "v1"});
        let res = evaluate_json_match(
            &out,
            &json!({"latency": 1.0}),
            Some("/meta"),
            true,
            Some(0.01),
        );
        assert_eq!(
            res,
            ScorerOutcome::Score {
                value: 1.0,
                reason: Some("JSON matched expected structure".into()),
            }
        );

        let strict = evaluate_json_match(
            &out,
            &json!({"latency": 1.0}),
            Some("/meta"),
            false,
            Some(0.01),
        );
        assert!(matches!(strict, ScorerOutcome::Score { value, .. } if value == 0.0));
    }

    #[test]
    fn schema_mismatch_reason_never_echoes_secret_values_or_keys() {
        let schema = json!({
            "type": "object",
            "required": ["count"],
            "properties": { "count": { "type": "integer" } },
            "additionalProperties": false
        });
        let reason_type =
            describe_schema_mismatch(&schema, &json!({"count": "super-secret-value"}));
        assert!(!reason_type.contains("super-secret-value"));
        assert!(reason_type.contains("/count"));

        let reason_extra =
            describe_schema_mismatch(&schema, &json!({"count": 1, "secret_key_token": "secret"}));
        assert!(!reason_extra.contains("secret_key_token"));
        assert!(!reason_extra.contains("secret"));
    }

    #[test]
    fn trajectory_and_comparison_summary_compute_exact_ratios_and_deltas() {
        let exact = score_tool_sequence(
            &["read".into(), "edit".into()],
            &["read".into(), "search".into(), "edit".into()],
            true,
        );
        assert!(
            matches!(exact, ScorerOutcome::Score { value, .. } if (value - 2.0 / 3.0).abs() < 1e-9)
        );

        let unordered = score_tool_sequence(
            &["edit".into(), "read".into()],
            &["read".into(), "edit".into()],
            false,
        );
        assert!(matches!(unordered, ScorerOutcome::Score { value, .. } if value == 1.0));

        let make_case = |id: &str, val: f64| ExperimentCase {
            case_id: id.into(),
            thread_id: "t".into(),
            run_id: Some("r".into()),
            input: Value::Null,
            expected: Value::Null,
            output: Some(Value::Null),
            error: None,
            status: CaseStatus::Completed,
            scores: vec![EvalScore {
                scorer_id: "sim".into(),
                scorer_version: "1".into(),
                value: val,
                reason: None,
                judge_run_id: None,
            }],
            scorer_errors: vec![],
            not_scorable: vec![],
            judge_runs: vec![],
        };
        let comp = ExperimentComparison::new(vec![
            CaseComparison {
                case_id: "c1".into(),
                baseline: Some(make_case("c1", 0.4)),
                candidate: Some(make_case("c1", 0.8)),
            },
            CaseComparison {
                case_id: "c2".into(),
                baseline: Some(make_case("c2", 0.6)),
                candidate: Some(make_case("c2", 0.6)),
            },
        ]);
        let summary = comp.summary();
        let stats = &summary["sim"];
        assert!((stats.mean_baseline.unwrap() - 0.5).abs() < 1e-9);
        assert!((stats.mean_candidate.unwrap() - 0.7).abs() < 1e-9);
        assert!((stats.delta.unwrap() - 0.2).abs() < 1e-9);
        assert_eq!(stats.improved_cases, 1);
        assert_eq!(stats.regressed_cases, 0);
        assert_eq!(stats.unchanged_cases, 1);
    }
}
