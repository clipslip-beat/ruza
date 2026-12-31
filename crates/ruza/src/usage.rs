//! Token and cost totals of a run, summed from its stored events.
use std::collections::{HashMap, HashSet, VecDeque};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::Row;

use crate::{
    Error, Event, EventKind, Result, Runtime,
    delegation::{AgentAddress, ChildInvocation},
    runtime::decode,
};

/// Summed tokens and cost of a set of model calls.
///
/// A counter the provider did not report adds nothing, so the sums are lower bounds whenever
/// `unreported_calls` or `unpriced_calls` is above zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UsageTotals {
    /// Model calls started, including failed ones and one still in progress. A call that was
    /// retried or handed to a fallback model counts once.
    pub calls: u64,
    /// Replies reused from the [response cache](crate::ResponseCache) instead of calling a model;
    /// they are not part of `calls` and used no tokens.
    #[serde(default)]
    pub cached_calls: u64,
    /// Calls without a reported input or output token count.
    pub unreported_calls: u64,
    /// All input tokens, cached ones included.
    pub input_tokens: u64,
    /// The part of `input_tokens` read from the provider's prompt cache.
    pub cached_input_tokens: u64,
    /// The part of `input_tokens` written to the provider's prompt cache.
    pub cache_write_tokens: u64,
    /// All output tokens, reasoning included.
    pub output_tokens: u64,
    /// The part of `output_tokens` spent on reasoning.
    pub reasoning_tokens: u64,
    /// Cost in US dollars, or `None` when no call has a known price. It is the provider's own
    /// figure when it reports one, otherwise an estimate from public list prices, not a bill.
    pub cost_usd: Option<f64>,
    /// Calls whose price is unknown, or known only for some of their tokens.
    pub unpriced_calls: u64,
}

impl UsageTotals {
    /// Adds one model call; `usage` is what its finish event stored, if it has one.
    fn record(&mut self, usage: Option<&Value>) {
        let count = |key: &str| usage.and_then(|usage| usage.get(key)?.as_u64());
        let (input, output) = (count("input_tokens"), count("output_tokens"));
        let cost = usage.and_then(|usage| usage.get("cost"));
        let price = cost
            .and_then(|cost| cost.get("total")?.as_f64())
            .filter(|price| price.is_finite() && *price >= 0.0);
        let partly_priced = cost.and_then(|cost| cost.get("incomplete")?.as_bool()) == Some(true);
        self.add(&Self {
            calls: 1,
            cached_calls: 0,
            unreported_calls: u64::from(input.is_none() || output.is_none()),
            input_tokens: input.unwrap_or(0),
            cached_input_tokens: count("cached_input_tokens").unwrap_or(0),
            cache_write_tokens: count("cache_creation_input_tokens").unwrap_or(0),
            output_tokens: output.unwrap_or(0),
            reasoning_tokens: count("reasoning_tokens").unwrap_or(0),
            cost_usd: price,
            unpriced_calls: u64::from(price.is_none() || partly_priced),
        });
    }

    fn add(&mut self, other: &Self) {
        for (sum, value) in [
            (&mut self.calls, other.calls),
            (&mut self.cached_calls, other.cached_calls),
            (&mut self.unreported_calls, other.unreported_calls),
            (&mut self.input_tokens, other.input_tokens),
            (&mut self.cached_input_tokens, other.cached_input_tokens),
            (&mut self.cache_write_tokens, other.cache_write_tokens),
            (&mut self.output_tokens, other.output_tokens),
            (&mut self.reasoning_tokens, other.reasoning_tokens),
            (&mut self.unpriced_calls, other.unpriced_calls),
        ] {
            *sum = sum.saturating_add(value);
        }
        if let Some(price) = other.cost_usd {
            self.cost_usd = Some(self.cost_usd.unwrap_or(0.0) + price);
        }
    }
}

/// Totals of one model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ModelUsage {
    /// `provider/model`, or `None` for calls stored before the model name was recorded.
    pub model: Option<String>,
    #[serde(flatten)]
    pub totals: UsageTotals,
}

/// Totals of the model calls one run made itself.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RunUsageEntry {
    pub run_id: crate::RunId,
    /// The run that delegated or started this one, or that it reviewed or summarized; `None` for
    /// the requested run.
    pub parent_run_id: Option<crate::RunId>,
    #[serde(flatten)]
    pub totals: UsageTotals,
}

/// What a run and the runs it started on this machine used.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RunUsage {
    pub run_id: crate::RunId,
    /// The requested run together with its delegated and background runs, at any depth, and the
    /// model runs that reviewed their inputs or summarized their steps.
    pub total: UsageTotals,
    /// `total` split by the model that answered, in order of first use.
    pub models: Vec<ModelUsage>,
    /// `total` split by run; the requested run comes first.
    pub runs: Vec<RunUsageEntry>,
    /// Delegations to other machines, whose usage is not included.
    pub remote_children: u64,
}

impl Runtime {
    /// Sums the tokens and cost of a run and of the runs it started on this machine.
    ///
    /// Works at any time, also while the run is active and for runs without a budget. Background
    /// work that belongs to the thread, such as summaries of finished runs, is not included.
    pub async fn get_run_usage(&self, run_id: &crate::RunId) -> Result<RunUsage> {
        // One read transaction, so that parents and children come from the same moment.
        let mut tx = self.inner.pool.begin().await?;
        if sqlx::query("SELECT id FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
        {
            return Err(Error::NotFound("run does not exist".into()));
        }
        let mut usage = RunUsage {
            run_id: run_id.to_owned(),
            total: UsageTotals::default(),
            models: Vec::new(),
            runs: Vec::new(),
            remote_children: 0,
        };
        let mut seen = HashSet::from([run_id.to_owned()]);
        let mut queue = VecDeque::from([(run_id.to_owned(), None)]);
        while let Some((id, parent_run_id)) = queue.pop_front() {
            let mut totals = UsageTotals::default();
            for (model, call) in model_calls(&mut tx, &id).await? {
                totals.add(&call);
                match usage.models.iter_mut().find(|entry| entry.model == model) {
                    Some(entry) => entry.totals.add(&call),
                    None => usage.models.push(ModelUsage {
                        model,
                        totals: call,
                    }),
                }
            }
            usage.total.add(&totals);

            let mut children: Vec<crate::RunId> = Vec::new();
            for row in sqlx::query(
                "SELECT data FROM child_invocations WHERE parent_run_id=? ORDER BY rowid",
            )
            .bind(&id)
            .fetch_all(&mut *tx)
            .await?
            {
                let child: ChildInvocation = decode(row.get(0))?;
                if matches!(child.request.binding.address, AgentAddress::Remote { .. }) {
                    usage.remote_children += 1;
                } else if let Some(receipt) = child.snapshot.and_then(|snapshot| snapshot.receipt) {
                    children.push(receipt.child_run_id);
                }
            }
            children.extend(
                sqlx::query_scalar::<_, crate::RunId>(
                    "SELECT t.run_id FROM background_tasks b JOIN tasks t ON t.id=b.task_id WHERE b.parent_run_id=? AND t.run_id IS NOT NULL ORDER BY b.rowid",
                )
                .bind(&id)
                .fetch_all(&mut *tx)
                .await?,
            );
            // The sorted index on request IDs holds all helpers of this run between two bounds.
            let helpers = crate::agent::helper::request_prefix(&id);
            children.extend(
                sqlx::query_scalar::<_, crate::RunId>(
                    "SELECT id FROM runs WHERE request_id>=? AND request_id<? ORDER BY rowid",
                )
                .bind(&helpers)
                .bind(format!("{helpers}~"))
                .fetch_all(&mut *tx)
                .await?,
            );
            for child in children {
                if seen.insert(child.clone()) {
                    queue.push_back((child, Some(id.clone())));
                }
            }
            usage.runs.push(RunUsageEntry {
                run_id: id,
                parent_run_id,
                totals,
            });
        }
        Ok(usage)
    }
}

/// The model calls of one run in the order they started, each with its model name.
async fn model_calls(
    db: &mut sqlx::SqliteConnection,
    run_id: &crate::RunId,
) -> Result<Vec<(Option<String>, UsageTotals)>> {
    let rows = sqlx::query(
        "SELECT data FROM events WHERE run_id=? AND json_extract(data,'$.type') IN (?,?) ORDER BY seq",
    )
    .bind(run_id)
    .bind(EventKind::StepStart.as_str())
    .bind(EventKind::StepFinish.as_str())
    .fetch_all(db)
    .await?;
    let mut calls: Vec<(Option<String>, Option<Value>, bool)> = Vec::new();
    let mut attempts: HashMap<String, usize> = HashMap::new();
    for row in rows {
        let mut event: Event = decode(row.get(0))?;
        let attempt = event.payload["attempt_id"].as_str().map(str::to_owned);
        let known = attempt.as_ref().and_then(|id| attempts.get(id)).copied();
        let index = known.unwrap_or_else(|| {
            calls.push((None, None, false));
            if let Some(id) = attempt {
                attempts.insert(id, calls.len() - 1);
            }
            calls.len() - 1
        });
        if let Some(model) = event.payload["model"].as_str() {
            calls[index].0 = Some(model.to_owned());
        }
        if event.kind() == Some(EventKind::StepFinish) {
            calls[index].1 = Some(event.payload["usage"].take());
            calls[index].2 = event.payload["cached"] == true;
        }
    }
    Ok(calls
        .into_iter()
        .map(|(model, usage, cached)| {
            let mut totals = UsageTotals::default();
            if cached {
                totals.cached_calls = 1;
            } else {
                totals.record(usage.as_ref());
            }
            (model, totals)
        })
        .collect())
}

/// Dollars spent by the runs sharing a budget, and how many answered calls lack a complete price.
/// Calls that failed without a usage report are left out, as they are for token budgets.
pub(crate) async fn budget_cost(
    db: &mut sqlx::SqliteConnection,
    root_run_id: &crate::RunId,
) -> Result<(f64, i64)> {
    let row = sqlx::query(
        "SELECT TOTAL(json_extract(e.data,'$.payload.usage.cost.total')),
                COUNT(*) FILTER (WHERE json_extract(e.data,'$.payload.usage.cost.total') IS NULL
                                 OR json_extract(e.data,'$.payload.usage.cost.incomplete'))
         FROM run_budget_members m JOIN events e ON e.run_id=m.run_id
         WHERE m.root_run_id=? AND json_extract(e.data,'$.type')=?
           AND json_type(e.data,'$.payload.usage')='object'",
    )
    .bind(root_run_id)
    .bind(EventKind::StepFinish.as_str())
    .fetch_one(db)
    .await?;
    Ok((row.get(0), row.get(1)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn missing_counters_and_prices_are_counted_instead_of_read_as_zero() {
        let mut totals = UsageTotals::default();
        totals.record(None);
        totals.record(Some(&Value::Null));
        totals.record(Some(&json!({"input_tokens": 10})));
        assert_eq!((totals.calls, totals.unreported_calls), (3, 3));
        assert_eq!(totals.input_tokens, 10);
        assert_eq!((totals.cost_usd, totals.unpriced_calls), (None, 3));

        // A price for only some of the tokens is a lower bound.
        totals.record(Some(&json!({
            "input_tokens": 1, "output_tokens": 2,
            "cost": {"total": 0.5, "incomplete": true},
        })));
        totals.record(Some(&json!({
            "input_tokens": 1, "output_tokens": 2, "cost": {"total": 0.25},
        })));
        assert_eq!((totals.calls, totals.unreported_calls), (5, 3));
        assert_eq!((totals.cost_usd, totals.unpriced_calls), (Some(0.75), 4));
    }

    #[test]
    fn sums_saturate_and_ignore_impossible_prices() {
        let mut totals = UsageTotals::default();
        for _ in 0..2 {
            totals.record(Some(&json!({
                "input_tokens": u64::MAX, "output_tokens": 1, "cost": {"total": -1.0},
            })));
        }
        assert_eq!(totals.input_tokens, u64::MAX);
        assert_eq!((totals.cost_usd, totals.unpriced_calls), (None, 2));
    }
}
