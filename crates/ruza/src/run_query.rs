//! Finding runs by request ID or by filter, one page at a time.

use crate::runtime::{decode, project_run};
use crate::{Error, Result, Run, RunId, RunStatus, Runtime, Target, ThreadId};
use sqlx::{QueryBuilder, Row, Sqlite};

/// Which runs [`Runtime::run_page`] returns; the default selects all of them.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RunFilter {
    /// Only runs on threads of this resource, often a user.
    pub resource_id: Option<String>,
    pub thread_id: Option<ThreadId>,
    /// Only runs of this agent, workflow or tool; of any version unless the target names one.
    pub target: Option<Target>,
    /// Only runs in one of these states; empty means any.
    pub statuses: Vec<RunStatus>,
    /// Only runs that changed at or after this RFC 3339 time.
    pub updated_since: Option<String>,
}

/// Runs in order of their last change, the latest first.
#[derive(Clone, Debug, PartialEq)]
pub struct RunPage {
    pub runs: Vec<Run>,
    /// How many runs match the filter on all pages.
    pub total: u64,
    /// Pass this to [`Runtime::run_page`] for the next page; `None` on the last one.
    pub next_cursor: Option<String>,
}

fn select(columns: &str, filter: &RunFilter) -> Result<QueryBuilder<Sqlite>> {
    let mut query = QueryBuilder::new(format!(
        "SELECT {columns} FROM runs r JOIN threads t ON t.id=r.thread_id \
         WHERE json_extract(t.data,'$.resource_id') NOT GLOB 'obsjob:*' \
         AND NOT EXISTS (SELECT 1 FROM agent_previews p WHERE p.thread_id=r.thread_id)"
    ));
    if let Some(resource) = &filter.resource_id {
        query
            .push(" AND json_extract(t.data,'$.resource_id')=")
            .push_bind(resource.clone());
    }
    if let Some(thread) = &filter.thread_id {
        query
            .push(" AND r.thread_id=")
            .push_bind(thread.to_string());
    }
    if let Some(target) = &filter.target {
        let kind = serde_json::to_value(&target.kind)?;
        query
            .push(" AND json_extract(r.data,'$.target.kind')=")
            .push_bind(kind.as_str().map(str::to_owned))
            .push(" AND json_extract(r.data,'$.target.id')=")
            .push_bind(target.id.clone());
        if let Some(version) = &target.version {
            query
                .push(" AND json_extract(r.data,'$.target.version')=")
                .push_bind(version.clone());
        }
    }
    if !filter.statuses.is_empty() {
        query
            .push(" AND json_extract(r.data,'$.status') IN (SELECT value FROM json_each(")
            .push_bind(serde_json::to_string(&filter.statuses)?)
            .push("))");
    }
    if let Some(since) = &filter.updated_since {
        // Compared as text, so it must be written the way runs store their times.
        let since = chrono::DateTime::parse_from_rfc3339(since)
            .map_err(|_| Error::Invalid("updated_since must be an RFC 3339 time".into()))?;
        query
            .push(" AND json_extract(r.data,'$.updated_at')>=")
            .push_bind(since.to_utc().to_rfc3339());
    }
    Ok(query)
}

impl Runtime {
    /// The run that was started with this request ID.
    pub async fn find_run(&self, request_id: &str) -> Result<Option<Run>> {
        let id: Option<RunId> = sqlx::query_scalar("SELECT id FROM runs WHERE request_id=?")
            .bind(request_id)
            .fetch_optional(&self.inner.pool)
            .await?;
        match id {
            Some(id) => self.get_run(&id).await.map(Some),
            None => Ok(None),
        }
    }

    /// One page of the runs that match `filter`; `limit` is 1 to 200. A run that changes between
    /// two calls moves to the front, so it can be missing from later pages.
    pub async fn run_page(
        &self,
        filter: &RunFilter,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<RunPage> {
        if !(1..=200).contains(&limit) {
            return Err(Error::Invalid("run page limit must be 1 to 200".into()));
        }
        let after = cursor
            .map(|cursor| {
                cursor
                    .split_once('|')
                    .ok_or_else(|| Error::Invalid("invalid run cursor".into()))
            })
            .transpose()?;
        let mut tx = self.inner.pool.begin().await?;
        let total: i64 = select("count(*)", filter)?
            .build_query_scalar()
            .fetch_one(&mut *tx)
            .await?;
        let mut query = select("r.data", filter)?;
        if let Some((updated_at, id)) = after {
            query
                .push(" AND (json_extract(r.data,'$.updated_at'),r.id)<(")
                .push_bind(updated_at)
                .push(",")
                .push_bind(id)
                .push(")");
        }
        query
            .push(" ORDER BY json_extract(r.data,'$.updated_at') DESC,r.id DESC LIMIT ")
            .push_bind(i64::from(limit) + 1);
        let rows = query.build().fetch_all(&mut *tx).await?;
        let more = rows.len() > limit as usize;
        let mut runs = Vec::with_capacity(rows.len());
        for row in rows.iter().take(limit as usize) {
            let mut run: Run = decode(row.get(0))?;
            project_run(&mut tx, &mut run).await?;
            runs.push(run);
        }
        tx.commit().await?;
        let next_cursor = runs
            .last()
            .filter(|_| more)
            .map(|run| format!("{}|{}", run.updated_at, run.id));
        Ok(RunPage {
            runs,
            total: total as u64,
            next_cursor,
        })
    }
}
