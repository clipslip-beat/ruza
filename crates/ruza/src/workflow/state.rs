//! Business state is independent of node I/O; writes commit atomically with tool results, and CAS conflicts never rerun closures.
use crate::{Error, Result, ToolContext};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::sync::{Arc, Mutex};

/// Initial business state and constraints frozen in the workflow definition.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkflowStateDefinition {
    pub initial: Value,
    pub schema: Value,
}
impl WorkflowStateDefinition {
    pub(crate) fn validate(&self) -> Result<()> {
        crate::schema::validate(&self.schema, &self.initial)
    }
}

/// Business state snapshot at the time a single step is dispatched.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkflowState<S> {
    pub revision: u64,
    pub value: S,
}

/// Typed step context; state mutations commit atomically with the step result only after the step returns successfully.
///
/// Parallel steps perform CAS against their respective dispatch snapshots. On conflict, completed tool results are preserved and the workflow terminates
/// without automatically re-executing closures; a local `set_state` success must never be treated as a durable commit.
pub struct StepContext<S> {
    tool: ToolContext,
    state: WorkflowState<S>,
}
impl<S: DeserializeOwned> StepContext<S> {
    pub fn from_tool_context(tool: ToolContext) -> Result<Self> {
        let access = tool
            .workflow_state
            .as_ref()
            .ok_or_else(|| Error::Invalid("step has no independent business state configured or does not belong to a workflow tool".into()))?;
        let state = WorkflowState {
            revision: access.revision,
            value: serde_json::from_value(access.value.clone())?,
        };
        Ok(Self { tool, state })
    }
    pub fn state(&self) -> &WorkflowState<S> {
        &self.state
    }
    pub fn tool_context(&self) -> &ToolContext {
        &self.tool
    }
}
impl<S: Serialize + DeserializeOwned> StepContext<S> {
    /// Buffers a single state replacement; duplicate writes, stale versions, and invalid values all fail explicitly.
    pub fn set_state(&mut self, expected_revision: u64, value: S) -> Result<()> {
        let access = self
            .tool
            .workflow_state
            .as_ref()
            .ok_or_else(|| Error::Invalid("missing business state".into()))?;
        if expected_revision != access.revision {
            return Err(Error::Conflict("workflow state version conflict".into()));
        }
        let encoded = serde_json::to_value(&value)?;
        crate::schema::validate(&access.schema, &encoded)?;
        let mut pending = access
            .pending
            .lock()
            .map_err(|_| Error::Internal("workflow state lock poisoned".into()))?;
        if pending.is_some() {
            return Err(Error::Conflict(
                "only one state replacement is allowed per step".into(),
            ));
        }
        *pending = Some(encoded);
        self.state.value = value;
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct StateAccess {
    scope_key: String,
    revision: u64,
    value: Value,
    schema: Value,
    pending: Arc<Mutex<Option<Value>>>,
}

pub(crate) async fn state_access_for_context(
    db: &mut sqlx::SqliteConnection,
    run_id: &crate::RunId,
    scope: Option<&(String, WorkflowStateDefinition)>,
) -> Result<Option<StateAccess>> {
    let Some((scope_key, definition)) = scope else {
        return Ok(None);
    };
    definition.validate()?;
    sqlx::query(
        "INSERT OR IGNORE INTO workflow_states(run_id,scope_key,revision,value) VALUES (?,?,0,?)",
    )
    .bind(run_id)
    .bind(scope_key)
    .bind(serde_json::to_string(&definition.initial)?)
    .execute(&mut *db)
    .await?;
    let (revision, value): (i64, String) =
        sqlx::query_as("SELECT revision,value FROM workflow_states WHERE run_id=? AND scope_key=?")
            .bind(run_id)
            .bind(scope_key)
            .fetch_one(db)
            .await?;
    let value = serde_json::from_str(&value)?;
    crate::schema::validate(&definition.schema, &value)?;
    Ok(Some(StateAccess {
        scope_key: scope_key.clone(),
        revision: u64::try_from(revision)
            .map_err(|_| Error::Conflict("invalid workflow state version".into()))?,
        value,
        schema: definition.schema.clone(),
        pending: Arc::new(Mutex::new(None)),
    }))
}
impl StateAccess {
    /// Returning `false` indicates only a CAS conflict; the caller must persist known results and terminate orchestration rather than retrying the executed step.
    pub(crate) async fn commit(
        &self,
        db: &mut sqlx::SqliteConnection,
        run_id: &crate::RunId,
    ) -> Result<bool> {
        let pending = self
            .pending
            .lock()
            .map_err(|_| Error::Internal("workflow state lock poisoned".into()))?
            .clone();
        let Some(value) = pending else {
            return Ok(true);
        };
        let revision = i64::try_from(self.revision)
            .map_err(|_| Error::Conflict("workflow state version limit exceeded".into()))?;
        if revision == i64::MAX {
            return Ok(false);
        }
        let result = sqlx::query("UPDATE workflow_states SET revision=revision+1,value=? WHERE run_id=? AND scope_key=? AND revision=?")
            .bind(serde_json::to_string(&value)?).bind(run_id).bind(&self.scope_key).bind(revision).execute(db).await?;
        Ok(result.rows_affected() == 1)
    }
}
