use crate::{AgentModel, DefinitionKind, DefinitionRef, Error, ModelRef, Registry, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::HashSet, sync::Arc};

/// Chooses an optional model override and the subset of registered tools for a direct Agent run.
/// A missing field keeps the Agent's configured value.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSelection {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<String>>,
}

type Select = dyn Fn(&Value) -> Result<AgentSelection> + Send + Sync;

#[derive(Clone)]
pub(crate) struct AgentSelector {
    allowed_models: HashSet<ModelRef>,
    select: Arc<Select>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct FrozenAgentSelection {
    model: Option<(ModelRef, Value)>,
    pub(crate) tools: Option<Vec<String>>,
}

impl Registry {
    /// Registers a pure selector for an exact static Agent version.
    ///
    /// The selector receives private request context, which can contain caller input. It can
    /// choose only from the host's model allowlist and the Agent's existing tool bindings.
    /// The selected result is frozen before execution. Retries and restarts do not rerun it.
    pub fn register_agent_selector<F>(
        &mut self,
        agent: DefinitionRef,
        models: impl IntoIterator<Item = ModelRef>,
        select: F,
    ) -> Result<()>
    where
        F: Fn(&Value) -> Result<AgentSelection> + Send + Sync + 'static,
    {
        if agent.kind != DefinitionKind::Agent
            || self.agent_version(&agent.id, &agent.version).is_none()
            || crate::memory::observations::semantic::is_internal_agent(&agent.id)
        {
            return Err(Error::Invalid(
                "selector requires a registered Agent version".into(),
            ));
        }
        let allowed_models: HashSet<_> = models.into_iter().collect();
        if allowed_models
            .iter()
            .any(|reference| self.model_version(reference).is_none())
        {
            return Err(Error::Invalid("selector model is not registered".into()));
        }
        let key = (agent.id, agent.version);
        if self.agent_selectors.contains_key(&key) {
            return Err(Error::Conflict("Agent already has a selector".into()));
        }
        self.agent_selectors.insert(
            key,
            AgentSelector {
                allowed_models,
                select: Arc::new(select),
            },
        );
        Ok(())
    }

    pub(crate) fn select_agent_execution(
        &self,
        agent: &DefinitionRef,
        request_context: &Value,
    ) -> Result<Option<FrozenAgentSelection>> {
        let Some(selector) = self
            .agent_selectors
            .get(&(agent.id.clone(), agent.version.clone()))
        else {
            return Ok(None);
        };
        let selected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (selector.select)(request_context)
        }))
        .ok()
        .and_then(Result::ok)
        .ok_or_else(|| Error::Invalid("Agent execution selection failed".into()))?;
        if let Some(tools) = &selected.tools {
            let bindings = self.agent_bindings(&agent.id, &agent.version)?;
            let unique: HashSet<_> = tools.iter().collect();
            if unique.len() != tools.len() || tools.iter().any(|id| !bindings.contains_key(id)) {
                return Err(Error::Invalid(
                    "selector returned an unavailable tool".into(),
                ));
            }
        }
        let model = selected
            .model
            .map(|reference| {
                if !selector.allowed_models.contains(&reference) {
                    return Err(Error::Invalid(
                        "selector model is outside its allowlist".into(),
                    ));
                }
                let model = self.model_version(&reference).ok_or_else(|| {
                    Error::Conflict("selected model version is unavailable".into())
                })?;
                Ok((reference, super::agent_model_snapshot(model)))
            })
            .transpose()?;
        Ok(Some(FrozenAgentSelection {
            model,
            tools: selected.tools,
        }))
    }

    pub(crate) fn restore_selected_model(
        &self,
        selection: &FrozenAgentSelection,
    ) -> Result<Option<AgentModel>> {
        let Some((reference, snapshot)) = &selection.model else {
            return Ok(None);
        };
        let model = self
            .model_version(reference)
            .ok_or_else(|| Error::Conflict("selected model version is unavailable".into()))?;
        if super::agent_model_snapshot(model) != *snapshot {
            return Err(Error::Conflict("selected model definition changed".into()));
        }
        Ok(Some(model.clone()))
    }
}
