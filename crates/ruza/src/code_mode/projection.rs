use crate::processors::{ProcessorContext, ProcessorRef};
use crate::{Result, Runtime};
use serde_json::Value;

impl Runtime {
    // Live completion and reconciliation must apply the same disclosure policy.
    pub(super) fn project_code_mode_result(
        &self,
        tool: &crate::registry::Tool,
        context: &ProcessorContext,
        processors: &[ProcessorRef],
        output: Value,
        limit: usize,
    ) -> Result<Value> {
        if serde_json::to_vec(&output)?.len() > limit {
            return Err(crate::Error::Invalid(
                "tool output exceeds the result limit".into(),
            ));
        }
        crate::schema::validate(&tool.definition.output_schema, &output).map_err(|_| {
            crate::Error::Invalid("output does not match the tool's result schema".into())
        })?;
        let output = self
            .inner
            .registry
            .processors
            .process_bounded(context, processors, output, limit)?;
        let output = if tool.model_output_formatter.is_some() {
            Value::String(tool.format_model_output(&output)?)
        } else {
            output
        };
        if serde_json::to_vec(&output)?.len() > limit {
            return Err(crate::Error::Invalid(
                "tool output exceeds the result limit".into(),
            ));
        }
        Ok(output)
    }
}
