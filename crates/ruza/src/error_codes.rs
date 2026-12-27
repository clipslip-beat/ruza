//! Built-in error codes and explicit host extensions; wire strings preserve their original text.
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Immutable carrier for custom error codes; can only be created through `ErrorCode` normalization entry points.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CustomErrorCode(String);

macro_rules! error_codes {
    ($($variant:ident => $code:literal),+ $(,)?) => {
        /// SDK built-in error codes and explicit host extensions. Known strings always normalize to built-in variants.
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum ErrorCode {
            $($variant,)+
            Custom(CustomErrorCode),
        }
        impl ErrorCode {
            /// Contains only built-in codes, excluding custom variants.
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];
            pub fn as_str(&self) -> &str {
                match self { $(Self::$variant => $code,)+ Self::Custom(code) => &code.0 }
            }
            /// Recognizes only built-in codes; unknown strings return `None`.
            pub fn parse(code: &str) -> Option<Self> {
                match code { $($code => Some(Self::$variant),)+ _ => None }
            }
        }
    };
}
error_codes! {
    NotFound => "not_found",
    Invalid => "invalid",
    Conflict => "conflict",
    Internal => "internal",
    Unauthorized => "unauthorized",
    Forbidden => "forbidden",
    ShuttingDown => "shutting_down",
    EmbeddingUnavailable => "embedding_unavailable",
    ExportUnavailable => "export_unavailable",
    ExportFailed => "export_failed",
    ToolFailure => "tool_failure",
    ProviderAuth => "provider_auth",
    ProviderQuota => "provider_quota",
    ProviderRateLimit => "provider_rate_limit",
    ProviderTimeout => "provider_timeout",
    ProviderError => "provider_error",
    ProcessorAborted => "processor_aborted",
    DefinitionOrStateConflict => "definition_or_state_conflict",
    ExecutionError => "execution_error",
    ApprovalRejected => "approval_rejected",
    WorkflowFailed => "workflow_failed",
    WorkflowNodeError => "workflow_node_error",
    InvalidToolInput => "invalid_tool_input",
    MemoryUpdateFailed => "memory_update_failed",
    CanceledBeforeDispatch => "cancelled_before_dispatch",
    MemoryRevisionConflict => "memory_revision_conflict",
    MemoryScopeDenied => "memory_scope_denied",
    MemoryInvalidInput => "memory_invalid_input",
    InvalidPayload => "invalid_payload",
    ExperimentFailed => "experiment_failed",
    StartFailed => "start_failed",
    ScorerFailed => "scorer_failed",
    MethodNotAllowed => "method_not_allowed",
    PayloadTooLarge => "payload_too_large",
    ContextBudgetExceeded => "context_budget_exceeded",
    ThreadBusy => "thread_busy",
}

impl ErrorCode {
    /// Preserves unknown codes from legacy wire payloads without folding case, whitespace, or Unicode.
    pub fn parse_wire(code: &str) -> Self {
        Self::custom(code)
    }
    /// Explicitly creates a host code; returns the corresponding built-in variant if the name matches a built-in code.
    pub fn custom(code: impl Into<String>) -> Self {
        let code = code.into();
        Self::parse(&code).unwrap_or(Self::Custom(CustomErrorCode(code)))
    }
}
impl std::fmt::Display for ErrorCode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}
impl Serialize for ErrorCode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}
impl<'de> Deserialize<'de> for ErrorCode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn all_builtin_codes_are_unique_and_canonical() {
        assert_eq!(ErrorCode::ALL.len(), 36);
        let mut seen = std::collections::HashSet::new();
        for code in ErrorCode::ALL {
            assert!(seen.insert(code.as_str()));
            assert_eq!(ErrorCode::parse(code.as_str()).as_ref(), Some(code));
            assert_eq!(&ErrorCode::parse_wire(code.as_str()), code);
            assert_eq!(&ErrorCode::custom(code.as_str()), code);
            let wire = serde_json::to_value(code).unwrap();
            assert_eq!(wire, code.as_str());
            assert_eq!(&serde_json::from_value::<ErrorCode>(wire).unwrap(), code);
        }
        assert_eq!(
            ErrorCode::CanceledBeforeDispatch.as_str(),
            "cancelled_before_dispatch"
        );
    }

    #[test]
    fn custom_wire_values_preserve_every_character() {
        for raw in [
            "",
            " ",
            "custom",
            "Invalid",
            " invalid",
            "invalid ",
            "unknown error",
            "e\u{301}",
            "é",
            "\ncode\t",
            "\0",
        ] {
            assert_eq!(ErrorCode::parse(raw), None);
            let code = ErrorCode::custom(raw);
            assert!(matches!(&code, ErrorCode::Custom(_)));
            assert_eq!(code.as_str(), raw);
            assert_eq!(ErrorCode::parse_wire(raw), code);
            assert_eq!(serde_json::to_value(&code).unwrap(), json!(raw));
            assert_eq!(
                serde_json::from_value::<ErrorCode>(json!(raw)).unwrap(),
                code
            );
            let body: crate::ErrorBody =
                serde_json::from_value(json!({"code":raw,"message":"keep original"})).unwrap();
            assert_eq!(
                serde_json::to_value(body).unwrap(),
                json!({"code":raw,"message":"keep original"})
            );
        }
        for raw in [json!(null), json!(1), json!({}), json!([])] {
            assert!(serde_json::from_value::<ErrorCode>(raw).is_err());
        }
    }
}
