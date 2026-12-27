use super::{RetryPolicy, Workflow, WorkflowNode, nonempty};
use crate::{Registry, Result, ToolContext};
use schemars::JsonSchema;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{future::Future, marker::PhantomData, pin::Pin, sync::Arc};

type StepHandler<I, O> =
    dyn Fn(ToolContext, I) -> Pin<Box<dyn Future<Output = Result<O>> + Send>> + Send + Sync;

const STATELESS_STEP_PREFIX: &str = "ruza_step_";
const STATEFUL_STEP_PREFIX: &str = "ruza_step_state_";

pub(crate) fn is_stateful_step_tool(tool_id: &str) -> bool {
    tool_id
        .strip_prefix(STATEFUL_STEP_PREFIX)
        .is_some_and(|digest| {
            digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        })
}

/// Host step with explicit identity, version, and input/output schemas.
///
/// Compiles into a standard tool node upon registration; `started` is still persisted before side effects execute,
/// and normal errors, timeouts, and crashes are still treated as outcome-unknown. Bump the version when changing the implementation.
///
/// ```
/// use ruza::{Registry, TypedStep};
/// let increment = TypedStep::<i64, i64>::new("increment", "1", |_, value| Ok(value + 1))?;
/// let describe = TypedStep::<i64, String>::new("describe", "1", |_, value| Ok(value.to_string()))?;
/// let mut registry = Registry::new();
/// registry.register_step(&increment)?;
/// registry.register_step(&describe)?;
/// registry.register_workflow(increment.chain("compute").map("describe", &describe).finish("example", "1")?)?;
/// # Ok::<(), ruza::Error>(())
/// ```
pub struct TypedStep<I, O> {
    id: String,
    version: String,
    tool_id: String,
    retry: RetryPolicy,
    require_approval: bool,
    title: Option<String>,
    description: String,
    handler: Arc<StepHandler<I, O>>,
}

impl<I, O> Clone for TypedStep<I, O> {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            version: self.version.clone(),
            tool_id: self.tool_id.clone(),
            retry: self.retry.clone(),
            require_approval: self.require_approval,
            title: self.title.clone(),
            description: self.description.clone(),
            handler: self.handler.clone(),
        }
    }
}

impl<I, O> TypedStep<I, O> {
    /// Author-assigned step identity.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Author-assigned immutable implementation version.
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Requires approval of the persisted input before running the closure.
    pub fn with_approval(mut self, require_approval: bool) -> Self {
        self.require_approval = require_approval;
        self
    }

    /// Sets a human-readable title for catalog and approval UIs; bump the version if modifying published metadata.
    pub fn with_title(mut self, title: impl Into<String>) -> Self {
        self.title = Some(title.into());
        self
    }

    /// Describes the step's purpose, stored in the immutable tool definition.
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    /// Applies existing bounded tool retry and timeout policies.
    pub fn with_retry(mut self, retry: RetryPolicy) -> Result<Self> {
        self.retry = retry;
        self.node(&self.id).validate()?;
        Ok(self)
    }

    /// Places the step into an existing node combinator; the same implementation may be used under different node identities.
    pub fn node(&self, node_id: impl Into<String>) -> WorkflowNode {
        WorkflowNode::Tool {
            id: node_id.into(),
            tool_id: self.tool_id.clone(),
            retry: self.retry.clone(),
        }
    }

    /// Starts building a type-checked sequential workflow from this step.
    pub fn chain(&self, node_id: impl Into<String>) -> TypedChain<I, O> {
        TypedChain {
            steps: vec![self.node(node_id)],
            types: PhantomData,
        }
    }
}

impl<I, O> TypedStep<I, O>
where
    I: DeserializeOwned + JsonSchema + Send + 'static,
    O: Serialize + JsonSchema + 'static,
{
    /// Creates a synchronous step; executes via the standard tool ledger without invoking the closure at construction time.
    pub fn new<F>(id: impl Into<String>, version: impl Into<String>, handler: F) -> Result<Self>
    where
        F: Fn(ToolContext, I) -> Result<O> + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        Self::new_async(id, version, move |context, input| {
            let handler = handler.clone();
            async move { handler(context, input) }
        })
    }

    /// Creates an async step with access to cooperative cancellation and frozen request metadata from the tool context.
    pub fn new_async<F, Fut>(
        id: impl Into<String>,
        version: impl Into<String>,
        handler: F,
    ) -> Result<Self>
    where
        F: Fn(ToolContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        Self::build_async(id, version, false, handler)
    }

    fn build_async<F, Fut>(
        id: impl Into<String>,
        version: impl Into<String>,
        stateful: bool,
        handler: F,
    ) -> Result<Self>
    where
        F: Fn(ToolContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        let id = id.into();
        let version = version.into();
        nonempty(&id, "step ID")?;
        nonempty(&version, "step version")?;
        // Encode identity and version together so registering another version never binds the node to a mutable `current`.
        let identity = serde_json::to_vec(&(&id, &version))?;
        let prefix = if stateful {
            STATEFUL_STEP_PREFIX
        } else {
            STATELESS_STEP_PREFIX
        };
        let tool_id = format!("{prefix}{:x}", Sha256::digest(identity));
        Ok(Self {
            id,
            version,
            tool_id,
            retry: RetryPolicy::default(),
            require_approval: false,
            title: None,
            description: String::new(),
            handler: Arc::new(move |context, input| Box::pin(handler(context, input))),
        })
    }

    /// Constructs a step with an isolated business-state context; results still go through the standard tool ledger.
    pub fn with_state<S, F, Fut>(
        id: impl Into<String>,
        version: impl Into<String>,
        handler: F,
    ) -> Result<Self>
    where
        S: DeserializeOwned + Send + 'static,
        F: Fn(super::StepContext<S>, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        Self::build_async(id, version, true, move |context, input| {
            let handler = handler.clone();
            async move { handler(super::StepContext::from_tool_context(context)?, input).await }
        })
    }

    /// Constructs a synchronous step with an isolated business-state context; results still go through the standard tool ledger.
    pub fn with_sync_state<S, F>(
        id: impl Into<String>,
        version: impl Into<String>,
        handler: F,
    ) -> Result<Self>
    where
        S: DeserializeOwned + Send + 'static,
        F: Fn(super::StepContext<S>, I) -> Result<O> + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        Self::with_state(id, version, move |context, input| {
            let handler = handler.clone();
            async move { handler(context, input) }
        })
    }

    /// Returns the JSON Schema generated from the input type.
    pub fn input_schema(&self) -> Value {
        serde_json::json!(schemars::schema_for!(I))
    }

    /// Returns the JSON Schema generated from the output type.
    pub fn output_schema(&self) -> Value {
        serde_json::json!(schemars::schema_for!(O))
    }

    pub(crate) fn register(&self, registry: &mut Registry) -> Result<()> {
        let handler = self.handler.clone();
        registry.register_async_tool_with_definition(
            crate::ToolDefinition {
                id: self.tool_id.clone(),
                version: self.version.clone(),
                title: self.title.clone(),
                description: self.description.clone(),
                input_schema: self.input_schema(),
                output_schema: self.output_schema(),
                require_approval: self.require_approval,
                request_context_schema: None,
                read_only: false,
                strict: false,
            },
            move |context, input| handler(context, input),
        )
    }
}

/// Sequential combinator that type-checks adjacent step inputs and outputs at compile time.
///
/// All closure steps must be registered via `Registry::register_step` first; this struct stores only
/// serializable node references and neither holds runtime state nor bypasses the durable executor.
pub struct TypedChain<I, O> {
    steps: Vec<WorkflowNode>,
    types: PhantomData<fn(I) -> O>,
}

impl<I, O> TypedChain<I, O> {
    /// Passes the current output directly to the next versioned step.
    ///
    /// ```compile_fail
    /// use ruza::TypedStep;
    /// let text = TypedStep::<i64, String>::new("text", "1", |_, value| Ok(value.to_string())).unwrap();
    /// let number = TypedStep::<i64, i64>::new("number", "1", |_, value| Ok(value + 1)).unwrap();
    /// text.chain("first").then("second", &number);
    /// ```
    pub fn then<P>(self, node_id: impl Into<String>, next: &TypedStep<O, P>) -> TypedChain<I, P> {
        let mut steps = self.steps;
        steps.push(next.node(node_id));
        TypedChain {
            steps,
            types: PhantomData,
        }
    }

    /// Maps the current output to the next input or final object using a versioned typed function.
    ///
    /// Mapping also runs as a durable tool node; anonymous closures with unknown recovery identity are disallowed.
    pub fn map<P>(self, node_id: impl Into<String>, mapping: &TypedStep<O, P>) -> TypedChain<I, P> {
        self.then(node_id, mapping)
    }

    /// Compiles into a workflow definition and validates node identities and execution policies.
    pub fn finish(self, id: impl Into<String>, version: impl Into<String>) -> Result<Workflow> {
        let workflow = Workflow::new(id, version, WorkflowNode::sequence("root", self.steps));
        workflow.validate()?;
        Ok(workflow)
    }
}
