//! Builds read-only traces from committed run snapshots and events, excluding input, output, and error bodies.
use std::collections::HashMap;

use crate::runtime::decode;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::Row;

use crate::{
    Error, Event, EventKind, NodeInstance, NodeStatus, Result, Run, RunStatus, Runtime,
    SuspensionReason,
};

const TRACE_EVENTS_SQL: &str = concat!(
    "SELECT data FROM events WHERE run_id=? AND seq<=? ",
    "AND json_extract(data, '$.type') IN (",
    "'step-start','step-finish','tool-call','tool-result',",
    "'tool-error','ruza-tool-outcome-unknown',",
    "'tool-call-approval','ruza-approval-decided'",
    ") ORDER BY seq",
);

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SpanStatus {
    Pending,
    Running,
    WaitingApproval,
    Suspended,
    OutcomeUnknown,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct SpanRecord {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub run_id: crate::RunId,
    pub node_instance_id: Option<String>,
    pub call_id: Option<crate::CallId>,
    pub attempt_id: Option<String>,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    pub start: String,
    pub end: Option<String>,
    pub status: SpanStatus,
    /// Usage fields not reported by the provider remain `null` rather than being inferred as zero.
    pub usage: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TraceProjection {
    pub run_id: crate::RunId,
    pub through_seq: u64,
    pub spans: Vec<SpanRecord>,
}

fn id(parts: &[&str], bytes: usize) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    let digest = hash.finalize();
    digest[..bytes].iter().map(|b| format!("{b:02x}")).collect()
}

fn terminal(status: &SpanStatus) -> bool {
    matches!(
        status,
        SpanStatus::Completed | SpanStatus::Failed | SpanStatus::Cancelled
    )
}

fn run_status(status: &RunStatus) -> SpanStatus {
    match status {
        RunStatus::Waiting => SpanStatus::Pending,
        RunStatus::Running => SpanStatus::Running,
        RunStatus::Suspended => SpanStatus::Suspended,
        RunStatus::OutcomeUnknown => SpanStatus::OutcomeUnknown,
        RunStatus::Success => SpanStatus::Completed,
        RunStatus::Failed | RunStatus::Tripwire => SpanStatus::Failed,
        RunStatus::Canceled => SpanStatus::Cancelled,
    }
}

fn node_status(status: &NodeStatus) -> SpanStatus {
    match status {
        NodeStatus::Pending => SpanStatus::Pending,
        NodeStatus::Running => SpanStatus::Running,
        NodeStatus::Waiting => SpanStatus::Pending,
        NodeStatus::Suspended => SpanStatus::Suspended,
        NodeStatus::OutcomeUnknown => SpanStatus::OutcomeUnknown,
        NodeStatus::Success | NodeStatus::Skipped => SpanStatus::Completed,
        NodeStatus::Failed => SpanStatus::Failed,
        NodeStatus::Canceled => SpanStatus::Cancelled,
    }
}

fn field<'a>(event: &'a Event, name: &str) -> Option<&'a str> {
    event.payload.get(name).and_then(|v| v.as_str())
}

fn approval_call_id(event: &Event) -> Option<&str> {
    field(event, "tool_call_id")
        .or_else(|| field(event, "call_id"))
        .or_else(|| {
            event
                .payload
                .pointer("/approval/call_id")
                .and_then(|v| v.as_str())
        })
        .filter(|s| !s.is_empty())
}

fn tool_name_from_event(event: &Event) -> Option<&str> {
    field(event, "tool_name")
        .or_else(|| field(event, "tool_id"))
        .or_else(|| {
            event
                .payload
                .pointer("/approval/tool_id")
                .and_then(|v| v.as_str())
        })
        .filter(|s| !s.is_empty())
}

fn approval_decision_approved(event: &Event) -> Option<bool> {
    let status = event
        .payload
        .pointer("/approval/status")
        .and_then(|v| v.as_str())
        .or_else(|| field(event, "status"))
        .or_else(|| field(event, "decision"));
    match status {
        Some("approved" | "approve") => return Some(true),
        Some("rejected" | "reject" | "declined" | "decline") => return Some(false),
        _ => {}
    }
    event
        .payload
        .pointer("/approval/approved")
        .and_then(|v| v.as_bool())
        .or_else(|| event.payload.get("approved").and_then(|v| v.as_bool()))
}

fn resolve_approval_node<'a>(
    event: &'a Event,
    call_id: &'a str,
    run: &'a Run,
    node_ids: &HashMap<&str, String>,
) -> Option<&'a str> {
    if let Some(node) = field(event, "node_instance_id").filter(|n| !n.is_empty()) {
        return Some(node);
    }
    if let Some(suspend) = &run.suspend_payload {
        for item in &suspend.suspensions {
            if let SuspensionReason::Approval { approval } = &item.reason
                && approval.call_id == call_id
            {
                return Some(item.node_instance_id.as_str());
            }
        }
    }
    if let Some((prefix, _)) = call_id.split_once(':')
        && node_ids.contains_key(prefix)
    {
        return Some(prefix);
    }
    None
}

impl TraceProjection {
    /// Identical persisted inputs yield identical IDs; duplicate exports can be deduplicated by `trace_id`/`span_id`.
    pub fn from_committed(run: &Run, nodes: &[NodeInstance], events: &[Event]) -> Self {
        let trace_id = id(&["trace", &run.id], 16);
        let root_id = id(&["run", &run.id], 8);
        let status = run_status(&run.status);
        let mut spans = vec![SpanRecord {
            trace_id: trace_id.clone(),
            span_id: root_id.clone(),
            parent_span_id: None,
            run_id: run.id.clone(),
            node_instance_id: None,
            call_id: None,
            attempt_id: None,
            kind: "run".into(),
            tool_name: None,
            start: run.created_at.clone(),
            end: terminal(&status).then(|| run.updated_at.clone()),
            status,
            usage: None,
        }];
        let valid: Vec<_> = nodes.iter().filter(|n| n.key.run_id == run.id).collect();
        let mut node_ids = HashMap::with_capacity(valid.len());
        let mut valid_by_id = HashMap::with_capacity(valid.len());
        let mut path_index: HashMap<(&[String], &[u32]), &str> =
            HashMap::with_capacity(valid.len());
        for node in &valid {
            node_ids.insert(node.id.as_str(), id(&["node", &run.id, &node.id], 8));
            valid_by_id.insert(node.id.as_str(), *node);
            path_index.insert(
                (
                    node.key.node_path.as_slice(),
                    node.key.iteration_path.as_slice(),
                ),
                node.id.as_str(),
            );
        }
        for node in &valid {
            let mut parent_id: Option<&str> = None;
            'search: for np_len in (0..node.key.node_path.len()).rev() {
                let np_prefix = &node.key.node_path[..np_len];
                for ip_len in (0..=node.key.iteration_path.len()).rev() {
                    let ip_prefix = &node.key.iteration_path[..ip_len];
                    if let Some(&candidate_id) = path_index.get(&(np_prefix, ip_prefix))
                        && candidate_id != node.id
                    {
                        parent_id = Some(candidate_id);
                        break 'search;
                    }
                }
            }
            let status = node_status(&node.status);
            spans.push(SpanRecord {
                trace_id: trace_id.clone(),
                span_id: node_ids[node.id.as_str()].clone(),
                parent_span_id: Some(
                    parent_id.map_or_else(|| root_id.clone(), |p| node_ids[p].clone()),
                ),
                run_id: run.id.clone(),
                node_instance_id: Some(node.id.clone()),
                call_id: None,
                attempt_id: None,
                kind: format!("node.{:?}", node.kind).to_lowercase(),
                tool_name: None,
                start: node.created_at.clone(),
                end: terminal(&status).then(|| node.updated_at.clone()),
                status,
                usage: None,
            });
        }
        let parent_for = |node: Option<&str>| {
            Some(
                node.and_then(|n| node_ids.get(n))
                    .cloned()
                    .unwrap_or_else(|| root_id.clone()),
            )
        };
        let mut ordered: Vec<_> = events
            .iter()
            .filter(|e| e.run_id == run.id && e.seq <= run.last_seq)
            .collect();
        ordered.sort_by_key(|e| e.seq);
        let mut attempts: HashMap<String, usize> = HashMap::new();
        let mut calls: HashMap<String, usize> = HashMap::new();
        for event in ordered {
            let Some(event_kind) = event.kind() else {
                continue;
            };
            match event_kind {
                EventKind::ToolCallApproval => {
                    let Some(call_id) = approval_call_id(event) else {
                        continue;
                    };
                    let node = resolve_approval_node(event, call_id, run, &node_ids);
                    let tool_name = tool_name_from_event(event);
                    if let Some(&index) = calls.get(call_id) {
                        let span = &mut spans[index];
                        span.status = SpanStatus::WaitingApproval;
                        span.end = None;
                        if span.tool_name.is_none() {
                            span.tool_name = tool_name.map(str::to_owned);
                        }
                        if span.node_instance_id.is_none()
                            && let Some(n) = node
                        {
                            span.node_instance_id = Some(n.to_owned());
                            span.parent_span_id = parent_for(Some(n));
                        }
                    } else {
                        let index = spans.len();
                        spans.push(SpanRecord {
                            trace_id: trace_id.clone(),
                            span_id: id(&["tool", &run.id, call_id], 8),
                            parent_span_id: parent_for(node),
                            run_id: run.id.clone(),
                            node_instance_id: node.map(str::to_owned),
                            call_id: Some(call_id.into()),
                            attempt_id: None,
                            kind: "tool".into(),
                            tool_name: tool_name.map(str::to_owned),
                            start: event.created_at.clone(),
                            end: None,
                            status: SpanStatus::WaitingApproval,
                            usage: None,
                        });
                        calls.insert(call_id.to_owned(), index);
                    }
                }
                EventKind::RuzaApprovalDecided => {
                    let Some(call_id) = approval_call_id(event) else {
                        continue;
                    };
                    if let Some(&index) = calls.get(call_id) {
                        let span = &mut spans[index];
                        if span.tool_name.is_none() {
                            span.tool_name = tool_name_from_event(event).map(str::to_owned);
                        }
                        match approval_decision_approved(event) {
                            Some(true) => {
                                if span.status == SpanStatus::WaitingApproval {
                                    span.status = SpanStatus::Pending;
                                    span.end = None;
                                }
                            }
                            Some(false) => {
                                span.status = SpanStatus::Failed;
                                span.end = Some(event.created_at.clone());
                            }
                            None => {}
                        }
                    }
                }
                EventKind::StepStart | EventKind::ToolCall => {
                    let Some(attempt) = field(event, "attempt_id") else {
                        continue;
                    };
                    let node = field(event, "node_instance_id");
                    let call = field(event, "tool_call_id");
                    let tool_name = if event_kind == EventKind::ToolCall {
                        tool_name_from_event(event)
                    } else {
                        None
                    };
                    let kind = if event_kind == EventKind::StepStart {
                        "model"
                    } else {
                        "tool"
                    };
                    let span_id = id(&[kind, &run.id, attempt], 8);
                    if attempts.contains_key(&span_id) {
                        continue;
                    }
                    if event_kind == EventKind::ToolCall
                        && let Some(call_id) = call
                        && let Some(&existing) = calls.get(call_id)
                        && spans[existing].attempt_id.is_none()
                    {
                        let span = &mut spans[existing];
                        span.span_id = span_id.clone();
                        span.attempt_id = Some(attempt.to_owned());
                        span.status = SpanStatus::Running;
                        span.start = event.created_at.clone();
                        span.end = None;
                        if let Some(n) = node {
                            span.node_instance_id = Some(n.to_owned());
                            span.parent_span_id = parent_for(Some(n));
                        }
                        if span.tool_name.is_none() {
                            span.tool_name = tool_name.map(str::to_owned);
                        }
                        attempts.insert(span_id, existing);
                        continue;
                    }
                    let index = spans.len();
                    spans.push(SpanRecord {
                        trace_id: trace_id.clone(),
                        span_id: span_id.clone(),
                        parent_span_id: parent_for(node),
                        run_id: run.id.clone(),
                        node_instance_id: node.map(str::to_owned),
                        call_id: call.map(Into::into),
                        attempt_id: Some(attempt.to_owned()),
                        kind: kind.into(),
                        tool_name: tool_name.map(str::to_owned),
                        start: event.created_at.clone(),
                        end: None,
                        status: SpanStatus::Running,
                        usage: None,
                    });
                    attempts.insert(span_id, index);
                    if let Some(call) = call {
                        calls.insert(call.to_owned(), index);
                    }
                }
                EventKind::StepFinish => {
                    if let Some(index) = field(event, "attempt_id")
                        .and_then(|a| attempts.get(&id(&["model", &run.id, a], 8)))
                        .copied()
                    {
                        let span = &mut spans[index];
                        span.status = SpanStatus::Completed;
                        span.end = Some(event.created_at.clone());
                        // Copy only known numeric fields to prevent leaking provider-specific custom data.
                        if let Some(usage) = event.payload.get("usage").and_then(|v| v.as_object())
                        {
                            let safe = usage
                                .iter()
                                .filter(|(k, v)| {
                                    matches!(
                                        k.as_str(),
                                        "input_tokens" | "output_tokens" | "total_tokens"
                                    ) && v.is_u64()
                                })
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect::<serde_json::Map<_, _>>();
                            if !safe.is_empty() {
                                span.usage = Some(safe.into());
                            }
                        }
                    }
                }
                EventKind::ToolResult
                | EventKind::RuzaToolOutcomeUnknown
                | EventKind::ToolError => {
                    if let Some(index) = field(event, "tool_call_id")
                        .and_then(|c| calls.get(c))
                        .copied()
                    {
                        let span = &mut spans[index];
                        if span.tool_name.is_none() {
                            span.tool_name = tool_name_from_event(event).map(str::to_owned);
                        }
                        span.status = if event_kind == EventKind::RuzaToolOutcomeUnknown {
                            SpanStatus::OutcomeUnknown
                        } else if event_kind == EventKind::ToolError
                            || event.payload.get("error").is_some_and(|e| !e.is_null())
                        {
                            SpanStatus::Failed
                        } else {
                            SpanStatus::Completed
                        };
                        if terminal(&span.status) {
                            span.end = Some(event.created_at.clone());
                        }
                    }
                }
                _ => {}
            }
        }
        // When a model attempt or never-started approval span receives no completion event, infer termination from its parent node or run.
        for span in &mut spans {
            let run_fallback = || match run.status {
                RunStatus::Failed | RunStatus::Tripwire => {
                    Some((SpanStatus::Failed, &run.updated_at))
                }
                RunStatus::Canceled => Some((SpanStatus::Cancelled, &run.updated_at)),
                _ => None,
            };
            let terminal_state = if span.kind == "model" && span.status == SpanStatus::Running {
                match &span.node_instance_id {
                    Some(node_id) => valid_by_id.get(node_id.as_str()).and_then(|node| match node
                        .status
                    {
                        NodeStatus::Failed => Some((SpanStatus::Failed, &node.updated_at)),
                        NodeStatus::Canceled => Some((SpanStatus::Cancelled, &node.updated_at)),
                        _ => None,
                    }),
                    None => run_fallback(),
                }
            } else if span.kind == "tool"
                && span.attempt_id.is_none()
                && matches!(
                    span.status,
                    SpanStatus::WaitingApproval | SpanStatus::Pending
                )
            {
                span.node_instance_id
                    .as_deref()
                    .and_then(|node_id| valid_by_id.get(node_id))
                    .and_then(|node| match node.status {
                        NodeStatus::Failed => Some((SpanStatus::Failed, &node.updated_at)),
                        NodeStatus::Canceled => Some((SpanStatus::Cancelled, &node.updated_at)),
                        _ => None,
                    })
                    .or_else(run_fallback)
            } else {
                None
            };
            if let Some((status, end)) = terminal_state {
                span.status = status;
                span.end = Some(end.clone());
            }
        }
        Self {
            run_id: run.id.clone(),
            through_seq: run.last_seq,
            spans,
        }
    }
}

impl Runtime {
    /// Reads a consistent committed snapshot within a single read-only transaction without acquiring the write latch.
    pub async fn trace(&self, run_id: &crate::RunId) -> Result<TraceProjection> {
        let mut tx = self.inner.pool.begin().await?;
        let row = sqlx::query("SELECT data FROM runs WHERE id=?")
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| Error::NotFound("run does not exist".into()))?;
        let mut run: Run = decode(row.get(0))?;
        crate::runtime::project_run(&mut tx, &mut run).await?;
        let rows = sqlx::query("SELECT id,kind,status,revision,input,output,error,created_at,updated_at,run_id,node_path,iteration_path FROM node_instances WHERE run_id=? ORDER BY rowid")
            .bind(run_id).fetch_all(&mut *tx).await?;
        let nodes = rows
            .iter()
            .map(|row| -> Result<NodeInstance> {
                Ok(NodeInstance {
                    id: row.get(0),
                    key: crate::NodeKey {
                        run_id: row.get(9),
                        node_path: decode(row.get(10))?,
                        iteration_path: decode(row.get(11))?,
                    },
                    kind: decode(row.get(1))?,
                    status: decode(row.get(2))?,
                    revision: u64::try_from(row.get::<i64, _>(3))
                        .map_err(|_| Error::Internal("invalid node version".into()))?,
                    input: decode(row.get(4))?,
                    output: row
                        .get::<Option<String>, _>(5)
                        .map(|v| decode(&v))
                        .transpose()?,
                    error: row
                        .get::<Option<String>, _>(6)
                        .map(|v| decode(&v))
                        .transpose()?,
                    created_at: row.get(7),
                    updated_at: row.get(8),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let rows = sqlx::query(TRACE_EVENTS_SQL)
            .bind(run_id)
            .bind(run.last_seq as i64)
            .fetch_all(&mut *tx)
            .await?;
        let events = rows
            .iter()
            .map(|row| decode(row.get(0)))
            .collect::<Result<Vec<Event>>>()?;
        tx.commit().await?;
        Ok(TraceProjection::from_committed(&run, &nodes, &events))
    }
}

#[cfg(feature = "otel")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExportReport {
    pub exported: usize,
    pub skipped_open: usize,
}

#[cfg(feature = "otel")]
#[derive(Clone, Default, PartialEq, Eq)]
pub struct ExportOptions {
    pub service_name: Option<String>,
    pub headers: std::collections::BTreeMap<String, String>,
}

#[cfg(feature = "otel")]
impl std::fmt::Debug for ExportOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExportOptions")
            .field("service_name", &self.service_name)
            .field("header_keys", &self.headers.keys().collect::<Vec<_>>())
            .finish()
    }
}

#[cfg(feature = "otel")]
impl ExportOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_service_name(mut self, service_name: impl Into<String>) -> Self {
        self.service_name = Some(service_name.into());
        self
    }

    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }
}

#[cfg(feature = "otel")]
fn invalid_otlp<E>(_: E) -> Error {
    Error::Invalid("invalid OTLP trace span data".into())
}

#[cfg(feature = "otel")]
impl TraceProjection {
    /// Explicitly exports finished traces with optional service identity and custom HTTP headers.
    pub async fn export_otlp_with_options(
        &self,
        endpoint: &str,
        options: &ExportOptions,
    ) -> Result<ExportReport> {
        use opentelemetry::{
            KeyValue,
            trace::{SpanContext, SpanId, SpanKind, Status, TraceFlags, TraceId, TraceState},
        };
        use opentelemetry_otlp::{WithExportConfig, WithHttpConfig};
        use opentelemetry_sdk::{
            Resource,
            trace::{SpanData, SpanExporter},
        };
        use std::time::Duration;

        if let Some(service_name) = &options.service_name
            && service_name.trim().is_empty()
        {
            return Err(Error::Invalid("OTLP service name cannot be empty".into()));
        }
        for (name, value) in &options.headers {
            if name.trim().is_empty() || name.contains(['\r', '\n']) || value.contains(['\r', '\n'])
            {
                return Err(Error::Invalid("invalid OTLP export header".into()));
            }
        }

        let mut data = Vec::with_capacity(self.spans.len());
        let mut skipped_open = 0;
        for span in &self.spans {
            let Some(end) = &span.end else {
                skipped_open += 1;
                continue;
            };
            let start = chrono::DateTime::parse_from_rfc3339(&span.start).map_err(invalid_otlp)?;
            let end = chrono::DateTime::parse_from_rfc3339(end).map_err(invalid_otlp)?;
            let trace_id = TraceId::from_hex(&span.trace_id).map_err(invalid_otlp)?;
            let span_id = SpanId::from_hex(&span.span_id).map_err(invalid_otlp)?;
            let parent_span_id = match &span.parent_span_id {
                Some(id) => SpanId::from_hex(id).map_err(invalid_otlp)?,
                None => SpanId::INVALID,
            };
            let mut attributes = vec![
                KeyValue::new("ruza.run_id", span.run_id.to_string()),
                KeyValue::new("ruza.status", format!("{:?}", span.status)),
            ];
            if let Some(id) = &span.node_instance_id {
                attributes.push(KeyValue::new("ruza.node_instance_id", id.clone()));
            }
            if let Some(id) = &span.call_id {
                attributes.push(KeyValue::new("ruza.call_id", id.to_string()));
            }
            if let Some(id) = &span.attempt_id {
                attributes.push(KeyValue::new("ruza.attempt_id", id.clone()));
            }
            if let Some(tool_name) = &span.tool_name {
                attributes.push(KeyValue::new("ruza.tool_name", tool_name.clone()));
            }
            if let Some(usage) = span.usage.as_ref().and_then(|v| v.as_object()) {
                for (key, value) in usage {
                    if let Some(value) = value.as_i64() {
                        attributes.push(KeyValue::new(format!("ruza.usage.{key}"), value));
                    }
                }
            }
            data.push(SpanData {
                span_context: SpanContext::new(
                    trace_id,
                    span_id,
                    TraceFlags::SAMPLED,
                    false,
                    TraceState::default(),
                ),
                parent_span_id,
                parent_span_is_remote: false,
                span_kind: SpanKind::Internal,
                name: span.kind.clone().into(),
                start_time: start.into(),
                end_time: end.into(),
                attributes,
                dropped_attributes_count: 0,
                events: Default::default(),
                links: Default::default(),
                status: if span.status == SpanStatus::Failed {
                    Status::error("run failed")
                } else {
                    Status::Unset
                },
                instrumentation_scope: Default::default(),
            });
        }
        let mut builder = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_endpoint(endpoint)
            .with_timeout(Duration::from_secs(5));
        if !options.headers.is_empty() {
            let headers: HashMap<String, String> = options
                .headers
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            builder = builder.with_headers(headers);
        }
        let mut exporter = builder
            .build()
            .map_err(|_| Error::Invalid("invalid OTLP export configuration".into()))?;
        if let Some(service_name) = &options.service_name {
            let resource = Resource::builder_empty()
                .with_service_name(service_name.clone())
                .build();
            exporter.set_resource(&resource);
        }
        let exported = data.len();
        if exported > 0 {
            exporter
                .export(data)
                .await
                .map_err(|_| Error::Internal("OTLP trace export failed".into()))?;
        }
        Ok(ExportReport {
            exported,
            skipped_open,
        })
    }

    /// Explicitly exports finished traces; callers handle errors themselves, and export does not mutate run state.
    pub async fn export_otlp(&self, endpoint: &str) -> std::result::Result<ExportReport, String> {
        self.export_otlp_with_options(endpoint, &ExportOptions::default())
            .await
            .map_err(|e| e.to_string())
    }
}
