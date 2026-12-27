//! The delegation ledger is maintained by SDK write transactions; network adapters must not read or write these tables directly.
use super::*;
use crate::runtime::{decode, encode};
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use sqlx::{Row, SqliteConnection};

pub(crate) const DDL: &[&str] = &[
    "CREATE TABLE workspace_identity(singleton INTEGER PRIMARY KEY CHECK(singleton=1),data TEXT NOT NULL,peer TEXT)",
    "CREATE TABLE child_invocations(id TEXT PRIMARY KEY,parent_run_id TEXT NOT NULL REFERENCES runs(id),parent_node_id TEXT NOT NULL REFERENCES node_instances(id),origin_kind TEXT NOT NULL CHECK(origin_kind IN ('workflow','agent_tool')),parent_call_id TEXT UNIQUE REFERENCES calls(id),applied INTEGER NOT NULL DEFAULT 0,data TEXT NOT NULL,CHECK((origin_kind='workflow' AND parent_call_id IS NULL) OR (origin_kind='agent_tool' AND parent_call_id IS NOT NULL)))",
    "CREATE UNIQUE INDEX child_invocations_workflow_node ON child_invocations(parent_node_id) WHERE origin_kind='workflow'",
    "CREATE INDEX child_invocations_pending ON child_invocations(applied,id)",
    "CREATE TABLE inbound_invocations(scope TEXT PRIMARY KEY,peer TEXT NOT NULL,run_id TEXT UNIQUE REFERENCES runs(id),data TEXT NOT NULL)",
    "CREATE INDEX inbound_invocations_peer ON inbound_invocations(peer)",
    "CREATE TABLE invocation_commands(scope TEXT NOT NULL,command_id TEXT NOT NULL,body TEXT NOT NULL,response TEXT,PRIMARY KEY(scope,command_id))",
];

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Inbound {
    pub key: InvocationKey,
    pub request_hash: String,
    pub request: Option<SubmitRequest>,
    pub receipt: Option<AcceptanceReceipt>,
    pub canceled: bool,
}

pub(crate) fn scope(peer: &str, key: &InvocationKey) -> Result<String> {
    use sha2::{Digest, Sha256};
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(
            peer,
            &key.caller,
            &key.invocation_id
        ))?)
    ))
}

pub(crate) async fn inbound(
    db: &mut SqliteConnection,
    peer: &str,
    key: &InvocationKey,
) -> Result<Option<Inbound>> {
    let row = sqlx::query("SELECT data FROM inbound_invocations WHERE scope=?")
        .bind(scope(peer, key)?)
        .fetch_optional(&mut *db)
        .await?;
    let value = row.map(|row| decode::<Inbound>(row.get(0))).transpose()?;
    if value.as_ref().is_some_and(|value| value.key != *key) {
        return Err(Error::Conflict(
            "delegation identity or target payload mismatch".into(),
        ));
    }
    Ok(value)
}

pub(crate) async fn save_inbound(
    db: &mut SqliteConnection,
    peer: &str,
    value: &Inbound,
) -> Result<()> {
    sqlx::query("INSERT INTO inbound_invocations(scope,peer,run_id,data) VALUES(?,?,?,?) ON CONFLICT(scope) DO UPDATE SET run_id=excluded.run_id,data=excluded.data")
        .bind(scope(peer,&value.key)?).bind(peer).bind(value.receipt.as_ref().map(|r| &r.child_run_id))
        .bind(encode(value)?).execute(db).await?;
    Ok(())
}

pub(crate) async fn child(db: &mut SqliteConnection, id: &str) -> Result<ChildInvocation> {
    let row = sqlx::query("SELECT data,parent_run_id,parent_node_id,origin_kind,parent_call_id,applied,id FROM child_invocations WHERE id=?")
        .bind(id).fetch_optional(db).await?
        .ok_or_else(|| Error::NotFound("delegation not found".into()))?;
    decode_child_row(&row)
}

pub(crate) fn decode_child_row(row: &sqlx::sqlite::SqliteRow) -> Result<ChildInvocation> {
    let value: ChildInvocation = decode(row.get(0))?;
    let indexed_origin = match (row.get::<&str, _>(3), row.get::<Option<String>, _>(4)) {
        ("workflow", None) => ChildOrigin::WorkflowNode,
        ("agent_tool", Some(call_id)) => ChildOrigin::AgentTool { call_id },
        _ => return Err(Error::Conflict("invalid child call source index".into())),
    };
    if value.id != row.get::<String, _>(6)
        || value.parent_run_id != row.get::<String, _>(1)
        || value.parent_node_id != row.get::<String, _>(2)
        || value.origin != indexed_origin
        || value.applied != row.get::<bool, _>(5)
        || value.request.parent_run_id != value.parent_run_id
        || value.request.parent_node_id != value.parent_node_id
        || value.request.key.invocation_id != value.id
    {
        return Err(Error::Conflict(
            "child call durable identity mismatch".into(),
        ));
    }
    Ok(value)
}

pub(crate) async fn save_child(db: &mut SqliteConnection, value: &ChildInvocation) -> Result<()> {
    let (kind, call_id) = match &value.origin {
        ChildOrigin::WorkflowNode => ("workflow", None),
        ChildOrigin::AgentTool { call_id } => ("agent_tool", Some(call_id.as_str())),
    };
    sqlx::query("INSERT INTO child_invocations(id,parent_run_id,parent_node_id,origin_kind,parent_call_id,applied,data) VALUES(?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET applied=excluded.applied,data=excluded.data")
        .bind(&value.id).bind(&value.parent_run_id).bind(&value.parent_node_id).bind(kind).bind(call_id).bind(value.applied)
        .bind(encode(value)?).execute(db).await?;
    Ok(())
}
