//! Kill a process while a tool is charging a card, then recover without charging twice. Offline:
//! `cargo run --locked -p ruza --example crash_recovery`.
//!
//! The example starts itself as a second process, kills it in the middle of the call, and reopens
//! the same database.

use ruza::{
    AgentDefinition, AgentModel, Error, Registry, Resolution, Result, Run, RunStatus, Runtime,
    ScriptedTurn, StartRun, Target, TargetKind,
};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;
use std::{
    io::{IsTerminal, Write},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

#[derive(Deserialize, JsonSchema)]
struct Charge {
    order: String,
    cents: u64,
}

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Runtime::new()?;
    // The second process gets the shared directory as its only argument.
    if let Some(dir) = std::env::args_os().nth(1) {
        return Ok(runtime.block_on(charge_until_killed(Path::new(&dir)))?);
    }
    let dir = tempfile::tempdir()?;
    let mut child = Command::new(std::env::current_exe()?)
        .arg(dir.path())
        .spawn()?;
    while charges(dir.path()) == 0 {
        if let Some(status) = child.try_wait()? {
            return Err(format!("the first process ended early: {status}").into());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    child.kill()?; // SIGKILL: no destructor, no shutdown hook
    child.wait()?;
    say(31, "killed", "SIGKILL while charge_card was still running");
    Ok(runtime.block_on(recover(dir.path()))?)
}

/// First process: the agent asks for a payment, a person approves it, and the call never returns.
async fn charge_until_killed(dir: &Path) -> Result<()> {
    let runtime = Runtime::open(dir.join("shop.db"), registry(dir)?).await?;
    let thread = runtime.create_thread(None, None).await?;
    let run = runtime
        .start(StartRun::new(
            "order-A-17",
            &thread.id,
            Target::new(TargetKind::Agent, "cashier"),
            json!("Charge order A-17"),
        ))
        .await?;
    let run = until(&runtime, &run.id, RunStatus::Suspended).await?;
    let approval = &run.pending_approvals[0];
    say(36, "agent", &format!("charge_card {}", approval.input));
    runtime
        .approve_tool_call(&run.id, &approval.call_id)
        .await?;
    say(32, "you", "approved");
    std::future::pending().await
}

/// Second process: same database, same definitions, and a call whose outcome nobody recorded.
async fn recover(dir: &Path) -> Result<()> {
    let runtime = Runtime::open(dir.join("shop.db"), registry(dir)?).await?;
    say(36, "restart", "opened the same database in a new process");
    let runs = runtime.list_runs(None).await?;
    let run = until(&runtime, &runs[0].id, RunStatus::OutcomeUnknown).await?;
    let call = &run.unknown_calls[0];
    say(33, "unknown", &format!("{} {}", call.tool_id, call.input));
    say(
        33,
        "",
        &format!("not retried; charges made: {}", charges(dir)),
    );

    // Only someone who can look at the payment provider knows. Record what they found.
    say(32, "you", "the charge went through");
    let output = json!("charged");
    runtime
        .resolve(&run.id, &call.call_id, Resolution::Completed { output })
        .await?;
    let run = until(&runtime, &run.id, RunStatus::Success).await?;
    let reply = run.output.unwrap_or_default();
    say(36, "agent", reply.as_str().unwrap_or_default());
    say(36, "", &format!("charges made: {}", charges(dir)));
    runtime.shutdown(Duration::from_secs(5)).await
}

fn registry(dir: &Path) -> Result<Registry> {
    let mut registry = Registry::new();
    let ledger = ledger(dir);
    // `true`: every call needs approval.
    registry.register_async_tool::<Charge, String, _, _>(
        "charge_card",
        "1",
        true,
        move |_, charge| {
            let ledger = ledger.clone();
            async move {
                let mut file = std::fs::File::options()
                    .create(true)
                    .append(true)
                    .open(ledger)
                    .map_err(|error| Error::Internal(error.to_string()))?;
                writeln!(file, "{} {}", charge.order, charge.cents)
                    .map_err(|error| Error::Internal(error.to_string()))?;
                // The card is charged, but the confirmation never arrives.
                std::future::pending().await
            }
        },
    )?;
    let model = AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call("c1", "charge_card", json!({"order": "A-17", "cents": 4200})),
            ScriptedTurn::text("Order A-17 is paid."),
        ],
    };
    registry
        .register_agent(AgentDefinition::new("cashier", "1", model).with_tools(["charge_card"]))?;
    Ok(registry)
}

/// Stands in for the payment provider: one line per charge.
fn ledger(dir: &Path) -> PathBuf {
    dir.join("charges.txt")
}

fn charges(dir: &Path) -> usize {
    std::fs::read_to_string(ledger(dir)).map_or(0, |text| text.lines().count())
}

async fn until(runtime: &Runtime, run: &ruza::RunId, status: RunStatus) -> Result<Run> {
    let reached = async {
        loop {
            let run = runtime.get_run(run).await?;
            if run.status == status {
                return Ok(run);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), reached)
        .await
        .map_err(|_| Error::Internal(format!("the run did not become {status:?}")))?
}

fn say(color: u8, who: &str, what: &str) {
    if std::io::stdout().is_terminal() {
        println!("\x1b[1;{color}m{who:>8}\x1b[0m  {what}");
    } else {
        println!("{who:>8}  {what}");
    }
}
