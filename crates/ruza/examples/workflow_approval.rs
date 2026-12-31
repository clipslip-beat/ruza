//! Run: cargo run -p ruza --example workflow_approval
//! Enter an order as JSON, then confirm the approval; only local business functions run, and no model provider is called or simulated.

use ruza::{
    Error, Registry, ResumeRequest, Run, RunStatus, Runtime, StartRun, Target, TargetKind,
    TypedStep, Workflow, WorkflowNode,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};

#[derive(Deserialize, Serialize, JsonSchema)]
struct OrderItem {
    product: String,
    quantity: u32,
    unit_price_cents: u32,
}

#[derive(Deserialize, Serialize, JsonSchema)]
struct QuotedItem {
    product: String,
    quantity: u32,
    subtotal_cents: u64,
}

#[derive(Deserialize, Serialize, JsonSchema)]
struct Quote {
    items: Vec<QuotedItem>,
    total_cents: u64,
}

#[derive(Serialize, JsonSchema)]
struct Receipt {
    status: String,
    quote: Quote,
}

fn registry() -> ruza::Result<Registry> {
    let price =
        TypedStep::<OrderItem, QuotedItem>::new_async("price-item", "1", |_, item| async move {
            tokio::task::yield_now().await;
            Ok(QuotedItem {
                product: item.product,
                quantity: item.quantity,
                subtotal_cents: u64::from(item.quantity) * u64::from(item.unit_price_cents),
            })
        })?
        .with_title("Calculate item quote")
        .with_description(
            "Calculate amount in cents per item, executing at most two items concurrently",
        );
    let summarize = TypedStep::<Vec<QuotedItem>, Quote>::new("summarize", "1", |_, items| {
        let total_cents = items
            .iter()
            .try_fold(0u64, |total, item| total.checked_add(item.subtotal_cents))
            .ok_or_else(|| Error::KnownToolFailure {
                code: ruza::ErrorCode::custom("quote_overflow"),
                message: "order total amount out of range".into(),
                retryable: false,
            })?;
        Ok(Quote { items, total_cents })
    })?
    .with_title("Summarize order quote");
    let confirm = TypedStep::<Quote, Receipt>::new("confirm-quote", "1", |_, quote| {
        Ok(Receipt {
            status: "confirmed".into(),
            quote,
        })
    })?
    .with_title("Confirm order quote")
    .with_description("Generate confirmation after manual approval; does not ship or charge")
    .with_approval(true);
    let mut registry = Registry::new();
    registry.register_step(&price)?;
    registry.register_step(&summarize)?;
    registry.register_step(&confirm)?;
    // The same business step can join a typed chain or a serializable parallel composition.
    registry.register_workflow(
        summarize
            .chain("summarize")
            .then("confirm", &confirm)
            .finish("confirm-order", "1")?,
    )?;
    registry.register_workflow(Workflow::new(
        "order-review",
        "1",
        WorkflowNode::sequence(
            "root",
            vec![
                WorkflowNode::wait_input::<Vec<OrderItem>>(
                    "order",
                    "Please enter the order item list",
                ),
                WorkflowNode::for_each("quote-items", price.node("price"), 2),
                WorkflowNode::Workflow {
                    id: "review".into(),
                    workflow_id: "confirm-order".into(),
                    version: "1".into(),
                },
            ],
        ),
    ))?;
    Ok(registry)
}

async fn wait_for(
    runtime: &Runtime,
    run_id: &ruza::RunId,
    expected: RunStatus,
) -> ruza::Result<Run> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(run_id).await?;
            if run.status == expected {
                return Ok(run);
            }
            if matches!(
                run.status,
                RunStatus::Failed
                    | RunStatus::Canceled
                    | RunStatus::Tripwire
                    | RunStatus::OutcomeUnknown
            ) {
                return Err(Error::Conflict(format!(
                    "order workflow did not complete: {:?}",
                    run.error
                )));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| Error::Internal("timed out waiting for order workflow".into()))?
}

#[tokio::main]
async fn main() -> ruza::Result<()> {
    let dir = tempfile::tempdir()?;
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry()?).await?;
    let result = run_order(&runtime).await;
    runtime.shutdown(Duration::from_secs(5)).await?;
    result
}

async fn run_order(runtime: &Runtime) -> ruza::Result<()> {
    let thread = runtime.create_thread(None, None).await?;
    let run = runtime
        .start(StartRun::new(
            "order-example",
            thread.id,
            Target::new(TargetKind::Workflow, "order-review"),
            json!(null),
        ))
        .await?;
    wait_for(runtime, &run.id, RunStatus::Suspended).await?;
    let wait = runtime
        .waits(&run.id, true)
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| Error::Internal("missing order input ticket".into()))?;
    println!("Local business workflow example, without using a model Provider.");
    println!("Enter a line of order JSON, for example:");
    println!(
        r#"[{{"product":"keyboard","quantity":2,"unit_price_cents":29900}},{{"product":"mouse","quantity":1,"unit_price_cents":9900}}]"#
    );
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    loop {
        let line = lines
            .next_line()
            .await?
            .ok_or_else(|| Error::Invalid("missing order input".into()))?;
        let input = match serde_json::from_str::<Vec<OrderItem>>(&line) {
            Ok(input) if !input.is_empty() => input,
            _ => {
                println!(
                    "Order must be a non-empty JSON array containing item, quantity, and unit price in cents. Please try again."
                );
                continue;
            }
        };
        runtime
            .resume(
                &run.id,
                ResumeRequest::from_data("submit-order", input)?
                    .with_node_instance_id(&wait.node_instance_id),
            )
            .await?;
        break;
    }
    let suspended = wait_for(runtime, &run.id, RunStatus::Suspended).await?;
    let approval = suspended
        .pending_approvals
        .first()
        .ok_or_else(|| Error::Internal("missing quote approval".into()))?;
    println!(
        "Quote pending confirmation: {}",
        serde_json::to_string_pretty(&approval.input)?
    );
    println!("Approve to generate confirmation? Enter y to approve, anything else to decline:");
    let decision = lines.next_line().await?.unwrap_or_default();
    if decision.trim().eq_ignore_ascii_case("y") {
        runtime
            .approve_tool_call(&run.id, &approval.call_id)
            .await?;
        let completed = wait_for(runtime, &run.id, RunStatus::Success).await?;
        println!(
            "Confirmation result: {}",
            serde_json::to_string_pretty(&completed.output)?
        );
    } else {
        runtime
            .decline_tool_call(
                &run.id,
                &approval.call_id,
                Some("user did not confirm quote".into()),
            )
            .await?;
        wait_for(runtime, &run.id, RunStatus::Failed).await?;
        println!("Declined; no confirmation was generated for this quote.");
    }
    println!(
        "Persisted node count: {}",
        runtime.nodes(&run.id).await?.len()
    );
    Ok(())
}
