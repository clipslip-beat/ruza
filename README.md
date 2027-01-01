<img src="https://github.com/clipslip-beat/ruza/raw/main/.github/assets/logo.svg" alt="Ruza logo" width="88">

# Ruza

**English** | [简体中文](https://github.com/clipslip-beat/ruza/blob/main/README.zh-CN.md)

**Ruza is a durable agent runtime for Rust.** Define tools, agents, and workflows in your own
application; Ruza runs them on a single SQLite file, pauses for approvals, and recovers from
crashes without losing work or repeating side effects.

- **Durable by default.** Run state, tool ledgers, events, and memory commit atomically in one
  SQLite transaction before anything is broadcast. Kill the process at any point and the next
  start picks up from the last commit.
- **Approvals you can trust.** A tool that needs approval pauses the run durably. The decision
  binds to the stored arguments and tool version, survives restarts, and an approved call never
  runs twice.
- **Honest recovery.** If a process dies after a tool started executing but before its result was
  stored, the call becomes `outcome_unknown` and waits for human reconciliation. Nothing is
  retried blindly.
- **A library first.** It runs inside your process, with no broker or database server to operate.
  Add `ruza-server` when you want the same runtime behind an HTTP and WebSocket API.

## See it recover

An agent charges a card. The process is killed in the middle of the charge, and a new process
opens the same database:

<img src="https://github.com/clipslip-beat/ruza/raw/main/.github/assets/crash-recovery.png" alt="The runtime reports the interrupted charge as unknown instead of retrying it, then finishes the run once a person records the outcome" width="604">

The runtime cannot know whether the charge went through, so it neither guesses nor retries: it
asks, records your answer, and continues the run. One card, one charge. Run it yourself from a
clone; the model is scripted, so it needs no API key
([source](https://github.com/clipslip-beat/ruza/blob/main/crates/ruza/examples/crash_recovery.rs)):

```sh
cargo run --locked -p ruza --example crash_recovery
```

> [!IMPORTANT]
> Ruza is an alpha developer preview (`0.1.0-alpha.3`). APIs and the SQLite schema still change,
> and nothing has been battle-tested in production.
> See [Status](#status) for what is verified and what is not.

**The runtime:**
[Install](#install) ·
[SDK guide](#building-with-the-sdk) ·
[Tools and approvals](#tools-and-approvals) ·
[Agents](#agents) ·
[Workflows](#workflows) ·
[Memory](#memory) ·
[HTTP API](#http-api-v1) ·
[Crates](#crates) ·
[Status](#status)

**The `ruza` command:**
[Server](#running-a-server-ruza-serve) ·
[Terminal agent](#example-application-the-ruza-terminal-agent) ·
[Configuration](#configuration-reference) ·
[MCP](#mcp-servers) ·
[Code Mode](#javascript-code-mode) ·
[WASM plugins](#webassembly-plugin-tools) ·
[Scripting](#scripting-with-exec)

## Install

Ruza needs Rust 1.97.1 or later. macOS and Linux are supported; on Windows the OS command sandbox
is unavailable.

### The library

```toml
[dependencies]
ruza = "0.1.0-alpha.3"
```

Continue with [Building with the SDK](#building-with-the-sdk). The crates have optional features
for MCP, OpenTelemetry, Code Mode, WebAssembly tools, and peer networking; see
[SDK features](#sdk-cargo-features).

### The `ruza` command

The command serves the runtime over HTTP, creates application projects, and includes an example
terminal agent. Cargo installs a pre-release only when you name its version:

```sh
cargo install --locked ruza-cli --version 0.1.0-alpha.3                          # default features
cargo install --locked ruza-cli --version 0.1.0-alpha.3 --features iroh,wasm     # add optional features
```

Prebuilt binaries for x86-64 Linux and Apple silicon Macs, with `iroh` and `wasm` included, are on
the [releases page](https://github.com/clipslip-beat/ruza/releases). The macOS binary is not
notarized. To build from a clone, run `cargo install --locked --path crates/ruza-cli`; `rustup`
installs the toolchain pinned in `rust-toolchain.toml`.

Its Cargo features:

| Feature | Default | Enables |
|---|---|---|
| `mcp` | yes | MCP servers as tool sources, `ruza mcp`, and `serve --mcp-workflow` / `--mcp-agent` |
| `otel` | yes | OpenTelemetry trace export with `serve --otlp-endpoint` |
| `code-mode` | yes | JavaScript Code Mode on the built-in QuickJS engine (`--code-mode`) |
| `wasm` | no | WebAssembly plugin tools (`--wasm-plugin-dir`, `[wasm_plugins]`) |
| `code-mode-wasm` | no | Code Mode on a WebAssembly component (`--code-mode-wasm`); implies `code-mode` and `wasm` |
| `feishu` | yes | A bot on Feishu or Lark with `serve --feishu` |
| `iroh` | no | Peer-authenticated QUIC: `serve --iroh`, `remote`, `sync`, `iroh-id`, `agent-binding`, remote agents |

## Building with the SDK

Your application registers tools, agents, and workflows on a `Registry`, then opens a `Runtime` on
a SQLite file:

```rust,ignore
use ruza::{AgentDefinition, AgentModel, Registry, Runtime, StartRun, Target, TargetKind};
use serde_json::json;

let mut registry = Registry::new();
registry.register_tool::<Order, Receipt, _>("place_order", "1", true, place_order)?; // requires approval
registry.register_agent(
    AgentDefinition::new("shop", "1", AgentModel::router("openai/gpt-5"))
        .with_instructions("Help the user order supplies.")
        .with_tools(["place_order"]),
)?;
let runtime = Runtime::open("shop.db", registry).await?; // recovers interrupted runs on startup
let thread = runtime.create_thread(None, None).await?;
let run = runtime
    .start(StartRun::new("req-1", &thread.id, Target::new(TargetKind::Agent, "shop"), json!("Order 2 keyboards")))
    .await?;
```

To start a new application, `ruza new my-app` creates a project that embeds the SDK and the `/v1`
server from crates.io, and `ruza dev --project my-app` runs it and restarts it on every change. Add
`--sdk-path /path/to/ruza` to build against a local checkout instead.

Every example below runs offline with scripted models:

| Example | Shows | Run |
|---|---|---|
| `crash_recovery` | An interrupted tool call, reconciled after a restart | `cargo run --locked -p ruza --example crash_recovery` |
| `agent_builder` | A tool, a scripted agent, one run | `cargo run --locked -p ruza --example agent_builder` |
| `workflow` | A workflow that pauses for approval | `cargo run --locked -p ruza --example workflow` |
| `workflow_approval` | Approvals, restart, and recovery across processes | `cargo run --locked -p ruza --example workflow_approval` |
| `workflow_composition`, `workflow_foreach` | Sub-workflows, `Map`, `ForEach` | `cargo run --locked -p ruza --example workflow_foreach` |
| `agent_review` | Candidate output review with feedback retries | `cargo run --locked -p ruza --example agent_review` |
| `memory` | Working memory, the memory tool, observation notes | `cargo run --locked -p ruza --example memory` |
| `document_retrieval` | Chunking and keyword search over documents | `cargo run --locked -p ruza --example document_retrieval` |
| `schedules_and_inbox` | Interval schedules and the per-thread inbox | `cargo run --locked -p ruza --example schedules_and_inbox` |
| `evaluation` | Datasets, experiments, built-in and custom scorers | `cargo run --locked -p ruza --example evaluation` |
| `embedded_server` | Your agents behind `/v1`, driven by the typed client | `cargo run --locked -p ruza-server --example embedded_server` |
| `offline` | The terminal interface without a provider | `cargo run --locked -p ruza-tui --example offline` |

`retrieval` (OpenAI embeddings) and `minimax_live_smoke` need API keys; `code_mode_wasm` needs the
`code-mode-wasm` feature and a built component.

### Runs, events, and recovery

- A **thread** is a conversation; a **run** executes one target (an agent, a workflow, or a single
  tool) on a thread. `Runtime::start` admits a run durably and returns immediately;
  `generate_agent` and `stream_agent` wait for or stream an agent run.
- An agent's input is a string, or an array of parts for models that read images:
  `[{"type": "text", "text": "What is this?"}, {"type": "image", "media_type": "image/png",
  "data": "<base64>"}]`. An image has `data`, `url`, or `file_id`, whichever the provider's API
  takes. One input may be up to 4 MiB, over `/v1` too.
- `request_id` makes starting idempotent: the same ID and request return the original run, a
  different request with the same ID returns a conflict. Keep it when retrying.
- IDs have their own types: `ThreadId`, `RunId`, and `CallId`. Passing a thread's ID where a run's is
  expected does not compile. They read like `&str` and are plain strings in JSON; turn text from
  outside into one with `RunId::from(text)`.
- `Runtime::events(run_id, after, limit)` pages the durable event log; `subscribe` and `watch_run`
  notify you of new commits. Reconnecting from a cursor never re-executes anything.
- A run is `waiting`, `running`, `suspended` (approval or input), `outcome_unknown`, or terminal
  (`success`, `failed`, `canceled`, `tripwire`). `Runtime::cancel` stops one; `shutdown` drains
  in-flight work before exit.
- On `Runtime::open`, interrupted runs resume from their last commit. Tools that started without a
  stored result become `outcome_unknown`; settle them with `Runtime::resolve(run, call,
  Resolution::Completed { output } | Resolution::Failed { error })`.
- Definition versions are immutable. The database remembers every tool, agent, and workflow version
  it has seen, so change a prompt, model, or schema under a new version; otherwise `Runtime::open`
  returns a conflict that names the definition. Keep the old version registered while its runs are
  unfinished, and pick the one new runs use with `Registry::set_current_definition`.

### Tools and approvals

```rust,ignore
// Typed input and output (JSON Schema from `schemars`); `true` means every call needs approval.
registry.register_tool::<Invoice, Receipt, _>("send_invoice", "1", true, |ctx, invoice| send(invoice))?;
registry.register_async_tool::<Query, Rows, _, _>("query", "1", false, |ctx, q| async move { run(q).await })?;
registry.set_tool_read_only("query", "1", true)?; // read-only tools may run concurrently in one turn

runtime.approve_tool_call(&run.id, &call_id).await?;
runtime.decline_tool_call(&run.id, &call_id, Some("use the staging account".into())).await?;
```

- Arguments that do not match a tool's schema go back to the model with the reason, so it can call
  again. The tool does not run, and nobody is asked to approve the call.
- A call to a tool the agent does not have also goes back to the model. None of the calls in that
  reply run. The step limit ends a run whose model keeps getting it wrong.
- Pending approvals are listed on `Run::pending_approvals` and by `Runtime::list_approvals`. The
  approved call executes with the stored arguments of the exact tool version, once.
- When a tool fails but knows how things stand, return `Error::tool_failure("no such order")`: the
  model reads the message and carries on. After any other error the runtime cannot tell what the
  tool did, so the call becomes `outcome_unknown` and the run waits for `Runtime::resolve`.
- Mark a tool that changes nothing with `Registry::set_tool_read_only`. Any error it returns goes to
  the model, so keep secrets out of the message, and stopping a run while it reads leaves nothing to
  resolve. A tool that panics or is running when the process dies stays `outcome_unknown`.
- A tool can pause itself and wait for outside input with `ToolSuspension` / `SuspendPayload`.
- `Runtime::invoke_tool` runs a single tool through the same ledger without an agent.
- `ruza_tools::register` or `register_with` adds the coding agent's file, edit, shell, and web
  tools (with sandbox and approval policy) to your own agents; `ruza_tools::skills` (`discover`,
  `instructions`, `register`) gives them skills.

### Agents

`AgentDefinition::new(id, version, model)` with:

| Builder | Purpose |
|---|---|
| `with_instructions`, `with_tools`, `with_limits` / `with_max_steps` | Prompt, granted tools, and step, timeout, and token limits |
| `with_model_settings` | Temperature, output tokens, timeouts, retries |
| `with_structured_output` | Validate the final answer against a JSON Schema, with bounded retries |
| `with_max_concurrent_tools` | How many read-only tools run at once in one turn |
| `with_input_processors`, `with_output_processors`, `with_tool_result_processors`, `with_llm_response_processors` | Rewrite or block content at each stage |
| `with_max_processor_retries` | Retry a turn with reviewer feedback ([`agent_review`](https://github.com/clipslip-beat/ruza/blob/main/crates/ruza/examples/agent_review.rs)) |
| `with_context_budget` | Keep each model request within a token budget ([Context management](#context-management)) |
| `with_response_cache` | Reuse the reply to an identical request that led to a successful run, for a set time: no tokens, but tools and reviews run as usual. Kept apart per thread resource (often a user) unless `ResponseCache::shared` |
| `with_fallback_models` | Models tried in order when a call fails before any output is published |
| `with_tool_search` | Advertise only always-on tools and `search_tools`; tools a search returns become callable from the next step |
| `with_delegates` | Let the agent hand tasks to child agents (`Registry::local_delegate_binding`, or remote over iroh); `with_delegate_description` tells the model what each is for |

- `AgentModel::router("provider/model")` uses the same providers as the CLI; `AgentModel::Scripted`
  replays fixed turns for tests.
- Budgets: `Runtime::start_with_budget` (or `budget` on `POST /v1/runs`) caps model calls, tool
  calls, tokens, child runs, and estimated cost for a run and everything it delegates. The cost
  limit, `max_cost_micro_usd`, is in millionths of a US dollar (`500000` is $0.50) and is checked
  before each model call, so the call that crosses it still completes. After a call without a known
  price, no further call starts.
- `Registry::register_agent_selector` picks a model and a subset of tools per request from private
  request context; the choice is frozen when the run is admitted.
- Processors register on `Registry::processors_mut()` / `register_processor`, including
  `ApiError` processors for provider failures and `register_output_stream` for streamed text.
- `Registry::register_input_moderation(id, version, InputModeration::new(model_ref, policy))` lets a
  model check each run's input against your policy before the agent's own model sees it; attach it
  with `with_input_processors`. A refused run ends as `tripwire`; without a verdict the run fails. Its
  tokens count toward the run's usage and budget. `register_input_review` does the same with your own
  asynchronous check, such as a moderation service. An input that was refused, or never got a verdict,
  stays visible in the thread but is left out of the history, summaries, and recall of later runs.
  Automatic recall searches before input processors and reviews run, so its embedding model receives
  the input exactly as it was sent.
- Built-in processors (`Registry::register_builtin_processors`): `ruza.unicode_normalize` folds
  text to NFKC and strips zero-width and bidirectional control characters that can hide
  instructions; `ruza.redact` replaces or blocks email addresses, phone numbers, Luhn-checked card
  numbers, IPv4 addresses, common API keys, private keys, and custom patterns. Use the
  `.tool_result` variants in `with_tool_result_processors`.
- Fallback models switch only while nothing of the failed call has been published, so a reply that
  has started streaming is never replaced or duplicated.
- A rate limit, an overload, or a dropped connection is retried with the same request while nothing
  of the failed call has been published: twice by default, set with `ModelSettings::with_max_retries`
  (`0` turns it off). Waits follow the provider's `Retry-After` or back off exponentially. A wait of
  more than a minute, or one that would pass the step timeout, fails the call instead. With fallback
  models, only the last one is retried.
- Errors: match on typed variants such as `Error::ContextBudgetExceeded`, `Error::ThreadBusy`, and
  `Error::ShuttingDown`, or on `Error::code()`; messages are for people. `ruza::schemars` re-exports
  the schema derive the SDK uses.

### Context management

- **Token counting.** `ruza::count_tokens` uses the `o200k_base` encoding as a provider-neutral
  estimate. Within a run, estimates are scaled by the input tokens the provider reported for the
  previous request.
- **Per-request budget.** `ContextBudget::new(max_input_tokens)` (default thresholds: act at 80%,
  trim to 50%) on `AgentDefinition::with_context_budget` or the `context_budget` field of an
  `AgentConfig`. Older tool output is elided first; if that is not enough, the oldest earlier
  conversation turns and whole tool exchanges are left out and the instructions say so. The
  trimmed request is checkpointed with the model attempt, so recovery sends exactly what was sent,
  and elision never moves backwards, which keeps the request prefix stable for prompt caching.
  Requests to `anthropic/…` models mark that prefix for caching when the agent has tools or the
  thread has earlier messages.
  Each `step-start` event carries a `context` object with the estimate and what was trimmed.
- **Images in history.** An earlier image counts as 6 400 characters of the history window, however
  large its data is, and one window carries at most 4 MiB of image data. Summaries, titles, and
  recall read `[image]` in its place.
- **Conversation compaction.** `Registry::set_conversation_compaction(
  ConversationCompactionConfig::new(model_ref))` summarizes the older part of a thread with a
  registered model source once `compact_at_tokens` (default 48 000) of history is unsummarized,
  keeping the most recent messages verbatim. Summaries are thread messages with the `summary` role;
  each folds in the one before it, and later runs receive the newest summary plus the messages after
  it, so every message reaches the model exactly once. Jobs run in the background, survive
  restarts, and are discarded if another summary landed first. `Runtime::compact_thread` (or
  `POST /v1/threads/{id}/compact`) summarizes on demand.
- **Summaries within a run.** With `.with_summarize_runs(true)`, the same model also summarizes the
  oldest tool calls of a long run, output included, when the run comes close to its
  `ContextBudget`. It works in the background, and the summary replaces those calls once the budget
  needs the room; until it is ready, older output is elided as above. Its tokens and cost count
  toward the run's usage and budget.

### Workflows

```rust,ignore
use ruza::{RetryPolicy, Workflow, WorkflowNode as N};

registry.register_workflow(Workflow::new("triage", "1", N::sequence("root", vec![
    N::tool("fetch", "fetch_ticket").with_retry(RetryPolicy::new(3, 500)),
    N::branch("urgent", N::tool("check", "is_urgent"), N::agent("escalate", "oncall", None), None),
    N::for_each("notify", N::tool("send", "notify_owner"), 4),
    N::wait_input::<String>("confirm", "Close the ticket?"),
])))?;
```

Nodes: `tool`, `agent`, `delegate`, `sub_workflow`, `sequence`, `parallel(max_concurrency)`,
`branch`, `while_loop` / `dountil` / `dowhile` (bounded iterations), `for_each(max_concurrency)`,
`map` (JSON pointer and field projections; `MapField::Reference` reads the workflow input, an
earlier node's output, or the request context, and `MapField::Template` fills
`{{step:fetch:/id}}`-style placeholders), `sleep` / `sleep_until` (durable timers),
`wait_input` / `wait_signal` (pause for outside input; resume with `Runtime::resume` or a signal).
Tool nodes retry with `RetryPolicy` (backoff and per-attempt timeout). `TypedStep` / `TypedChain` build workflows
from typed Rust steps, and `WorkflowState` keeps typed state with compare-and-swap updates.
Limits: concurrency up to 1024, loops up to 100000 iterations, retries up to 1000 attempts.

### Memory

[`memory`](https://github.com/clipslip-beat/ruza/blob/main/crates/ruza/examples/memory.rs) shows each piece:

- **Working memory**: text per thread or per resource (for example a user), updated with a
  compare-and-swap revision through `Runtime::get_working_memory` / `update_working_memory`, or by
  the model via `Registry::register_working_memory_tool` (tool `ruza_memory_update`).
- **Observation notes**: `Registry::set_observation_memory` keeps short notes from each successful
  agent run and gives them to later runs in the thread. `set_semantic_observation_memory` has a
  model write the notes instead; with `scope: ObservationScope::Resource` the notes follow a
  resource (for example one user) across all of its threads. Hosts manage notes with
  `add_observation`, `list_observations`, and `prune_observations`.
- **Titles**: `Registry::set_thread_titles(ThreadTitleConfig::new(model_ref))` titles threads after
  their first successful turn. Only placeholder titles are replaced; a title a person chose stays.
- **Forking a thread**: `Runtime::fork_thread` copies a thread, or only what happened up to a
  given run, so that both can go on in different ways. The original stays as it is.
- **Moving a thread**: `Runtime::export_thread` returns a thread as one JSON document with its
  messages, notes, and ended runs, and `import_thread` stores it in another workspace, where the
  next run reads the same conversation ([example](#move-a-session-to-a-server-and-back)).
- **Deletion**: `Runtime::delete_thread` removes a thread for good: its messages, notes, documents,
  and runs, with the work those runs started. `delete_resource` removes everything about a resource,
  for example one user. Both fail, and remove nothing, while a run has not ended. The freed space in
  the database file is overwritten; backups that an upgrade left next to it are yours to delete.
- **Recall**: `register_message_recall` and `register_semantic_recall` retrieve earlier messages or
  documents by similarity and freeze the hits when the run is admitted. Message recall compares the
  first 16 KiB of each message. Hits that do not fit are left out: `max_chars` of the policy limits
  their text, and memory and retrieved text together may take 16 KiB of a run.

### Retrieval

Documents belong to a thread or resource scope. `ingest_document` / `ingest_text` embed chunks for
vector search; `ingest_keyword_document` / `ingest_keyword_text` index them for SQLite FTS5
keyword search. Chunking supports character, recursive, Markdown, code, sentence, and token
(`ChunkStrategy::Token`, sizes in `o200k_base` tokens) strategies, and JSON content is handled
automatically. Search with `search` (vector), `search_keywords`,
`search_hybrid` (both, fused), or `search_hybrid_reranked`, each with metadata filters
(`*_filtered`). See [`document_retrieval`](https://github.com/clipslip-beat/ruza/blob/main/crates/ruza/examples/document_retrieval.rs) and
[`retrieval`](https://github.com/clipslip-beat/ruza/blob/main/crates/ruza/examples/retrieval.rs).

### Schedules, tasks, and the thread inbox

[`schedules_and_inbox`](https://github.com/clipslip-beat/ruza/blob/main/crates/ruza/examples/schedules_and_inbox.rs) shows both:

- `Runtime::create_schedule(ScheduleSpec::new(id, target, input, trigger))` with
  `ScheduleTrigger::Once`, `Interval`, or `Cron` (five fields or aliases such as `@daily`, with
  `L`, `#`, and `W`; evaluated at `offset_minutes` or in an IANA `timezone`, following
  daylight-saving changes). Each due tick becomes exactly one task
  and run, even across restarts. `OverlapPolicy` decides what happens while the previous run is
  still active, and `MissedPolicy` how ticks missed while the process was down are handled. Pause,
  resume, list fires, or delete with the matching methods.
- `enqueue_task(TaskSpec::new(request_id, target, input, due_at))` starts one run at a given time;
  tasks can be listed, cancelled, and retried.
- `enqueue_thread_message` queues a request for a thread that is busy; queued requests start in
  order once the thread is free. Webhooks use the same inbox.

### Conversations on chat platforms

A channel connects an agent to a chat app or another place where people write. You implement
`ChannelAdapter::send` for the platform and pass incoming messages to the runtime; it keeps one
thread per conversation and remembers across restarts what has been received and sent:

```rust
let target = Target::new(TargetKind::Agent, "helper");
let config = ChannelConfig::new("team-chat", target).with_approvers(["U024BE7LH"]);
registry.register_channel(config, Arc::new(TeamChat::new()))?;

// For every incoming message, for example in the handler of the platform's webhook:
runtime
    .receive_channel_message(ChannelMessage::new("team-chat", chat_id, message_id, sender_id, text))
    .await?;
```

- A message that the platform delivers twice starts one run. Messages of a conversation run in
  order; archive its thread to start over.
- The reply is stored together with the end of the run and goes to the conversation the message came
  from. The model cannot choose another one. Results of background work follow the same way.
- What certainly did not arrive is sent again. If nobody can tell, because the process stopped or the
  platform did not answer, the delivery becomes `Unknown` and waits for `resolve_channel_delivery`
  instead of being posted twice. If the platform drops repeated IDs, say so with `dedupe_window`, and
  the runtime tries again by itself.
- Tool approvals are sent to the conversation when the channel has approvers, and
  `decide_channel_approval` accepts an answer only from them, in that conversation. Approvals that a
  delegated child agent waits for are not sent yet.

The `feishu` feature has an adapter for Feishu and Lark, `ruza::channels::feishu::Feishu`. It receives
messages over the platform's long connection, so the bot needs no public address:

```rust
let feishu = Feishu::new(FeishuConfig::new(app_id, app_secret).with_allowed_senders(["ou_7d8a6e"]))?;
registry.register_channel(ChannelConfig::new("feishu", target), Arc::new(feishu.clone()))?;
let runtime = Runtime::open("bot.sqlite", registry).await?;
feishu.listen(&runtime, "feishu").await?;
```

[`ruza serve --feishu`](#a-bot-on-feishu-or-lark) does the same without code. For other platforms, the
[module documentation](https://docs.rs/ruza/latest/ruza/channels/) has a complete example.

### Evaluations

[`evaluation`](https://github.com/clipslip-beat/ruza/blob/main/crates/ruza/examples/evaluation.rs) runs a dataset through a workflow and scores
it:

- `save_dataset_version` stores immutable dataset versions; `start_experiment` runs every case as
  a durable run (idempotent by `request_id`), and `compare_experiments` compares two experiments
  case by case.
- Built-in scorers: `Exact`, `Contains`, `Schema`, `Regex`, `PatternMatch`, `Similarity`,
  `JsonMatch`, `ToolTrajectory`, and `Budget`. Write your own with `register_custom_scorer` or
  `register_async_scorer`, build multi-stage scorers with `register_scorer_pipeline`, or use an
  agent as judge (`ScorerKind::Judge`). A scorer may return `NotScorable` instead of a number.
- `score_run_async` scores a finished run in the background. `Registry::set_live_scoring` samples
  completed production runs deterministically and scores them as they finish;
  `LiveScoringConfig::with_eligibility` limits it to given targets, a target kind, or runs whose
  request context carries given values.

### Background workflows and remote agents

Register an exact local workflow as a launch tool, then grant that tool to the parent Agent
with `with_tools`. With `ruza serve`, for example, this makes the built-in echo workflow
available to published Agents that explicitly include `launch_echo@1` in their tool list:

```sh
ruza serve --database bot.db --background-workflow launch_echo=mcp-echo@1
```

An SDK host can register the same binding with
`Registry::register_background_workflow(tool_id, tool_version, workflow_ref)`.
The model calls `launch_echo` with `{"input":{"text":"hello"}}` and receives a `task_id`.
The parent can finish its turn while the workflow runs on a separate thread.

When the workflow reaches a known terminal state, the runtime queues its result on the
original thread. Earlier messages retain their place in the queue. Once the thread is free,
a new run of the same Agent receives the result and resumes work. The launch uses the parent's
tool budget. The workflow run and the continuation each consume one child-run slot when a
shared budget is configured. A tool with an unknown outcome waits for reconciliation.

Use `GET /v1/background-tasks/{id}` to inspect the child, inbox and continuation IDs and
statuses, or `GET /v1/runs/{id}/background-tasks` to list a parent's tasks. When a result
exceeds the inline limit, use the child run ID to retrieve the full output. On reconnect,
resume the continuation's event stream with its own run ID and cursor.

To run an Agent on another machine in the background, build the CLI with `--features iroh`. On
the remote node running `ruza serve --iroh`, export the exact Agent with
`--agent-export worker@1 --agent-allow PARENT_PUBLIC_KEY`. While it is online, use the
parent's existing key to save the remote public key, workspace identity, Agent version,
definition hash and step limit in the parent's configuration.

```sh
ruza agent-binding --endpoint "$WORKER_PUBLIC_KEY" --key ./parent.key \
  --agent worker@1 --tool launch_worker@1 > background-agents.json
ruza serve --database parent.db --iroh --iroh-key ./parent.key \
  --iroh-allow "$HTTP_CLIENT_PUBLIC_KEY" --token-env RUZA_TOKEN \
  --background-agents background-agents.json
```

The HTTP allowlist selects the peers allowed to connect to the parent HTTP service. The remote
Agent grant is configured separately on the worker. An SDK host can use
`Registry::register_background_agent(tool_id, tool_version, binding)`
with a frozen remote `DelegateBinding`. Grant `launch_worker@1` to the parent Agent. Its
tool argument is `{"input":"task text"}`, up to 16 KiB of UTF-8. The parent can start
from the saved configuration while the worker is offline. Keep each node's database and
identity key across restarts so the pending call can find its original remote run.

In the background task response, `task.run_id` identifies the local workflow that tracks
the call. `remote_child.invocation_id` identifies the delegation and `remote_child.run_id`
comes from the remote acceptance receipt. `continuation_run_id` identifies the new run
on the original parent thread. Inspect `remote_child.status` for the worker's outcome.
Unreachable peers remain pending. Uncertain side effects or lost history require
reconciliation. Local shared budgets cover the tracking workflow and continuation.
The remote node enforces its own execution limits.

### Serve and connect clients

[`embedded_server`](https://github.com/clipslip-beat/ruza/blob/main/crates/ruza-server/examples/embedded_server.rs) is the whole loop: your
registry behind `/v1`, a client that starts a run, follows its events over WebSocket, and approves
a tool call.

```rust,ignore
let runtime = Arc::new(Runtime::open("app.db", registry).await?);
let listener = tokio::net::TcpListener::bind("127.0.0.1:4111").await?;
let config = ServerConfig { token: Some(token), ..ServerConfig::default() };
ruza_server::serve(listener, runtime, config).await?;     // or serve_with_shutdown

let client = ruza_client::ApiClient::new(ConnectionConfig { base_url, token })?;
let run = client.start(StartRequest { /* request_id, thread_id, target, input, … */ }).await?;
let mut events = client.socket(&run.id, 0).await?;           // resume later from events.cursor()
```

`ServerConfig` also takes [users](#several-users), webhooks, a browser origin, static assets, an
embedder for retrieval, MCP exports, and an OTLP endpoint. `ruza-tui` is a library too: the `ruza`
interface runs against any `/v1` server.

### Observability

`Runtime::trace` (and `GET /v1/runs/{id}/trace`) returns a run's spans: model calls, tools, and
nested runs. With the `otel` feature, `ServerConfig::otlp_endpoint` (or `serve --otlp-endpoint`)
exports them to an OpenTelemetry collector over OTLP/HTTP.

`Runtime::get_run_usage` (and `GET /v1/runs/{id}/usage`) returns what a run used, in total, per
model, and per run: model calls, input tokens (with the cached part), output tokens, and cost in
US dollars. It reads the stored events, so it works during a run, after a restart, and without a
budget.

- Delegated and background runs on the same machine are included. Delegations to other machines are
  only counted, in `remote_children`.
- The cost is the provider's own figure when it reports one, otherwise an estimate from public list
  prices, also behind a custom base URL. It is not a bill.
- Missing figures are counted, not treated as zero: `unreported_calls` have no token count, and
  `unpriced_calls` have no known price or only a partial one. `cost_usd` is null when no call has a
  known price.

```rust
let usage = runtime.get_run_usage(&run.id).await?;
println!("{} input tokens, cost {:?}", usage.total.input_tokens, usage.total.cost_usd);
```

### SDK Cargo features

| Crate | Feature | Enables |
|---|---|---|
| `ruza` | `mcp` | MCP client and server (`ruza::mcp`) |
| `ruza` | `feishu` | Feishu and Lark as a channel (`ruza::channels::feishu`) |
| `ruza` | `iroh` | Peer-to-peer transport and cross-process delegation (`ruza::network`) |
| `ruza` | `otel` | OpenTelemetry OTLP trace export |
| `ruza` | `code-mode` | JavaScript Code Mode on QuickJS |
| `ruza` | `wasm`, `code-mode-wasm` | WebAssembly plugin tools; Code Mode on a WebAssembly component |
| `ruza` | `test-hooks` | Deterministic crash-window injection for tests; never enable in production |
| `ruza-server` | `mcp`, `otel` (default), `iroh` | The same capabilities in the server |

`ruza` has no default features.

## HTTP API (`/v1`)

`ruza-server` (and `ruza serve`) exposes the runtime over HTTP and WebSocket; `ruza-client`
is a typed client for all of it.

- **Auth.** Send `Authorization: Bearer <token>` when the server has a token (always required off
  loopback). Browsers cannot set headers on WebSockets: `POST /v1/ws-tickets` with
  `{"run_id": …}` returns a single-use ticket valid for 30 seconds; connect with `?ticket=…`.
  [Users](#several-users) have tokens of their own and see only their own threads.
- **Errors** are `{"error":{"code":…,"message":…}}`. A reused `request_id` with a different request
  returns 409, input that fails a schema returns 422. A second run on a busy thread returns 409
  `thread_busy`, a history that cannot fit the context budget 422 `context_budget_exceeded`, and a
  runtime that is stopping 503 `shutting_down`.
- **Events.** `GET /v1/runs/{id}/events?after=SEQ&limit=N` pages the durable log;
  `GET /v1/runs/{id}/events/ws?after=SEQ` streams it. Reconnect with the last `seq` you saw.
  `/v1/runs/{id}/progress/ws` carries live tool output, best-effort and not replayed.

| Area | Endpoints |
|---|---|
| Catalog | `GET /v1/catalog`, `GET /v1/definitions/{kind}/{id}/versions[/{version}]` |
| Threads | `GET,POST /v1/threads`, `GET,PUT,DELETE /v1/threads/{id}`, `GET /v1/threads/{id}/messages`, `POST /v1/threads/{id}/compact`, `POST /v1/threads/{id}/fork`, `GET /v1/threads/{id}/export`, `POST /v1/threads/import`, `DELETE /v1/resources/{id}` (everything about a user or other resource) |
| Thread inbox | `GET,POST /v1/threads/{id}/inbox`, `POST /v1/threads/{id}/inbox/{inbox_id}/cancel` |
| Runs | `GET,POST /v1/runs` (body: `request_id`, `thread_id`, `target`, `input`, optional `budget`, `request_context`), `GET /v1/runs/{id}`, `GET /v1/runs/suspended`, `POST /v1/runs/{id}/cancel`, `GET /v1/runs/{id}/nodes` |
| Approvals | `GET /v1/runs/{id}/approvals`, `POST /v1/runs/{id}/tool-calls/{call_id}/approve`, `POST /v1/runs/{id}/tool-calls/{call_id}/decline` (`{"reason": …}`) |
| Recovery | `POST /v1/runs/{id}/calls/{call_id}/resolve` (`{"resolution":"completed","output":…}` or `{"resolution":"failed","error":{…}}`) |
| Waits and signals | `GET /v1/runs/{id}/waits`, `POST /v1/runs/{id}/resume`, `GET,POST /v1/runs/{id}/ruza-signals` |
| Delegated children | `GET /v1/runs/{id}/children[/{child_id}]`, `POST …/children/{child_id}/cancel`, `…/approvals/{approval_id}`, `…/resolve` |
| Code Mode | `GET /v1/runs/{id}/code-mode-calls` |
| Background tasks | `GET /v1/background-tasks/{id}`, `GET /v1/runs/{id}/background-tasks` |
| Tasks and schedules | `GET,POST /v1/tasks`, `GET /v1/tasks/{id}`, `POST /v1/tasks/{id}/cancel`, `…/retry`; `GET,POST /v1/schedules`, `GET,DELETE /v1/schedules/{id}`, `POST …/pause`, `…/resume` |
| Memory | `GET,PUT /v1/{threads,resources}/{id}/working-memory`, `GET,POST /v1/{threads,resources}/{id}/observations`, `POST …/observations/prune` |
| Documents and search | `GET,POST /v1/{threads,resources}/{id}/documents`, `DELETE …/documents/{source_id}`, `POST /v1/{threads,resources}/{id}/retrieval/search` |
| Evaluations | `GET /v1/datasets`, `POST /v1/datasets/{id}/versions`, `GET /v1/datasets/{id}/versions/{version}`, `GET,POST /v1/experiments`, `GET /v1/experiments/{id}`, `POST …/cancel`, `…/resume`, `GET /v1/experiments/compare` |
| Scores | `GET,POST /v1/runs/{id}/scores`, `POST /v1/runs/{id}/scores/exact` |
| Tracing and usage | `GET /v1/runs/{id}/trace`, `POST /v1/runs/{id}/trace/export`, `GET /v1/runs/{id}/usage` |
| Agent configuration | `GET,PUT /v1/config/agents/{id}/draft`, `POST …/publish`, `POST …/preview` |
| Model providers | `GET /v1/providers`, `PUT /v1/providers/{id}`, `GET /v1/model-sources` |
| Webhooks | `POST /v1/hooks/{name}` (per-binding token) |
| MCP | `/mcp` when MCP exports are configured |
| A2A | `POST /a2a/{agent}` and `GET /a2a/{agent}/.well-known/agent-card.json` when [A2A](#agents-of-other-frameworks-over-a2a) is configured (per-client token; the card is public) |

## Running a server: `ruza serve`

`ruza serve` hosts the `/v1` HTTP and WebSocket API on one SQLite database. Use it to keep
sessions running after a client disconnects, to share agents, or to try the API without writing
code. What it serves:

- **The coding agent**, when you pass `--model` (it works on `--cd DIR`).
- **Sample definitions** for exploring the API: workflows `demo` (one approval), `mcp-echo`
  (echoes `{"text": …}`), and `wait-demo` (waits for input), plus the scripted `demo-agent`.
- **Sample assistants** per provider with `--openai-model`, `--anthropic-model`, `--ollama-model`,
  and the other `--<provider>-model` flags.

Your own tools, agents, and workflows run in your own binary that embeds `ruza-server`; see
[Serve and connect clients](#serve-and-connect-clients).

```sh
export RUZA_TOKEN=$(openssl rand -hex 32)
ruza serve --bind 0.0.0.0:4111 --token-env RUZA_TOKEN \
  --database ./ruza.db --model openai/gpt-5 --cd /srv/project

ruza --server https://agents.example.com    # any ruza client; reads RUZA_TOKEN
```

| Flags | Purpose |
|---|---|
| `--database`, `--bind`, `--token-env` | Storage (default `ruza.db`), listen address (default `127.0.0.1:4111`), and the bearer token's environment variable; a non-loopback address requires a token |
| `--users FILE` | People with their own tokens and threads ([below](#several-users)) |
| `--allowed-origin`, `--assets` | Allow one browser origin, and serve a directory of static files next to the API |
| `--model`, `--base-url`, `--cd`, `--approval` | Serve the coding agent on a project directory |
| `--code-mode`, `--code-mode-wasm`, `--wasm-plugin-dir` | Code Mode and WebAssembly plugin tools |
| `--feishu FILE` | A bot on Feishu or Lark ([below](#a-bot-on-feishu-or-lark)) |
| `--webhooks FILE` | External event endpoints ([below](#trigger-a-run-from-an-external-event)) |
| `--background-workflow TOOL=WORKFLOW@VERSION`, `--background-agents FILE` | Tools that start background work ([SDK guide](#background-workflows-and-remote-agents)) |
| `--observation-memory`, `--observation-model`, `--reflection-model` | Conversation notes for agents ([Memory](#memory)) |
| `--mcp-workflow`, `--mcp-agent` | Expose definitions over MCP at `/mcp` |
| `--a2a FILE` | Let agents of other frameworks call yours over A2A ([below](#agents-of-other-frameworks-over-a2a)) |
| `--openai-embedding-model` | Embeddings for the document and retrieval endpoints |
| `--otlp-endpoint` | Export traces to an OpenTelemetry collector |
| `--iroh` and `--iroh-*`, `--agent-export`, `--agent-allow`, `--print-ticket` | [Peers over iroh](#peers-over-iroh) |

### Several users

`ruza serve --users users.json` gives each person a token of their own next to the server's:

```json
[{"name":"ann","token_env":"ANN_TOKEN"},{"name":"bob","token_env":"BOB_TOKEN"}]
```

Ann's threads, notes, and documents belong to the resource `user:ann`. With her token she can start
and follow runs, approve their tool calls, and delete her data; anything of Bob's answers 404 as if
it did not exist. Everything else in the API needs the server's own token (`--token-env`, required
here), which still reaches all threads. In your own server, set `ServerConfig::users`.

Users share the agents that the server offers and what those agents can touch, so do not give people
who must not see each other's files an agent with file or shell tools on one directory. There are no
quotas per user.

### Move a session to a server and back

Start on your laptop, go on at a server that has more time or more access, and take the result home:

```sh
export RUZA_TOKEN=…    # yours on that server
ruza sessions export thr_… | ruza --server https://agents.example.com sessions import -
ruza --server https://agents.example.com resume thr_…
ruza --server https://agents.example.com sessions export thr_… | ruza sessions import -
```

The session keeps its ID, so an import extends the copy that is already there. If both copies went
on, the import is refused and changes nothing. Only finished work moves: end or cancel a run first.
Files stay where they are, so move those with Git, and so do documents added for retrieval. An
export holds what tools returned, so treat the file like the session itself.

### A bot on Feishu or Lark

`ruza serve --feishu bot.json` lets people talk to an agent in a chat. The server connects to the
platform, so it needs no public address:

```json
{
  "app_id": "cli_a1b2c3",
  "app_secret_env": "FEISHU_APP_SECRET",
  "agent": "ruza",
  "allowed_senders": ["ou_7d8a6e"],
  "approvers": ["ou_7d8a6e"]
}
```

1. In the [developer console](https://open.feishu.cn/app), create a custom app with the bot capability
   and the permissions `im:message:send_as_bot`, `im:message.p2p_msg:readonly` and, for groups,
   `im:message.group_at_msg:readonly`.
2. Start the server with the app's secret in `FEISHU_APP_SECRET`. `agent` is the ID of an agent that it
   serves: `ruza` is the coding agent of `--model`.
3. In the console, choose the long connection for events and for callbacks, subscribe to
   `im.message.receive_v1` and `card.action.trigger`, and publish a version.

People are named by their open ID (`ou_…`), which differs from app to app. To find yours, start with
an empty `allowed_senders` and write to the bot: the log names whom it ignored. `"*"` allows everyone
who can reach the bot; the coding agent shows them any file of its project. Tools that need approval
ask in the chat, and only `approvers` can answer.

In a group, the bot answers when it is mentioned. Every chat and every topic is a conversation of its
own, and `/new` starts it over. The bot reads text, not pictures or files. For Lark, add
`"base_url": "https://open.larksuite.com"`.

### Trigger a run from an external event

Create a thread with `POST /v1/threads`, then configure `ruza serve --webhooks hooks.json`
against the same database. Each binding names an existing thread and an exact registered target.
For example, the built-in `mcp-echo` workflow accepts an object with a `text` field.

```json
[{"name":"build","token_env":"BUILD_HOOK_TOKEN","thread_id":"YOUR_THREAD_ID","target":{"kind":"workflow","id":"mcp-echo","version":"1"}}]
```

Set `BUILD_HOOK_TOKEN` to a distinct secret shared with the event producer. Send requests over
loopback or HTTPS with the binding's token and a stable event ID:

```sh
curl --fail-with-body -X POST http://127.0.0.1:4111/v1/hooks/build \
  -H "Authorization: Bearer ${BUILD_HOOK_TOKEN}" -H 'Content-Type: application/json' \
  -d '{"event_id":"build-42","input":{"text":"Build 42 passed"}}'
```

HTTP 202 acknowledges a durable inbox item. A busy thread queues it until it can run.
Retrying the same event with the same input returns the original item; changing its input
returns HTTP 409. An authorized API client can track the run through the thread inbox and
`/v1/runs/{id}/events`. Configure any external result delivery separately.

### Agents of other frameworks over A2A

Agents built with other frameworks can give tasks to yours over
[A2A](https://a2a-protocol.org) 1.0 (JSON-RPC and SSE streaming). Name the agents and the clients
in a file and pass it with `--a2a a2a.json`; an embedded server sets `ServerConfig::a2a`.

```json
{
  "public_url": "https://agents.example.com",
  "agents": [
    {
      "id": "support", "version": "1", "name": "Support", "description": "Answers questions about orders.",
      "budget": {"max_total_tokens": 50000}
    }
  ],
  "clients": [{"name": "partner", "token_env": "PARTNER_A2A_TOKEN"}]
}
```

Clients find the agent through its card at
`https://agents.example.com/a2a/support/.well-known/agent-card.json`; the first agent's card is
also at `/.well-known/agent-card.json`.

- An A2A task is a run and a context is a thread, so tasks survive a restart and you see them under
  `/v1`. The threads of a client belong to the resource `a2a:partner`.
- Each client has its own token, which gives no access to `/v1`, and sees only its own tasks.
- Clients cannot approve tool calls. The task reports `TASK_STATE_AUTH_REQUIRED` until you decide
  through `/v1`. When a tool asks for input, the client answers it.
- Not supported: push notifications, the gRPC and HTTP+JSON bindings, files other than images, and
  context IDs made up by the client.

### Peers over iroh

Build `ruza-cli` with `--features iroh` to connect machines with peer-authenticated QUIC: every
node has a key file, its public key is its endpoint ID (`ruza iroh-id --key FILE`), and every
capability needs an explicit allowlist entry.

```sh
# Server: accept the HTTP API over iroh from one client key, and print a pairing ticket
ruza serve --iroh --token-env RUZA_TOKEN --iroh-allow "$CLIENT_ID" --print-ticket

# Client: forward a local port to it, then use it like any server
ruza remote --ticket "ruza-ticket-v1:…" --key ./client.key --bind 127.0.0.1:4111
ruza --server http://127.0.0.1:4111
```

- **Agents across machines.** `--agent-export worker@1 --agent-allow PEER_ID` lets a peer
  describe, submit to, observe, and cancel that exact agent version. Progress streams live over
  `ruza/v1/agent-stream`. `ruza agent-binding` pins a remote agent for
  [background use](#background-workflows-and-remote-agents).
- **Workspace sync.** `--iroh-sync-dir DIR --iroh-sync-allow PEER_ID [--iroh-sync-write]` lets
  peers `ruza sync pull` (and, with write access, `push`) SHA-256-verified file bundles.
- **Tickets.** `--print-ticket` prints self-contained `ruza-ticket-v1:…` strings that `remote`,
  `sync`, and `agent-binding` accept instead of `--endpoint`.

Public-internet NAT traversal is not verified yet (see [Status](#status)).

## Example application: the `ruza` terminal agent

`ruza` is a coding agent for the terminal, built on the runtime to show it in a complete
application: approvals, resumable sessions, and crash recovery all come from the runtime, and the
interface reaches it only through the `/v1` API.

```sh
export OPENAI_API_KEY=...            # or ANTHROPIC_API_KEY, GEMINI_API_KEY, etc.
cd ~/code/your-project
ruza --model openai/gpt-5
```

Want to try it immediately without an API key? Run a scripted offline session or connect to a
local Ollama model:

```sh
ruza --offline                                      # keyless demo session in a temp workspace
cargo run --locked -p ruza-tui --example offline    # run the offline demo straight from source
ruza --model ollama/qwen3-coder                     # local Ollama (no API key needed)
```

`ruza` opens an interactive session on the current directory. The agent explores the project
with parallel read-only tools, proposes edits and shell commands, and asks before running them:

<img src="https://github.com/clipslip-beat/ruza/raw/main/.github/assets/terminal-agent.png" alt="The terminal agent waits for approval of an edit and shows the change" width="839">

Every command:

| Command | What it does |
|---|---|
| `ruza [PROMPT]` | Interactive session in the current project (optionally sends a first prompt) |
| `ruza exec [PROMPT]` | One non-interactive run; reply on stdout, activity on stderr ([details](#scripting-with-exec)) |
| `ruza resume [ID]` | Reopen the latest session, or a specific `thr_…` session |
| `ruza sessions [rename\|archive\|fork\|export\|import\|delete]` | List, rename, archive, copy, [move](#move-a-session-to-a-server-and-back), or delete this project's sessions (`--json` for scripts) |
| `ruza resolve [RUN] [CALL]` | Inspect and reconcile calls whose outcome is unknown after a crash |
| `ruza doctor` | Check configuration, provider keys, OS sandbox, MCP setup, and the session store |
| `ruza models` | List the models a provider or custom `--base-url` endpoint exposes |
| `ruza serve` | Serve the `/v1` HTTP and WebSocket API ([details](#running-a-server-ruza-serve)) |
| `ruza mcp` | Serve workflows and non-interactive agents to an MCP client over stdio |
| `ruza new PATH [--sdk-path DIR]` | Create an application project that embeds the SDK and server |
| `ruza dev [--project DIR]` | Rebuild and restart that project whenever `src/` or `Cargo.toml` changes |
| `ruza remote`, `sync`, `iroh-id`, `agent-binding` | iroh networking ([details](#peers-over-iroh)); needs the `iroh` feature |

Run `ruza <command> --help` for every flag.

### Models and providers

Models use `provider/model` identifiers:

| Provider | Example | Environment variables |
|---|---|---|
| `openai` / `openai-chat` | `openai/gpt-5`, `openai-chat/gpt-4.1` | `OPENAI_API_KEY` (optional `OPENAI_BASE_URL`) |
| `openai-compatible` | `openai-compatible/qwen3-coder` | `OPENAI_API_KEY` or `RUZA_API_KEY` + `base_url` |
| `anthropic` | `anthropic/claude-sonnet-4-5` | `ANTHROPIC_API_KEY` (optional `ANTHROPIC_BASE_URL`) |
| `gemini` | `gemini/gemini-2.5-pro` | `GEMINI_API_KEY` |
| `deepseek` | `deepseek/deepseek-chat` | `DEEPSEEK_API_KEY` |
| `openrouter` | `openrouter/anthropic/claude-sonnet-4-5` | `OPENROUTER_API_KEY` |
| `ollama` | `ollama/qwen3-coder` | Keyless local default (optional `OLLAMA_API_BASE_URL`) |
| `groq`, `mistral`, `xai` | `groq/llama-3.3-70b-versatile`, `mistral/codestral-latest`, `xai/grok-3` | `GROQ_API_KEY`, `MISTRAL_API_KEY`, `XAI_API_KEY` |
| `minimax` / `minimax-cn` | `minimax/MiniMax-M2` | `MINIMAX_API_KEY` |

Pass `--model`, set `RUZA_MODEL`, or set `model` in `~/.ruza/config.toml`. Custom gateways and
local servers support automatic model discovery:

```sh
# List models exposed by a custom OpenAI-compatible, Anthropic, Gemini, or Ollama endpoint
ruza models --base-url "https://gateway.example.com/v1" --api-key "$MY_KEY"

# Start directly from a custom base URL without specifying --model; discovers models automatically
# and registers them for the interactive /model picker inside the TUI
RUZA_API_KEY="$MY_KEY" ruza --base-url "https://gateway.example.com/v1"
```

When a provider is rate limited or overloaded, the agent waits and tries the same request again, up
to five times, before the prompt fails. With `fallback_models`, it moves on to the next model right
away and only waits on the last one.

If the project root contains `AGENTS.md` (or `RUZA.md`), up to 32 KiB of it is loaded into the
agent's instructions automatically so repository conventions and build commands apply in every
session.

Skills hold instructions for particular kinds of tasks. Put each in a directory with a `SKILL.md`
that starts with front matter:

```markdown
---
name: release-notes
description: Write release notes from merged changes in the house style.
---
Steps, conventions, and pointers to files next to this one.
```

Skills come from `.ruza/skills/` in the project and `~/.ruza/skills/` (the project wins on a name
clash). The agent sees each name and description and reads the full text with the `load_skill` tool
only when a task needs it. New sessions are titled by the session model after their first reply.

### Prompts as slash commands

A prompt you use often can live in a Markdown file. `.ruza/commands/review.md` in the project, or
`~/.ruza/commands/review.md` for all projects, becomes `/review`, also in `ruza exec`:

```markdown
---
description: Review the staged changes
---
Review the staged changes. Look at $ARGUMENTS first, and run the tests before you answer.
```

`$ARGUMENTS` is everything after the command, and `$1` to `$9` are single words (quote those with
spaces). Without a placeholder, the arguments go at the end. The description is optional. Built-in
commands keep their names, and the project wins over your home directory.

### Configuration reference

Command-line flags override environment variables, which override `~/.ruza/config.toml`.
Setting `RUZA_HOME` relocates the entire `~/.ruza` directory. API keys come from environment
variables (or `--api-key` for one-off invocations) and are never written to disk, snapshots, or
logs.

```toml
model = "anthropic/claude-sonnet-4-5"
models = ["openai/gpt-5", "ollama/qwen3-coder"]  # extra models available via /model
approval = "on-request"
sandbox = "workspace-write"

[mcp_servers.github]
command = "github-mcp-server"
args = ["stdio"]

[wasm_plugins.word_stats]
wasm = "plugins/word_stats.wasm"
allow_read_fs = true
read_only = true
```

| Key | Default | Meaning |
|---|---|---|
| `model` | — | Default model as `provider/model` |
| `models` | `[]` | More models to switch to with `/model` |
| `base_url` | provider default | Endpoint override; required for `openai-compatible` |
| `discover_models` | `false` | Query `base_url`'s model list at startup and offer it in `/model` |
| `temperature` | provider default | Sampling temperature, `0.0..=2.0` |
| `approval` | `on-request` | `on-request` (alias `ask`), `auto-edit`, or `full-auto` (alias `never`) |
| `sandbox` | `workspace-write` | `workspace-write` or `off` for shell commands |
| `network` | `false` | Allow network access inside sandboxed shell commands |
| `pass_env` | `[]` | API key variables that shell commands may read; all of Ruza's own are hidden by default |
| `web` | `true` | Offer the `web_fetch` and `web_search` tools |
| `subagents` | `true` | Offer the read-only `explorer` and `reviewer` subagents |
| `max_subagents` | `8` | Subagents running at once, `1..=32`; more wait for a free slot |
| `max_steps` | `1000` | Model calls per prompt, `1..=10000` |
| `max_output_tokens` | `8192` | Output token limit per model call |
| `context_tokens` | per model (`128000` if unknown) | Model context window; each request stays within it minus `max_output_tokens` |
| `compact_at_tokens` | 25% of `context_tokens` (8192–120000) | Summarize older messages once this much history is unsummarized; `0` turns it off |
| `fallback_models` | `[]` | `provider/model` list tried in order when the model fails before replying |
| `titles` | `true` | Title new sessions with the session model after the first reply (`ruza exec` and `ruza serve` leave this off) |
| `context_chars` | `400000` | History characters sent with each prompt |
| `compact_at_chars` | 75% of `context_chars` | Client-side compaction, only for servers that cannot summarize themselves; `0` disables it |
| `[mcp_servers.<name>]` | — | MCP tool servers ([details](#mcp-servers)) |
| `[wasm_plugins.<name>]` | — | WebAssembly plugin tools ([details](#webassembly-plugin-tools)) |

| Environment variable | Used for |
|---|---|
| `RUZA_MODEL`, `RUZA_BASE_URL`, `RUZA_API_KEY` | Same as `--model`, `--base-url`, `--api-key` |
| `RUZA_HOME` | Location of config, plugins, caches, and per-project session stores (default `~/.ruza`) |
| `RUZA_SERVER`, `RUZA_TOKEN` | Connect to a running server instead of the local one (`--server`, `--token`) |
| `BRAVE_API_KEY`, `TAVILY_API_KEY`, `SEARXNG_URL` | `web_search` backends; DuckDuckGo is the keyless fallback |
| Provider keys (`OPENAI_API_KEY`, …) | See [Models and providers](#models-and-providers) |

### Sessions and commands

```sh
ruza                                         # start a new interactive session in the current directory
ruza "explain src/main.rs"                   # start a new session with an initial prompt
ruza -C ~/code/other                         # work on another project directory
ruza resume                                  # resume the latest session of this project
ruza resume thr_0193…                        # resume a specific session ID
ruza sessions                                # list sessions (works offline without API keys)
ruza sessions rename thr_0193… "parser fix"  # rename a session
ruza sessions archive thr_0193…              # archive a session (`--json` outputs machine-readable JSON)
ruza resolve                                 # inspect and reconcile interrupted `outcome_unknown` calls
ruza doctor                                  # verify config, provider keys, OS sandbox, and store health
```

Each project directory gets an isolated SQLite store under `~/.ruza/projects/`. Close your
terminal mid-approval, reboot, and run `ruza resume`: the exact pending approval is still there.
One `ruza` process owns a project store at a time; starting a second process reports that the
workspace lock is busy.

| Key | Action |
|---|---|
| `Enter` | Send prompt (prompts entered while the agent is busy are queued for the next turn) |
| `Shift+Enter`, `Ctrl+J`, or trailing `\` | Insert a new line |
| `↑` / `↓` | Navigate prompt history or picker overlays |
| `Alt+B` / `Alt+F`, `Ctrl+K` | Jump backward/forward by word; delete to end of line |
| `Tab` | Autocomplete `/` slash commands |
| `Esc` | Dismiss overlay or interrupt the active run |
| `Ctrl+C` | Interrupt run; clear composer; press twice on an empty prompt to exit |
| `PgUp` / `PgDn` | Scroll the transcript |

Type `/` in the composer for interactive commands:

| Command | Action |
|---|---|
| `/new`, `/clear` | Start a fresh session |
| `/resume` | Open the session picker to resume an earlier session |
| `/model [id]` | List configured models or switch the active model |
| `/image <path>` | Attach a picture to your next message |
| `/fork [n]` | Continue in a copy of the session; `/fork 1` leaves out your last message and puts it back into the input to edit. Files stay as they are |
| `/rename <title>` | Rename the current session |
| `/undo` | Revert file changes from the last turn and inform the agent |
| `/diff` | Display current workspace `git diff` output in the transcript |
| `/export [path]` | Export the conversation transcript to a Markdown file |
| `/compact` | Summarize older messages now; the session continues in place with the summary |
| `/resolve` | Reconcile `outcome_unknown` tool calls (`f` failed, `c` completed) |
| `/approvals [reset]` | List or clear session-wide `"always"` tool approvals |
| `/status`, `/help`, `/quit` | Show session & connection details, keybindings & commands, or exit |

Context is managed in tokens at two levels. Within one prompt, when a request would pass 80% of
the model's window, the oldest tool output is replaced with short notices (the newest results stay
intact, and calls stay paired with their results); the full output stays in the session. Across
prompts, once `compact_at_tokens` of history is unsummarized, the session model writes a summary of
the older messages in the background, and later prompts carry the summary plus the recent messages.
Earlier tool calls also remain as concise summaries, so follow-ups like
`"now fix the failing assertion"` keep track of which files were read and which commands ran.

### Tools, subagents, and approvals

| Tool | Purpose | `on-request` (default) | `auto-edit` | `full-auto` |
|---|---|---|---|---|
| `read_file`, `list_dir`, `find_files`, `search` | Explore the workspace concurrently; honors `.gitignore` while indexing dotfiles like `.github` | runs | runs | runs |
| `delegate_explorer`, `delegate_reviewer` | Parallel read-only subagents for codebase exploration and diff review | runs | runs | runs |
| `write_file`, `edit_file`, `multi_edit` | Create files, replace text, or apply atomic multi-hunk edits with unified diffs | asks | runs | runs |
| `shell` | Run commands in an isolated process group inside the OS sandbox (default timeout 120 s, live output) | asks | asks | runs |
| `web_fetch`, `web_search` | SSRF-protected web page reader and web search (`BRAVE_API_KEY`, `TAVILY_API_KEY`, `SEARXNG_URL`, or DuckDuckGo fallback) | asks | asks | runs |
| MCP tools | Tools from configured MCP servers (`<server>__<tool>`) | asks (unless `trust = true`) | asks (unless `trust = true`) | runs |

When prompted for approval:
- `y` approves this single call.
- `a` approves this tool for the remainder of the session.
- `n` declines the call.
- `r` declines the call and lets you type instructions telling the agent what to do instead.

If `ruza` loses power or receives `SIGKILL` after a tool starts running external side effects
but before its outcome commits, recovery marks that call `outcome_unknown` and pauses the session.
You can inspect the arguments and reconcile it interactively in the TUI (`f` to record that it
failed or had no effect, `c` to record that it completed, or `/resolve`) or from the command line:

```sh
ruza resolve                                   # list unknown calls in this project's sessions
ruza resolve run_0193… --failed --message "never reached the API"
ruza resolve run_0193… nod_0193…:1:0 --output '{"status":"sent"}'   # it did happen; record the result
ruza resolve run_0193… --output '"sent"' --end  # record it, but end the run there
```

A completed call lets the run continue, which takes the agent it started with: the same model,
approval and sandbox options, and project instructions. If any of those changed, `--end` (in the
TUI, `/resolve end`) records the result and ends the run. `--failed` ends it as well, unless a Code
Mode script made the call: the script then receives the failure. The session accepts new prompts
afterwards, and the agent is told what a run that failed or was canceled had already done: its tool
calls, how each one ended, and which never ran.

Every workspace file path is canonicalized to block path traversal and symlinks escaping the
project root, and every edit records an undo checkpoint. `shell` executes inside an OS sandbox
(Seatbelt on macOS, Landlock on Linux): commands may read the system, write only inside the
project and temporary directories, cannot modify `.git/hooks` or `.git/config` (including worktrees
and submodules), and have no network access unless `--network` or `network = true` is set. If the
host platform cannot enforce the sandbox, commands are refused unless `--sandbox off` is explicitly
configured. Only use `full-auto` inside a disposable environment.

Command output is stored with the session and sent to the model provider, so commands do not
inherit the API keys Ruza uses for models and web search, nor `RUZA_TOKEN`. If your project's
tests need one, list it: `pass_env = ["OPENAI_API_KEY"]`. Other variables are passed on unchanged.
This prevents accidental leaks; it does not stop a hostile program running under your account.

### MCP servers

Ruza can consume tools from MCP servers and serve its own workflows and agents to MCP clients.
Both need the `mcp` feature, which is on by default.

To give the coding agent tools from an MCP server, add it to `~/.ruza/config.toml`. Its tools
appear as `<server>__<tool>` and need approval unless the server is trusted:

```toml
[mcp_servers.github]                             # stdio MCP server
command = "github-mcp-server"
args = ["stdio"]
tools = ["*"]                                    # or an explicit allowlist of tool names
trust = false                                    # true skips approval prompts for this server
timeout_secs = 60

[mcp_servers.docs]                               # Streamable HTTP MCP server
url = "https://mcp.example.com/mcp"
headers = { Authorization = "$DOCS_MCP_TOKEN" }  # leading `$` expands from the environment
```

| Field | Meaning |
|---|---|
| `command`, `args` | Launch a stdio server (use either this or `url`) |
| `url`, `headers` | Connect to a Streamable HTTP server; header values starting with `$` are read from the environment |
| `tools` | Tools to expose; `["*"]` (default) exposes every tool the server lists |
| `trust` | Run this server's tools without asking (default `false`) |
| `timeout_secs` | Per-call timeout |

Servers that only speak the 2026-07-28 version of MCP, which has no `initialize` handshake, work
too. A stdio server of that kind is started twice, because it refuses the handshake first.

To use Ruza from an MCP client, serve definitions over stdio or HTTP:

```sh
ruza mcp --database app.db --workflow mcp-echo    # stdio, for editors and desktop clients
ruza mcp --model openai/gpt-5 --mcp-agent ruza  # expose the coding agent (runs in full-auto)
ruza serve --mcp-workflow mcp-echo                # Streamable HTTP at /mcp, same auth as /v1
```

Only non-interactive agents can be exported, because an MCP client cannot answer approvals.
SDK hosts use the `ruza::mcp` module directly: `McpConnection::connect_with` /
`connect_http_with` take `McpClientOptions::with_elicitation(handler)` to answer servers that ask
the user for input while a tool runs (without a handler, the client does not offer elicitation),
and `subscribe_resource` plus `resource_events` report resource changes.

### JavaScript Code Mode

Enable Code Mode for the local coding agent with `ruza --code-mode` or for a single
request with `ruza exec --code-mode "Sum the amounts in the files named in manifest.txt"`.
The standard CLI includes QuickJS and creates a fresh JavaScript context for each script.
On a server, enable it with `ruza serve --code-mode`; a published Agent must explicitly
include `execute_js@1` and the tools it needs.

In an SDK host built with feature `code-mode`, call
`registry.register_code_mode("execute_js", "1")?` and include the wrapper in the Agent's
`with_tools` list. The model sends an object with a `code` string containing an async
function body. For example, grant read-only `list_items` and `get_amount` and an
approval-required `save_report` to the same Agent:

```js
const ids = await tools.call("list_items", {});
let total = 0;
for (const id of ids) {
  const row = await tools.call("get_amount", { id });
  total += row.amount;
}
const report = { count: ids.length, total };
await tools.call("save_report", report);
return report;
```

Each call uses the exact external tool version authorized for this run. Unguarded reads
execute immediately. An approval-required call pauses the script and shows the tool,
version, child call ID and computed arguments. Approve that child call in the CLI or TUI
to continue. Declining ends this script without dispatching the pending call. Earlier
approved writes remain committed. Tools that can write without approval stay outside the
script, including when an automatic edit policy is in effect.

An HTTP client can read `pending_approvals` on the run and POST to
`/v1/runs/{id}/tool-calls/{call_id}/approve` or `/decline` using the child call ID.
Send an empty JSON object or a JSON object containing `reason` when declining. Repeating
the same decision and reason returns the recorded decision. Each later write gets its own ID.

Use `GET /v1/runs/{id}/code-mode-calls`, optionally with `?outer_call_id=...`, or
`Runtime::list_code_mode_calls` to inspect the child IDs, ordinals, versions, inputs,
results and statuses. At an approval boundary the runtime releases the VM. It reconstructs
JavaScript state in a fresh VM by matching each earlier call's ordinal, tool version and
arguments and supplying the recorded model-visible result. Completed handlers and their
budgets are consumed only once. The approved handler receives the persisted arguments.
A mismatch stops execution. Automatic reconstruction requires an actual recorded
approval boundary. If an approved write started and its result was lost, the run lists
the **child call ID** in `unknown_calls`. Verify the effect in the destination first.
For example, if the tool returns a string and you verified the write succeeded:

```sh
ruza resolve RUN_ID
ruza resolve --code-mode RUN_ID CHILD_CALL_ID --output '"saved"'
```

Supply the tool's declared JSON result. For a hosted run, use the same `--server`
connection, or POST `{"resolution":"completed","output":"saved"}` to
`/v1/runs/{id}/calls/{child_call_id}/resolve`. A local runtime needs the original
agent, tool versions and backend. Local `resolve` keeps its executor alive until the run
finishes or needs further input. Inspection alone leaves queued scripts available to
that executor. The child ledger records `reconciled_at`. The script
receives the recorded model-visible value and continues after that call. Earlier reads
and writes retain their results across restarts. Repeating the same submission with the
same run and child IDs has no additional effect. A conflicting submission returns HTTP
409, and an output that fails the tool's schema returns 422. Each subsequent guarded
call still requires its own approval.

Scripts with approval-capable tools must use reconstructible inputs. Pass time or random
values as data if needed; ambient clocks and `Math.random()` are unavailable in this mode.
Scripts may be authored in JavaScript or TypeScript (type annotations, `interface`, `type`,
generics, `as`, and `satisfies` are erased deterministically before execution), and the tool
advertisement includes generated TypeScript declarations alongside the JSON schema list.
Call tools with `await tools.call(name, args)` or `await tools.<name>(args)`, and fan out
independent unguarded read-only tools concurrently via `Promise.all([...])` or `await tools.all([...])`
(up to 8 concurrent calls per batch while preserving deterministic request-order ordinals in the
durable ledger; batches containing approval-gated or invalid calls fall back to strict sequential
dispatch). The default limits include 32 calls, 64 KiB of source and 10 seconds
per active segment. Waiting for a decision uses no VM slot or execution time. Reopen
with the same registered tool versions and backend.

To use a WebAssembly engine, build the CLI with the additional `code-mode-wasm` feature.
From the repository root, build the reference JS component and select it explicitly:

```sh
./examples/code-mode-component/build.sh
cargo run --locked -p ruza-cli --features code-mode-wasm -- exec \
  --code-mode-wasm ./examples/code-mode-component/artifacts/js.component.wasm "Inspect the manifest"
```

Building the reference component uses Node.js and npm once. The CLI executes the prebuilt
component using Wasmtime and caches the AOT-compiled artifact under `~/.ruza/cache/wasm/`
(verified with a SHA-256 envelope and `0600` permissions) so subsequent startups skip cold
recompilation. Its content hash is part of the frozen tool definition. It exposes the same
JSON tool bridge without WASI imports; its tool calls run one at a time. The reference component
includes the `run-resumable-v1` entry point for approvals. Components with only the original `run`
entry point keep their read-only behavior. SDK hosts can use `WasmtimeBackend::load_cached` and
`register_code_mode_with_backend` to select their backend.

### WebAssembly plugin tools

Build with `--features wasm` to load capability-sandboxed WebAssembly tools. Each plugin is a
`.wasm` file plus a manifest. Put manifests (`*.toml`) in `~/.ruza/plugins/`, pass
`--wasm-plugin-dir DIR`, or configure `[wasm_plugins.<name>]` in `~/.ruza/config.toml`. SDK hosts
call `Registry::register_wasm_tool`.

Both WebAssembly Component Model plugins (`ruza:tool-plugin@0.1.0`) and zero-toolchain Core
WebAssembly modules (exporting `memory`, `alloc`, and `execute`, with optional `ruza_host`
imports) are supported. `examples/wasm-tool-plugin/` is a complete Core module plugin with its
manifest:

```sh
rustup target add wasm32-unknown-unknown
cd examples/wasm-tool-plugin
cargo build --release --target wasm32-unknown-unknown
ruza --wasm-plugin-dir .            # loads plugin.toml; the agent can now call word_stats
```

| Manifest field | Default | Meaning |
|---|---|---|
| `wasm` | required | Path to the `.wasm` file, relative to the manifest (or `RUZA_HOME` in `config.toml`) |
| `id`, `version` | file stem or table key, `"1"` | Tool ID and immutable version |
| `description`, `title` | — | Text shown to the model and in interfaces |
| `input_schema`, `output_schema` | any JSON | JSON Schema strings for the tool's input and output |
| `allow_read_fs` | `false` | Read workspace files (symlink escapes are blocked) |
| `allow_write_fs` | `false` | Write workspace files (never `.git/hooks` or `.git/config`) |
| `allowed_http_hosts` | `[]` | Hosts the plugin may call over SSRF-safe HTTP |
| `read_only` | `false` | Mark the tool read-only; only honored without write or HTTP capabilities |
| `require_approval` | `true` with write/HTTP access | Override the approval requirement |
| `timeout_ms`, `max_memory_bytes` | engine defaults | Per-call time and linear-memory limits |

Plugins receive no ambient host access. Compiled modules are cached under
`~/.ruza/cache/wasm/`. Pure read-only plugins work in concurrent agent turns and Code Mode.

### Scripting with `exec`

```sh
ruza exec "list the public functions in src/lib.rs"             # reply on stdout, tool activity on stderr
cat task.md | ruza exec                                         # read prompt from stdin
ruza exec --auto-edit "fix compiler warnings in src/"           # allow file edits without prompting
ruza exec --full-auto --timeout 300 "run tests and fix bugs"    # non-interactive run with a 300 s timeout
ruza exec --max-cost 0.50 "review the last commit"              # start no further model call after $0.50
ruza exec --image shot.png "rebuild this page in index.html"    # PNG, JPEG, GIF or WebP, for models that read them
ruza exec --output-schema bug.json "find the bug in src/parse.rs" | jq .line  # JSON that fits a schema, for scripts
ruza exec --json "run the tests" > events.jsonl                 # stream every durable run event as JSONL
ruza exec --session thr_0193… "now add unit tests for edge cases"
ruza exec --session thr_0193… --fork "try it without the extra dependency"  # in a copy
```

`exec` prompts for approvals when stdin is a terminal and declines them otherwise. Pressing
`Ctrl+C` requests graceful run cancellation before exiting, and exit code `0` is returned only
when the run succeeds.

When the run ends, a line on stderr says what it used, for example
`usage: 2 model calls · 200 in (180 cached) · 6 out · ~$0.0002`. The cost is an estimate from list
prices; a `+` after it marks calls without a complete price. `--max-cost` uses the same prices: the
call that crosses the limit still completes, and a model without a known price stops after its first
call.

## Crates

| Crate | Kind | Purpose |
|---|---|---|
| [`ruza`](https://github.com/clipslip-beat/ruza/tree/main/crates/ruza) | library | The durable runtime and its SDK: agents, workflows, schedules, memory, hybrid retrieval, evaluations, MCP, delegation |
| [`ruza-tools`](https://github.com/clipslip-beat/ruza/tree/main/crates/ruza-tools) | library | Sandboxed file, multi-edit, shell, and SSRF-safe web fetch/search tools with approval policies and undo checkpoints |
| [`ruza-server`](https://github.com/clipslip-beat/ruza/tree/main/crates/ruza-server) | library | Axum `/v1` HTTP and WebSocket server driving a `ruza::Runtime` |
| [`ruza-client`](https://github.com/clipslip-beat/ruza/tree/main/crates/ruza-client) | library | Typed HTTP and WebSocket client for the `/v1` protocol |
| [`ruza-tui`](https://github.com/clipslip-beat/ruza/tree/main/crates/ruza-tui) | library | Ratatui terminal interface speaking strictly `/v1` |
| [`ruza-cli`](https://github.com/clipslip-beat/ruza/tree/main/crates/ruza-cli) | binary `ruza` | `serve`, `mcp`, `new`, and `dev` for the runtime; the example terminal agent with `exec`, `resume`, `sessions`, `resolve`, and `doctor` |

Clients start runs, approve or reconcile calls, and subscribe to events over WebSocket; reconnecting
resumes from a durable sequence cursor and never re-executes a model turn or tool call. Local
interactive sessions run the exact same `/v1` protocol over a token-protected loopback listener
inside the `ruza` process.

## Status

**Validation coverage (local macOS and Linux CI):**
- Formatting (`cargo fmt --check`), Clippy (`-D warnings`), rustdoc (`-D warnings`), default and
  `--all-features` workspace build checks, the all-features test suite, and isolated minimal-feature SDK tests
  (`cargo test -p ruza --no-default-features`).
- Real `/v1` HTTP and WebSocket servers with bearer-token authentication on both durable cursor
  event sockets and live tool-progress sockets.
- Multi-process `SIGKILL` crash injection and cold restarts across all three crash windows (before
  tool execution, after side effects but before SQLite commit, and after commit before WebSocket
  broadcast), plus interactive and CLI `outcome_unknown` reconciliation.
- Dual-process `iroh` nodes with explicit peer allowlists and cross-process delegation, end-to-end
  TUI sessions (approvals, live command output, `/undo`, `/compact`, resume), and OS command
  sandboxing (macOS Seatbelt locally and Linux Landlock in CI, where sandbox tests fail instead of
  skipping when Landlock is unavailable), including `.git/hooks` and `.git/config` write protection.

**Not verified in CI:**
- Live third-party cloud model and embedding APIs (CI runs deterministic scripted models and local
  mock HTTP servers; live provider endpoints require user-supplied API keys).
- Public-internet NAT traversal and relay failover for `iroh` (CI tests local multi-process peers).
- Windows (where OS-level command sandboxing is unavailable and running shell commands requires
  `--sandbox off`).

## Contributing

Rust 1.97.1 is pinned by `rust-toolchain.toml`. Before sending a change, run:

```sh
./scripts/verify.sh   # README links, fmt, check, clippy, rustdoc, all-features and minimal-feature tests
```

Keep changes focused, add tests for behavior changes, and never put API keys, tokens, absolute
local paths, or databases in code, fixtures, or logs. Contributions are accepted under the same
dual license as the project.

Releases are cut by pushing a `v<version>` tag that matches the workspace version:
[`release.yml`](https://github.com/clipslip-beat/ruza/blob/main/.github/workflows/release.yml) runs the full gate, publishes every crate to
crates.io, and attaches prebuilt `ruza` binaries with their third-party license texts to a GitHub
release. API documentation for `main` is published to GitHub Pages by
[`docs.yml`](https://github.com/clipslip-beat/ruza/blob/main/.github/workflows/docs.yml); released crates are documented on docs.rs.

Report security issues privately through
[GitHub security advisories](https://github.com/clipslip-beat/ruza/security/advisories/new), not in
public issues.

## License

Ruza is dual-licensed under [MIT](https://github.com/clipslip-beat/ruza/blob/main/LICENSE-MIT) or [Apache-2.0](https://github.com/clipslip-beat/ruza/blob/main/LICENSE-APACHE), at your option.
Dependencies keep their own licenses; prebuilt archives list them in `THIRD-PARTY-LICENSES.txt`.
