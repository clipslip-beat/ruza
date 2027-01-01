<img src=".github/assets/logo.svg" alt="Ruza 标志" width="88">

# Ruza

[English](README.md) | **简体中文**

**Ruza 是一个面向 Rust 的持久化 Agent 运行时（Agent Runtime）。** 在你自己的应用中定义工具、Agent 和工作流；Ruza 将它们运行在单个 SQLite 文件上，遇到需要审批的操作时暂停，并在崩溃后恢复执行——既不丢失进度，也不重复产生副作用。

- **默认持久化。** 运行状态、工具账本、事件与记忆在任何消息广播前，于同一个 SQLite 事务中原子提交。随时终止进程，下次启动都会从最近一次提交处继续。
- **可信赖的审批机制。** 需要审批的工具会持久化暂停当前运行。审批决定与已存储的参数及工具版本绑定，跨重启依然有效，且已批准的调用绝不会运行两次。
- **如实恢复。** 如果进程在工具开始执行后、结果存储前退出，该调用会变为 `outcome_unknown` 并等待人工对账。绝不盲目重试。
- **库优先的设计。** 它直接运行在你的进程内，无需运维消息代理或数据库服务器。当你需要为同一运行时提供 HTTP 和 WebSocket API 时，再引入 `ruza-server` 即可。

## 崩溃恢复演示

一个 Agent 正在执行银行卡扣款。进程在扣款中途被强行终止，随后一个新进程打开了同一个数据库：

<img src=".github/assets/crash-recovery.png" alt="运行时将中断的扣款报告为未知状态而非盲目重试，待人工记录结果后再继续完成本次运行" width="604">

运行时无法得知扣款是否已经成功，因此它既不猜测，也不重试：而是向人工确认、记录你的回答，然后继续执行本次运行。一张卡，只扣一次款。克隆仓库后即可亲自运行该示例；其中使用的模型为脚本化模拟，无需 API Key（[源码](crates/ruza/examples/crash_recovery.rs)）：

```sh
cargo run --locked -p ruza --example crash_recovery
```

> [!IMPORTANT]
> Ruza 目前处于 Alpha 开发者预览阶段（`0.1.0-alpha.2`）。API 与 SQLite 表结构仍在变动中，
> 也尚未经过生产环境的实战检验。
> 已验证与未验证的范围请参见[项目状态](#项目状态)。

**运行时：**
[安装](#安装) ·
[SDK 指南](#使用-sdk-构建) ·
[工具与审批](#工具与审批) ·
[Agent](#agent) ·
[工作流](#工作流) ·
[记忆](#记忆) ·
[HTTP API](#http-api-v1) ·
[Crates](#crates) ·
[项目状态](#项目状态)

**`ruza` 命令：**
[服务端](#运行服务端ruza-serve) ·
[终端 Agent](#示例应用ruza-终端-agent) ·
[配置参考](#配置参考) ·
[MCP](#mcp-服务端) ·
[代码模式](#javascript-代码模式) ·
[WASM 插件](#webassembly-插件工具) ·
[脚本化运行](#使用-exec-脚本化运行)

## 安装

Ruza 需要 Rust 1.97.1 或更高版本。支持 macOS 和 Linux；在 Windows 上无法使用操作系统命令沙箱。

### 作为库使用

```toml
[dependencies]
ruza = "0.1.0-alpha.2"
```

接下来请参阅[使用 SDK 构建](#使用-sdk-构建)。各 crate 为 MCP、OpenTelemetry、代码模式、WebAssembly 工具以及对等网络提供了可选特性；参见 [SDK Cargo 特性](#sdk-cargo-特性)。

### `ruza` 命令

该命令可通过 HTTP 暴露运行时、创建应用项目，并附带一个示例终端 Agent。只有显式指定版本号，Cargo 才会安装预发布版本：

```sh
cargo install --locked ruza-cli --version 0.1.0-alpha.2                          # default features
cargo install --locked ruza-cli --version 0.1.0-alpha.2 --features iroh,wasm     # add optional features
```

[releases 页面](https://github.com/clipslip-beat/ruza/releases)提供了适用于 x86-64 Linux 和 Apple Silicon Mac 的预构建二进制文件，已内置 `iroh` 与 `wasm` 特性。macOS 二进制文件未经过公证（notarized）。如需从克隆的仓库源码构建，请运行 `cargo install --locked --path crates/ruza-cli`；`rustup` 会自动安装 `rust-toolchain.toml` 中锁定的工具链。

`ruza` 命令的 Cargo 特性：

| 特性 | 默认 | 启用内容 |
|---|---|---|
| `mcp` | 是 | 将 MCP 服务端作为工具来源、`ruza mcp` 以及 `serve --mcp-workflow` / `--mcp-agent` |
| `otel` | 是 | 通过 `serve --otlp-endpoint` 导出 OpenTelemetry 链路追踪 |
| `code-mode` | 是 | 基于内置 QuickJS 引擎的 JavaScript 代码模式（`--code-mode`） |
| `wasm` | 否 | WebAssembly 插件工具（`--wasm-plugin-dir`、`[wasm_plugins]`） |
| `code-mode-wasm` | 否 | 基于 WebAssembly 组件的代码模式（`--code-mode-wasm`）；隐含启用 `code-mode` 和 `wasm` |
| `feishu` | 是 | 通过 `serve --feishu` 运行飞书或 Lark 机器人 |
| `iroh` | 否 | 对等节点认证 QUIC：`serve --iroh`、`remote`、`sync`、`iroh-id`、`agent-binding`、远程 Agent |

## 使用 SDK 构建

你的应用在 `Registry` 上注册工具、Agent 和工作流，然后在 SQLite 文件上打开一个 `Runtime`：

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

要新建应用，`ruza new my-app` 会创建一个嵌入了 crates.io 上的 SDK 与 `/v1` 服务端的项目，`ruza dev --project my-app` 则会在每次修改时重新构建并重启。如需改用本地检出的代码构建，可加上 `--sdk-path /path/to/ruza`。

以下每个示例都使用脚本化模型离线运行：

| 示例 | 演示内容 | 运行命令 |
|---|---|---|
| `crash_recovery` | 中断的工具调用，在重启后进行人工对账 | `cargo run --locked -p ruza --example crash_recovery` |
| `agent_builder` | 一个工具、一个脚本化 Agent、一次运行 | `cargo run --locked -p ruza --example agent_builder` |
| `workflow` | 会暂停等待审批的工作流 | `cargo run --locked -p ruza --example workflow` |
| `workflow_approval` | 跨进程的审批、重启与恢复 | `cargo run --locked -p ruza --example workflow_approval` |
| `workflow_composition`、`workflow_foreach` | 子工作流、`Map`、`ForEach` | `cargo run --locked -p ruza --example workflow_foreach` |
| `agent_review` | 带反馈重试的候选输出审查 | `cargo run --locked -p ruza --example agent_review` |
| `memory` | 工作记忆、记忆工具、观测笔记 | `cargo run --locked -p ruza --example memory` |
| `document_retrieval` | 文档分块与关键词搜索 | `cargo run --locked -p ruza --example document_retrieval` |
| `schedules_and_inbox` | 间隔定时调度与按线程划分的收件箱 | `cargo run --locked -p ruza --example schedules_and_inbox` |
| `evaluation` | 数据集、实验、内置及自定义评分器 | `cargo run --locked -p ruza --example evaluation` |
| `embedded_server` | 位于 `/v1` 后的自定义 Agent，由强类型客户端驱动 | `cargo run --locked -p ruza-server --example embedded_server` |
| `offline` | 不依赖模型提供方的终端界面 | `cargo run --locked -p ruza-tui --example offline` |

`retrieval`（OpenAI embeddings）与 `minimax_live_smoke` 需要 API Key；`code_mode_wasm` 需要 `code-mode-wasm` 特性及已构建好的组件。

### 运行、事件与恢复

- **线程（thread）** 是一段对话；**运行（run）** 在线程上执行一个目标（Agent、工作流或单个工具）。`Runtime::start` 会持久化准入一次运行并立即返回；`generate_agent` 和 `stream_agent` 则等待或流式输出一次 Agent 运行。
- Agent 的输入可以是字符串，对于支持图片输入的模型，也可以是片段数组：`[{"type": "text", "text": "这是什么？"}, {"type": "image", "media_type": "image/png", "data": "<base64>"}]`。图片支持 `data`、`url` 或 `file_id`，具体取决于提供方 API 的要求。单次输入最大支持 4 MiB，通过 `/v1` 调用时同样适用。
- `request_id` 使启动具备幂等性：相同的 ID 与请求会返回原始运行，相同 ID 但请求不同则返回冲突。重试时请保留它。
- 各类 ID 都有各自的类型：`ThreadId`、`RunId` 和 `CallId`。在需要运行 ID 的地方传入线程 ID 将无法通过编译。它们可按 `&str` 读取，在 JSON 中则是普通字符串；可使用 `RunId::from(text)` 将外部文本转换为对应的 ID。
- `Runtime::events(run_id, after, limit)` 分页读取持久化事件日志；`subscribe` 与 `watch_run` 会通知你新的提交。从游标重连绝不会重新执行任何内容。
- 运行状态分为 `waiting`、`running`、`suspended`（等待审批或输入）、`outcome_unknown` 或终态（`success`、`failed`、`canceled`、`tripwire`）。`Runtime::cancel` 可停止运行；`shutdown` 会在退出前排空正在进行的工作。
- 调用 `Runtime::open` 时，中断的运行会从最近一次提交恢复。已启动但未保存结果的工具会变为 `outcome_unknown`；使用 `Runtime::resolve(run, call, Resolution::Completed { output } | Resolution::Failed { error })` 结算它们。
- 定义版本不可变。数据库会记录所有见过的工具、Agent 和工作流版本，因此修改提示词、模型或 Schema 时请使用新版本；否则 `Runtime::open` 会返回指明该定义的冲突。在旧版本尚有未完成的运行时请保留其注册，并通过 `Registry::set_current_definition` 指定新运行所使用的版本。

### 工具与审批

```rust,ignore
// Typed input and output (JSON Schema from `schemars`); `true` means every call needs approval.
registry.register_tool::<Invoice, Receipt, _>("send_invoice", "1", true, |ctx, invoice| send(invoice))?;
registry.register_async_tool::<Query, Rows, _, _>("query", "1", false, |ctx, q| async move { run(q).await })?;
registry.set_tool_read_only("query", "1", true)?; // read-only tools may run concurrently in one turn

runtime.approve_tool_call(&run.id, &call_id).await?;
runtime.decline_tool_call(&run.id, &call_id, Some("use the staging account".into())).await?;
```

- 若参数不符合工具的 Schema，会将原因退回给模型以便重新调用；工具不会执行，也不会请求人工审批。
- 若调用了 Agent 没有的工具，同样会退回给模型；该次回复中的所有调用都不会执行。若模型持续出错，运行将在达到步数上限时结束。
- 待审批项列在 `Run::pending_approvals` 中，也可通过 `Runtime::list_approvals` 获取。已批准的调用会使用所存储的参数和精确的工具版本执行一次。
- 当工具失败但清楚当前状态时，返回 `Error::tool_failure("没有这个订单")`：模型会读取该消息并继续执行；若返回其他任何错误，运行时无法判断工具此前做了什么，该调用会变为 `outcome_unknown`，运行随之停下并等待 `Runtime::resolve`。
- 对不改动任何内容的工具，可用 `Registry::set_tool_read_only` 标记为只读。它返回的任何错误都会交给模型，因此消息中不要包含密钥；运行在读取途中被停止时，也不会留下需要核对的调用。若工具发生 panic，或进程在工具运行时退出，该调用仍会保持 `outcome_unknown`。
- 工具可以通过 `ToolSuspension` / `SuspendPayload` 暂停自身并等待外部输入。
- `Runtime::invoke_tool` 无需 Agent 即可通过同一账本运行单个工具。
- `ruza_tools::register` 或 `register_with` 可将编程 Agent 的文件、编辑、shell 和网页工具（连同沙箱与审批策略）添加到你自己的 Agent 中；`ruza_tools::skills`（`discover`、`instructions`、`register`）则为其提供技能支持。

### Agent

`AgentDefinition::new(id, version, model)` 支持以下配置方法：

| 构建器方法 | 用途 |
|---|---|
| `with_instructions`、`with_tools`、`with_limits` / `with_max_steps` | 提示词、授予的工具以及步数、超时与 token 限制 |
| `with_model_settings` | 温度、输出 token 数、超时时间、重试 |
| `with_structured_output` | 按 JSON Schema 校验最终答案，支持有界重试 |
| `with_max_concurrent_tools` | 单个回合内同时运行的只读工具数上限 |
| `with_input_processors`、`with_output_processors`、`with_tool_result_processors`、`with_llm_response_processors` | 在各阶段改写或拦截内容 |
| `with_max_processor_retries` | 带审查反馈重试当前回合（[`agent_review`](crates/ruza/examples/agent_review.rs)） |
| `with_context_budget` | 将每次模型请求控制在 token 预算内（[上下文管理](#上下文管理)） |
| `with_response_cache` | 在设定时间内复用曾促成成功运行的相同请求回复：不消耗 token，但工具与审查仍照常运行。按线程资源（通常是某个用户）相互隔离，除非使用 `ResponseCache::shared` |
| `with_fallback_models` | 当调用在发布任何输出前失败时，按顺序尝试的模型列表 |
| `with_tool_search` | 仅向模型暴露常驻工具与 `search_tools`；搜索返回的工具从下一步起即可调用 |
| `with_delegates` | 允许 Agent 将任务委派给子 Agent（`Registry::local_delegate_binding`，或通过 iroh 委派给远程节点）；`with_delegate_description` 用于向模型说明每个子 Agent 的用途 |

- `AgentModel::router("provider/model")` 使用与 CLI 相同的提供方；`AgentModel::Scripted` 在测试中重放固定回合。
- 预算：`Runtime::start_with_budget`（或 `POST /v1/runs` 上的 `budget`）为当前运行及其委派的所有内容限制模型调用次数、工具调用次数、token 数、子运行数以及估算费用。费用上限 `max_cost_micro_usd` 的单位为百万分之一美元（`500000` 即 0.50 美元），并在每次模型调用前检查，因此刚好超出上限的那次调用仍会完成。一旦有调用没有已知价格，就不再发起新的模型调用。
- `Registry::register_agent_selector` 根据私有请求上下文为每次请求选择模型和工具子集；该选择在运行准入时冻结。
- 处理器通过 `Registry::processors_mut()` / `register_processor` 注册，包括处理提供方故障的 `ApiError` 处理器和用于流式文本的 `register_output_stream`。
- `Registry::register_input_moderation(id, version, InputModeration::new(model_ref, policy))` 可在 Agent 自身的模型读取每次运行的输入前，先让指定模型依据你的策略进行检查；通过 `with_input_processors` 挂载。被拒绝的运行会以 `tripwire` 状态结束；若未得出判定结果，运行则会失败。该检查消耗的 token 会计入本次运行的用量与预算。`register_input_review` 则可使用你自己的异步检查（例如内容审核服务）执行同样的检查。被拒绝或未能得出判定结果的输入仍会在线程中保持可见，但不会进入后续运行的历史、摘要和召回中。自动召回会在输入处理器和审查运行之前进行检索，因此其嵌入模型收到的是发送时的原始输入。
- 内置处理器（`Registry::register_builtin_processors`）：`ruza.unicode_normalize` 会将文本折叠为 NFKC 规范形式，并剥离可能隐藏指令的零宽字符和双向控制字符；`ruza.redact` 会替换或拦截电子邮箱、电话号码、通过 Luhn 校验的银行卡号、IPv4 地址、常见 API Key、私钥以及自定义模式。在 `with_tool_result_processors` 中请使用对应的 `.tool_result` 变体。
- 仅当失败的调用尚未发布任何内容时才会切换回退模型，因此已经开始流式输出的回复绝不会被替换或重复。
- 当出现限流、过载或连接断开，且失败的调用尚未发布任何内容时，系统会使用同一请求进行重试：默认重试两次，可通过 `ModelSettings::with_max_retries` 设置（设为 `0` 则关闭）。等待时间遵循提供方的 `Retry-After` 或采用指数退避；若等待时间超过一分钟或会超出单步超时，则直接使该次调用失败。配置回退模型时，仅对最后一个模型进行重试。
- 错误处理：请匹配强类型错误变体（如 `Error::ContextBudgetExceeded`、`Error::ThreadBusy` 和 `Error::ShuttingDown`）或 `Error::code()`；错误消息面向人类阅读。`ruza::schemars` 重新导出了 SDK 使用的 schema derive 宏。

### 上下文管理

- **Token 计数。** `ruza::count_tokens` 使用 `o200k_base` 编码作为与提供方无关的估算基准。在同一次运行中，估算值会根据提供方为上一次请求实际报告的输入 token 数进行缩放校准。
- **单次请求预算。** 可在 `AgentDefinition::with_context_budget` 或 `AgentConfig` 的 `context_budget` 字段上配置 `ContextBudget::new(max_input_tokens)`（默认阈值：达到 80% 时触发，裁剪至 50%）。系统会优先省略较早的工具输出；若仍超出预算，则会略去最早的对话回合及成组的工具交互，并在指令中予以说明。裁剪后的请求会随模型尝试一并写入检查点，因此恢复时会原样发送之前发出的内容；同时省略边界绝不会回退，从而保持请求前缀稳定以利于提示词缓存。当 Agent 配置了工具或线程中存在较早的消息时，发往 `anthropic/…` 模型的请求会将该前缀标记为可缓存。每个 `step-start` 事件都会携带一个 `context` 对象，记录当前估算值及被裁剪的内容。
- **历史中的图片。** 无论数据体积多大，较早的图片在历史窗口中一律按 6 400 个字符计算，且单个窗口最多承载 4 MiB 的图片数据。摘要、标题和召回都会将其读作 `[image]`。
- **对话压缩。** `Registry::set_conversation_compaction(ConversationCompactionConfig::new(model_ref))` 会在未摘要历史达到 `compact_at_tokens`（默认 48 000）时，使用已注册的模型源为线程中较早的部分生成摘要，并逐字保留最近的消息。摘要是带有 `summary` 角色的线程消息；每份新摘要都会折叠并入前一份摘要，后续运行会收到最新摘要及其之后的消息，从而确保每条消息都精确送达模型一次。压缩任务在后台运行，支持跨重启恢复，若有另一份摘要先行落地则会丢弃当前任务。`Runtime::compact_thread`（或 `POST /v1/threads/{id}/compact`）支持按需触发摘要。
- **运行内摘要。** 启用 `.with_summarize_runs(true)` 后，当一次长运行接近其 `ContextBudget` 时，同一个模型还会为其中最早的工具调用（包含输出）生成摘要。该过程在后台执行，一旦预算需要腾出空间，生成的摘要就会替换这些调用；在摘要就绪前，系统会按上述方式省略较早的输出。摘要所消耗的 token 和费用计入本次运行的用量与预算。

### 工作流

```rust,ignore
use ruza::{RetryPolicy, Workflow, WorkflowNode as N};

registry.register_workflow(Workflow::new("triage", "1", N::sequence("root", vec![
    N::tool("fetch", "fetch_ticket").with_retry(RetryPolicy::new(3, 500)),
    N::branch("urgent", N::tool("check", "is_urgent"), N::agent("escalate", "oncall", None), None),
    N::for_each("notify", N::tool("send", "notify_owner"), 4),
    N::wait_input::<String>("confirm", "Close the ticket?"),
])))?;
```

节点类型：`tool`、`agent`、`delegate`、`sub_workflow`、`sequence`、`parallel(max_concurrency)`、`branch`、`while_loop` / `dountil` / `dowhile`（有界迭代）、`for_each(max_concurrency)`、`map`（JSON pointer 与字段投影；`MapField::Reference` 读取工作流输入、前置节点的输出或请求上下文，`MapField::Template` 则填充 `{{step:fetch:/id}}` 风格的占位符）、`sleep` / `sleep_until`（持久化定时器）、`wait_input` / `wait_signal`（暂停等待外部输入；通过 `Runtime::resume` 或信号恢复）。工具节点支持通过 `RetryPolicy` 重试（含退避与单次尝试超时）。`TypedStep` / `TypedChain` 从强类型 Rust 步骤构建工作流，`WorkflowState` 则保存带比较并交换（CAS）更新的强类型状态。限制：并发数上限 1024，循环迭代上限 100000 次，重试上限 1000 次。

### 记忆

[`memory`](crates/ruza/examples/memory.rs) 展示了各个组成部分：

- **工作记忆**：按线程或资源（例如某个用户）存储的文本，通过 `Runtime::get_working_memory` / `update_working_memory` 使用比较并交换修订号进行更新，或者由模型通过 `Registry::register_working_memory_tool`（工具 `ruza_memory_update`）更新。
- **观测笔记**：`Registry::set_observation_memory` 从每次成功的 Agent 运行中保存简短笔记，并提供给同一线程的后续运行。`set_semantic_observation_memory` 则改由模型来撰写这些笔记；设置 `scope: ObservationScope::Resource` 后，笔记会跟随资源（例如某个用户）跨越其所有线程。宿主可使用 `add_observation`、`list_observations` 和 `prune_observations` 管理笔记。
- **标题**：`Registry::set_thread_titles(ThreadTitleConfig::new(model_ref))` 会在线程完成首个成功回合后为其生成标题。仅占位标题会被替换；人工设置的标题会保留。
- **分叉线程**：`Runtime::fork_thread` 会创建线程副本，或仅复制截至某次运行为止的记录，使两边能各自向不同方向继续发展。原线程保持不变。
- **迁移线程**：`Runtime::export_thread` 会将线程连同其消息、笔记及已结束的运行导出为单个 JSON 文档；`import_thread` 则将其写入另一个工作区，供后续运行继续读取同一段对话（[示例](#将会话迁往服务端并迁回)）。
- **删除**：`Runtime::delete_thread` 会永久删除一个线程，包括其中的消息、笔记、文档、运行以及这些运行启动的工作。`delete_resource` 则会删除某个资源（例如单个用户）的全部相关数据。只要仍有运行尚未结束，这两个操作都会失败，且不会删除任何内容。数据库文件中释放出的空间会被覆写；升级时在旁留下的备份文件需由你自行删除。
- **召回**：`register_message_recall` 和 `register_semantic_recall` 按相似度检索早期的消息或文档，并在运行准入时冻结命中结果。消息召回会比对每条消息的前 16 KiB。放不下的命中结果会被略去：命中文本长度受策略 `max_chars` 限制，且单次运行中记忆与检索文本合计最多占用 16 KiB。

### 检索

文档归属于线程或资源作用域。`ingest_document` / `ingest_text` 对分块生成向量嵌入以供向量搜索；`ingest_keyword_document` / `ingest_keyword_text` 将其索引以供 SQLite FTS5 关键词搜索。分块支持字符、递归、Markdown、代码、句子和 token（`ChunkStrategy::Token`，按 `o200k_base` token 数计大小）策略，且 JSON 内容会自动处理。使用 `search`（向量）、`search_keywords`、`search_hybrid`（两者融合）或 `search_hybrid_reranked` 进行搜索，均支持元数据过滤（`*_filtered`）。参见 [`document_retrieval`](crates/ruza/examples/document_retrieval.rs) 和 [`retrieval`](crates/ruza/examples/retrieval.rs)。

### 定时调度、任务与线程收件箱

[`schedules_and_inbox`](crates/ruza/examples/schedules_and_inbox.rs) 展示了两者：

- `Runtime::create_schedule(ScheduleSpec::new(id, target, input, trigger))`，支持 `ScheduleTrigger::Once`、`Interval` 或 `Cron`（支持五段式或 `@daily` 等别名，支持 `L`、`#` 和 `W`；可按 `offset_minutes` 或遵循夏令时变化的 IANA `timezone` 求值）。每个到期的触发点都会精确对应一个任务和一次运行，即使跨重启也不例外。`OverlapPolicy` 决定前一次运行仍处于活动状态时的处理方式，`MissedPolicy` 决定进程停机期间错过的触发点如何处理。可使用对应方法暂停、恢复、列出触发记录或删除。
- `enqueue_task(TaskSpec::new(request_id, target, input, due_at))` 在指定时间启动一次运行；任务支持列出、取消和重试。
- `enqueue_thread_message` 为忙碌的线程将请求排入队列；一旦线程空闲，排队的请求会按顺序启动。Webhook 使用相同的收件箱。

### 聊天平台中的会话

通道（channel）将 Agent 连接到聊天应用或其他供人发送消息的平台。你只需为对应平台实现 `ChannelAdapter::send`，并将收到的消息交给运行时；运行时会为每个会话维护一个独立的线程，并在重启后依然记住已接收和已发送的内容：

```rust
let target = Target::new(TargetKind::Agent, "helper");
let config = ChannelConfig::new("team-chat", target).with_approvers(["U024BE7LH"]);
registry.register_channel(config, Arc::new(TeamChat::new()))?;

// 每收到一条消息时调用，例如在平台的 Webhook 处理函数中：
runtime
    .receive_channel_message(ChannelMessage::new("team-chat", chat_id, message_id, sender_id, text))
    .await?;
```

- 即使平台将同一条消息投递两次，也只会启动一次运行。同一会话中的消息按顺序执行；若要重新开始，请归档其线程。
- 回复内容会与运行结束状态一并存储，并发送回消息所在的原会话，模型无法将其发往其他会话。后台任务的结果也遵循同样的路径。
- 确认未送达的消息会重新发送。如果因进程中止或平台未响应而无法判断送达状态，该次投递会标记为 `Unknown` 并等待 `resolve_channel_delivery` 处理，而不会重复发送。如果平台会自动忽略重复的 ID，可通过 `dedupe_window` 说明这一点，运行时便会自行重试。
- 当通道配置了审批人时，工具审批请求会发送到该会话中，且 `decide_channel_approval` 仅接受来自该会话内这些审批人的答复。委派的子 Agent 所等待的审批暂不会发送。

启用 `feishu` 特性后，即可使用飞书与 Lark 适配器 `ruza::channels::feishu::Feishu`。它通过平台的长连接接收消息，因此机器人无需公网地址：

```rust
let feishu = Feishu::new(FeishuConfig::new(app_id, app_secret).with_allowed_senders(["ou_7d8a6e"]))?;
registry.register_channel(ChannelConfig::new("feishu", target), Arc::new(feishu.clone()))?;
let runtime = Runtime::open("bot.sqlite", registry).await?;
feishu.listen(&runtime, "feishu").await?;
```

[`ruza serve --feishu`](#飞书机器人) 无需编写代码即可实现相同效果。如需接入其他平台，完整示例请参阅[模块文档](https://docs.rs/ruza/latest/ruza/channels/)。

### 评估

[`evaluation`](crates/ruza/examples/evaluation.rs) 通过工作流运行数据集并对其评分：

- `save_dataset_version` 存储不可变的数据集版本；`start_experiment` 将每个用例作为持久化运行执行（按 `request_id` 幂等）；`compare_experiments` 逐用例对比两次实验。
- 内置评分器：`Exact`、`Contains`、`Schema`、`Regex`、`PatternMatch`、`Similarity`、`JsonMatch`、`ToolTrajectory` 和 `Budget`。可通过 `register_custom_scorer` 或 `register_async_scorer` 编写自定义评分器，使用 `register_scorer_pipeline` 构建多阶段评分器，或使用 Agent 作为裁判（`ScorerKind::Judge`）。评分器可以返回 `NotScorable` 而非数值。
- `score_run_async` 在后台为已完成的运行评分。`Registry::set_live_scoring` 对已完成的生产运行进行确定性采样，并在其完成时评分；`LiveScoringConfig::with_eligibility` 可将其范围限定为特定目标、某种目标类型，或请求上下文携带指定值的运行。

### 后台工作流与远程 Agent

将精确的本地工作流注册为启动工具，然后通过 `with_tools` 将该工具授予父级 Agent。例如在 `ruza serve` 中，这会让工具列表中显式包含 `launch_echo@1` 的已发布 Agent 能够调用内置的 echo 工作流：

```sh
ruza serve --database bot.db --background-workflow launch_echo=mcp-echo@1
```

SDK 宿主可以使用 `Registry::register_background_workflow(tool_id, tool_version, workflow_ref)` 注册相同的绑定。模型使用 `{"input":{"text":"hello"}}` 调用 `launch_echo` 并获得一个 `task_id`。当工作流在独立线程上运行时，父级即可结束当前回合。

当工作流达到已知终态时，运行时会将其结果排入原始线程的队列中。队列中较早的消息保留原有位置。一旦线程空闲，同一 Agent 的新一次运行就会接收该结果并继续工作。启动调用会消耗父级的工具预算。当配置了共享预算时，工作流运行和接续运行各消耗一个子运行配额。结果未知的工具会等待对账。

使用 `GET /v1/background-tasks/{id}` 查看子运行、收件箱和接续运行的 ID 与状态，或使用 `GET /v1/runs/{id}/background-tasks` 列出父级的任务。当结果超出内联限制时，使用子运行 ID 获取完整输出。重新连接时，使用接续运行自身的运行 ID 和游标恢复其事件流。

要在另一台机器的后台运行 Agent，请使用 `--features iroh` 构建 CLI。在运行 `ruza serve --iroh` 的远程节点上，使用 `--agent-export worker@1 --agent-allow PARENT_PUBLIC_KEY` 导出该精确 Agent。当其在线时，使用父级现有的密钥将远程公钥、工作区标识、Agent 版本、定义哈希与步数上限保存到父级配置中。

```sh
ruza agent-binding --endpoint "$WORKER_PUBLIC_KEY" --key ./parent.key \
  --agent worker@1 --tool launch_worker@1 > background-agents.json
ruza serve --database parent.db --iroh --iroh-key ./parent.key \
  --iroh-allow "$HTTP_CLIENT_PUBLIC_KEY" --token-env RUZA_TOKEN \
  --background-agents background-agents.json
```

HTTP 允许名单决定哪些对等节点可以连接到父级 HTTP 服务。远程 Agent 的授权则在 worker 节点上单独配置。SDK 宿主可以使用带有冻结远程 `DelegateBinding` 的 `Registry::register_background_agent(tool_id, tool_version, binding)`。将 `launch_worker@1` 授予父级 Agent。其工具参数为 `{"input":"task text"}`，最多支持 16 KiB UTF-8 文本。即使 worker 离线，父级也可以根据已保存的配置启动。跨重启请保留各节点的数据库和身份密钥，以便待处理调用能够找到其原始远程运行。

在后台任务响应中，`task.run_id` 标识负责追踪该调用的本地工作流。`remote_child.invocation_id` 标识本次委派，`remote_child.run_id` 来自远程接收回执。`continuation_run_id` 标识原始父级线程上的新运行。查看 `remote_child.status` 获取 worker 的执行结果。不可达的对等节点会保持待处理状态。不确定的副作用或丢失的历史记录需要对账。本地共享预算覆盖追踪工作流与接续运行。远程节点各自强制执行其自身的执行限制。

### 启动服务并连接客户端

[`embedded_server`](crates/ruza-server/examples/embedded_server.rs) 展示了完整闭环：位于 `/v1` 后的注册表、启动运行的客户端、通过 WebSocket 跟踪事件，以及批准一次工具调用。

```rust,ignore
let runtime = Arc::new(Runtime::open("app.db", registry).await?);
let listener = tokio::net::TcpListener::bind("127.0.0.1:4111").await?;
let config = ServerConfig { token: Some(token), ..ServerConfig::default() };
ruza_server::serve(listener, runtime, config).await?;     // or serve_with_shutdown

let client = ruza_client::ApiClient::new(ConnectionConfig { base_url, token })?;
let run = client.start(StartRequest { /* request_id, thread_id, target, input, … */ }).await?;
let mut events = client.socket(&run.id, 0).await?;           // resume later from events.cursor()
```

`ServerConfig` 还可以接收[用户配置](#多用户)、Webhook、浏览器源、静态资源、用于检索的向量嵌入器、MCP 导出以及 OTLP 端点。`ruza-tui` 同样是一个库：`ruza` 界面可针对任何 `/v1` 服务端运行。

### 可观测性

`Runtime::trace`（以及 `GET /v1/runs/{id}/trace`）返回一次运行的 span：模型调用、工具和嵌套运行。启用 `otel` 特性后，`ServerConfig::otlp_endpoint`（或 `serve --otlp-endpoint`）会通过 OTLP/HTTP 将它们导出到 OpenTelemetry 收集器。

`Runtime::get_run_usage`（以及 `GET /v1/runs/{id}/usage`）返回一次运行的资源用量，分别按总计、按模型和按运行统计：模型调用次数、输入 token（含缓存部分）、输出 token 以及美元费用。它直接读取已存储的事件，因此在运行过程中、重启之后以及未设置预算时都能正常工作。

- 同一台机器上的委派运行和后台运行均会统计在内；委派到其他机器的运行则仅在 `remote_children` 中计入数量。
- 费用在提供方上报时直接采用其数值，否则按公开目录价估算（即便使用了自定义 base URL 亦然）。该费用并非实际账单。
- 缺失数据会单独计数，不会当作零处理：`unreported_calls` 表示缺少 token 计数的调用，`unpriced_calls` 表示没有已知价格或仅有部分价格的调用。若所有调用均无已知价格，则 `cost_usd` 为 null。

```rust
let usage = runtime.get_run_usage(&run.id).await?;
println!("{} input tokens, cost {:?}", usage.total.input_tokens, usage.total.cost_usd);
```

### SDK Cargo 特性

| Crate | 特性 | 启用内容 |
|---|---|---|
| `ruza` | `mcp` | MCP 客户端与服务端（`ruza::mcp`） |
| `ruza` | `feishu` | 将飞书与 Lark 接入为消息通道（`ruza::channels::feishu`） |
| `ruza` | `iroh` | 点对点传输与跨进程委派（`ruza::network`） |
| `ruza` | `otel` | OpenTelemetry OTLP 链路追踪导出 |
| `ruza` | `code-mode` | 基于 QuickJS 的 JavaScript 代码模式 |
| `ruza` | `wasm`、`code-mode-wasm` | WebAssembly 插件工具；基于 WebAssembly 组件的代码模式 |
| `ruza` | `test-hooks` | 用于测试的确定性崩溃窗口注入；切勿在生产环境启用 |
| `ruza-server` | `mcp`、`otel`（默认）、`iroh` | 服务端中的同类能力 |

`ruza` 没有默认启用的特性。

## HTTP API (`/v1`)

`ruza-server`（以及 `ruza serve`）通过 HTTP 和 WebSocket 暴露运行时；`ruza-client` 是覆盖所有接口的强类型客户端。

- **鉴权。** 当服务端配置了令牌时（非回环地址始终要求），发送 `Authorization: Bearer <token>`。浏览器无法在 WebSocket 上设置请求头：向 `POST /v1/ws-tickets` 发送 `{"run_id": …}` 会返回一个有效期 30 秒的单次票据；连接时使用 `?ticket=…`。[用户](#多用户)各自拥有独立的令牌，且只能看到自己的线程。
- **错误**格式为 `{"error":{"code":…,"message":…}}`。用不同的请求复用同一 `request_id` 会返回 409，未通过 schema 校验的输入返回 422。在忙碌线程上发起第二次运行会返回 409 `thread_busy`，历史记录无法满足上下文预算会返回 422 `context_budget_exceeded`，正在停止的运行时会返回 503 `shutting_down`。
- **事件。** `GET /v1/runs/{id}/events?after=SEQ&limit=N` 分页读取持久化日志；`GET /v1/runs/{id}/events/ws?after=SEQ` 流式传输该日志。重连时携带你最后见到的 `seq`。`/v1/runs/{id}/progress/ws` 传输实时工具输出，尽最大努力投递且不重放。

| 模块 | 端点 |
|---|---|
| 目录 | `GET /v1/catalog`、`GET /v1/definitions/{kind}/{id}/versions[/{version}]` |
| 线程 | `GET,POST /v1/threads`、`GET,PUT,DELETE /v1/threads/{id}`、`GET /v1/threads/{id}/messages`、`POST /v1/threads/{id}/compact`、`POST /v1/threads/{id}/fork`、`GET /v1/threads/{id}/export`、`POST /v1/threads/import`、`DELETE /v1/resources/{id}`（删除某个用户或其他资源的全部数据） |
| 线程收件箱 | `GET,POST /v1/threads/{id}/inbox`、`POST /v1/threads/{id}/inbox/{inbox_id}/cancel` |
| 运行 | `GET,POST /v1/runs`（请求体：`request_id`、`thread_id`、`target`、`input`，可选 `budget`、`request_context`）、`GET /v1/runs/{id}`、`GET /v1/runs/suspended`、`POST /v1/runs/{id}/cancel`、`GET /v1/runs/{id}/nodes` |
| 审批 | `GET /v1/runs/{id}/approvals`、`POST /v1/runs/{id}/tool-calls/{call_id}/approve`、`POST /v1/runs/{id}/tool-calls/{call_id}/decline`（`{"reason": …}`） |
| 恢复 | `POST /v1/runs/{id}/calls/{call_id}/resolve`（`{"resolution":"completed","output":…}` 或 `{"resolution":"failed","error":{…}}`） |
| 等待与信号 | `GET /v1/runs/{id}/waits`、`POST /v1/runs/{id}/resume`、`GET,POST /v1/runs/{id}/ruza-signals` |
| 委派子运行 | `GET /v1/runs/{id}/children[/{child_id}]`、`POST …/children/{child_id}/cancel`、`…/approvals/{approval_id}`、`…/resolve` |
| 代码模式 | `GET /v1/runs/{id}/code-mode-calls` |
| 后台任务 | `GET /v1/background-tasks/{id}`、`GET /v1/runs/{id}/background-tasks` |
| 任务与定时调度 | `GET,POST /v1/tasks`、`GET /v1/tasks/{id}`、`POST /v1/tasks/{id}/cancel`、`…/retry`；`GET,POST /v1/schedules`、`GET,DELETE /v1/schedules/{id}`、`POST …/pause`、`…/resume` |
| 记忆 | `GET,PUT /v1/{threads,resources}/{id}/working-memory`、`GET,POST /v1/{threads,resources}/{id}/observations`、`POST …/observations/prune` |
| 文档与搜索 | `GET,POST /v1/{threads,resources}/{id}/documents`、`DELETE …/documents/{source_id}`、`POST /v1/{threads,resources}/{id}/retrieval/search` |
| 评估 | `GET /v1/datasets`、`POST /v1/datasets/{id}/versions`、`GET /v1/datasets/{id}/versions/{version}`、`GET,POST /v1/experiments`、`GET /v1/experiments/{id}`、`POST …/cancel`、`…/resume`、`GET /v1/experiments/compare` |
| 评分 | `GET,POST /v1/runs/{id}/scores`、`POST /v1/runs/{id}/scores/exact` |
| 链路追踪与用量 | `GET /v1/runs/{id}/trace`、`POST /v1/runs/{id}/trace/export`、`GET /v1/runs/{id}/usage` |
| Agent 配置 | `GET,PUT /v1/config/agents/{id}/draft`、`POST …/publish`、`POST …/preview` |
| 模型提供方 | `GET /v1/providers`、`PUT /v1/providers/{id}`、`GET /v1/model-sources` |
| Webhook | `POST /v1/hooks/{name}`（按绑定独立令牌） |
| MCP | 配置 MCP 导出后挂载于 `/mcp` |
| A2A | 配置 [A2A](#通过-a2a-接入其他框架的-agent) 后提供 `POST /a2a/{agent}` 与 `GET /a2a/{agent}/.well-known/agent-card.json`（按客户端独立令牌；Agent Card 公开访问） |

## 运行服务端：`ruza serve`

`ruza serve` 在单个 SQLite 数据库上托管 `/v1` HTTP 和 WebSocket API。可用于在客户端断开后保持会话继续运行、共享 Agent，或在不编写代码的情况下试用 API。它提供的内容包括：

- **编程 Agent**：传入 `--model` 时启用（作用于 `--cd DIR`）。
- **用于探索 API 的示例定义**：工作流 `demo`（一次审批）、`mcp-echo`（回显 `{"text": …}`）和 `wait-demo`（等待输入），以及脚本化的 `demo-agent`。
- **按提供方划分的示例助手**：通过 `--openai-model`、`--anthropic-model`、`--ollama-model` 及其他 `--<provider>-model` 参数启用。

你自己的工具、Agent 和工作流则运行在嵌入了 `ruza-server` 的自有二进制程序中；参见[启动服务并连接客户端](#启动服务并连接客户端)。

```sh
export RUZA_TOKEN=$(openssl rand -hex 32)
ruza serve --bind 0.0.0.0:4111 --token-env RUZA_TOKEN \
  --database ./ruza.db --model openai/gpt-5 --cd /srv/project

ruza --server https://agents.example.com    # any ruza client; reads RUZA_TOKEN
```

| 参数 | 用途 |
|---|---|
| `--database`、`--bind`、`--token-env` | 存储路径（默认 `ruza.db`）、监听地址（默认 `127.0.0.1:4111`）和 Bearer 令牌环境变量；非回环地址必须配置令牌 |
| `--users FILE` | 拥有各自令牌与线程的用户（[见下文](#多用户)） |
| `--allowed-origin`、`--assets` | 允许一个浏览器源，并在 API 旁提供静态文件目录服务 |
| `--model`、`--base-url`、`--cd`、`--approval` | 在指定项目目录上提供编程 Agent 服务 |
| `--code-mode`、`--code-mode-wasm`、`--wasm-plugin-dir` | 代码模式与 WebAssembly 插件工具 |
| `--feishu FILE` | 飞书或 Lark 机器人（[见下文](#飞书机器人)） |
| `--webhooks FILE` | 外部事件端点（[见下文](#通过外部事件触发运行)） |
| `--background-workflow TOOL=WORKFLOW@VERSION`、`--background-agents FILE` | 启动后台工作的工具（[SDK 指南](#后台工作流与远程-agent)） |
| `--observation-memory`、`--observation-model`、`--reflection-model` | Agent 的对话笔记（[记忆](#记忆)） |
| `--mcp-workflow`、`--mcp-agent` | 在 `/mcp` 通过 MCP 暴露定义 |
| `--a2a FILE` | 允许其他框架的 Agent 通过 A2A 调用你的 Agent（[见下文](#通过-a2a-接入其他框架的-agent)） |
| `--openai-embedding-model` | 用于文档与检索端点的向量嵌入模型 |
| `--otlp-endpoint` | 将链路追踪导出到 OpenTelemetry 收集器 |
| `--iroh` 及 `--iroh-*`、`--agent-export`、`--agent-allow`、`--print-ticket` | [基于 iroh 的对等网络](#基于-iroh-的对等网络) |

### 多用户

`ruza serve --users users.json` 会在服务端令牌之外，为每位用户分配各自的令牌：

```json
[{"name":"ann","token_env":"ANN_TOKEN"},{"name":"bob","token_env":"BOB_TOKEN"}]
```

Ann 的线程、笔记和文档都归属于资源 `user:ann`。使用她的令牌，她可以发起并跟踪运行、审批其中的工具调用，以及删除自己的数据；而访问 Bob 的任何内容都会返回 404，就像那些内容根本不存在一样。API 中的其余接口仍需要服务端自身的令牌（即 `--token-env`，启用该配置时必填），该令牌依然可以访问所有线程。若在自建服务端中使用，请设置 `ServerConfig::users`。

所有用户共享服务端提供的 Agent 及其可触及的资源范围；因此，如果用户之间不能互相看到文件，切勿向他们提供对同一目录拥有文件或 Shell 工具权限的 Agent。目前不提供按用户划分的配额限制。

### 将会话迁往服务端并迁回

先在本地电脑上开始，再迁往运行时间更充裕或权限更高的服务端继续，最后把结果带回本地：

```sh
export RUZA_TOKEN=…    # 你在该服务端上的令牌
ruza sessions export thr_… | ruza --server https://agents.example.com sessions import -
ruza --server https://agents.example.com resume thr_…
ruza --server https://agents.example.com sessions export thr_… | ruza sessions import -
```

迁移后会保留原有的会话 ID，因此导入操作会在目标端已有副本的基础上继续追加。如果两边副本都各自往前推进过，导入会被拒绝且不做任何更改。只有已结束的工作才会随会话迁出：请先结束或取消正在进行的运行。工作区文件不会随之迁移，需要通过 Git 另行同步；用于检索的文档同理。导出文件包含工具调用的返回结果，请像保护会话本身一样妥善保管该文件。

### 飞书机器人

通过 `ruza serve --feishu bot.json`，用户可以在聊天中直接与 Agent 对话。服务端会主动连接到平台，因此无需公网地址：

```json
{
  "app_id": "cli_a1b2c3",
  "app_secret_env": "FEISHU_APP_SECRET",
  "agent": "ruza",
  "allowed_senders": ["ou_7d8a6e"],
  "approvers": ["ou_7d8a6e"]
}
```

1. 在[开发者后台](https://open.feishu.cn/app)创建一个企业自建应用，开启机器人能力，并配置权限：`im:message:send_as_bot`、`im:message.p2p_msg:readonly`；如需在群聊中使用，还需添加 `im:message.group_at_msg:readonly`。
2. 在环境变量 `FEISHU_APP_SECRET` 中填入应用的 App Secret 并启动服务端。`agent` 为服务端提供的 Agent ID，其中 `ruza` 指代通过 `--model` 启用的编程 Agent。
3. 在开发者后台中，将事件与回调的订阅方式均设为长连接，订阅 `im.message.receive_v1` 事件与 `card.action.trigger` 回调，然后发布应用版本。

用户通过各自的 Open ID（`ou_…`）进行标识，且该 ID 在不同应用中各不相同。如需查询自己的 ID，可先将 `allowed_senders` 留空并向机器人发送消息，日志中会记录被忽略的发送者 ID。设置为 `"*"` 表示允许所有能联系到该机器人的用户访问；此时编程 Agent 会向他们展示所在项目中的任意文件。需要审批的工具会在聊天中发起确认，且仅 `approvers` 中的成员可以作答。

在群聊中，机器人仅在被 @ 时回复。每个聊天和每个话题都对应一段独立的对话，发送 `/new` 可重新开始。机器人目前仅支持读取文本，暂不支持图片或文件。如需接入 Lark，请在配置中添加 `"base_url": "https://open.larksuite.com"`。

### 通过外部事件触发运行

使用 `POST /v1/threads` 创建一个线程，然后针对同一个数据库配置 `ruza serve --webhooks hooks.json`。每个绑定都指定一个现有线程和一个精确注册的目标。例如，内置的 `mcp-echo` 工作流接收包含 `text` 字段的对象。

```json
[{"name":"build","token_env":"BUILD_HOOK_TOKEN","thread_id":"YOUR_THREAD_ID","target":{"kind":"workflow","id":"mcp-echo","version":"1"}}]
```

将 `BUILD_HOOK_TOKEN` 设为与事件生产者共享的独立密钥。携带该绑定的令牌和稳定的事件 ID，通过回环地址或 HTTPS 发送请求：

```sh
curl --fail-with-body -X POST http://127.0.0.1:4111/v1/hooks/build \
  -H "Authorization: Bearer ${BUILD_HOOK_TOKEN}" -H 'Content-Type: application/json' \
  -d '{"event_id":"build-42","input":{"text":"Build 42 passed"}}'
```

HTTP 202 确认生成一条持久化收件箱条目。忙碌的线程会将其排队，直到可以运行为止。使用相同输入重试同一事件会返回原始条目；更改输入则返回 HTTP 409。已授权的 API 客户端可以通过线程收件箱和 `/v1/runs/{id}/events` 追踪该运行。任何外部结果投递都需单独配置。

### 通过 A2A 接入其他框架的 Agent

基于其他框架构建的 Agent 可以通过 [A2A](https://a2a-protocol.org) 1.0（JSON-RPC 与 SSE 流式传输）向你的 Agent 分派任务。在配置文件中声明要暴露的 Agent 与客户端列表，并通过 `--a2a a2a.json` 传入；嵌入式服务端则可设置 `ServerConfig::a2a`。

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

客户端可通过 `https://agents.example.com/a2a/support/.well-known/agent-card.json` 获取该 Agent 的 Agent Card；首个 Agent 的 Card 也会同时挂载于 `/.well-known/agent-card.json`。

- 一个 A2A 任务对应一次运行，一个上下文对应一个线程，因此任务在重启后依然保留，且可在 `/v1` 下查看。客户端的线程归属于 `a2a:partner` 资源。
- 每个客户端拥有独立令牌，该令牌无法访问 `/v1`，且只能看到自己的任务。
- 客户端无法批准工具调用。在你在 `/v1` 做出审批决定前，任务会报告 `TASK_STATE_AUTH_REQUIRED` 状态。当工具请求输入时，则由客户端作答。
- 暂不支持：推送通知、gRPC 与 HTTP+JSON 绑定、图片以外的文件，以及由客户端自行指定的上下文 ID。

### 基于 iroh 的对等网络

使用 `--features iroh` 构建 `ruza-cli`，即可通过基于对等节点认证的 QUIC 连接多台机器：每个节点都有一个密钥文件，其公钥就是它的端点 ID（`ruza iroh-id --key FILE`），且每项能力都需要显式的允许名单条目。

```sh
# Server: accept the HTTP API over iroh from one client key, and print a pairing ticket
ruza serve --iroh --token-env RUZA_TOKEN --iroh-allow "$CLIENT_ID" --print-ticket

# Client: forward a local port to it, then use it like any server
ruza remote --ticket "ruza-ticket-v1:…" --key ./client.key --bind 127.0.0.1:4111
ruza --server http://127.0.0.1:4111
```

- **跨机器 Agent。** `--agent-export worker@1 --agent-allow PEER_ID` 允许对等节点查看描述、提交任务、观测和取消该精确版本的 Agent。进度通过 `ruza/v1/agent-stream` 实时推送。`ruza agent-binding` 可固定一个远程 Agent 以供[后台使用](#后台工作流与远程-agent)。
- **工作区同步。** `--iroh-sync-dir DIR --iroh-sync-allow PEER_ID [--iroh-sync-write]` 允许对等节点通过 `ruza sync pull`（具备写权限时可用 `push`）拉取或推送经过 SHA-256 校验的文件包。
- **票据。** `--print-ticket` 会输出自包含的 `ruza-ticket-v1:…` 字符串，`remote`、`sync` 和 `agent-binding` 均可直接接收它来替代 `--endpoint`。

公网 NAT 穿透尚未经过验证（参见[项目状态](#项目状态)）。

## 示例应用：`ruza` 终端 Agent

`ruza` 是一个基于该运行时构建的终端编程 Agent，旨在以完整应用的形式展示其能力：审批、可恢复会话以及崩溃恢复均由运行时提供，而终端界面仅通过 `/v1` API 与运行时交互。

```sh
export OPENAI_API_KEY=...            # or ANTHROPIC_API_KEY, GEMINI_API_KEY, etc.
cd ~/code/your-project
ruza --model openai/gpt-5
```

想在不配置 API Key 的情况下立即体验？可以运行脚本化离线会话，或连接本地 Ollama 模型：

```sh
ruza --offline                                      # keyless demo session in a temp workspace
cargo run --locked -p ruza-tui --example offline    # run the offline demo straight from source
ruza --model ollama/qwen3-coder                     # local Ollama (no API key needed)
```

`ruza` 会在当前目录开启交互式会话。Agent 会用并发只读工具探索项目，提出文件修改和 shell 命令，并在执行前请求确认：

<img src=".github/assets/terminal-agent.png" alt="终端 Agent 等待审批一次文件修改并展示变更内容" width="839">

所有命令：

| 命令 | 用途 |
|---|---|
| `ruza [PROMPT]` | 在当前项目中开启交互式会话（可选传入首条提示词） |
| `ruza exec [PROMPT]` | 单次非交互式运行；回复输出到 stdout，活动输出到 stderr（[详情](#使用-exec-脚本化运行)） |
| `ruza resume [ID]` | 重新打开最近的会话，或指定的 `thr_…` 会话 |
| `ruza sessions [rename\|archive\|fork\|export\|import\|delete]` | 列出、重命名、归档、创建副本、[迁移](#将会话迁往服务端并迁回)或删除当前项目的会话（`--json` 用于脚本） |
| `ruza resolve [RUN] [CALL]` | 检查并对账崩溃后结果未知的调用 |
| `ruza doctor` | 检查配置、提供方密钥、操作系统沙箱、MCP 设置以及会话存储 |
| `ruza models` | 列出提供方或自定义 `--base-url` 端点公开的模型 |
| `ruza serve` | 启动 `/v1` HTTP 与 WebSocket API 服务（[详情](#运行服务端ruza-serve)） |
| `ruza mcp` | 通过 stdio 向 MCP 客户端提供工作流与非交互式 Agent |
| `ruza new PATH [--sdk-path DIR]` | 创建嵌入 SDK 与服务端的应用项目 |
| `ruza dev [--project DIR]` | 每当 `src/` 或 `Cargo.toml` 变化时重新构建并重启该项目 |
| `ruza remote`、`sync`、`iroh-id`、`agent-binding` | iroh 网络功能（[详情](#基于-iroh-的对等网络)）；需要 `iroh` 特性 |

运行 `ruza <command> --help` 查看全部参数。

### 模型与提供方

模型使用 `provider/model` 标识符：

| 提供方 | 示例 | 环境变量 |
|---|---|---|
| `openai` / `openai-chat` | `openai/gpt-5`、`openai-chat/gpt-4.1` | `OPENAI_API_KEY`（可选 `OPENAI_BASE_URL`） |
| `openai-compatible` | `openai-compatible/qwen3-coder` | `OPENAI_API_KEY` 或 `RUZA_API_KEY` + `base_url` |
| `anthropic` | `anthropic/claude-sonnet-4-5` | `ANTHROPIC_API_KEY`（可选 `ANTHROPIC_BASE_URL`） |
| `gemini` | `gemini/gemini-2.5-pro` | `GEMINI_API_KEY` |
| `deepseek` | `deepseek/deepseek-chat` | `DEEPSEEK_API_KEY` |
| `openrouter` | `openrouter/anthropic/claude-sonnet-4-5` | `OPENROUTER_API_KEY` |
| `ollama` | `ollama/qwen3-coder` | 本地默认免密（可选 `OLLAMA_API_BASE_URL`） |
| `groq`、`mistral`、`xai` | `groq/llama-3.3-70b-versatile`、`mistral/codestral-latest`、`xai/grok-3` | `GROQ_API_KEY`、`MISTRAL_API_KEY`、`XAI_API_KEY` |
| `minimax` / `minimax-cn` | `minimax/MiniMax-M2` | `MINIMAX_API_KEY` |

可通过 `--model` 传入、设置 `RUZA_MODEL`，或在 `~/.ruza/config.toml` 中设置 `model`。自定义网关与本地服务支持自动模型发现：

```sh
# List models exposed by a custom OpenAI-compatible, Anthropic, Gemini, or Ollama endpoint
ruza models --base-url "https://gateway.example.com/v1" --api-key "$MY_KEY"

# Start directly from a custom base URL without specifying --model; discovers models automatically
# and registers them for the interactive /model picker inside the TUI
RUZA_API_KEY="$MY_KEY" ruza --base-url "https://gateway.example.com/v1"
```

当提供方触发限流或过载时，Agent 会等待并重试同一请求，在本次请求失败前最多重试五次。若配置了 `fallback_models`，则会立即切换到下一个模型，仅在最后一个模型上等待重试。

如果项目根目录包含 `AGENTS.md`（或 `RUZA.md`），系统会自动将其中最多 32 KiB 的内容加载到 Agent 指令中，使仓库规范和构建命令在每次会话中生效。

技能（Skills）用于存放特定类型任务的指令。将每项技能放在一个目录中，并在其中包含以 front matter 开头的 `SKILL.md`：

```markdown
---
name: release-notes
description: Write release notes from merged changes in the house style.
---
Steps, conventions, and pointers to files next to this one.
```

技能来自项目中的 `.ruza/skills/` 以及 `~/.ruza/skills/`（名称冲突时以项目中的为准）。Agent 会看到每项技能的名称与描述，仅当任务需要时才会通过 `load_skill` 工具读取完整内容。新会话会在首次回复后由会话模型生成标题。

### 将提示词用作斜杠命令

常用的提示词可以保存在 Markdown 文件中。项目中的 `.ruza/commands/review.md`，或对所有项目生效的 `~/.ruza/commands/review.md`，都会生成 `/review` 命令，且同样可在 `ruza exec` 中使用：

```markdown
---
description: Review the staged changes
---
Review the staged changes. Look at $ARGUMENTS first, and run the tests before you answer.
```

`$ARGUMENTS` 代表命令后面的全部内容，`$1` 到 `$9` 则对应单个词（含空格的参数需加引号）。如果未使用占位符，参数会追加在末尾。`description` 为可选项。内置命令保留其原有名称；存在同名配置时，项目目录优先于主目录。

### 配置参考

命令行参数覆盖环境变量，环境变量覆盖 `~/.ruza/config.toml`。设置 `RUZA_HOME` 可重定位整个 `~/.ruza` 目录。API Key 来自环境变量（或单次调用时的 `--api-key`），绝不会写入磁盘、快照或日志。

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

| 配置键 | 默认值 | 含义 |
|---|---|---|
| `model` | — | 默认模型，格式为 `provider/model` |
| `models` | `[]` | 可通过 `/model` 切换的更多模型 |
| `base_url` | 提供方默认值 | 端点覆盖；`openai-compatible` 必填 |
| `discover_models` | `false` | 启动时查询 `base_url` 的模型列表并在 `/model` 中提供 |
| `temperature` | 提供方默认值 | 采样温度，`0.0..=2.0` |
| `approval` | `on-request` | `on-request`（别名 `ask`）、`auto-edit` 或 `full-auto`（别名 `never`） |
| `sandbox` | `workspace-write` | shell 命令的沙箱模式：`workspace-write` 或 `off` |
| `network` | `false` | 允许在沙箱化的 shell 命令中访问网络 |
| `pass_env` | `[]` | 允许 shell 命令读取的 API Key 变量；Ruza 自身使用的变量默认均会隐藏 |
| `web` | `true` | 提供 `web_fetch` 和 `web_search` 工具 |
| `subagents` | `true` | 提供只读的 `explorer` 和 `reviewer` 子代理 |
| `max_subagents` | `8` | 同时运行的子代理数，`1..=32`；超出后等待空闲槽位 |
| `max_steps` | `1000` | 每次提示词的模型调用次数上限，`1..=10000` |
| `max_output_tokens` | `8192` | 每次模型调用的输出 token 上限 |
| `context_tokens` | 按模型而定（未知时为 `128000`） | 模型上下文窗口大小；每次请求保持在该值减去 `max_output_tokens` 之内 |
| `compact_at_tokens` | `context_tokens` 的 25%（8192–120000） | 未摘要历史达到该 token 数时，为较早的消息生成摘要；`0` 表示关闭 |
| `fallback_models` | `[]` | 当模型在回复前失败时，按顺序尝试的 `provider/model` 列表 |
| `titles` | `true` | 在首次回复后使用会话模型为新会话生成标题（`ruza exec` 和 `ruza serve` 默认不开启） |
| `context_chars` | `400000` | 每次提示词附带的历史字符数 |
| `compact_at_chars` | `context_chars` 的 75% | 客户端侧压缩，仅用于无法自行生成摘要的服务端；`0` 表示禁用 |
| `[mcp_servers.<name>]` | — | MCP 工具服务端（[详情](#mcp-服务端)） |
| `[wasm_plugins.<name>]` | — | WebAssembly 插件工具（[详情](#webassembly-插件工具)） |

| 环境变量 | 用途 |
|---|---|
| `RUZA_MODEL`、`RUZA_BASE_URL`、`RUZA_API_KEY` | 等同于 `--model`、`--base-url`、`--api-key` |
| `RUZA_HOME` | 配置、插件、缓存以及按项目划分的会话存储所在目录（默认 `~/.ruza`） |
| `RUZA_SERVER`、`RUZA_TOKEN` | 连接到正在运行的服务端而非本地实例（`--server`、`--token`） |
| `BRAVE_API_KEY`、`TAVILY_API_KEY`、`SEARXNG_URL` | `web_search` 后端；未配置时回退到免密的 DuckDuckGo |
| 提供方密钥（`OPENAI_API_KEY` 等） | 参见[模型与提供方](#模型与提供方) |

### 会话与命令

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

每个项目目录在 `~/.ruza/projects/` 下都有一个独立的 SQLite 存储。即使在等待审批期间关闭终端甚至重启电脑，再运行 `ruza resume`，那条待审批的请求依然在原处。同一时间只能有一个 `ruza` 进程持有某个项目的存储；启动第二个进程会提示工作区锁正忙。

| 按键 | 操作 |
|---|---|
| `Enter` | 发送提示词（Agent 忙碌时输入的提示词会进入队列等待下一回合） |
| `Shift+Enter`、`Ctrl+J` 或行尾 `\` | 插入换行 |
| `↑` / `↓` | 浏览提示词历史或在选择浮层中上下移动 |
| `Alt+B` / `Alt+F`、`Ctrl+K` | 按词向前/向后跳转；删除到行尾 |
| `Tab` | 自动补全 `/` 斜杠命令 |
| `Esc` | 关闭浮层或中断当前运行 |
| `Ctrl+C` | 中断运行；清空输入框；在空输入框上连按两次退出 |
| `PgUp` / `PgDn` | 滚动对话记录 |

在输入框中输入 `/` 可使用交互式命令：

| 命令 | 操作 |
|---|---|
| `/new`、`/clear` | 开启新会话 |
| `/resume` | 打开会话选择器以恢复之前的会话 |
| `/model [id]` | 列出已配置的模型或切换当前模型 |
| `/image <path>` | 为下一条消息附带一张图片 |
| `/fork [n]` | 在会话的副本中继续；`/fork 1` 会略去你的上一条消息，并将其放回输入框以便编辑。文件保持原样 |
| `/rename <title>` | 重命名当前会话 |
| `/undo` | 回滚上一回合的文件修改并告知 Agent |
| `/diff` | 在对话记录中显示当前工作区的 `git diff` 输出 |
| `/export [path]` | 将对话记录导出为 Markdown 文件 |
| `/compact` | 立即为较早的消息生成摘要；当前会话将携带该摘要原地继续 |
| `/resolve` | 对账 `outcome_unknown` 工具调用（`f` 失败，`c` 已完成） |
| `/approvals [reset]` | 列出或清除当前会话中“始终允许”的工具审批 |
| `/status`、`/help`、`/quit` | 显示会话与连接详情、按键绑定与命令，或退出 |

上下文按 token 分两级管理。在单次提示词内，当请求即将超过模型上下文窗口的 80% 时，最早的工具输出会被替换为简短提示（最新的结果保持完整，且工具调用与结果仍成对保留）；完整输出则继续保存在会话中。跨提示词时，一旦未摘要的历史达到 `compact_at_tokens`，会话模型就会在后台为较早的消息撰写摘要，后续提示词则携带该摘要与近期消息。较早的工具调用也会以简明摘要形式保留，因此后续诸如 `"now fix the failing assertion"` 之类的指令仍能追踪之前读过哪些文件、运行过哪些命令。

### 工具、子代理与审批

| 工具 | 用途 | `on-request`（默认） | `auto-edit` | `full-auto` |
|---|---|---|---|---|
| `read_file`、`list_dir`、`find_files`、`search` | 并发探索工作区；遵守 `.gitignore`，同时索引 `.github` 等点文件 | 直接运行 | 直接运行 | 直接运行 |
| `delegate_explorer`、`delegate_reviewer` | 用于代码库探索与 diff 审查的并发只读子代理 | 直接运行 | 直接运行 | 直接运行 |
| `write_file`、`edit_file`、`multi_edit` | 创建文件、替换文本，或执行带统一 diff 的原子多处编辑 | 询问 | 直接运行 | 直接运行 |
| `shell` | 在操作系统沙箱内的独立进程组中运行命令（默认超时 120 秒，实时输出） | 询问 | 询问 | 直接运行 |
| `web_fetch`、`web_search` | 带 SSRF 防护的网页读取与网页搜索（`BRAVE_API_KEY`、`TAVILY_API_KEY`、`SEARXNG_URL` 或 DuckDuckGo 回退） | 询问 | 询问 | 直接运行 |
| MCP 工具 | 来自已配置 MCP 服务端的工具（`<server>__<tool>`） | 询问（除非 `trust = true`） | 询问（除非 `trust = true`） | 直接运行 |

当系统提示需要审批时：
- `y` 批准本次调用。
- `a` 在本次会话剩余时间内始终批准该工具。
- `n` 拒绝本次调用。
- `r` 拒绝本次调用，并允许你输入指令告诉 Agent 改用其他做法。

如果 `ruza` 在工具开始执行外部副作用后、结果提交前断电或收到 `SIGKILL`，恢复逻辑会将该调用标记为 `outcome_unknown` 并暂停会话。你可以在 TUI 中查看参数并交互式对账（`f` 记录为失败或未生效，`c` 记录为已完成，或使用 `/resolve`），也可以通过命令行操作：

```sh
ruza resolve                                   # list unknown calls in this project's sessions
ruza resolve run_0193… --failed --message "never reached the API"
ruza resolve run_0193… nod_0193…:1:0 --output '{"status":"sent"}'   # it did happen; record the result
ruza resolve run_0193… --output '"sent"' --end  # record it, but end the run there
```

记录为已完成的调用会让该运行继续执行，并沿用启动时的 Agent，即相同的模型、审批与沙箱选项以及项目指令。如果其中任何一项有变化，`--end`（在 TUI 中为 `/resolve end`）会记录结果并就此结束该运行。`--failed` 同样会结束运行，除非该调用是由代码模式脚本发起的：此时脚本会收到失败信息。之后会话仍可接收新的提示词，且 Agent 会获知失败或被取消的运行此前已做了什么：其中的工具调用、每次调用如何结束，以及哪些从未运行。

每个工作区文件路径都会经过规范化处理，以阻断路径穿越和逃逸出项目根目录的符号链接，且每次编辑都会记录撤销检查点。`shell` 在操作系统沙箱（macOS 上为 Seatbelt，Linux 上为 Landlock）中执行：命令可以读取系统文件，但只能写入项目目录和临时目录，不能修改 `.git/hooks` 或 `.git/config`（包括 worktree 和子模块），且除非设置了 `--network` 或 `network = true`，否则没有网络访问权限。如果宿主机平台无法强制启用沙箱，命令会被拒绝执行，除非显式配置 `--sandbox off`。请仅在可随时销毁的环境中使用 `full-auto`。

命令输出会随会话一同保存并发送给模型提供方，因此命令不会继承 Ruza 用于模型和网页搜索的 API Key，也不会继承 `RUZA_TOKEN`。如果项目的测试需要其中某个变量，可以将其列出：`pass_env = ["OPENAI_API_KEY"]`。其他环境变量会原样传递。这可以防止意外泄露，但无法阻止在你当前账户下运行的恶意程序。

### MCP 服务端

Ruza 可以消费来自 MCP 服务端的工具，也可以向 MCP 客户端提供自己的工作流与 Agent。两者都需要默认开启的 `mcp` 特性。

要让编程 Agent 使用 MCP 服务端的工具，请将其添加到 `~/.ruza/config.toml`。其工具会以 `<server>__<tool>` 的形式出现，且除非该服务端设为信任，否则需要审批：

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

| 字段 | 含义 |
|---|---|
| `command`、`args` | 启动 stdio 服务端（与 `url` 二选一） |
| `url`、`headers` | 连接 Streamable HTTP 服务端；以 `$` 开头的请求头值从环境变量读取 |
| `tools` | 要暴露的工具；`["*"]`（默认）暴露该服务端列出的全部工具 |
| `trust` | 运行该服务端的工具时不询问（默认 `false`） |
| `timeout_secs` | 单次调用超时时间 |

仅支持 2026-07-28 版本 MCP（没有 `initialize` 握手）的服务端同样可以正常使用。这类 stdio 服务端会先拒绝握手，因此会被启动两次。

要在 MCP 客户端中使用 Ruza，可通过 stdio 或 HTTP 提供定义：

```sh
ruza mcp --database app.db --workflow mcp-echo    # stdio, for editors and desktop clients
ruza mcp --model openai/gpt-5 --mcp-agent ruza  # expose the coding agent (runs in full-auto)
ruza serve --mcp-workflow mcp-echo                # Streamable HTTP at /mcp, same auth as /v1
```

由于 MCP 客户端无法响应审批，只有非交互式 Agent 才能被导出。SDK 宿主可以直接使用 `ruza::mcp` 模块：`McpConnection::connect_with` / `connect_http_with` 接收 `McpClientOptions::with_elicitation(handler)`，用于在工具运行期间响应服务端向用户请求输入的操作（若未提供 handler，客户端则不提供 elicitation 能力）；此外，`subscribe_resource` 与 `resource_events` 会上报资源变更。

### JavaScript 代码模式

通过 `ruza --code-mode` 为本地编程 Agent 启用代码模式，或通过 `ruza exec --code-mode "Sum the amounts in the files named in manifest.txt"` 对单次请求启用。标准 CLI 内置 QuickJS，并为每个脚本创建全新的 JavaScript 上下文。在服务端上，可通过 `ruza serve --code-mode` 启用；已发布的 Agent 必须显式包含 `execute_js@1` 及其所需的工具。

在开启 `code-mode` 特性构建的 SDK 宿主中，调用 `registry.register_code_mode("execute_js", "1")?` 并将该包装工具加入 Agent 的 `with_tools` 列表。模型会发送一个带有 `code` 字符串的对象，其中包含异步函数体。例如，向同一个 Agent 授予只读的 `list_items`、`get_amount` 以及需要审批的 `save_report`：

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

每次调用都使用本次运行所授权的精确外部工具版本。无须保护的只读调用立即执行。需要审批的调用会暂停脚本，并显示工具名、版本、子调用 ID 及计算后的参数。在 CLI 或 TUI 中批准该子调用即可继续。拒绝会结束当前脚本，不会派发该待定调用。此前已批准的写入仍然保持已提交状态。无需审批即可写入的工具会被排除在脚本之外，即使当前启用了自动编辑策略也是如此。

HTTP 客户端可以读取运行上的 `pending_approvals`，并使用子调用 ID 向 `/v1/runs/{id}/tool-calls/{call_id}/approve` 或 `/decline` 发送 POST 请求。拒绝时发送空 JSON 对象或包含 `reason` 的 JSON 对象。重复提交相同的决定和理由会返回已记录的决定。随后的每次写入都会获得各自的 ID。

使用 `GET /v1/runs/{id}/code-mode-calls`（可选带上 `?outer_call_id=...`）或 `Runtime::list_code_mode_calls` 查看子调用 ID、序号、版本、输入、结果和状态。在审批边界处，运行时会释放虚拟机。随后通过匹配先前每次调用的序号、工具版本与参数，并提供已记录的模型可见结果，在全新的虚拟机中重构 JavaScript 状态。已完成的处理器及其预算只消费一次。已批准的处理器接收持久化后的参数。若出现不匹配则会停止执行。自动重构需要存在实际已记录的审批边界。如果已批准的写入已经开始但结果丢失，该运行会在 `unknown_calls` 中列出对应的**子调用 ID**。请先在目标系统中核实实际效果。例如，若工具返回一个字符串且你已核实写入成功：

```sh
ruza resolve RUN_ID
ruza resolve --code-mode RUN_ID CHILD_CALL_ID --output '"saved"'
```

提供该工具声明的 JSON 结果。对于托管运行，请使用相同的 `--server` 连接，或向 `/v1/runs/{id}/calls/{child_call_id}/resolve` 发送 POST 请求 `{"resolution":"completed","output":"saved"}`。本地运行时需要原有的 Agent、工具版本与执行后端。本地 `resolve` 会让执行器保持运行，直到运行完成或需要进一步输入。仅作查看则会让已排队的脚本保留给该执行器。子调用账本会记录 `reconciled_at`。脚本会收到已记录的模型可见值，并从该调用之后继续执行。之前的读取和写入结果在重启后依然保留。使用相同运行 ID 和子调用 ID 重复提交不会产生额外效果。冲突的提交返回 HTTP 409，未通过工具 schema 校验的输出返回 422。后续每个受保护的调用仍需要各自的审批。

包含可审批工具的脚本必须使用可重构的输入。如需要时间或随机数，请作为数据传入；在此模式下，环境时钟和 `Math.random()` 不可用。脚本可以用 JavaScript 或 TypeScript 编写（类型注解、`interface`、`type`、泛型、`as` 和 `satisfies` 会在执行前确定性地擦除），且工具声明中会随 JSON schema 列表一并生成 TypeScript 声明。使用 `await tools.call(name, args)` 或 `await tools.<name>(args)` 调用工具，并通过 `Promise.all([...])` 或 `await tools.all([...])` 并发扇出独立的无须保护只读工具（每批最多 8 个并发调用，同时在持久化账本中按请求顺序保留确定性序号；包含需要审批或无效调用的批次会回退为严格串行派发）。默认限制包括：最多 32 次调用、64 KiB 源码以及每个活动片段 10 秒。等待审批决定不占用虚拟机槽位或执行时间。重新打开时请使用相同的已注册工具版本和执行后端。

要使用 WebAssembly 引擎，请在构建 CLI 时额外启用 `code-mode-wasm` 特性。在仓库根目录构建参考 JS 组件并显式选择它：

```sh
./examples/code-mode-component/build.sh
cargo run --locked -p ruza-cli --features code-mode-wasm -- exec \
  --code-mode-wasm ./examples/code-mode-component/artifacts/js.component.wasm "Inspect the manifest"
```

构建参考组件需使用一次 Node.js 和 npm。CLI 使用 Wasmtime 执行预编译组件，并将 AOT 编译产物缓存在 `~/.ruza/cache/wasm/` 下（使用 SHA-256 信封和 `0600` 权限校验），从而使后续启动跳过冷编译。其内容哈希会成为冻结工具定义的一部分。它暴露相同的 JSON 工具桥接，且不包含 WASI 导入；其中的工具调用逐个执行。参考组件包含用于审批的 `run-resumable-v1` 入口点。仅包含原始 `run` 入口点的组件保留其只读行为。SDK 宿主可以使用 `WasmtimeBackend::load_cached` 和 `register_code_mode_with_backend` 选择后端。

### WebAssembly 插件工具

使用 `--features wasm` 构建即可加载基于能力沙箱隔离的 WebAssembly 工具。每个插件由一个 `.wasm` 文件和一个清单组成。将清单（`*.toml`）放在 `~/.ruza/plugins/` 中、传入 `--wasm-plugin-dir DIR`，或在 `~/.ruza/config.toml` 中配置 `[wasm_plugins.<name>]`。SDK 宿主则调用 `Registry::register_wasm_tool`。

同时支持 WebAssembly Component Model 插件（`ruza:tool-plugin@0.1.0`）和零工具链 Core WebAssembly 模块（导出 `memory`、`alloc` 和 `execute`，可选 `ruza_host` 导入）。`examples/wasm-tool-plugin/` 是一个完整的 Core 模块插件及其清单：

```sh
rustup target add wasm32-unknown-unknown
cd examples/wasm-tool-plugin
cargo build --release --target wasm32-unknown-unknown
ruza --wasm-plugin-dir .            # loads plugin.toml; the agent can now call word_stats
```

| 清单字段 | 默认值 | 含义 |
|---|---|---|
| `wasm` | 必填 | `.wasm` 文件路径，相对于清单所在目录（在 `config.toml` 中相对于 `RUZA_HOME`） |
| `id`、`version` | 文件名主干或表键名，`"1"` | 工具 ID 与不可变版本 |
| `description`、`title` | — | 向模型与界面展示的文本 |
| `input_schema`、`output_schema` | 任意 JSON | 工具输入与输出的 JSON Schema 字符串 |
| `allow_read_fs` | `false` | 读取工作区文件（阻断符号链接逃逸） |
| `allow_write_fs` | `false` | 写入工作区文件（绝不允许写入 `.git/hooks` 或 `.git/config`） |
| `allowed_http_hosts` | `[]` | 允许插件通过防 SSRF HTTP 调用的主机列表 |
| `read_only` | `false` | 将工具标记为只读；仅在无写入或 HTTP 能力时生效 |
| `require_approval` | 具备写入/HTTP 权限时为 `true` | 覆盖审批要求 |
| `timeout_ms`、`max_memory_bytes` | 引擎默认值 | 单次调用的时间与线性内存上限 |

插件不具备任何环境宿主机访问权限。已编译的模块缓存在 `~/.ruza/cache/wasm/` 下。纯只读插件可在并发 Agent 回合与代码模式中使用。

### 使用 `exec` 脚本化运行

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

当 stdin 为终端时，`exec` 会提示审批，否则直接拒绝。按 `Ctrl+C` 会在退出前请求优雅取消运行；仅当运行成功时才返回退出码 `0`。

运行结束时，stderr 会输出一行本次运行的资源用量，例如 `usage: 2 model calls · 200 in (180 cached) · 6 out · ~$0.0002`。该费用为按公开目录价计算的估算费用；其后若带有 `+`，表示存在缺少完整价格的调用。`--max-cost` 采用同样的价格：刚好超出上限的那次模型调用仍会完成，而没有已知价格的模型会在首次调用后停止。

## Crates

| Crate | 类型 | 用途 |
|---|---|---|
| [`ruza`](crates/ruza) | 库 | 持久化运行时及其 SDK：Agent、工作流、定时调度、记忆、混合检索、评估、MCP、委派 |
| [`ruza-tools`](crates/ruza-tools) | 库 | 带审批策略与撤销检查点的沙箱文件、多处编辑、shell 及防 SSRF 网页抓取/搜索工具 |
| [`ruza-server`](crates/ruza-server) | 库 | 驱动 `ruza::Runtime` 的 Axum `/v1` HTTP 与 WebSocket 服务端 |
| [`ruza-client`](crates/ruza-client) | 库 | `/v1` 协议的强类型 HTTP 与 WebSocket 客户端 |
| [`ruza-tui`](crates/ruza-tui) | 库 | 严格仅使用 `/v1` 协议通信的 Ratatui 终端界面 |
| [`ruza-cli`](crates/ruza-cli) | 二进制 `ruza` | 面向运行时的 `serve`、`mcp`、`new` 和 `dev`；以及包含 `exec`、`resume`、`sessions`、`resolve` 和 `doctor` 的示例终端 Agent |

客户端通过 WebSocket 启动运行、批准或对账调用并订阅事件；重连后从持久化序列游标继续，绝不会重新执行模型回合或工具调用。本地交互式会话同样通过 `ruza` 进程内受令牌保护的回环监听器运行完全相同的 `/v1` 协议。

## 项目状态

**验证覆盖范围（本地 macOS 与 Linux CI）：**
- 格式检查（`cargo fmt --check`）、Clippy（`-D warnings`）、rustdoc（`-D warnings`）、默认与 `--all-features` 工作区构建检查、全特性测试套件，以及独立的最小特性 SDK 测试（`cargo test -p ruza --no-default-features`）。
- 真实的 `/v1` HTTP 与 WebSocket 服务端，包含在持久化游标事件套接字和实时工具进度套接字上的 Bearer 令牌鉴权。
- 多进程 `SIGKILL` 崩溃注入与冷重启，覆盖全部三个崩溃窗口（工具执行前、产生副作用后但 SQLite 提交前、提交后但 WebSocket 广播前），以及交互式和 CLI 下的 `outcome_unknown` 对账。
- 带显式对等节点允许名单与跨进程委派的双进程 `iroh` 节点、端到端 TUI 会话（审批、实时命令输出、`/undo`、`/compact`、恢复），以及操作系统命令沙箱（本地 macOS Seatbelt 与 CI Linux Landlock——当 Landlock 不可用时沙箱测试直接失败而非跳过），包括 `.git/hooks` 与 `.git/config` 写保护。

**尚未在 CI 中验证：**
- 真实的第三方云端模型与 Embedding API（CI 运行确定性脚本化模型和本地模拟 HTTP 服务端；真实提供方端点需要用户自行提供 API Key）。
- `iroh` 在公网环境下的 NAT 穿透与中继故障切换（CI 仅测试本地多进程对等节点）。
- Windows（该平台无法使用操作系统级命令沙箱，运行 shell 命令需要 `--sandbox off`）。

## 参与贡献

`rust-toolchain.toml` 锁定了 Rust 1.97.1。提交变更前请运行：

```sh
./scripts/verify.sh   # README links, fmt, check, clippy, rustdoc, all-features and minimal-feature tests
```

保持改动聚焦，为行为变更补充测试，切勿将 API Key、令牌、本地绝对路径或数据库放入代码、测试夹具或日志中。所有贡献均按项目相同的双重协议接收。

推送与工作区版本一致的 `v<version>` 标签即可触发发版：[`release.yml`](.github/workflows/release.yml) 会运行完整门禁检查，将所有 crate 发布到 crates.io，并将预构建的 `ruza` 二进制文件连同其第三方许可证文本一并附带到 GitHub Release。`main` 分支的 API 文档由 [`docs.yml`](.github/workflows/docs.yml) 发布至 GitHub Pages；已发布的 crate 文档托管在 docs.rs。

请通过 [GitHub Security Advisories](https://github.com/clipslip-beat/ruza/security/advisories/new) 私下报告安全问题，不要在公开 Issue 中披露。

## 开源协议

Ruza 采用 [MIT](LICENSE-MIT) 或 [Apache-2.0](LICENSE-APACHE) 双重许可，由你任选其一。第三方依赖各自保留其原有协议；预构建压缩包中的 `THIRD-PARTY-LICENSES.txt` 列出了这些协议。
