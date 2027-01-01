//! Built-in local tools for Ruza agents.
//!
//! [`register`] adds a coding toolset to a [`ruza::Registry`]: reading, listing and searching
//! files, editing them, and running shell commands. Every path is confined to a [`Workspace`] root,
//! and the [`ApprovalPolicy`] decides which tools pause the run for a human decision before they
//! execute. Approvals go through the runtime's durable approval flow, so a decision survives
//! restarts and an approved call is never executed twice.
//!
//! Expected failures (missing files, ambiguous edits, non-zero exit codes) are returned to the
//! model as text instead of tool errors: the runtime treats a tool error as an unknown external
//! outcome that needs manual reconciliation.

mod checkpoints;
pub mod fs;
mod sandbox;
pub mod shell;
pub mod skills;
pub mod web;
mod workspace;

pub use checkpoints::Checkpoints;
pub use sandbox::Sandbox;
pub use workspace::Workspace;

use ruza::Registry;
use schemars::JsonSchema;
use serde::Deserialize;

/// Which tools must be approved by a human before they run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ApprovalPolicy {
    /// Ask before every file change and shell command. Reads never ask.
    #[default]
    OnRequest,
    /// Apply file edits automatically; ask before shell commands.
    AutoEdit,
    /// Never ask. Only use inside a disposable sandbox.
    FullAuto,
}

impl ApprovalPolicy {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "on-request" | "ask" => Some(Self::OnRequest),
            "auto-edit" => Some(Self::AutoEdit),
            "full-auto" | "never" => Some(Self::FullAuto),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::OnRequest => "on-request",
            Self::AutoEdit => "auto-edit",
            Self::FullAuto => "full-auto",
        }
    }

    pub(crate) fn requires(self, kind: Kind) -> bool {
        !matches!(
            (self, kind),
            (_, Kind::Read) | (Self::FullAuto, _) | (Self::AutoEdit, Kind::Edit)
        )
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Read,
    Edit,
    Command,
    Network,
}

/// Identifiers of every tool registered by [`register_with`], in a stable order.
pub const TOOL_IDS: [&str; 10] = [
    "read_file",
    "list_dir",
    "find_files",
    "search",
    "write_file",
    "edit_file",
    "multi_edit",
    "shell",
    "web_fetch",
    "web_search",
];

const READ_ONLY_TOOLS: [&str; 4] = ["read_file", "list_dir", "find_files", "search"];

/// Identifiers of built-in tools that perform side-effect-free reads and can run concurrently.
pub fn read_only_tool_names() -> &'static [&'static str] {
    &READ_ONLY_TOOLS
}

/// Everything that shapes the toolset.
#[derive(Clone, Debug, Default)]
pub struct Options {
    pub approval: ApprovalPolicy,
    /// Confinement for `shell`. [`register`] uses [`Sandbox::Off`].
    pub sandbox: Sandbox,
    /// Where originals are kept so a run's file changes can be undone.
    pub checkpoints: Option<Checkpoints>,
    /// Whether to offer `web_fetch` and `web_search`.
    pub web: bool,
    /// [`CREDENTIAL_VARIABLES`] that `shell` commands may see anyway. They are hidden by default
    /// because command output is stored with the session and sent to the model provider.
    pub pass_env: Vec<String>,
}

/// Environment variables with credentials for model providers, web search and Ruza servers. The
/// `shell` tool removes them from the environment of its commands.
pub const CREDENTIAL_VARIABLES: [&str; 14] = [
    "ANTHROPIC_API_KEY",
    "BRAVE_API_KEY",
    "DEEPSEEK_API_KEY",
    "GEMINI_API_KEY",
    "GROQ_API_KEY",
    "MINIMAX_API_KEY",
    "MISTRAL_API_KEY",
    "OLLAMA_API_KEY",
    "OPENAI_API_KEY",
    "OPENROUTER_API_KEY",
    "RUZA_API_KEY",
    "RUZA_TOKEN",
    "TAVILY_API_KEY",
    "XAI_API_KEY",
];

/// Splits [`CREDENTIAL_VARIABLES`] into the hidden ones and, in a stable order, the passed ones.
fn split_credentials(pass_env: &[String]) -> (Vec<&'static str>, Vec<&'static str>) {
    CREDENTIAL_VARIABLES
        .into_iter()
        .partition(|name| !pass_env.iter().any(|passed| passed == name))
}

/// Tool version for a policy. The approval requirement is part of a tool's frozen definition, so
/// each requirement gets its own version and switching policies never rewrites stored history.
///
/// The number goes up whenever a description or a schema changes: a store refuses a known version
/// with other content, so without it nobody could open a project that an older release has used.
pub fn tool_version(approval: bool) -> &'static str {
    if approval { "2-approval" } else { "2" }
}

#[derive(Deserialize, JsonSchema)]
struct ReadFile {
    /// Relative to the workspace root.
    path: String,
    /// First line to return, from 1.
    #[serde(default)]
    offset: Option<usize>,
    /// Lines to return: 2000 by default, at most 5000.
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Deserialize, JsonSchema)]
struct ListDir {
    /// Defaults to the workspace root.
    #[serde(default)]
    path: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
struct FindFiles {
    /// A glob such as `src/**/*.rs`.
    pattern: String,
    /// Defaults to the workspace root.
    #[serde(default)]
    path: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
struct Search {
    /// Regular expression, matched against each line.
    pattern: String,
    /// File or directory; defaults to the workspace root.
    #[serde(default)]
    path: Option<String>,
    /// Only files like `*.rs`.
    #[serde(default)]
    glob: Option<String>,
    #[serde(default)]
    case_insensitive: Option<bool>,
    /// Take `pattern` as plain text.
    #[serde(default)]
    literal: Option<bool>,
    /// Lines to show around each match, at most 10.
    #[serde(default)]
    context_lines: Option<usize>,
}

#[derive(Deserialize, JsonSchema)]
struct WriteFile {
    /// Relative to the workspace root; missing directories are created.
    path: String,
    /// At most 10 MiB.
    content: String,
}

#[derive(Deserialize, JsonSchema)]
struct EditFile {
    /// Relative to the workspace root.
    path: String,
    /// Must be unique unless `replace_all` is set.
    old_string: String,
    new_string: String,
    #[serde(default)]
    replace_all: Option<bool>,
}

#[derive(Deserialize, JsonSchema)]
struct MultiEdit {
    /// Relative to the workspace root.
    path: String,
    edits: Vec<fs::FileEdit>,
}

#[derive(Deserialize, JsonSchema)]
struct WebFetch {
    url: String,
}

#[derive(Deserialize, JsonSchema)]
struct WebSearch {
    query: String,
    /// 8 by default, at most 20.
    #[serde(default)]
    max_results: Option<usize>,
}

#[derive(Deserialize, JsonSchema)]
struct Shell {
    /// Run by `sh -c`, or `cmd /C` on Windows.
    command: String,
    /// 120 by default, at most 600.
    #[serde(default)]
    timeout_secs: Option<u64>,
}

/// Registers the coding toolset without a command sandbox, file checkpoints or web access, and
/// returns the tool identifiers to bind to an agent.
pub fn register(
    registry: &mut Registry,
    workspace: &Workspace,
    policy: ApprovalPolicy,
) -> ruza::Result<Vec<String>> {
    register_with(
        registry,
        workspace,
        &Options {
            approval: policy,
            sandbox: Sandbox::Off,
            checkpoints: None,
            web: false,
            pass_env: Vec::new(),
        },
    )
}

/// Registers the coding toolset as configured and returns the tool identifiers to bind to an agent.
pub fn register_with(
    registry: &mut Registry,
    workspace: &Workspace,
    options: &Options,
) -> ruza::Result<Vec<String>> {
    let policy = options.approval;
    let (hidden_env, passed_env) = split_credentials(&options.pass_env);
    macro_rules! blocking_tool {
        ($id:literal, $version:expr, $kind:expr, $input:ty, $description:literal, |$ws:ident, $run_id:ident, $arg:ident, $cp:ident| $body:expr) => {{
            let kind = $kind;
            let approval = policy.requires(kind);
            let version = $version(approval);
            let $ws = workspace.clone();
            let $cp = options.checkpoints.clone();
            registry.register_async_tool::<$input, String, _, _>(
                $id,
                version.clone(),
                approval,
                move |ctx, $arg: $input| {
                    let $ws = $ws.clone();
                    let $cp = $cp.clone();
                    let $run_id = ctx.run_id().to_owned();
                    async move {
                        tokio::task::spawn_blocking(move || {
                            let _ = (&$run_id, &$cp);
                            $body
                        })
                        .await
                        .map_err(|error| ruza::Error::Internal(error.to_string()))
                    }
                },
            )?;
            registry.describe_tool($id, &version, $description)?;
            if matches!(kind, Kind::Read) {
                registry.set_tool_read_only($id, &version, true)?;
            }
        }};
    }
    macro_rules! async_tool {
        ($id:literal, $version:expr, $kind:expr, $input:ty, $description:literal, |$ws:ident, $ctx:ident, $arg:ident, $sb:ident| $body:expr) => {{
            let kind = $kind;
            let approval = policy.requires(kind);
            let version = $version(approval);
            let $ws = workspace.clone();
            let $sb = (options.sandbox.clone(), hidden_env.clone());
            registry.register_async_tool::<$input, String, _, _>(
                $id,
                version.clone(),
                approval,
                move |$ctx, $arg: $input| {
                    let $ws = $ws.clone();
                    let $sb = $sb.clone();
                    async move {
                        let _ = (&$ws, &$sb);
                        Ok($body)
                    }
                },
            )?;
            registry.describe_tool($id, &version, $description)?;
        }};
    }

    let plain = |approval: bool| tool_version(approval).to_owned();
    // Which credentials a command can read is part of what gets approved, so it is versioned too.
    let shell_version = |approval: bool| {
        let mut version = format!("{}-{}", tool_version(approval), options.sandbox.label());
        for name in &passed_env {
            version.push('+');
            version.push_str(name);
        }
        version
    };

    blocking_tool!(
        "read_file",
        plain,
        Kind::Read,
        ReadFile,
        "Read a text file as numbered lines. Page through large ones with offset and limit.",
        |ws, _run_id, input, _checkpoints| fs::read_file(
            &ws,
            &input.path,
            input.offset,
            input.limit
        )
    );
    blocking_tool!(
        "list_dir",
        plain,
        Kind::Read,
        ListDir,
        "List a directory. Subdirectories end with a slash.",
        |ws, _run_id, input, _checkpoints| fs::list_dir(&ws, input.path.as_deref())
    );
    blocking_tool!(
        "find_files",
        plain,
        Kind::Read,
        FindFiles,
        "Find files by name, with dotfiles but without .git and what .gitignore excludes.",
        |ws, _run_id, input, _checkpoints| fs::find_files(
            &ws,
            &input.pattern,
            input.path.as_deref()
        )
    );
    blocking_tool!(
        "search",
        plain,
        Kind::Read,
        Search,
        "Search the contents of files. Returns the path of each file and below it `line: text` for each match.",
        |ws, _run_id, input, _checkpoints| fs::search_with_options(
            &ws,
            &input.pattern,
            input.path.as_deref(),
            input.glob.as_deref(),
            input.case_insensitive.unwrap_or(false),
            input.literal.unwrap_or(false),
            input.context_lines.unwrap_or(0),
        )
    );
    blocking_tool!(
        "write_file",
        plain,
        Kind::Edit,
        WriteFile,
        "Create a file or replace all of it. To change part of a file, use edit_file or multi_edit.",
        |ws, run_id, input, checkpoints| {
            let cp = checkpoints.as_ref().map(|c| (c, run_id.as_str()));
            fs::write_file_with_checkpoint(&ws, &input.path, &input.content, cp)
        }
    );
    blocking_tool!(
        "edit_file",
        plain,
        Kind::Edit,
        EditFile,
        "Replace exact text in a file. Read the file first, and copy old_string with its whitespace but without line numbers.",
        |ws, run_id, input, checkpoints| {
            let cp = checkpoints.as_ref().map(|c| (c, run_id.as_str()));
            fs::edit_file_with_checkpoint(
                &ws,
                &input.path,
                &input.old_string,
                &input.new_string,
                input.replace_all.unwrap_or(false),
                cp,
            )
        }
    );
    blocking_tool!(
        "multi_edit",
        plain,
        Kind::Edit,
        MultiEdit,
        "Replace several texts in one file, in order: all of them or none.",
        |ws, run_id, input, checkpoints| {
            let cp = checkpoints.as_ref().map(|c| (c, run_id.as_str()));
            fs::multi_edit_with_checkpoint(&ws, &input.path, &input.edits, cp)
        }
    );
    async_tool!(
        "shell",
        shell_version,
        Kind::Command,
        Shell,
        "Run a command in the workspace root. Returns its exit code and output.",
        |ws, ctx, input, confinement| {
            let (sandbox, hidden_env) = &confinement;
            let report = |line: &str| ctx.progress(line);
            shell::run(
                &ws,
                sandbox,
                hidden_env,
                &input.command,
                input.timeout_secs,
                ctx.cancelled(),
                report,
            )
            .await
        }
    );
    if options.web {
        async_tool!(
            "web_fetch",
            plain,
            Kind::Network,
            WebFetch,
            "Fetch a public http(s) page or text document as plain text.",
            |_ws, ctx, input, _sandbox| web::fetch_cancellable(&input.url, ctx.cancelled()).await
        );
        async_tool!(
            "web_search",
            plain,
            Kind::Network,
            WebSearch,
            "Search the web. Returns ranked titles, URLs and snippets.",
            |_ws, ctx, input, _sandbox| {
                web::search_cancellable(&input.query, input.max_results, ctx.cancelled()).await
            }
        );
    }
    let mut ids = Vec::new();
    for id in TOOL_IDS {
        if !matches!(id, "web_fetch" | "web_search") || options.web {
            ids.push(id.to_owned());
        }
    }
    Ok(ids)
}

/// Project instruction files read into the system prompt, in order of preference.
pub const PROJECT_INSTRUCTION_FILES: [&str; 2] = ["AGENTS.md", "RUZA.md"];
const MAX_PROJECT_INSTRUCTIONS: usize = 32 * 1024;

/// Reads the project's instruction file (`AGENTS.md` or `RUZA.md` in the root), if any.
///
/// Returns the file name and its content, truncated to 32 KiB on a character boundary.
pub fn project_instructions(workspace: &Workspace) -> Option<(&'static str, String)> {
    PROJECT_INSTRUCTION_FILES.iter().find_map(|name| {
        let path = workspace.root().join(name);
        let text = std::fs::read_to_string(&path).ok()?;
        let text = text.trim();
        if text.is_empty() {
            return None;
        }
        let mut end = text.len().min(MAX_PROJECT_INSTRUCTIONS);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        Some((*name, text[..end].to_owned()))
    })
}

/// System instructions for a coding agent working in `workspace`, including the project's
/// `AGENTS.md` or `RUZA.md` when present.
pub fn coding_instructions(workspace: &Workspace) -> String {
    coding_instructions_with(workspace, true)
}

/// System instructions for a coding agent working in `workspace`, optionally advertising web tools.
pub fn coding_instructions_with(workspace: &Workspace, web: bool) -> String {
    let mut instructions = base_instructions(workspace, web);
    if let Some((name, text)) = project_instructions(workspace) {
        instructions.push_str(&format!(
            "\n\nThe project provides these instructions in {name}; follow them:\n\n{text}"
        ));
    }
    instructions
}

fn base_instructions(workspace: &Workspace, web: bool) -> String {
    let web_bullet = if web {
        "\n- Look up unfamiliar APIs with web_search and web_fetch instead of guessing."
    } else {
        ""
    };
    format!(
        "You are Ruza, a coding agent working in the user's project at {root} on {os}.\n\
         \n\
         - Read code before you change it, and change only what the task needs.\n\
         - Before you rename, move or remove something, search for its bare name: imports and docs use it too.\n\
         - After a change, run what shows that it works, such as the tests or a command the user named, and fix what fails.\n\
         - Count and calculate with shell, not in your head. Commands cannot ask for input.{web_bullet}\n\
         - If the user declines a call, do not retry it; ask how to proceed.\n\
         - Stay inside the project. Write paths relative to its root, not absolute.\n\
         - Call tools without announcing them, and keep answers short. At the end, say what changed and which command showed that it works, or that you ran none.",
        root = workspace.root().display(),
        os = std::env::consts::OS,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// When this fails, a definition has changed: raise the number in [`tool_version`] if the one
    /// there has been released, and then put the new fingerprint here.
    #[test]
    fn a_changed_definition_needs_a_new_version() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        let mut registry = Registry::new();
        let options = Options {
            approval: ApprovalPolicy::OnRequest,
            sandbox: Sandbox::Off,
            checkpoints: None,
            web: true,
            pass_env: Vec::new(),
        };
        register_with(&mut registry, &workspace, &options).unwrap();
        let mut tools = registry.catalog().tools;
        tools.sort_by(|a, b| a.id.cmp(&b.id));
        assert!(tools.iter().all(|tool| tool.version.starts_with('2')));
        let definitions = serde_json::to_string(&tools).unwrap();
        let fingerprint = skills::fnv1a(definitions.as_bytes());
        assert_eq!(fingerprint, 12_587_497_915_507_899_007, "{definitions}");
    }

    #[test]
    fn project_instructions_are_included_and_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        assert!(project_instructions(&workspace).is_none());
        std::fs::write(dir.path().join("RUZA.md"), "Use tabs.").unwrap();
        assert!(coding_instructions(&workspace).ends_with("follow them:\n\nUse tabs."));
        assert!(coding_instructions(&workspace).contains("which command showed that it works"));
        assert!(coding_instructions_with(&workspace, true).contains("web_search"));
        assert!(!coding_instructions_with(&workspace, false).contains("web_search"));
        std::fs::write(
            dir.path().join("AGENTS.md"),
            "é".repeat(MAX_PROJECT_INSTRUCTIONS),
        )
        .unwrap();
        let (name, text) = project_instructions(&workspace).unwrap();
        assert_eq!(name, "AGENTS.md");
        assert!(text.len() <= MAX_PROJECT_INSTRUCTIONS);
    }

    #[test]
    fn passing_a_credential_to_commands_gives_shell_another_version() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        let shell_version = |pass_env: &[&str]| {
            let mut registry = Registry::new();
            register_with(
                &mut registry,
                &workspace,
                &Options {
                    pass_env: pass_env.iter().map(|name| (*name).to_owned()).collect(),
                    ..Options::default()
                },
            )
            .unwrap();
            let catalog = registry.catalog();
            let shell = catalog.tools.iter().find(|tool| tool.id == "shell");
            shell.unwrap().version.clone()
        };
        let hidden = shell_version(&[]);
        assert_eq!(hidden, "2-approval-workspace-write");
        // Names Ruza does not hide change nothing.
        assert_eq!(shell_version(&["PATH"]), hidden);
        assert_eq!(
            shell_version(&["XAI_API_KEY", "OPENAI_API_KEY"]),
            format!("{hidden}+OPENAI_API_KEY+XAI_API_KEY")
        );
    }

    #[test]
    fn registers_toolset_with_read_only_metadata_multi_edit_and_web_tools() {
        assert_eq!(
            read_only_tool_names(),
            &["read_file", "list_dir", "find_files", "search"]
        );

        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();

        let mut local_reg = Registry::new();
        let local_ids = register(&mut local_reg, &workspace, ApprovalPolicy::AutoEdit).unwrap();
        assert!(local_ids.contains(&"multi_edit".to_owned()));
        assert!(!local_ids.contains(&"web_fetch".to_owned()));
        assert!(!local_ids.contains(&"web_search".to_owned()));

        let mut web_reg = Registry::new();
        let web_ids = register_with(
            &mut web_reg,
            &workspace,
            &Options {
                approval: ApprovalPolicy::OnRequest,
                sandbox: Sandbox::Off,
                checkpoints: None,
                web: true,
                pass_env: Vec::new(),
            },
        )
        .unwrap();
        assert_eq!(web_ids.len(), 10);
        assert!(web_ids.contains(&"web_fetch".to_owned()));
        assert!(web_ids.contains(&"web_search".to_owned()));
        assert!(web_ids.contains(&"multi_edit".to_owned()));
    }
}
