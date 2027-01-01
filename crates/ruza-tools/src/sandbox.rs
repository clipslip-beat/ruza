//! Operating-system sandbox for shell commands.
//!
//! `WorkspaceWrite` lets a command read anything but write only inside the workspace and a few
//! scratch locations, and optionally blocks network access. macOS uses Seatbelt through
//! `sandbox-exec`; Linux uses Landlock. When the platform cannot enforce the policy the command is
//! refused rather than run unconfined.

use std::path::{Path, PathBuf};

/// How shell commands are confined.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sandbox {
    /// No confinement beyond the approval policy.
    Off,
    /// Writes are limited to the workspace and `writable_roots`; network only when `network` is true.
    WorkspaceWrite {
        network: bool,
        writable_roots: Vec<PathBuf>,
    },
}

impl Default for Sandbox {
    fn default() -> Self {
        Self::workspace_write(false)
    }
}

/// A shell command ready to spawn; on Linux its pre-exec hook owns the Landlock ruleset.
pub(crate) struct PreparedCommand {
    command: tokio::process::Command,
}

impl PreparedCommand {
    fn plain(command: tokio::process::Command) -> Self {
        Self { command }
    }

    pub(crate) fn command_mut(&mut self) -> &mut tokio::process::Command {
        &mut self.command
    }

    pub(crate) fn spawn(mut self) -> std::io::Result<tokio::process::Child> {
        let child = self.command.spawn();
        // Drop the command right away so the parent's copy of any ruleset descriptor closes.
        drop(self);
        child
    }
}

impl Sandbox {
    /// Workspace-write sandbox that also allows the system temporary directory.
    pub fn workspace_write(network: bool) -> Self {
        let mut writable_roots = vec![std::env::temp_dir()];
        if cfg!(unix) {
            writable_roots.push(PathBuf::from("/tmp"));
        }
        if cfg!(target_os = "macos") {
            writable_roots.push(PathBuf::from("/private/var/tmp"));
        }
        Self::WorkspaceWrite {
            network,
            writable_roots,
        }
    }

    /// Short identifier used in tool versions and status lines.
    pub fn label(&self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::WorkspaceWrite { network: false, .. } => "workspace-write",
            Self::WorkspaceWrite { network: true, .. } => "workspace-write+network",
        }
    }

    /// Prepares a command to run `script` under this policy in `root`.
    pub(crate) fn command(&self, root: &Path, script: &str) -> Result<PreparedCommand, String> {
        match self {
            Self::Off => Ok(PreparedCommand::plain(plain(script))),
            Self::WorkspaceWrite {
                network,
                writable_roots,
            } => confined(root, script, *network, writable_roots),
        }
    }
}

fn plain(script: &str) -> tokio::process::Command {
    if cfg!(windows) {
        let mut command = tokio::process::Command::new("cmd");
        command.arg("/C").arg(script);
        command
    } else {
        let mut command = tokio::process::Command::new(posix_shell());
        // The last argument is `$0`, the name the shell uses in its messages.
        command.arg("-c").arg(script).arg("sh");
        command
    }
}

/// The program to run as `sh`.
///
/// On macOS `/bin/sh` only looks up which shell this link points to and starts that one in its place,
/// which takes longer than most short commands. Starting it through the link has the same effect,
/// because a shell that is called `sh` acts as one.
fn posix_shell() -> &'static str {
    #[cfg(target_os = "macos")]
    {
        const SELECTED: &str = "/private/var/select/sh";
        let known = |path: PathBuf| {
            ["/bin/bash", "/bin/dash", "/bin/zsh"]
                .iter()
                .any(|shell| path == Path::new(shell))
        };
        if std::fs::canonicalize(SELECTED).is_ok_and(known) {
            return SELECTED;
        }
    }
    "sh"
}

#[cfg(any(target_os = "macos", target_os = "linux", test))]
fn canonical_root(root: &Path) -> PathBuf {
    std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf())
}

/// Resolves `<root>/.git` when it is a Git worktree/submodule pointer file (`gitdir: ...`),
/// verifying that the target looks like an actual Git metadata directory.
#[cfg(any(target_os = "macos", target_os = "linux", test))]
fn resolve_git_worktree_dir(real_root: &Path) -> Option<PathBuf> {
    let dot_git = real_root.join(".git");
    let meta = std::fs::symlink_metadata(&dot_git).ok()?;
    if !meta.file_type().is_file() || meta.len() > 4096 {
        return None;
    }
    let content = std::fs::read_to_string(&dot_git).ok()?;
    let raw = content.lines().next()?.strip_prefix("gitdir:")?.trim();
    if raw.is_empty() {
        return None;
    }
    let candidate = if Path::new(raw).is_absolute() {
        PathBuf::from(raw)
    } else {
        real_root.join(raw)
    };
    let gitdir = std::fs::canonicalize(candidate).ok()?;
    if !gitdir.is_dir() || !gitdir.join("HEAD").is_file() {
        return None;
    }
    let has_git_layout = gitdir.join("commondir").is_file()
        || gitdir.join("objects").is_dir()
        || gitdir.join("refs").is_dir();
    has_git_layout.then_some(gitdir)
}

#[cfg(any(target_os = "macos", target_os = "linux", test))]
fn writable(root: &Path, extra: &[PathBuf]) -> Vec<PathBuf> {
    let real_root = canonical_root(root);
    let mut paths = vec![real_root.clone()];
    if let Some(worktree_dir) = resolve_git_worktree_dir(&real_root)
        && !paths.contains(&worktree_dir)
    {
        paths.push(worktree_dir);
    }
    for path in extra {
        if let Ok(real) = std::fs::canonicalize(path)
            && !paths.contains(&real)
        {
            paths.push(real);
        }
    }
    paths
}

#[cfg(any(target_os = "macos", test))]
fn sbpl_string(path: &Path) -> Result<String, String> {
    let text = path
        .to_str()
        .ok_or_else(|| format!("sandbox path is not valid UTF-8: {}", path.display()))?;
    if text.chars().any(char::is_control) {
        return Err("sandbox path must not contain control characters".into());
    }
    let escaped = text.replace('\\', "\\\\").replace('"', "\\\"");
    Ok(format!("\"{escaped}\""))
}

#[cfg(any(target_os = "macos", test))]
fn build_seatbelt_profile(root: &Path, network: bool, extra: &[PathBuf]) -> Result<String, String> {
    let real_root = canonical_root(root);
    let mut profile = String::from(
        "(version 1)\n(allow default)\n(deny file-write*)\n(allow file-write*\n  (subpath \"/dev\")\n",
    );
    for path in writable(&real_root, extra) {
        profile.push_str(&format!("  (subpath {})\n", sbpl_string(&path)?));
    }
    profile.push_str(")\n");

    // Protect Git hooks and configuration from sandbox escape even inside the writable workspace.
    let mut denied_subpaths = Vec::new();
    let mut denied_literals = Vec::new();
    if let Some(worktree_dir) = resolve_git_worktree_dir(&real_root) {
        denied_literals.push(real_root.join(".git"));
        denied_subpaths.push(worktree_dir.join("hooks"));
        denied_literals.push(worktree_dir.join("config"));
        denied_literals.push(worktree_dir.join("config.worktree"));
        denied_literals.push(worktree_dir.join("commondir"));
    } else {
        let dot_git = real_root.join(".git");
        let hooks = dot_git.join("hooks");
        let config = dot_git.join("config");
        denied_subpaths.push(hooks.clone());
        denied_literals.push(config.clone());
        if let Ok(real_hooks) = std::fs::canonicalize(&hooks)
            && real_hooks != hooks
        {
            denied_subpaths.push(real_hooks);
        }
        if let Ok(real_config) = std::fs::canonicalize(&config)
            && real_config != config
        {
            denied_literals.push(real_config);
        }
    }

    profile.push_str("(deny file-write*\n");
    for path in &denied_subpaths {
        profile.push_str(&format!("  (subpath {})\n", sbpl_string(path)?));
    }
    for path in &denied_literals {
        profile.push_str(&format!("  (literal {})\n", sbpl_string(path)?));
    }
    profile.push_str(")\n");

    if !network {
        profile
            .push_str("(deny network-outbound (remote ip))\n(deny network-inbound (local ip))\n");
    }
    Ok(profile)
}

#[cfg(target_os = "macos")]
fn confined(
    root: &Path,
    script: &str,
    network: bool,
    extra: &[PathBuf],
) -> Result<PreparedCommand, String> {
    const SANDBOX_EXEC: &str = "/usr/bin/sandbox-exec";
    if !Path::new(SANDBOX_EXEC).exists() {
        return Err("sandbox-exec is not available".into());
    }
    let profile = build_seatbelt_profile(root, network, extra)?;
    let mut command = tokio::process::Command::new(SANDBOX_EXEC);
    command
        .arg("-p")
        .arg(profile)
        .arg(posix_shell())
        .arg("-c")
        .arg(script)
        .arg("sh");
    Ok(PreparedCommand::plain(command))
}

#[cfg(target_os = "linux")]
fn confined(
    root: &Path,
    script: &str,
    network: bool,
    extra: &[PathBuf],
) -> Result<PreparedCommand, String> {
    let mut ruleset = Some(landlock_rules::create(&writable(root, extra), network)?);
    let mut command = plain(script);
    // SAFETY: the hook runs between fork and exec. It only issues prctl, landlock_restrict_self
    // and close through the landlock crate, whose success path allocates nothing; errors are
    // reported with raw OS codes, which do not allocate either.
    unsafe {
        command.pre_exec(move || {
            let ruleset = ruleset
                .take()
                .ok_or_else(|| std::io::Error::from_raw_os_error(libc::EINVAL))?;
            landlock_rules::restrict(ruleset)
        });
    }
    Ok(PreparedCommand { command })
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn confined(
    _root: &Path,
    _script: &str,
    _network: bool,
    _extra: &[PathBuf],
) -> Result<PreparedCommand, String> {
    Err("no command sandbox is available on this platform".into())
}

#[cfg(target_os = "linux")]
mod landlock_rules {
    //! Landlock rules: writes only to permitted paths, and no TCP when the network is off.
    //! Reads stay unrestricted. ABI negotiation and graceful use of newer rights come from the
    //! `landlock` crate.

    use landlock::{
        ABI, AccessFs, AccessNet, BitFlags, CompatLevel, Compatible, PathBeneath, PathFd, Ruleset,
        RulesetAttr, RulesetCreated, RulesetCreatedAttr, RulesetStatus,
    };
    use std::{
        ffi::OsStr,
        path::{Path, PathBuf},
    };

    const GIT_PROTECTED_ENTRIES: &[&str] = &["hooks", "config", "config.worktree", "commondir"];

    /// Device nodes that ordinary commands open for writing (`> /dev/null`, terminal prompts).
    /// Only writes to the existing nodes are granted; nothing can be created under `/dev`.
    const WRITABLE_DEVICES: &[&str] = &[
        "/dev/null",
        "/dev/zero",
        "/dev/full",
        "/dev/tty",
        "/dev/ptmx",
    ];
    /// Pseudo-terminal slaves accept writes to existing nodes only.
    const WRITABLE_DEVICE_DIRS: &[&str] = &["/dev/pts"];
    /// POSIX shared memory is a scratch tmpfs like `/tmp`, so it gets the full write grant.
    const SCRATCH_DEVICE_DIRS: &[&str] = &["/dev/shm"];

    /// Write rights handled by the ruleset; `Refer` (ABI 2) and `Truncate` (ABI 3) only when the
    /// kernel has them.
    fn write_access() -> BitFlags<AccessFs> {
        AccessFs::from_write(ABI::V3)
    }

    /// Rights that let a command change an existing file without creating or removing entries.
    fn file_access() -> BitFlags<AccessFs> {
        AccessFs::WriteFile | AccessFs::Truncate
    }

    pub(super) fn create(writable: &[PathBuf], network: bool) -> Result<RulesetCreated, String> {
        let unavailable = |error: landlock::RulesetError| {
            format!("Landlock is not available in this kernel: {error}")
        };
        // Landlock itself is a hard requirement; newer write rights are best effort.
        let mut ruleset = Ruleset::default()
            .set_compatibility(CompatLevel::HardRequirement)
            .handle_access(AccessFs::from_write(ABI::V1))
            .map_err(unavailable)?
            .set_compatibility(CompatLevel::BestEffort)
            .handle_access(write_access())
            .map_err(unavailable)?;
        if !network {
            ruleset = ruleset
                .set_compatibility(CompatLevel::HardRequirement)
                .handle_access(AccessNet::BindTcp | AccessNet::ConnectTcp)
                .map_err(|error| {
                    format!("Landlock network confinement requires ABI 4 or newer: {error}")
                })?;
        }
        let mut created = ruleset
            .create()
            .map_err(unavailable)?
            .set_compatibility(CompatLevel::BestEffort);
        for path in writable {
            created = add_writable_path(created, path)?;
        }
        for device in WRITABLE_DEVICES.iter().chain(WRITABLE_DEVICE_DIRS) {
            created = add_path_rule(created, Path::new(device), file_access())?;
        }
        for scratch in SCRATCH_DEVICE_DIRS {
            created = add_path_rule(created, Path::new(scratch), write_access())?;
        }
        Ok(created)
    }

    /// Runs in the forked child before exec; fails closed when the kernel enforced nothing.
    pub(super) fn restrict(ruleset: RulesetCreated) -> std::io::Result<()> {
        match ruleset.restrict_self() {
            Ok(status) if status.ruleset != RulesetStatus::NotEnforced => Ok(()),
            _ => Err(std::io::Error::from_raw_os_error(libc::EPERM)),
        }
    }

    /// Adds one writable path, keeping Git metadata out of a broad workspace grant.
    fn add_writable_path(created: RulesetCreated, path: &Path) -> Result<RulesetCreated, String> {
        let Ok(metadata) = std::fs::symlink_metadata(path) else {
            return Ok(created);
        };
        if !metadata.is_dir() {
            return add_path_rule(created, path, file_access());
        }
        if looks_like_git_metadata(path) {
            return add_git_metadata_rules(created, path);
        }
        if std::fs::symlink_metadata(path.join(".git")).is_err() {
            return add_path_rule(created, path, write_access());
        }
        // Landlock rules only allow, and a child rule cannot revoke a parent grant. Avoid granting
        // a root that contains .git; grant its existing siblings instead.
        let mut created = created;
        let entries = std::fs::read_dir(path)
            .map_err(|error| format!("cannot inspect writable path {}: {error}", path.display()))?;
        for entry in entries {
            let entry = entry.map_err(|error| {
                format!("cannot inspect writable path {}: {error}", path.display())
            })?;
            let kind = entry.file_type().ok();
            if entry.file_name() == OsStr::new(".git") {
                if kind.is_some_and(|kind| kind.is_dir()) {
                    created = add_git_metadata_rules(created, &entry.path())?;
                }
                continue;
            }
            if kind.is_none_or(|kind| kind.is_symlink()) {
                continue;
            }
            let entry_path = entry.path();
            created = if kind.is_some_and(|kind| kind.is_dir())
                && std::fs::symlink_metadata(entry_path.join(".git")).is_ok()
            {
                add_writable_path(created, &entry_path)?
            } else {
                add_path_rule(created, &entry_path, write_access())?
            };
        }
        Ok(created)
    }

    /// Adds a Git metadata directory without granting writes to hooks or configuration.
    fn add_git_metadata_rules(
        created: RulesetCreated,
        path: &Path,
    ) -> Result<RulesetCreated, String> {
        let Ok(metadata) = std::fs::symlink_metadata(path) else {
            return Ok(created);
        };
        if !metadata.is_dir() {
            return Ok(created);
        }
        let mut created = created;
        let entries = std::fs::read_dir(path)
            .map_err(|error| format!("cannot inspect Git metadata {}: {error}", path.display()))?;
        for entry in entries {
            let entry = entry.map_err(|error| {
                format!("cannot inspect Git metadata {}: {error}", path.display())
            })?;
            let name = entry.file_name();
            if GIT_PROTECTED_ENTRIES
                .iter()
                .any(|protected| name == OsStr::new(protected))
            {
                continue;
            }
            let entry_path = entry.path();
            let kind = entry.file_type().map_err(|error| {
                format!(
                    "cannot inspect Git metadata {}: {error}",
                    entry_path.display()
                )
            })?;
            if kind.is_symlink() {
                continue;
            }
            let access = if kind.is_dir() {
                write_access()
            } else {
                file_access()
            };
            created = add_path_rule(created, &entry_path, access)?;
        }
        Ok(created)
    }

    fn looks_like_git_metadata(path: &Path) -> bool {
        path.join("HEAD").is_file()
            && (path.join("commondir").is_file()
                || path.join("objects").is_dir()
                || path.join("refs").is_dir())
    }

    /// Grants `access` beneath `path`; symlinks and missing paths are skipped, never followed.
    fn add_path_rule(
        created: RulesetCreated,
        path: &Path,
        access: BitFlags<AccessFs>,
    ) -> Result<RulesetCreated, String> {
        let Ok(metadata) = std::fs::symlink_metadata(path) else {
            return Ok(created);
        };
        if metadata.file_type().is_symlink() {
            return Ok(created);
        }
        let Ok(fd) = PathFd::new(path) else {
            return Ok(created);
        };
        created
            .add_rule(PathBeneath::new(fd, access))
            .map_err(|error| format!("cannot add a Landlock rule for {}: {error}", path.display()))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::Workspace;
    use std::process::Stdio;

    async fn run(sandbox: &Sandbox, root: &Path, script: &str) -> Option<std::process::Output> {
        let mut prepared = match sandbox.command(root, script) {
            Ok(prepared) => prepared,
            // The platform cannot sandbox (for example an old kernel); nothing to check here,
            // unless the environment promises a sandbox (CI sets RUZA_REQUIRE_SANDBOX).
            Err(error) => {
                assert!(
                    std::env::var_os("RUZA_REQUIRE_SANDBOX").is_none(),
                    "the OS sandbox is required but unavailable: {error}"
                );
                return None;
            }
        };
        prepared
            .command_mut()
            .current_dir(root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let child = prepared.spawn().unwrap();
        Some(child.wait_with_output().await.unwrap())
    }

    #[tokio::test]
    async fn writes_outside_the_workspace_are_blocked() {
        let project = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(project.path()).unwrap();
        let sandbox = Sandbox::WorkspaceWrite {
            network: true,
            writable_roots: Vec::new(),
        };
        let target = outside.path().join("escape.txt");
        let script = format!(
            "echo inside > inside.txt && echo outside > '{}'",
            target.display()
        );
        let Some(output) = run(&sandbox, workspace.root(), &script).await else {
            return;
        };
        assert!(workspace.root().join("inside.txt").exists());
        assert!(!target.exists(), "write escaped the sandbox: {output:?}");
        assert!(!output.status.success());
    }

    #[tokio::test]
    async fn sandboxed_commands_can_discard_output_but_not_create_device_files() {
        let project = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(project.path()).unwrap();
        let sandbox = Sandbox::WorkspaceWrite {
            network: true,
            writable_roots: Vec::new(),
        };
        let Some(output) = run(
            &sandbox,
            workspace.root(),
            "echo quiet > /dev/null && echo more 2>/dev/null >> /dev/null && echo ok",
        )
        .await
        else {
            return;
        };
        assert!(output.status.success(), "{output:?}");
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "ok");

        let Some(output) = run(
            &sandbox,
            workspace.root(),
            "echo nope > /dev/ruza-sandbox-probe",
        )
        .await
        else {
            return;
        };
        assert!(!output.status.success(), "{output:?}");
        assert!(!Path::new("/dev/ruza-sandbox-probe").exists());
    }

    #[tokio::test]
    async fn sandbox_off_runs_plain_commands() {
        let project = tempfile::tempdir().unwrap();
        let output = run(&Sandbox::Off, project.path(), "echo ok").await.unwrap();
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "ok");
    }

    #[test]
    fn sbpl_string_escapes_and_rejects_control_characters() {
        assert_eq!(
            sbpl_string(Path::new("/tmp/a\"b\\c")).unwrap(),
            "\"/tmp/a\\\"b\\\\c\""
        );
        assert!(sbpl_string(Path::new("/tmp/bad\nline")).is_err());
        assert!(sbpl_string(Path::new("/tmp/bad\rline")).is_err());
    }

    #[test]
    fn seatbelt_profile_protects_git_hooks_config_and_worktrees() {
        let project = tempfile::tempdir().unwrap();
        let profile = build_seatbelt_profile(project.path(), false, &[]).unwrap();
        let real = canonical_root(project.path());
        assert!(profile.contains(&format!(
            "(subpath {})",
            sbpl_string(&real.join(".git/hooks")).unwrap()
        )));
        assert!(profile.contains(&format!(
            "(literal {})",
            sbpl_string(&real.join(".git/config")).unwrap()
        )));

        // Valid Git worktree pointer file allows worktree state while denying its hooks/config.
        let main_git = tempfile::tempdir().unwrap();
        let wt_dir = main_git.path().join("worktrees/feature");
        std::fs::create_dir_all(&wt_dir).unwrap();
        std::fs::write(wt_dir.join("HEAD"), "ref: refs/heads/feature\n").unwrap();
        std::fs::write(wt_dir.join("commondir"), "../..\n").unwrap();
        std::fs::write(
            project.path().join(".git"),
            format!("gitdir: {}\n", wt_dir.display()),
        )
        .unwrap();
        let real_wt = canonical_root(&wt_dir);
        let wt_profile = build_seatbelt_profile(project.path(), true, &[]).unwrap();
        assert!(wt_profile.contains(&format!("(subpath {})", sbpl_string(&real_wt).unwrap())));
        assert!(wt_profile.contains(&format!(
            "(subpath {})",
            sbpl_string(&real_wt.join("hooks")).unwrap()
        )));
        assert!(wt_profile.contains(&format!(
            "(literal {})",
            sbpl_string(&real_wt.join("config")).unwrap()
        )));

        // Arbitrary directory without Git layout is NOT added as a writable worktree root.
        let fake_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            project.path().join(".git"),
            format!("gitdir: {}\n", fake_dir.path().display()),
        )
        .unwrap();
        assert!(resolve_git_worktree_dir(&real).is_none());
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn macos_seatbelt_blocks_git_hooks_and_config_writes() {
        let project = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(project.path()).unwrap();
        std::fs::create_dir_all(workspace.root().join(".git/hooks")).unwrap();
        std::fs::write(workspace.root().join(".git/config"), "[core]\n").unwrap();
        let sandbox = Sandbox::workspace_write(false);

        let hook_out = run(
            &sandbox,
            workspace.root(),
            "echo pwn > .git/hooks/pre-commit",
        )
        .await
        .unwrap();
        assert!(!hook_out.status.success());
        assert!(!workspace.root().join(".git/hooks/pre-commit").exists());

        let cfg_out = run(&sandbox, workspace.root(), "echo pwn >> .git/config")
            .await
            .unwrap();
        assert!(!cfg_out.status.success());
        assert_eq!(
            std::fs::read_to_string(workspace.root().join(".git/config")).unwrap(),
            "[core]\n"
        );
    }
}
