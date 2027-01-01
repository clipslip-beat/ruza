//! Skills: reusable instructions an agent loads only when a task needs them.
//!
//! A skill is a directory holding a `SKILL.md` file that starts with a small front matter block:
//!
//! ```text
//! ---
//! name: release-notes
//! description: Write release notes from merged changes in the house style.
//! ---
//! Step-by-step instructions…
//! ```
//!
//! The agent's instructions list each skill's name and description; the full text is read with the
//! read-only `load_skill` tool, so unused skills cost no context. Directories searched earlier win
//! when two skills share a name.

use ruza::Registry;
use serde::Deserialize;
use std::path::{Path, PathBuf};

/// ID of the tool that reads a skill.
pub const LOAD_SKILL_TOOL: &str = "load_skill";
const LOAD_SKILL_VERSION: &str = "1";
/// A skill file larger than this is cut when loaded.
const MAX_SKILL_BYTES: usize = 64 * 1024;
const MAX_SKILLS: usize = 200;
const MAX_LISTED_FILES: usize = 50;

/// One discovered skill.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Skill {
    pub name: String,
    pub description: String,
    /// Directory that holds `SKILL.md` and any supporting files.
    pub dir: PathBuf,
}

/// Reads `name` and `description` from the front matter; `None` when either is missing.
fn front_matter(text: &str) -> Option<(String, String)> {
    let rest = text.strip_prefix("---")?;
    let end = rest.find("\n---")?;
    let mut name = None;
    let mut description = None;
    for line in rest[..end].lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim().trim_matches(['"', '\'']).trim().to_owned();
        match key.trim() {
            "name" if !value.is_empty() => name = Some(value),
            "description" if !value.is_empty() => description = Some(value),
            _ => {}
        }
    }
    Some((name?, description?))
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'))
}

/// Finds skills in the immediate subdirectories of each of `roots`, in order.
pub fn discover(roots: &[PathBuf]) -> Vec<Skill> {
    let mut skills: Vec<Skill> = Vec::new();
    for root in roots {
        let Ok(entries) = std::fs::read_dir(root) else {
            continue;
        };
        let mut dirs: Vec<PathBuf> = entries
            .filter_map(|entry| entry.ok())
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .map(|entry| entry.path())
            .collect();
        dirs.sort();
        for dir in dirs {
            let Ok(text) = std::fs::read_to_string(dir.join("SKILL.md")) else {
                continue;
            };
            let Some((name, description)) = front_matter(&text) else {
                continue;
            };
            if !valid_name(&name) || skills.iter().any(|skill| skill.name == name) {
                continue;
            }
            skills.push(Skill {
                name,
                description: description.chars().take(300).collect(),
                dir,
            });
            if skills.len() == MAX_SKILLS {
                return skills;
            }
        }
    }
    skills
}

/// Instruction text that tells the model which skills exist and how to load one.
pub fn instructions(skills: &[Skill]) -> Option<String> {
    if skills.is_empty() {
        return None;
    }
    let mut text = format!(
        "Skills hold instructions for specific kinds of tasks. When a task matches one, call {LOAD_SKILL_TOOL} with its name before starting and follow what it says.\nAvailable skills:\n"
    );
    for skill in skills {
        text.push_str(&format!("- {}: {}\n", skill.name, skill.description));
    }
    Some(text)
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct LoadSkill {
    /// Name of the skill to load.
    name: String,
}

fn load(skills: &[Skill], name: &str) -> String {
    let Some(skill) = skills.iter().find(|skill| skill.name == name) else {
        let names: Vec<&str> = skills.iter().map(|skill| skill.name.as_str()).collect();
        return format!("No skill named {name}. Available: {}", names.join(", "));
    };
    let mut text = match std::fs::read_to_string(skill.dir.join("SKILL.md")) {
        Ok(text) => text,
        Err(error) => return format!("Cannot read skill {name}: {error}"),
    };
    if text.len() > MAX_SKILL_BYTES {
        let mut cut = MAX_SKILL_BYTES;
        while !text.is_char_boundary(cut) {
            cut -= 1;
        }
        text.truncate(cut);
        text.push_str("\n[skill text truncated]");
    }
    let mut files: Vec<String> = Vec::new();
    collect_files(&skill.dir, &skill.dir, &mut files);
    files.retain(|file| file != "SKILL.md");
    if !files.is_empty() {
        text.push_str(&format!(
            "\n\nFiles in this skill (directory {}):\n",
            skill.dir.display()
        ));
        for file in files.iter().take(MAX_LISTED_FILES) {
            text.push_str(&format!("- {file}\n"));
        }
    }
    text
}

fn collect_files(base: &Path, dir: &Path, out: &mut Vec<String>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<_> = entries.filter_map(|entry| entry.ok()).collect();
    entries.sort_by_key(|entry| entry.path());
    for entry in entries {
        if out.len() >= MAX_LISTED_FILES {
            return;
        }
        let path = entry.path();
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => collect_files(base, &path, out),
            Ok(kind) if kind.is_file() => {
                if let Ok(relative) = path.strip_prefix(base) {
                    out.push(relative.display().to_string());
                }
            }
            _ => {}
        }
    }
}

/// Registers the read-only `load_skill` tool for `skills`; returns its ID, or `None` without skills.
pub fn register(registry: &mut Registry, skills: Vec<Skill>) -> ruza::Result<Option<String>> {
    if skills.is_empty() {
        return Ok(None);
    }
    // The version names the skill set, so a changed set registers a new tool version.
    let mut fingerprint = String::new();
    for skill in &skills {
        fingerprint.push_str(&format!(
            "{}\u{1f}{}\u{1e}",
            skill.name,
            skill.dir.display()
        ));
    }
    let version = format!(
        "{LOAD_SKILL_VERSION}-{:016x}",
        fnv1a(fingerprint.as_bytes())
    );
    let skills = std::sync::Arc::new(skills);
    registry.register_async_tool::<LoadSkill, String, _, _>(
        LOAD_SKILL_TOOL,
        version.clone(),
        false,
        move |_, input| {
            let skills = skills.clone();
            async move {
                tokio::task::spawn_blocking(move || load(&skills, &input.name))
                    .await
                    .map_err(|error| ruza::Error::Internal(error.to_string()))
            }
        },
    )?;
    registry.describe_tool(
        LOAD_SKILL_TOOL,
        &version,
        "Read the full instructions of a skill listed in your instructions, by name.",
    )?;
    registry.set_tool_read_only(LOAD_SKILL_TOOL, &version, true)?;
    Ok(Some(LOAD_SKILL_TOOL.to_owned()))
}

pub(crate) fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn skill(root: &Path, dir: &str, text: &str) {
        std::fs::create_dir_all(root.join(dir)).unwrap();
        std::fs::write(root.join(dir).join("SKILL.md"), text).unwrap();
    }

    #[test]
    fn discovery_listing_and_loading() {
        let project = tempfile::tempdir().unwrap();
        let home = tempfile::tempdir().unwrap();
        skill(
            project.path(),
            "notes",
            "---\nname: release-notes\ndescription: \"Write release notes.\"\n---\nUse the changelog.\n",
        );
        std::fs::write(project.path().join("notes/template.md"), "# Release").unwrap();
        skill(project.path(), "broken", "no front matter");
        skill(
            project.path(),
            "bad-name",
            "---\nname: bad name!\ndescription: x\n---\n",
        );
        // The project copy wins over the same name in the home directory.
        skill(
            home.path(),
            "notes",
            "---\nname: release-notes\ndescription: home copy\n---\n",
        );
        skill(
            home.path(),
            "triage",
            "---\nname: triage\ndescription: Sort new issues.\n---\nLabel them.\n",
        );
        let skills = discover(&[project.path().to_path_buf(), home.path().to_path_buf()]);
        let names: Vec<&str> = skills.iter().map(|skill| skill.name.as_str()).collect();
        assert_eq!(names, ["release-notes", "triage"]);
        assert_eq!(skills[0].description, "Write release notes.");
        let listing = instructions(&skills).unwrap();
        assert!(listing.contains("- release-notes: Write release notes."));
        assert!(listing.contains(LOAD_SKILL_TOOL));
        let loaded = load(&skills, "release-notes");
        assert!(loaded.contains("Use the changelog."));
        assert!(loaded.contains("- template.md"));
        assert!(load(&skills, "missing").contains("Available: release-notes, triage"));
        assert!(instructions(&[]).is_none());
    }
}
