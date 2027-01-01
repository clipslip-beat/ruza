//! Prompts that people keep as files and send as slash commands.
//!
//! `review.md` becomes `/review`. The file may start with a small front matter block:
//!
//! ```text
//! ---
//! description: Review the staged changes
//! ---
//! Review the staged changes. Look at $ARGUMENTS first.
//! ```
//!
//! `$ARGUMENTS` stands for everything after the name, and `$1` to `$9` for single words, which may
//! be quoted. A prompt without any of them gets the arguments at its end.

use crate::app::SLASH_COMMANDS;
use std::path::PathBuf;

const MAX_PROMPT_BYTES: u64 = 64 * 1024;
const MAX_COMMANDS: usize = 200;

/// A prompt that a slash command sends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromptCommand {
    /// With the slash.
    pub name: String,
    pub help: String,
    text: String,
}

/// Reads the `*.md` files in each of `roots`. Commands of the program come first, and then those of
/// earlier directories, when two have the same name.
pub fn discover(roots: &[PathBuf]) -> Vec<PromptCommand> {
    let mut commands: Vec<PromptCommand> = Vec::new();
    for root in roots {
        let mut files: Vec<PathBuf> = std::fs::read_dir(root)
            .into_iter()
            .flatten()
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| path.extension().is_some_and(|it| it == "md"))
            .collect();
        files.sort();
        for path in files {
            let name = path.file_stem().and_then(|it| it.to_str());
            let Some(name) = name.filter(|name| is_name(name)) else {
                continue;
            };
            let name = format!("/{name}");
            let taken = SLASH_COMMANDS.iter().any(|it| it.name == name)
                || ["/exit", "/sessions"].contains(&name.as_str())
                || commands.iter().any(|it| it.name == name);
            let small = path
                .metadata()
                .is_ok_and(|it| it.is_file() && it.len() <= MAX_PROMPT_BYTES);
            if taken || !small || commands.len() == MAX_COMMANDS {
                continue;
            }
            let Ok(file) = std::fs::read_to_string(&path) else {
                continue;
            };
            let (help, text) = parse(&file);
            if !text.is_empty() {
                commands.push(PromptCommand { name, help, text });
            }
        }
    }
    commands
}

fn is_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|it| it.is_ascii_alphanumeric() || matches!(it, b'-' | b'_' | b'.'))
}

/// The help and the prompt of a file.
fn parse(file: &str) -> (String, String) {
    let file = file.replace("\r\n", "\n");
    let (front, text) = file
        .strip_prefix("---\n")
        .and_then(|rest| rest.split_once("\n---\n"))
        .unwrap_or(("", &file));
    let text = text.trim();
    let described = front
        .lines()
        .find_map(|line| line.strip_prefix("description:"))
        .map(|it| it.trim().trim_matches(['"', '\'']));
    let help = described
        .filter(|it| !it.is_empty())
        .or(text.lines().next())
        .unwrap_or_default();
    (help.chars().take(120).collect(), text.to_owned())
}

/// The prompt that a line such as `/review src` stands for.
pub fn expand(commands: &[PromptCommand], line: &str) -> Option<String> {
    let line = line.trim();
    let (name, arguments) = line.split_once(char::is_whitespace).unwrap_or((line, ""));
    let command = commands.iter().find(|it| it.name == name)?;
    Some(command.with(arguments.trim()))
}

impl PromptCommand {
    fn with(&self, arguments: &str) -> String {
        let words = words(arguments);
        let mut prompt = String::new();
        let mut rest = self.text.as_str();
        let mut used = false;
        // One pass, so that nothing in the arguments is replaced.
        while let Some(at) = rest.find('$') {
            prompt.push_str(&rest[..at]);
            rest = &rest[at..];
            let digit = rest[1..]
                .chars()
                .next()
                .and_then(|it| it.to_digit(10))
                .filter(|it| *it > 0);
            // `$10` is an amount and not the first argument.
            let single = !rest[1..]
                .chars()
                .nth(1)
                .is_some_and(|it| it.is_ascii_digit());
            if let Some(after) = rest.strip_prefix("$ARGUMENTS") {
                prompt.push_str(arguments);
                rest = after;
                used = true;
            } else if let Some(digit) = digit.filter(|_| single) {
                let word = words.get(digit as usize - 1);
                prompt.push_str(word.map_or("", String::as_str));
                rest = &rest[2..];
                used = true;
            } else {
                prompt.push('$');
                rest = &rest[1..];
            }
        }
        prompt.push_str(rest);
        if !used && !arguments.is_empty() {
            prompt.push_str("\n\n");
            prompt.push_str(arguments);
        }
        prompt
    }
}

/// Splits arguments at spaces outside of quotes. A quote inside a word, as in `doesn't`, is text.
fn words(arguments: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut rest = arguments.trim_start();
    while let Some(first) = rest.chars().next() {
        let quoted = ['"', '\'']
            .contains(&first)
            .then(|| rest[1..].split_once(first))
            .flatten()
            .filter(|(_, after)| after.is_empty() || after.starts_with(char::is_whitespace));
        let (word, after) =
            quoted.unwrap_or_else(|| rest.split_once(char::is_whitespace).unwrap_or((rest, "")));
        words.push(word.to_owned());
        rest = after.trim_start();
    }
    words
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(text: &str) -> PromptCommand {
        PromptCommand {
            name: "/x".into(),
            help: String::new(),
            text: text.into(),
        }
    }

    #[test]
    fn arguments_fill_their_places_once() {
        for (text, arguments, expected) in [
            ("Look at $ARGUMENTS.", "a b", "Look at a b."),
            ("$2 then $1", r#"one "two three""#, "two three then one"),
            ("$1|$2|", "it's $1", "it's|$1|"),
            ("No places", "", "No places"),
            ("No places", "extra", "No places\n\nextra"),
            ("Costs $10 or $x or $", "", "Costs $10 or $x or $"),
            ("[$1]", "", "[]"),
            ("[$1]", r#""open"#, r#"["open]"#),
            ("$1ä", "ö", "öä"),
        ] {
            assert_eq!(command(text).with(arguments), expected, "{text}");
        }
    }

    #[test]
    fn files_become_commands_and_do_not_replace_others() {
        let dir = tempfile::tempdir().unwrap();
        let roots = [dir.path().join("project"), dir.path().join("home")];
        for root in &roots {
            std::fs::create_dir(root).unwrap();
        }
        let write = |root: usize, name: &str, text: &str| {
            std::fs::write(roots[root].join(name), text).unwrap();
        };
        write(
            0,
            "review.md",
            "---\r\ndescription: \"Review it\"\r\n---\r\nReview $1.\r\n",
        );
        write(1, "review.md", "Another");
        write(1, "plan.md", "Make a plan.\nThen stop.");
        for name in ["help.md", "exit.md", "two words.md", "notes.txt"] {
            write(1, name, "text");
        }
        write(1, "empty.md", "---\ndescription: x\n---\n");
        write(1, "large.md", &"x".repeat(MAX_PROMPT_BYTES as usize + 1));
        let commands = discover(&roots);
        let listed: Vec<_> = commands
            .iter()
            .map(|it| (it.name.as_str(), it.help.as_str()))
            .collect();
        assert_eq!(
            listed,
            [("/review", "Review it"), ("/plan", "Make a plan.")]
        );
        let expanded = expand(&commands, "/review  main.rs ");
        assert_eq!(expanded.as_deref(), Some("Review main.rs."));
        assert_eq!(expand(&commands, "/reviews"), None);
        assert_eq!(expand(&commands, "/usr/bin is a directory"), None);
        assert!(discover(&[dir.path().join("missing")]).is_empty());
    }
}
