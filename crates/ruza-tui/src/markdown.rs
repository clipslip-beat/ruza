//! Lightweight Markdown styling for assistant replies, plus width-aware line wrapping.
//!
//! Only the constructs models use constantly are styled: fenced code, headings, lists, quotes,
//! inline code and bold. Everything else renders as plain text, which keeps streaming output stable
//! while a reply is still incomplete.

use ratatui::{
    style::{Color, Modifier, Style},
    text::{Line, Span},
};
use unicode_width::UnicodeWidthChar;

pub fn render(text: &str) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    let mut code_language: Option<String> = None;
    for raw in text.split('\n') {
        let trimmed = raw.trim_start();
        if trimmed.starts_with("```") {
            if code_language.is_some() {
                code_language = None;
            } else {
                let language = trimmed.trim_start_matches('`').trim();
                if !language.is_empty() {
                    lines.push(Line::from(Span::styled(
                        format!("  {language}"),
                        Style::default().fg(Color::DarkGray),
                    )));
                }
                let tag = language
                    .split_whitespace()
                    .next()
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                code_language = Some(tag);
            }
            continue;
        }
        if let Some(language) = &code_language {
            let style = if matches!(language.as_str(), "diff" | "patch") {
                diff_line_style(raw)
            } else {
                Style::default().fg(Color::Cyan)
            };
            lines.push(Line::from(Span::styled(format!("  {raw}"), style)));
            continue;
        }
        if let Some(heading) = heading(trimmed) {
            lines.push(Line::from(Span::styled(
                heading.to_owned(),
                Style::default().add_modifier(Modifier::BOLD),
            )));
            continue;
        }
        let indent = &raw[..raw.len() - trimmed.len()];
        if let Some(rest) = trimmed
            .strip_prefix("- ")
            .or_else(|| trimmed.strip_prefix("* "))
            .or_else(|| trimmed.strip_prefix("+ "))
        {
            let mut spans = vec![Span::raw(format!("{indent}• "))];
            spans.extend(inline(rest, Style::default()));
            lines.push(Line::from(spans));
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("> ") {
            let quote = Style::default()
                .fg(Color::DarkGray)
                .add_modifier(Modifier::ITALIC);
            let mut spans = vec![Span::styled("│ ", quote)];
            spans.extend(inline(rest, quote));
            lines.push(Line::from(spans));
            continue;
        }
        lines.push(Line::from(inline(raw, Style::default())));
    }
    lines
}

fn heading(line: &str) -> Option<&str> {
    let hashes = line.chars().take_while(|c| *c == '#').count();
    if (1..=6).contains(&hashes) && line[hashes..].starts_with(' ') {
        Some(line[hashes..].trim())
    } else {
        None
    }
}

fn diff_line_style(line: &str) -> Style {
    if line.starts_with("@@") {
        Style::default().fg(Color::Cyan)
    } else if line.starts_with('+') && !line.starts_with("+++") {
        Style::default().fg(Color::Green)
    } else if line.starts_with('-') && !line.starts_with("---") {
        Style::default().fg(Color::Red)
    } else if line.starts_with("+++")
        || line.starts_with("---")
        || line.starts_with("diff ")
        || line.starts_with("index ")
    {
        Style::default().fg(Color::DarkGray)
    } else {
        Style::default()
    }
}

/// Styles `inline code` and **bold** runs.
fn inline(text: &str, base: Style) -> Vec<Span<'static>> {
    let mut spans = Vec::new();
    let mut plain = String::new();
    let mut rest = text;
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix('`')
            && let Some(end) = after.find('`')
        {
            flush(&mut spans, &mut plain, base);
            spans.push(Span::styled(after[..end].to_owned(), base.fg(Color::Cyan)));
            rest = &after[end + 1..];
            continue;
        }
        if let Some(after) = rest.strip_prefix("**")
            && let Some(end) = after.find("**")
            && end > 0
        {
            flush(&mut spans, &mut plain, base);
            spans.push(Span::styled(
                after[..end].to_owned(),
                base.add_modifier(Modifier::BOLD),
            ));
            rest = &after[end + 2..];
            continue;
        }
        let mut chars = rest.chars();
        if let Some(c) = chars.next() {
            plain.push(c);
        }
        rest = chars.as_str();
    }
    flush(&mut spans, &mut plain, base);
    spans
}

fn flush(spans: &mut Vec<Span<'static>>, plain: &mut String, style: Style) {
    if !plain.is_empty() {
        spans.push(Span::styled(std::mem::take(plain), style));
    }
}

/// Wraps styled lines to `width` columns, breaking at spaces where possible.
///
/// Continuation lines repeat `indent` so blocks such as tool output stay aligned.
pub fn wrap(lines: Vec<Line<'static>>, width: usize, indent: &str) -> Vec<Line<'static>> {
    let width = width.max(8);
    let indent_width: usize = indent.chars().filter_map(UnicodeWidthChar::width).sum();
    let mut out = Vec::new();
    for line in lines {
        let mut current: Vec<Span<'static>> = Vec::new();
        let mut used = 0;
        for span in line.spans {
            let style = span.style;
            let mut buffer = String::new();
            for c in span.content.chars() {
                let w = c.width().unwrap_or(0);
                if used + w > width && used > indent_width {
                    // Prefer breaking at the last space in the pending text of this span.
                    let carry = match buffer.rfind(' ') {
                        Some(space) if space > 0 => {
                            let tail = buffer[space + 1..].to_owned();
                            buffer.truncate(space);
                            tail
                        }
                        _ => String::new(),
                    };
                    if !buffer.is_empty() {
                        current.push(Span::styled(std::mem::take(&mut buffer), style));
                    }
                    out.push(Line::from(std::mem::take(&mut current)));
                    current.push(Span::raw(indent.to_owned()));
                    used = indent_width
                        + carry
                            .chars()
                            .filter_map(UnicodeWidthChar::width)
                            .sum::<usize>();
                    buffer = carry;
                }
                buffer.push(c);
                used += w;
            }
            if !buffer.is_empty() {
                current.push(Span::styled(buffer, style));
            }
        }
        out.push(Line::from(current));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plain(lines: &[Line<'_>]) -> Vec<String> {
        lines
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect()
            })
            .collect()
    }

    #[test]
    fn styles_blocks_and_inline_runs() {
        let lines = render("# Title\n- item with `code`\n```rust\nfn main() {}\n```\n**bold** end");
        assert_eq!(
            plain(&lines),
            vec![
                "Title",
                "• item with code",
                "  rust",
                "  fn main() {}",
                "bold end"
            ]
        );
        assert_eq!(lines[1].spans[2].style.fg, Some(Color::Cyan));
        assert!(
            lines[4].spans[0]
                .style
                .add_modifier
                .contains(Modifier::BOLD)
        );
    }

    #[test]
    fn wraps_at_spaces_and_counts_wide_characters() {
        let wrapped = wrap(vec![Line::from("alpha beta gamma")], 11, "");
        assert_eq!(plain(&wrapped), vec!["alpha beta", "gamma"]);
        let wide = wrap(vec![Line::from("你好世界你好")], 8, "  ");
        assert_eq!(plain(&wide), vec!["你好世界", "  你好"]);
    }

    #[test]
    fn styles_diff_fenced_blocks() {
        let lines =
            render("```diff\n--- a/x.rs\n+++ b/x.rs\n@@ -1,2 +1,2 @@\n-old\n+new\n keep\n```");
        assert_eq!(lines[0].spans[0].style.fg, Some(Color::DarkGray));
        assert_eq!(lines[1].spans[0].style.fg, Some(Color::DarkGray));
        assert_eq!(lines[2].spans[0].style.fg, Some(Color::DarkGray));
        assert_eq!(lines[3].spans[0].style.fg, Some(Color::Cyan));
        assert_eq!(lines[4].spans[0].style.fg, Some(Color::Red));
        assert_eq!(lines[5].spans[0].style.fg, Some(Color::Green));
        assert_eq!(lines[6].spans[0].style.fg, None);
    }
}
