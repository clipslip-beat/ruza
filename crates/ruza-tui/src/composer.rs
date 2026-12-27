//! Multi-line prompt editor with a character cursor and submission history.

/// Text being composed, with the cursor stored as a character index.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Composer {
    text: String,
    cursor: usize,
    history: Vec<String>,
    /// Position while browsing history; `None` means editing a fresh draft.
    browsing: Option<usize>,
    draft: String,
}

impl Composer {
    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn cursor(&self) -> usize {
        self.cursor
    }

    pub fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    pub fn set(&mut self, text: impl Into<String>) {
        self.text = text.into();
        self.cursor = self.len();
        self.browsing = None;
    }

    pub fn clear(&mut self) {
        self.set(String::new());
    }

    /// Takes the text for submission and records it in history.
    pub fn submit(&mut self) -> String {
        let text = std::mem::take(&mut self.text);
        self.cursor = 0;
        self.browsing = None;
        if !text.trim().is_empty() && self.history.last() != Some(&text) {
            self.history.push(text.clone());
        }
        text
    }

    pub fn insert(&mut self, text: &str) {
        let at = self.byte(self.cursor);
        // Normalize pasted Windows line endings and tabs so the cursor math stays simple.
        let clean = text
            .replace("\r\n", "\n")
            .replace('\r', "\n")
            .replace('\t', "    ");
        self.text.insert_str(at, &clean);
        self.cursor += clean.chars().count();
        self.browsing = None;
    }

    pub fn backspace(&mut self) {
        if self.cursor == 0 {
            return;
        }
        let end = self.byte(self.cursor);
        let start = self.byte(self.cursor - 1);
        self.text.replace_range(start..end, "");
        self.cursor -= 1;
        self.browsing = None;
    }

    pub fn delete(&mut self) {
        if self.cursor >= self.len() {
            return;
        }
        let start = self.byte(self.cursor);
        let end = self.byte(self.cursor + 1);
        self.text.replace_range(start..end, "");
        self.browsing = None;
    }

    /// Deletes the word before the cursor (Ctrl+W).
    pub fn delete_word(&mut self) {
        let chars: Vec<char> = self.text.chars().collect();
        let mut start = self.cursor;
        while start > 0 && chars[start - 1].is_whitespace() {
            start -= 1;
        }
        while start > 0 && !chars[start - 1].is_whitespace() {
            start -= 1;
        }
        let (from, to) = (self.byte(start), self.byte(self.cursor));
        self.text.replace_range(from..to, "");
        self.cursor = start;
        self.browsing = None;
    }

    /// Deletes from the start of the current line to the cursor (Ctrl+U).
    pub fn delete_to_line_start(&mut self) {
        let start = self.line_start(self.cursor);
        let (from, to) = (self.byte(start), self.byte(self.cursor));
        self.text.replace_range(from..to, "");
        self.cursor = start;
        self.browsing = None;
    }

    /// Deletes from the cursor to the end of the current line, or joins the next line when already
    /// at a line break (Ctrl+K).
    pub fn kill_to_line_end(&mut self) {
        let chars: Vec<char> = self.text.chars().collect();
        if self.cursor >= chars.len() {
            return;
        }
        let mut end = self.cursor;
        while end < chars.len() && chars[end] != '\n' {
            end += 1;
        }
        if end == self.cursor && chars[self.cursor] == '\n' {
            end += 1;
        }
        let (from, to) = (self.byte(self.cursor), self.byte(end));
        self.text.replace_range(from..to, "");
        self.browsing = None;
    }

    /// Moves to the start of the previous word (Alt+Left, Ctrl+Left, Alt+B).
    pub fn move_word_left(&mut self) {
        let chars: Vec<char> = self.text.chars().collect();
        let mut at = self.cursor.min(chars.len());
        while at > 0 && !is_word_char(chars[at - 1]) {
            at -= 1;
        }
        while at > 0 && is_word_char(chars[at - 1]) {
            at -= 1;
        }
        self.cursor = at;
    }

    /// Moves to the end of the next word (Alt+Right, Ctrl+Right, Alt+F).
    pub fn move_word_right(&mut self) {
        let chars: Vec<char> = self.text.chars().collect();
        let len = chars.len();
        let mut at = self.cursor.min(len);
        while at < len && !is_word_char(chars[at]) {
            at += 1;
        }
        while at < len && is_word_char(chars[at]) {
            at += 1;
        }
        self.cursor = at;
    }

    pub fn left(&mut self) {
        self.cursor = self.cursor.saturating_sub(1);
    }

    pub fn right(&mut self) {
        self.cursor = (self.cursor + 1).min(self.len());
    }

    pub fn home(&mut self) {
        self.cursor = self.line_start(self.cursor);
    }

    pub fn end(&mut self) {
        let chars: Vec<char> = self.text.chars().collect();
        let mut at = self.cursor;
        while at < chars.len() && chars[at] != '\n' {
            at += 1;
        }
        self.cursor = at;
    }

    /// Moves up a line, or to older history when already on the first line.
    pub fn up(&mut self) {
        let (row, column) = self.position();
        if row > 0 {
            self.move_to(row - 1, column);
            return;
        }
        if self.history.is_empty() {
            return;
        }
        let next = match self.browsing {
            None => {
                self.draft = self.text.clone();
                self.history.len() - 1
            }
            Some(0) => return,
            Some(index) => index - 1,
        };
        self.browsing = Some(next);
        self.text = self.history[next].clone();
        self.cursor = self.len();
    }

    /// Moves down a line, or to newer history when already on the last line.
    pub fn down(&mut self) {
        let (row, column) = self.position();
        if row + 1 < self.text.split('\n').count() {
            self.move_to(row + 1, column);
            return;
        }
        let Some(index) = self.browsing else {
            return;
        };
        if index + 1 < self.history.len() {
            self.browsing = Some(index + 1);
            self.text = self.history[index + 1].clone();
        } else {
            self.browsing = None;
            self.text = std::mem::take(&mut self.draft);
        }
        self.cursor = self.len();
    }

    /// Row and column (in characters) of the cursor.
    pub fn position(&self) -> (usize, usize) {
        let before: String = self.text.chars().take(self.cursor).collect();
        let row = before.matches('\n').count();
        let column = before
            .rsplit('\n')
            .next()
            .map_or(0, |line| line.chars().count());
        (row, column)
    }

    fn move_to(&mut self, row: usize, column: usize) {
        let mut index = 0;
        for (current, line) in self.text.split('\n').enumerate() {
            let width = line.chars().count();
            if current == row {
                self.cursor = index + column.min(width);
                return;
            }
            index += width + 1;
        }
    }

    fn line_start(&self, cursor: usize) -> usize {
        let chars: Vec<char> = self.text.chars().collect();
        let mut at = cursor;
        while at > 0 && chars[at - 1] != '\n' {
            at -= 1;
        }
        at
    }

    fn len(&self) -> usize {
        self.text.chars().count()
    }

    fn byte(&self, index: usize) -> usize {
        self.text
            .char_indices()
            .nth(index)
            .map_or(self.text.len(), |(byte, _)| byte)
    }
}

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edits_unicode_and_moves_between_lines() {
        let mut composer = Composer::default();
        composer.insert("héllo\nwörld");
        assert_eq!(composer.position(), (1, 5));
        composer.up();
        assert_eq!(composer.position(), (0, 5));
        composer.backspace();
        assert_eq!(composer.text(), "héll\nwörld");
        composer.home();
        composer.insert("> ");
        assert_eq!(composer.text(), "> héll\nwörld");
        composer.end();
        composer.delete_word();
        assert_eq!(composer.text(), "> \nwörld");
    }

    #[test]
    fn history_round_trips_the_draft() {
        let mut composer = Composer::default();
        composer.insert("first");
        assert_eq!(composer.submit(), "first");
        composer.insert("second");
        composer.submit();
        composer.insert("draft");
        composer.up();
        assert_eq!(composer.text(), "second");
        composer.up();
        assert_eq!(composer.text(), "first");
        composer.down();
        composer.down();
        assert_eq!(composer.text(), "draft");
    }

    #[test]
    fn paste_normalizes_line_endings() {
        let mut composer = Composer::default();
        composer.insert("a\r\nb\tc");
        assert_eq!(composer.text(), "a\nb    c");
    }

    #[test]
    fn jumps_words_and_kills_to_line_end() {
        let mut composer = Composer::default();
        composer.insert("  foo::bar baz_qux\nsecond line");
        composer.home();
        assert_eq!(composer.position(), (1, 0));
        composer.move_word_right();
        assert_eq!(composer.position(), (1, 6));
        composer.up();
        composer.end();
        composer.move_word_left();
        assert_eq!(composer.cursor(), 11);
        composer.move_word_left();
        assert_eq!(composer.cursor(), 7);
        composer.kill_to_line_end();
        assert_eq!(composer.text(), "  foo::\nsecond line");
        composer.kill_to_line_end();
        assert_eq!(composer.text(), "  foo::second line");
    }
}
