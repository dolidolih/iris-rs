//! Quote-aware typed argument parser inspired by modern Discord bot frameworks (`serenity` / `poise`).
//!
//! # Example
//! ```rust
//! use iris_rs::Args;
//!
//! let mut args = Args::parse(r#"--urgent "팀 회의 준비" 30"#);
//! assert!(args.take_flag("--urgent"));
//! assert_eq!(args.next_str(), Some("팀 회의 준비".to_string()));
//! assert_eq!(args.next::<u32>().unwrap(), Some(30));
//! ```

use std::str::FromStr;

use crate::error::{Error, Result};

/// Quote-aware argument cursor for command parameters.
#[derive(Debug, Clone)]
pub struct Args {
    raw: String,
    effective_raw: String,
    tokens: Vec<TokenSpan>,
    cursor: usize,
}

#[derive(Debug, Clone)]
struct TokenSpan {
    value: String,
    start: usize,
    end: usize,
    quoted: bool,
}

impl Args {
    /// Parse a parameter string into quote-aware tokens (`"..."` and `'...'` supported,
    /// including embedded quotes such as `--tag="work item"`).
    pub fn parse(input: &str) -> Self {
        let tokens = tokenize(input);
        Self {
            raw: input.to_owned(),
            effective_raw: input.to_owned(),
            tokens,
            cursor: 0,
        }
    }

    /// Empty argument list.
    pub fn empty() -> Self {
        Self {
            raw: String::new(),
            effective_raw: String::new(),
            tokens: Vec::new(),
            cursor: 0,
        }
    }

    /// Raw unparsed input string (unmodified by `take_flag` / `take_option`).
    pub fn raw(&self) -> &str {
        &self.raw
    }

    /// Number of remaining unread tokens.
    pub fn len(&self) -> usize {
        self.tokens.len().saturating_sub(self.cursor)
    }

    /// Whether no unread tokens remain.
    pub fn is_empty(&self) -> bool {
        self.cursor >= self.tokens.len()
    }

    /// Peek at the next token without advancing.
    pub fn peek(&self) -> Option<&str> {
        self.tokens.get(self.cursor).map(|t| t.value.as_str())
    }

    /// Consume the next token as a `String`.
    pub fn next_str(&mut self) -> Option<String> {
        let tok = self.tokens.get(self.cursor)?.value.clone();
        self.cursor += 1;
        Some(tok)
    }

    /// Consume the next token or return [`Error::InvalidInput`] with a helpful usage hint.
    pub fn require_str(&mut self, name: &str) -> Result<String> {
        self.next_str()
            .ok_or_else(|| Error::InvalidInput(format!("필수 인자 `<{name}>`가 누락되었습니다.")))
    }

    /// Consume and parse the next token into any `FromStr` type (`i64`, `u32`, `f64`, `bool`, etc.).
    ///
    /// Does not advance the cursor if parsing fails, allowing callers to probe optional typed arguments.
    #[allow(clippy::should_implement_trait)]
    pub fn next<T>(&mut self) -> Result<Option<T>>
    where
        T: FromStr,
        T::Err: std::fmt::Display,
    {
        let Some(tok) = self.tokens.get(self.cursor) else {
            return Ok(None);
        };
        let parsed = tok.value.parse::<T>().map_err(|e| {
            Error::InvalidInput(format!(
                "인자 '{}'을(를) 파싱할 수 없습니다: {e}",
                tok.value
            ))
        })?;
        self.cursor += 1;
        Ok(Some(parsed))
    }

    /// Consume and parse a required typed argument, failing with [`Error::InvalidInput`] if absent or invalid.
    ///
    /// Does not advance the cursor if parsing fails.
    pub fn require<T>(&mut self, name: &str) -> Result<T>
    where
        T: FromStr,
        T::Err: std::fmt::Display,
    {
        let Some(tok) = self.tokens.get(self.cursor) else {
            return Err(Error::InvalidInput(format!(
                "필수 인자 `<{name}>`가 누락되었습니다."
            )));
        };
        let parsed = tok.value.parse::<T>().map_err(|e| {
            Error::InvalidInput(format!(
                "인자 `<{name}>`의 값 '{}'이(가) 올바르지 않습니다: {e}",
                tok.value
            ))
        })?;
        self.cursor += 1;
        Ok(parsed)
    }

    /// Return the remaining unconsumed portion of the input string (trimmed),
    /// excluding any flags/options already removed via [`Args::take_flag`] or [`Args::take_option`].
    pub fn rest(&self) -> &str {
        match self.tokens.get(self.cursor) {
            Some(tok) => self.effective_raw[tok.start..].trim(),
            None => "",
        }
    }

    /// Consume all remaining tokens as a `Vec<String>`.
    pub fn rest_vec(&mut self) -> Vec<String> {
        let out = self.tokens[self.cursor..]
            .iter()
            .map(|t| t.value.clone())
            .collect();
        self.cursor = self.tokens.len();
        out
    }

    /// Check for and remove all occurrences of a boolean flag (e.g. `"--all"` or `"-v"`) anywhere
    /// in remaining tokens.
    ///
    /// Quoted literal tokens (such as `"--all"`) are never treated as flags.
    pub fn take_flag(&mut self, flag: &str) -> bool {
        let mut found = false;
        while let Some(rel_idx) = self.tokens[self.cursor..]
            .iter()
            .position(|t| !t.quoted && t.value == flag)
        {
            self.remove_token_range(self.cursor + rel_idx, 1);
            found = true;
        }
        found
    }

    /// Extract and remove all occurrences of a `--key value` or `--key=value` option anywhere
    /// in remaining tokens, returning the last value if specified multiple times.
    ///
    /// Quoted literal tokens (such as `"--key"` or `"--key=value"`) are never treated as options.
    pub fn take_option(&mut self, name: &str) -> Option<String> {
        let mut last_val = None;
        while let Some((abs, count, val)) = self.find_option(name) {
            self.remove_token_range(abs, count);
            last_val = Some(val);
        }
        last_val
    }

    /// Extract, remove, and parse a `--key value` or `--key=value` option into `T`
    /// (last occurrence wins if repeated).
    ///
    /// Returns `Ok(None)` if absent, or `Err(Error::InvalidInput)` if present without a value
    /// or with an unparseable value (without removing any tokens on failure).
    pub fn take_option_as<T>(&mut self, name: &str) -> Result<Option<T>>
    where
        T: FromStr,
        T::Err: std::fmt::Display,
    {
        let occurrences = self.find_all_options(name)?;
        let Some((_, _, last_raw)) = occurrences.last() else {
            return Ok(None);
        };
        let parsed = last_raw.parse::<T>().map_err(|e| {
            Error::InvalidInput(format!(
                "옵션 `{name}`의 값 '{last_raw}'이(가) 올바르지 않습니다: {e}"
            ))
        })?;
        // Remove in reverse order so earlier indices stay valid.
        for &(abs, count, _) in occurrences.iter().rev() {
            self.remove_token_range(abs, count);
        }
        Ok(Some(parsed))
    }

    fn find_option(&self, name: &str) -> Option<(usize, usize, String)> {
        let eq_prefix = format!("{name}=");
        let slice = &self.tokens[self.cursor..];
        for (rel_idx, tok) in slice.iter().enumerate() {
            if tok.quoted {
                continue;
            }
            if let Some(val) = tok.value.strip_prefix(&eq_prefix) {
                return Some((self.cursor + rel_idx, 1, val.to_owned()));
            }
            if tok.value == name && rel_idx + 1 < slice.len() {
                let abs = self.cursor + rel_idx;
                let val = self.tokens[abs + 1].value.clone();
                return Some((abs, 2, val));
            }
        }
        None
    }

    fn find_all_options(&self, name: &str) -> Result<Vec<(usize, usize, String)>> {
        let eq_prefix = format!("{name}=");
        let slice = &self.tokens[self.cursor..];
        let mut out = Vec::new();
        let mut rel_idx = 0;
        while rel_idx < slice.len() {
            let tok = &slice[rel_idx];
            if !tok.quoted {
                if let Some(val) = tok.value.strip_prefix(&eq_prefix) {
                    out.push((self.cursor + rel_idx, 1, val.to_owned()));
                    rel_idx += 1;
                    continue;
                }
                if tok.value == name {
                    if rel_idx + 1 < slice.len() {
                        let abs = self.cursor + rel_idx;
                        let val = self.tokens[abs + 1].value.clone();
                        out.push((abs, 2, val));
                        rel_idx += 2;
                        continue;
                    }
                    return Err(Error::InvalidInput(format!(
                        "옵션 `{name}`에 값이 필요합니다."
                    )));
                }
            }
            rel_idx += 1;
        }
        Ok(out)
    }

    /// Remove `count` contiguous tokens starting at `start_idx` and splice their span out of
    /// `effective_raw` so subsequent calls to `rest()` stay accurate and cleanly spaced.
    fn remove_token_range(&mut self, start_idx: usize, count: usize) {
        let end_idx = start_idx + count - 1;
        let mut span_start = self.tokens[start_idx].start;
        let mut span_end = self.tokens[end_idx].end;

        if let Some(next_tok) = self.tokens.get(end_idx + 1) {
            // Consume trailing whitespace up to the next token (keeping any preceding separator).
            span_end = next_tok.start;
        } else if start_idx > 0 {
            // Removing the last token(s): consume leading whitespace back to the previous token.
            span_start = self.tokens[start_idx - 1].end;
        } else {
            span_start = 0;
            span_end = self.effective_raw.len();
        }

        let removed_len = span_end.saturating_sub(span_start);
        self.effective_raw.replace_range(span_start..span_end, "");
        self.tokens.drain(start_idx..=end_idx);
        for tok in &mut self.tokens[start_idx..] {
            tok.start = tok.start.saturating_sub(removed_len);
            tok.end = tok.end.saturating_sub(removed_len);
        }
    }

    /// Slice of all remaining token strings.
    pub fn to_vec(&self) -> Vec<&str> {
        self.tokens[self.cursor..]
            .iter()
            .map(|t| t.value.as_str())
            .collect()
    }
}

fn tokenize(input: &str) -> Vec<TokenSpan> {
    let mut out = Vec::new();
    let len = input.len();
    let mut i = 0;

    while i < len {
        // Skip whitespace
        while i < len {
            let ch = input[i..].chars().next().unwrap();
            if ch.is_whitespace() {
                i += ch.len_utf8();
            } else {
                break;
            }
        }
        if i >= len {
            break;
        }

        let start = i;
        let mut val = String::new();
        let mut quoted = false;
        let mut prev_char: Option<char> = None;
        while i < len {
            let ch = input[i..].chars().next().unwrap();
            if ch.is_whitespace() {
                break;
            }
            let can_open_quote = i == start || prev_char == Some('=');
            if (ch == '"' || ch == '\'') && can_open_quote {
                if i == start {
                    quoted = true;
                }
                let quote = ch;
                i += 1;
                while i < len {
                    let qch = input[i..].chars().next().unwrap();
                    if quote == '"' && qch == '\\' && i + 1 < len {
                        i += 1;
                        let esc = input[i..].chars().next().unwrap();
                        match esc {
                            'n' => val.push('\n'),
                            't' => val.push('\t'),
                            'r' => val.push('\r'),
                            '\\' => val.push('\\'),
                            '"' => val.push('"'),
                            other => {
                                val.push('\\');
                                val.push(other);
                            }
                        }
                        i += esc.len_utf8();
                    } else if qch == quote {
                        i += 1;
                        break;
                    } else {
                        val.push(qch);
                        i += qch.len_utf8();
                    }
                }
                prev_char = None;
            } else {
                val.push(ch);
                i += ch.len_utf8();
                prev_char = Some(ch);
            }
        }

        out.push(TokenSpan {
            value: val,
            start,
            end: i,
            quoted,
        });
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_apostrophes_quoted_flags_cursor_rollback_and_take_option_as() {
        // Apostrophes inside words must NOT open quote mode.
        let mut a = Args::parse("don't forget Alice's report --urgent");
        assert!(a.take_flag("--urgent"));
        assert_eq!(a.to_vec(), vec!["don't", "forget", "Alice's", "report"]);
        assert_eq!(a.rest(), "don't forget Alice's report");

        // Quoted literals like `"--all"` or `"--limit=5"` must NOT be stripped as flags/options.
        let mut q = Args::parse(r#""--all" "--limit=5" --limit=10 echo"#);
        assert!(!q.take_flag("--all"));
        assert_eq!(q.take_option_as::<u32>("--limit").unwrap(), Some(10));
        assert_eq!(q.next_str().as_deref(), Some("--all"));
        assert_eq!(q.next_str().as_deref(), Some("--limit=5"));
        assert_eq!(q.next_str().as_deref(), Some("echo"));

        // `next::<T>()` must NOT advance cursor on parse error.
        let mut probe = Args::parse("hello 42");
        assert!(probe.next::<u32>().is_err());
        assert_eq!(probe.peek(), Some("hello"));
        assert_eq!(probe.next_str().as_deref(), Some("hello"));
        assert_eq!(probe.next::<u32>().unwrap(), Some(42));

        // `take_option_as` returns InvalidInput on bad value without removing the option.
        let mut bad = Args::parse("--count=abc rest");
        assert!(matches!(
            bad.take_option_as::<u32>("--count"),
            Err(Error::InvalidInput(_))
        ));
        assert_eq!(bad.take_option("--count").as_deref(), Some("abc"));
        assert_eq!(bad.rest(), "rest");
    }
}
