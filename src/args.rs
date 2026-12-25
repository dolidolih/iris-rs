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
    #[allow(clippy::should_implement_trait)]
    pub fn next<T>(&mut self) -> Result<Option<T>>
    where
        T: FromStr,
        T::Err: std::fmt::Display,
    {
        let Some(tok) = self.next_str() else {
            return Ok(None);
        };
        let parsed = tok.parse::<T>().map_err(|e| {
            Error::InvalidInput(format!("인자 '{tok}'을(를) 파싱할 수 없습니다: {e}"))
        })?;
        Ok(Some(parsed))
    }

    /// Consume and parse a required typed argument, failing with [`Error::InvalidInput`] if absent or invalid.
    pub fn require<T>(&mut self, name: &str) -> Result<T>
    where
        T: FromStr,
        T::Err: std::fmt::Display,
    {
        let tok = self.require_str(name)?;
        tok.parse::<T>().map_err(|e| {
            Error::InvalidInput(format!(
                "인자 `<{name}>`의 값 '{tok}'이(가) 올바르지 않습니다: {e}"
            ))
        })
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

    /// Check for and remove a boolean flag (e.g. `"--all"` or `"-v"`) anywhere in remaining tokens.
    pub fn take_flag(&mut self, flag: &str) -> bool {
        if let Some(rel_idx) = self.tokens[self.cursor..]
            .iter()
            .position(|t| t.value == flag)
        {
            self.remove_token_range(self.cursor + rel_idx, 1);
            true
        } else {
            false
        }
    }

    /// Extract and remove a `--key value` or `--key=value` option anywhere in remaining tokens.
    pub fn take_option(&mut self, name: &str) -> Option<String> {
        let eq_prefix = format!("{name}=");
        let slice = &self.tokens[self.cursor..];
        for (rel_idx, tok) in slice.iter().enumerate() {
            if let Some(val) = tok.value.strip_prefix(&eq_prefix) {
                let owned = val.to_owned();
                self.remove_token_range(self.cursor + rel_idx, 1);
                return Some(owned);
            }
            if tok.value == name && rel_idx + 1 < slice.len() {
                let abs = self.cursor + rel_idx;
                let val = self.tokens[abs + 1].value.clone();
                self.remove_token_range(abs, 2);
                return Some(val);
            }
        }
        None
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
        while i < len {
            let ch = input[i..].chars().next().unwrap();
            if ch.is_whitespace() {
                break;
            }
            if ch == '"' || ch == '\'' {
                let quote = ch;
                i += 1;
                while i < len {
                    let qch = input[i..].chars().next().unwrap();
                    if qch == '\\' && i + 1 < len {
                        i += 1;
                        let esc = input[i..].chars().next().unwrap();
                        val.push(esc);
                        i += esc.len_utf8();
                    } else if qch == quote {
                        i += 1;
                        break;
                    } else {
                        val.push(qch);
                        i += qch.len_utf8();
                    }
                }
            } else {
                val.push(ch);
                i += ch.len_utf8();
            }
        }

        out.push(TokenSpan {
            value: val,
            start,
            end: i,
        });
    }

    out
}
