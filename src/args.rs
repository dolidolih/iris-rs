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
    /// Parse a parameter string into quote-aware tokens (`"..."` and `'...'` supported).
    pub fn parse(input: &str) -> Self {
        let tokens = tokenize(input);
        Self {
            raw: input.to_owned(),
            tokens,
            cursor: 0,
        }
    }

    /// Empty argument list.
    pub fn empty() -> Self {
        Self {
            raw: String::new(),
            tokens: Vec::new(),
            cursor: 0,
        }
    }

    /// Raw unparsed input string.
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

    /// Return the remaining unconsumed portion of the original raw string (trimmed).
    pub fn rest(&self) -> &str {
        match self.tokens.get(self.cursor) {
            Some(tok) => self.raw[tok.start..].trim(),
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
            self.tokens.remove(self.cursor + rel_idx);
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
                self.tokens.remove(self.cursor + rel_idx);
                return Some(owned);
            }
            if tok.value == name && rel_idx + 1 < slice.len() {
                let abs = self.cursor + rel_idx;
                let val = self.tokens[abs + 1].value.clone();
                self.tokens.remove(abs + 1);
                self.tokens.remove(abs);
                return Some(val);
            }
        }
        None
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
    let bytes = input.as_bytes();
    let len = bytes.len();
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
        let first = input[i..].chars().next().unwrap();
        if first == '"' || first == '\'' {
            let quote = first;
            i += 1;
            let mut val = String::new();
            while i < len {
                let ch = input[i..].chars().next().unwrap();
                if ch == '\\' && i + 1 < len {
                    i += 1;
                    let esc = input[i..].chars().next().unwrap();
                    val.push(esc);
                    i += esc.len_utf8();
                } else if ch == quote {
                    i += 1;
                    break;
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
        } else {
            let mut val = String::new();
            while i < len {
                let ch = input[i..].chars().next().unwrap();
                if ch.is_whitespace() {
                    break;
                }
                val.push(ch);
                i += ch.len_utf8();
            }
            out.push(TokenSpan {
                value: val,
                start,
                end: i,
            });
        }
    }

    let _ = out.last().map(|t| t.end);
    out
}
