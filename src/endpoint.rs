//! Iris server endpoint parsing and normalization.
//!
//! Accepts bare `IP:PORT` (like `irispy-client`, e.g. `"172.30.10.66:3000"`),
//! hostnames (`"localhost:3000"`, `"iris.local:3000"`), or full `http://`,
//! `https://`, `ws://`, `wss://` URLs.

use std::fmt;
use std::path::Path;
use std::str::FromStr;

use url::Url;

use crate::error::{Error, Result};

/// Normalized Iris server endpoint providing both HTTP and WebSocket base URLs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IrisEndpoint {
    /// Normalized `host:port` (or `host` if default scheme port), matching `Bot.iris_url` in `irispy-client`.
    authority: String,
    /// HTTP base URL without trailing slash (e.g. `http://127.0.0.1:3000`).
    http_base: String,
    /// WebSocket endpoint URL (e.g. `ws://127.0.0.1:3000/ws`).
    ws_url: String,
    /// Whether TLS (`https` / `wss`) was requested.
    secure: bool,
}

impl IrisEndpoint {
    /// Parse an Iris server address.
    ///
    /// # Examples
    /// ```
    /// use iris_rs::IrisEndpoint;
    ///
    /// let ep = IrisEndpoint::parse("127.0.0.1:3000").unwrap();
    /// assert_eq!(ep.authority(), "127.0.0.1:3000");
    /// assert_eq!(ep.http_base(), "http://127.0.0.1:3000");
    /// assert_eq!(ep.ws_url(), "ws://127.0.0.1:3000/ws");
    ///
    /// let ep2 = IrisEndpoint::parse("https://iris.example.com:8443/").unwrap();
    /// assert_eq!(ep2.http_base(), "https://iris.example.com:8443");
    /// assert_eq!(ep2.ws_url(), "wss://iris.example.com:8443/ws");
    /// ```
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim().trim_end_matches('/');
        if trimmed.is_empty() {
            return Err(Error::InvalidEndpoint {
                endpoint: raw.to_string(),
                reason: "endpoint must not be empty (expected e.g. '127.0.0.1:3000')".into(),
            });
        }

        let (has_scheme, secure, parse_target) = if let Some(idx) = trimmed.find("://") {
            let scheme = &trimmed[..idx];
            let rest = &trimmed[idx + 3..];
            match scheme.to_ascii_lowercase().as_str() {
                "https" | "wss" => (true, true, format!("https://{rest}")),
                "http" | "ws" => (true, false, format!("http://{rest}")),
                _ => {
                    return Err(Error::InvalidEndpoint {
                        endpoint: raw.to_string(),
                        reason:
                            "unsupported URL scheme (use http, https, ws, wss, or bare host:port)"
                                .into(),
                    });
                }
            }
        } else {
            (false, false, format!("http://{trimmed}"))
        };

        let raw_authority = if has_scheme {
            ""
        } else {
            trimmed.split(['/', '?', '#']).next().unwrap_or("")
        };
        let bare_has_explicit_port = !has_scheme && has_explicit_port(raw_authority);

        let parsed = Url::parse(&parse_target).map_err(|e| Error::InvalidEndpoint {
            endpoint: raw.to_string(),
            reason: e.to_string(),
        })?;

        let host = parsed.host_str().ok_or_else(|| Error::InvalidEndpoint {
            endpoint: raw.to_string(),
            reason: "missing host".into(),
        })?;

        let port = parsed.port().or_else(|| {
            if bare_has_explicit_port {
                parsed.port_or_known_default()
            } else {
                None
            }
        });
        if !has_scheme && port.is_none() {
            return Err(Error::InvalidEndpoint {
                endpoint: raw.to_string(),
                reason: "bare Iris endpoint must include a port, e.g. '172.30.10.66:3000'".into(),
            });
        }

        let path = parsed.path().trim_end_matches('/');
        let base_path = path.strip_suffix("/ws").unwrap_or(path);

        let authority = match port {
            Some(p) => format!("{host}:{p}"),
            None => host.to_string(),
        };

        let http_scheme = if secure { "https" } else { "http" };
        let ws_scheme = if secure { "wss" } else { "ws" };

        let http_base = format!("{http_scheme}://{authority}{base_path}");
        let ws_url = format!("{ws_scheme}://{authority}{base_path}/ws");

        Ok(Self {
            authority,
            http_base,
            ws_url,
            secure,
        })
    }

    /// Normalized `host:port` string (equivalent to `bot.iris_url` in `irispy-client`).
    pub fn authority(&self) -> &str {
        &self.authority
    }

    /// HTTP base URL without trailing slash (e.g. `http://127.0.0.1:3000`).
    pub fn http_base(&self) -> &str {
        &self.http_base
    }

    /// Full WebSocket URL (e.g. `ws://127.0.0.1:3000/ws`).
    pub fn ws_url(&self) -> &str {
        &self.ws_url
    }

    /// Whether TLS (`https`/`wss`) is enabled.
    pub fn is_secure(&self) -> bool {
        self.secure
    }

    /// Build a full HTTP URL for an API path (with or without leading `/`).
    pub fn url(&self, path: &str) -> String {
        if path.starts_with('/') {
            format!("{}{}", self.http_base, path)
        } else {
            format!("{}/{}", self.http_base, path)
        }
    }
}

impl fmt::Display for IrisEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.authority)
    }
}

impl FromStr for IrisEndpoint {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

impl TryFrom<&str> for IrisEndpoint {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

impl TryFrom<String> for IrisEndpoint {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        Self::parse(&value)
    }
}

fn has_explicit_port(raw_authority: &str) -> bool {
    let host_port = raw_authority
        .rsplit_once('@')
        .map(|(_, hp)| hp)
        .unwrap_or(raw_authority);
    if let Some(after_bracket) = host_port.strip_prefix('[') {
        after_bracket.split_once(']').is_some_and(|(_, tail)| {
            tail.strip_prefix(':')
                .is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
        })
    } else {
        host_port
            .rsplit_once(':')
            .is_some_and(|(_, p)| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
    }
}

/// Read a single key from a `.env` file in the current working directory.
///
/// Supports optional `export KEY=VALUE` prefixes, single/double quotes (with common escape
/// sequences in double quotes), and inline `#` comments on unquoted values.
pub fn read_dotenv_key(key: &str) -> Option<String> {
    read_dotenv_key_from(Path::new(".env"), key)
}

/// Read a single key from a specific `.env` file path.
pub(crate) fn read_dotenv_key_from(path: &Path, key: &str) -> Option<String> {
    let content = std::fs::read_to_string(path).ok()?;
    parse_dotenv_key(&content, key)
}

pub(crate) fn parse_dotenv_key(content: &str, key: &str) -> Option<String> {
    let mut found: Option<String> = None;
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let body = trimmed
            .strip_prefix("export")
            .filter(|rest| rest.starts_with(char::is_whitespace))
            .map(str::trim_start)
            .unwrap_or(trimmed);
        let Some((k, raw_val)) = body.split_once('=') else {
            continue;
        };
        if k.trim() != key {
            continue;
        }
        let parsed = parse_dotenv_value(raw_val.trim());
        found = if parsed.is_empty() {
            None
        } else {
            Some(parsed)
        };
    }
    found
}

fn parse_dotenv_value(val: &str) -> String {
    if let Some(rest) = val.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = rest.chars();
        while let Some(ch) = chars.next() {
            match ch {
                '\\' => match chars.next() {
                    Some('n') => out.push('\n'),
                    Some('r') => out.push('\r'),
                    Some('t') => out.push('\t'),
                    Some(other) => out.push(other),
                    None => break,
                },
                '"' => break,
                other => out.push(other),
            }
        }
        out
    } else if let Some(rest) = val.strip_prefix('\'') {
        match rest.split_once('\'') {
            Some((inner, _)) => inner.to_owned(),
            None => rest.to_owned(),
        }
    } else {
        let mut prev_ws = true;
        for (idx, ch) in val.char_indices() {
            if ch == '#' && prev_ws {
                return val[..idx].trim_end().to_owned();
            }
            prev_ws = ch.is_whitespace();
        }
        val.trim_end().to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_endpoint_bare_port_80_uppercase_and_subpath_ws() {
        let ep80 = IrisEndpoint::parse("127.0.0.1:80").unwrap();
        assert_eq!(ep80.authority(), "127.0.0.1:80");
        assert_eq!(ep80.http_base(), "http://127.0.0.1:80");
        assert_eq!(ep80.ws_url(), "ws://127.0.0.1:80/ws");

        let ep_upper_http = IrisEndpoint::parse("HTTP://127.0.0.1:3000/").unwrap();
        assert!(!ep_upper_http.is_secure());
        assert_eq!(ep_upper_http.http_base(), "http://127.0.0.1:3000");

        let ep_upper_wss = IrisEndpoint::parse("WSS://iris.example.com/iris/ws").unwrap();
        assert!(ep_upper_wss.is_secure());
        assert_eq!(ep_upper_wss.http_base(), "https://iris.example.com/iris");
        assert_eq!(ep_upper_wss.ws_url(), "wss://iris.example.com/iris/ws");

        let ep_non_ws = IrisEndpoint::parse("https://iris.example.com/myws").unwrap();
        assert_eq!(ep_non_ws.http_base(), "https://iris.example.com/myws");
        assert_eq!(ep_non_ws.ws_url(), "wss://iris.example.com/myws/ws");

        let ep_ipv6 = IrisEndpoint::parse("[::1]:80").unwrap();
        assert_eq!(ep_ipv6.authority(), "[::1]:80");

        assert!(IrisEndpoint::parse("127.0.0.1").is_err());
        assert!(IrisEndpoint::parse("FTP://127.0.0.1:3000").is_err());
    }

    #[test]
    fn test_parse_dotenv_export_quotes_and_inline_comments() {
        let env = r#"
# top comment
IRIS_URL=127.0.0.1:3000 # inline comment
export IRIS_DB="./data/bot.db" # trailing comment
export SINGLE='val # kept' # outside comment
ESCAPED="line1\n\"quoted\""
HASH_IN_VAL=abc#123
"#;
        assert_eq!(
            parse_dotenv_key(env, "IRIS_URL").as_deref(),
            Some("127.0.0.1:3000")
        );
        assert_eq!(
            parse_dotenv_key(env, "IRIS_DB").as_deref(),
            Some("./data/bot.db")
        );
        assert_eq!(
            parse_dotenv_key(env, "SINGLE").as_deref(),
            Some("val # kept")
        );
        assert_eq!(
            parse_dotenv_key(env, "ESCAPED").as_deref(),
            Some("line1\n\"quoted\"")
        );
        assert_eq!(
            parse_dotenv_key(env, "HASH_IN_VAL").as_deref(),
            Some("abc#123")
        );
        assert_eq!(parse_dotenv_key(env, "MISSING"), None);
    }
}
