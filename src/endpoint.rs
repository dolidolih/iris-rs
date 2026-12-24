//! Iris server endpoint parsing and normalization.
//!
//! Accepts bare `IP:PORT` (like `irispy-client`, e.g. `"172.30.10.66:3000"`),
//! hostnames (`"localhost:3000"`, `"iris.local:3000"`), or full `http://`,
//! `https://`, `ws://`, `wss://` URLs.

use std::fmt;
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

        let (secure, parse_target) = if let Some(rest) = trimmed.strip_prefix("https://") {
            (true, format!("https://{rest}"))
        } else if let Some(rest) = trimmed.strip_prefix("wss://") {
            (true, format!("https://{rest}"))
        } else if let Some(rest) = trimmed.strip_prefix("http://") {
            (false, format!("http://{rest}"))
        } else if let Some(rest) = trimmed.strip_prefix("ws://") {
            (false, format!("http://{rest}"))
        } else if trimmed.contains("://") {
            return Err(Error::InvalidEndpoint {
                endpoint: raw.to_string(),
                reason: "unsupported URL scheme (use http, https, ws, wss, or bare host:port)"
                    .into(),
            });
        } else {
            (false, format!("http://{trimmed}"))
        };

        let parsed = Url::parse(&parse_target).map_err(|e| Error::InvalidEndpoint {
            endpoint: raw.to_string(),
            reason: e.to_string(),
        })?;

        let host = parsed.host_str().ok_or_else(|| Error::InvalidEndpoint {
            endpoint: raw.to_string(),
            reason: "missing host".into(),
        })?;

        let port = parsed.port();
        if !trimmed.contains("://") && port.is_none() {
            return Err(Error::InvalidEndpoint {
                endpoint: raw.to_string(),
                reason: "bare Iris endpoint must include a port, e.g. '172.30.10.66:3000'".into(),
            });
        }

        let path = parsed.path().trim_end_matches('/');
        let base_path = if path == "/ws" || path.is_empty() {
            ""
        } else {
            path
        };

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
