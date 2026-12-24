//! Error and result types for `iris-rs`.

use std::fmt;

use thiserror::Error;

/// Convenience result alias used throughout `iris-rs` and bot handlers.
pub type Result<T> = std::result::Result<T, Error>;

/// Unified error type for `iris-rs`.
///
/// Designed so bot handlers can use `?` freely on Iris API calls, HTTP requests,
/// JSON parsing, SQLite KV operations, I/O, regexes, and custom messages without
/// fighting error conversion boilerplate.
#[derive(Debug, Error)]
pub enum Error {
    /// Invalid Iris server endpoint address.
    #[error("invalid Iris endpoint '{endpoint}': {reason}")]
    InvalidEndpoint { endpoint: String, reason: String },

    /// HTTP transport error from `reqwest`.
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    /// WebSocket transport error.
    #[error("WebSocket error: {0}")]
    WebSocket(String),

    /// Iris server returned a non-success HTTP status or API error payload.
    #[error("Iris API error (status {status}): {message}")]
    Api { status: u16, message: String },

    /// Failed to parse JSON from Iris or an external payload.
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    /// SQLite / `KvStore` error.
    #[error("KV store error: {0}")]
    Kv(#[from] rusqlite::Error),

    /// Filesystem or general I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// URL parsing error.
    #[error("URL parse error: {0}")]
    Url(#[from] url::ParseError),

    /// Regular expression error.
    #[error("regex error: {0}")]
    Regex(#[from] regex::Error),

    /// Integer parsing error.
    #[error("integer parse error: {0}")]
    ParseInt(#[from] std::num::ParseIntError),

    /// Base64 decoding error.
    #[error("base64 decode error: {0}")]
    Base64(#[from] base64::DecodeError),

    /// KakaoLink protocol error.
    #[cfg(feature = "kakaolink")]
    #[error("KakaoLink error: {0}")]
    KakaoLink(#[from] crate::kakaolink::KakaoLinkError),

    /// Media preparation or validation error.
    #[error("media error: {0}")]
    Media(String),

    /// Requested typed state was not registered on the `Bot`.
    #[error("bot state of type `{0}` not registered (call `bot.with_state(...)` first)")]
    MissingState(&'static str),

    /// Missing required command parameter or argument.
    #[error("{0}")]
    InvalidInput(String),

    /// Any other user/application error message.
    #[error("{0}")]
    Message(String),

    /// Wrapped external error.
    #[error("{0}")]
    External(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl Error {
    /// Construct a custom message error.
    pub fn msg(message: impl fmt::Display) -> Self {
        Self::Message(message.to_string())
    }

    /// Wrap any `std::error::Error + Send + Sync + 'static`.
    pub fn other(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::External(Box::new(err))
    }
}

impl From<String> for Error {
    fn from(s: String) -> Self {
        Self::Message(s)
    }
}

impl From<&str> for Error {
    fn from(s: &str) -> Self {
        Self::Message(s.to_owned())
    }
}

/// Extension trait to turn any `Result<T, E>` into `iris_rs::Result<T>`.
pub trait ResultExt<T> {
    /// Convert any `std::error::Error + Send + Sync + 'static` into `iris_rs::Error`.
    fn iris_err(self) -> Result<T>;

    /// Attach contextual text to an error.
    fn with_context<C: fmt::Display>(self, ctx: impl FnOnce() -> C) -> Result<T>;
}

impl<T, E> ResultExt<T> for std::result::Result<T, E>
where
    E: std::error::Error + Send + Sync + 'static,
{
    fn iris_err(self) -> Result<T> {
        self.map_err(Error::other)
    }

    fn with_context<C: fmt::Display>(self, ctx: impl FnOnce() -> C) -> Result<T> {
        self.map_err(|e| Error::Message(format!("{}: {e}", ctx())))
    }
}

/// Return early from a handler with an [`Error::Message`].
#[macro_export]
macro_rules! bail {
    ($($arg:tt)*) => {
        return ::std::result::Result::Err($crate::Error::msg(::std::format!($($arg)*)))
    };
}
