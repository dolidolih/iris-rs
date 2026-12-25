//! Typed request and response models for the Iris HTTP API.
//!
//! Compatible with both classic Iris (used by `irispy-client`) and modern Iris (v0.36+).

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::{Error, Result};
use crate::models::RawIrisEvent;

/// Standard Iris success/message response envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiResponse {
    #[serde(default, deserialize_with = "de_null_default")]
    pub success: bool,
    #[serde(default)]
    pub message: Option<String>,
}

/// Generic `{ payload, error }` wrapper used by modern Iris lookup/chat endpoints.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PayloadEnvelope<T> {
    pub payload: Option<T>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub success: Option<bool>,
    #[serde(default)]
    pub message: Option<String>,
}

/// Iris daemon configuration returned by `GET /config`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct IrisConfig {
    #[serde(default, deserialize_with = "de_null_default")]
    pub bot_name: String,
    #[serde(default, deserialize_with = "de_u16_or_string_default")]
    pub bot_http_port: u16,
    #[serde(default, deserialize_with = "de_null_default")]
    pub web_server_endpoint: String,
    #[serde(default, deserialize_with = "de_i64_or_string_default")]
    pub db_polling_rate: i64,
    #[serde(default, deserialize_with = "de_i64_or_string_default")]
    pub message_send_rate: i64,
    #[serde(default, deserialize_with = "de_i64_or_string_default")]
    pub bot_id: i64,
    #[serde(default)]
    pub broadcast_types: Option<Vec<String>>,
    #[serde(default = "default_true", deserialize_with = "de_null_true")]
    pub include_system_events: bool,
    #[serde(default, deserialize_with = "de_null_default")]
    pub enable_extension: bool,
}

fn default_true() -> bool {
    true
}

/// AOT token bundle returned by `GET /aot`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AotToken {
    pub access_token: String,
    #[serde(default)]
    pub refresh_token: Option<String>,
    #[serde(default)]
    pub token_type: Option<String>,
    pub d_id: String,
}

impl AotToken {
    /// Formatted `Authorization` header value (`"{access_token}-{d_id}"`) used by KakaoLink.
    pub fn authorization(&self) -> String {
        format!("{}-{}", self.access_token, self.d_id)
    }
}

/// Wrapper returned by `GET /aot`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AotResponse {
    #[serde(default, deserialize_with = "de_null_default")]
    pub success: bool,
    #[serde(default)]
    pub aot: Option<AotToken>,
}

/// A single SQL row returned by `POST /query`.
pub type QueryRow = HashMap<String, Option<String>>;

/// A single SQL statement for bulk `/query` calls.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlQuery {
    pub query: String,
    #[serde(default)]
    pub bind: Vec<Value>,
}

impl SqlQuery {
    /// Create a SQL query with bind parameters.
    pub fn new(query: impl Into<String>, bind: Vec<Value>) -> Self {
        Self {
            query: query.into(),
            bind,
        }
    }
}

/// Response from `POST /query` (single query).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryResponse {
    #[serde(default, deserialize_with = "de_null_default")]
    pub data: Vec<QueryRow>,
    #[serde(default)]
    pub error: Option<String>,
}

/// Response from `POST /query` (bulk `queries` request).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BulkQueryResponse {
    #[serde(default, deserialize_with = "de_null_default")]
    pub data: Vec<Vec<QueryRow>>,
    #[serde(default)]
    pub error: Option<String>,
}

/// Response from `POST /decrypt`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecryptResponse {
    #[serde(default, deserialize_with = "de_null_default")]
    pub plain_text: String,
    #[serde(default)]
    pub error: Option<String>,
}

/// Room entry returned by `GET /rooms`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomSummary {
    #[serde(deserialize_with = "de_string_or_number")]
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string_or_number")]
    pub updated_at: Option<String>,
}

impl RoomSummary {
    /// Parse `id` as `i64`.
    pub fn id_i64(&self) -> Option<i64> {
        self.id.parse().ok()
    }
}

/// Response from `GET /rooms`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RoomListResponse {
    #[serde(default, deserialize_with = "de_null_default")]
    pub rooms: Vec<RoomSummary>,
}

/// User profile returned by `GET /user/{id}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserProfile {
    #[serde(deserialize_with = "de_i64_or_string")]
    pub id: i64,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub profile_image_url: Option<String>,
}

/// Room member returned by `GET /room/{id}/members`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomMember {
    #[serde(alias = "id", deserialize_with = "de_i64_or_string")]
    pub user_id: i64,
    #[serde(alias = "name", default)]
    pub nickname: Option<String>,
    #[serde(default)]
    pub profile_image_url: Option<String>,
}

/// Reaction entry returned by `GET /reactions/{logId}` or inside `extension.reactions`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Reaction {
    #[serde(default, deserialize_with = "de_opt_i64_or_string")]
    pub id: Option<i64>,
    #[serde(default, deserialize_with = "de_opt_string_or_number")]
    pub emotion_id: Option<String>,
    #[serde(default, deserialize_with = "de_i64_or_string_default")]
    pub count: i64,
    #[serde(default)]
    pub label: Option<String>,
}

/// Query options for `GET /chat/{roomId}/messages`.
#[derive(Debug, Clone, Default)]
pub struct RoomMessagesQuery {
    pub limit: Option<u32>,
    pub before: Option<i64>,
    pub after: Option<i64>,
    pub around: Option<i64>,
    pub user_id: Option<i64>,
    pub types: Option<Vec<String>>,
    pub from_created_at: Option<i64>,
    pub to_created_at: Option<i64>,
}

impl RoomMessagesQuery {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit.clamp(1, 100));
        self
    }

    pub fn before(mut self, log_id: i64) -> Self {
        self.before = Some(log_id);
        self.after = None;
        self.around = None;
        self
    }

    pub fn after(mut self, log_id: i64) -> Self {
        self.after = Some(log_id);
        self.before = None;
        self.around = None;
        self
    }

    pub fn around(mut self, log_id: i64) -> Self {
        self.around = Some(log_id);
        self.before = None;
        self.after = None;
        self
    }

    pub fn user_id(mut self, user_id: i64) -> Self {
        self.user_id = Some(user_id);
        self
    }

    pub fn types<I, S>(mut self, types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.types = Some(types.into_iter().map(Into::into).collect());
        self
    }

    pub fn created_between(mut self, from_epoch_sec: i64, to_epoch_sec: i64) -> Self {
        self.from_created_at = Some(from_epoch_sec);
        self.to_created_at = Some(to_epoch_sec);
        self
    }
}

/// Paginated message response from `GET /chat/{roomId}/messages`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessagePage {
    #[serde(default, deserialize_with = "de_null_default")]
    pub items: Vec<RawIrisEvent>,
    #[serde(default, deserialize_with = "de_opt_string_or_number")]
    pub next_cursor: Option<String>,
    #[serde(default, deserialize_with = "de_null_default")]
    pub has_more: bool,
}

impl MessagePage {
    /// Parse `next_cursor` as `i64`.
    pub fn next_cursor_i64(&self) -> Option<i64> {
        self.next_cursor.as_deref().and_then(|s| s.parse().ok())
    }
}

/// Deleted message recovery response from `GET /chat/{id}/deleted`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeletedRecovery {
    #[serde(default, deserialize_with = "de_null_default")]
    pub deleted: bool,
    #[serde(default)]
    pub who: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string_or_number")]
    pub log_id: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string_or_number")]
    pub marker_id: Option<String>,
    #[serde(default, deserialize_with = "de_null_default")]
    pub original_exists: bool,
    #[serde(default)]
    pub original: Option<RawIrisEvent>,
}

/// Result of `DELETE /chat/logs?days=...`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PurgeLogsResult {
    #[serde(default, deserialize_with = "de_i64_or_string_default")]
    pub deleted: i64,
    #[serde(default, deserialize_with = "de_null_default")]
    pub cutoff_days: f64,
}

/// Full-text search request for `POST /search`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchRequest {
    pub query: String,
    #[serde(default = "default_search_limit")]
    pub limit: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub room: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub types: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_created_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to_created_at: Option<i64>,
}

fn default_search_limit() -> u32 {
    50
}

impl SearchRequest {
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: query.into(),
            limit: 50,
            room: None,
            user_id: None,
            types: None,
            from_created_at: None,
            to_created_at: None,
        }
    }

    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = limit;
        self
    }

    pub fn room(mut self, room_id: i64) -> Self {
        self.room = Some(room_id);
        self
    }

    pub fn user_id(mut self, user_id: i64) -> Self {
        self.user_id = Some(user_id);
        self
    }

    pub fn types<I, S>(mut self, types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.types = Some(types.into_iter().map(Into::into).collect());
        self
    }

    pub fn created_between(mut self, from_epoch_sec: i64, to_epoch_sec: i64) -> Self {
        self.from_created_at = Some(from_epoch_sec);
        self.to_created_at = Some(to_epoch_sec);
        self
    }
}

/// Single search match returned by `POST /search`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchHit {
    #[serde(deserialize_with = "de_i64_or_string")]
    pub id: i64,
    #[serde(default, deserialize_with = "de_null_default")]
    pub preview: String,
    #[serde(default, deserialize_with = "de_opt_string_or_number")]
    pub chat_id: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string_or_number")]
    pub user_id: Option<String>,
    #[serde(default, deserialize_with = "de_opt_string_or_number")]
    pub created_at: Option<String>,
    #[serde(default)]
    pub type_name: Option<String>,
    #[serde(default)]
    pub room_name: Option<String>,
    #[serde(default)]
    pub sender_name: Option<String>,
}

impl SearchHit {
    /// Parse `chat_id` as `i64`.
    pub fn chat_id_i64(&self) -> Option<i64> {
        self.chat_id.as_deref()?.parse().ok()
    }

    /// Parse `user_id` as `i64`.
    pub fn user_id_i64(&self) -> Option<i64> {
        self.user_id.as_deref()?.parse().ok()
    }

    /// Parse `created_at` epoch timestamp as `i64`.
    pub fn created_at_i64(&self) -> Option<i64> {
        self.created_at.as_deref()?.parse().ok()
    }
}

/// Response from `POST /search`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResponse {
    #[serde(default, deserialize_with = "de_null_default")]
    pub hits: Vec<SearchHit>,
    #[serde(default)]
    pub error: Option<String>,
}

/// SQLCipher diagnostic block inside `GET /process-status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlCipherStatus {
    #[serde(default, deserialize_with = "de_null_default")]
    pub loaded: bool,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub foreign: Option<bool>,
    #[serde(default)]
    pub crypto_database_readable: Option<bool>,
    #[serde(default)]
    pub crypto_user_database_readable: Option<bool>,
}

/// Runtime log entry inside `GET /process-status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeLogEntry {
    #[serde(
        rename = "timeMs",
        default,
        deserialize_with = "de_i64_or_string_default"
    )]
    pub time_ms: i64,
    #[serde(default, deserialize_with = "de_null_default")]
    pub level: String,
    #[serde(default, deserialize_with = "de_null_default")]
    pub source: String,
    #[serde(default, deserialize_with = "de_null_default")]
    pub message: String,
}

/// Response from `GET /process-status`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProcessStatus {
    #[serde(default)]
    pub server_running: Option<bool>,
    #[serde(default, deserialize_with = "de_opt_u16_or_string")]
    pub port: Option<u16>,
    #[serde(default)]
    pub db_observing: Option<bool>,
    #[serde(default, deserialize_with = "de_opt_i64_or_string")]
    pub bot_id: Option<i64>,
    #[serde(default)]
    pub bot_id_resolved: Option<bool>,
    #[serde(default)]
    pub bot_name: Option<String>,
    #[serde(default, deserialize_with = "de_opt_u16_or_string")]
    pub bot_http_port: Option<u16>,
    #[serde(default)]
    pub web_server_endpoint: Option<String>,
    #[serde(default, deserialize_with = "de_opt_i64_or_string")]
    pub db_polling_rate: Option<i64>,
    #[serde(default, deserialize_with = "de_opt_i64_or_string")]
    pub message_send_rate: Option<i64>,
    #[serde(default, deserialize_with = "de_opt_i64_or_string")]
    pub uptime_ms: Option<i64>,
    #[serde(default, deserialize_with = "de_null_default")]
    pub logs: Vec<RuntimeLogEntry>,
    #[serde(default, deserialize_with = "de_null_default")]
    pub last_logs: Vec<QueryRow>,
    #[serde(default)]
    pub sqlcipher: Option<SqlCipherStatus>,
    #[serde(default)]
    pub ws_subscribers: Option<u32>,
}

/// Response from `GET /dashboard/status`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DashboardStatus {
    #[serde(rename = "isObserving", default, deserialize_with = "de_null_default")]
    pub is_observing: bool,
    #[serde(
        rename = "statusMessage",
        default,
        deserialize_with = "de_null_default"
    )]
    pub status_message: String,
    #[serde(rename = "lastLogs", default, deserialize_with = "de_null_default")]
    pub last_logs: Vec<QueryRow>,
}

/// Media category understood by Iris `/reply`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MediaKind {
    Image,
    Video,
    Audio,
    File,
}

impl MediaKind {
    pub fn reply_type(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::Video => "video",
            Self::Audio => "audio",
            Self::File => "file",
        }
    }
}

/// Input specification for sending images, videos, audio, or arbitrary files via Iris.
///
/// Supports raw bytes, local file paths, remote HTTP(S) URLs, and optional
/// filenames/MIME types (preserved by Iris v0.36+).
#[derive(Debug, Clone)]
pub enum MediaInput {
    /// Raw bytes with optional filename, MIME type, and explicit media kind.
    Bytes {
        bytes: Vec<u8>,
        name: Option<String>,
        mime: Option<String>,
        kind: MediaKind,
    },
    /// Local file path to read asynchronously before sending.
    File {
        path: PathBuf,
        name: Option<String>,
        mime: Option<String>,
        kind: Option<MediaKind>,
    },
    /// Remote HTTP(S) URL to download asynchronously before sending.
    Url {
        url: String,
        name: Option<String>,
        mime: Option<String>,
        kind: Option<MediaKind>,
    },
}

impl MediaInput {
    /// Create an unnamed image input from raw bytes.
    pub fn bytes(bytes: impl Into<Vec<u8>>) -> Self {
        Self::Bytes {
            bytes: bytes.into(),
            name: None,
            mime: None,
            kind: MediaKind::Image,
        }
    }

    /// Create a named image input from raw bytes (filename preserved on Iris v0.36+).
    pub fn named_image(name: impl Into<String>, bytes: impl Into<Vec<u8>>) -> Self {
        Self::Bytes {
            bytes: bytes.into(),
            name: Some(name.into()),
            mime: None,
            kind: MediaKind::Image,
        }
    }

    /// Create a video input from raw bytes.
    pub fn video(name: impl Into<String>, bytes: impl Into<Vec<u8>>) -> Self {
        Self::Bytes {
            bytes: bytes.into(),
            name: Some(name.into()),
            mime: None,
            kind: MediaKind::Video,
        }
    }

    /// Create an audio input from raw bytes.
    pub fn audio(name: impl Into<String>, bytes: impl Into<Vec<u8>>) -> Self {
        Self::Bytes {
            bytes: bytes.into(),
            name: Some(name.into()),
            mime: None,
            kind: MediaKind::Audio,
        }
    }

    /// Create a generic file attachment input from raw bytes.
    pub fn document(name: impl Into<String>, bytes: impl Into<Vec<u8>>) -> Self {
        Self::Bytes {
            bytes: bytes.into(),
            name: Some(name.into()),
            mime: None,
            kind: MediaKind::File,
        }
    }

    /// Create a media input backed by a local file on disk.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self::File {
            path: path.into(),
            name: None,
            mime: None,
            kind: None,
        }
    }

    /// Create a media input fetched from an HTTP(S) URL.
    pub fn url(url: impl Into<String>) -> Self {
        Self::Url {
            url: url.into(),
            name: None,
            mime: None,
            kind: None,
        }
    }

    /// Override the displayed filename.
    pub fn with_name(mut self, new_name: impl Into<String>) -> Self {
        let new_name = Some(new_name.into());
        match &mut self {
            Self::Bytes { name, .. } | Self::File { name, .. } | Self::Url { name, .. } => {
                *name = new_name;
            }
        }
        self
    }

    /// Override the MIME type.
    pub fn with_mime(mut self, new_mime: impl Into<String>) -> Self {
        let new_mime = Some(new_mime.into());
        match &mut self {
            Self::Bytes { mime, .. } | Self::File { mime, .. } | Self::Url { mime, .. } => {
                *mime = new_mime;
            }
        }
        self
    }

    /// Override the media kind (`Image`, `Video`, `Audio`, `File`).
    pub fn with_kind(mut self, new_kind: MediaKind) -> Self {
        match &mut self {
            Self::Bytes { kind, .. } => *kind = new_kind,
            Self::File { kind, .. } | Self::Url { kind, .. } => *kind = Some(new_kind),
        }
        self
    }

    /// Resolve bytes, filename, MIME, and kind asynchronously.
    pub(crate) async fn resolve(
        self,
        api: &crate::api::IrisApi,
        default_kind: MediaKind,
    ) -> Result<ResolvedMedia> {
        let max_download_bytes = api.max_download_bytes();
        match self {
            Self::Bytes {
                bytes,
                name,
                mime,
                kind,
            } => {
                let explicit_metadata = name.is_some() || mime.is_some();
                Ok(ResolvedMedia {
                    bytes,
                    name,
                    mime,
                    kind,
                    explicit_metadata,
                })
            }
            Self::File {
                path,
                name,
                mime,
                kind,
            } => {
                let explicit_metadata = name.is_some() || mime.is_some();
                let meta = tokio::fs::metadata(&path).await?;
                if meta.len() > max_download_bytes as u64 {
                    return Err(Error::Media(format!(
                        "file '{}' exceeds max size limit ({} > {max_download_bytes} bytes)",
                        path.display(),
                        meta.len()
                    )));
                }
                let bytes = tokio::fs::read(&path).await?;
                if bytes.len() > max_download_bytes {
                    return Err(Error::Media(format!(
                        "file '{}' exceeded max size limit ({} > {max_download_bytes} bytes)",
                        path.display(),
                        bytes.len()
                    )));
                }
                let derived_name = name.or_else(|| {
                    path.file_name()
                        .and_then(|n| n.to_str())
                        .map(ToOwned::to_owned)
                });
                let resolved_kind = kind
                    .or_else(|| derived_name.as_deref().and_then(infer_kind_from_name))
                    .unwrap_or(default_kind);
                Ok(ResolvedMedia {
                    bytes,
                    name: derived_name,
                    mime,
                    kind: resolved_kind,
                    explicit_metadata,
                })
            }
            Self::Url {
                url,
                name,
                mime,
                kind,
            } => {
                let explicit_metadata = name.is_some() || mime.is_some();
                let resp = api.send_get_response_with_retry(&url, &[]).await?;
                if !resp.status().is_success() {
                    return Err(Error::Media(format!(
                        "failed to download media from '{url}': HTTP {}",
                        resp.status()
                    )));
                }
                let content_type = mime.or_else(|| {
                    resp.headers()
                        .get(reqwest::header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.split(';').next().unwrap_or(s).trim().to_owned())
                });
                let bytes = read_bounded_body(resp, max_download_bytes, &url).await?;
                let derived_name = name.or_else(|| {
                    url::Url::parse(&url).ok().and_then(|u| {
                        u.path_segments()
                            .and_then(|mut s| s.next_back())
                            .filter(|seg| !seg.is_empty() && seg.contains('.'))
                            .map(ToOwned::to_owned)
                    })
                });
                let resolved_kind = kind
                    .or_else(|| content_type.as_deref().and_then(infer_kind_from_mime))
                    .or_else(|| derived_name.as_deref().and_then(infer_kind_from_name))
                    .unwrap_or(default_kind);
                Ok(ResolvedMedia {
                    bytes,
                    name: derived_name,
                    mime: content_type,
                    kind: resolved_kind,
                    explicit_metadata,
                })
            }
        }
    }
}

/// Stream a `reqwest::Response` body into memory while strictly enforcing `max_bytes`.
pub(crate) async fn read_bounded_body(
    mut resp: reqwest::Response,
    max_bytes: usize,
    url: &str,
) -> Result<Vec<u8>> {
    if let Some(len) = resp.content_length()
        && len > max_bytes as u64
    {
        return Err(Error::Media(format!(
            "download from '{url}' exceeds max size limit ({len} > {max_bytes} bytes)"
        )));
    }

    let initial_cap = resp
        .content_length()
        .map(|l| (l as usize).min(max_bytes).min(1024 * 1024))
        .unwrap_or(0);
    let mut out = Vec::with_capacity(initial_cap);
    while let Some(chunk) = resp.chunk().await? {
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(Error::Media(format!(
                "download from '{url}' exceeded max size limit ({max_bytes} bytes)"
            )));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

impl From<Vec<u8>> for MediaInput {
    fn from(bytes: Vec<u8>) -> Self {
        Self::bytes(bytes)
    }
}

impl From<&[u8]> for MediaInput {
    fn from(bytes: &[u8]) -> Self {
        Self::bytes(bytes.to_vec())
    }
}

impl From<PathBuf> for MediaInput {
    fn from(path: PathBuf) -> Self {
        Self::file(path)
    }
}

impl From<&Path> for MediaInput {
    fn from(path: &Path) -> Self {
        Self::file(path.to_path_buf())
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedMedia {
    pub bytes: Vec<u8>,
    pub name: Option<String>,
    pub mime: Option<String>,
    pub kind: MediaKind,
    pub explicit_metadata: bool,
}

impl ResolvedMedia {
    pub fn to_image_element(&self) -> Value {
        let b64 = base64::engine::general_purpose::STANDARD.encode(&self.bytes);
        if !self.explicit_metadata || (self.name.is_none() && self.mime.is_none()) {
            // Backward-compatible with classic Iris servers.
            Value::String(b64)
        } else {
            let mut obj = serde_json::Map::new();
            obj.insert("b64".into(), Value::String(b64));
            if let Some(name) = &self.name {
                obj.insert("name".into(), Value::String(name.clone()));
            }
            if let Some(mime) = &self.mime {
                obj.insert("mime".into(), Value::String(mime.clone()));
            }
            Value::Object(obj)
        }
    }

    pub fn to_named_object(&self) -> Value {
        let b64 = base64::engine::general_purpose::STANDARD.encode(&self.bytes);
        let default_name = match self.kind {
            MediaKind::Image => "image.png",
            MediaKind::Video => "video.mp4",
            MediaKind::Audio => "audio.mp3",
            MediaKind::File => "file.bin",
        };
        let mut obj = json!({
            "name": self.name.as_deref().unwrap_or(default_name),
            "b64": b64,
        });
        if let Some(mime) = &self.mime {
            obj["mime"] = Value::String(mime.clone());
        }
        obj
    }
}

fn infer_kind_from_mime(mime: &str) -> Option<MediaKind> {
    let lower = mime.to_ascii_lowercase();
    if lower.starts_with("image/") {
        Some(MediaKind::Image)
    } else if lower.starts_with("video/") {
        Some(MediaKind::Video)
    } else if lower.starts_with("audio/") {
        Some(MediaKind::Audio)
    } else {
        None
    }
}

fn infer_kind_from_name(name: &str) -> Option<MediaKind> {
    let (stem, ext) = name.rsplit_once('.')?;
    if stem.is_empty() || ext.is_empty() {
        return None;
    }
    match ext.to_ascii_lowercase().as_str() {
        "jpg" | "jpeg" | "png" | "gif" | "webp" | "bmp" | "heic" | "heif" | "avif" => {
            Some(MediaKind::Image)
        }
        "mp4" | "mov" | "avi" | "mkv" | "webm" | "3gp" | "m4v" | "flv" | "wmv" | "ts" => {
            Some(MediaKind::Video)
        }
        "mp3" | "m4a" | "aac" | "wav" | "ogg" | "oga" | "opus" | "flac" | "wma" | "amr" => {
            Some(MediaKind::Audio)
        }
        _ => Some(MediaKind::File),
    }
}

/// Deserialize a field that may be explicitly `null` in JSON by falling back to `T::default()`.
pub(crate) fn de_null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

fn de_null_true<'de, D>(deserializer: D) -> std::result::Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<bool>::deserialize(deserializer)?.unwrap_or(true))
}

/// Deserialize an `i64` that may arrive on the wire as either a JSON number or a string.
pub(crate) fn de_i64_or_string<'de, D>(deserializer: D) -> std::result::Result<i64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    json_as_i64(&val).ok_or_else(|| serde::de::Error::custom(format!("expected i64, got {val}")))
}

/// Deserialize an `Option<i64>` from `null`, integer, or numeric string.
pub(crate) fn de_opt_i64_or_string<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(v) => json_as_i64(&v)
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom(format!("expected i64 or null, got {v}"))),
    }
}

/// Deserialize an `i64` from `null` (defaults to `0`), integer, or numeric string.
pub(crate) fn de_i64_or_string_default<'de, D>(
    deserializer: D,
) -> std::result::Result<i64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    match val {
        None | Some(Value::Null) => Ok(0),
        Some(v) => json_as_i64(&v)
            .ok_or_else(|| serde::de::Error::custom(format!("expected i64 or null, got {v}"))),
    }
}

fn de_u16_or_string_default<'de, D>(deserializer: D) -> std::result::Result<u16, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    match val {
        None | Some(Value::Null) => Ok(0),
        Some(v) => json_as_i64(&v)
            .and_then(|n| u16::try_from(n).ok())
            .ok_or_else(|| serde::de::Error::custom(format!("expected u16 or null, got {v}"))),
    }
}

fn de_opt_u16_or_string<'de, D>(deserializer: D) -> std::result::Result<Option<u16>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(v) => json_as_i64(&v)
            .and_then(|n| u16::try_from(n).ok())
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom(format!("expected u16 or null, got {v}"))),
    }
}

/// Deserialize a `String` that may arrive on the wire as either a JSON string or number.
pub(crate) fn de_string_or_number<'de, D>(deserializer: D) -> std::result::Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    match val {
        Value::String(s) => Ok(s),
        Value::Number(n) => Ok(n.to_string()),
        other => Err(serde::de::Error::custom(format!(
            "expected string or number, got {other}"
        ))),
    }
}

/// Deserialize an `Option<String>` from `null`, string, or number.
pub(crate) fn de_opt_string_or_number<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(Value::Number(n)) => Ok(Some(n.to_string())),
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected string, number, or null, got {other}"
        ))),
    }
}

/// Extract an `i64` from either a JSON integer or numeric string.
pub(crate) fn json_as_i64(val: &Value) -> Option<i64> {
    val.as_i64()
        .or_else(|| val.as_u64().and_then(|u| i64::try_from(u).ok()))
        .or_else(|| val.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
}

/// Extract an `i32` from either a JSON integer or numeric string.
pub(crate) fn json_as_i32(val: &Value) -> Option<i32> {
    json_as_i64(val).and_then(|n| i32::try_from(n).ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_infer_kind_from_name_extensionless_and_dotted() {
        assert_eq!(infer_kind_from_name("README"), None);
        assert_eq!(infer_kind_from_name("png"), None);
        assert_eq!(infer_kind_from_name("mp4"), None);
        assert_eq!(infer_kind_from_name(".png"), None);
        assert_eq!(infer_kind_from_name("file."), None);
        assert_eq!(infer_kind_from_name("photo.PNG"), Some(MediaKind::Image));
        assert_eq!(infer_kind_from_name("clip.mp4"), Some(MediaKind::Video));
        assert_eq!(infer_kind_from_name("voice.m4a"), Some(MediaKind::Audio));
        assert_eq!(infer_kind_from_name("report.pdf"), Some(MediaKind::File));
    }

    #[test]
    fn test_to_image_element_explicit_metadata_flag() {
        let derived = ResolvedMedia {
            bytes: vec![1, 2, 3],
            name: Some("photo.png".into()),
            mime: Some("image/png".into()),
            kind: MediaKind::Image,
            explicit_metadata: false,
        };
        assert!(derived.to_image_element().is_string());

        let explicit = ResolvedMedia {
            bytes: vec![1, 2, 3],
            name: Some("cat.png".into()),
            mime: None,
            kind: MediaKind::Image,
            explicit_metadata: true,
        };
        let elem = explicit.to_image_element();
        assert!(elem.is_object());
        assert_eq!(elem["name"], "cat.png");
    }

    #[test]
    fn test_null_defaults_and_numeric_or_string_ids() {
        let cfg: IrisConfig = serde_json::from_value(json!({
            "bot_name": null,
            "bot_http_port": null,
            "web_server_endpoint": null,
            "db_polling_rate": "250",
            "message_send_rate": null,
            "bot_id": null,
            "include_system_events": null,
            "enable_extension": null
        }))
        .unwrap();
        assert_eq!(cfg.bot_name, "");
        assert_eq!(cfg.bot_http_port, 0);
        assert_eq!(cfg.db_polling_rate, 250);
        assert_eq!(cfg.bot_id, 0);
        assert!(cfg.include_system_events);
        assert!(!cfg.enable_extension);

        let rx: Reaction = serde_json::from_value(json!({
            "id": "3",
            "emotion_id": 1200509,
            "count": null,
            "label": "👍"
        }))
        .unwrap();
        assert_eq!(rx.id, Some(3));
        assert_eq!(rx.emotion_id.as_deref(), Some("1200509"));
        assert_eq!(rx.count, 0);

        let page: MessagePage = serde_json::from_value(json!({
            "items": null,
            "next_cursor": 987654,
            "has_more": null
        }))
        .unwrap();
        assert!(page.items.is_empty());
        assert_eq!(page.next_cursor.as_deref(), Some("987654"));
        assert!(!page.has_more);

        let ps: ProcessStatus = serde_json::from_value(json!({
            "port": "3000",
            "bot_id": "12345",
            "logs": null,
            "last_logs": null
        }))
        .unwrap();
        assert_eq!(ps.port, Some(3000));
        assert_eq!(ps.bot_id, Some(12345));
        assert!(ps.logs.is_empty());
        assert!(ps.last_logs.is_empty());

        let ds: DashboardStatus = serde_json::from_value(json!({
            "isObserving": null,
            "statusMessage": null,
            "lastLogs": null
        }))
        .unwrap();
        assert!(!ds.is_observing);
        assert_eq!(ds.status_message, "");
        assert!(ds.last_logs.is_empty());

        let dr: DeletedRecovery = serde_json::from_value(json!({
            "deleted": null,
            "log_id": 111,
            "marker_id": "222",
            "original_exists": null
        }))
        .unwrap();
        assert!(!dr.deleted);
        assert_eq!(dr.log_id.as_deref(), Some("111"));
        assert_eq!(dr.marker_id.as_deref(), Some("222"));
        assert!(!dr.original_exists);

        let room: RoomSummary = serde_json::from_value(json!({
            "id": 2001,
            "name": "Dev",
            "updated_at": 1700000000
        }))
        .unwrap();
        assert_eq!(room.id, "2001");
        assert_eq!(room.id_i64(), Some(2001));
        assert_eq!(room.updated_at.as_deref(), Some("1700000000"));

        let hit: SearchHit = serde_json::from_value(json!({
            "id": "555",
            "preview": null,
            "chat_id": 2001,
            "user_id": 42,
            "created_at": 1700000100
        }))
        .unwrap();
        assert_eq!(hit.id, 555);
        assert_eq!(hit.preview, "");
        assert_eq!(hit.chat_id.as_deref(), Some("2001"));
        assert_eq!(hit.user_id.as_deref(), Some("42"));
        assert_eq!(hit.created_at.as_deref(), Some("1700000100"));

        let dec: DecryptResponse = serde_json::from_value(json!({
            "error": "bad ciphertext"
        }))
        .unwrap();
        assert_eq!(dec.plain_text, "");
        assert_eq!(dec.error.as_deref(), Some("bad ciphertext"));
    }
}
