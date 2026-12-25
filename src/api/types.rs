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
    #[serde(default)]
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
    #[serde(default)]
    pub bot_name: String,
    #[serde(default)]
    pub bot_http_port: u16,
    #[serde(default)]
    pub web_server_endpoint: String,
    #[serde(default)]
    pub db_polling_rate: i64,
    #[serde(default)]
    pub message_send_rate: i64,
    #[serde(default)]
    pub bot_id: i64,
    #[serde(default)]
    pub broadcast_types: Option<Vec<String>>,
    #[serde(default = "default_true")]
    pub include_system_events: bool,
    #[serde(default)]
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
    #[serde(default)]
    pub success: bool,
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
    #[serde(default)]
    pub data: Vec<QueryRow>,
    #[serde(default)]
    pub error: Option<String>,
}

/// Response from `POST /query` (bulk `queries` request).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BulkQueryResponse {
    #[serde(default)]
    pub data: Vec<Vec<QueryRow>>,
    #[serde(default)]
    pub error: Option<String>,
}

/// Response from `POST /decrypt`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecryptResponse {
    pub plain_text: String,
}

/// Room entry returned by `GET /rooms`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomSummary {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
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
    #[serde(default)]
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
    #[serde(default)]
    pub id: Option<i64>,
    #[serde(default)]
    pub emotion_id: Option<String>,
    #[serde(default)]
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
    #[serde(default)]
    pub items: Vec<RawIrisEvent>,
    #[serde(default)]
    pub next_cursor: Option<String>,
    #[serde(default)]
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
    #[serde(default)]
    pub deleted: bool,
    #[serde(default)]
    pub who: Option<String>,
    #[serde(default)]
    pub log_id: Option<String>,
    #[serde(default)]
    pub marker_id: Option<String>,
    #[serde(default)]
    pub original_exists: bool,
    #[serde(default)]
    pub original: Option<RawIrisEvent>,
}

/// Result of `DELETE /chat/logs?days=...`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PurgeLogsResult {
    pub deleted: i64,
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
    pub preview: String,
    #[serde(default)]
    pub chat_id: Option<String>,
    #[serde(default)]
    pub user_id: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub type_name: Option<String>,
    #[serde(default)]
    pub room_name: Option<String>,
    #[serde(default)]
    pub sender_name: Option<String>,
}

/// Response from `POST /search`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResponse {
    #[serde(default)]
    pub hits: Vec<SearchHit>,
    #[serde(default)]
    pub error: Option<String>,
}

/// SQLCipher diagnostic block inside `GET /process-status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlCipherStatus {
    #[serde(default)]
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
    #[serde(rename = "timeMs", default)]
    pub time_ms: i64,
    #[serde(default)]
    pub level: String,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub message: String,
}

/// Response from `GET /process-status`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProcessStatus {
    #[serde(default)]
    pub server_running: Option<bool>,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub db_observing: Option<bool>,
    #[serde(default)]
    pub bot_id: Option<i64>,
    #[serde(default)]
    pub bot_id_resolved: Option<bool>,
    #[serde(default)]
    pub bot_name: Option<String>,
    #[serde(default)]
    pub bot_http_port: Option<u16>,
    #[serde(default)]
    pub web_server_endpoint: Option<String>,
    #[serde(default)]
    pub db_polling_rate: Option<i64>,
    #[serde(default)]
    pub message_send_rate: Option<i64>,
    #[serde(default)]
    pub uptime_ms: Option<i64>,
    #[serde(default)]
    pub logs: Vec<RuntimeLogEntry>,
    #[serde(default)]
    pub last_logs: Vec<QueryRow>,
    #[serde(default)]
    pub sqlcipher: Option<SqlCipherStatus>,
    #[serde(default)]
    pub ws_subscribers: Option<u32>,
}

/// Response from `GET /dashboard/status`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DashboardStatus {
    #[serde(rename = "isObserving", default)]
    pub is_observing: bool,
    #[serde(rename = "statusMessage", default)]
    pub status_message: String,
    #[serde(rename = "lastLogs", default)]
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
        http: &reqwest::Client,
        default_kind: MediaKind,
        max_download_bytes: usize,
    ) -> Result<ResolvedMedia> {
        match self {
            Self::Bytes {
                bytes,
                name,
                mime,
                kind,
            } => Ok(ResolvedMedia {
                bytes,
                name,
                mime,
                kind,
            }),
            Self::File {
                path,
                name,
                mime,
                kind,
            } => {
                let bytes = tokio::fs::read(&path).await?;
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
                })
            }
            Self::Url {
                url,
                name,
                mime,
                kind,
            } => {
                let resp = http.get(&url).send().await?;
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
}

impl ResolvedMedia {
    pub fn to_image_element(&self) -> Value {
        let b64 = base64::engine::general_purpose::STANDARD.encode(&self.bytes);
        if self.name.is_none() && self.mime.is_none() {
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
    let ext = name.rsplit('.').next()?.to_ascii_lowercase();
    match ext.as_str() {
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

/// Deserialize an `i64` that may arrive on the wire as either a JSON number or a string.
pub(crate) fn de_i64_or_string<'de, D>(deserializer: D) -> std::result::Result<i64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Value::deserialize(deserializer)?;
    json_as_i64(&val).ok_or_else(|| serde::de::Error::custom(format!("expected i64, got {val}")))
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
