//! Async HTTP client for the Iris daemon API.
//!
//! Covers every classic `irispy-client` endpoint (`/reply`, `/query`, `/decrypt`,
//! `/config`, `/aot`) plus modern Iris v0.36+ endpoints (`/rooms`, `/room/*`,
//! `/user/*`, `/reactions/*`, `/chat/*`, `/search`, `/config/{name}`,
//! `/process-status`, `/process-command`, `/dashboard/status`, `/openapi.json`).

pub mod types;

use std::time::Duration;

use bytes::Bytes;
use reqwest::Client;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::endpoint::IrisEndpoint;
use crate::error::{Error, Result};
use crate::models::RawIrisEvent;

pub use types::*;

/// Default maximum download size for external media / text fetches (50 MiB).
pub const DEFAULT_MAX_DOWNLOAD_BYTES: usize = 50 * 1024 * 1024;
/// Default HTTP request timeout (30 seconds).
pub const DEFAULT_HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// Default HTTP TCP connect timeout (10 seconds).
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default retry count for transient idempotent GET errors.
pub const DEFAULT_MAX_GET_RETRIES: u32 = 2;

/// Async client for communicating with an Iris HTTP server.
#[derive(Debug, Clone)]
pub struct IrisApi {
    endpoint: IrisEndpoint,
    http: Client,
    custom_client: bool,
    timeout: Duration,
    connect_timeout: Duration,
    max_download_bytes: usize,
    max_get_retries: u32,
}

impl IrisApi {
    /// Create a new `IrisApi` targeting the given endpoint (e.g. `"127.0.0.1:3000"`).
    pub fn new(endpoint: IrisEndpoint) -> Self {
        let timeout = DEFAULT_HTTP_TIMEOUT;
        let connect_timeout = DEFAULT_CONNECT_TIMEOUT;
        let http = Client::builder()
            .connect_timeout(connect_timeout)
            .build()
            .expect("failed to build reqwest client");
        Self {
            endpoint,
            http,
            custom_client: false,
            timeout,
            connect_timeout,
            max_download_bytes: DEFAULT_MAX_DOWNLOAD_BYTES,
            max_get_retries: DEFAULT_MAX_GET_RETRIES,
        }
    }

    /// Create an `IrisApi` from an endpoint string.
    pub fn from_url(url: &str) -> Result<Self> {
        Ok(Self::new(IrisEndpoint::parse(url)?))
    }

    /// Create an `IrisApi` with a custom `reqwest::Client`.
    pub fn with_client(endpoint: IrisEndpoint, http: Client) -> Self {
        Self {
            endpoint,
            http,
            custom_client: true,
            timeout: DEFAULT_HTTP_TIMEOUT,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            max_download_bytes: DEFAULT_MAX_DOWNLOAD_BYTES,
            max_get_retries: DEFAULT_MAX_GET_RETRIES,
        }
    }

    /// Clone this client targeting a different [`IrisEndpoint`] while keeping timeout,
    /// connect timeout, download size limit, retry count, and HTTP pool settings.
    pub fn with_endpoint(&self, endpoint: IrisEndpoint) -> Self {
        Self {
            endpoint,
            http: self.http.clone(),
            custom_client: self.custom_client,
            timeout: self.timeout,
            connect_timeout: self.connect_timeout,
            max_download_bytes: self.max_download_bytes,
            max_get_retries: self.max_get_retries,
        }
    }

    /// Configure the per-request HTTP timeout without discarding any custom `reqwest::Client`.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout.max(Duration::from_millis(100));
        self
    }

    /// Configure the TCP connect timeout (default: 10 seconds).
    ///
    /// Rebuilds the internal `reqwest::Client` when not using a custom client supplied
    /// via [`IrisApi::with_client`]. Has no effect when a custom client is in use.
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        let timeout = timeout.max(Duration::from_millis(100));
        if !self.custom_client {
            self.connect_timeout = timeout;
            self.http = Client::builder()
                .connect_timeout(timeout)
                .build()
                .expect("failed to build reqwest client");
        }
        self
    }

    /// Configure the maximum allowed response body size in bytes for [`IrisApi::fetch_bytes`],
    /// [`MediaInput::File`], and [`MediaInput::Url`] downloads (default: 50 MiB).
    pub fn with_max_download_bytes(mut self, max_bytes: usize) -> Self {
        self.max_download_bytes = max_bytes.max(1);
        self
    }

    /// Configure how many times transient idempotent GET requests are retried (default: 2).
    pub fn with_max_get_retries(mut self, retries: u32) -> Self {
        self.max_get_retries = retries;
        self
    }

    /// Configured per-request HTTP timeout.
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Configured HTTP TCP connect timeout.
    pub fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }

    /// Configured maximum download byte limit.
    pub fn max_download_bytes(&self) -> usize {
        self.max_download_bytes
    }

    /// Configured retry count for transient GET requests.
    pub fn max_get_retries(&self) -> u32 {
        self.max_get_retries
    }

    /// Access the normalized [`IrisEndpoint`].
    pub fn endpoint(&self) -> &IrisEndpoint {
        &self.endpoint
    }

    /// Access the underlying `reqwest::Client`.
    pub fn http_client(&self) -> &Client {
        &self.http
    }

    /// Access the typed KakaoTalk SQLite helper facade ([`crate::db::KakaoDb`]).
    pub fn db(&self) -> crate::db::KakaoDb {
        crate::db::KakaoDb::new(self.clone())
    }

    /// Download arbitrary bytes from an external URL (e.g. KakaoTalk CDN media/avatars),
    /// retrying transient GET errors and enforcing [`IrisApi::max_download_bytes`].
    pub async fn fetch_bytes(&self, url: &str) -> Result<Bytes> {
        let resp = self.send_get_response_with_retry(url, &[]).await?;
        let status = resp.status();
        if !status.is_success() {
            return Err(Error::Api {
                status: status.as_u16(),
                message: format!("failed to fetch {url}: HTTP {status}"),
            });
        }
        let bytes = read_bounded_body(resp, self.max_download_bytes, url).await?;
        Ok(Bytes::from(bytes))
    }

    /// Download UTF-8 text from an external URL (e.g. long KakaoTalk messages >3900 chars).
    pub async fn fetch_text(&self, url: &str) -> Result<String> {
        let bytes = self.fetch_bytes(url).await?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }

    // ── Replies ────────────────────────────────────────────────────────────────

    /// Send a text message to a KakaoTalk room (`POST /reply`).
    pub async fn reply(
        &self,
        room_id: i64,
        msg: impl Into<String>,
        thread_id: Option<i64>,
    ) -> Result<ApiResponse> {
        let mut body = json!({
            "type": "text",
            "room": room_id.to_string(),
            "data": msg.into(),
        });
        if let Some(tid) = thread_id {
            body["threadId"] = Value::String(tid.to_string());
        }
        self.post_api_response("/reply", &body).await
    }

    /// Send one or more images to a room (`POST /reply` with `type: "image_multiple"`).
    ///
    /// Mirrors `IrisAPI.reply_media` in `irispy-client`. Supports raw bytes, local
    /// file paths, HTTP(S) URLs, and named image objects.
    pub async fn reply_images(
        &self,
        room_id: i64,
        images: Vec<MediaInput>,
        thread_id: Option<i64>,
    ) -> Result<ApiResponse> {
        if images.is_empty() {
            return Err(Error::Media("at least one image is required".into()));
        }

        let mut encoded = Vec::with_capacity(images.len());
        for img in images {
            let resolved = img.resolve(self, MediaKind::Image).await?;
            if resolved.kind != MediaKind::Image {
                return Err(Error::InvalidInput(format!(
                    "reply_images expects image inputs, got {:?} ({})",
                    resolved.kind,
                    resolved
                        .name
                        .as_deref()
                        .filter(|s| !s.is_empty())
                        .unwrap_or("unnamed")
                )));
            }
            encoded.push(resolved.to_image_element());
        }

        let mut body = json!({
            "type": "image_multiple",
            "room": room_id.to_string(),
            "data": encoded,
        });
        if let Some(tid) = thread_id {
            body["threadId"] = Value::String(tid.to_string());
        }
        self.post_api_response("/reply", &body).await
    }

    /// Send a single media attachment (image, video, audio, or arbitrary file) via `POST /reply`.
    ///
    /// - For images, uses `image_multiple` so both classic and v0.36+ Iris servers work.
    /// - For video/audio/file, uses Iris v0.36+ `video`/`audio`/`file` payload with preserved filename.
    pub async fn reply_media(
        &self,
        room_id: i64,
        media: MediaInput,
        thread_id: Option<i64>,
    ) -> Result<ApiResponse> {
        let resolved = media.resolve(self, MediaKind::File).await?;
        if resolved.kind == MediaKind::Image {
            let mut body = json!({
                "type": "image_multiple",
                "room": room_id.to_string(),
                "data": [resolved.to_image_element()],
            });
            if let Some(tid) = thread_id {
                body["threadId"] = Value::String(tid.to_string());
            }
            return self.post_api_response("/reply", &body).await;
        }

        let mut body = json!({
            "type": resolved.kind.reply_type(),
            "room": room_id.to_string(),
            "data": resolved.to_named_object(),
        });
        if let Some(tid) = thread_id {
            body["threadId"] = Value::String(tid.to_string());
        }
        self.post_api_response("/reply", &body).await
    }

    // ── Database Query & Decryption ────────────────────────────────────────────

    /// Execute a SQL query against KakaoTalk's DB (`POST /query`).
    ///
    /// Encrypted columns (`message`, `attachment`, `nickname`, profile URLs) are
    /// automatically decrypted by Iris when queried with `enc` (and `user_id` for chat logs).
    pub async fn query(&self, sql: &str, bind: Vec<Value>) -> Result<Vec<QueryRow>> {
        let body = json!({
            "query": sql,
            "bind": bind,
        });
        let resp: QueryResponse = self.post_json("/query", &body).await?;
        if let Some(err) = resp.error {
            return Err(Error::Api {
                status: 200,
                message: err,
            });
        }
        Ok(resp.data)
    }

    /// Execute multiple SQL queries in a single round-trip (`POST /query` bulk mode, Iris v0.36+).
    ///
    /// Automatically falls back to individual `/query` requests if connected to an older Iris server
    /// that does not yet support bulk `queries` (whether it responds with HTTP 200 or 400/500).
    pub async fn query_bulk(&self, queries: Vec<SqlQuery>) -> Result<Vec<Vec<QueryRow>>> {
        if queries.is_empty() {
            return Ok(Vec::new());
        }
        let body = json!({ "queries": queries });
        let raw: Value = match self.post_json("/query", &body).await {
            Ok(v) => v,
            Err(Error::Api { message, .. }) if is_legacy_missing_query_error(&message) => {
                return self.query_bulk_fallback(queries).await;
            }
            Err(err) => return Err(err),
        };
        if let Some(err) = raw.get("error").and_then(Value::as_str) {
            if is_legacy_missing_query_error(err) {
                return self.query_bulk_fallback(queries).await;
            }
            return Err(Error::Api {
                status: 200,
                message: err.to_owned(),
            });
        }
        let resp: BulkQueryResponse = serde_json::from_value(raw)?;
        Ok(resp.data)
    }

    async fn query_bulk_fallback(&self, queries: Vec<SqlQuery>) -> Result<Vec<Vec<QueryRow>>> {
        let mut results = Vec::with_capacity(queries.len());
        for q in queries {
            results.push(self.query(&q.query, q.bind).await?);
        }
        Ok(results)
    }

    /// Decrypt a KakaoTalk ciphertext payload (`POST /decrypt`).
    pub async fn decrypt(
        &self,
        enc: i32,
        b64_ciphertext: &str,
        user_id: Option<i64>,
    ) -> Result<String> {
        let mut body = json!({
            "enc": enc,
            "b64_ciphertext": b64_ciphertext,
        });
        if let Some(uid) = user_id {
            body["user_id"] = json!(uid);
        }
        let resp: DecryptResponse = self.post_json("/decrypt", &body).await?;
        if let Some(err) = resp.error {
            return Err(Error::Api {
                status: 200,
                message: err,
            });
        }
        Ok(resp.plain_text)
    }

    /// Full-text message search via Iris's SQLCipher index (`POST /search`, Iris v0.36+).
    pub async fn search(&self, req: &SearchRequest) -> Result<Vec<SearchHit>> {
        let resp: SearchResponse = self.post_json("/search", req).await?;
        if let Some(err) = resp.error {
            return Err(Error::Api {
                status: 200,
                message: err,
            });
        }
        Ok(resp.hits)
    }

    // ── Config & AOT ───────────────────────────────────────────────────────────

    /// Fetch the Iris server configuration (`GET /config`).
    pub async fn get_config(&self) -> Result<IrisConfig> {
        self.get_json("/config").await
    }

    /// Alias matching `IrisAPI.get_info()` from `irispy-client`.
    pub async fn get_info(&self) -> Result<IrisConfig> {
        self.get_config().await
    }

    /// Fetch KakaoTalk AOT credentials (`GET /aot`).
    pub async fn get_aot(&self) -> Result<AotToken> {
        let resp: AotResponse = self.get_json("/aot").await?;
        if !resp.success {
            return Err(Error::Api {
                status: 200,
                message: "Iris returned success=false for /aot".into(),
            });
        }
        resp.aot.ok_or_else(|| Error::Api {
            status: 200,
            message: "Iris /aot payload was null".into(),
        })
    }

    /// Update webhook forwarding endpoint (`POST /config/endpoint`).
    pub async fn set_webhook_endpoint(&self, endpoint: &str) -> Result<ApiResponse> {
        self.post_api_response("/config/endpoint", &json!({ "endpoint": endpoint }))
            .await
    }

    /// Update bot display name (`POST /config/botname`).
    pub async fn set_bot_name(&self, botname: &str) -> Result<ApiResponse> {
        self.post_api_response("/config/botname", &json!({ "botname": botname }))
            .await
    }

    /// Update DB polling rate in milliseconds (`POST /config/dbrate`).
    pub async fn set_db_polling_rate(&self, rate_ms: i64) -> Result<ApiResponse> {
        // Iris's ConfigRequest uses LongAsStringSerializer for `rate`.
        self.post_api_response("/config/dbrate", &json!({ "rate": rate_ms.to_string() }))
            .await
    }

    /// Update message send rate in milliseconds (`POST /config/sendrate`).
    pub async fn set_message_send_rate(&self, rate_ms: i64) -> Result<ApiResponse> {
        self.post_api_response("/config/sendrate", &json!({ "rate": rate_ms.to_string() }))
            .await
    }

    /// Update Iris HTTP server port (`POST /config/botport`, applies on restart).
    pub async fn set_bot_port(&self, port: u16) -> Result<ApiResponse> {
        // Iris's ConfigRequest uses IntAsStringSerializer for `port`.
        self.post_api_response("/config/botport", &json!({ "port": port.to_string() }))
            .await
    }

    /// Configure broadcast message type filter (`POST /config/types`). Empty slice clears filter.
    pub async fn set_broadcast_types(&self, types: &[&str]) -> Result<ApiResponse> {
        self.post_api_response("/config/types", &json!({ "types": types }))
            .await
    }

    /// Toggle `extension` metadata block in `/ws` and webhook frames (`POST /config/extension`).
    pub async fn set_extension_enabled(&self, enable: bool) -> Result<ApiResponse> {
        self.post_api_response("/config/extension", &json!({ "enable": enable }))
            .await
    }

    /// Toggle system event broadcasting (`POST /config/systemevents`).
    pub async fn set_system_events_enabled(&self, enable: bool) -> Result<ApiResponse> {
        self.post_api_response("/config/systemevents", &json!({ "enable": enable }))
            .await
    }

    // ── Lookup Endpoints (Iris v0.36+) ─────────────────────────────────────────

    /// List recent chat rooms (`GET /rooms?limit=...`).
    pub async fn list_rooms(&self, limit: Option<u32>) -> Result<Vec<RoomSummary>> {
        let path = match limit {
            Some(l) => format!("/rooms?limit={}", l.clamp(1, 100)),
            None => "/rooms".to_string(),
        };
        let resp: RoomListResponse = self.get_json(&path).await?;
        Ok(resp.rooms)
    }

    /// Get room metadata (`GET /room/{id}`).
    pub async fn get_room_meta(&self, room_id: i64) -> Result<Option<Value>> {
        self.get_payload(&format!("/room/{room_id}")).await
    }

    /// Get room display name (`GET /room/name/{id}`).
    pub async fn get_room_name(&self, room_id: i64) -> Result<Option<String>> {
        let val: Option<Value> = self.get_payload(&format!("/room/name/{room_id}")).await?;
        Ok(val.and_then(|v| {
            v.get("name")
                .and_then(|n| n.as_str())
                .map(ToOwned::to_owned)
        }))
    }

    /// Get room members (`GET /room/{id}/members`).
    pub async fn get_room_members(&self, room_id: i64) -> Result<Vec<RoomMember>> {
        #[derive(Deserialize)]
        struct Wrapper {
            #[serde(default, deserialize_with = "de_null_default")]
            members: Vec<RoomMember>,
        }
        let wrapped: Option<Wrapper> = self
            .get_payload(&format!("/room/{room_id}/members"))
            .await?;
        Ok(wrapped.map(|w| w.members).unwrap_or_default())
    }

    /// Get room open-link metadata (`GET /room/{id}/links`).
    pub async fn get_room_links(&self, room_id: i64) -> Result<Option<Value>> {
        self.get_payload(&format!("/room/{room_id}/links")).await
    }

    /// Get user profile (`GET /user/{id}`).
    pub async fn get_user(&self, user_id: i64) -> Result<Option<UserProfile>> {
        self.get_payload(&format!("/user/{user_id}")).await
    }

    /// Get user display name (`GET /user/name/{id}`).
    pub async fn get_user_name(&self, user_id: i64) -> Result<Option<String>> {
        let val: Option<Value> = self.get_payload(&format!("/user/name/{user_id}")).await?;
        Ok(val.and_then(|v| {
            v.get("name")
                .and_then(|n| n.as_str())
                .map(ToOwned::to_owned)
        }))
    }

    /// Get reactions attached to a chat log (`GET /reactions/{logId}`).
    pub async fn get_reactions(&self, log_id: i64) -> Result<Vec<Reaction>> {
        #[derive(Deserialize)]
        struct Wrapper {
            #[serde(default, deserialize_with = "de_null_default")]
            reactions: Vec<Reaction>,
        }
        let wrapped: Option<Wrapper> = self.get_payload(&format!("/reactions/{log_id}")).await?;
        Ok(wrapped.map(|w| w.reactions).unwrap_or_default())
    }

    // ── Chat Log Endpoints (Iris v0.36+) ───────────────────────────────────────

    /// Paginate messages in a chat room (`GET /chat/{roomId}/messages`).
    pub async fn get_room_messages(
        &self,
        room_id: i64,
        query: &RoomMessagesQuery,
    ) -> Result<MessagePage> {
        let mut params: Vec<(String, String)> = Vec::new();
        if let Some(v) = query.limit {
            params.push(("limit".into(), v.to_string()));
        }
        if let Some(v) = query.before {
            params.push(("before".into(), v.to_string()));
        }
        if let Some(v) = query.after {
            params.push(("after".into(), v.to_string()));
        }
        if let Some(v) = query.around {
            params.push(("around".into(), v.to_string()));
        }
        if let Some(v) = query.user_id {
            params.push(("user_id".into(), v.to_string()));
        }
        if let Some(ref ts) = query.types
            && !ts.is_empty()
        {
            params.push(("types".into(), ts.join(",")));
        }
        if let Some(v) = query.from_created_at {
            params.push(("from_created_at".into(), v.to_string()));
        }
        if let Some(v) = query.to_created_at {
            params.push(("to_created_at".into(), v.to_string()));
        }

        let url = self.endpoint.url(&format!("/chat/{room_id}/messages"));
        let env: PayloadEnvelope<MessagePage> = self.send_get_with_retry(&url, &params).await?;
        Self::unwrap_payload(env)?.ok_or_else(|| Error::Api {
            status: 200,
            message: "empty message page payload".into(),
        })
    }

    /// Fetch a single chat log frame by snowflake ID (`GET /chat/{logId}`).
    pub async fn get_chat(&self, log_id: i64) -> Result<Option<RawIrisEvent>> {
        self.get_payload(&format!("/chat/{log_id}")).await
    }

    /// Recover a deleted message by either its marker ID or original log ID (`GET /chat/{id}/deleted`).
    pub async fn get_deleted_chat(&self, id: i64) -> Result<Option<DeletedRecovery>> {
        self.get_payload(&format!("/chat/{id}/deleted")).await
    }

    /// Fetch the `n`-th previous message in the same room (`GET /chat/{id}/prev/{n}`).
    pub async fn get_previous_frame(&self, log_id: i64, n: u32) -> Result<Option<RawIrisEvent>> {
        self.get_relative_frame(log_id, "prev", n).await
    }

    /// Fetch the `n`-th next message in the same room (`GET /chat/{id}/next/{n}`).
    pub async fn get_next_frame(&self, log_id: i64, n: u32) -> Result<Option<RawIrisEvent>> {
        self.get_relative_frame(log_id, "next", n).await
    }

    async fn get_relative_frame(
        &self,
        log_id: i64,
        direction: &str,
        n: u32,
    ) -> Result<Option<RawIrisEvent>> {
        if n == 0 {
            return Err(Error::InvalidInput("n must be >= 1".into()));
        }
        let val: Option<Value> = self
            .get_payload(&format!("/chat/{log_id}/{direction}/{n}"))
            .await?;
        match val {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Array(mut arr)) => {
                if arr.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(serde_json::from_value(arr.remove(0))?))
                }
            }
            Some(obj) => Ok(Some(serde_json::from_value(obj)?)),
        }
    }

    /// Permanently delete `chat_logs` older than `days` (`DELETE /chat/logs?days=...`).
    pub async fn purge_chat_logs(&self, days: f64) -> Result<PurgeLogsResult> {
        if !days.is_finite() || days <= 0.0 {
            return Err(Error::InvalidInput(format!(
                "purge_chat_logs requires a finite positive number of days, got {days}"
            )));
        }
        let url = self.endpoint.url("/chat/logs");
        let resp = self
            .http
            .delete(&url)
            .timeout(self.timeout)
            .query(&[("days", days.to_string())])
            .send()
            .await?;
        let env: PayloadEnvelope<PurgeLogsResult> = self.parse_response(resp).await?;
        Self::unwrap_payload(env)?.ok_or_else(|| Error::Api {
            status: 200,
            message: "empty purge response".into(),
        })
    }

    // ── Daemon Runtime / Diagnostics (Iris v0.36+) ─────────────────────────────

    /// Fetch full daemon runtime status (`GET /process-status`).
    pub async fn process_status(&self) -> Result<ProcessStatus> {
        self.get_json("/process-status").await
    }

    /// Send a daemon lifecycle command (`"stop"` or `"restart"`) to `POST /process-command`.
    pub async fn process_command(&self, command: &str) -> Result<ApiResponse> {
        self.post_api_response("/process-command", &json!({ "command": command }))
            .await
    }

    /// Fetch dashboard observation status (`GET /dashboard/status`).
    pub async fn dashboard_status(&self) -> Result<DashboardStatus> {
        self.get_json("/dashboard/status").await
    }

    /// Fetch Iris's OpenAPI 3.1 JSON specification (`GET /openapi.json`).
    pub async fn openapi_spec(&self) -> Result<Value> {
        self.get_json("/openapi.json").await
    }

    // ── Internal HTTP Helpers ──────────────────────────────────────────────────

    async fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let url = self.endpoint.url(path);
        self.send_get_with_retry(&url, &[]).await
    }

    pub(crate) async fn send_get_response_with_retry(
        &self,
        url: &str,
        query: &[(String, String)],
    ) -> Result<reqwest::Response> {
        let mut attempt: u32 = 0;
        loop {
            let mut req = self.http.get(url).timeout(self.timeout);
            if !query.is_empty() {
                req = req.query(query);
            }
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if matches!(status.as_u16(), 502..=504) && attempt < self.max_get_retries {
                        attempt += 1;
                        let shift = (attempt - 1).min(10);
                        let backoff = Duration::from_millis(150u64.saturating_mul(1u64 << shift));
                        tokio::time::sleep(backoff).await;
                        continue;
                    }
                    return Ok(resp);
                }
                Err(err) => {
                    let transient = err.is_timeout() || err.is_connect() || err.is_request();
                    if transient && attempt < self.max_get_retries {
                        attempt += 1;
                        let shift = (attempt - 1).min(10);
                        let backoff = Duration::from_millis(150u64.saturating_mul(1u64 << shift));
                        tokio::time::sleep(backoff).await;
                        continue;
                    }
                    return Err(err.into());
                }
            }
        }
    }

    async fn send_get_with_retry<T: DeserializeOwned>(
        &self,
        url: &str,
        query: &[(String, String)],
    ) -> Result<T> {
        let resp = self.send_get_response_with_retry(url, query).await?;
        self.parse_response(resp).await
    }

    async fn post_api_response<B: serde::Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<ApiResponse> {
        let resp: ApiResponse = self.post_json(path, body).await?;
        if !resp.success {
            return Err(Error::Api {
                status: 200,
                message: resp
                    .message
                    .unwrap_or_else(|| format!("Iris {path} returned success=false")),
            });
        }
        Ok(resp)
    }

    async fn post_json<B: serde::Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let resp = self
            .http
            .post(self.endpoint.url(path))
            .timeout(self.timeout)
            .json(body)
            .send()
            .await?;
        self.parse_response(resp).await
    }

    async fn get_payload<T: DeserializeOwned>(&self, path: &str) -> Result<Option<T>> {
        let env: PayloadEnvelope<T> = self.get_json(path).await?;
        Self::unwrap_payload(env)
    }

    fn unwrap_payload<T>(env: PayloadEnvelope<T>) -> Result<Option<T>> {
        if let Some(err) = env.error {
            return Err(Error::Api {
                status: 200,
                message: err,
            });
        }
        if env.success == Some(false) {
            let msg = env.message.unwrap_or_else(|| "request failed".into());
            // "not found" responses from Iris return HTTP 200 + {success: false, message: "...not found"}
            if msg.to_ascii_lowercase().contains("not found")
                || msg.to_ascii_lowercase().contains("not a deleted message")
            {
                return Ok(None);
            }
            return Err(Error::Api {
                status: 200,
                message: msg,
            });
        }
        Ok(env.payload)
    }

    async fn parse_response<T: DeserializeOwned>(&self, resp: reqwest::Response) -> Result<T> {
        let status = resp.status();
        let url = resp.url().to_string();
        let max_bytes = self.max_download_bytes.max(16 * 1024 * 1024);
        let bytes = read_bounded_body(resp, max_bytes, &url).await?;
        let text = String::from_utf8_lossy(&bytes);
        if !status.is_success() {
            let message = serde_json::from_str::<Value>(&text)
                .ok()
                .and_then(|v| {
                    v.get("message")
                        .or_else(|| v.get("error"))
                        .and_then(|m| m.as_str())
                        .map(ToOwned::to_owned)
                })
                .unwrap_or_else(|| text.into_owned());
            return Err(Error::Api {
                status: status.as_u16(),
                message,
            });
        }
        serde_json::from_slice(&bytes).map_err(|e| {
            Error::Message(format!(
                "failed to parse Iris JSON response ({e}): {}",
                text.chars().take(240).collect::<String>()
            ))
        })
    }
}

fn is_legacy_missing_query_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("missing query") || lower.contains("field 'query' is required")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn test_is_legacy_missing_query_error() {
        assert!(is_legacy_missing_query_error("missing query"));
        assert!(is_legacy_missing_query_error("Missing Query field"));
        assert!(is_legacy_missing_query_error(
            "kotlinx.serialization.MissingFieldException: Field 'query' is required"
        ));
        assert!(!is_legacy_missing_query_error("syntax error near SELECT"));
    }

    #[tokio::test]
    async fn test_purge_chat_logs_validation_and_empty_query_bulk() {
        let api = IrisApi::from_url("127.0.0.1:1").unwrap();
        assert!(matches!(
            api.purge_chat_logs(0.0).await,
            Err(Error::InvalidInput(_))
        ));
        assert!(matches!(
            api.purge_chat_logs(-5.0).await,
            Err(Error::InvalidInput(_))
        ));
        assert!(matches!(
            api.purge_chat_logs(f64::NAN).await,
            Err(Error::InvalidInput(_))
        ));
        assert!(matches!(
            api.purge_chat_logs(f64::INFINITY).await,
            Err(Error::InvalidInput(_))
        ));
        assert!(matches!(
            api.purge_chat_logs(f64::NEG_INFINITY).await,
            Err(Error::InvalidInput(_))
        ));

        // Empty query_bulk short-circuits without making any network call.
        let res = api.query_bulk(Vec::new()).await.unwrap();
        assert!(res.is_empty());
    }

    #[tokio::test]
    async fn test_with_timeout_preserves_custom_reqwest_client() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
            let has_header = req.contains("x-custom-iris-test: preserved");
            let body =
                json!({ "bot_name": if has_header { "custom-ok" } else { "lost" } }).to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        });

        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            "x-custom-iris-test",
            reqwest::header::HeaderValue::from_static("preserved"),
        );
        let default_api = IrisApi::new(IrisEndpoint::parse(&addr.to_string()).unwrap())
            .with_connect_timeout(Duration::from_secs(3));
        assert_eq!(default_api.connect_timeout(), Duration::from_secs(3));

        let custom = Client::builder().default_headers(headers).build().unwrap();
        let api = IrisApi::with_client(IrisEndpoint::parse(&addr.to_string()).unwrap(), custom)
            .with_timeout(Duration::from_secs(5))
            .with_connect_timeout(Duration::from_secs(3));
        assert_eq!(api.timeout(), Duration::from_secs(5));
        // Custom `reqwest::Client` is preserved without rebuilding, so `connect_timeout()` does not lie.
        assert_eq!(api.connect_timeout(), Duration::from_secs(10));

        let cfg = api.get_config().await.unwrap();
        assert_eq!(cfg.bot_name, "custom-ok");
        srv.await.unwrap();
    }

    #[tokio::test]
    async fn test_media_input_file_size_cap_and_classic_image_compat() {
        let dir = tempfile::tempdir().unwrap();
        let img_path = dir.path().join("photo.png");
        tokio::fs::write(&img_path, vec![1u8; 64]).await.unwrap();

        let api_small = IrisApi::from_url("127.0.0.1:1")
            .unwrap()
            .with_max_download_bytes(32);
        let err = MediaInput::file(&img_path)
            .resolve(&api_small, MediaKind::Image)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Media(_)));

        let api_ok = IrisApi::from_url("127.0.0.1:1")
            .unwrap()
            .with_max_download_bytes(1024);
        let resolved = MediaInput::file(&img_path)
            .resolve(&api_ok, MediaKind::Image)
            .await
            .unwrap();
        assert!(!resolved.explicit_metadata);
        assert!(resolved.to_image_element().is_string());

        let resolved_named = MediaInput::file(&img_path)
            .with_name("explicit.png")
            .resolve(&api_ok, MediaKind::Image)
            .await
            .unwrap();
        assert!(resolved_named.explicit_metadata);
        assert!(resolved_named.to_image_element().is_object());
        assert_eq!(resolved_named.to_image_element()["name"], "explicit.png");
    }

    #[tokio::test]
    async fn test_fetch_bytes_and_media_url_retry_on_503() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            for attempt in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 2048];
                let _ = sock.read(&mut buf).await.unwrap();
                let resp = if attempt == 0 {
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy".to_string()
                } else {
                    "HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: 3\r\nConnection: close\r\n\r\nPNG".to_string()
                };
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let api = IrisApi::from_url(&addr.to_string())
            .unwrap()
            .with_max_get_retries(2);
        let url = format!("http://{addr}/pic.png");
        let resolved = MediaInput::url(&url)
            .resolve(&api, MediaKind::Image)
            .await
            .unwrap();
        assert_eq!(resolved.bytes, b"PNG");
        assert_eq!(resolved.kind, MediaKind::Image);
        // Classic Iris compat: MediaInput::url without explicit with_name/with_mime emits plain b64 string.
        assert!(!resolved.explicit_metadata);
        assert!(resolved.to_image_element().is_string());
        srv.await.unwrap();
    }

    #[tokio::test]
    async fn test_decrypt_checks_error_field() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 2048];
            let _ = sock.read(&mut buf).await.unwrap();
            let body = json!({ "error": "invalid base64 ciphertext" }).to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        });

        let api = IrisApi::from_url(&addr.to_string()).unwrap();
        let err = api.decrypt(31, "!!!", None).await.unwrap_err();
        assert!(matches!(err, Error::Api { status: 200, .. }));
        assert!(err.to_string().contains("invalid base64 ciphertext"));
        srv.await.unwrap();
    }
}
