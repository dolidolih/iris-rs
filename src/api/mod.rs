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

/// Async client for communicating with an Iris HTTP server.
#[derive(Debug, Clone)]
pub struct IrisApi {
    endpoint: IrisEndpoint,
    http: Client,
}

impl IrisApi {
    /// Create a new `IrisApi` targeting the given endpoint (e.g. `"127.0.0.1:3000"`).
    pub fn new(endpoint: IrisEndpoint) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .expect("failed to build reqwest client");
        Self { endpoint, http }
    }

    /// Create an `IrisApi` from an endpoint string.
    pub fn from_url(url: &str) -> Result<Self> {
        Ok(Self::new(IrisEndpoint::parse(url)?))
    }

    /// Create an `IrisApi` with a custom `reqwest::Client`.
    pub fn with_client(endpoint: IrisEndpoint, http: Client) -> Self {
        Self { endpoint, http }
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

    /// Download arbitrary bytes from an external URL (e.g. KakaoTalk CDN media/avatars).
    pub async fn fetch_bytes(&self, url: &str) -> Result<Bytes> {
        let resp = self.http.get(url).send().await?;
        let status = resp.status();
        if !status.is_success() {
            return Err(Error::Api {
                status: status.as_u16(),
                message: format!("failed to fetch {url}: HTTP {status}"),
            });
        }
        Ok(resp.bytes().await?)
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
        self.post_json("/reply", &body).await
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
            let resolved = img.resolve(&self.http, MediaKind::Image).await?;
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
        self.post_json("/reply", &body).await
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
        let resolved = media.resolve(&self.http, MediaKind::File).await?;
        if resolved.kind == MediaKind::Image {
            let mut body = json!({
                "type": "image_multiple",
                "room": room_id.to_string(),
                "data": [resolved.to_image_element()],
            });
            if let Some(tid) = thread_id {
                body["threadId"] = Value::String(tid.to_string());
            }
            return self.post_json("/reply", &body).await;
        }

        let mut body = json!({
            "type": resolved.kind.reply_type(),
            "room": room_id.to_string(),
            "data": resolved.to_named_object(),
        });
        if let Some(tid) = thread_id {
            body["threadId"] = Value::String(tid.to_string());
        }
        self.post_json("/reply", &body).await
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
    /// that does not yet support bulk `queries`.
    pub async fn query_bulk(&self, queries: Vec<SqlQuery>) -> Result<Vec<Vec<QueryRow>>> {
        let body = json!({ "queries": queries });
        let raw: Value = self.post_json("/query", &body).await?;
        if let Some(err) = raw.get("error").and_then(Value::as_str) {
            if err.to_ascii_lowercase().contains("missing query") {
                let mut results = Vec::with_capacity(queries.len());
                for q in queries {
                    results.push(self.query(&q.query, q.bind).await?);
                }
                return Ok(results);
            }
            return Err(Error::Api {
                status: 200,
                message: err.to_owned(),
            });
        }
        let resp: BulkQueryResponse = serde_json::from_value(raw)?;
        Ok(resp.data)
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
        self.post_json("/config/endpoint", &json!({ "endpoint": endpoint }))
            .await
    }

    /// Update bot display name (`POST /config/botname`).
    pub async fn set_bot_name(&self, botname: &str) -> Result<ApiResponse> {
        self.post_json("/config/botname", &json!({ "botname": botname }))
            .await
    }

    /// Update DB polling rate in milliseconds (`POST /config/dbrate`).
    pub async fn set_db_polling_rate(&self, rate_ms: i64) -> Result<ApiResponse> {
        // Iris's ConfigRequest uses LongAsStringSerializer for `rate`.
        self.post_json("/config/dbrate", &json!({ "rate": rate_ms.to_string() }))
            .await
    }

    /// Update message send rate in milliseconds (`POST /config/sendrate`).
    pub async fn set_message_send_rate(&self, rate_ms: i64) -> Result<ApiResponse> {
        self.post_json("/config/sendrate", &json!({ "rate": rate_ms.to_string() }))
            .await
    }

    /// Update Iris HTTP server port (`POST /config/botport`, applies on restart).
    pub async fn set_bot_port(&self, port: u16) -> Result<ApiResponse> {
        // Iris's ConfigRequest uses IntAsStringSerializer for `port`.
        self.post_json("/config/botport", &json!({ "port": port.to_string() }))
            .await
    }

    /// Configure broadcast message type filter (`POST /config/types`). Empty slice clears filter.
    pub async fn set_broadcast_types(&self, types: &[&str]) -> Result<ApiResponse> {
        self.post_json("/config/types", &json!({ "types": types }))
            .await
    }

    /// Toggle `extension` metadata block in `/ws` and webhook frames (`POST /config/extension`).
    pub async fn set_extension_enabled(&self, enable: bool) -> Result<ApiResponse> {
        self.post_json("/config/extension", &json!({ "enable": enable }))
            .await
    }

    /// Toggle system event broadcasting (`POST /config/systemevents`).
    pub async fn set_system_events_enabled(&self, enable: bool) -> Result<ApiResponse> {
        self.post_json("/config/systemevents", &json!({ "enable": enable }))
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
            #[serde(default)]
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
            #[serde(default)]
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
        let resp = self.http.get(&url).query(&params).send().await?;
        let env: PayloadEnvelope<MessagePage> = Self::parse_response(resp).await?;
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
        let url = self.endpoint.url("/chat/logs");
        let resp = self
            .http
            .delete(&url)
            .query(&[("days", days.to_string())])
            .send()
            .await?;
        let env: PayloadEnvelope<PurgeLogsResult> = Self::parse_response(resp).await?;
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
        self.post_json("/process-command", &json!({ "command": command }))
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
        let resp = self.http.get(self.endpoint.url(path)).send().await?;
        Self::parse_response(resp).await
    }

    async fn post_json<B: serde::Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let resp = self
            .http
            .post(self.endpoint.url(path))
            .json(body)
            .send()
            .await?;
        Self::parse_response(resp).await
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

    async fn parse_response<T: DeserializeOwned>(resp: reqwest::Response) -> Result<T> {
        let status = resp.status();
        let text = resp.text().await?;
        if !status.is_success() {
            let message = serde_json::from_str::<Value>(&text)
                .ok()
                .and_then(|v| {
                    v.get("message")
                        .or_else(|| v.get("error"))
                        .and_then(|m| m.as_str())
                        .map(ToOwned::to_owned)
                })
                .unwrap_or_else(|| text.clone());
            return Err(Error::Api {
                status: status.as_u16(),
                message,
            });
        }
        serde_json::from_str(&text).map_err(|e| {
            Error::Message(format!(
                "failed to parse Iris JSON response ({e}): {}",
                text.chars().take(240).collect::<String>()
            ))
        })
    }
}
