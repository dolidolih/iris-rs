//! First-class offline testing harness ([`TestApp`] & [`MockIrisServer`]) for AI-driven bot development.
//!
//! Lets developers and coding agents write fast, deterministic, zero-network tests for
//! commands, guards, plugins, replies, media, history lookups, KV storage, and WebSocket
//! streaming without needing a rooted Android device running Iris.
//!
//! # Example
//! ```rust
//! use iris_rs::prelude::*;
//! use iris_rs::testing::TestApp;
//!
//! # #[tokio::main]
//! # async fn main() -> Result<()> {
//! let bot = Bot::builder("127.0.0.1:3000")?
//!     .in_memory_kv()?
//!     .on_command("!hi", |ctx| async move {
//!         ctx.reply(format!("Hello, {}!", ctx.sender_name())).await?;
//!         Ok(())
//!     });
//!
//! let app = TestApp::new(bot).await?;
//! let replies = app.send_message("!hi").await?;
//! assert_eq!(replies.texts(), vec!["Hello, Alice!"]);
//! # Ok(())
//! # }
//! ```

use std::collections::{BTreeMap, HashMap};
use std::io::Cursor;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::api::{IrisConfig, QueryRow, Reaction, json_as_i32, json_as_i64};
use crate::bot::Bot;
use crate::endpoint::IrisEndpoint;
use crate::error::Result;
use crate::kv::KvStore;
use crate::models::{MessageExtension, MessageType, RawIrisEvent};

/// A single `/reply` request captured by [`MockIrisServer`].
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedReply {
    pub room_id: i64,
    pub reply_type: String,
    pub data: Value,
    pub thread_id: Option<i64>,
}

impl RecordedReply {
    /// If this is a `"text"` reply, return its text string.
    pub fn as_text(&self) -> Option<&str> {
        if self.reply_type == "text" {
            self.data.as_str()
        } else {
            None
        }
    }

    /// Decode the primary binary payload for a media reply (`image`, `image_multiple`,
    /// `video`, `audio`, `file`), returning `None` for plain text replies or invalid base64.
    pub fn media_bytes(&self) -> Option<Vec<u8>> {
        if self.reply_type == "text" {
            return None;
        }
        decode_media_value(&self.data)
    }

    /// Decode every binary payload carried by this reply (e.g. every image in `image_multiple`).
    pub fn media_all_bytes(&self) -> Vec<Vec<u8>> {
        if self.reply_type == "text" {
            return Vec::new();
        }
        match &self.data {
            Value::Array(items) => items.iter().filter_map(decode_media_value).collect(),
            other => decode_media_value(other).into_iter().collect(),
        }
    }

    /// Extract the filename (`name`) carried by a named media reply (`video`, `audio`, `file`,
    /// or named image object inside `image_multiple`).
    pub fn media_filename(&self) -> Option<&str> {
        match &self.data {
            Value::Object(map) => map.get("name").and_then(Value::as_str),
            Value::Array(items) => items
                .first()
                .and_then(Value::as_object)
                .and_then(|map| map.get("name"))
                .and_then(Value::as_str),
            _ => None,
        }
    }
}

fn decode_media_value(val: &Value) -> Option<Vec<u8>> {
    match val {
        Value::String(b64) => base64::engine::general_purpose::STANDARD.decode(b64).ok(),
        Value::Object(map) => map
            .get("b64")
            .or_else(|| map.get("data"))
            .and_then(Value::as_str)
            .and_then(|b64| base64::engine::general_purpose::STANDARD.decode(b64).ok()),
        Value::Array(items) => items.first().and_then(decode_media_value),
        _ => None,
    }
}

/// A handler or middleware error recorded by [`TestApp`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedError {
    pub event_kind: String,
    pub handler: String,
    pub message: String,
    pub room_id: Option<i64>,
    pub sender_id: Option<i64>,
}

/// A KakaoLink template send captured offline by [`MockIrisServer`].
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedKakaoLink {
    pub app_key: String,
    pub validation_action: String,
    pub template_id: Option<i64>,
    pub template_args: Value,
    pub receiver: Value,
    pub receiver_id: Option<i64>,
    pub receiver_title: Option<String>,
}

/// Collection of replies captured during a single [`TestApp::send`] call.
#[derive(Debug, Clone, Default)]
pub struct RecordedReplies {
    items: Vec<RecordedReply>,
}

impl RecordedReplies {
    pub fn new(items: Vec<RecordedReply>) -> Self {
        Self { items }
    }

    /// All text reply bodies in order.
    pub fn texts(&self) -> Vec<&str> {
        self.items
            .iter()
            .filter_map(RecordedReply::as_text)
            .collect()
    }

    /// The first text reply, if any.
    pub fn first_text(&self) -> Option<&str> {
        self.items.iter().find_map(RecordedReply::as_text)
    }

    /// All non-text (image/media/video/audio/file) replies.
    pub fn media(&self) -> Vec<&RecordedReply> {
        self.items
            .iter()
            .filter(|r| r.reply_type != "text")
            .collect()
    }

    /// Every captured reply.
    pub fn all(&self) -> &[RecordedReply] {
        &self.items
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}

/// Mock user profile stored inside [`MockIrisServer`].
#[derive(Debug, Clone)]
pub struct MockUser {
    pub id: i64,
    pub name: String,
    pub avatar_url: Option<String>,
    /// OpenChat `link_member_type` (`1=HOST`, `2=NORMAL`, `4=MANAGER`, `8=BOT`, `None=REAL_PROFILE`).
    pub link_member_type: Option<i32>,
}

/// Mock room metadata stored inside [`MockIrisServer`].
#[derive(Debug, Clone)]
pub struct MockRoom {
    pub id: i64,
    pub name: String,
    pub room_type: String,
    pub members: Vec<i64>,
}

/// Builder for creating realistic synthetic KakaoTalk events for tests.
#[derive(Debug, Clone)]
pub struct TestMessage {
    pub id: Option<i64>,
    pub room_id: i64,
    pub room_name: String,
    pub sender_id: i64,
    pub sender_name: String,
    pub msg: String,
    pub msg_type: i32,
    pub origin: String,
    pub attachment: Value,
    pub created_at: i64,
    pub prev_id: Option<i64>,
    pub thread_id: Option<i64>,
    pub extension: Option<MessageExtension>,
    pub is_mine: Option<bool>,
}

impl TestMessage {
    /// Create a standard text message from `"Alice"` (id `1001`) in `"TestRoom"` (id `2001`).
    pub fn new(msg: impl Into<String>) -> Self {
        Self {
            id: None,
            room_id: 2001,
            room_name: "TestRoom".into(),
            sender_id: 1001,
            sender_name: "Alice".into(),
            msg: msg.into(),
            msg_type: 1,
            origin: "MSG".into(),
            attachment: json!({ "src_isThread": false }),
            created_at: 1_700_000_000,
            prev_id: None,
            thread_id: None,
            extension: None,
            is_mine: None,
        }
    }

    /// Create a self-authored message (`origin = "WRITE"`, `sender_id = 999_999`, `v.isMine = true`).
    pub fn self_message(msg: impl Into<String>) -> Self {
        let mut m = Self::new(msg).from(999_999, "TestBot").origin("WRITE");
        m.is_mine = Some(true);
        m
    }

    /// Create a KakaoTalk feed event (`type = 0`, `origin = "FEED"`) with `feedType` set.
    pub fn feed(feed_type: i32, mut payload: Value) -> Self {
        if let Value::Object(ref mut map) = payload {
            map.insert("feedType".into(), json!(feed_type));
        } else {
            payload = json!({ "feedType": feed_type });
        }
        Self::new(payload.to_string()).msg_type(0).origin("FEED")
    }

    pub fn id(mut self, id: i64) -> Self {
        self.id = Some(id);
        self
    }

    pub fn from(mut self, user_id: i64, name: impl Into<String>) -> Self {
        self.sender_id = user_id;
        self.sender_name = name.into();
        self
    }

    pub fn in_room(mut self, room_id: i64, name: impl Into<String>) -> Self {
        self.room_id = room_id;
        self.room_name = name.into();
        self
    }

    pub fn msg_type(mut self, msg_type: i32) -> Self {
        self.msg_type = msg_type;
        self
    }

    pub fn openchat(mut self) -> Self {
        self.msg_type |= crate::models::OPEN_CHAT_BIT;
        self
    }

    pub fn origin(mut self, origin: impl Into<String>) -> Self {
        self.origin = origin.into();
        self
    }

    pub fn attachment(mut self, attachment: Value) -> Self {
        self.attachment = attachment;
        self
    }

    /// Set the Unix epoch timestamp (`created_at` in seconds) written into `raw["created_at"]`.
    pub fn created_at(mut self, created_at: i64) -> Self {
        self.created_at = created_at;
        self
    }

    /// Set the preceding log ID (`raw["prev_id"]`) used by legacy recursive-CTE history queries.
    pub fn prev_id(mut self, prev_id: i64) -> Self {
        self.prev_id = Some(prev_id);
        self
    }

    /// Set the thread root ID (`raw["thread_id"]`) for threaded KakaoTalk messages.
    pub fn thread_id(mut self, thread_id: i64) -> Self {
        self.thread_id = Some(thread_id);
        self
    }

    /// Mark this message as a reply (`type = 26`) referencing `src_log_id`.
    pub fn as_reply_to(mut self, src_log_id: i64) -> Self {
        self.msg_type = 26;
        if !self.attachment.is_object() {
            self.attachment = Value::Object(serde_json::Map::new());
        }
        if let Value::Object(ref mut map) = self.attachment {
            map.insert("src_logId".into(), json!(src_log_id));
        }
        self
    }

    /// Mark this message as a thread reply (`src_isThread = true`, `src_logId = thread_log_id`).
    pub fn as_thread_reply_to(mut self, thread_log_id: i64) -> Self {
        if !self.attachment.is_object() {
            self.attachment = Value::Object(serde_json::Map::new());
        }
        if let Value::Object(ref mut map) = self.attachment {
            map.insert("src_logId".into(), json!(thread_log_id));
            map.insert("src_isThread".into(), json!(true));
        }
        self
    }

    /// Turn this message into a photo message (`type = 2`) with an image URL.
    pub fn with_image_url(mut self, url: impl Into<String>) -> Self {
        self.msg_type = 2;
        self.attachment = json!({ "url": url.into() });
        self
    }

    /// Turn this message into a multi-photo message (`type = 27`) with `imageUrls`.
    pub fn with_image_urls<I, S>(mut self, urls: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.msg_type = 27;
        let list: Vec<String> = urls.into_iter().map(Into::into).collect();
        self.attachment = json!({ "imageUrls": list });
        self
    }

    /// Turn this message into a file attachment message (`type = 18`).
    pub fn with_file(mut self, name: impl Into<String>, size: u64, url: impl Into<String>) -> Self {
        self.msg_type = 18;
        self.attachment = json!({
            "name": name.into(),
            "size": size,
            "url": url.into(),
        });
        self
    }

    /// Attach KakaoTalk mention metadata (`attachment.mentions`) for the given user IDs.
    pub fn with_mentions<I>(mut self, user_ids: I) -> Self
    where
        I: IntoIterator<Item = i64>,
    {
        if !self.attachment.is_object() {
            self.attachment = Value::Object(serde_json::Map::new());
        }
        let mentions: Vec<Value> = user_ids
            .into_iter()
            .enumerate()
            .map(|(idx, uid)| json!({ "user_id": uid, "len": 1, "at": [idx + 1] }))
            .collect();
        if let Value::Object(ref mut map) = self.attachment {
            map.insert("mentions".into(), Value::Array(mentions));
        }
        self
    }

    /// Explicitly set `v.isMine` on the synthetic event payload.
    pub fn is_mine(mut self, mine: bool) -> Self {
        self.is_mine = Some(mine);
        self
    }

    /// Attach an Iris v0.36+ `extension` metadata block.
    pub fn extension(mut self, ext: MessageExtension) -> Self {
        self.extension = Some(ext);
        self
    }

    /// Convert into a wire-format [`RawIrisEvent`].
    pub fn into_raw_event(self, default_id: i64) -> RawIrisEvent {
        let id = self.id.unwrap_or(default_id);
        let mut v_obj = json!({ "origin": self.origin, "enc": 31 });
        if let Some(mine) = self.is_mine {
            v_obj["isMine"] = json!(mine);
        }
        let v = v_obj.to_string();
        let attachment_str = self.attachment.to_string();
        let mut raw = json!({
            "_id": id.to_string(),
            "id": id.to_string(),
            "type": self.msg_type.to_string(),
            "chat_id": self.room_id.to_string(),
            "user_id": self.sender_id.to_string(),
            "message": self.msg,
            "attachment": attachment_str,
            "created_at": self.created_at.to_string(),
            "deleted_at": "0",
            "v": v,
        });
        if let Some(prev_id) = self.prev_id {
            raw["prev_id"] = Value::String(prev_id.to_string());
        }
        if let Some(thread_id) = self.thread_id {
            raw["thread_id"] = Value::String(thread_id.to_string());
        }
        RawIrisEvent {
            msg: self.msg,
            room: Some(self.room_name),
            sender: Some(self.sender_name),
            raw,
            extension: self.extension,
        }
    }
}

#[derive(Clone)]
enum MockWsCmd {
    Text(String),
    Ping(Vec<u8>),
    Close,
}

#[derive(Debug, Clone)]
struct MockBotOpenProfile {
    nickname: String,
    avatar_url: Option<String>,
    link_member_type: Option<i32>,
}

#[derive(Default)]
struct MockState {
    config: IrisConfig,
    replies: Vec<RecordedReply>,
    rooms: BTreeMap<i64, MockRoom>,
    users: HashMap<i64, MockUser>,
    /// Optional room-scoped OpenChat `link_member_type` overrides keyed by `(room_id, user_id)`.
    room_member_types: HashMap<(i64, i64), i32>,
    /// Optional room-scoped bot OpenChat profiles (`db2.open_profile`) keyed by `room_id`.
    bot_open_profiles: HashMap<i64, MockBotOpenProfile>,
    /// Optional OpenChat link metadata returned by `GET /room/{id}/links`.
    room_links: HashMap<i64, Value>,
    /// Seeded binary blobs served at `GET /blob/{name}`: `name -> (content_type, bytes)`.
    blobs: HashMap<String, (String, Vec<u8>)>,
    /// Ordered chat logs stored in mock DB (oldest -> newest).
    chat_logs: Vec<RawIrisEvent>,
    reactions: HashMap<i64, Vec<Reaction>>,
    /// Map of original_log_id -> (who, marker_id).
    deleted_map: HashMap<i64, (String, i64)>,
    /// Ordered custom SQL responders invoked before built-in mock SQL tables.
    custom_query_rows: Vec<(String, Vec<QueryRow>)>,
    /// If true, `/reply` responds with HTTP 200 `{success: false, message: ...}`.
    fail_replies_with: Option<String>,
    /// If true, bulk `POST /query {queries: [...]}` returns HTTP 400 `"missing query"` (simulates legacy Iris).
    legacy_query_mode: bool,
    /// If true, `/chat/*` returns HTTP 404 (simulates legacy Iris without `/chat/*` endpoints).
    legacy_endpoints_404: bool,
    /// Number of upcoming GET requests to fail with HTTP 503 before succeeding (for retry tests).
    fail_next_gets_503: u32,
    /// Table name substrings for which `POST /query` returns `SQLITE_ERROR: no such table: <tbl>`.
    missing_table_errors: Vec<String>,
    /// Captured KakaoLink template sends via mock `POST /picker/send`.
    kakaolinks: Vec<RecordedKakaoLink>,
    /// Pending mock KakaoLink picker sessions keyed by `short_key`:
    /// `(app_key, validation_action, validation_params_json)`.
    pending_kakaolink_pickers: HashMap<String, (String, String, Value)>,
    /// Optional forced HTTP error `(status, body)` returned by mock `POST /picker/link`.
    fail_kakaolink_picker_status: Option<(u16, String)>,
    /// Counter of mock `POST /v1/auth/tgt` calls (KakaoLink logins).
    kakaolink_login_count: u32,
    ws_subscribers: u32,
    pongs_received: u32,
    query_count: u32,
}

/// Real local loopback mock Iris HTTP + WebSocket server (`127.0.0.1:<ephemeral>`).
#[derive(Clone)]
pub struct MockIrisServer {
    endpoint: IrisEndpoint,
    state: Arc<Mutex<MockState>>,
    ws_tx: broadcast::Sender<MockWsCmd>,
    next_id: Arc<AtomicI64>,
    task: Arc<tokio::task::JoinHandle<()>>,
}

impl MockIrisServer {
    /// Start a new mock Iris server on an ephemeral localhost port.
    pub async fn start() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let endpoint = IrisEndpoint::parse(&addr.to_string())?;

        let mut initial = MockState {
            config: IrisConfig {
                bot_name: "TestBot".into(),
                bot_http_port: addr.port(),
                web_server_endpoint: String::new(),
                db_polling_rate: 100,
                message_send_rate: 100,
                bot_id: 999_999,
                broadcast_types: None,
                include_system_events: true,
                enable_extension: false,
            },
            ..Default::default()
        };
        initial.rooms.insert(
            2001,
            MockRoom {
                id: 2001,
                name: "TestRoom".into(),
                room_type: "MultiChat".into(),
                members: vec![1001, 999_999],
            },
        );
        initial.users.insert(
            1001,
            MockUser {
                id: 1001,
                name: "Alice".into(),
                avatar_url: Some("https://example.invalid/alice.png".into()),
                link_member_type: Some(2),
            },
        );

        let state = Arc::new(Mutex::new(initial));
        let (ws_tx, _) = broadcast::channel(256);

        let serve_state = state.clone();
        let serve_ws_tx = ws_tx.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let st = serve_state.clone();
                let tx = serve_ws_tx.clone();
                tokio::spawn(async move {
                    let _ = handle_connection(stream, st, tx).await;
                });
            }
        });

        Ok(Self {
            endpoint,
            state,
            ws_tx,
            next_id: Arc::new(AtomicI64::new(10_000)),
            task: Arc::new(handle),
        })
    }

    pub fn endpoint(&self) -> &IrisEndpoint {
        &self.endpoint
    }

    pub fn url(&self) -> &str {
        self.endpoint.authority()
    }

    pub fn next_log_id(&self) -> i64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Configure the mock `IrisConfig` (e.g. `bot_id`).
    pub fn set_bot_id(&self, bot_id: i64) {
        self.state.lock().unwrap().config.bot_id = bot_id;
    }

    /// Seed a room into the mock DB.
    pub fn seed_room(&self, room: MockRoom) {
        self.state.lock().unwrap().rooms.insert(room.id, room);
    }

    /// Seed a user into the mock DB.
    pub fn seed_user(&self, user: MockUser) {
        self.state.lock().unwrap().users.insert(user.id, user);
    }

    /// Seed a room-scoped OpenChat `link_member_type` (`1=HOST`, `2=NORMAL`, `4=MANAGER`, `8=BOT`)
    /// for a specific `(room_id, user_id)` pair.
    pub fn seed_room_member_type(&self, room_id: i64, user_id: i64, link_member_type: i32) {
        self.state
            .lock()
            .unwrap()
            .room_member_types
            .insert((room_id, user_id), link_member_type);
    }

    /// Seed the bot's own OpenChat profile (`db2.open_profile`) for a specific `room_id`.
    ///
    /// Used by 1-bind `db2.open_profile` queries (`WHERE T1.id = ?`) for `User::name()`,
    /// `User::member_type()`, and `Avatar::url()`.
    pub fn seed_bot_open_profile(
        &self,
        room_id: i64,
        nickname: impl Into<String>,
        avatar_url: Option<String>,
        link_member_type: Option<i32>,
    ) {
        self.state.lock().unwrap().bot_open_profiles.insert(
            room_id,
            MockBotOpenProfile {
                nickname: nickname.into(),
                avatar_url,
                link_member_type,
            },
        );
    }

    /// Seed OpenChat link metadata returned by `GET /room/{room_id}/links`.
    pub fn seed_room_links(&self, room_id: i64, links: Value) {
        self.state.lock().unwrap().room_links.insert(room_id, links);
    }

    /// Seed a binary or text blob served at `GET /blob/{name}` with the exact `Content-Type` header.
    pub fn seed_blob(
        &self,
        name: impl Into<String>,
        content_type: impl Into<String>,
        bytes: impl Into<Vec<u8>>,
    ) {
        let key = name.into().trim_start_matches('/').to_owned();
        self.state
            .lock()
            .unwrap()
            .blobs
            .insert(key, (content_type.into(), bytes.into()));
    }

    /// Force `/reply` to return HTTP 200 `{success: false, message}` (or pass `None` to restore).
    pub fn set_fail_replies(&self, message: Option<String>) {
        self.state.lock().unwrap().fail_replies_with = message;
    }

    /// Simulate an older Iris server that rejects bulk `/query` with HTTP 400 `"missing query"`.
    pub fn set_legacy_query_mode(&self, enabled: bool) {
        self.state.lock().unwrap().legacy_query_mode = enabled;
    }

    /// Simulate an older Iris server without `/chat/*` HTTP endpoints (returns HTTP 404),
    /// allowing tests to verify SQL/CTE fallbacks on `get_source`, `get_previous_chat`, and `get_next_chat`.
    pub fn set_legacy_endpoints_404(&self, enabled: bool) {
        self.state.lock().unwrap().legacy_endpoints_404 = enabled;
    }

    /// Fail the next `count` HTTP GET requests with HTTP 503 (for testing retry logic).
    pub fn fail_next_gets(&self, count: u32) {
        self.state.lock().unwrap().fail_next_gets_503 = count;
    }

    /// Total number of `POST /query` calls received by the mock server.
    pub fn query_count(&self) -> u32 {
        self.state.lock().unwrap().query_count
    }

    /// Reset the recorded `POST /query` counter.
    pub fn reset_query_count(&self) {
        self.state.lock().unwrap().query_count = 0;
    }

    /// Append a chat event into the mock `chat_logs` store.
    pub fn seed_chat(&self, event: RawIrisEvent) {
        self.state.lock().unwrap().chat_logs.push(event);
    }

    /// Seed reactions for a log ID.
    pub fn seed_reactions(&self, log_id: i64, reactions: Vec<Reaction>) {
        self.state
            .lock()
            .unwrap()
            .reactions
            .insert(log_id, reactions);
    }

    /// Mark an existing log ID as deleted by `"writer"` or `"admin"`.
    pub fn mark_deleted(&self, original_log_id: i64, who: &str, marker_id: i64) {
        self.state
            .lock()
            .unwrap()
            .deleted_map
            .insert(original_log_id, (who.to_owned(), marker_id));
    }

    /// Register custom mock SQL rows returned whenever a `/query` contains `sql_substring`.
    ///
    /// Overlapping needles are matched deterministically by longest matching substring first
    /// (tie-breaking by most recently registered).
    pub fn mock_query(&self, sql_substring: impl Into<String>, rows: Vec<QueryRow>) {
        let needle = sql_substring.into();
        let mut st = self.state.lock().unwrap();
        if let Some(pos) = st.custom_query_rows.iter().position(|(n, _)| n == &needle) {
            st.custom_query_rows.remove(pos);
        }
        st.custom_query_rows.push((needle, rows));
    }

    /// Push a [`RawIrisEvent`] to all live `/ws` WebSocket subscribers.
    pub fn broadcast_event(&self, event: &RawIrisEvent) -> usize {
        let payload = serde_json::to_string(event).expect("RawIrisEvent serializes");
        self.ws_tx.send(MockWsCmd::Text(payload)).unwrap_or(0)
    }

    /// Send a WebSocket Ping frame to all connected `/ws` subscribers.
    pub fn send_ws_ping(&self, payload: impl Into<Vec<u8>>) -> usize {
        self.ws_tx
            .send(MockWsCmd::Ping(payload.into()))
            .unwrap_or(0)
    }

    /// Forcefully close all currently connected `/ws` WebSocket subscriber loops.
    ///
    /// Useful for testing `on_reconnect` callbacks and exponential reconnect backoff.
    pub fn disconnect_ws_clients(&self) {
        let _ = self.ws_tx.send(MockWsCmd::Close);
    }

    fn find_chat_meta(&self, log_id: i64) -> Option<(i64, String, i64, String)> {
        let st = self.state.lock().unwrap();
        let ev = st.chat_logs.iter().find(|e| event_id(e) == log_id)?;
        Some((
            event_chat_id(ev),
            ev.room.clone().unwrap_or_else(|| "TestRoom".into()),
            event_user_id(ev),
            ev.sender.clone().unwrap_or_else(|| "Alice".into()),
        ))
    }

    /// Number of WebSocket Pong frames received from connected clients.
    pub fn ws_pongs_received(&self) -> u32 {
        self.state.lock().unwrap().pongs_received
    }

    /// Snapshot all recorded `/reply` calls.
    pub fn recorded_replies(&self) -> Vec<RecordedReply> {
        self.state.lock().unwrap().replies.clone()
    }

    /// Take and clear all recorded `/reply` calls.
    pub fn drain_replies(&self) -> Vec<RecordedReply> {
        let mut st = self.state.lock().unwrap();
        std::mem::take(&mut st.replies)
    }

    /// Number of currently connected `/ws` subscribers.
    pub fn ws_subscribers(&self) -> u32 {
        self.state.lock().unwrap().ws_subscribers
    }

    /// Simulate a missing SQLite table (`SQLITE_ERROR: no such table: <table>`) on `POST /query`
    /// whenever the SQL references `table_substr` (e.g. `"db2.friends"`).
    pub fn simulate_missing_table(&self, table_substr: impl Into<String>) {
        self.state
            .lock()
            .unwrap()
            .missing_table_errors
            .push(table_substr.into());
    }

    /// Clear all simulated missing-table errors.
    pub fn clear_missing_tables(&self) {
        self.state.lock().unwrap().missing_table_errors.clear();
    }

    /// Force mock KakaoLink `POST /picker/link` to return a specific HTTP error status/body
    /// (or pass `None` to restore normal mock picker responses).
    pub fn set_fail_kakaolink_picker_status(&self, failure: Option<(u16, String)>) {
        self.state.lock().unwrap().fail_kakaolink_picker_status = failure;
    }

    /// Number of mock KakaoLink TGT login requests (`POST /v1/auth/tgt`) received.
    pub fn kakaolink_login_count(&self) -> u32 {
        self.state.lock().unwrap().kakaolink_login_count
    }

    /// Snapshot all recorded offline KakaoLink template sends.
    pub fn recorded_kakaolinks(&self) -> Vec<RecordedKakaoLink> {
        self.state.lock().unwrap().kakaolinks.clone()
    }

    /// Take and clear all recorded offline KakaoLink template sends.
    pub fn drain_kakaolinks(&self) -> Vec<RecordedKakaoLink> {
        let mut st = self.state.lock().unwrap();
        std::mem::take(&mut st.kakaolinks)
    }
}

impl Drop for MockIrisServer {
    fn drop(&mut self) {
        if Arc::strong_count(&self.task) == 1 {
            self.task.abort();
        }
    }
}

/// High-level deterministic test runner wrapping a [`Bot`] and a [`MockIrisServer`].
pub struct TestApp {
    bot: Bot,
    server: MockIrisServer,
    errors: Arc<Mutex<Vec<RecordedError>>>,
}

impl TestApp {
    /// Attach `bot` to a fresh local [`MockIrisServer`] with isolated in-memory KV storage.
    pub async fn new(bot: Bot) -> Result<Self> {
        let server = MockIrisServer::start().await?;
        let kv = KvStore::in_memory()?;
        kv.ensure_defaults()?;
        let errors = Arc::new(Mutex::new(Vec::new()));
        let err_sink = Arc::clone(&errors);
        #[allow(unused_mut)]
        let mut bot = bot
            .with_endpoint(server.endpoint().clone())
            .kv(kv)
            .auto_fetch_long_message(false)
            .on_error(move |err_ctx| {
                let sink = Arc::clone(&err_sink);
                async move {
                    sink.lock().unwrap().push(RecordedError {
                        event_kind: err_ctx.event.clone(),
                        handler: err_ctx.handler.clone(),
                        message: err_ctx.error.to_string(),
                        room_id: err_ctx.chat.as_ref().map(|c| c.room.id),
                        sender_id: err_ctx.chat.as_ref().map(|c| c.sender.id),
                    });
                    Ok(())
                }
            });
        #[cfg(feature = "kakaolink")]
        {
            bot = bot.with_kakaolink_mock_base(server.endpoint().http_base());
        }
        bot.set_bot_id(999_999);
        Ok(Self {
            bot,
            server,
            errors,
        })
    }

    /// Attach `bot` to a fresh [`MockIrisServer`], keeping `bot`'s existing [`KvStore`].
    pub async fn with_existing_kv(bot: Bot) -> Result<Self> {
        let server = MockIrisServer::start().await?;
        let errors = Arc::new(Mutex::new(Vec::new()));
        let err_sink = Arc::clone(&errors);
        #[allow(unused_mut)]
        let mut bot = bot
            .with_endpoint(server.endpoint().clone())
            .auto_fetch_long_message(false)
            .on_error(move |err_ctx| {
                let sink = Arc::clone(&err_sink);
                async move {
                    sink.lock().unwrap().push(RecordedError {
                        event_kind: err_ctx.event.clone(),
                        handler: err_ctx.handler.clone(),
                        message: err_ctx.error.to_string(),
                        room_id: err_ctx.chat.as_ref().map(|c| c.room.id),
                        sender_id: err_ctx.chat.as_ref().map(|c| c.sender.id),
                    });
                    Ok(())
                }
            });
        #[cfg(feature = "kakaolink")]
        {
            bot = bot.with_kakaolink_mock_base(server.endpoint().http_base());
        }
        bot.set_bot_id(999_999);
        Ok(Self {
            bot,
            server,
            errors,
        })
    }

    pub fn bot(&self) -> &Bot {
        &self.bot
    }

    pub fn server(&self) -> &MockIrisServer {
        &self.server
    }

    pub fn kv(&self) -> &KvStore {
        self.bot.kv_store()
    }

    /// Snapshot all recorded handler/middleware errors captured since the last `take_errors()`.
    pub fn errors(&self) -> Vec<RecordedError> {
        self.errors.lock().unwrap().clone()
    }

    /// Take and clear all recorded handler/middleware errors.
    pub fn take_errors(&self) -> Vec<RecordedError> {
        let mut guard = self.errors.lock().unwrap();
        std::mem::take(&mut *guard)
    }

    /// Return the most recent recorded handler/middleware error, if any.
    pub fn last_error(&self) -> Option<RecordedError> {
        self.errors.lock().unwrap().last().cloned()
    }

    /// Snapshot all offline KakaoLink template sends recorded by [`MockIrisServer`].
    pub fn recorded_kakaolinks(&self) -> Vec<RecordedKakaoLink> {
        self.server.recorded_kakaolinks()
    }

    /// Take and clear all offline KakaoLink template sends recorded by [`MockIrisServer`].
    pub fn drain_kakaolinks(&self) -> Vec<RecordedKakaoLink> {
        self.server.drain_kakaolinks()
    }

    /// Add `user_id` to the test bot's `admin` list.
    pub fn add_admin(&self, user_id: i64) -> Result<()> {
        self.bot.kv_store().add_admin(user_id)?;
        Ok(())
    }

    /// Add `user_id` to the test bot's `ban` list.
    pub fn ban_user(&self, user_id: i64) -> Result<()> {
        self.bot.kv_store().add_ban(user_id)?;
        Ok(())
    }

    /// Seed a user profile in the mock Iris server.
    pub fn seed_user(&self, user: MockUser) {
        self.server.seed_user(user);
    }

    /// Seed a room in the mock Iris server.
    pub fn seed_room(&self, room: MockRoom) {
        self.server.seed_room(room);
    }

    /// Seed a historical chat message in the mock Iris DB and return its snowflake ID.
    pub fn seed_chat(&self, msg: TestMessage) -> i64 {
        let id = msg.id.unwrap_or_else(|| self.server.next_log_id());
        let event = msg.id(id).into_raw_event(id);
        self.server.seed_chat(event);
        id
    }

    /// Send a plain text message from default user `"Alice"` (`1001`) in `"TestRoom"` (`2001`),
    /// await all handlers deterministically, and return every reply sent.
    pub async fn send_message(&self, text: impl Into<String>) -> Result<RecordedReplies> {
        self.send(TestMessage::new(text)).await
    }

    /// Send a plain text message as a specific user in `"TestRoom"` (`2001`),
    /// awaiting all handlers deterministically and returning every reply sent.
    pub async fn send_as(
        &self,
        user_id: i64,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<RecordedReplies> {
        self.send(TestMessage::new(text).from(user_id, name)).await
    }

    /// Send a plain text message from default user `"Alice"` (`1001`) in a specific room,
    /// awaiting all handlers deterministically and returning every reply sent.
    pub async fn send_in_room(
        &self,
        room_id: i64,
        room_name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<RecordedReplies> {
        self.send(TestMessage::new(text).in_room(room_id, room_name))
            .await
    }

    /// Trigger a member-join event (`origin = "NEWMEM"`, `EventKind::NewMember`)
    /// in `"TestRoom"` (`2001`) and return every reply sent.
    pub async fn trigger_new_member(
        &self,
        user_id: i64,
        name: impl Into<String>,
    ) -> Result<RecordedReplies> {
        self.trigger_new_member_in_room(2001, "TestRoom", user_id, name)
            .await
    }

    /// Trigger a member-join event (`origin = "NEWMEM"`, `EventKind::NewMember`)
    /// in a specific room and return every reply sent.
    pub async fn trigger_new_member_in_room(
        &self,
        room_id: i64,
        room_name: impl Into<String>,
        user_id: i64,
        name: impl Into<String>,
    ) -> Result<RecordedReplies> {
        let name = name.into();
        let feed = json!({
            "feedType": 4,
            "members": [{ "userId": user_id, "nickName": name }],
        })
        .to_string();
        self.send(
            TestMessage::new(feed)
                .in_room(room_id, room_name)
                .from(user_id, name)
                .msg_type(0)
                .origin("NEWMEM"),
        )
        .await
    }

    /// Trigger a member-leave event (`origin = "DELMEM"`, `EventKind::DelMember`)
    /// in `"TestRoom"` (`2001`) and return every reply sent.
    pub async fn trigger_del_member(
        &self,
        user_id: i64,
        name: impl Into<String>,
    ) -> Result<RecordedReplies> {
        self.trigger_del_member_in_room(2001, "TestRoom", user_id, name)
            .await
    }

    /// Trigger a member-leave event (`origin = "DELMEM"`, `EventKind::DelMember`)
    /// in a specific room and return every reply sent.
    pub async fn trigger_del_member_in_room(
        &self,
        room_id: i64,
        room_name: impl Into<String>,
        user_id: i64,
        name: impl Into<String>,
    ) -> Result<RecordedReplies> {
        let name = name.into();
        let feed = json!({
            "feedType": 2,
            "member": { "userId": user_id, "nickName": name },
        })
        .to_string();
        self.send(
            TestMessage::new(feed)
                .in_room(room_id, room_name)
                .from(user_id, name)
                .msg_type(0)
                .origin("DELMEM"),
        )
        .await
    }

    /// Trigger a message deletion marker event (`SYNCDLMSG` / `SYNCMODMSG`, `EventKind::Deleted`)
    /// for `original_log_id`, automatically registering it with [`MockIrisServer::mark_deleted`]
    /// so `ctx.get_deleted_recovery()` succeeds inside `on_deleted` handlers.
    pub async fn trigger_deleted(
        &self,
        original_log_id: i64,
        who: &str,
    ) -> Result<RecordedReplies> {
        let marker_id = self.server.next_log_id();
        self.server.mark_deleted(original_log_id, who, marker_id);

        let origin = if who.eq_ignore_ascii_case("admin") {
            "SYNCMODMSG"
        } else {
            "SYNCDLMSG"
        };
        let feed = json!({
            "feedType": 14,
            "logId": original_log_id,
        })
        .to_string();

        let mut msg = TestMessage::new(feed)
            .id(marker_id)
            .msg_type(0)
            .origin(origin);

        if let Some((room_id, room_name, sender_id, sender_name)) =
            self.server.find_chat_meta(original_log_id)
        {
            msg = msg.in_room(room_id, room_name).from(sender_id, sender_name);
        }

        self.send(msg).await
    }

    /// Deterministically fire all registered `on_ready` closures and `EventHandler::on_ready`
    /// callbacks against this test bot, returning every reply sent.
    pub async fn trigger_ready(&self) -> Result<RecordedReplies> {
        self.server.drain_replies();
        self.bot.trigger_ready().await?;
        Ok(RecordedReplies::new(self.server.drain_replies()))
    }

    /// Deterministically fire all registered `on_shutdown` closures and `EventHandler::on_shutdown`
    /// callbacks against this test bot, returning every reply sent.
    pub async fn trigger_shutdown(&self) -> Result<RecordedReplies> {
        self.server.drain_replies();
        self.bot.trigger_shutdown().await?;
        Ok(RecordedReplies::new(self.server.drain_replies()))
    }

    /// Deliver `msg` through the bot's real built-in HTTP/1.1 webhook server (`serve_webhook_listener`),
    /// exercising JSON parsing, secret validation (if configured via `secret`), and dispatch end-to-end.
    pub async fn send_webhook(
        &self,
        msg: TestMessage,
        secret: Option<&str>,
    ) -> Result<RecordedReplies> {
        self.server.drain_replies();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let bot = self.bot.clone().without_lifecycle_hooks();
        let srv = tokio::spawn(async move {
            bot.serve_webhook_listener(listener, async move {
                let _ = stop_rx.await;
            })
            .await
        });

        let id = msg.id.unwrap_or_else(|| self.server.next_log_id());
        let event = msg.into_raw_event(id);
        self.server.seed_chat(event.clone());

        let mut req = self
            .bot
            .api()
            .http_client()
            .post(format!("http://{addr}/webhook"))
            .json(&event);
        if let Some(sec) = secret {
            req = req.header("X-Iris-Secret", sec);
        }
        let resp = req.send().await?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();

        let _ = stop_tx.send(());
        srv.await
            .map_err(|e| crate::Error::msg(format!("webhook task panicked: {e}")))??;

        if !status.is_success() {
            return Err(crate::Error::Api {
                status: status.as_u16(),
                message: body,
            });
        }
        Ok(RecordedReplies::new(self.server.drain_replies()))
    }

    /// Deterministically execute a named scheduled job registered via `Bot::every` /
    /// `Bot::every_immediate` once, returning every reply sent (or `Err(Error::InvalidInput)`
    /// if no scheduled job with `name` exists).
    pub async fn run_job(&self, name: &str) -> Result<RecordedReplies> {
        self.server.drain_replies();
        let found = self.bot.run_scheduled_job(name).await?;
        if !found {
            return Err(crate::Error::InvalidInput(format!(
                "no scheduled job named '{name}' registered on bot"
            )));
        }
        Ok(RecordedReplies::new(self.server.drain_replies()))
    }

    /// Send a customized [`TestMessage`], await all handlers deterministically,
    /// and return every reply sent during this dispatch.
    pub async fn send(&self, msg: TestMessage) -> Result<RecordedReplies> {
        self.server.drain_replies();
        let id = msg.id.unwrap_or_else(|| self.server.next_log_id());
        let event = msg.into_raw_event(id);
        self.server.seed_chat(event.clone());
        self.bot.handle_raw_event(event).await?;
        Ok(RecordedReplies::new(self.server.drain_replies()))
    }

    /// Seed `msg` into the mock server and dispatch it via `handle_raw_event`
    /// WITHOUT draining recorded replies.
    ///
    /// Makes interactive `ctx.ask(...)` and `ctx.wait_for_*` tests concise and clean.
    pub async fn dispatch(&self, msg: TestMessage) -> Result<()> {
        let id = msg.id.unwrap_or_else(|| self.server.next_log_id());
        let event = msg.into_raw_event(id);
        self.server.seed_chat(event.clone());
        self.bot.handle_raw_event(event).await
    }

    /// Spawn handling of `msg` on a background task (without draining replies),
    /// useful for testing interactive `ctx.ask(...)` / `ctx.wait_for_*` conversation flows.
    pub fn spawn(&self, msg: TestMessage) -> tokio::task::JoinHandle<Result<()>> {
        let id = msg.id.unwrap_or_else(|| self.server.next_log_id());
        let event = msg.into_raw_event(id);
        self.server.seed_chat(event.clone());
        let bot = self.bot.clone();
        tokio::spawn(async move { bot.handle_raw_event(event).await })
    }

    /// Wait up to `timeout` until at least `count` replies have been recorded on the mock server.
    pub async fn wait_for_replies(
        &self,
        count: usize,
        timeout: std::time::Duration,
    ) -> RecordedReplies {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let current = self.server.recorded_replies();
            if current.len() >= count || tokio::time::Instant::now() >= deadline {
                return RecordedReplies::new(current);
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}

// ── Minimal Local HTTP/1.1 + WebSocket Server Implementation ───────────────────

struct PrefixedStream {
    prefix: Cursor<Vec<u8>>,
    inner: TcpStream,
}

impl AsyncRead for PrefixedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let pos = self.prefix.position() as usize;
        let data = self.prefix.get_ref();
        if pos < data.len() {
            let remaining = &data[pos..];
            let to_copy = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..to_copy]);
            self.prefix.set_position((pos + to_copy) as u64);
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for PrefixedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    state: Arc<Mutex<MockState>>,
    ws_tx: broadcast::Sender<MockWsCmd>,
) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 2048];

    // Read until end of HTTP headers (\r\n\r\n).
    let header_end = loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = find_subsequence(&buf, b"\r\n\r\n") {
            break pos + 4;
        }
        if buf.len() > 65536 {
            return Ok(());
        }
    };

    let header_str = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_str.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_owned();
    let full_target = parts.next().unwrap_or("/").to_owned();

    let mut content_length: usize = 0;
    let mut is_ws_upgrade = false;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse().unwrap_or(0);
            } else if k.eq_ignore_ascii_case("upgrade")
                && v.trim().eq_ignore_ascii_case("websocket")
            {
                is_ws_upgrade = true;
            }
        }
    }

    if is_ws_upgrade && full_target.starts_with("/ws") {
        let prefixed = PrefixedStream {
            prefix: Cursor::new(buf),
            inner: stream,
        };
        if let Ok(ws) = tokio_tungstenite::accept_async(prefixed).await {
            state.lock().unwrap().ws_subscribers += 1;
            let (mut write, mut read) = ws.split();
            let mut rx = ws_tx.subscribe();
            loop {
                tokio::select! {
                    recv = rx.recv() => {
                        match recv {
                            Ok(MockWsCmd::Text(msg)) => {
                                if write.send(WsMessage::Text(msg.into())).await.is_err() {
                                    break;
                                }
                            }
                            Ok(MockWsCmd::Ping(data)) => {
                                if write.send(WsMessage::Ping(data.into())).await.is_err() {
                                    break;
                                }
                            }
                            Ok(MockWsCmd::Close) => {
                                let _ = write.send(WsMessage::Close(None)).await;
                                let _ = write.close().await;
                                break;
                            }
                            Err(broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    incoming = read.next() => {
                        match incoming {
                            Some(Ok(WsMessage::Ping(p))) => {
                                if write.send(WsMessage::Pong(p)).await.is_err() {
                                    break;
                                }
                            }
                            Some(Ok(WsMessage::Pong(_))) => {
                                state.lock().unwrap().pongs_received += 1;
                            }
                            Some(Ok(WsMessage::Close(_))) | Some(Err(_)) | None => break,
                            Some(Ok(_)) => {}
                        }
                    }
                }
            }
            let mut st = state.lock().unwrap();
            st.ws_subscribers = st.ws_subscribers.saturating_sub(1);
        }
        return Ok(());
    }

    // Read remaining HTTP request body if needed.
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_length);

    let (path, query_str) = full_target
        .split_once('?')
        .map(|(p, q)| (p.to_owned(), q.to_owned()))
        .unwrap_or((full_target, String::new()));

    let resp = route_http(&method, &path, &query_str, &body, &state);
    let reason = match resp.status {
        200 => "OK",
        302 => "Found",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "OK",
    };
    let mut head = format!(
        "HTTP/1.1 {} {reason}\r\nContent-Type: {}\r\nContent-Length: {}\r\n",
        resp.status,
        resp.content_type,
        resp.body.len()
    );
    for (k, v) in &resp.extra_headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("Connection: close\r\n\r\n");
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&resp.body).await?;
    stream.flush().await?;
    Ok(())
}

struct MockHttpResponse {
    status: u16,
    content_type: String,
    body: Vec<u8>,
    extra_headers: Vec<(String, String)>,
}

fn json_response(status: u16, value: Value) -> MockHttpResponse {
    MockHttpResponse {
        status,
        content_type: "application/json".to_owned(),
        body: value.to_string().into_bytes(),
        extra_headers: Vec::new(),
    }
}

fn raw_response(status: u16, content_type: impl Into<String>, body: Vec<u8>) -> MockHttpResponse {
    MockHttpResponse {
        status,
        content_type: content_type.into(),
        body,
        extra_headers: Vec::new(),
    }
}

fn raw_response_with_headers(
    status: u16,
    content_type: impl Into<String>,
    body: Vec<u8>,
    extra_headers: Vec<(String, String)>,
) -> MockHttpResponse {
    MockHttpResponse {
        status,
        content_type: content_type.into(),
        body,
        extra_headers,
    }
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn parse_query_params(q: &str) -> HashMap<String, String> {
    url::form_urlencoded::parse(q.as_bytes())
        .into_owned()
        .collect()
}

fn event_id(ev: &RawIrisEvent) -> i64 {
    ev.raw
        .get("id")
        .or_else(|| ev.raw.get("_id"))
        .and_then(json_as_i64)
        .unwrap_or(0)
}

fn event_chat_id(ev: &RawIrisEvent) -> i64 {
    ev.raw.get("chat_id").and_then(json_as_i64).unwrap_or(0)
}

fn event_user_id(ev: &RawIrisEvent) -> i64 {
    ev.raw.get("user_id").and_then(json_as_i64).unwrap_or(0)
}

fn event_created_at(ev: &RawIrisEvent) -> i64 {
    ev.raw.get("created_at").and_then(json_as_i64).unwrap_or(0)
}

fn event_type_code(ev: &RawIrisEvent) -> i32 {
    ev.raw.get("type").and_then(json_as_i32).unwrap_or(0)
}

fn event_origin(ev: &RawIrisEvent) -> String {
    match ev.raw.get("v") {
        Some(Value::String(s)) => serde_json::from_str::<Value>(s)
            .ok()
            .and_then(|v| {
                v.get("origin")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            })
            .unwrap_or_default(),
        Some(Value::Object(map)) => map
            .get("origin")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .unwrap_or_default(),
        _ => String::new(),
    }
}

fn event_type_name(ev: &RawIrisEvent) -> String {
    if let Some(name) = ev
        .extension
        .as_ref()
        .and_then(|ext| ext.type_name.as_deref())
    {
        return name.to_owned();
    }
    MessageType::classify(event_type_code(ev), &event_origin(ev)).to_owned()
}

fn event_matches_types(ev: &RawIrisEvent, types: &[String]) -> bool {
    if types.is_empty() {
        return true;
    }
    let type_name = event_type_name(ev);
    let code = event_type_code(ev);
    let base = MessageType::base_type(code);
    types.iter().any(|t| {
        let trimmed = t.trim();
        if trimmed.is_empty() {
            return false;
        }
        if type_name.eq_ignore_ascii_case(trimmed) {
            return true;
        }
        trimmed
            .parse::<i32>()
            .ok()
            .is_some_and(|n| code == n || base == n)
    })
}

fn raw_str_field(raw: &Value, key: &str) -> Option<String> {
    raw.get(key).and_then(|v| match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    })
}

fn raw_event_to_query_row(ev: &RawIrisEvent) -> QueryRow {
    let mut row = QueryRow::new();
    if let Value::Object(map) = &ev.raw {
        for (k, v) in map {
            let val = match v {
                Value::Null => None,
                Value::String(s) => Some(s.clone()),
                other => Some(other.to_string()),
            };
            row.insert(k.clone(), val);
        }
    }
    row
}

fn route_http(
    method: &str,
    path: &str,
    query_str: &str,
    body: &[u8],
    state: &Arc<Mutex<MockState>>,
) -> MockHttpResponse {
    let params = parse_query_params(query_str);
    let json_body: Value = serde_json::from_slice(body).unwrap_or(Value::Null);

    if method == "GET" {
        let mut st = state.lock().unwrap();
        if st.fail_next_gets_503 > 0 {
            st.fail_next_gets_503 -= 1;
            return json_response(
                503,
                json!({"success": false, "message": "temporary unavailable"}),
            );
        }
    }

    if path.starts_with("/chat/") && state.lock().unwrap().legacy_endpoints_404 {
        return json_response(404, json!({"success": false, "message": "not found"}));
    }

    match (method, path) {
        ("POST", "/reply") => {
            if let Some(err_msg) = state.lock().unwrap().fail_replies_with.clone() {
                return json_response(200, json!({"success": false, "message": err_msg}));
            }
            let room_id = json_body.get("room").and_then(json_as_i64).unwrap_or(0);
            let reply_type = json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("text")
                .to_owned();
            let data = json_body.get("data").cloned().unwrap_or(Value::Null);
            let thread_id = json_body.get("threadId").and_then(json_as_i64);

            state.lock().unwrap().replies.push(RecordedReply {
                room_id,
                reply_type,
                data,
                thread_id,
            });
            json_response(200, json!({"success": true, "message": "Enqueued"}))
        }

        ("GET", "/config") => {
            let cfg = state.lock().unwrap().config.clone();
            raw_response(200, "application/json", serde_json::to_vec(&cfg).unwrap())
        }

        ("POST", p) if p.starts_with("/config/") => {
            let key = &p["/config/".len()..];
            let mut st = state.lock().unwrap();
            match key {
                "endpoint" => {
                    st.config.web_server_endpoint =
                        json_body["endpoint"].as_str().unwrap_or("").to_owned();
                }
                "botname" => {
                    st.config.bot_name = json_body["botname"].as_str().unwrap_or("").to_owned();
                }
                "dbrate" => {
                    if let Some(r) = json_body["rate"].as_str().and_then(|s| s.parse().ok()) {
                        st.config.db_polling_rate = r;
                    }
                }
                "sendrate" => {
                    if let Some(r) = json_body["rate"].as_str().and_then(|s| s.parse().ok()) {
                        st.config.message_send_rate = r;
                    }
                }
                "botport" => {
                    if let Some(port) = json_body["port"].as_str().and_then(|s| s.parse().ok()) {
                        st.config.bot_http_port = port;
                    }
                }
                "types" => {
                    let list: Vec<String> = json_body["types"]
                        .as_array()
                        .map(|a| {
                            a.iter()
                                .filter_map(|x| x.as_str().map(ToOwned::to_owned))
                                .collect()
                        })
                        .unwrap_or_default();
                    st.config.broadcast_types = if list.is_empty() { None } else { Some(list) };
                }
                "extension" => {
                    st.config.enable_extension = json_body["enable"].as_bool().unwrap_or(false);
                }
                "systemevents" => {
                    st.config.include_system_events = json_body["enable"].as_bool().unwrap_or(true);
                }
                _ => {
                    return json_response(
                        500,
                        json!({"success": false, "message": format!("Unknown config {key}")}),
                    );
                }
            }
            json_response(200, json!({"success": true, "message": "success"}))
        }

        ("GET", "/aot") => json_response(
            200,
            json!({
                "success": true,
                "aot": {
                    "access_token": "mock-access-token",
                    "refresh_token": "mock-refresh-token",
                    "token_type": "bearer",
                    "d_id": "mock-device-id"
                }
            }),
        ),

        ("POST", "/decrypt") => {
            let ct = json_body["b64_ciphertext"].as_str().unwrap_or("");
            json_response(200, json!({"plain_text": format!("decrypted:{ct}")}))
        }

        ("POST", "/query") => {
            let mut st = state.lock().unwrap();
            st.query_count += 1;
            if let Some(queries) = json_body.get("queries").and_then(Value::as_array) {
                if st.legacy_query_mode {
                    return json_response(400, json!({"error": "missing query"}));
                }
                let mut results = Vec::new();
                for q in queries {
                    let sql = q["query"].as_str().unwrap_or("");
                    if let Some(tbl) = find_missing_table(&st, sql) {
                        return json_response(
                            500,
                            json!({"error": format!("SQLITE_ERROR: no such table: {tbl}")}),
                        );
                    }
                    let bind = q["bind"].as_array().cloned().unwrap_or_default();
                    results.push(eval_mock_sql(&st, sql, &bind));
                }
                json_response(200, json!({"data": results}))
            } else {
                let sql = json_body["query"].as_str().unwrap_or("");
                if let Some(tbl) = find_missing_table(&st, sql) {
                    return json_response(
                        500,
                        json!({"error": format!("SQLITE_ERROR: no such table: {tbl}")}),
                    );
                }
                let bind = json_body["bind"].as_array().cloned().unwrap_or_default();
                let rows = eval_mock_sql(&st, sql, &bind);
                json_response(200, json!({"data": rows}))
            }
        }

        // ── Offline KakaoLink mock endpoints (used by `KakaoLinkEndpoints::mock_local`) ──
        ("POST", "/v1/auth/tgt") => {
            state.lock().unwrap().kakaolink_login_count += 1;
            json_response(200, json!({"code": 0, "token": "mock-tgt-token"}))
        }

        ("GET", "/") => raw_response_with_headers(
            200,
            "text/html",
            b"<html>ok</html>".to_vec(),
            vec![(
                "Set-Cookie".into(),
                "_kawlt=mock_kakaolink_session; Path=/".into(),
            )],
        ),

        ("POST", "/picker/link") => {
            let mut st = state.lock().unwrap();
            if let Some((status, ref msg)) = st.fail_kakaolink_picker_status {
                return raw_response(status, "text/plain", msg.as_bytes().to_vec());
            }
            let form = parse_query_params(&String::from_utf8_lossy(body));
            let app_key = form.get("app_key").cloned().unwrap_or_default();
            let validation_action = form
                .get("validation_action")
                .cloned()
                .unwrap_or_else(|| "custom".into());
            let validation_params: Value = form
                .get("validation_params")
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or(Value::Null);
            let short_key = format!("mock_sk_{}", st.pending_kakaolink_pickers.len() + 1);
            st.pending_kakaolink_pickers.insert(
                short_key.clone(),
                (app_key, validation_action, validation_params),
            );

            let chats: Vec<Value> = st
                .rooms
                .values()
                .map(|r| {
                    let wire_type = crate::models::RoomType::from_wire(&r.room_type).to_string();
                    json!({
                        "id": r.id,
                        "chat_id": r.id,
                        "title": r.name,
                        "chat_room_type": wire_type,
                    })
                })
                .collect();
            let friends: Vec<Value> = st
                .users
                .values()
                .map(|u| {
                    json!({
                        "id": u.id,
                        "profile_nickname": u.name,
                    })
                })
                .collect();
            let server_data = json!({
                "data": {
                    "checksum": "mock-checksum",
                    "csrfToken": "mock-csrf",
                    "shortKey": short_key,
                    "chats": chats,
                    "friends": friends,
                }
            });
            let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(server_data.to_string().as_bytes());
            let html = format!(
                r#"<!doctype html><html><script>window.serverData = "{encoded}";</script></html>"#
            );
            raw_response(200, "text/html", html.into_bytes())
        }

        ("POST", "/picker/send") => {
            let form = parse_query_params(&String::from_utf8_lossy(body));
            let app_key = form.get("app_key").cloned().unwrap_or_default();
            let short_key = form.get("short_key").cloned().unwrap_or_default();
            let receiver_b64 = form.get("receiver").cloned().unwrap_or_default();
            let receiver_bytes = base64::engine::general_purpose::URL_SAFE
                .decode(receiver_b64.as_bytes())
                .or_else(|_| {
                    base64::engine::general_purpose::URL_SAFE_NO_PAD
                        .decode(receiver_b64.trim_end_matches('=').as_bytes())
                })
                .unwrap_or_default();
            let receiver: Value = serde_json::from_slice(&receiver_bytes).unwrap_or(Value::Null);
            let receiver_id = receiver
                .get("id")
                .or_else(|| receiver.get("chat_id"))
                .and_then(json_as_i64);
            let receiver_title = receiver
                .get("title")
                .and_then(Value::as_str)
                .or_else(|| receiver.get("profile_nickname").and_then(Value::as_str))
                .map(ToOwned::to_owned);

            let mut st = state.lock().unwrap();
            let (saved_app_key, validation_action, vparams) = st
                .pending_kakaolink_pickers
                .remove(&short_key)
                .unwrap_or((app_key.clone(), "custom".into(), Value::Null));
            let template_id = vparams.get("template_id").and_then(json_as_i64);
            let template_args = vparams
                .get("template_args")
                .or_else(|| vparams.get("template_object"))
                .cloned()
                .unwrap_or(Value::Null);

            st.kakaolinks.push(RecordedKakaoLink {
                app_key: if app_key.is_empty() {
                    saved_app_key
                } else {
                    app_key
                },
                validation_action,
                template_id,
                template_args,
                receiver,
                receiver_id,
                receiver_title,
            });
            json_response(200, json!({"ok": true}))
        }

        ("GET", p) if p.starts_with("/blob/") => {
            let name = &p["/blob/".len()..];
            let st = state.lock().unwrap();
            if let Some((content_type, bytes)) = st.blobs.get(name) {
                raw_response(200, content_type.clone(), bytes.clone())
            } else if let Ok(size) = name.parse::<usize>() {
                raw_response(200, "application/octet-stream", vec![b'x'; size])
            } else {
                json_response(
                    404,
                    json!({"success": false, "message": format!("blob not found: {name}")}),
                )
            }
        }

        ("GET", "/rooms") => {
            let st = state.lock().unwrap();
            let limit = params
                .get("limit")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(30);
            let rooms: Vec<Value> = st
                .rooms
                .values()
                .take(limit)
                .map(|r| {
                    json!({
                        "id": r.id.to_string(),
                        "name": r.name,
                        "updated_at": "2026-12-24 20:00:00"
                    })
                })
                .collect();
            json_response(200, json!({"rooms": rooms}))
        }

        ("GET", p) if p.starts_with("/room/name/") => {
            let id = p["/room/name/".len()..].parse::<i64>().unwrap_or(0);
            let st = state.lock().unwrap();
            let name = st.rooms.get(&id).map(|r| r.name.clone());
            json_response(200, json!({"payload": {"name": name}}))
        }

        ("GET", p) if p.starts_with("/room/") && p.ends_with("/members") => {
            let id_str = &p["/room/".len()..p.len() - "/members".len()];
            let id = id_str.parse::<i64>().unwrap_or(0);
            let st = state.lock().unwrap();
            let members: Vec<Value> = st
                .rooms
                .get(&id)
                .map(|r| {
                    r.members
                        .iter()
                        .map(|uid| {
                            let u = st.users.get(uid);
                            json!({
                                "user_id": uid.to_string(),
                                "nickname": u.map(|x| x.name.clone()),
                                "profile_image_url": u.and_then(|x| x.avatar_url.clone()),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            json_response(200, json!({"payload": {"members": members}}))
        }

        ("GET", p) if p.starts_with("/room/") && p.ends_with("/links") => {
            let id_str = &p["/room/".len()..p.len() - "/links".len()];
            let id = id_str.parse::<i64>().unwrap_or(0);
            let st = state.lock().unwrap();
            let payload = st.room_links.get(&id).cloned().unwrap_or(Value::Null);
            json_response(200, json!({"payload": payload}))
        }

        ("GET", p) if p.starts_with("/room/") => {
            let id = p["/room/".len()..].parse::<i64>().unwrap_or(0);
            let st = state.lock().unwrap();
            let payload = st.rooms.get(&id).map(|r| {
                json!({
                    "id": r.id.to_string(),
                    "name": r.name,
                    "type": r.room_type,
                    "active_member_ids": serde_json::to_string(&r.members).unwrap_or_default(),
                })
            });
            json_response(200, json!({"payload": payload}))
        }

        ("GET", p) if p.starts_with("/user/name/") => {
            let id = p["/user/name/".len()..].parse::<i64>().unwrap_or(0);
            let st = state.lock().unwrap();
            let name = st.users.get(&id).map(|u| u.name.clone());
            json_response(200, json!({"payload": {"name": name}}))
        }

        ("GET", p) if p.starts_with("/user/") => {
            let id = p["/user/".len()..].parse::<i64>().unwrap_or(0);
            let st = state.lock().unwrap();
            let payload = st.users.get(&id).map(|u| {
                json!({
                    "id": u.id,
                    "name": u.name,
                    "profile_image_url": u.avatar_url,
                })
            });
            json_response(200, json!({"payload": payload}))
        }

        ("GET", p) if p.starts_with("/reactions/") => {
            let id = p["/reactions/".len()..].parse::<i64>().unwrap_or(0);
            let st = state.lock().unwrap();
            let rx = st.reactions.get(&id).cloned().unwrap_or_default();
            json_response(200, json!({"payload": {"reactions": rx}}))
        }

        ("DELETE", "/chat/logs") => {
            let days = params
                .get("days")
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.0);
            if !days.is_finite() || days <= 0.0 {
                return json_response(
                    400,
                    json!({"success": false, "message": "days must be > 0"}),
                );
            }
            let now_secs = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            let cutoff_delta = (days * 86_400.0).floor();
            let cutoff = if cutoff_delta >= i64::MAX as f64 {
                i64::MIN
            } else {
                now_secs.saturating_sub(cutoff_delta as i64)
            };
            let mut st = state.lock().unwrap();
            let before_len = st.chat_logs.len();
            st.chat_logs.retain(|ev| event_created_at(ev) >= cutoff);
            let deleted = (before_len - st.chat_logs.len()) as i64;
            json_response(
                200,
                json!({"payload": {"deleted": deleted, "cutoff_days": days}}),
            )
        }

        ("GET", p) if p.starts_with("/chat/") && p.ends_with("/messages") => {
            let id_str = &p["/chat/".len()..p.len() - "/messages".len()];
            let room_id = id_str.parse::<i64>().unwrap_or(0);
            let limit = params
                .get("limit")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(50)
                .clamp(1, 100);
            let before = params.get("before").and_then(|s| s.parse::<i64>().ok());
            let after = params.get("after").and_then(|s| s.parse::<i64>().ok());
            let around = params.get("around").and_then(|s| s.parse::<i64>().ok());
            let user_filter = params.get("user_id").and_then(|s| s.parse::<i64>().ok());
            let from_created_at = params
                .get("from_created_at")
                .and_then(|s| s.parse::<i64>().ok());
            let to_created_at = params
                .get("to_created_at")
                .and_then(|s| s.parse::<i64>().ok());
            let type_filters: Option<Vec<String>> = params
                .get("types")
                .map(|s| {
                    s.split(',')
                        .map(str::trim)
                        .filter(|t| !t.is_empty())
                        .map(ToOwned::to_owned)
                        .collect::<Vec<_>>()
                })
                .filter(|v| !v.is_empty());

            let st = state.lock().unwrap();
            let mut base: Vec<RawIrisEvent> = st
                .chat_logs
                .iter()
                .filter(|ev| {
                    event_chat_id(ev) == room_id
                        && user_filter.is_none_or(|uid| event_user_id(ev) == uid)
                        && type_filters
                            .as_deref()
                            .is_none_or(|ts| event_matches_types(ev, ts))
                        && from_created_at.is_none_or(|from| event_created_at(ev) >= from)
                        && to_created_at.is_none_or(|to| event_created_at(ev) <= to)
                })
                .cloned()
                .collect();
            base.sort_by_key(event_id);

            let (matched, has_more) = if let Some(anchor) = around {
                let split_idx = base.partition_point(|ev| event_id(ev) <= anchor);
                let before_or_at = &base[..split_idx];
                let strictly_after = &base[split_idx..];

                let half_after = limit / 2;
                let half_before = limit - half_after;
                let mut take_after = half_after.min(strictly_after.len());
                let mut take_before = half_before.min(before_or_at.len());
                let rem = limit.saturating_sub(take_before + take_after);
                if rem > 0 {
                    if take_before < before_or_at.len() {
                        take_before += rem.min(before_or_at.len() - take_before);
                    } else if take_after < strictly_after.len() {
                        take_after += rem.min(strictly_after.len() - take_after);
                    }
                }
                let more = take_before < before_or_at.len() || take_after < strictly_after.len();
                let mut out = Vec::with_capacity(take_before + take_after);
                out.extend_from_slice(&before_or_at[before_or_at.len() - take_before..]);
                out.extend_from_slice(&strictly_after[..take_after]);
                out.reverse();
                (out, more)
            } else if let Some(after_id) = after {
                let mut filtered: Vec<RawIrisEvent> = base
                    .into_iter()
                    .filter(|ev| {
                        let id = event_id(ev);
                        id > after_id && before.is_none_or(|b| id < b)
                    })
                    .collect();
                let more = filtered.len() > limit;
                filtered.truncate(limit);
                (filtered, more)
            } else {
                let mut filtered: Vec<RawIrisEvent> = base
                    .into_iter()
                    .filter(|ev| before.is_none_or(|b| event_id(ev) < b))
                    .collect();
                filtered.reverse();
                let more = filtered.len() > limit;
                filtered.truncate(limit);
                (filtered, more)
            };

            let next_cursor = matched.last().map(|ev| event_id(ev).to_string());
            json_response(
                200,
                json!({
                    "payload": {
                        "items": matched,
                        "next_cursor": next_cursor,
                        "has_more": has_more,
                    }
                }),
            )
        }

        ("GET", p) if p.starts_with("/chat/") && p.ends_with("/deleted") => {
            let id_str = &p["/chat/".len()..p.len() - "/deleted".len()];
            let id = id_str.parse::<i64>().unwrap_or(0);
            let st = state.lock().unwrap();
            let found = st
                .deleted_map
                .iter()
                .find_map(|(&orig_id, (who, marker_id))| {
                    if orig_id == id || *marker_id == id {
                        Some((orig_id, who.clone(), *marker_id))
                    } else {
                        None
                    }
                });
            match found {
                Some((orig_id, who, marker_id)) => {
                    let orig = st.chat_logs.iter().find(|ev| event_id(ev) == orig_id);
                    json_response(
                        200,
                        json!({
                            "payload": {
                                "deleted": true,
                                "who": who,
                                "log_id": orig_id.to_string(),
                                "marker_id": marker_id.to_string(),
                                "original_exists": orig.is_some(),
                                "original": orig,
                            }
                        }),
                    )
                }
                None => json_response(
                    200,
                    json!({"success": false, "message": "not a deleted message"}),
                ),
            }
        }

        ("GET", p) if p.starts_with("/chat/") => {
            let rest = &p["/chat/".len()..];
            let segs: Vec<&str> = rest.split('/').collect();
            let st = state.lock().unwrap();
            match segs.as_slice() {
                [id_s] => {
                    let id = id_s.parse::<i64>().unwrap_or(0);
                    let found = st.chat_logs.iter().find(|ev| event_id(ev) == id);
                    match found {
                        Some(ev) => json_response(200, json!({"payload": ev})),
                        None => json_response(
                            200,
                            json!({"success": false, "message": "log not found"}),
                        ),
                    }
                }
                [id_s, dir, n_s] if matches!(*dir, "prev" | "before" | "next" | "after") => {
                    let id = id_s.parse::<i64>().unwrap_or(0);
                    let n = n_s.parse::<usize>().unwrap_or(1);
                    let pos = st.chat_logs.iter().position(|ev| event_id(ev) == id);
                    let target = pos.and_then(|idx| {
                        let room_id = event_chat_id(&st.chat_logs[idx]);
                        let same_room: Vec<&RawIrisEvent> = st
                            .chat_logs
                            .iter()
                            .filter(|ev| event_chat_id(ev) == room_id)
                            .collect();
                        let rpos = same_room.iter().position(|ev| event_id(ev) == id)?;
                        if matches!(*dir, "prev" | "before") {
                            rpos.checked_sub(n).and_then(|i| same_room.get(i)).copied()
                        } else {
                            same_room.get(rpos + n).copied()
                        }
                    });
                    match target {
                        Some(ev) => json_response(200, json!({"payload": ev})),
                        None => json_response(
                            200,
                            json!({"success": false, "message": "message not found"}),
                        ),
                    }
                }
                _ => json_response(404, json!({"success": false, "message": "not found"})),
            }
        }

        ("POST", "/search") => {
            let st = state.lock().unwrap();
            let q = json_body["query"].as_str().unwrap_or("");
            let limit = json_body["limit"].as_u64().unwrap_or(50) as usize;
            let room_filter = json_body.get("room").and_then(json_as_i64);
            let user_filter = json_body.get("user_id").and_then(json_as_i64);
            let from_created_at = json_body.get("from_created_at").and_then(json_as_i64);
            let to_created_at = json_body.get("to_created_at").and_then(json_as_i64);
            let type_filters: Option<Vec<String>> = json_body
                .get("types")
                .and_then(|v| match v {
                    Value::Array(arr) => Some(
                        arr.iter()
                            .filter_map(|x| x.as_str().map(str::trim))
                            .filter(|s| !s.is_empty())
                            .map(ToOwned::to_owned)
                            .collect::<Vec<_>>(),
                    ),
                    Value::String(s) => Some(
                        s.split(',')
                            .map(str::trim)
                            .filter(|t| !t.is_empty())
                            .map(ToOwned::to_owned)
                            .collect::<Vec<_>>(),
                    ),
                    _ => None,
                })
                .filter(|v| !v.is_empty());

            let hits: Vec<Value> = st
                .chat_logs
                .iter()
                .filter(|ev| {
                    let text_match = ev.msg.contains(q);
                    let room_ok = room_filter.is_none_or(|rid| event_chat_id(ev) == rid);
                    let user_ok = user_filter.is_none_or(|uid| event_user_id(ev) == uid);
                    let types_ok = type_filters
                        .as_deref()
                        .is_none_or(|ts| event_matches_types(ev, ts));
                    let from_ok = from_created_at.is_none_or(|from| event_created_at(ev) >= from);
                    let to_ok = to_created_at.is_none_or(|to| event_created_at(ev) <= to);
                    text_match && room_ok && user_ok && types_ok && from_ok && to_ok
                })
                .take(limit)
                .map(|ev| {
                    let id = event_id(ev);
                    json!({
                        "id": id,
                        "preview": ev.msg,
                        "chat_id": raw_str_field(&ev.raw, "chat_id"),
                        "user_id": raw_str_field(&ev.raw, "user_id"),
                        "created_at": raw_str_field(&ev.raw, "created_at"),
                        "type_name": event_type_name(ev),
                        "room_name": ev.room,
                        "sender_name": ev.sender,
                    })
                })
                .collect();
            json_response(200, json!({"hits": hits}))
        }

        ("GET", "/process-status") => {
            let st = state.lock().unwrap();
            json_response(
                200,
                json!({
                    "server_running": true,
                    "port": st.config.bot_http_port,
                    "db_observing": true,
                    "bot_id": st.config.bot_id,
                    "bot_id_resolved": true,
                    "bot_name": st.config.bot_name,
                    "bot_http_port": st.config.bot_http_port,
                    "web_server_endpoint": st.config.web_server_endpoint,
                    "db_polling_rate": st.config.db_polling_rate,
                    "message_send_rate": st.config.message_send_rate,
                    "uptime_ms": 12345,
                    "logs": [],
                    "last_logs": [],
                    "ws_subscribers": st.ws_subscribers,
                }),
            )
        }

        ("POST", "/process-command") => {
            let cmd = json_body["command"].as_str().unwrap_or("");
            json_response(
                200,
                json!({"success": true, "message": format!("Process {cmd}")}),
            )
        }

        ("GET", "/dashboard/status") => json_response(
            200,
            json!({
                "isObserving": true,
                "statusMessage": "Observing database",
                "lastLogs": []
            }),
        ),

        ("GET", "/openapi.json") => json_response(
            200,
            json!({"openapi": "3.1.0", "info": {"title": "Mock Iris API", "version": "1.0.0"}}),
        ),

        _ => json_response(
            404,
            json!({"success": false, "message": format!("unknown mock route: {method} {path}")}),
        ),
    }
}

fn find_missing_table<'a>(st: &'a MockState, sql: &str) -> Option<&'a str> {
    let lower = sql.to_ascii_lowercase();
    st.missing_table_errors
        .iter()
        .find(|tbl| lower.contains(&tbl.to_ascii_lowercase()))
        .map(String::as_str)
}

fn eval_mock_sql(st: &MockState, sql: &str, bind: &[Value]) -> Vec<QueryRow> {
    if let Some((_, rows)) = st
        .custom_query_rows
        .iter()
        .enumerate()
        .filter(|(_, (needle, _))| sql.contains(needle.as_str()))
        .max_by_key(|(idx, (needle, _))| (needle.len(), *idx))
        .map(|(_, entry)| entry)
    {
        return rows.clone();
    }

    let lower = sql.to_ascii_lowercase();
    let first_id = bind.first().and_then(json_as_i64);
    let second_id = bind.get(1).and_then(json_as_i64);

    // Recursive CTE fallback for `get_previous_chat` / `get_next_chat` on legacy Iris servers.
    if lower.contains("with recursive chathistory")
        && lower.contains("chat_logs")
        && let (Some(start_id), Some(room_id)) = (first_id, second_id)
    {
        let max_depth = bind.get(2).and_then(json_as_i64).unwrap_or(0).max(0) as usize;
        let target_depth = bind.get(3).and_then(json_as_i64).unwrap_or(0).max(0) as usize;
        if target_depth == 0 || target_depth > max_depth {
            return Vec::new();
        }
        let mut cur = match st
            .chat_logs
            .iter()
            .find(|ev| event_id(ev) == start_id && event_chat_id(ev) == room_id)
        {
            Some(ev) => ev,
            None => return Vec::new(),
        };
        if lower.contains("c.id = h.prev_id") {
            for _ in 0..target_depth {
                let Some(prev_id) = cur
                    .raw
                    .get("prev_id")
                    .and_then(json_as_i64)
                    .filter(|&p| p != 0)
                else {
                    return Vec::new();
                };
                match st
                    .chat_logs
                    .iter()
                    .find(|ev| event_id(ev) == prev_id && event_chat_id(ev) == room_id)
                {
                    Some(found) => cur = found,
                    None => return Vec::new(),
                }
            }
            return vec![raw_event_to_query_row(cur)];
        } else if lower.contains("c.prev_id = h.id") {
            for _ in 0..target_depth {
                let cur_id = event_id(cur);
                if cur_id == 0 {
                    return Vec::new();
                }
                match st.chat_logs.iter().find(|ev| {
                    event_chat_id(ev) == room_id
                        && ev.raw.get("prev_id").and_then(json_as_i64) == Some(cur_id)
                }) {
                    Some(found) => cur = found,
                    None => return Vec::new(),
                }
            }
            return vec![raw_event_to_query_row(cur)];
        }
    }

    // Legacy single-row `get_source` fallback (`SELECT * FROM db1.chat_logs WHERE id = ?`).
    if (lower.contains("from db1.chat_logs") || lower.contains("from chat_logs"))
        && lower.contains("where id = ?")
        && let Some(log_id) = first_id
    {
        if let Some(ev) = st.chat_logs.iter().find(|ev| event_id(ev) == log_id) {
            return vec![raw_event_to_query_row(ev)];
        }
        return Vec::new();
    }

    // `KakaoDb::room_message_stats` (`GROUP BY user_id`).
    if (lower.contains("from db1.chat_logs") || lower.contains("from chat_logs"))
        && lower.contains("group by user_id")
        && let Some(room_id) = first_id
    {
        let since = second_id.unwrap_or(0);
        let limit = bind.get(2).and_then(json_as_i64).unwrap_or(50).max(0) as usize;
        let mut counts: HashMap<i64, (i64, i64)> = HashMap::new();
        for ev in &st.chat_logs {
            if event_chat_id(ev) != room_id || event_created_at(ev) < since {
                continue;
            }
            let origin = event_origin(ev);
            if !matches!(origin.as_str(), "MSG" | "WRITE" | "POST") {
                continue;
            }
            let uid = event_user_id(ev);
            let ts = event_created_at(ev);
            let entry = counts.entry(uid).or_insert((0, 0));
            entry.0 += 1;
            if ts > entry.1 {
                entry.1 = ts;
            }
        }
        let mut sorted: Vec<(i64, i64, i64)> = counts
            .into_iter()
            .map(|(uid, (cnt, last))| (uid, cnt, last))
            .collect();
        sorted.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.2.cmp(&a.2)));
        return sorted
            .into_iter()
            .take(limit)
            .map(|(uid, cnt, last)| {
                let mut row = QueryRow::new();
                row.insert("user_id".into(), Some(uid.to_string()));
                row.insert("msg_count".into(), Some(cnt.to_string()));
                row.insert("last_at".into(), Some(last.to_string()));
                row
            })
            .collect();
    }

    // `KakaoDb::{recent_logs, logs_by_user, logs_since, thread_logs}` against `db1.chat_logs`.
    if (lower.contains("from db1.chat_logs") || lower.contains("from chat_logs"))
        && lower.contains("where chat_id = ?")
        && let Some(room_id) = first_id
    {
        let user_filter = if lower.contains("user_id = ?") {
            second_id
        } else {
            None
        };
        let thread_filter = if lower.contains("thread_id = ?") {
            second_id
        } else {
            None
        };
        let since_filter = if lower.contains("created_at >= ?") {
            second_id
        } else {
            None
        };
        let limit = bind.last().and_then(json_as_i64).unwrap_or(50).max(0) as usize;

        let mut rows: Vec<&RawIrisEvent> = st
            .chat_logs
            .iter()
            .filter(|ev| {
                event_chat_id(ev) == room_id
                    && user_filter.is_none_or(|uid| event_user_id(ev) == uid)
                    && thread_filter.is_none_or(|tid| {
                        ev.raw.get("thread_id").and_then(json_as_i64) == Some(tid)
                    })
                    && since_filter.is_none_or(|s| event_created_at(ev) >= s)
            })
            .collect();
        if lower.contains("order by _id desc") {
            rows.sort_by_key(|ev| std::cmp::Reverse(event_id(ev)));
        } else {
            rows.sort_by_key(|ev| event_id(ev));
        }
        return rows
            .into_iter()
            .take(limit)
            .map(raw_event_to_query_row)
            .collect();
    }

    // `KakaoDb::room_info` full row query against `db1.chat_rooms`.
    if (lower.contains("from chat_rooms") || lower.contains("from db1.chat_rooms"))
        && lower.contains("active_member_ids")
        && let Some(room) = first_id.and_then(|id| st.rooms.get(&id))
    {
        let mut row = QueryRow::new();
        row.insert("id".into(), Some(room.id.to_string()));
        row.insert("type".into(), Some(room.room_type.clone()));
        row.insert(
            "active_member_ids".into(),
            Some(serde_json::to_string(&room.members).unwrap_or_else(|_| "[]".into())),
        );
        row.insert(
            "active_members_count".into(),
            Some(room.members.len().to_string()),
        );
        let last_log = st
            .chat_logs
            .iter()
            .filter(|ev| event_chat_id(ev) == room.id)
            .map(event_id)
            .max();
        row.insert("last_log_id".into(), last_log.map(|id| id.to_string()));
        row.insert("last_updated_at".into(), Some("1700000000".into()));
        row.insert("unread_count".into(), Some("0".into()));
        row.insert("link_id".into(), Some("-1".into()));
        row.insert("meta".into(), Some("{}".into()));
        row.insert(
            "private_meta".into(),
            Some(json!({ "name": room.name }).to_string()),
        );
        row.insert("watermarks".into(), Some("{}".into()));
        return vec![row];
    }

    // 1-bind `db2.open_profile` queries joined against `db1.chat_rooms` (`WHERE T1.id = ?`),
    // where `bind[0]` is `chat_id` (room_id), NOT `user_id`.
    if lower.contains("open_profile")
        && lower.contains("t1.id = ?")
        && let Some(room_id) = first_id
    {
        if let Some(prof) = st.bot_open_profiles.get(&room_id) {
            let mut row = QueryRow::new();
            row.insert("nickname".into(), Some(prof.nickname.clone()));
            row.insert("o_profile_image_url".into(), prof.avatar_url.clone());
            row.insert("profile_image_url".into(), prof.avatar_url.clone());
            row.insert("original_profile_image_url".into(), prof.avatar_url.clone());
            row.insert(
                "link_member_type".into(),
                prof.link_member_type.map(|mt| mt.to_string()),
            );
            return vec![row];
        }
        let bot_id = st.config.bot_id;
        let bot_user = st.users.get(&bot_id);
        let room_mt = st.room_member_types.get(&(room_id, bot_id)).copied();
        if bot_user.is_some() || room_mt.is_some() {
            let mut row = QueryRow::new();
            row.insert("nickname".into(), bot_user.map(|u| u.name.clone()));
            let avatar = bot_user.and_then(|u| u.avatar_url.clone());
            row.insert("o_profile_image_url".into(), avatar.clone());
            row.insert("profile_image_url".into(), avatar.clone());
            row.insert("original_profile_image_url".into(), avatar);
            let mt = room_mt.or_else(|| bot_user.and_then(|u| u.link_member_type));
            row.insert("link_member_type".into(), mt.map(|m| m.to_string()));
            return vec![row];
        }
        return Vec::new();
    }

    if (lower.contains("from chat_rooms") || lower.contains("from db1.chat_rooms"))
        && lower.contains("select type")
        && let Some(room) = first_id.and_then(|id| st.rooms.get(&id))
    {
        let mut row = QueryRow::new();
        row.insert("type".into(), Some(room.room_type.clone()));
        return vec![row];
    }

    if lower.contains("link_member_type")
        && let Some(uid) = first_id
    {
        let mt = second_id
            .and_then(|rid| st.room_member_types.get(&(rid, uid)).copied())
            .or_else(|| st.users.get(&uid).and_then(|u| u.link_member_type));
        if let Some(mt) = mt {
            let mut row = QueryRow::new();
            row.insert("link_member_type".into(), Some(mt.to_string()));
            return vec![row];
        }
    }

    if lower.contains("profile_image_url")
        && let Some(user) = first_id.and_then(|id| st.users.get(&id))
    {
        let mut row = QueryRow::new();
        row.insert("original_profile_image_url".into(), user.avatar_url.clone());
        row.insert("o_profile_image_url".into(), user.avatar_url.clone());
        row.insert("profile_image_url".into(), user.avatar_url.clone());
        return vec![row];
    }

    if (lower.contains("from db2.friends")
        || lower.contains("from db2.open_chat_member")
        || (lower.contains("db2.open_chat_member") && lower.contains("user_id = ?")))
        && let Some(user) = first_id.and_then(|id| st.users.get(&id))
    {
        let mut row = QueryRow::new();
        row.insert("name".into(), Some(user.name.clone()));
        row.insert("nickname".into(), Some(user.name.clone()));
        return vec![row];
    }

    Vec::new()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::api::{IrisApi, MediaInput, RoomMessagesQuery, SearchRequest};
    use crate::models::MemberType;

    #[tokio::test]
    async fn test_mock_query_longest_needle_and_recency_deterministic() -> Result<()> {
        let server = MockIrisServer::start().await?;
        let api = IrisApi::new(server.endpoint().clone());

        let mut short_row = QueryRow::new();
        short_row.insert("tag".into(), Some("short".into()));
        let mut long_row = QueryRow::new();
        long_row.insert("tag".into(), Some("long".into()));

        // Register shorter needle AFTER longer needle: longer needle must still win.
        server.mock_query("FROM db2.open_chat_member", vec![long_row]);
        server.mock_query("ORDER BY _id DESC", vec![short_row]);

        let sql = "SELECT * FROM db2.open_chat_member WHERE link_id = ? ORDER BY _id DESC";
        for _ in 0..10 {
            let rows = api.query(sql, vec![json!(555)]).await?;
            assert_eq!(rows[0]["tag"].as_deref(), Some("long"));
        }

        // Same-length overlapping needles: tie-break by most recently registered.
        let mut first_row = QueryRow::new();
        first_row.insert("tag".into(), Some("first".into()));
        let mut second_row = QueryRow::new();
        second_row.insert("tag".into(), Some("second".into()));
        server.mock_query("SELECT alpha", vec![first_row]);
        server.mock_query("WHERE beta=1", vec![second_row]);
        let tie_sql = "SELECT alpha FROM t WHERE beta=1";
        let rows = api.query(tie_sql, vec![]).await?;
        assert_eq!(rows[0]["tag"].as_deref(), Some("second"));

        // Re-registering an existing needle replaces rows and promotes its recency.
        let mut updated_row = QueryRow::new();
        updated_row.insert("tag".into(), Some("first-updated".into()));
        server.mock_query("SELECT alpha", vec![updated_row]);
        let rows = api.query(tie_sql, vec![]).await?;
        assert_eq!(rows[0]["tag"].as_deref(), Some("first-updated"));

        Ok(())
    }

    #[tokio::test]
    async fn test_rooms_btreemap_deterministic_ordering() -> Result<()> {
        let server = MockIrisServer::start().await?;
        let api = IrisApi::new(server.endpoint().clone());

        server.seed_room(MockRoom {
            id: 5000,
            name: "Room5000".into(),
            room_type: "MultiChat".into(),
            members: vec![1001],
        });
        server.seed_room(MockRoom {
            id: 100,
            name: "Room100".into(),
            room_type: "DirectChat".into(),
            members: vec![1001],
        });
        server.seed_room(MockRoom {
            id: 3000,
            name: "Room3000".into(),
            room_type: "OM".into(),
            members: vec![1001],
        });

        // BTreeMap guarantees ascending room ID order: 100, 2001 (default), 3000, 5000.
        let all = api.list_rooms(Some(10)).await?;
        let ids: Vec<i64> = all.iter().filter_map(|r| r.id_i64()).collect();
        assert_eq!(ids, vec![100, 2001, 3000, 5000]);

        let limited = api.list_rooms(Some(2)).await?;
        let limited_ids: Vec<i64> = limited.iter().filter_map(|r| r.id_i64()).collect();
        assert_eq!(limited_ids, vec![100, 2001]);

        Ok(())
    }

    #[tokio::test]
    async fn test_room_messages_and_search_filters_and_purge_cutoff() -> Result<()> {
        let server = MockIrisServer::start().await?;
        let api = IrisApi::new(server.endpoint().clone());

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        server.seed_chat(
            TestMessage::new("alpha text old")
                .id(10)
                .from(1001, "Alice")
                .created_at(1_700_000_000)
                .into_raw_event(10),
        );
        server.seed_chat(
            TestMessage::new("alpha photo")
                .id(20)
                .from(1002, "Bob")
                .with_image_url("https://example.invalid/p.png")
                .created_at(now - 10 * 86_400)
                .into_raw_event(20),
        );
        server.seed_chat(
            TestMessage::new("alpha recent 1")
                .id(30)
                .from(1001, "Alice")
                .created_at(now - 3600)
                .into_raw_event(30),
        );
        server.seed_chat(
            TestMessage::new("alpha recent 2")
                .id(40)
                .from(1002, "Bob")
                .created_at(now - 1800)
                .into_raw_event(40),
        );
        server.seed_chat(
            TestMessage::new("alpha recent 3")
                .id(50)
                .from(1001, "Alice")
                .created_at(now - 60)
                .into_raw_event(50),
        );

        // `before` pagination
        let before_page = api
            .get_room_messages(2001, &RoomMessagesQuery::new().before(40).limit(2))
            .await?;
        let before_ids: Vec<i64> = before_page.items.iter().map(event_id).collect();
        assert_eq!(before_ids, vec![30, 20]);
        assert!(before_page.has_more);
        assert_eq!(before_page.next_cursor_i64(), Some(20));

        // `after` pagination
        let after_page = api
            .get_room_messages(2001, &RoomMessagesQuery::new().after(20).limit(2))
            .await?;
        let after_ids: Vec<i64> = after_page.items.iter().map(event_id).collect();
        assert_eq!(after_ids, vec![30, 40]);
        assert!(after_page.has_more);
        assert_eq!(after_page.next_cursor_i64(), Some(40));

        // `around` pagination centered on 30 with limit 3 -> [40, 30, 20]
        let around_page = api
            .get_room_messages(2001, &RoomMessagesQuery::new().around(30).limit(3))
            .await?;
        let around_ids: Vec<i64> = around_page.items.iter().map(event_id).collect();
        assert_eq!(around_ids, vec![40, 30, 20]);
        assert!(around_page.has_more);

        // `user_id`, `types`, and `created_between` on GET /chat/{roomId}/messages
        let filtered_page = api
            .get_room_messages(
                2001,
                &RoomMessagesQuery::new()
                    .user_id(1002)
                    .types(["photo"])
                    .created_between(now - 12 * 86_400, now - 5 * 86_400),
            )
            .await?;
        assert_eq!(filtered_page.items.len(), 1);
        assert_eq!(event_id(&filtered_page.items[0]), 20);

        // POST /search filters + `created_at` and `type_name` hit fields
        let hits = api
            .search(
                &SearchRequest::new("alpha")
                    .room(2001)
                    .user_id(1002)
                    .types(["photo"]),
            )
            .await?;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, 20);
        assert_eq!(hits[0].type_name.as_deref(), Some("photo"));
        assert_eq!(
            hits[0].created_at.as_deref(),
            Some((now - 10 * 86_400).to_string().as_str())
        );

        let time_hits = api
            .search(
                &SearchRequest::new("alpha")
                    .created_between(now - 2000, now)
                    .types(["text"]),
            )
            .await?;
        let time_hit_ids: Vec<i64> = time_hits.iter().map(|h| h.id).collect();
        assert_eq!(time_hit_ids, vec![40, 50]);

        // DELETE /chat/logs?days<=0 returns HTTP 400 directly from MockIrisServer
        let resp_zero = api
            .http_client()
            .delete(format!(
                "{}/chat/logs?days=0",
                server.endpoint().http_base()
            ))
            .send()
            .await?;
        assert_eq!(resp_zero.status().as_u16(), 400);
        let resp_neg = api
            .http_client()
            .delete(format!(
                "{}/chat/logs?days=-2",
                server.endpoint().http_base()
            ))
            .send()
            .await?;
        assert_eq!(resp_neg.status().as_u16(), 400);

        // DELETE /chat/logs?days=7 deletes old 1700000000 & now-10d logs while keeping recent 3 logs
        let purged = api.purge_chat_logs(7.0).await?;
        assert_eq!(purged.deleted, 2);
        let remaining = api
            .get_room_messages(2001, &RoomMessagesQuery::new().limit(10))
            .await?;
        let rem_ids: Vec<i64> = remaining.items.iter().map(event_id).collect();
        assert_eq!(rem_ids, vec![50, 40, 30]);

        Ok(())
    }

    #[tokio::test]
    async fn test_disconnect_ws_clients_triggers_reconnect() -> Result<()> {
        let server = MockIrisServer::start().await?;
        let ready_count = Arc::new(AtomicUsize::new(0));
        let recon_count = Arc::new(AtomicUsize::new(0));
        let ready_c = ready_count.clone();
        let recon_c = recon_count.clone();

        let bot = Bot::builder(server.url())?
            .in_memory_kv()?
            .reconnect_delay(Duration::from_millis(30))
            .max_reconnect_delay(Duration::from_millis(100))
            .on_ready(move |_| {
                let c = ready_c.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            })
            .on_reconnect(move |_| {
                let c = recon_c.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            });

        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            bot.run_until(async move {
                let _ = rx.await;
            })
            .await
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while ready_count.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(ready_count.load(Ordering::SeqCst), 1);

        server.disconnect_ws_clients();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while recon_count.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(recon_count.load(Ordering::SeqCst) >= 1);

        let _ = tx.send(());
        handle.await.unwrap()?;
        Ok(())
    }

    #[tokio::test]
    async fn test_legacy_404_cte_fallbacks_links_blobs_and_bot_open_profile() -> Result<()> {
        let bot = Bot::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .prefix("!")
            .allow_self_commands(true)
            .on_command("cte", |ctx| async move {
                let src = ctx.get_source().await?.expect("src via SQL");
                let prev = ctx.get_previous_chat(1).await?.expect("prev via CTE");
                let next = src.get_next_chat(1).await?.expect("next via CTE");
                ctx.reply(format!("{}|{}|{}", src.text(), prev.text(), next.text()))
                    .await?;
                Ok(())
            })
            .on_command("botprof", |ctx| async move {
                let name = ctx.sender.name().await.unwrap_or("none");
                let mt = ctx.sender.member_type().await;
                let avatar = ctx.sender.avatar().url().await.unwrap_or("none");
                ctx.reply(format!("{name}|{mt}|{avatar}")).await?;
                Ok(())
            });

        let app = TestApp::new(bot).await?;
        app.server().set_legacy_endpoints_404(true);
        app.seed_chat(TestMessage::new("msg-1").id(100));
        app.seed_chat(TestMessage::new("msg-2").id(101).prev_id(100));

        app.server().reset_query_count();
        let res = app
            .send(
                TestMessage::new("!cte")
                    .id(102)
                    .prev_id(101)
                    .as_reply_to(100),
            )
            .await?;
        assert_eq!(res.texts(), vec!["msg-1|msg-2|msg-2"]);
        assert!(app.server().query_count() >= 3);
        app.server().set_legacy_endpoints_404(false);

        // seed_room_links & seed_blob with raw non-UTF8 PNG bytes + Content-Type
        let api = app.bot().api().clone();
        app.server().seed_room_links(
            2001,
            json!({"link_id": 555, "url": "https://open.kakao.com/o/test"}),
        );
        let links = api.get_room_links(2001).await?.expect("links");
        assert_eq!(links["link_id"], 555);

        let png_bytes = vec![0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0xFF, 0x00];
        app.server()
            .seed_blob("sample.bin", "image/png", png_bytes.clone());
        let blob_url = format!("{}/blob/sample.bin", app.server().endpoint().http_base());
        let downloaded = api.fetch_bytes(&blob_url).await?;
        assert_eq!(downloaded.as_ref(), png_bytes.as_slice());

        // MediaInput::url infers Image from Content-Type: image/png even with .bin extension!
        api.reply_media(2001, MediaInput::url(&blob_url), None)
            .await?;
        let media_replies = app.server().drain_replies();
        assert_eq!(media_replies[0].reply_type, "image_multiple");

        // Numeric /blob/<size> still works
        let num_url = format!("{}/blob/16", app.server().endpoint().http_base());
        assert_eq!(api.fetch_bytes(&num_url).await?.len(), 16);

        // 1-bind db2.open_profile via seed_bot_open_profile (room 2001) & bot_id fallback (room 2002)
        app.server().seed_bot_open_profile(
            2001,
            "OpenBot",
            Some("https://example.invalid/openbot.png".into()),
            Some(1), // HOST
        );
        let mut bot_event = TestMessage::new("!botprof")
            .from(999_999, "")
            .origin("WRITE")
            .into_raw_event(app.server().next_log_id());
        bot_event.sender = None;
        app.server().drain_replies();
        app.bot().handle_raw_event(bot_event).await?;
        let prof_replies = RecordedReplies::new(app.server().drain_replies());
        assert_eq!(
            prof_replies.texts(),
            vec!["OpenBot|HOST|https://example.invalid/openbot.png"]
        );

        // Room 2002 not in bot_open_profiles -> resolves against config.bot_id user
        app.seed_user(MockUser {
            id: 999_999,
            name: "FallbackBot".into(),
            avatar_url: Some("https://example.invalid/fallback.png".into()),
            link_member_type: Some(8), // BOT
        });
        let mut bot_event2 = TestMessage::new("!botprof")
            .in_room(2002, "Room2")
            .from(999_999, "")
            .origin("WRITE")
            .into_raw_event(app.server().next_log_id());
        bot_event2.sender = None;
        app.bot().handle_raw_event(bot_event2).await?;
        let prof_replies2 = RecordedReplies::new(app.server().drain_replies());
        assert_eq!(
            prof_replies2.texts(),
            vec!["FallbackBot|BOT|https://example.invalid/fallback.png"]
        );
        assert_eq!(MemberType::from_link_member_type(8), MemberType::Bot);

        Ok(())
    }

    #[tokio::test]
    async fn test_app_ergonomics_and_test_message_builders() -> Result<()> {
        let bot = Bot::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .prefix("!")
            .on_command("who", |ctx| async move {
                ctx.reply(format!(
                    "{}:{}@{}",
                    ctx.sender.id,
                    ctx.sender_name(),
                    ctx.room.id
                ))
                .await?;
                Ok(())
            })
            .on_command("ask", |ctx| async move {
                if let Some(ans) = ctx.ask("name?", Duration::from_secs(2)).await? {
                    ctx.reply(format!("hi {}", ans.text())).await?;
                }
                Ok(())
            })
            .on_new_member(|ctx| async move {
                ctx.reply(format!("welcome:{}", ctx.sender_name())).await?;
                Ok(())
            })
            .on_del_member(|ctx| async move {
                ctx.reply(format!("bye:{}", ctx.sender_name())).await?;
                Ok(())
            })
            .on_deleted(|ctx| async move {
                let rec = ctx.get_deleted_recovery().await?.expect("recovery");
                let orig = rec.original.expect("original");
                ctx.reply(format!("del:{:?}:{}", rec.who, orig.msg)).await?;
                Ok(())
            });

        let app = TestApp::new(bot).await?;

        assert_eq!(
            app.send_as(77, "Carol", "!who").await?.texts(),
            vec!["77:Carol@2001"]
        );
        assert_eq!(
            app.send_in_room(3333, "Lounge", "!who").await?.texts(),
            vec!["1001:Alice@3333"]
        );
        assert_eq!(
            app.trigger_new_member(88, "Dave").await?.texts(),
            vec!["welcome:Dave"]
        );
        assert_eq!(
            app.trigger_del_member(88, "Dave").await?.texts(),
            vec!["bye:Dave"]
        );

        let orig_id = app.seed_chat(TestMessage::new("oops secret").from(1002, "Bob"));
        assert_eq!(
            app.trigger_deleted(orig_id, "writer").await?.texts(),
            vec!["del:Some(\"writer\"):oops secret"]
        );

        // TestApp::dispatch with ctx.ask (no reply draining)
        app.server().drain_replies();
        let ask_task = app.spawn(TestMessage::new("!ask").from(1001, "Alice"));
        let prompt = app.wait_for_replies(1, Duration::from_secs(1)).await;
        assert_eq!(prompt.texts(), vec!["name?"]);
        app.dispatch(TestMessage::new("Alice").from(1001, "Alice"))
            .await?;
        ask_task.await.unwrap()?;
        let all = RecordedReplies::new(app.server().drain_replies());
        assert_eq!(all.texts(), vec!["name?", "hi Alice"]);

        // TestMessage builders & non-object attachment resilience
        let reply_ev = TestMessage::new("rep")
            .created_at(1_712_345_678)
            .prev_id(50)
            .thread_id(90)
            .attachment(Value::Null)
            .as_reply_to(42)
            .into_raw_event(99);
        assert_eq!(reply_ev.raw["created_at"], "1712345678");
        assert_eq!(reply_ev.raw["prev_id"], "50");
        assert_eq!(reply_ev.raw["thread_id"], "90");
        let parsed_att: Value = serde_json::from_str(reply_ev.raw["attachment"].as_str().unwrap())?;
        assert_eq!(parsed_att["src_logId"], 42);

        let thread_ev = TestMessage::new("th")
            .attachment(json!("not-an-object"))
            .as_thread_reply_to(77)
            .into_raw_event(100);
        let parsed_thread_att: Value =
            serde_json::from_str(thread_ev.raw["attachment"].as_str().unwrap())?;
        assert_eq!(parsed_thread_att["src_logId"], 77);
        assert_eq!(parsed_thread_att["src_isThread"], true);

        Ok(())
    }
}
