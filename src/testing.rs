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
//! let bot = Bot::with_parts(IrisEndpoint::parse("127.0.0.1:3000")?, KvStore::in_memory()?)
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

use std::collections::HashMap;
use std::io::Cursor;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::api::{IrisConfig, QueryRow, Reaction};
use crate::bot::Bot;
use crate::endpoint::IrisEndpoint;
use crate::error::Result;
use crate::kv::KvStore;
use crate::models::{MessageExtension, RawIrisEvent};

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
    pub extension: Option<MessageExtension>,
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
            extension: None,
        }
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

    /// Mark this message as a reply (`type = 26`) referencing `src_log_id`.
    pub fn as_reply_to(mut self, src_log_id: i64) -> Self {
        self.msg_type = 26;
        if let Value::Object(ref mut map) = self.attachment {
            map.insert("src_logId".into(), json!(src_log_id));
        }
        self
    }

    /// Mark this message as a thread reply (`src_isThread = true`, `src_logId = thread_log_id`).
    pub fn as_thread_reply_to(mut self, thread_log_id: i64) -> Self {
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

    /// Attach an Iris v0.36+ `extension` metadata block.
    pub fn extension(mut self, ext: MessageExtension) -> Self {
        self.extension = Some(ext);
        self
    }

    /// Convert into a wire-format [`RawIrisEvent`].
    pub fn into_raw_event(self, default_id: i64) -> RawIrisEvent {
        let id = self.id.unwrap_or(default_id);
        let v = json!({ "origin": self.origin, "enc": 31 }).to_string();
        let attachment_str = self.attachment.to_string();
        RawIrisEvent {
            msg: self.msg.clone(),
            room: Some(self.room_name),
            sender: Some(self.sender_name),
            raw: json!({
                "_id": id.to_string(),
                "id": id.to_string(),
                "type": self.msg_type.to_string(),
                "chat_id": self.room_id.to_string(),
                "user_id": self.sender_id.to_string(),
                "message": self.msg,
                "attachment": attachment_str,
                "created_at": "1700000000",
                "deleted_at": "0",
                "v": v,
            }),
            extension: self.extension,
        }
    }
}

#[derive(Clone)]
enum MockWsCmd {
    Text(String),
    Ping(Vec<u8>),
}

#[derive(Default)]
struct MockState {
    config: IrisConfig,
    replies: Vec<RecordedReply>,
    rooms: HashMap<i64, MockRoom>,
    users: HashMap<i64, MockUser>,
    /// Optional room-scoped OpenChat `link_member_type` overrides keyed by `(room_id, user_id)`.
    room_member_types: HashMap<(i64, i64), i32>,
    /// Ordered chat logs stored in mock DB (oldest -> newest).
    chat_logs: Vec<RawIrisEvent>,
    reactions: HashMap<i64, Vec<Reaction>>,
    /// Map of original_log_id -> (who, marker_id).
    deleted_map: HashMap<i64, (String, i64)>,
    /// Optional custom SQL responder invoked before built-in mock SQL tables.
    custom_query_rows: HashMap<String, Vec<QueryRow>>,
    /// If true, `/reply` responds with HTTP 200 `{success: false, message: ...}`.
    fail_replies_with: Option<String>,
    /// If true, bulk `POST /query {queries: [...]}` returns HTTP 400 `"missing query"` (simulates legacy Iris).
    legacy_query_mode: bool,
    /// Number of upcoming GET requests to fail with HTTP 503 before succeeding (for retry tests).
    fail_next_gets_503: u32,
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

    /// Force `/reply` to return HTTP 200 `{success: false, message}` (or pass `None` to restore).
    pub fn set_fail_replies(&self, message: Option<String>) {
        self.state.lock().unwrap().fail_replies_with = message;
    }

    /// Simulate an older Iris server that rejects bulk `/query` with HTTP 400 `"missing query"`.
    pub fn set_legacy_query_mode(&self, enabled: bool) {
        self.state.lock().unwrap().legacy_query_mode = enabled;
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
    pub fn mock_query(&self, sql_substring: impl Into<String>, rows: Vec<QueryRow>) {
        self.state
            .lock()
            .unwrap()
            .custom_query_rows
            .insert(sql_substring.into(), rows);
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
}

impl TestApp {
    /// Attach `bot` to a fresh local [`MockIrisServer`] with isolated in-memory KV storage.
    pub async fn new(bot: Bot) -> Result<Self> {
        let server = MockIrisServer::start().await?;
        let kv = KvStore::in_memory()?;
        kv.ensure_defaults()?;
        let bot = bot
            .with_endpoint(server.endpoint().clone())
            .kv(kv)
            .auto_fetch_long_message(false);
        bot.set_bot_id(999_999);
        Ok(Self { bot, server })
    }

    /// Attach `bot` to a fresh [`MockIrisServer`], keeping `bot`'s existing [`KvStore`].
    pub async fn with_existing_kv(bot: Bot) -> Result<Self> {
        let server = MockIrisServer::start().await?;
        let bot = bot
            .with_endpoint(server.endpoint().clone())
            .auto_fetch_long_message(false);
        bot.set_bot_id(999_999);
        Ok(Self { bot, server })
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

    /// Send a customized [`TestMessage`], await all handlers deterministically,
    /// and return every reply sent during this dispatch.
    pub async fn send(&self, msg: TestMessage) -> Result<RecordedReplies> {
        self.server.drain_replies();
        let id = self.server.next_log_id();
        let event = msg.into_raw_event(id);
        self.server.seed_chat(event.clone());
        self.bot.handle_raw_event(event).await?;
        Ok(RecordedReplies::new(self.server.drain_replies()))
    }

    /// Spawn handling of `msg` on a background task (without draining replies),
    /// useful for testing interactive `ctx.ask(...)` / `ctx.wait_for_*` conversation flows.
    pub fn spawn(&self, msg: TestMessage) -> tokio::task::JoinHandle<Result<()>> {
        let id = self.server.next_log_id();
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

    let (status, resp_body) = route_http(&method, &path, &query_str, &body, &state);
    let resp_bytes = resp_body.as_bytes();
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "OK",
    };
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        resp_bytes.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(resp_bytes).await?;
    stream.flush().await?;
    Ok(())
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn parse_query_params(q: &str) -> HashMap<String, String> {
    url::form_urlencoded::parse(q.as_bytes())
        .into_owned()
        .collect()
}

fn route_http(
    method: &str,
    path: &str,
    query_str: &str,
    body: &[u8],
    state: &Arc<Mutex<MockState>>,
) -> (u16, String) {
    let params = parse_query_params(query_str);
    let json_body: Value = serde_json::from_slice(body).unwrap_or(Value::Null);

    if method == "GET" {
        let mut st = state.lock().unwrap();
        if st.fail_next_gets_503 > 0 {
            st.fail_next_gets_503 -= 1;
            return (
                503,
                json!({"success": false, "message": "temporary unavailable"}).to_string(),
            );
        }
    }

    match (method, path) {
        ("POST", "/reply") => {
            if let Some(err_msg) = state.lock().unwrap().fail_replies_with.clone() {
                return (
                    200,
                    json!({"success": false, "message": err_msg}).to_string(),
                );
            }
            let room_id = json_body
                .get("room")
                .and_then(|v| {
                    v.as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .or_else(|| v.as_i64())
                })
                .unwrap_or(0);
            let reply_type = json_body
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("text")
                .to_owned();
            let data = json_body.get("data").cloned().unwrap_or(Value::Null);
            let thread_id = json_body.get("threadId").and_then(|v| {
                v.as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .or_else(|| v.as_i64())
            });

            state.lock().unwrap().replies.push(RecordedReply {
                room_id,
                reply_type,
                data,
                thread_id,
            });
            (
                200,
                json!({"success": true, "message": "Enqueued"}).to_string(),
            )
        }

        ("GET", "/config") => {
            let cfg = state.lock().unwrap().config.clone();
            (200, serde_json::to_string(&cfg).unwrap())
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
                    return (
                        500,
                        json!({"success": false, "message": format!("Unknown config {key}")})
                            .to_string(),
                    );
                }
            }
            (
                200,
                json!({"success": true, "message": "success"}).to_string(),
            )
        }

        ("GET", "/aot") => (
            200,
            json!({
                "success": true,
                "aot": {
                    "access_token": "mock-access-token",
                    "refresh_token": "mock-refresh-token",
                    "token_type": "bearer",
                    "d_id": "mock-device-id"
                }
            })
            .to_string(),
        ),

        ("POST", "/decrypt") => {
            let ct = json_body["b64_ciphertext"].as_str().unwrap_or("");
            (
                200,
                json!({"plain_text": format!("decrypted:{ct}")}).to_string(),
            )
        }

        ("POST", "/query") => {
            let mut st = state.lock().unwrap();
            st.query_count += 1;
            if let Some(queries) = json_body.get("queries").and_then(Value::as_array) {
                if st.legacy_query_mode {
                    return (400, json!({"error": "missing query"}).to_string());
                }
                let mut results = Vec::new();
                for q in queries {
                    let sql = q["query"].as_str().unwrap_or("");
                    let bind = q["bind"].as_array().cloned().unwrap_or_default();
                    results.push(eval_mock_sql(&st, sql, &bind));
                }
                (200, json!({"data": results}).to_string())
            } else {
                let sql = json_body["query"].as_str().unwrap_or("");
                let bind = json_body["bind"].as_array().cloned().unwrap_or_default();
                let rows = eval_mock_sql(&st, sql, &bind);
                (200, json!({"data": rows}).to_string())
            }
        }

        ("GET", p) if p.starts_with("/blob/") => {
            let size = p["/blob/".len()..].parse::<usize>().unwrap_or(0);
            (200, "x".repeat(size))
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
            (200, json!({"rooms": rooms}).to_string())
        }

        ("GET", p) if p.starts_with("/room/name/") => {
            let id = p["/room/name/".len()..].parse::<i64>().unwrap_or(0);
            let st = state.lock().unwrap();
            let name = st.rooms.get(&id).map(|r| r.name.clone());
            (200, json!({"payload": {"name": name}}).to_string())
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
            (200, json!({"payload": {"members": members}}).to_string())
        }

        ("GET", p) if p.starts_with("/room/") && p.ends_with("/links") => {
            (200, json!({"payload": null}).to_string())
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
            (200, json!({"payload": payload}).to_string())
        }

        ("GET", p) if p.starts_with("/user/name/") => {
            let id = p["/user/name/".len()..].parse::<i64>().unwrap_or(0);
            let st = state.lock().unwrap();
            let name = st.users.get(&id).map(|u| u.name.clone());
            (200, json!({"payload": {"name": name}}).to_string())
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
            (200, json!({"payload": payload}).to_string())
        }

        ("GET", p) if p.starts_with("/reactions/") => {
            let id = p["/reactions/".len()..].parse::<i64>().unwrap_or(0);
            let st = state.lock().unwrap();
            let rx = st.reactions.get(&id).cloned().unwrap_or_default();
            (200, json!({"payload": {"reactions": rx}}).to_string())
        }

        ("DELETE", "/chat/logs") => {
            let days = params
                .get("days")
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.0);
            let mut st = state.lock().unwrap();
            let count = st.chat_logs.len() as i64;
            st.chat_logs.clear();
            (
                200,
                json!({"payload": {"deleted": count, "cutoff_days": days}}).to_string(),
            )
        }

        ("GET", p) if p.starts_with("/chat/") && p.ends_with("/messages") => {
            let id_str = &p["/chat/".len()..p.len() - "/messages".len()];
            let room_id = id_str.parse::<i64>().unwrap_or(0);
            let limit = params
                .get("limit")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(50);
            let before = params.get("before").and_then(|s| s.parse::<i64>().ok());
            let st = state.lock().unwrap();
            let mut matched: Vec<RawIrisEvent> = st
                .chat_logs
                .iter()
                .filter(|ev| {
                    let cid = ev.raw["chat_id"]
                        .as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(0);
                    let id = ev.raw["id"]
                        .as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(0);
                    cid == room_id && before.is_none_or(|b| id < b)
                })
                .cloned()
                .collect();
            matched.reverse();
            let has_more = matched.len() > limit;
            matched.truncate(limit);
            let next_cursor = matched
                .last()
                .and_then(|ev| ev.raw["id"].as_str().map(ToOwned::to_owned));
            (
                200,
                json!({
                    "payload": {
                        "items": matched,
                        "next_cursor": next_cursor,
                        "has_more": has_more,
                    }
                })
                .to_string(),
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
                    let orig = st.chat_logs.iter().find(|ev| {
                        ev.raw["id"].as_str().and_then(|s| s.parse::<i64>().ok()) == Some(orig_id)
                    });
                    (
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
                        })
                        .to_string(),
                    )
                }
                None => (
                    200,
                    json!({"success": false, "message": "not a deleted message"}).to_string(),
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
                    let found = st.chat_logs.iter().find(|ev| {
                        ev.raw["id"].as_str().and_then(|s| s.parse::<i64>().ok()) == Some(id)
                    });
                    match found {
                        Some(ev) => (200, json!({"payload": ev}).to_string()),
                        None => (
                            200,
                            json!({"success": false, "message": "log not found"}).to_string(),
                        ),
                    }
                }
                [id_s, dir, n_s] if matches!(*dir, "prev" | "before" | "next" | "after") => {
                    let id = id_s.parse::<i64>().unwrap_or(0);
                    let n = n_s.parse::<usize>().unwrap_or(1);
                    let pos = st.chat_logs.iter().position(|ev| {
                        ev.raw["id"].as_str().and_then(|s| s.parse::<i64>().ok()) == Some(id)
                    });
                    let target = pos.and_then(|idx| {
                        let room_id = st.chat_logs[idx].raw["chat_id"].as_str().unwrap_or("");
                        let same_room: Vec<&RawIrisEvent> = st
                            .chat_logs
                            .iter()
                            .filter(|ev| ev.raw["chat_id"].as_str() == Some(room_id))
                            .collect();
                        let rpos = same_room.iter().position(|ev| {
                            ev.raw["id"].as_str().and_then(|s| s.parse::<i64>().ok()) == Some(id)
                        })?;
                        if matches!(*dir, "prev" | "before") {
                            rpos.checked_sub(n).and_then(|i| same_room.get(i)).copied()
                        } else {
                            same_room.get(rpos + n).copied()
                        }
                    });
                    match target {
                        Some(ev) => (200, json!({"payload": ev}).to_string()),
                        None => (
                            200,
                            json!({"success": false, "message": "message not found"}).to_string(),
                        ),
                    }
                }
                _ => (
                    404,
                    json!({"success": false, "message": "not found"}).to_string(),
                ),
            }
        }

        ("POST", "/search") => {
            let st = state.lock().unwrap();
            let q = json_body["query"].as_str().unwrap_or("");
            let limit = json_body["limit"].as_u64().unwrap_or(50) as usize;
            let room_filter = json_body["room"].as_i64();
            let hits: Vec<Value> = st
                .chat_logs
                .iter()
                .filter(|ev| {
                    let text_match = ev.msg.contains(q);
                    let room_ok = room_filter.is_none_or(|rid| {
                        ev.raw["chat_id"]
                            .as_str()
                            .and_then(|s| s.parse::<i64>().ok())
                            == Some(rid)
                    });
                    text_match && room_ok
                })
                .take(limit)
                .map(|ev| {
                    let id = ev.raw["id"]
                        .as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(0);
                    json!({
                        "id": id,
                        "preview": ev.msg,
                        "chat_id": ev.raw["chat_id"],
                        "user_id": ev.raw["user_id"],
                        "room_name": ev.room,
                        "sender_name": ev.sender,
                    })
                })
                .collect();
            (200, json!({"hits": hits}).to_string())
        }

        ("GET", "/process-status") => {
            let st = state.lock().unwrap();
            (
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
                })
                .to_string(),
            )
        }

        ("POST", "/process-command") => {
            let cmd = json_body["command"].as_str().unwrap_or("");
            (
                200,
                json!({"success": true, "message": format!("Process {cmd}")}).to_string(),
            )
        }

        ("GET", "/dashboard/status") => (
            200,
            json!({
                "isObserving": true,
                "statusMessage": "Observing database",
                "lastLogs": []
            })
            .to_string(),
        ),

        ("GET", "/openapi.json") => (
            200,
            json!({"openapi": "3.1.0", "info": {"title": "Mock Iris API", "version": "1.0.0"}})
                .to_string(),
        ),

        _ => (
            404,
            json!({"success": false, "message": format!("unknown mock route: {method} {path}")})
                .to_string(),
        ),
    }
}

fn eval_mock_sql(st: &MockState, sql: &str, bind: &[Value]) -> Vec<QueryRow> {
    for (needle, rows) in &st.custom_query_rows {
        if sql.contains(needle.as_str()) {
            return rows.clone();
        }
    }

    let lower = sql.to_ascii_lowercase();
    let first_id = bind.first().and_then(|v| {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
    });
    let second_id = bind.get(1).and_then(|v| {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
    });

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
        return vec![row];
    }

    if (lower.contains("from db2.friends") || lower.contains("from db2.open_chat_member"))
        && let Some(user) = first_id.and_then(|id| st.users.get(&id))
    {
        let mut row = QueryRow::new();
        row.insert("name".into(), Some(user.name.clone()));
        row.insert("nickname".into(), Some(user.name.clone()));
        return vec![row];
    }

    Vec::new()
}
