//! Handler contexts: [`ChatContext`], [`ErrorContext`], and [`AppContext`].
//!
//! Includes Discord-inspired typed [`Args`], fluent [`Reply`] sending, and interactive
//! `wait_for_*` / `ask` message collectors.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{broadcast, oneshot};

use crate::api::{
    ApiResponse, DeletedRecovery, IrisApi, MediaInput, QueryRow, Reaction, json_as_i32, json_as_i64,
};
use crate::args::Args;
use crate::error::{Error, Result};
use crate::fmt::{Reply, read_more};
use crate::kv::KvStore;
use crate::models::{EventKind, Message, RawIrisEvent, Room, User};

/// Thread-safe type map holding user-registered shared bot state (`bot.with_state(...)`).
#[derive(Debug, Default, Clone)]
pub struct StateMap {
    inner: Arc<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>,
}

impl StateMap {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) {
        let map = Arc::make_mut(&mut self.inner);
        map.insert(TypeId::of::<T>(), Arc::new(value));
    }

    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.inner
            .get(&TypeId::of::<T>())
            .and_then(|boxed| boxed.downcast_ref::<T>())
    }
}

/// Metadata summary of a registered command, available on [`AppContext`] / [`ChatContext`]
/// for building dynamic `!help` responses or AI introspection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandInfo {
    pub name: String,
    pub aliases: Vec<String>,
    pub description: Option<String>,
    pub usage: Option<String>,
    pub group: Option<String>,
    pub subcommands: Vec<String>,
    pub hidden: bool,
}

type WaiterPredicate = Box<dyn Fn(&ChatContext) -> bool + Send + Sync>;

struct WaiterEntry {
    id: u64,
    predicate: WaiterPredicate,
    tx: oneshot::Sender<ChatContext>,
}

/// Internal registry for consuming interactive waiters (such as [`ChatContext::ask`]).
///
/// Matching incoming events are delivered exclusively to the waiting prompt so normal
/// commands/triggers do not double-reply to the user's answer.
#[derive(Clone, Default)]
pub(crate) struct ExclusiveWaiters {
    entries: Arc<Mutex<Vec<WaiterEntry>>>,
    next_id: Arc<AtomicU64>,
}

impl std::fmt::Debug for ExclusiveWaiters {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let len = self.entries.lock().unwrap_or_else(|e| e.into_inner()).len();
        f.debug_struct("ExclusiveWaiters")
            .field("active_waiters", &len)
            .finish()
    }
}

pub(crate) struct WaiterGuard {
    id: u64,
    entries: Arc<Mutex<Vec<WaiterEntry>>>,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|e| e.id != self.id);
    }
}

impl ExclusiveWaiters {
    pub fn register<F>(&self, predicate: F) -> (WaiterGuard, oneshot::Receiver<ChatContext>)
    where
        F: Fn(&ChatContext) -> bool + Send + Sync + 'static,
    {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            guard.retain(|e| !e.tx.is_closed());
            guard.push(WaiterEntry {
                id,
                predicate: Box::new(predicate),
                tx,
            });
        }
        (
            WaiterGuard {
                id,
                entries: self.entries.clone(),
            },
            rx,
        )
    }

    /// Try to deliver `ctx` to the first matching live waiter. Returns `true` if consumed.
    pub fn try_deliver(&self, ctx: &ChatContext) -> bool {
        loop {
            let entry = {
                let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
                guard.retain(|e| !e.tx.is_closed());
                let pos = guard.iter().position(|e| (e.predicate)(ctx));
                pos.map(|idx| guard.remove(idx))
            };
            match entry {
                Some(e) => {
                    if e.tx.send(ctx.clone()).is_ok() {
                        return true;
                    }
                    // Receiver dropped between check and send; try remaining waiters.
                }
                None => return false,
            }
        }
    }
}

/// Shared application context passed to scheduled/background tasks, `on_ready` hooks,
/// and embedded inside [`ChatContext`].
#[derive(Debug, Clone)]
pub struct AppContext {
    api: IrisApi,
    kv: KvStore,
    state: StateMap,
    bot_id: Option<i64>,
    commands: Arc<Vec<CommandInfo>>,
    event_bus: broadcast::Sender<ChatContext>,
    exclusive_waiters: ExclusiveWaiters,
    auto_fetch_long_message: bool,
    allow_self_commands: bool,
}

impl AppContext {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        api: IrisApi,
        kv: KvStore,
        state: StateMap,
        bot_id: Option<i64>,
        commands: Arc<Vec<CommandInfo>>,
        event_bus: broadcast::Sender<ChatContext>,
        exclusive_waiters: ExclusiveWaiters,
        auto_fetch_long_message: bool,
        allow_self_commands: bool,
    ) -> Self {
        Self {
            api,
            kv,
            state,
            bot_id,
            commands,
            event_bus,
            exclusive_waiters,
            auto_fetch_long_message,
            allow_self_commands,
        }
    }

    /// Whether automatic CDN fetching of truncated long messages (>= 3900 chars) is enabled.
    pub fn auto_fetch_long_message(&self) -> bool {
        self.auto_fetch_long_message
    }

    /// Whether self-originated messages (`WRITE` / `POST`) are allowed to trigger commands & prompts.
    pub fn allow_self_commands(&self) -> bool {
        self.allow_self_commands
    }

    pub(crate) fn register_exclusive_waiter<F>(
        &self,
        predicate: F,
    ) -> (WaiterGuard, oneshot::Receiver<ChatContext>)
    where
        F: Fn(&ChatContext) -> bool + Send + Sync + 'static,
    {
        self.exclusive_waiters.register(predicate)
    }

    /// Iris HTTP API client.
    pub fn api(&self) -> &IrisApi {
        &self.api
    }

    /// Typed KakaoTalk DB helper facade (`db1`/`db2`/`db3`, auto-decryption safe).
    pub fn db(&self) -> crate::db::KakaoDb {
        self.api.db()
    }

    /// Persistent SQLite KV store (`iris.db`, compatible with `irispy-client`'s `PyKV`).
    pub fn kv(&self) -> &KvStore {
        &self.kv
    }

    /// Resolved KakaoTalk user ID of the bot itself (fetched from `/config`).
    pub fn bot_id(&self) -> Option<i64> {
        self.bot_id
    }

    /// Retrieve shared state previously registered via `Bot::with_state`.
    pub fn state<T: Send + Sync + 'static>(&self) -> Result<&T> {
        self.state
            .get::<T>()
            .ok_or_else(|| Error::MissingState(std::any::type_name::<T>()))
    }

    /// Retrieve shared state as `Option<&T>`.
    pub fn try_state<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.state.get::<T>()
    }

    /// Registered command metadata (useful for custom help commands).
    pub fn commands(&self) -> &[CommandInfo] {
        &self.commands
    }

    /// Subscribe to the live stream of incoming [`ChatContext`] events (used by `wait_for_*`).
    pub fn subscribe_events(&self) -> broadcast::Receiver<ChatContext> {
        self.event_bus.subscribe()
    }

    /// Send a text message to a specific room ID.
    pub async fn send_text(&self, room_id: i64, msg: impl Into<String>) -> Result<ApiResponse> {
        self.api.reply(room_id, msg, None).await
    }

    /// Send images to a specific room ID.
    pub async fn send_images(&self, room_id: i64, images: Vec<MediaInput>) -> Result<ApiResponse> {
        self.api.reply_images(room_id, images, None).await
    }

    /// Send a single media file (image/video/audio/file) to a specific room ID.
    pub async fn send_media(&self, room_id: i64, media: MediaInput) -> Result<ApiResponse> {
        self.api.reply_media(room_id, media, None).await
    }
}

/// Context passed to every event and command handler.
///
/// `ChatContext` is owned, cheap to [`Clone`] (`Arc`-backed internals), and `Send + Sync + 'static`,
/// so AI-generated async handlers never fight Rust lifetimes or borrow-checker rules.
#[derive(Debug, Clone)]
pub struct ChatContext {
    /// Room where the event occurred.
    pub room: Room,
    /// User who sent the message / triggered the event.
    pub sender: User,
    /// Parsed message payload.
    pub message: Message,
    /// Raw `chat_logs` row JSON (`json` field from Iris).
    pub raw: Value,
    /// High-level event classification derived from `v.origin`.
    pub event: EventKind,
    /// Shared app resources (API, KV, state, bot_id, command registry, event bus).
    pub app: AppContext,
    /// Optional subcommand name when dispatched via [`crate::Command::group`].
    subcommand_path: Option<String>,
    /// Shifted parameter string when dispatched via a subcommand.
    subcommand_param: Option<String>,
}

impl ChatContext {
    /// Build a [`ChatContext`] from a raw Iris `/ws` (or `/chat/{id}`) event frame.
    pub(crate) async fn from_raw_event(
        raw_event: RawIrisEvent,
        app: AppContext,
        auto_fetch_long_message: bool,
    ) -> Result<Self> {
        let raw = raw_event.raw;
        let v_str = raw.get("v").and_then(Value::as_str).unwrap_or("");
        let v = serde_json::from_str::<Value>(v_str)
            .unwrap_or_else(|_| Value::Object(serde_json::Map::new()));

        let chat_id = raw
            .get("chat_id")
            .and_then(json_as_i64)
            .ok_or_else(|| Error::Message(format!("missing or invalid chat_id in event: {raw}")))?;
        let user_id = raw.get("user_id").and_then(json_as_i64).unwrap_or(0);
        let msg_id = raw
            .get("id")
            .or_else(|| raw.get("_id"))
            .and_then(json_as_i64)
            .unwrap_or(0);
        let msg_type = raw.get("type").and_then(json_as_i32).unwrap_or(0);

        let msg_text = raw
            .get("message")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .unwrap_or(raw_event.msg);

        let raw_attachment = match raw.get("attachment") {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Null) | None => String::new(),
            Some(other) => other.to_string(),
        };

        let room_name = raw_event.room.unwrap_or_default();
        let sender_name = raw_event.sender;

        let room = Room::new(chat_id, room_name, app.api().clone());
        let sender = User::new(
            user_id,
            chat_id,
            sender_name,
            app.bot_id(),
            app.api().clone(),
        );
        let mut message = Message::from_raw_parts(
            msg_id,
            msg_type,
            msg_text,
            raw_attachment,
            v,
            raw_event.extension,
            app.api().clone(),
        );
        if auto_fetch_long_message {
            message.maybe_fetch_long_message(app.api()).await;
        }
        let event = EventKind::from_origin(message.origin());

        Ok(Self {
            room,
            sender,
            message,
            raw,
            event,
            app,
            subcommand_path: None,
            subcommand_param: None,
        })
    }

    /// Create a derived context for a matched subcommand with shifted `param`/`args`.
    pub(crate) fn for_subcommand(&self, sub_name: &str, rest_param: Option<String>) -> Self {
        let mut cloned = self.clone();
        cloned.subcommand_path = Some(format!("{} {sub_name}", self.command()));
        cloned.subcommand_param = rest_param.clone();
        cloned.message.has_param = rest_param.as_deref().is_some_and(|p| !p.trim().is_empty());
        cloned.message.param = rest_param;
        cloned
    }

    // ── Quick Accessors ────────────────────────────────────────────────────────

    /// Iris HTTP API client.
    pub fn api(&self) -> &IrisApi {
        self.app.api()
    }

    /// Typed KakaoTalk DB helper facade (`db1`/`db2`/`db3`, auto-decryption safe).
    pub fn db(&self) -> crate::db::KakaoDb {
        self.app.db()
    }

    /// Persistent SQLite KV store (`iris.db`).
    pub fn kv(&self) -> &KvStore {
        self.app.kv()
    }

    /// Retrieve shared state previously registered via `Bot::with_state`.
    pub fn state<T: Send + Sync + 'static>(&self) -> Result<&T> {
        self.app.state::<T>()
    }

    /// Retrieve shared state as `Option<&T>`.
    pub fn try_state<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.app.try_state::<T>()
    }

    /// Resolved bot user ID from `/config`.
    pub fn bot_id(&self) -> Option<i64> {
        self.app.bot_id()
    }

    /// Returns `true` if this message was sent by the bot itself.
    pub fn is_from_bot(&self) -> bool {
        self.bot_id()
            .is_some_and(|id| id != 0 && id == self.sender.id)
    }

    /// Full message text (`self.message.msg`).
    pub fn text(&self) -> &str {
        &self.message.msg
    }

    /// Active command token (or `"{parent} {sub}"` when inside a subcommand handler).
    pub fn command(&self) -> &str {
        self.subcommand_path
            .as_deref()
            .unwrap_or(&self.message.command)
    }

    /// Text after the command (or subcommand), if present.
    pub fn param(&self) -> Option<&str> {
        if self.subcommand_path.is_some() {
            self.subcommand_param.as_deref()
        } else {
            self.message.param.as_deref()
        }
    }

    /// Require a non-empty parameter, returning [`Error::InvalidInput`] if absent.
    pub fn require_param(&self) -> Result<&str> {
        self.param()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::InvalidInput(format!("'{}' 명령어에 인자가 필요합니다.", self.command()))
            })
    }

    /// Quote-aware typed argument parser (`Args`, Discord `serenity` style).
    pub fn args(&self) -> Args {
        match self.param() {
            Some(p) => Args::parse(p),
            None => Args::empty(),
        }
    }

    /// Immediate sender display name from the event payload, falling back to `"Unknown"`.
    /// For guaranteed DB resolution when the event lacked a name, call `ctx.sender.name().await`.
    pub fn sender_name(&self) -> &str {
        self.sender.cached_name().unwrap_or("Unknown")
    }

    /// Returns `true` if the sender is in the `admin` list in `KvStore`.
    pub fn is_admin(&self) -> Result<bool> {
        self.kv().is_admin(self.sender.id)
    }

    /// Returns `true` if the sender is in the `ban` list in `KvStore`.
    pub fn is_banned(&self) -> Result<bool> {
        self.kv().is_banned(self.sender.id)
    }

    // ── Reply Helpers ──────────────────────────────────────────────────────────

    /// Send a fluent [`Reply`] builder (text, thread, images, media, or room override).
    pub async fn send(&self, reply: Reply) -> Result<ApiResponse> {
        reply.send(self).await
    }

    /// Reply with text to the current room.
    pub async fn reply(&self, message: impl Into<String>) -> Result<ApiResponse> {
        self.api().reply(self.room.id, message, None).await
    }

    /// Reply with KakaoTalk's collapsible `"전체보기"` (Read More) fold.
    pub async fn reply_read_more(
        &self,
        summary: impl AsRef<str>,
        body: impl AsRef<str>,
    ) -> Result<ApiResponse> {
        self.reply(read_more(summary, body)).await
    }

    /// Reply with text to a specific room ID.
    pub async fn reply_to(&self, room_id: i64, message: impl Into<String>) -> Result<ApiResponse> {
        self.api().reply(room_id, message, None).await
    }

    /// Reply with text inside a specific KakaoTalk thread.
    pub async fn reply_thread(
        &self,
        message: impl Into<String>,
        thread_id: i64,
    ) -> Result<ApiResponse> {
        self.api()
            .reply(self.room.id, message, Some(thread_id))
            .await
    }

    /// Reply with a single image (bytes, file path, URL, or named image) to the current room.
    pub async fn reply_image(&self, image: impl Into<MediaInput>) -> Result<ApiResponse> {
        self.api()
            .reply_images(self.room.id, vec![image.into()], None)
            .await
    }

    /// Reply with multiple images to the current room.
    pub async fn reply_images(&self, images: Vec<MediaInput>) -> Result<ApiResponse> {
        self.api().reply_images(self.room.id, images, None).await
    }

    /// Reply with any media attachment (image, video, audio, or file) to the current room.
    pub async fn reply_media(&self, media: MediaInput) -> Result<ApiResponse> {
        self.api().reply_media(self.room.id, media, None).await
    }

    /// Reply with a named document/file attachment to the current room.
    pub async fn reply_file(
        &self,
        filename: impl Into<String>,
        bytes: impl Into<Vec<u8>>,
    ) -> Result<ApiResponse> {
        self.reply_media(MediaInput::document(filename, bytes))
            .await
    }

    // ── Interactive Collectors (Discord `wait_for` / `serenity::collector` style) ──

    /// Wait for the next incoming standard message matching `predicate` within `timeout`.
    /// Wait for the next incoming event of **any** [`EventKind`] matching `predicate` within `timeout`.
    ///
    /// Non-consuming: normal event/command handlers still receive the event.
    pub async fn wait_for_event<F>(
        &self,
        timeout: Duration,
        mut predicate: F,
    ) -> Option<ChatContext>
    where
        F: FnMut(&ChatContext) -> bool,
    {
        let mut rx = self.app.subscribe_events();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return None;
            }
            match tokio::time::timeout(deadline - now, rx.recv()).await {
                Ok(Ok(next_ctx)) => {
                    if predicate(&next_ctx) {
                        return Some(next_ctx);
                    }
                }
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
                Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => return None,
            }
        }
    }

    /// Wait for the next incoming message matching `predicate` within `timeout`.
    ///
    /// Matches `EventKind::Message` (and `EventKind::SelfMessage` when `allow_self_commands` is enabled).
    pub async fn wait_for_message<F>(
        &self,
        timeout: Duration,
        mut predicate: F,
    ) -> Option<ChatContext>
    where
        F: FnMut(&ChatContext) -> bool,
    {
        let allow_self = self.app.allow_self_commands();
        self.wait_for_event(timeout, move |next_ctx| {
            let is_msg = next_ctx.event == EventKind::Message
                || (allow_self && next_ctx.event == EventKind::SelfMessage);
            is_msg && predicate(next_ctx)
        })
        .await
    }

    /// Wait for the next message in the **same room** matching `predicate` within `timeout`.
    pub async fn wait_for_room_message<F>(
        &self,
        timeout: Duration,
        mut predicate: F,
    ) -> Option<ChatContext>
    where
        F: FnMut(&ChatContext) -> bool,
    {
        let room_id = self.room.id;
        self.wait_for_message(timeout, move |m| m.room.id == room_id && predicate(m))
            .await
    }

    /// Wait for the next message from the **same sender in the same room** within `timeout`.
    pub async fn wait_for_user_reply(&self, timeout: Duration) -> Option<ChatContext> {
        let room_id = self.room.id;
        let sender_id = self.sender.id;
        self.wait_for_message(timeout, move |m| {
            m.room.id == room_id && m.sender.id == sender_id
        })
        .await
    }

    /// Send `prompt` to the room, then wait up to `timeout` for the same sender's next message.
    ///
    /// Registers an exclusive waiter *before* sending `prompt` so fast replies are never missed,
    /// and **consumes** the user's reply so normal command/trigger handlers do not double-reply.
    pub async fn ask(
        &self,
        prompt: impl Into<String>,
        timeout: Duration,
    ) -> Result<Option<ChatContext>> {
        let room_id = self.room.id;
        let sender_id = self.sender.id;
        let allow_self = self.app.allow_self_commands();

        let (_guard, rx) = self.app.register_exclusive_waiter(move |next_ctx| {
            let is_msg = next_ctx.event == EventKind::Message
                || (allow_self && next_ctx.event == EventKind::SelfMessage);
            is_msg && next_ctx.room.id == room_id && next_ctx.sender.id == sender_id
        });

        self.reply(prompt).await?;

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(reply_ctx)) => Ok(Some(reply_ctx)),
            Ok(Err(_)) | Err(_) => Ok(None),
        }
    }

    // ── Conversation Navigation & Inspection ───────────────────────────────────

    /// Fetch the original message that this message is replying to (`attachment.src_logId`).
    ///
    /// Tries modern Iris `GET /chat/{src_log_id}` first, and automatically falls back
    /// to `SELECT * FROM db1.chat_logs WHERE id = ?` only on older Iris servers that do not
    /// implement the endpoint.
    pub async fn get_source(&self) -> Result<Option<ChatContext>> {
        let Some(src_log_id) = self.message.src_log_id() else {
            return Ok(None);
        };

        match self.api().get_chat(src_log_id).await {
            Ok(Some(frame)) => {
                return Ok(Some(
                    ChatContext::from_raw_event(
                        frame,
                        self.app.clone(),
                        self.app.auto_fetch_long_message(),
                    )
                    .await?,
                ));
            }
            Ok(None) => return Ok(None),
            Err(err) if !is_endpoint_unsupported(&err) => return Err(err),
            Err(_) => {}
        }

        let rows = self
            .api()
            .query(
                "SELECT * FROM db1.chat_logs WHERE id = ?",
                vec![json!(src_log_id)],
            )
            .await?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(None);
        };
        Ok(Some(self.build_from_query_row(row).await?))
    }

    /// Fetch the `n`-th previous message in this room (`n >= 1`).
    ///
    /// Uses Iris v0.36+ `GET /chat/{id}/prev/{n}` with automatic fallback to a bounded
    /// recursive CTE query on older Iris servers.
    pub async fn get_previous_chat(&self, n: u32) -> Result<Option<ChatContext>> {
        if n == 0 {
            return Err(Error::InvalidInput("n must be >= 1".into()));
        }

        match self.api().get_previous_frame(self.message.id, n).await {
            Ok(Some(frame)) => {
                return Ok(Some(
                    ChatContext::from_raw_event(
                        frame,
                        self.app.clone(),
                        self.app.auto_fetch_long_message(),
                    )
                    .await?,
                ));
            }
            Ok(None) => return Ok(None),
            Err(err) if !is_endpoint_unsupported(&err) => return Err(err),
            Err(_) => {}
        }

        let max_depth = n.min(200);
        const SQL: &str = r#"
            WITH RECURSIVE ChatHistory AS (
                SELECT *, 0 AS depth FROM db1.chat_logs WHERE id = ? AND chat_id = ?
                UNION ALL
                SELECT c.*, h.depth + 1
                FROM db1.chat_logs c
                JOIN ChatHistory h ON c.id = h.prev_id AND c.chat_id = h.chat_id
                WHERE h.depth < ?
                  AND h.prev_id IS NOT NULL
                  AND h.prev_id != 0
                  AND c.id IS NOT NULL
            )
            SELECT * FROM ChatHistory WHERE depth = ? LIMIT 1;
        "#;
        let rows = self
            .api()
            .query(
                SQL,
                vec![
                    json!(self.message.id),
                    json!(self.room.id),
                    json!(max_depth),
                    json!(n),
                ],
            )
            .await?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(None);
        };
        Ok(Some(self.build_from_query_row(row).await?))
    }

    /// Fetch the `n`-th next message in this room (`n >= 1`).
    ///
    /// Uses Iris v0.36+ `GET /chat/{id}/next/{n}` with automatic fallback to a bounded
    /// recursive CTE query on older Iris servers.
    pub async fn get_next_chat(&self, n: u32) -> Result<Option<ChatContext>> {
        if n == 0 {
            return Err(Error::InvalidInput("n must be >= 1".into()));
        }

        match self.api().get_next_frame(self.message.id, n).await {
            Ok(Some(frame)) => {
                return Ok(Some(
                    ChatContext::from_raw_event(
                        frame,
                        self.app.clone(),
                        self.app.auto_fetch_long_message(),
                    )
                    .await?,
                ));
            }
            Ok(None) => return Ok(None),
            Err(err) if !is_endpoint_unsupported(&err) => return Err(err),
            Err(_) => {}
        }

        let max_depth = n.min(200);
        const SQL: &str = r#"
            WITH RECURSIVE ChatHistory AS (
                SELECT *, 0 AS depth FROM db1.chat_logs WHERE id = ? AND chat_id = ?
                UNION ALL
                SELECT c.*, h.depth + 1
                FROM db1.chat_logs c
                JOIN ChatHistory h ON c.prev_id = h.id AND c.chat_id = h.chat_id
                WHERE h.depth < ?
                  AND c.prev_id IS NOT NULL
                  AND c.prev_id != 0
                  AND h.id IS NOT NULL
                  AND c.id IS NOT NULL
            )
            SELECT * FROM ChatHistory WHERE depth = ? LIMIT 1;
        "#;
        let rows = self
            .api()
            .query(
                SQL,
                vec![
                    json!(self.message.id),
                    json!(self.room.id),
                    json!(max_depth),
                    json!(n),
                ],
            )
            .await?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(None);
        };
        Ok(Some(self.build_from_query_row(row).await?))
    }

    /// Fetch emoji reactions on this message (`GET /reactions/{id}`, Iris v0.36+).
    pub async fn get_reactions(&self) -> Result<Vec<Reaction>> {
        self.api().get_reactions(self.message.id).await
    }

    /// If this event is a deletion marker (or an already-deleted message), recover the
    /// original plaintext message (`GET /chat/{id}/deleted`, Iris v0.36+).
    pub async fn get_deleted_recovery(&self) -> Result<Option<DeletedRecovery>> {
        self.api().get_deleted_chat(self.message.id).await
    }

    async fn build_from_query_row(&self, row: QueryRow) -> Result<ChatContext> {
        let user_id = row
            .get("user_id")
            .and_then(|v| v.as_deref())
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let sender_name = self.lookup_user_name(user_id).await;

        let mut map = serde_json::Map::new();
        for (k, v) in row {
            map.insert(k, v.map(Value::String).unwrap_or(Value::Null));
        }
        let msg = map
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();

        let frame = RawIrisEvent {
            msg,
            room: Some(self.room.name.clone()),
            sender: sender_name,
            raw: Value::Object(map),
            extension: None,
        };
        ChatContext::from_raw_event(frame, self.app.clone(), self.app.auto_fetch_long_message())
            .await
    }

    async fn lookup_user_name(&self, user_id: i64) -> Option<String> {
        if let Ok(Some(name)) = self.api().get_user_name(user_id).await
            && !name.is_empty()
        {
            return Some(name);
        }

        // Try OpenChat member scoped to this room first (works on KakaoTalk 26.10+ where db2.friends is absent).
        if let Ok(rows) = self
            .api()
            .query(
                "SELECT T2.nickname, T2.enc \
                 FROM db1.chat_rooms AS T1 \
                 INNER JOIN db2.open_chat_member AS T2 ON T1.link_id = T2.link_id \
                 WHERE T2.user_id = ? AND T1.id = ? LIMIT 1",
                vec![json!(user_id), json!(self.room.id)],
            )
            .await
            && let Some(name) = rows
                .first()
                .and_then(|r| r.get("nickname"))
                .and_then(|v| v.clone())
                .filter(|s| !s.is_empty())
        {
            return Some(name);
        }

        // Legacy fallback for older KakaoTalk DBs that still have db2.friends.
        self.api()
            .query(
                "SELECT name, enc FROM db2.friends WHERE id = ? LIMIT 1",
                vec![json!(user_id)],
            )
            .await
            .ok()
            .and_then(|rows| rows.first()?.get("name")?.clone())
            .filter(|s| !s.is_empty())
    }
}

fn is_endpoint_unsupported(err: &Error) -> bool {
    matches!(
        err,
        Error::Api {
            status: 404 | 405 | 501,
            ..
        }
    )
}

/// Context passed to `bot.on_error(...)` handlers when any event/command handler returns an `Err`.
#[derive(Debug, Clone)]
pub struct ErrorContext {
    /// Event or command name that failed.
    pub event: String,
    /// Human-readable handler label (e.g. command name or `"message"`).
    pub handler: String,
    /// Shared error reference.
    pub error: Arc<Error>,
    /// Originating [`ChatContext`], if the failure happened while handling a chat event.
    pub chat: Option<ChatContext>,
}
