//! Handler contexts: [`ChatContext`], [`ErrorContext`], and [`AppContext`].
//!
//! Includes Discord-inspired typed [`Args`], fluent [`Reply`] sending, and interactive
//! `wait_for_*` / `ask` message collectors.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, oneshot, watch};

use crate::api::{
    ApiResponse, DeletedRecovery, IrisApi, MediaInput, QueryRow, Reaction, json_as_i32, json_as_i64,
};
use crate::args::Args;
use crate::error::{Error, Result};
use crate::fmt::{Reply, read_more, split_chunks};
#[cfg(feature = "kakaolink")]
use crate::kakaolink::{IrisLink, KakaoLinkSendRequest, SearchFrom};
use crate::kv::{KvStore, NamespacedKv};
use crate::models::{EventKind, Message, RawIrisEvent, Room, User};

static NEXT_DISPATCH_ID: AtomicU64 = AtomicU64::new(1);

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_description: Option<String>,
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

/// Per-dispatch concurrency semaphore permit slot shared across an event handler's contexts.
///
/// Releasing the permit while parked inside `ctx.ask*` / `ctx.wait_for_*` guarantees that
/// interactive prompts never deadlock `max_concurrency` (even at `.max_concurrency(1)`).
#[derive(Debug, Clone)]
pub(crate) struct ConcurrencyPermitSlot {
    sem: Arc<Semaphore>,
    permit: Arc<Mutex<Option<OwnedSemaphorePermit>>>,
    parked: Arc<AtomicUsize>,
    finished: Arc<AtomicBool>,
}

pub(crate) struct FinishPermitGuard {
    slot: ConcurrencyPermitSlot,
}

impl Drop for FinishPermitGuard {
    fn drop(&mut self) {
        self.slot.finished.store(true, Ordering::Release);
        let _ = self
            .slot
            .permit
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }
}

pub(crate) struct ParkedPermitGuard {
    slot: Option<ConcurrencyPermitSlot>,
    active: bool,
}

impl ParkedPermitGuard {
    pub async fn resume(mut self, shutdown_rx: &mut watch::Receiver<bool>) {
        if !self.active {
            return;
        }
        self.active = false;
        let Some(slot) = self.slot.take() else {
            return;
        };
        let prev = slot.parked.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 && !slot.finished.load(Ordering::Acquire) && !*shutdown_rx.borrow() {
            let acquired = tokio::select! {
                biased;
                _ = wait_for_shutdown(shutdown_rx) => None,
                res = slot.sem.clone().acquire_owned() => res.ok(),
            };
            if let Some(p) = acquired
                && slot.parked.load(Ordering::Acquire) == 0
                && !slot.finished.load(Ordering::Acquire)
            {
                let mut guard = slot.permit.lock().unwrap_or_else(|e| e.into_inner());
                if guard.is_none() {
                    *guard = Some(p);
                }
            }
        }
    }
}

impl Drop for ParkedPermitGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            if let Some(slot) = self.slot.take() {
                let prev = slot.parked.fetch_sub(1, Ordering::AcqRel);
                if prev == 1 && !slot.finished.load(Ordering::Acquire) {
                    // Best-effort non-blocking reacquire when dropped early (e.g. external timeout/select!).
                    if let Ok(p) = slot.sem.clone().try_acquire_owned() {
                        let mut guard = slot.permit.lock().unwrap_or_else(|e| e.into_inner());
                        if guard.is_none()
                            && slot.parked.load(Ordering::Acquire) == 0
                            && !slot.finished.load(Ordering::Acquire)
                        {
                            *guard = Some(p);
                        }
                    } else if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        handle.spawn(async move {
                            if let Ok(p) = slot.sem.clone().acquire_owned().await
                                && slot.parked.load(Ordering::Acquire) == 0
                                && !slot.finished.load(Ordering::Acquire)
                            {
                                let mut guard =
                                    slot.permit.lock().unwrap_or_else(|e| e.into_inner());
                                if guard.is_none() {
                                    *guard = Some(p);
                                }
                            }
                        });
                    }
                }
            }
        }
    }
}

impl ConcurrencyPermitSlot {
    pub fn new(sem: Arc<Semaphore>, permit: OwnedSemaphorePermit) -> Self {
        Self {
            sem,
            permit: Arc::new(Mutex::new(Some(permit))),
            parked: Arc::new(AtomicUsize::new(0)),
            finished: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn finish_guard(&self) -> FinishPermitGuard {
        FinishPermitGuard { slot: self.clone() }
    }

    pub fn park(&self) -> ParkedPermitGuard {
        self.parked.fetch_add(1, Ordering::AcqRel);
        // Drop the concurrency permit while parked so incoming replies can be processed.
        let _ = self.permit.lock().unwrap_or_else(|e| e.into_inner()).take();
        ParkedPermitGuard {
            slot: Some(self.clone()),
            active: true,
        }
    }
}

async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    loop {
        if rx.changed().await.is_err() {
            // Sender dropped without signaling shutdown (e.g. standalone TestApp dispatch);
            // wait indefinitely so callers do not spuriously cancel.
            std::future::pending::<()>().await;
        }
        if *rx.borrow() {
            return;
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
    max_reply_chars: Option<usize>,
    #[cfg(feature = "kakaolink")]
    kakaolink: Option<IrisLink>,
    permit_slot: Option<ConcurrencyPermitSlot>,
    shutdown_rx: watch::Receiver<bool>,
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
        max_reply_chars: Option<usize>,
        #[cfg(feature = "kakaolink")] kakaolink: Option<IrisLink>,
        permit_slot: Option<ConcurrencyPermitSlot>,
        shutdown_rx: watch::Receiver<bool>,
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
            max_reply_chars,
            #[cfg(feature = "kakaolink")]
            kakaolink,
            permit_slot,
            shutdown_rx,
        }
    }

    /// Configured automatic text-reply chunk limit (`Bot::max_reply_chars`), if any.
    pub fn max_reply_chars(&self) -> Option<usize> {
        self.max_reply_chars
    }

    /// Access the bot-configured [`IrisLink`] client (`Bot::with_kakaolink*`).
    #[cfg(feature = "kakaolink")]
    pub fn kakaolink(&self) -> Result<&IrisLink> {
        self.kakaolink
            .as_ref()
            .ok_or_else(|| Error::KakaoLink(crate::kakaolink::KakaoLinkError::MissingConfig))
    }

    /// Access the bot-configured [`IrisLink`] client as `Option<&IrisLink>`.
    #[cfg(feature = "kakaolink")]
    pub fn try_kakaolink(&self) -> Option<&IrisLink> {
        self.kakaolink.as_ref()
    }

    pub(crate) fn park_concurrency_permit(&self) -> ParkedPermitGuard {
        match &self.permit_slot {
            Some(slot) => slot.park(),
            None => ParkedPermitGuard {
                slot: None,
                active: false,
            },
        }
    }

    /// Returns `true` once graceful shutdown has been initiated for the running bot.
    pub fn is_shutting_down(&self) -> bool {
        *self.shutdown_rx.borrow()
    }

    /// Clone a watch receiver notified when the running bot initiates graceful shutdown.
    pub fn shutdown_receiver(&self) -> watch::Receiver<bool> {
        self.shutdown_rx.clone()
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
    /// Monotonic per-dispatch identifier (stable across clones & subcommands for this event).
    dispatch_id: u64,
    /// Regex capture groups populated for `on_regex` / `on_regex_captures` triggers (`0` = full match).
    captures: Arc<Vec<String>>,
}

impl ChatContext {
    /// Build a [`ChatContext`] from a raw Iris `/ws` (or `/chat/{id}`) event frame.
    pub(crate) async fn from_raw_event(
        raw_event: RawIrisEvent,
        app: AppContext,
        auto_fetch_long_message: bool,
    ) -> Result<Self> {
        let raw = raw_event.raw;
        let v = match raw.get("v") {
            Some(Value::String(s)) => serde_json::from_str::<Value>(s)
                .unwrap_or_else(|_| Value::Object(serde_json::Map::new())),
            Some(Value::Object(map)) => Value::Object(map.clone()),
            _ => Value::Object(serde_json::Map::new()),
        };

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
        let created_at = raw.get("created_at").and_then(json_as_i64);
        let prev_id = raw.get("prev_id").and_then(json_as_i64);
        let thread_id = raw.get("thread_id").and_then(json_as_i64);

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
        )
        .with_row_meta(created_at, prev_id, thread_id);
        if auto_fetch_long_message {
            message.maybe_fetch_long_message(app.api()).await;
        }
        let event = EventKind::from_origin(message.origin());
        let dispatch_id = NEXT_DISPATCH_ID.fetch_add(1, Ordering::Relaxed);

        Ok(Self {
            room,
            sender,
            message,
            raw,
            event,
            app,
            subcommand_path: None,
            subcommand_param: None,
            dispatch_id,
            captures: Arc::new(Vec::new()),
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

    /// Create a derived context carrying regex capture groups (`0` = full match, `1..` = groups).
    pub(crate) fn with_captures(&self, captures: Vec<String>) -> Self {
        let mut cloned = self.clone();
        cloned.captures = Arc::new(captures);
        cloned
    }

    pub(crate) fn dispatch_id(&self) -> u64 {
        self.dispatch_id
    }

    /// Regex capture groups for `on_regex` / `on_regex_captures` triggers (`[0]` is the full match).
    pub fn captures(&self) -> &[String] {
        &self.captures
    }

    /// Convenience accessor for a single regex capture group (`0` = full match, `1` = first group).
    pub fn capture(&self, index: usize) -> Option<&str> {
        self.captures.get(index).map(String::as_str)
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

    /// Room-scoped [`NamespacedKv`] view (`"room:{room_id}:"`).
    pub fn room_kv(&self) -> NamespacedKv {
        self.kv().namespace(format!("room:{}:", self.room.id))
    }

    /// Sender-scoped [`NamespacedKv`] view (`"user:{sender_id}:"`).
    pub fn user_kv(&self) -> NamespacedKv {
        self.kv().namespace(format!("user:{}:", self.sender.id))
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
    ///
    /// Checks `EventKind::SelfMessage` (`WRITE`/`POST`), `extension.is_mine`, `v["isMine"]`,
    /// and resolved `bot_id == sender.id`, covering OpenChat (distinct 19-digit profile IDs)
    /// and webhook runs before `/config` is resolved.
    pub fn is_from_bot(&self) -> bool {
        if self.event == EventKind::SelfMessage {
            return true;
        }
        if self.message.extension.as_ref().and_then(|ext| ext.is_mine) == Some(true) {
            return true;
        }
        if self.message.v.get("isMine").and_then(Value::as_bool) == Some(true) {
            return true;
        }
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

    /// Async non-blocking variant of [`ChatContext::is_admin`].
    pub async fn is_admin_async(&self) -> Result<bool> {
        self.kv().is_admin_async(self.sender.id).await
    }

    /// Returns `true` if the sender is in the `ban` list in `KvStore`.
    pub fn is_banned(&self) -> Result<bool> {
        self.kv().is_banned(self.sender.id)
    }

    /// Async non-blocking variant of [`ChatContext::is_banned`].
    pub async fn is_banned_async(&self) -> Result<bool> {
        self.kv().is_banned_async(self.sender.id).await
    }

    // ── Reply Helpers ──────────────────────────────────────────────────────────

    /// Send a fluent [`Reply`] builder (text, thread, images, media, or room override).
    pub async fn send(&self, reply: Reply) -> Result<ApiResponse> {
        reply.send(self).await
    }

    /// Reply with text to the current room (automatically chunked if `Bot::max_reply_chars` is set).
    pub async fn reply(&self, message: impl Into<String>) -> Result<ApiResponse> {
        let text = message.into();
        if let Some(limit) = self.app.max_reply_chars()
            && text.chars().count() > limit
        {
            let mut last = None;
            for chunk in split_chunks(&text, limit) {
                last = Some(self.api().reply(self.room.id, chunk, None).await?);
            }
            return Ok(last.unwrap_or(ApiResponse {
                success: true,
                message: Some("No-op empty reply".into()),
            }));
        }
        self.api().reply(self.room.id, text, None).await
    }

    /// Access the bot-configured [`IrisLink`] client (`Bot::with_kakaolink*`).
    #[cfg(feature = "kakaolink")]
    pub fn kakaolink(&self) -> Result<&IrisLink> {
        self.app.kakaolink()
    }

    /// Send a KakaoLink custom template directly to the current chat room (`ctx.room.name` / `ctx.room.id`).
    #[cfg(feature = "kakaolink")]
    pub async fn reply_kakaolink(&self, template_id: i64, template_args: Value) -> Result<()> {
        let link = self.app.kakaolink()?;
        let req = KakaoLinkSendRequest::new(self.room.name.clone(), template_id, template_args)
            .search_from(SearchFrom::Chatrooms)
            .receiver_id(self.room.id);
        link.send(req).await
    }

    /// Reply with KakaoTalk's collapsible `"전체보기"` (Read More) fold.
    pub async fn reply_read_more(
        &self,
        summary: impl AsRef<str>,
        body: impl AsRef<str>,
    ) -> Result<ApiResponse> {
        self.reply(read_more(summary, body)).await
    }

    /// Split long text into chunks of at most `max_chars` characters (preferring newline and
    /// whitespace boundaries) and send each chunk sequentially to the current room.
    pub async fn reply_chunks(
        &self,
        text: impl AsRef<str>,
        max_chars: usize,
    ) -> Result<Vec<ApiResponse>> {
        let chunks = split_chunks(text.as_ref(), max_chars);
        let mut responses = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            responses.push(self.reply(chunk).await?);
        }
        Ok(responses)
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

    /// Wait for the next incoming event of **any** [`EventKind`] matching `predicate` within `timeout`.
    ///
    /// Non-consuming: normal event/command handlers still receive the event.
    /// Automatically releases the handler's concurrency permit while waiting and wakes
    /// immediately on graceful shutdown.
    pub async fn wait_for_event<F>(
        &self,
        timeout: Duration,
        mut predicate: F,
    ) -> Option<ChatContext>
    where
        F: FnMut(&ChatContext) -> bool,
    {
        let mut shutdown_rx = self.app.shutdown_receiver();
        if *shutdown_rx.borrow() {
            return None;
        }
        let mut rx = self.app.subscribe_events();
        let permit_guard = self.app.park_concurrency_permit();
        let deadline = tokio::time::Instant::now() + timeout;
        let result = loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break None;
            }
            tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut shutdown_rx) => break None,
                recv = tokio::time::timeout(deadline - now, rx.recv()) => match recv {
                    Ok(Ok(next_ctx)) => {
                        if predicate(&next_ctx) {
                            break Some(next_ctx);
                        }
                    }
                    Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
                    Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => break None,
                },
            }
        };
        permit_guard.resume(&mut shutdown_rx).await;
        result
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
    /// **consumes** the user's reply so normal command/trigger handlers do not double-reply,
    /// skips the bot's own prompt echo when `allow_self_commands` is enabled, releases the
    /// handler's concurrency permit while waiting, and cancels cleanly on graceful shutdown.
    pub async fn ask(
        &self,
        prompt: impl Into<String>,
        timeout: Duration,
    ) -> Result<Option<ChatContext>> {
        self.ask_with_filter(prompt, timeout, |_| true).await
    }

    /// Same as [`ChatContext::ask`], but only consumes and returns messages matching `predicate`.
    pub async fn ask_with_filter<F>(
        &self,
        prompt: impl Into<String>,
        timeout: Duration,
        predicate: F,
    ) -> Result<Option<ChatContext>>
    where
        F: Fn(&ChatContext) -> bool + Send + Sync + 'static,
    {
        let mut shutdown_rx = self.app.shutdown_receiver();
        if *shutdown_rx.borrow() {
            return Ok(None);
        }

        let prompt_text = prompt.into();
        let room_id = self.room.id;
        let sender_id = self.sender.id;
        let allow_self = self.app.allow_self_commands();
        let skip_echo = if allow_self && self.is_from_bot() {
            Some((prompt_text.clone(), AtomicBool::new(false)))
        } else {
            None
        };

        let (_guard, rx) = self.app.register_exclusive_waiter(move |next_ctx| {
            let is_msg = next_ctx.event == EventKind::Message
                || (allow_self && next_ctx.event == EventKind::SelfMessage);
            if !(is_msg && next_ctx.room.id == room_id && next_ctx.sender.id == sender_id) {
                return false;
            }
            if let Some((ref echo_text, ref skipped)) = skip_echo
                && next_ctx.event == EventKind::SelfMessage
                && next_ctx.text() == echo_text.as_str()
                && skipped
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                return false;
            }
            predicate(next_ctx)
        });

        self.reply(prompt_text).await?;

        let permit_guard = self.app.park_concurrency_permit();
        let result = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown_rx) => Ok(None),
            res = tokio::time::timeout(timeout, rx) => match res {
                Ok(Ok(reply_ctx)) => Ok(Some(reply_ctx)),
                Ok(Err(_)) | Err(_) => Ok(None),
            },
        };
        permit_guard.resume(&mut shutdown_rx).await;
        result
    }

    /// Send `prompt` and parse the user's trimmed reply into `T` via [`FromStr`].
    ///
    /// Returns `Ok(None)` on timeout/shutdown, `Ok(Some(val))` on valid input, or
    /// `Err(Error::InvalidInput)` if the user's reply cannot be parsed as `T`.
    pub async fn ask_parsed<T>(
        &self,
        prompt: impl Into<String>,
        timeout: Duration,
    ) -> Result<Option<T>>
    where
        T: FromStr,
        T::Err: std::fmt::Display,
    {
        let Some(reply) = self.ask(prompt, timeout).await? else {
            return Ok(None);
        };
        let raw = reply.text().trim();
        let parsed = raw.parse::<T>().map_err(|e| {
            Error::InvalidInput(format!("입력값 '{raw}'을(를) 파싱할 수 없습니다: {e}"))
        })?;
        Ok(Some(parsed))
    }

    /// Send a yes/no confirmation `prompt` and interpret Korean/English replies.
    ///
    /// - Affirmative (`Some(true)`): `네`, `예`, `응`, `ㅇ`, `ㅇㅇ`, `y`, `yes`, `ok`, `확인`
    /// - Negative (`Some(false)`): `아니오`, `아니요`, `아니`, `ㄴ`, `ㄴㄴ`, `n`, `no`, `취소`
    /// - Timeout, shutdown, or unrecognized reply: `None`
    pub async fn confirm(
        &self,
        prompt: impl Into<String>,
        timeout: Duration,
    ) -> Result<Option<bool>> {
        let Some(reply) = self.ask(prompt, timeout).await? else {
            return Ok(None);
        };
        Ok(parse_confirm_reply(reply.text()))
    }

    /// Send a numbered menu (`1. ...`, `2. ...`) and wait for the sender to pick an index
    /// (by 1-based number or exact option text). Returns `Ok(Some(zero_based_index))`, or
    /// `Ok(None)` on timeout, shutdown, `"취소"`/`"cancel"`, or invalid selection.
    pub async fn ask_choice<S: AsRef<str>>(
        &self,
        prompt: impl AsRef<str>,
        options: &[S],
        timeout: Duration,
    ) -> Result<Option<usize>> {
        if options.is_empty() {
            return Ok(None);
        }
        let mut text = String::from(prompt.as_ref());
        text.push('\n');
        for (i, opt) in options.iter().enumerate() {
            text.push_str(&format!("{}. {}\n", i + 1, opt.as_ref()));
        }
        text.push_str("(번호를 입력하거나 '취소'를 입력하세요)");

        let Some(reply) = self.ask(text, timeout).await? else {
            return Ok(None);
        };
        let raw = reply.text().trim();
        let lower = raw.to_ascii_lowercase();
        if matches!(lower.as_str(), "취소" | "!취소" | "cancel" | "c") {
            return Ok(None);
        }
        if let Ok(num) = raw.parse::<usize>()
            && num >= 1
            && num <= options.len()
        {
            return Ok(Some(num - 1));
        }
        Ok(options.iter().position(|o| o.as_ref().trim() == raw))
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

        if n > 200 {
            return Err(Error::InvalidInput(
                "legacy SQL fallback supports at most n <= 200".into(),
            ));
        }
        let max_depth = n;
        const SQL: &str = r#"
            WITH RECURSIVE ChatHistory AS (
                SELECT *, 0 AS depth, ',' || CAST(id AS TEXT) || ',' AS visited
                FROM db1.chat_logs
                WHERE id = ? AND chat_id = ?
                UNION ALL
                SELECT c.*, h.depth + 1, h.visited || CAST(c.id AS TEXT) || ','
                FROM db1.chat_logs c
                JOIN ChatHistory h ON c.id = h.prev_id AND c.chat_id = h.chat_id
                WHERE h.depth < ?
                  AND h.prev_id IS NOT NULL
                  AND h.prev_id != 0
                  AND c.id IS NOT NULL
                  AND instr(h.visited, ',' || CAST(c.id AS TEXT) || ',') = 0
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

        if n > 200 {
            return Err(Error::InvalidInput(
                "legacy SQL fallback supports at most n <= 200".into(),
            ));
        }
        let max_depth = n;
        const SQL: &str = r#"
            WITH RECURSIVE ChatHistory AS (
                SELECT *, 0 AS depth, ',' || CAST(id AS TEXT) || ',' AS visited
                FROM db1.chat_logs
                WHERE id = ? AND chat_id = ?
                UNION ALL
                SELECT c.*, h.depth + 1, h.visited || CAST(c.id AS TEXT) || ','
                FROM db1.chat_logs c
                JOIN ChatHistory h ON c.prev_id = h.id AND c.chat_id = h.chat_id
                WHERE h.depth < ?
                  AND c.prev_id IS NOT NULL
                  AND c.prev_id != 0
                  AND h.id IS NOT NULL
                  AND c.id IS NOT NULL
                  AND instr(h.visited, ',' || CAST(c.id AS TEXT) || ',') = 0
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
            if k == "depth" || k == "visited" {
                continue;
            }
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

        // For the bot's own messages in OpenChat rooms, check db2.open_profile.
        if self.bot_id() == Some(user_id)
            && let Ok(rows) = self
                .api()
                .query(
                    "SELECT T2.nickname \
                     FROM db1.chat_rooms AS T1 \
                     JOIN db2.open_profile AS T2 ON T1.link_id = T2.link_id \
                     WHERE T1.id = ? LIMIT 1",
                    vec![json!(self.room.id)],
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

fn parse_confirm_reply(text: &str) -> Option<bool> {
    let normalized = text.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "네" | "예" | "응" | "ㅇ" | "ㅇㅇ" | "y" | "yes" | "ok" | "확인" => Some(true),
        "아니오" | "아니요" | "아니" | "ㄴ" | "ㄴㄴ" | "n" | "no" | "취소" => {
            Some(false)
        }
        _ => None,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bot::Bot;
    use crate::testing::{TestApp, TestMessage};

    #[test]
    fn test_split_text_chunks_and_confirm_tokens() {
        assert_eq!(
            split_chunks("line1\nline2\nline3", 6),
            vec!["line1", "line2", "line3"]
        );
        assert_eq!(split_chunks("aaa bbb ccc", 7), vec!["aaa bbb", "ccc"]);
        assert_eq!(
            split_chunks("가나다라마바사", 3),
            vec!["가나다", "라마바", "사"]
        );
        assert_eq!(split_chunks("   abcdef", 5), vec!["   ab", "cdef"]);
        assert_eq!(split_chunks("a\r\nb\r\nc", 2), vec!["a", "b", "c"]);
        assert!(split_chunks("", 10).is_empty());

        for yes in ["네", "예", "응", "ㅇ", "ㅇㅇ", "y", "YES", "Ok", "확인"] {
            assert_eq!(parse_confirm_reply(yes), Some(true), "token={yes}");
        }
        for no in ["아니오", "아니요", "아니", "ㄴ", "ㄴㄴ", "n", "NO", "취소"] {
            assert_eq!(parse_confirm_reply(no), Some(false), "token={no}");
        }
        assert_eq!(parse_confirm_reply("글쎄"), None);
    }

    #[test]
    fn test_cycle_safe_recursive_cte_terminates_in_sqlite() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "ATTACH DATABASE ':memory:' AS db1;
             CREATE TABLE db1.chat_logs (id INTEGER, chat_id INTEGER, prev_id INTEGER, message TEXT);
             INSERT INTO db1.chat_logs VALUES (10, 2001, 20, 'a');
             INSERT INTO db1.chat_logs VALUES (20, 2001, 10, 'b');",
        )
        .unwrap();

        let prev_sql = r#"
            WITH RECURSIVE ChatHistory AS (
                SELECT *, 0 AS depth, ',' || CAST(id AS TEXT) || ',' AS visited
                FROM db1.chat_logs
                WHERE id = ? AND chat_id = ?
                UNION ALL
                SELECT c.*, h.depth + 1, h.visited || CAST(c.id AS TEXT) || ','
                FROM db1.chat_logs c
                JOIN ChatHistory h ON c.id = h.prev_id AND c.chat_id = h.chat_id
                WHERE h.depth < ?
                  AND h.prev_id IS NOT NULL
                  AND h.prev_id != 0
                  AND c.id IS NOT NULL
                  AND instr(h.visited, ',' || CAST(c.id AS TEXT) || ',') = 0
            )
            SELECT id FROM ChatHistory WHERE depth = ? LIMIT 1;
        "#;
        // Depth 1 finds 20; depth 5 terminates cleanly without looping on 10 -> 20 -> 10!
        let d1: Option<i64> = conn
            .query_row(prev_sql, rusqlite::params![10, 2001, 5, 1], |r| r.get(0))
            .ok();
        let d5: Option<i64> = conn
            .query_row(prev_sql, rusqlite::params![10, 2001, 5, 5], |r| r.get(0))
            .ok();
        assert_eq!(d1, Some(20));
        assert_eq!(d5, None);
    }

    #[tokio::test]
    async fn test_ask_self_echo_skip_ask_parsed_confirm_kv_and_chunks() -> Result<()> {
        let bot = Bot::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .prefix("!")
            .allow_self_commands(true)
            .on_command("selfask", |ctx| async move {
                let ans = ctx.ask("질문입니다", Duration::from_secs(2)).await?;
                if let Some(a) = ans {
                    ctx.reply(format!("ans={}", a.text())).await?;
                }
                Ok(())
            })
            .on_command("num", |ctx| async move {
                let v: Option<u32> = ctx.ask_parsed("숫자?", Duration::from_secs(2)).await?;
                ctx.reply(format!("num={v:?}")).await?;
                Ok(())
            })
            .on_command("del", |ctx| async move {
                let ok = ctx.confirm("삭제할까요?", Duration::from_secs(2)).await?;
                ctx.reply(format!("confirm={ok:?}")).await?;
                Ok(())
            })
            .on_command("filter", |ctx| async move {
                let ans = ctx
                    .ask_with_filter("코드 입력", Duration::from_secs(2), |m| {
                        m.text().starts_with("CODE:")
                    })
                    .await?;
                ctx.reply(format!("filtered={:?}", ans.map(|a| a.text().to_owned())))
                    .await?;
                Ok(())
            })
            .on_command("helpers", |ctx| async move {
                ctx.room_kv().put_async("title", &"Dev").await?;
                ctx.user_kv().put_async("score", &99u32).await?;
                let admin = ctx.is_admin_async().await?;
                let banned = ctx.is_banned_async().await?;
                let title = ctx.room_kv().get_async::<String>("title").await?;
                let score = ctx.user_kv().get_async::<u32>("score").await?;
                ctx.reply_chunks(format!("{admin}|{banned}|{title:?}|{score:?}\nsecond"), 32)
                    .await?;
                Ok(())
            });

        let app = TestApp::new(bot).await?;
        app.add_admin(1001)?;

        // 1. Self-echo skip when bot account (999_999) triggers `ctx.ask` with allow_self_commands(true)
        let h = app.spawn(
            TestMessage::new("!selfask")
                .from(999_999, "Bot")
                .origin("WRITE"),
        );
        let p = app.wait_for_replies(1, Duration::from_secs(1)).await;
        assert_eq!(p.texts(), vec!["질문입니다"]);
        // Simulated Iris echo of the bot's own prompt must be skipped!
        app.bot()
            .handle_raw_event(
                TestMessage::new("질문입니다")
                    .from(999_999, "Bot")
                    .origin("WRITE")
                    .into_raw_event(101),
            )
            .await?;
        // Real user answer arrives next
        app.bot()
            .handle_raw_event(
                TestMessage::new("진짜답변")
                    .from(999_999, "Bot")
                    .origin("WRITE")
                    .into_raw_event(102),
            )
            .await?;
        h.await.unwrap()?;
        let texts: Vec<String> = app
            .server()
            .drain_replies()
            .into_iter()
            .filter_map(|r| r.as_text().map(ToOwned::to_owned))
            .collect();
        assert_eq!(texts, vec!["질문입니다", "ans=진짜답변"]);

        // 2. ask_parsed::<u32>
        let h2 = app.spawn(TestMessage::new("!num").from(1001, "Alice"));
        app.wait_for_replies(1, Duration::from_secs(1)).await;
        app.bot()
            .handle_raw_event(
                TestMessage::new(" 42 ")
                    .from(1001, "Alice")
                    .into_raw_event(103),
            )
            .await?;
        h2.await.unwrap()?;
        let texts2: Vec<String> = app
            .server()
            .drain_replies()
            .into_iter()
            .filter_map(|r| r.as_text().map(ToOwned::to_owned))
            .collect();
        assert_eq!(texts2, vec!["숫자?", "num=Some(42)"]);

        // 3. confirm (Korean affirmative)
        let h3 = app.spawn(TestMessage::new("!del").from(1001, "Alice"));
        app.wait_for_replies(1, Duration::from_secs(1)).await;
        app.bot()
            .handle_raw_event(
                TestMessage::new("ㅇㅇ")
                    .from(1001, "Alice")
                    .into_raw_event(104),
            )
            .await?;
        h3.await.unwrap()?;
        let texts3: Vec<String> = app
            .server()
            .drain_replies()
            .into_iter()
            .filter_map(|r| r.as_text().map(ToOwned::to_owned))
            .collect();
        assert_eq!(texts3, vec!["삭제할까요?", "confirm=Some(true)"]);

        // 4. ask_with_filter skips non-matching messages and matches CODE:*
        let h4 = app.spawn(TestMessage::new("!filter").from(1001, "Alice"));
        app.wait_for_replies(1, Duration::from_secs(1)).await;
        app.bot()
            .handle_raw_event(
                TestMessage::new("random")
                    .from(1001, "Alice")
                    .into_raw_event(105),
            )
            .await?;
        app.bot()
            .handle_raw_event(
                TestMessage::new("CODE:777")
                    .from(1001, "Alice")
                    .into_raw_event(106),
            )
            .await?;
        h4.await.unwrap()?;
        let texts4: Vec<String> = app
            .server()
            .drain_replies()
            .into_iter()
            .filter_map(|r| r.as_text().map(ToOwned::to_owned))
            .collect();
        assert_eq!(texts4, vec!["코드 입력", "filtered=Some(\"CODE:777\")"]);

        // 5. room_kv / user_kv / is_admin_async / is_banned_async / reply_chunks
        let replies = app.send_message("!helpers").await?;
        assert_eq!(
            replies.texts(),
            vec!["true|false|Some(\"Dev\")|Some(99)", "second"]
        );

        Ok(())
    }
}
