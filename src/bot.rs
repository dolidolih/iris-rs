//! Main [`Bot`] (also aliased as [`Client`]) runtime.
//!
//! Combines modern Discord bot framework ergonomics (`serenity` / `poise` / `axum` style):
//! - Composable [`Router`]s, subcommand groups, prefix configuration, and auto-help
//! - Async [`Middleware`] layers and declarative [`Guard`] / [`crate::Check`] pre-checks
//! - Optional Serenity-style [`EventHandler`] trait alongside functional closures
//! - Interactive `ctx.wait_for_*` / `ctx.ask` collectors backed by an internal broadcast bus
//! - Concurrent WebSocket event loop with auto-reconnect, scheduled jobs, and graceful shutdown

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, broadcast, mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::api::IrisApi;
use crate::command::{
    ChatHandlerFn, Command, EventSubscription, MessageMatcher, RoutedCommand, Router,
    TriggerHandler, format_command_help, format_default_help, into_chat_handler,
};
use crate::endpoint::IrisEndpoint;
pub use crate::endpoint::read_dotenv_key;
use crate::error::{Error, Result};
use crate::guard::{BoxFuture, Guard, GuardOutcome};
#[cfg(feature = "kakaolink")]
use crate::kakaolink::IrisLink;
use crate::kv::KvStore;
use crate::middleware::{Middleware, Next};
use crate::models::{
    AppContext, ChatContext, CommandInfo, ConcurrencyPermitSlot, ErrorContext, EventKind,
    ExclusiveWaiters, RawIrisEvent, StateMap,
};

/// Structured AI-introspectable manifest of a [`Bot`]'s commands, guards, triggers, events, and jobs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotManifest {
    pub endpoint: String,
    pub prefixes: Vec<String>,
    pub help_triggers: Vec<String>,
    pub global_guards: Vec<String>,
    pub global_middlewares: Vec<String>,
    pub commands: Vec<CommandManifest>,
    pub triggers: Vec<String>,
    pub events: Vec<String>,
    pub scheduled_jobs: Vec<String>,
}

/// Structured manifest entry for a registered root command or command group.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandManifest {
    pub name: String,
    pub aliases: Vec<String>,
    pub effective_triggers: Vec<String>,
    pub description: Option<String>,
    pub usage: Option<String>,
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_description: Option<String>,
    pub guards: Vec<String>,
    pub case_insensitive: bool,
    pub allow_no_prefix: bool,
    pub hidden: bool,
    pub subcommands: Vec<SubcommandManifest>,
}

/// Structured manifest entry for a subcommand inside a command group.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubcommandManifest {
    pub name: String,
    pub aliases: Vec<String>,
    pub description: Option<String>,
    pub usage: Option<String>,
    pub guards: Vec<String>,
    pub hidden: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subcommands: Vec<SubcommandManifest>,
}

type ErrorHandlerFn = Arc<dyn Fn(ErrorContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;
type ReadyHandlerFn = Arc<dyn Fn(AppContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;
type ScheduledHandlerFn = Arc<dyn Fn(AppContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// Optional Serenity-style trait for struct-based event handling.
///
/// Implement only the callbacks you need and register via `Bot::event_handler(MyHandler)`.
pub trait EventHandler: Send + Sync + 'static {
    /// Fired once on the initial WebSocket connection after `/config` is fetched.
    fn on_ready(&self, _app: AppContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fired on subsequent WebSocket reconnections (not on the first connect).
    fn on_reconnect(&self, _app: AppContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fired for every incoming event.
    fn on_chat(&self, _ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fired for standard messages (`origin == "MSG"`).
    fn on_message(&self, _ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fired when a member joins (`origin == "NEWMEM"`).
    fn on_new_member(&self, _ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fired when a member leaves (`origin == "DELMEM"`).
    fn on_del_member(&self, _ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fired on message deletion markers (`origin == "SYNCDLMSG" | "SYNCMODMSG"`).
    fn on_deleted(&self, _ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fired on feed/system notices (`origin == "FEED"`).
    fn on_feed(&self, _ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fired on the bot's own outgoing messages saved in DB (`origin == "WRITE" | "POST"`).
    fn on_self_message(&self, _ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fired on unrecognized event origins (`EventKind::Unknown`).
    fn on_unknown(&self, _ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fired once during graceful shutdown after in-flight handlers finish draining.
    fn on_shutdown(&self, _app: AppContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Fired whenever any handler returns `Err(...)`.
    fn on_error(&self, _err: ErrorContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

#[derive(Clone)]
enum ScheduleKind {
    Interval {
        interval: Duration,
        run_immediately: bool,
    },
    DailyAt {
        hour: u8,
        minute: u8,
        utc_offset_minutes: i32,
    },
}

#[derive(Clone)]
struct ScheduledJob {
    name: String,
    schedule: ScheduleKind,
    handler: ScheduledHandlerFn,
}

/// Discord-style alias for [`Bot`].
pub type Client = Bot;

/// Core Iris KakaoTalk bot runtime and builder.
///
/// Supports both Discord-style prefix + subcommand routing and classic explicit command strings:
/// ```no_run
/// use iris_rs::prelude::*;
///
/// #[tokio::main]
/// async fn main() -> Result<()> {
///     Client::builder("127.0.0.1:3000")?
///         .prefix("!")
///         .middleware(Middleware::logger())
///         .on_command("ping", |ctx| async move {
///             ctx.reply("pong!").await?;
///             Ok(())
///         })
///         .with_help("help")
///         .run()
///         .await
/// }
/// ```
#[derive(Clone)]
pub struct Bot {
    endpoint: IrisEndpoint,
    api: IrisApi,
    kv_cell: Arc<OnceLock<KvStore>>,
    kv_path: Option<PathBuf>,
    state: StateMap,
    bot_id: Arc<AtomicI64>,
    event_bus: broadcast::Sender<ChatContext>,
    exclusive_waiters: ExclusiveWaiters,
    prefixes: Vec<String>,
    global_guards: Vec<Guard>,
    global_middlewares: Vec<Middleware>,
    commands: Vec<RoutedCommand>,
    triggers: Vec<TriggerHandler>,
    events: Vec<EventSubscription>,
    trait_handlers: Vec<Arc<dyn EventHandler>>,
    error_handlers: Vec<ErrorHandlerFn>,
    ready_handlers: Vec<ReadyHandlerFn>,
    reconnect_handlers: Vec<ReadyHandlerFn>,
    shutdown_handlers: Vec<ReadyHandlerFn>,
    unknown_command_handlers: Vec<ChatHandlerFn>,
    scheduled_jobs: Vec<ScheduledJob>,
    max_concurrency: usize,
    reconnect_delay: Duration,
    max_reconnect_delay: Duration,
    shutdown_timeout: Duration,
    ws_connect_timeout: Duration,
    ws_ping_interval: Duration,
    ws_pong_timeout: Duration,
    webhook_timeout: Duration,
    webhook_secret: Option<String>,
    webhook_async_dispatch: bool,
    auto_fetch_long_message: bool,
    allow_self_commands: bool,
    enable_extension_on_connect: bool,
    reply_on_invalid_input: bool,
    max_reply_chars: Option<usize>,
    #[cfg(feature = "kakaolink")]
    kakaolink: Option<IrisLink>,
    #[cfg(feature = "kakaolink")]
    kakaolink_from_kv: bool,
    #[cfg(feature = "kakaolink")]
    kakaolink_mock_base: Option<String>,
    help_triggers: Vec<String>,
    command_infos_cache: Arc<OnceLock<Arc<Vec<CommandInfo>>>>,
    webhook_config_synced: Arc<AtomicBool>,
}

impl Bot {
    /// Create a new `Bot` targeting `iris_url` (e.g. `"127.0.0.1:3000"`, `"http://host:3000"`).
    ///
    /// Lazily opens `"iris.db"` in the current working directory on first KV access or
    /// `run()`, so chaining `.in_memory_kv()` or `.kv_path(...)` never creates a stray `iris.db`.
    pub fn new(iris_url: &str) -> Result<Self> {
        let endpoint = IrisEndpoint::parse(iris_url)?;
        Ok(Self::new_lazy(endpoint))
    }

    fn new_lazy(endpoint: IrisEndpoint) -> Self {
        let api = IrisApi::new(endpoint.clone());
        let (event_bus, _) = broadcast::channel(256);
        Self {
            endpoint,
            api,
            kv_cell: Arc::new(OnceLock::new()),
            kv_path: None,
            state: StateMap::new(),
            bot_id: Arc::new(AtomicI64::new(0)),
            event_bus,
            exclusive_waiters: ExclusiveWaiters::default(),
            prefixes: Vec::new(),
            global_guards: Vec::new(),
            global_middlewares: Vec::new(),
            commands: Vec::new(),
            triggers: Vec::new(),
            events: Vec::new(),
            trait_handlers: Vec::new(),
            error_handlers: Vec::new(),
            ready_handlers: Vec::new(),
            reconnect_handlers: Vec::new(),
            shutdown_handlers: Vec::new(),
            unknown_command_handlers: Vec::new(),
            scheduled_jobs: Vec::new(),
            max_concurrency: 64,
            reconnect_delay: Duration::from_secs(3),
            max_reconnect_delay: Duration::from_secs(60),
            shutdown_timeout: Duration::from_secs(10),
            ws_connect_timeout: Duration::from_secs(15),
            ws_ping_interval: Duration::from_secs(30),
            ws_pong_timeout: Duration::from_secs(90),
            webhook_timeout: Duration::from_secs(10),
            webhook_secret: None,
            webhook_async_dispatch: false,
            auto_fetch_long_message: true,
            allow_self_commands: false,
            enable_extension_on_connect: false,
            reply_on_invalid_input: false,
            max_reply_chars: None,
            #[cfg(feature = "kakaolink")]
            kakaolink: None,
            #[cfg(feature = "kakaolink")]
            kakaolink_from_kv: false,
            #[cfg(feature = "kakaolink")]
            kakaolink_mock_base: None,
            help_triggers: Vec::new(),
            command_infos_cache: Arc::new(OnceLock::new()),
            webhook_config_synced: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Discord (`serenity` / `poise`) style alias for [`Bot::new`].
    pub fn builder(iris_url: &str) -> Result<Self> {
        Self::new(iris_url)
    }

    /// Create a `Bot` reading `IRIS_URL` (and optional `IRIS_DB`) from process environment
    /// variables or a `.env` file in the current directory (falling back to `"127.0.0.1:3000"`).
    ///
    /// Lazily opens the configured `IRIS_DB` path on first KV access or `run()`, so chaining
    /// `.in_memory_kv()` never creates a stray SQLite file on disk.
    pub fn from_env() -> Result<Self> {
        let url = std::env::var("IRIS_URL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| read_dotenv_key("IRIS_URL"))
            .unwrap_or_else(|| "127.0.0.1:3000".to_owned());
        let mut bot = Self::new(&url)?;
        let db = std::env::var("IRIS_DB")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| read_dotenv_key("IRIS_DB"));
        if let Some(db_path) = db {
            bot.kv_path = Some(PathBuf::from(db_path));
        }
        Ok(bot)
    }

    /// Create a `Bot` from a pre-parsed [`IrisEndpoint`] and explicit [`KvStore`].
    pub fn with_parts(endpoint: IrisEndpoint, kv: KvStore) -> Self {
        let mut bot = Self::new_lazy(endpoint);
        let cell = OnceLock::new();
        let _ = cell.set(kv);
        bot.kv_cell = Arc::new(cell);
        bot
    }

    /// Normalized Iris server endpoint.
    pub fn endpoint(&self) -> &IrisEndpoint {
        &self.endpoint
    }

    /// Normalized `host:port` string.
    pub fn iris_url(&self) -> &str {
        self.endpoint.authority()
    }

    /// Access the underlying [`IrisApi`] client.
    pub fn api(&self) -> &IrisApi {
        &self.api
    }

    /// Ensure the [`KvStore`] is opened (lazily opening `"iris.db"` or the configured path if needed).
    pub fn ensure_kv(&self) -> Result<&KvStore> {
        if let Some(kv) = self.kv_cell.get() {
            return Ok(kv);
        }
        let opened = match &self.kv_path {
            Some(path) => KvStore::open(path)?,
            None => KvStore::open_default()?,
        };
        let _ = self.kv_cell.set(opened);
        Ok(self.kv_cell.get().expect("kv_cell just initialized"))
    }

    /// Access the bot's [`KvStore`], lazily opening the default `"iris.db"` if not yet initialized.
    pub fn kv_store(&self) -> &KvStore {
        self.kv_cell.get_or_init(|| match &self.kv_path {
            Some(path) => KvStore::open(path).expect("failed to open configured KvStore"),
            None => KvStore::open_default().expect("failed to open default iris.db KvStore"),
        })
    }

    // ── Configuration Builders ─────────────────────────────────────────────────

    fn invalidate_command_infos(&mut self) {
        self.command_infos_cache = Arc::new(OnceLock::new());
    }

    /// Add a default command prefix (e.g. `.prefix("!")`).
    ///
    /// Commands registered without this prefix (like `Command::new("ping", ...)`)
    /// automatically match `"!ping"` (and will NOT match bare `"ping"`). Commands
    /// that already include the prefix (`Command::new("!ping", ...)`) also match
    /// `"!ping"` without doubling.
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefixes.push(prefix.into());
        self.invalidate_command_infos();
        self
    }

    /// Add multiple command prefixes (e.g. `.prefixes(["!", "/"])`).
    pub fn prefixes<I, S>(mut self, prefixes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.prefixes.extend(prefixes.into_iter().map(Into::into));
        self.invalidate_command_infos();
        self
    }

    /// Replace the bot's [`KvStore`].
    pub fn kv(mut self, kv: KvStore) -> Self {
        let cell = OnceLock::new();
        let _ = cell.set(kv);
        self.kv_cell = Arc::new(cell);
        self.kv_path = None;
        self
    }

    /// Open a SQLite [`KvStore`] at a custom file path.
    pub fn kv_path(mut self, path: impl AsRef<Path>) -> Result<Self> {
        let path_buf = path.as_ref().to_path_buf();
        let kv = KvStore::open(&path_buf)?;
        let cell = OnceLock::new();
        let _ = cell.set(kv);
        self.kv_cell = Arc::new(cell);
        self.kv_path = Some(path_buf);
        Ok(self)
    }

    /// Use an in-memory [`KvStore`] (no `iris.db` file created).
    pub fn in_memory_kv(self) -> Result<Self> {
        Ok(self.kv(KvStore::in_memory()?))
    }

    /// Override the Iris endpoint (used by `TestApp` or custom deployments).
    pub fn with_endpoint(mut self, endpoint: IrisEndpoint) -> Self {
        self.api = self.api.with_endpoint(endpoint.clone());
        self.endpoint = endpoint;
        #[cfg(feature = "kakaolink")]
        if let Some(ref link) = self.kakaolink {
            self.kakaolink = Some(link.retarget_api(self.api.clone()));
        }
        self
    }

    #[cfg(feature = "kakaolink")]
    pub(crate) fn with_kakaolink_mock_base(mut self, mock_base: impl Into<String>) -> Self {
        let base = mock_base.into();
        if let Some(ref link) = self.kakaolink {
            self.kakaolink = Some(link.with_mock_local_endpoints(&base));
        }
        self.kakaolink_mock_base = Some(base);
        self
    }

    /// Configure the HTTP request timeout for [`IrisApi`] calls (default: 30s).
    pub fn http_timeout(mut self, timeout: Duration) -> Self {
        self.api = self.api.with_timeout(timeout);
        self
    }

    /// Configure the TCP connect timeout for [`IrisApi`] calls (default: 10s).
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.api = self.api.with_connect_timeout(timeout);
        self
    }

    /// Supply a custom `reqwest::Client` (e.g. custom proxies, TLS roots, or pool limits).
    pub fn http_client(mut self, client: reqwest::Client) -> Self {
        self.api = IrisApi::with_client(self.endpoint.clone(), client)
            .with_timeout(self.api.timeout())
            .with_max_download_bytes(self.api.max_download_bytes())
            .with_max_get_retries(self.api.max_get_retries());
        #[cfg(feature = "kakaolink")]
        if let Some(ref link) = self.kakaolink {
            self.kakaolink = Some(link.retarget_api(self.api.clone()));
        }
        self
    }

    /// Configure the WebSocket handshake/connect timeout (default: 15s).
    pub fn ws_connect_timeout(mut self, timeout: Duration) -> Self {
        self.ws_connect_timeout = timeout.max(Duration::from_millis(50));
        self
    }

    /// Automatically split long outgoing text replies into chunks of at most `max_chars`
    /// characters (passing `0` disables automatic chunking).
    pub fn max_reply_chars(mut self, max_chars: usize) -> Self {
        self.max_reply_chars = if max_chars == 0 {
            None
        } else {
            Some(max_chars)
        };
        self
    }

    /// Attach a pre-configured [`IrisLink`] client accessible via `ctx.kakaolink()` and `ctx.reply_kakaolink(...)`.
    #[cfg(feature = "kakaolink")]
    pub fn with_kakaolink(mut self, link: IrisLink) -> Self {
        let mut link = link.retarget_api(self.api.clone());
        if let Some(ref mock_base) = self.kakaolink_mock_base {
            link = link.with_mock_local_endpoints(mock_base);
        }
        self.kakaolink = Some(link);
        self.kakaolink_from_kv = false;
        self
    }

    /// Configure KakaoLink directly with `app_key` and `origin`, sharing this bot's [`IrisApi`].
    #[cfg(feature = "kakaolink")]
    pub fn with_kakaolink_config(
        self,
        app_key: impl Into<String>,
        origin: impl Into<String>,
    ) -> Result<Self> {
        let link = IrisLink::with_api(self.api.clone(), app_key, origin)?;
        Ok(self.with_kakaolink(link))
    }

    /// Enable automatic KakaoLink loading from `kakaolink_config` in this bot's [`KvStore`] (`iris.db`).
    #[cfg(feature = "kakaolink")]
    pub fn with_kakaolink_from_kv(mut self) -> Self {
        self.kakaolink_from_kv = true;
        self
    }

    /// Configure the maximum allowed download size in bytes for `fetch_bytes` / `MediaInput::Url`
    /// (default: 50 MiB).
    pub fn max_download_bytes(mut self, max_bytes: usize) -> Self {
        self.api = self.api.with_max_download_bytes(max_bytes);
        self
    }

    /// Configure automatic retry count for transient idempotent GET errors (default: 2).
    pub fn max_get_retries(mut self, retries: u32) -> Self {
        self.api = self.api.with_max_get_retries(retries);
        self
    }

    /// Register shared typed state accessible in any handler via `ctx.state::<T>()?`.
    pub fn with_state<T: Send + Sync + 'static>(mut self, state: T) -> Self {
        self.state.insert(state);
        self
    }

    /// Maximum number of concurrent event handlers allowed in flight (default: 64).
    pub fn max_concurrency(mut self, max: usize) -> Self {
        self.max_concurrency = max.max(1);
        self
    }

    /// Base delay between WebSocket reconnect attempts (exponentially backed off up to `max_reconnect_delay`, default: 3s).
    pub fn reconnect_delay(mut self, delay: Duration) -> Self {
        self.reconnect_delay = delay.max(Duration::from_millis(50));
        self
    }

    /// Maximum backoff cap for WebSocket reconnect attempts (default: 60s).
    pub fn max_reconnect_delay(mut self, delay: Duration) -> Self {
        self.max_reconnect_delay = delay.max(Duration::from_millis(100));
        self
    }

    /// Maximum time to wait for in-flight handlers and background jobs to drain on shutdown (default: 10s).
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// Interval between client-initiated WebSocket `Ping` keepalive frames (default: 30s).
    pub fn ws_ping_interval(mut self, interval: Duration) -> Self {
        self.ws_ping_interval = interval.max(Duration::from_millis(10));
        self
    }

    /// Maximum time to wait for a WebSocket `Pong` (or server activity) after sending a `Ping`
    /// before treating the connection as half-open and reconnecting (default: 90s).
    pub fn ws_pong_timeout(mut self, timeout: Duration) -> Self {
        self.ws_pong_timeout = timeout.max(Duration::from_millis(20));
        self
    }

    /// Per-connection read/write timeout for the built-in HTTP/1.1 webhook server (default: 10s).
    pub fn webhook_timeout(mut self, timeout: Duration) -> Self {
        self.webhook_timeout = timeout.max(Duration::from_millis(50));
        self
    }

    /// Require a shared secret on incoming webhook `POST` requests via either
    /// `X-Iris-Secret: <secret>` or `Authorization: Bearer <secret>` (returning `401` on mismatch).
    pub fn webhook_secret(mut self, secret: impl Into<String>) -> Self {
        self.webhook_secret = Some(secret.into());
        self
    }

    /// Configure whether the built-in webhook server dispatches events asynchronously on a
    /// bounded queue (`true`: respond `200 OK` immediately after JSON parsing) or awaits handler
    /// completion before replying (`false`, default).
    pub fn webhook_async_dispatch(mut self, enabled: bool) -> Self {
        self.webhook_async_dispatch = enabled;
        self
    }

    /// Whether to automatically download full text from KakaoTalk CDN for messages >= 3900 chars (default: `true`).
    pub fn auto_fetch_long_message(mut self, enabled: bool) -> Self {
        self.auto_fetch_long_message = enabled;
        self
    }

    /// Whether commands can also trigger on `EventKind::SelfMessage` (`origin == "WRITE" | "POST"`, default: `false`).
    pub fn allow_self_commands(mut self, allow: bool) -> Self {
        self.allow_self_commands = allow;
        self
    }

    /// Automatically call `POST /config/extension {enable: true}` when connecting to Iris.
    pub fn enable_extension_on_connect(mut self, enable: bool) -> Self {
        self.enable_extension_on_connect = enable;
        self
    }

    /// Automatically reply with `msg` to the originating room whenever a command handler
    /// returns [`Error::InvalidInput`] (default: `false`).
    pub fn reply_on_invalid_input(mut self, enabled: bool) -> Self {
        self.reply_on_invalid_input = enabled;
        self
    }

    /// Attach a global [`Guard`] / [`crate::Check`] that runs before all events and commands.
    pub fn global_guard(mut self, guard: Guard) -> Self {
        self.global_guards.push(guard);
        self
    }

    /// Discord-style alias for [`Bot::global_guard`].
    pub fn check(self, check: Guard) -> Self {
        self.global_guard(check)
    }

    /// Attach a global [`Middleware`] wrapping every incoming event dispatch.
    pub fn middleware(mut self, middleware: Middleware) -> Self {
        self.global_middlewares.push(middleware);
        self
    }

    /// Axum-style alias for [`Bot::middleware`].
    pub fn layer(self, middleware: Middleware) -> Self {
        self.middleware(middleware)
    }

    /// Enable an auto-generated help command (e.g. `.with_help("help")` or `.with_help("!help")`).
    pub fn with_help(mut self, command: impl Into<String>) -> Self {
        self.help_triggers.push(command.into());
        self.invalidate_command_infos();
        self
    }

    /// Enable auto-generated help on multiple aliases (e.g. `["help", "도움말"]`).
    pub fn with_help_aliases<I, S>(mut self, commands: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.help_triggers
            .extend(commands.into_iter().map(Into::into));
        self.invalidate_command_infos();
        self
    }

    // ── Router, Command, Event & Trait Handler Registration ────────────────────

    /// Mount a composable [`Router`] (`axum::Router` / Discord Cog style).
    pub fn merge(mut self, router: Router) -> Self {
        let (cmds, triggers, events) = router.into_flattened();
        self.commands.extend(cmds);
        self.triggers.extend(triggers);
        self.events.extend(events);
        self.invalidate_command_infos();
        self
    }

    /// Alias for [`Bot::merge`].
    pub fn router(self, router: Router) -> Self {
        self.merge(router)
    }

    /// Register a Serenity-style [`EventHandler`] struct.
    pub fn event_handler<H: EventHandler>(mut self, handler: H) -> Self {
        self.trait_handlers.push(Arc::new(handler));
        self
    }

    /// Register a top-level [`Command`] (leaf or subcommand group).
    pub fn command(mut self, command: Command) -> Self {
        self.commands.push(RoutedCommand {
            group: None,
            group_description: None,
            guards: Vec::new(),
            middlewares: Vec::new(),
            command,
        });
        self.invalidate_command_infos();
        self
    }

    /// Shorthand to register a simple top-level command.
    pub fn on_command<F, Fut>(self, name: impl Into<String>, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.command(Command::new(name, handler))
    }

    /// Register a top-level prefix trigger.
    pub fn on_prefix<F, Fut>(mut self, prefix: impl Into<String>, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let matcher = MessageMatcher::Prefix(prefix.into());
        self.triggers.push(TriggerHandler {
            label: matcher.label(),
            matcher,
            guards: Vec::new(),
            middlewares: Vec::new(),
            handler: into_chat_handler(handler),
        });
        self
    }

    /// Register a top-level regex trigger (captured groups are available via `ctx.captures()` / `ctx.capture(idx)`).
    pub fn on_regex<F, Fut>(mut self, pattern: &str, handler: F) -> Result<Self>
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let matcher = MessageMatcher::Regex(regex::Regex::new(pattern)?);
        self.triggers.push(TriggerHandler {
            label: matcher.label(),
            matcher,
            guards: Vec::new(),
            middlewares: Vec::new(),
            handler: into_chat_handler(handler),
        });
        Ok(self)
    }

    /// Register a top-level regex trigger whose handler directly receives `(ChatContext, Vec<String>)`
    /// where `captures[0]` is the full match and `captures[1..]` are capture groups.
    pub fn on_regex_captures<F, Fut>(self, pattern: &str, handler: F) -> Result<Self>
    where
        F: Fn(ChatContext, Vec<String>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.on_regex(pattern, move |ctx| {
            let h = handler.clone();
            let caps = ctx.captures().to_vec();
            async move { h(ctx, caps).await }
        })
    }

    /// Register a fallback handler fired when a message starts with a configured prefix (e.g. `"!"`)
    /// but does not match any registered command or help trigger.
    pub fn on_unknown_command<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.unknown_command_handlers
            .push(into_chat_handler(handler));
        self
    }

    /// Register an event handler for a specific [`EventKind`].
    pub fn on_event<F, Fut>(mut self, kind: EventKind, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.events.push(EventSubscription {
            kind,
            label: kind.as_str().to_owned(),
            guards: Vec::new(),
            middlewares: Vec::new(),
            handler: into_chat_handler(handler),
        });
        self
    }

    /// Triggered on every incoming chat event (`chat`).
    pub fn on_chat<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.on_event(EventKind::Chat, handler)
    }

    /// Triggered on standard messages (`origin == "MSG"`).
    pub fn on_message<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.on_event(EventKind::Message, handler)
    }

    /// Triggered when a new member joins a room (`origin == "NEWMEM"`).
    pub fn on_new_member<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.on_event(EventKind::NewMember, handler)
    }

    /// Triggered when a member leaves a room (`origin == "DELMEM"`).
    pub fn on_del_member<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.on_event(EventKind::DelMember, handler)
    }

    /// Triggered on message deletion markers (`origin == "SYNCDLMSG" | "SYNCMODMSG"`).
    pub fn on_deleted<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.on_event(EventKind::Deleted, handler)
    }

    /// Triggered on bot's own saved messages (`origin == "WRITE" | "POST"`).
    pub fn on_self_message<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.on_event(EventKind::SelfMessage, handler)
    }

    /// Triggered on feed events (`origin == "FEED"`).
    pub fn on_feed<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.on_event(EventKind::Feed, handler)
    }

    /// Triggered on unrecognized event origins (`unknown`).
    pub fn on_unknown<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.on_event(EventKind::Unknown, handler)
    }

    /// Triggered whenever any handler returns `Err(...)`.
    pub fn on_error<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(ErrorContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.error_handlers
            .push(Arc::new(move |err| Box::pin(handler(err))));
        self
    }

    /// Triggered once on the initial WebSocket connection after `/config` is fetched.
    pub fn on_ready<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(AppContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.ready_handlers
            .push(Arc::new(move |app| Box::pin(handler(app))));
        self
    }

    /// Triggered on subsequent WebSocket reconnections (after the initial `on_ready`).
    pub fn on_reconnect<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(AppContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.reconnect_handlers
            .push(Arc::new(move |app| Box::pin(handler(app))));
        self
    }

    /// Triggered once during graceful shutdown after in-flight handlers finish draining.
    pub fn on_shutdown<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(AppContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.shutdown_handlers
            .push(Arc::new(move |app| Box::pin(handler(app))));
        self
    }

    /// Schedule a periodic background task (e.g. reminders, feed polling, health checks).
    pub fn every<F, Fut>(mut self, name: impl Into<String>, interval: Duration, handler: F) -> Self
    where
        F: Fn(AppContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.scheduled_jobs.push(ScheduledJob {
            name: name.into(),
            schedule: ScheduleKind::Interval {
                interval,
                run_immediately: false,
            },
            handler: Arc::new(move |app| Box::pin(handler(app))),
        });
        self
    }

    /// Same as [`Bot::every`], except the job also runs immediately upon bot startup.
    pub fn every_immediate<F, Fut>(
        mut self,
        name: impl Into<String>,
        interval: Duration,
        handler: F,
    ) -> Self
    where
        F: Fn(AppContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.scheduled_jobs.push(ScheduledJob {
            name: name.into(),
            schedule: ScheduleKind::Interval {
                interval,
                run_immediately: true,
            },
            handler: Arc::new(move |app| Box::pin(handler(app))),
        });
        self
    }

    /// Schedule a daily wall-clock job at `hour:minute` using a fixed UTC offset in minutes
    /// (e.g. `+540` for KST `UTC+9`, `0` for UTC).
    pub fn daily_at<F, Fut>(
        mut self,
        name: impl Into<String>,
        hour: u8,
        minute: u8,
        utc_offset_minutes: i32,
        handler: F,
    ) -> Self
    where
        F: Fn(AppContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.scheduled_jobs.push(ScheduledJob {
            name: name.into(),
            schedule: ScheduleKind::DailyAt {
                hour,
                minute,
                utc_offset_minutes,
            },
            handler: Arc::new(move |app| Box::pin(handler(app))),
        });
        self
    }

    /// Schedule a daily wall-clock job at `hour:minute` KST (`UTC+9`, Korea Standard Time).
    pub fn daily_at_kst<F, Fut>(
        self,
        name: impl Into<String>,
        hour: u8,
        minute: u8,
        handler: F,
    ) -> Self
    where
        F: Fn(AppContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.daily_at(name, hour, minute, 9 * 60, handler)
    }

    /// Schedule a daily wall-clock job at `hour:minute` UTC.
    pub fn daily_at_utc<F, Fut>(
        self,
        name: impl Into<String>,
        hour: u8,
        minute: u8,
        handler: F,
    ) -> Self
    where
        F: Fn(AppContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.daily_at(name, hour, minute, 0, handler)
    }

    // ── Runtime & Dispatch ─────────────────────────────────────────────────────

    /// Build a snapshot of [`CommandInfo`] for help generation and introspection.
    pub fn command_infos(&self) -> Vec<CommandInfo> {
        let default_prefix = self
            .prefixes
            .iter()
            .find(|p| !p.is_empty())
            .map(String::as_str);
        let mut list: Vec<CommandInfo> = self
            .commands
            .iter()
            .map(|c| {
                c.command.to_info(
                    c.group.as_deref(),
                    c.group_description.as_deref(),
                    &self.prefixes,
                )
            })
            .collect();
        if let Some((first, rest)) = self.help_triggers.split_first() {
            let fmt_name = |raw: &str| {
                let already_prefixed = self
                    .prefixes
                    .iter()
                    .any(|p| !p.is_empty() && raw.starts_with(p.as_str()));
                if already_prefixed {
                    raw.to_owned()
                } else if let Some(p) = default_prefix {
                    format!("{p}{raw}")
                } else {
                    raw.to_owned()
                }
            };
            list.push(CommandInfo {
                name: fmt_name(first),
                aliases: rest.iter().map(|s| fmt_name(s)).collect(),
                description: Some("사용 가능한 명령어 목록 또는 상세 도움말을 표시합니다".into()),
                usage: Some(format!("{} [명령어]", fmt_name(first))),
                group: None,
                group_description: None,
                subcommands: Vec::new(),
                hidden: false,
            });
        }
        list
    }

    fn cached_command_infos(&self) -> Arc<Vec<CommandInfo>> {
        self.command_infos_cache
            .get_or_init(|| Arc::new(self.command_infos()))
            .clone()
    }

    pub(crate) fn without_lifecycle_hooks(mut self) -> Self {
        self.ready_handlers.clear();
        self.shutdown_handlers.clear();
        self.scheduled_jobs.clear();
        self
    }

    /// Validate bot configuration before startup, returning an error if duplicate or conflicting
    /// command/alias/help triggers (including mixed case-sensitive and `case_insensitive`
    /// collisions), whitespace in names/prefixes, empty command groups, duplicate nested
    /// subcommands, or invalid scheduled job intervals are detected.
    pub fn validate(&self) -> Result<()> {
        let mut conflicts = Vec::new();
        // Keyed by ASCII-lowercased trigger -> Vec<(reg_idx, raw_trigger, owner_label, case_insensitive)>
        let mut seen_triggers: HashMap<String, Vec<(usize, String, String, bool)>> = HashMap::new();

        for prefix in &self.prefixes {
            if prefix.is_empty() || prefix.chars().any(char::is_whitespace) {
                conflicts.push(format!(
                    "command prefix '{prefix}' must not be empty or contain whitespace"
                ));
            }
        }

        for (reg_idx, reg) in self.commands.iter().enumerate() {
            let label = match &reg.group {
                Some(g) => format!("{g}::{}", reg.command.name),
                None => reg.command.name.clone(),
            };

            if reg.command.name.is_empty() || reg.command.name.chars().any(char::is_whitespace) {
                conflicts.push(format!(
                    "command name '{}' must not be empty or contain whitespace",
                    reg.command.name
                ));
            }
            for alias in &reg.command.aliases {
                if alias.is_empty() || alias.chars().any(char::is_whitespace) {
                    conflicts.push(format!(
                        "command alias '{alias}' on '{label}' must not be empty or contain whitespace"
                    ));
                }
            }
            if reg.command.handler.is_none() && reg.command.subcommands.is_empty() {
                conflicts.push(format!(
                    "command group '{label}' has no subcommands and no fallback handler"
                ));
            }

            let mut local_seen = HashSet::new();
            for trig in reg.command.effective_triggers(&self.prefixes) {
                let local_key = if reg.command.case_insensitive {
                    trig.to_ascii_lowercase()
                } else {
                    trig.clone()
                };
                if !local_seen.insert(local_key) {
                    continue;
                }
                let bucket_key = trig.to_ascii_lowercase();
                let bucket = seen_triggers.entry(bucket_key).or_default();
                if let Some((_, _, prev_label, _)) =
                    bucket.iter().find(|(prev_idx, prev_raw, _, prev_ci)| {
                        *prev_idx != reg_idx
                            && (*prev_raw == trig || *prev_ci || reg.command.case_insensitive)
                    })
                {
                    conflicts.push(format!(
                        "duplicate command trigger '{trig}' (registered by both '{prev_label}' and '{label}')"
                    ));
                } else {
                    bucket.push((reg_idx, trig, label.clone(), reg.command.case_insensitive));
                }
            }

            if !reg.command.subcommands.is_empty() {
                validate_subcommands(&label, &reg.command.subcommands, &mut conflicts);
            }
        }

        // Check help trigger validity, duplicates, & collisions against registered commands.
        let has_prefixes = self.prefixes.iter().any(|p| !p.is_empty());
        let mut seen_help = HashSet::new();
        for help in &self.help_triggers {
            if help.is_empty() || help.chars().any(char::is_whitespace) {
                conflicts.push(format!(
                    "help trigger '{help}' must not be empty or contain whitespace"
                ));
                continue;
            }
            if !seen_help.insert(help.to_ascii_lowercase()) {
                conflicts.push(format!("duplicate help trigger '{help}'"));
                continue;
            }
            let help_has_prefix = self
                .prefixes
                .iter()
                .any(|p| !p.is_empty() && help.starts_with(p.as_str()));
            let mut help_tokens = Vec::new();
            if !has_prefixes || help_has_prefix {
                help_tokens.push(help.clone());
            }
            if !help_has_prefix {
                for prefix in &self.prefixes {
                    if !prefix.is_empty() {
                        help_tokens.push(format!("{prefix}{help}"));
                    }
                }
            }
            for tok in help_tokens {
                if let Some(bucket) = seen_triggers.get(&tok.to_ascii_lowercase())
                    && let Some((_, _, prev_label, _)) = bucket
                        .iter()
                        .find(|(_, prev_raw, _, prev_ci)| *prev_raw == tok || *prev_ci)
                {
                    conflicts.push(format!(
                        "help trigger '{tok}' collides with command '{prev_label}'"
                    ));
                }
            }
        }

        for ev in &self.events {
            if ev.kind == EventKind::Error {
                conflicts.push(format!(
                    "event listener '{}' registered EventKind::Error via on_event(); use Bot::on_error(...) instead",
                    ev.label
                ));
            }
        }

        let mut seen_jobs = HashSet::new();
        for job in &self.scheduled_jobs {
            if job.name.trim().is_empty() {
                conflicts.push("scheduled job name must not be empty".to_owned());
            } else if !seen_jobs.insert(job.name.clone()) {
                conflicts.push(format!("duplicate scheduled job name '{}'", job.name));
            }
            match job.schedule {
                ScheduleKind::Interval { interval, .. } if interval.is_zero() => {
                    conflicts.push(format!(
                        "scheduled job '{}' has Duration::ZERO interval",
                        job.name
                    ));
                }
                ScheduleKind::DailyAt {
                    hour,
                    minute,
                    utc_offset_minutes,
                } => {
                    if hour >= 24 || minute >= 60 {
                        conflicts.push(format!(
                            "scheduled job '{}' has invalid daily_at time {:02}:{:02}",
                            job.name, hour, minute
                        ));
                    }
                    if !(-12 * 60..=14 * 60).contains(&utc_offset_minutes) {
                        conflicts.push(format!(
                            "scheduled job '{}' has out-of-range utc_offset_minutes {}",
                            job.name, utc_offset_minutes
                        ));
                    }
                }
                _ => {}
            }
        }

        if conflicts.is_empty() {
            Ok(())
        } else {
            Err(Error::InvalidInput(format!(
                "bot validation failed:\n- {}",
                conflicts.join("\n- ")
            )))
        }
    }

    /// Export a structured, AI-introspectable [`BotManifest`] describing all registered
    /// commands, nested subcommands, guards, triggers, events, and scheduled jobs.
    pub fn manifest(&self) -> BotManifest {
        let commands = self
            .commands
            .iter()
            .map(|reg| {
                let mut guards: Vec<String> =
                    reg.guards.iter().map(|g| g.name().to_owned()).collect();
                guards.extend(reg.command.guards.iter().map(|g| g.name().to_owned()));
                let subcommands = reg
                    .command
                    .subcommands
                    .iter()
                    .map(build_subcommand_manifest)
                    .collect();
                CommandManifest {
                    name: reg.command.name.clone(),
                    aliases: reg.command.aliases.clone(),
                    effective_triggers: reg.command.effective_triggers(&self.prefixes),
                    description: reg.command.description.clone(),
                    usage: reg.command.usage.clone(),
                    group: reg.group.clone(),
                    group_description: reg.group_description.clone(),
                    guards,
                    case_insensitive: reg.command.case_insensitive,
                    allow_no_prefix: reg.command.allow_no_prefix,
                    hidden: reg.command.hidden,
                    subcommands,
                }
            })
            .collect();

        BotManifest {
            endpoint: self.endpoint.http_base().to_owned(),
            prefixes: self.prefixes.clone(),
            help_triggers: self.help_triggers.clone(),
            global_guards: self
                .global_guards
                .iter()
                .map(|g| g.name().to_owned())
                .collect(),
            global_middlewares: self
                .global_middlewares
                .iter()
                .map(|m| m.name().to_owned())
                .collect(),
            commands,
            triggers: self.triggers.iter().map(|t| t.label.clone()).collect(),
            events: self
                .events
                .iter()
                .map(|e| format!("{}:{}", e.kind.as_str(), e.label))
                .collect(),
            scheduled_jobs: self.scheduled_jobs.iter().map(|j| j.name.clone()).collect(),
        }
    }

    /// Export [`Bot::manifest`] as a [`serde_json::Value`].
    pub fn manifest_json(&self) -> Value {
        serde_json::to_value(self.manifest()).unwrap_or(Value::Null)
    }

    /// Build an [`AppContext`] snapshot with the currently known `bot_id`.
    pub fn app_context(&self) -> AppContext {
        let kv = self.kv_store().clone();
        self.app_context_with_runtime(kv, None, None)
    }

    fn app_context_with_runtime(
        &self,
        kv: KvStore,
        permit_slot: Option<ConcurrencyPermitSlot>,
        shutdown_rx: Option<watch::Receiver<bool>>,
    ) -> AppContext {
        let raw_id = self.bot_id.load(Ordering::Relaxed);
        let bot_id = if raw_id > 0 { Some(raw_id) } else { None };
        let shutdown_rx = shutdown_rx.unwrap_or_else(|| watch::channel(false).1);
        #[cfg(feature = "kakaolink")]
        let kakaolink = self.resolve_kakaolink(&kv);
        AppContext::new(
            self.api.clone(),
            kv,
            self.state.clone(),
            bot_id,
            self.cached_command_infos(),
            self.event_bus.clone(),
            self.exclusive_waiters.clone(),
            self.auto_fetch_long_message,
            self.allow_self_commands,
            self.max_reply_chars,
            #[cfg(feature = "kakaolink")]
            kakaolink,
            permit_slot,
            shutdown_rx,
        )
    }

    #[cfg(feature = "kakaolink")]
    fn resolve_kakaolink(&self, kv: &KvStore) -> Option<IrisLink> {
        if let Some(ref link) = self.kakaolink {
            return Some(link.clone());
        }
        if !self.kakaolink_from_kv {
            return None;
        }
        let cfg = kv.kakaolink_config().ok().flatten()?;
        let mut link = IrisLink::with_api(self.api.clone(), cfg.app_key, cfg.origin).ok()?;
        if let Some(ref mock_base) = self.kakaolink_mock_base {
            link = link.with_mock_local_endpoints(mock_base);
        }
        Some(link)
    }

    /// Explicitly set the bot user ID (used by `TestApp` or webhook runners).
    pub fn set_bot_id(&self, bot_id: i64) {
        self.bot_id.store(bot_id, Ordering::Relaxed);
    }

    /// Deterministically invoke all registered `on_ready` closures and `EventHandler::on_ready`
    /// hooks (useful for offline unit testing via `TestApp`).
    pub async fn trigger_ready(&self) -> Result<()> {
        let kv = self.ensure_kv()?.clone();
        self.fire_ready_hooks(kv, None).await;
        Ok(())
    }

    /// Deterministically execute the scheduled job(s) registered under `name` once
    /// (returns `Ok(true)` if a matching job was found and executed, `Ok(false)` otherwise).
    pub async fn run_scheduled_job(&self, name: &str) -> Result<bool> {
        let kv = self.ensure_kv()?.clone();
        let mut ran = false;
        for job in &self.scheduled_jobs {
            if job.name != name {
                continue;
            }
            ran = true;
            let app = self.app_context_with_runtime(kv.clone(), None, None);
            if let Err(err) = (job.handler)(app).await {
                self.emit_error("scheduler", &job.name, err, None).await;
            }
        }
        Ok(ran)
    }

    async fn fire_ready_hooks(&self, kv: KvStore, shutdown_rx: Option<watch::Receiver<bool>>) {
        for ready in &self.ready_handlers {
            let app = self.app_context_with_runtime(kv.clone(), None, shutdown_rx.clone());
            if let Err(err) = ready(app).await {
                self.emit_error("ready", "on_ready", err, None).await;
            }
        }
        for handler in &self.trait_handlers {
            let app = self.app_context_with_runtime(kv.clone(), None, shutdown_rx.clone());
            if let Err(err) = handler.on_ready(app).await {
                self.emit_error("ready", "EventHandler::on_ready", err, None)
                    .await;
            }
        }
    }

    async fn fire_reconnect_hooks(&self, kv: KvStore, shutdown_rx: Option<watch::Receiver<bool>>) {
        for recon in &self.reconnect_handlers {
            let app = self.app_context_with_runtime(kv.clone(), None, shutdown_rx.clone());
            if let Err(err) = recon(app).await {
                self.emit_error("reconnect", "on_reconnect", err, None)
                    .await;
            }
        }
        for handler in &self.trait_handlers {
            let app = self.app_context_with_runtime(kv.clone(), None, shutdown_rx.clone());
            if let Err(err) = handler.on_reconnect(app).await {
                self.emit_error("reconnect", "EventHandler::on_reconnect", err, None)
                    .await;
            }
        }
    }

    async fn fire_shutdown_hooks(&self, kv: KvStore) {
        let (_tx, rx) = watch::channel(true);
        for on_shut in &self.shutdown_handlers {
            let app = self.app_context_with_runtime(kv.clone(), None, Some(rx.clone()));
            if let Err(err) = on_shut(app).await {
                self.emit_error("shutdown", "on_shutdown", err, None).await;
            }
        }
        for handler in &self.trait_handlers {
            let app = self.app_context_with_runtime(kv.clone(), None, Some(rx.clone()));
            if let Err(err) = handler.on_shutdown(app).await {
                self.emit_error("shutdown", "EventHandler::on_shutdown", err, None)
                    .await;
            }
        }
    }

    /// Deterministically invoke all registered `on_shutdown` hooks (useful for offline tests).
    pub async fn trigger_shutdown(&self) -> Result<()> {
        let kv = self.ensure_kv()?.clone();
        self.fire_shutdown_hooks(kv).await;
        Ok(())
    }

    fn has_immediate_scheduled_jobs(&self) -> bool {
        self.scheduled_jobs.iter().any(|j| {
            matches!(
                j.schedule,
                ScheduleKind::Interval {
                    run_immediately: true,
                    ..
                }
            )
        })
    }

    fn spawn_scheduled_jobs(
        &self,
        kv: KvStore,
        stop_tx: &watch::Sender<bool>,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        let mut bg_handles = Vec::with_capacity(self.scheduled_jobs.len());
        for job in &self.scheduled_jobs {
            let bot = self.clone();
            let job = job.clone();
            let kv = kv.clone();
            let mut job_stop = stop_tx.subscribe();
            bg_handles.push(tokio::spawn(async move {
                match job.schedule {
                    ScheduleKind::Interval {
                        interval,
                        run_immediately,
                    } => {
                        let interval = if interval.is_zero() {
                            tracing::warn!(
                                job = %job.name,
                                "scheduled job interval was Duration::ZERO; clamping to 1ms"
                            );
                            Duration::from_millis(1)
                        } else {
                            interval
                        };
                        let mut ticker = tokio::time::interval(interval);
                        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                        if !run_immediately {
                            ticker.tick().await;
                        }
                        loop {
                            if *job_stop.borrow() {
                                break;
                            }
                            tokio::select! {
                                biased;
                                res = job_stop.changed() => {
                                    if res.is_err() || *job_stop.borrow() {
                                        break;
                                    }
                                }
                                _ = ticker.tick() => {
                                    let app = bot.app_context_with_runtime(kv.clone(), None, Some(job_stop.clone()));
                                    if let Err(err) = (job.handler)(app).await {
                                        bot.emit_error("scheduler", &job.name, err, None).await;
                                    }
                                }
                            }
                        }
                    }
                    ScheduleKind::DailyAt {
                        hour,
                        minute,
                        utc_offset_minutes,
                    } => loop {
                        if *job_stop.borrow() {
                            break;
                        }
                        let delay = duration_until_next_daily_at(hour, minute, utc_offset_minutes);
                        tokio::select! {
                            biased;
                            res = job_stop.changed() => {
                                if res.is_err() || *job_stop.borrow() {
                                    break;
                                }
                            }
                            _ = tokio::time::sleep(delay) => {
                                if *job_stop.borrow() {
                                    break;
                                }
                                let app = bot.app_context_with_runtime(kv.clone(), None, Some(job_stop.clone()));
                                if let Err(err) = (job.handler)(app).await {
                                    bot.emit_error("scheduler", &job.name, err, None).await;
                                }
                                // Ensure we advance past the current scheduled second before recomputing.
                                tokio::select! {
                                    biased;
                                    _ = job_stop.changed() => break,
                                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                                }
                            }
                        }
                    },
                }
            }));
        }
        bg_handles
    }

    fn spawn_event_dispatcher(
        &self,
        mut event_rx: mpsc::Receiver<RawIrisEvent>,
        sem: Arc<Semaphore>,
        stop_rx: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let dispatcher_bot = self.clone();
        tokio::spawn(async move {
            let mut in_flight: JoinSet<()> = JoinSet::new();
            // Drain until all senders (`event_tx`) are dropped so events already acknowledged
            // (e.g. async webhook 200 OK or buffered WS frames) are NOT silently discarded on shutdown.
            while let Some(raw_event) = event_rx.recv().await {
                while in_flight.try_join_next().is_some() {}

                let Ok(permit) = sem.clone().acquire_owned().await else {
                    break;
                };

                let permit_slot = ConcurrencyPermitSlot::new(sem.clone(), permit);
                let bot = dispatcher_bot.clone();
                let task_stop_rx = stop_rx.clone();
                in_flight.spawn(async move {
                    let _finish_guard = permit_slot.finish_guard();
                    if let Err(err) = bot
                        .handle_raw_event_with_runtime(
                            raw_event,
                            Some(permit_slot),
                            Some(task_stop_rx),
                        )
                        .await
                    {
                        tracing::error!(%err, "failed to process Iris event");
                    }
                });
            }
            // Drain already-spawned in-flight tasks; if this dispatcher task is aborted on
            // shutdown_timeout expiry, dropping `in_flight` automatically aborts remaining tasks.
            while in_flight.join_next().await.is_some() {}
        })
    }

    /// Connect to Iris `/ws` and process events until Ctrl-C (`SIGINT`) or `SIGTERM`.
    pub async fn run(&self) -> Result<()> {
        self.run_until(shutdown_signal()).await
    }

    /// Connect to Iris `/ws` and process events until `shutdown` resolves.
    pub async fn run_until(&self, shutdown: impl Future<Output = ()> + Send) -> Result<()> {
        const WS_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
        const WS_STABLE_CONN_DURATION: Duration = Duration::from_secs(5);

        // Initialize KV eagerly on startup so DB path/permission issues surface cleanly as Err.
        let kv = self.ensure_kv()?.clone();
        if let Err(err) = self.validate() {
            tracing::warn!(%err, "bot configuration warning");
        }

        let sem = Arc::new(Semaphore::new(self.max_concurrency));
        let (stop_tx, mut stop_rx) = watch::channel(false);

        // Bounded queue + dispatcher task provides real backpressure while keeping WebSocket
        // Ping/Pong responsive and releasing handler permits during interactive prompts.
        let queue_cap = (self.max_concurrency.saturating_mul(4)).max(16);
        let (event_tx, event_rx) = mpsc::channel::<RawIrisEvent>(queue_cap);
        let mut dispatcher_handle = self.spawn_event_dispatcher(event_rx, sem, stop_tx.subscribe());

        let mut bg_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();
        let mut jobs_started = false;

        tokio::pin!(shutdown);
        let mut has_connected_once = false;
        let mut reconnect_attempt: u32 = 0;

        loop {
            if *stop_rx.borrow() {
                break;
            }

            let ws_url = self.endpoint.ws_url().to_string();
            tracing::info!(%ws_url, "connecting to Iris WebSocket");

            let connect_res = tokio::select! {
                _ = &mut shutdown => {
                    let _ = stop_tx.send(true);
                    break;
                }
                res = tokio::time::timeout(
                    self.ws_connect_timeout,
                    tokio_tungstenite::connect_async(&ws_url),
                ) => match res {
                    Ok(inner) => inner,
                    Err(_) => {
                        tracing::error!(
                            %ws_url,
                            secs = self.ws_connect_timeout.as_secs_f32(),
                            "timed out connecting to Iris WebSocket"
                        );
                        let delay = compute_backoff_delay(
                            self.reconnect_delay,
                            self.max_reconnect_delay,
                            reconnect_attempt,
                        );
                        reconnect_attempt = reconnect_attempt.saturating_add(1);
                        tokio::select! {
                            _ = &mut shutdown => {
                                let _ = stop_tx.send(true);
                                break;
                            }
                            _ = stop_rx.changed() => break,
                            _ = tokio::time::sleep(delay) => continue,
                        }
                    }
                },
            };

            match connect_res {
                Ok((ws_stream, _)) => {
                    let connected_at = tokio::time::Instant::now();
                    let mut received_valid_frame = false;
                    tracing::info!(%ws_url, "connected to Iris WebSocket");

                    let cfg_res = tokio::select! {
                        _ = &mut shutdown => {
                            let _ = stop_tx.send(true);
                            break;
                        }
                        res = self.api.get_config() => res,
                    };
                    match cfg_res {
                        Ok(cfg) => {
                            if cfg.bot_id > 0 {
                                self.bot_id.store(cfg.bot_id, Ordering::Relaxed);
                            }
                            tracing::info!(
                                bot_id = cfg.bot_id,
                                bot_name = %cfg.bot_name,
                                "fetched Iris config"
                            );
                        }
                        Err(err) => {
                            tracing::warn!(%err, "failed to fetch /config on connect");
                        }
                    }

                    if self.enable_extension_on_connect {
                        let ext_res = tokio::select! {
                            _ = &mut shutdown => {
                                let _ = stop_tx.send(true);
                                break;
                            }
                            res = self.api.set_extension_enabled(true) => res,
                        };
                        if let Err(err) = ext_res {
                            tracing::warn!(%err, "failed to enable Iris extension metadata");
                        }
                    }

                    // Start scheduled jobs AFTER initial `/config` fetch so `bot_id` is populated
                    // on `every_immediate` tasks.
                    if !jobs_started {
                        bg_handles = self.spawn_scheduled_jobs(kv.clone(), &stop_tx);
                        jobs_started = true;
                        if self.has_immediate_scheduled_jobs() {
                            tokio::task::yield_now().await;
                        }
                    }

                    if !has_connected_once {
                        has_connected_once = true;
                        tokio::select! {
                            _ = &mut shutdown => {
                                let _ = stop_tx.send(true);
                                break;
                            }
                            _ = self.fire_ready_hooks(kv.clone(), Some(stop_tx.subscribe())) => {}
                        }
                    } else {
                        tokio::select! {
                            _ = &mut shutdown => {
                                let _ = stop_tx.send(true);
                                break;
                            }
                            _ = self.fire_reconnect_hooks(kv.clone(), Some(stop_tx.subscribe())) => {}
                        }
                    }

                    let (mut write, mut read) = ws_stream.split();
                    let mut pending_events: VecDeque<RawIrisEvent> = VecDeque::new();
                    let mut ping_ticker = tokio::time::interval(self.ws_ping_interval);
                    ping_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    ping_ticker.tick().await; // consume initial t=0 tick
                    let mut awaiting_pong_since: Option<tokio::time::Instant> = None;

                    loop {
                        let backpressured = pending_events.len() >= queue_cap;
                        // Suspend client Pong timeout while reads are paused under backpressure
                        // so a busy handler queue never falsely kills a healthy WS connection.
                        let pong_deadline = if backpressured {
                            None
                        } else {
                            awaiting_pong_since.map(|since| since + self.ws_pong_timeout)
                        };

                        tokio::select! {
                            _ = &mut shutdown => {
                                let _ = stop_tx.send(true);
                                let _ = tokio::time::timeout(
                                    WS_WRITE_TIMEOUT,
                                    write.send(WsMessage::Close(None)),
                                ).await;
                                break;
                            }
                            permit_res = event_tx.reserve(), if !pending_events.is_empty() => {
                                match permit_res {
                                    Ok(permit) => {
                                        if let Some(ev) = pending_events.pop_front() {
                                            permit.send(ev);
                                        }
                                    }
                                    Err(_) => break,
                                }
                            }
                            next_msg = read.next(), if !backpressured => {
                                match next_msg {
                                    Some(Ok(WsMessage::Text(text))) => {
                                        awaiting_pong_since = None;
                                        match serde_json::from_str::<RawIrisEvent>(&text) {
                                            Ok(raw_event) => {
                                                received_valid_frame = true;
                                                pending_events.push_back(raw_event);
                                            }
                                            Err(err) => {
                                                tracing::warn!(
                                                    %err,
                                                    payload = %text.chars().take(200).collect::<String>(),
                                                    "ignoring unparseable WebSocket frame"
                                                );
                                            }
                                        }
                                    }
                                    Some(Ok(WsMessage::Ping(payload))) => {
                                        awaiting_pong_since = None;
                                        match tokio::time::timeout(
                                            WS_WRITE_TIMEOUT,
                                            write.send(WsMessage::Pong(payload)),
                                        ).await {
                                            Ok(Ok(())) => {}
                                            Ok(Err(err)) => {
                                                tracing::warn!(%err, "failed to send WebSocket Pong");
                                                break;
                                            }
                                            Err(_) => {
                                                tracing::warn!("timed out sending WebSocket Pong");
                                                break;
                                            }
                                        }
                                    }
                                    Some(Ok(WsMessage::Pong(_))) => {
                                        awaiting_pong_since = None;
                                    }
                                    Some(Ok(WsMessage::Close(frame))) => {
                                        tracing::warn!(?frame, "Iris WebSocket closed by server");
                                        break;
                                    }
                                    Some(Ok(WsMessage::Binary(_))) | Some(Ok(WsMessage::Frame(_))) => {
                                        awaiting_pong_since = None;
                                    }
                                    Some(Err(err)) => {
                                        tracing::error!(%err, "Iris WebSocket receive error");
                                        break;
                                    }
                                    None => {
                                        tracing::warn!("Iris WebSocket stream ended");
                                        break;
                                    }
                                }
                            }
                            _ = ping_ticker.tick(), if !backpressured => {
                                match tokio::time::timeout(
                                    WS_WRITE_TIMEOUT,
                                    write.send(WsMessage::Ping(Bytes::from_static(b"iris-keepalive"))),
                                ).await {
                                    Ok(Ok(())) => {
                                        awaiting_pong_since.get_or_insert_with(tokio::time::Instant::now);
                                    }
                                    Ok(Err(err)) => {
                                        tracing::warn!(%err, "failed to send client WebSocket Ping; reconnecting");
                                        break;
                                    }
                                    Err(_) => {
                                        tracing::warn!("timed out sending client WebSocket Ping; reconnecting");
                                        break;
                                    }
                                }
                            }
                            _ = async {
                                if let Some(dl) = pong_deadline {
                                    tokio::time::sleep_until(dl).await;
                                } else {
                                    std::future::pending::<()>().await;
                                }
                            } => {
                                tracing::warn!(
                                    secs = self.ws_pong_timeout.as_secs_f32(),
                                    "Iris WebSocket Pong timed out; reconnecting"
                                );
                                let _ = tokio::time::timeout(
                                    WS_WRITE_TIMEOUT,
                                    write.send(WsMessage::Close(None)),
                                ).await;
                                break;
                            }
                        }
                    }

                    // Flush any buffered events into `event_tx` so close/error bursts are not lost.
                    while let Some(ev) = pending_events.pop_front() {
                        if event_tx.try_send(ev).is_err() {
                            break;
                        }
                    }

                    // Only reset backoff once a connection proved healthy (>= 5s or valid frame),
                    // preventing connect-then-immediate-close spin loops.
                    if received_valid_frame || connected_at.elapsed() >= WS_STABLE_CONN_DURATION {
                        reconnect_attempt = 0;
                    }
                }
                Err(err) => {
                    tracing::error!(%err, %ws_url, "failed to connect to Iris WebSocket");
                }
            }

            if *stop_rx.borrow() {
                break;
            }

            let delay = compute_backoff_delay(
                self.reconnect_delay,
                self.max_reconnect_delay,
                reconnect_attempt,
            );
            reconnect_attempt = reconnect_attempt.saturating_add(1);
            tracing::info!(
                secs = delay.as_secs_f32(),
                attempt = reconnect_attempt,
                "reconnecting to Iris WebSocket"
            );
            tokio::select! {
                _ = &mut shutdown => {
                    let _ = stop_tx.send(true);
                    break;
                }
                _ = stop_rx.changed() => break,
                _ = tokio::time::sleep(delay) => {}
            }
        }

        // Graceful shutdown: notify waiters/dispatcher/jobs, stop accepting new events, and
        // drain in-flight tasks up to `shutdown_timeout` before aborting stragglers.
        let _ = stop_tx.send(true);
        drop(event_tx);

        let drain_timeout = self.shutdown_timeout;
        let drain_fut = async {
            let _ = (&mut dispatcher_handle).await;
            for handle in &mut bg_handles {
                let _ = handle.await;
            }
        };
        if tokio::time::timeout(drain_timeout, drain_fut)
            .await
            .is_err()
        {
            tracing::warn!(
                secs = drain_timeout.as_secs_f32(),
                "shutdown drain timed out; aborting remaining tasks"
            );
            dispatcher_handle.abort();
            for handle in &bg_handles {
                handle.abort();
            }
        }

        self.fire_shutdown_hooks(kv).await;

        tracing::info!("Iris bot shut down cleanly");
        Ok(())
    }

    // ── Webhook Adapter ────────────────────────────────────────────────────────

    /// Parse a raw Iris webhook HTTP JSON payload and dispatch it through the bot pipeline.
    ///
    /// Useful when embedding `iris-rs` inside an existing web server (`axum`, `actix-web`, etc.).
    pub async fn handle_webhook_json(&self, body: &[u8]) -> Result<()> {
        self.ensure_kv()?;
        let raw_event: RawIrisEvent = serde_json::from_slice(body)?;
        self.handle_raw_event(raw_event).await
    }

    /// Run a lightweight HTTP/1.1 webhook receiver (for Iris `POST /config/endpoint`) until Ctrl-C / SIGTERM.
    pub async fn serve_webhook(&self, bind_addr: &str) -> Result<()> {
        self.serve_webhook_until(bind_addr, shutdown_signal()).await
    }

    /// Run a lightweight HTTP/1.1 webhook receiver until `shutdown` resolves.
    pub async fn serve_webhook_until(
        &self,
        bind_addr: &str,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<()> {
        let listener = TcpListener::bind(bind_addr).await?;
        self.serve_webhook_listener(listener, shutdown).await
    }

    /// Run the built-in webhook HTTP/1.1 receiver on a pre-bound [`TcpListener`].
    pub async fn serve_webhook_listener(
        &self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<()> {
        let kv = self.ensure_kv()?.clone();
        if let Err(err) = self.validate() {
            tracing::warn!(%err, "bot configuration warning");
        }

        let (stop_tx, _stop_rx) = watch::channel(false);
        tokio::pin!(shutdown);

        let cfg_res = tokio::select! {
            _ = &mut shutdown => {
                let _ = stop_tx.send(true);
                return Ok(());
            }
            res = self.api.get_config() => res,
        };
        match cfg_res {
            Ok(cfg) => {
                if cfg.bot_id > 0 {
                    self.bot_id.store(cfg.bot_id, Ordering::Relaxed);
                }
                self.webhook_config_synced.store(true, Ordering::Release);
            }
            Err(err) => {
                tracing::warn!(%err, "failed to fetch /config on webhook startup");
            }
        }

        if self.enable_extension_on_connect {
            let ext_res = tokio::select! {
                _ = &mut shutdown => {
                    let _ = stop_tx.send(true);
                    return Ok(());
                }
                res = self.api.set_extension_enabled(true) => res,
            };
            if let Err(err) = ext_res {
                tracing::warn!(%err, "failed to enable Iris extension metadata");
            }
        }

        let mut bg_handles = self.spawn_scheduled_jobs(kv.clone(), &stop_tx);
        if self.has_immediate_scheduled_jobs() {
            tokio::task::yield_now().await;
        }

        let shutdown_during_ready = tokio::select! {
            _ = &mut shutdown => true,
            _ = self.fire_ready_hooks(kv.clone(), Some(stop_tx.subscribe())) => false,
        };
        if shutdown_during_ready {
            let _ = stop_tx.send(true);
            let drain_timeout = self.shutdown_timeout;
            if tokio::time::timeout(drain_timeout, async {
                for h in &mut bg_handles {
                    let _ = h.await;
                }
            })
            .await
            .is_err()
            {
                for h in &bg_handles {
                    h.abort();
                }
            }
            return Ok(());
        }

        let handler_sem = Arc::new(Semaphore::new(self.max_concurrency));
        let (mut async_tx, mut dispatcher_handle) = if self.webhook_async_dispatch {
            let queue_cap = (self.max_concurrency.saturating_mul(4)).max(16);
            let (tx, rx) = mpsc::channel::<RawIrisEvent>(queue_cap);
            let handle = self.spawn_event_dispatcher(rx, handler_sem.clone(), stop_tx.subscribe());
            (Some(tx), Some(handle))
        } else {
            (None, None)
        };
        let conn_sem = if self.webhook_async_dispatch {
            Arc::new(Semaphore::new(
                self.max_concurrency.saturating_mul(2).max(32),
            ))
        } else {
            handler_sem.clone()
        };

        let mut in_flight: JoinSet<()> = JoinSet::new();

        tracing::info!(
            addr = %listener.local_addr().map(|a| a.to_string()).unwrap_or_default(),
            async_dispatch = self.webhook_async_dispatch,
            "serving Iris webhook HTTP endpoint"
        );

        loop {
            while in_flight.try_join_next().is_some() {}

            let accept_res = tokio::select! {
                _ = &mut shutdown => break,
                res = listener.accept() => res,
            };

            match accept_res {
                Ok((stream, _)) => {
                    let permit = tokio::select! {
                        _ = &mut shutdown => break,
                        res = conn_sem.clone().acquire_owned() => match res {
                            Ok(p) => p,
                            Err(_) => break,
                        },
                    };
                    let bot = self.clone();
                    let conn_stop = stop_tx.subscribe();
                    let tx_opt = async_tx.clone();
                    if self.webhook_async_dispatch {
                        in_flight.spawn(async move {
                            let _permit = permit;
                            if let Err(err) =
                                handle_webhook_conn(stream, bot, None, tx_opt, conn_stop).await
                            {
                                tracing::debug!(%err, "webhook connection error");
                            }
                        });
                    } else {
                        let permit_slot = ConcurrencyPermitSlot::new(handler_sem.clone(), permit);
                        in_flight.spawn(async move {
                            let _finish_guard = permit_slot.finish_guard();
                            if let Err(err) =
                                handle_webhook_conn(stream, bot, Some(permit_slot), None, conn_stop)
                                    .await
                            {
                                tracing::debug!(%err, "webhook connection error");
                            }
                        });
                    }
                }
                Err(err) => {
                    tracing::error!(%err, "webhook accept error");
                    tokio::select! {
                        _ = &mut shutdown => break,
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                    }
                }
            }
        }

        let _ = stop_tx.send(true);
        drop(async_tx.take());

        let drain_timeout = self.shutdown_timeout;
        let drain_fut = async {
            while in_flight.join_next().await.is_some() {}
            if let Some(ref mut disp) = dispatcher_handle {
                let _ = disp.await;
            }
            for handle in &mut bg_handles {
                let _ = handle.await;
            }
        };
        if tokio::time::timeout(drain_timeout, drain_fut)
            .await
            .is_err()
        {
            tracing::warn!(
                secs = drain_timeout.as_secs_f32(),
                "webhook shutdown drain timed out; aborting remaining tasks"
            );
            in_flight.abort_all();
            if let Some(ref disp) = dispatcher_handle {
                disp.abort();
            }
            for handle in &bg_handles {
                handle.abort();
            }
        }
        self.fire_shutdown_hooks(kv).await;
        Ok(())
    }

    /// Process a single [`RawIrisEvent`] deterministically (awaiting all matching handlers).
    pub async fn handle_raw_event(&self, raw_event: RawIrisEvent) -> Result<()> {
        self.handle_raw_event_with_runtime(raw_event, None, None)
            .await
    }

    async fn handle_raw_event_with_runtime(
        &self,
        raw_event: RawIrisEvent,
        permit_slot: Option<ConcurrencyPermitSlot>,
        shutdown_rx: Option<watch::Receiver<bool>>,
    ) -> Result<()> {
        let kv = self.ensure_kv()?.clone();
        let app = self.app_context_with_runtime(kv, permit_slot, shutdown_rx);
        // Defer long-message CDN fetching until AFTER global guards pass in `dispatch_inner`.
        let ctx = ChatContext::from_raw_event(raw_event, app, false).await?;
        self.dispatch_context(ctx).await
    }

    /// Dispatch a constructed [`ChatContext`] through global middleware, global guards,
    /// interactive collectors, event listeners, commands, subcommands, and triggers.
    pub async fn dispatch_context(&self, ctx: ChatContext) -> Result<()> {
        if self.global_middlewares.is_empty() {
            let tracker = DispatchErrorState::default();
            self.dispatch_inner(ctx, &tracker).await?;
            return Ok(());
        }

        let bot = self.clone();
        let inner_tracker = Arc::new(DispatchErrorState::default());
        let inner_tracker_clone = inner_tracker.clone();
        let failed_mw = Arc::new(Mutex::new(None::<String>));
        let next = Next::new(self.global_middlewares.clone().into(), move |c| {
            let bot = bot.clone();
            let tracker = inner_tracker_clone.clone();
            async move {
                bot.dispatch_inner(c, &tracker).await?;
                if let Some(first_err) = tracker.take_first() {
                    return Err(first_err);
                }
                Ok(())
            }
        })
        .with_error_tracker(failed_mw.clone());

        if let Err(err) = next.run(ctx.clone()).await {
            // Only emit a middleware error if the error originated inside middleware itself
            // (not an inner handler error already reported to `on_error`, even if middleware
            // wrapped it with `.with_context(...)`).
            if !inner_tracker.was_reported() {
                let mw_label = failed_mw
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                    .unwrap_or_else(|| "global_middleware".to_owned());
                self.emit_error("middleware", &mw_label, err, Some(ctx))
                    .await;
            }
        }
        Ok(())
    }

    async fn dispatch_inner(
        &self,
        mut ctx: ChatContext,
        tracker: &DispatchErrorState,
    ) -> Result<()> {
        // 1. Global guards run BEFORE long-message CDN fetch and collectors so banned/filtered
        //    users never trigger external downloads or wake interactive prompts.
        if !self.run_guards(&self.global_guards, &ctx, tracker).await? {
            return Ok(());
        }

        // 1.5 Fetch truncated long messages (>= 3900 chars, text only) after global guards pass.
        if self.auto_fetch_long_message {
            ctx.message.maybe_fetch_long_message(&self.api).await;
        }

        // 2. Exclusive consuming waiters (e.g. `ctx.ask`) intercept answers so normal
        //    commands/triggers do not double-reply.
        if self.exclusive_waiters.try_deliver(&ctx) {
            return Ok(());
        }

        // 3. Passive broadcast bus for non-consuming `wait_for_*` listeners.
        let _ = self.event_bus.send(ctx.clone());

        // 4. Always fire `chat` event handlers
        self.dispatch_event_kind(EventKind::Chat, &ctx, tracker)
            .await;

        // 5. Fire origin-specific event handlers + trait EventHandlers
        self.dispatch_event_kind(ctx.event, &ctx, tracker).await;
        self.dispatch_trait_handlers(&ctx, tracker).await;

        // 6. Fire commands, subcommands, auto-help, and triggers
        let should_dispatch_commands = ctx.event == EventKind::Message
            || (self.allow_self_commands && ctx.event == EventKind::SelfMessage);

        if should_dispatch_commands {
            let mut matched_help_or_cmd = false;

            if self.matches_help_trigger(ctx.command()) {
                matched_help_or_cmd = true;
                let help_text = self.render_help_for(ctx.param(), ctx.app.commands());
                if let Err(err) = ctx.reply(help_text).await {
                    self.emit_error_tracked(
                        "command",
                        ctx.command(),
                        err,
                        Some(ctx.clone()),
                        Some(tracker),
                    )
                    .await;
                }
            }

            for reg in &self.commands {
                if !reg.command.matches_root(ctx.command(), &self.prefixes) {
                    continue;
                }
                matched_help_or_cmd = true;
                self.dispatch_command(reg, &ctx, tracker).await;
            }

            if !matched_help_or_cmd
                && !self.unknown_command_handlers.is_empty()
                && self.has_configured_prefix(ctx.command())
            {
                for handler in &self.unknown_command_handlers {
                    self.invoke_with_middleware(
                        "unknown_command",
                        ctx.command(),
                        &[],
                        handler,
                        ctx.clone(),
                        tracker,
                    )
                    .await;
                }
            }

            for trigger in &self.triggers {
                let Some(caps) = trigger.matcher.captures(ctx.text()) else {
                    continue;
                };
                let trigger_ctx = if caps.is_empty() {
                    ctx.clone()
                } else {
                    ctx.with_captures(caps)
                };
                if !self
                    .run_guards(&trigger.guards, &trigger_ctx, tracker)
                    .await
                    .unwrap_or(false)
                {
                    continue;
                }
                self.invoke_with_middleware(
                    "trigger",
                    &trigger.label,
                    &trigger.middlewares,
                    &trigger.handler,
                    trigger_ctx,
                    tracker,
                )
                .await;
            }
        }

        Ok(())
    }

    fn has_configured_prefix(&self, token: &str) -> bool {
        self.prefixes
            .iter()
            .any(|p| !p.is_empty() && token.starts_with(p.as_str()) && token.len() > p.len())
    }

    fn render_help_for(&self, param: Option<&str>, infos: &[CommandInfo]) -> String {
        let query = param.map(str::trim).unwrap_or("");
        if query.is_empty() {
            return format_default_help(infos);
        }
        let target = query.split_whitespace().next().unwrap_or(query);
        let stripped = self
            .prefixes
            .iter()
            .filter(|p| !p.is_empty())
            .find_map(|p| target.strip_prefix(p.as_str()))
            .unwrap_or(target);

        for reg in &self.commands {
            if reg.command.hidden {
                continue;
            }
            let name_match =
                reg.command.name.eq_ignore_ascii_case(target)
                    || reg.command.name.eq_ignore_ascii_case(stripped)
                    || reg.command.aliases.iter().any(|a| {
                        a.eq_ignore_ascii_case(target) || a.eq_ignore_ascii_case(stripped)
                    })
                    || reg
                        .command
                        .effective_triggers(&self.prefixes)
                        .iter()
                        .any(|t| t.eq_ignore_ascii_case(target));
            if name_match {
                return format_command_help(
                    &reg.command,
                    reg.group.as_deref(),
                    reg.group_description.as_deref(),
                    &self.prefixes,
                );
            }
        }

        format!(
            "'{}' 명령어를 찾을 수 없습니다.\n\n{}",
            target,
            format_default_help(infos)
        )
    }

    fn matches_help_trigger(&self, token: &str) -> bool {
        let has_prefixes = self.prefixes.iter().any(|p| !p.is_empty());
        for trigger in &self.help_triggers {
            let trigger_has_prefix = self
                .prefixes
                .iter()
                .any(|p| !p.is_empty() && trigger.starts_with(p.as_str()));

            if (!has_prefixes || trigger_has_prefix) && token.eq_ignore_ascii_case(trigger) {
                return true;
            }
            if !trigger_has_prefix {
                for prefix in &self.prefixes {
                    if !prefix.is_empty()
                        && let Some(rest) = token.strip_prefix(prefix.as_str())
                        && rest.eq_ignore_ascii_case(trigger)
                    {
                        return true;
                    }
                }
            }
        }
        false
    }

    async fn dispatch_command(
        &self,
        reg: &RoutedCommand,
        ctx: &ChatContext,
        tracker: &DispatchErrorState,
    ) {
        let mut middlewares = reg.middlewares.clone();
        middlewares.extend(reg.command.middlewares.iter().cloned());

        let mut guard_stages: Vec<(&[Guard], ChatContext)> = vec![
            (&reg.guards, ctx.clone()),
            (&reg.command.guards, ctx.clone()),
        ];

        // Iteratively resolve arbitrarily nested subcommand groups.
        let mut current_cmd = &reg.command;
        let mut current_ctx = ctx.clone();
        let mut label = reg.command.name.clone();

        while !current_cmd.subcommands.is_empty() {
            let param_str = current_ctx.param().unwrap_or("").trim();
            if param_str.is_empty() {
                break;
            }
            let (sub_token, sub_rest) = match param_str.split_once(char::is_whitespace) {
                Some((first, rest)) => (first, Some(rest.trim_start().to_owned())),
                None => (param_str, None),
            };
            let Some(sub) = current_cmd
                .subcommands
                .iter()
                .find(|s| s.matches_subcommand(sub_token))
            else {
                break;
            };
            let sub_ctx = current_ctx.for_subcommand(&sub.name, sub_rest);
            guard_stages.push((&sub.guards, sub_ctx.clone()));
            middlewares.extend(sub.middlewares.iter().cloned());
            label.push(' ');
            label.push_str(&sub.name);
            current_cmd = sub;
            current_ctx = sub_ctx;
        }

        // Evaluate router + root + nested subcommand guards atomically in two phases so an
        // earlier cooldown is NOT consumed if a deeper guard denies.
        let stage_refs: Vec<(&[Guard], &ChatContext)> =
            guard_stages.iter().map(|(g, c)| (*g, c)).collect();
        if !self
            .run_guard_stages(&stage_refs, tracker)
            .await
            .unwrap_or(false)
        {
            return;
        }

        if let Some(ref handler) = current_cmd.handler {
            self.invoke_with_middleware(
                "command",
                &label,
                &middlewares,
                handler,
                current_ctx,
                tracker,
            )
            .await;
        } else if !current_cmd.subcommands.is_empty() {
            let usage = current_cmd.format_group_usage(current_ctx.command());
            let usage_handler = into_chat_handler(move |c| {
                let usage = usage.clone();
                async move {
                    c.reply(usage).await?;
                    Ok(())
                }
            });
            self.invoke_with_middleware(
                "command",
                &label,
                &middlewares,
                &usage_handler,
                current_ctx,
                tracker,
            )
            .await;
        }
    }

    async fn dispatch_event_kind(
        &self,
        kind: EventKind,
        ctx: &ChatContext,
        tracker: &DispatchErrorState,
    ) {
        for sub in &self.events {
            if sub.kind != kind {
                continue;
            }
            if !self
                .run_guards(&sub.guards, ctx, tracker)
                .await
                .unwrap_or(false)
            {
                continue;
            }
            self.invoke_with_middleware(
                kind.as_str(),
                &sub.label,
                &sub.middlewares,
                &sub.handler,
                ctx.clone(),
                tracker,
            )
            .await;
        }
    }

    async fn dispatch_trait_handlers(&self, ctx: &ChatContext, tracker: &DispatchErrorState) {
        for handler in &self.trait_handlers {
            if let Err(err) = handler.on_chat(ctx.clone()).await {
                self.emit_error_tracked(
                    "chat",
                    "EventHandler::on_chat",
                    err,
                    Some(ctx.clone()),
                    Some(tracker),
                )
                .await;
            }
            let res = match ctx.event {
                EventKind::Message => handler.on_message(ctx.clone()).await,
                EventKind::NewMember => handler.on_new_member(ctx.clone()).await,
                EventKind::DelMember => handler.on_del_member(ctx.clone()).await,
                EventKind::Deleted => handler.on_deleted(ctx.clone()).await,
                EventKind::Feed => handler.on_feed(ctx.clone()).await,
                EventKind::SelfMessage => handler.on_self_message(ctx.clone()).await,
                EventKind::Unknown => handler.on_unknown(ctx.clone()).await,
                _ => Ok(()),
            };
            if let Err(err) = res {
                self.emit_error_tracked(
                    ctx.event.as_str(),
                    "EventHandler",
                    err,
                    Some(ctx.clone()),
                    Some(tracker),
                )
                .await;
            }
        }
    }

    async fn run_guards(
        &self,
        guards: &[Guard],
        ctx: &ChatContext,
        tracker: &DispatchErrorState,
    ) -> Result<bool> {
        self.run_guard_stages(&[(guards, ctx)], tracker).await
    }

    /// Two-phase guard pipeline: check every guard across all stages without side effects,
    /// then commit stateful guards (such as cooldowns) only if every check passed.
    async fn run_guard_stages(
        &self,
        stages: &[(&[Guard], &ChatContext)],
        tracker: &DispatchErrorState,
    ) -> Result<bool> {
        // Phase 1: check all guards
        for (guards, ctx) in stages {
            for guard in *guards {
                match guard.check_staged(ctx).await {
                    Ok(GuardOutcome::Allow) => {}
                    Ok(GuardOutcome::Deny(maybe_reply)) => {
                        if let Some(reply_msg) = maybe_reply
                            && let Err(err) = ctx.reply(reply_msg).await
                        {
                            tracing::error!(%err, guard = guard.name(), "failed to send guard rejection reply");
                        }
                        return Ok(false);
                    }
                    Err(err) => {
                        self.emit_error_tracked(
                            "guard",
                            guard.name(),
                            err,
                            Some((*ctx).clone()),
                            Some(tracker),
                        )
                        .await;
                        return Ok(false);
                    }
                }
            }
        }

        // Phase 2: commit stateful guards (e.g. record cooldown timestamps)
        for (guards, ctx) in stages {
            for guard in *guards {
                match guard.commit_staged(ctx) {
                    Ok(GuardOutcome::Allow) => {}
                    Ok(GuardOutcome::Deny(maybe_reply)) => {
                        if let Some(reply_msg) = maybe_reply
                            && let Err(err) = ctx.reply(reply_msg).await
                        {
                            tracing::error!(%err, guard = guard.name(), "failed to send guard rejection reply");
                        }
                        return Ok(false);
                    }
                    Err(err) => {
                        self.emit_error_tracked(
                            "guard",
                            guard.name(),
                            err,
                            Some((*ctx).clone()),
                            Some(tracker),
                        )
                        .await;
                        return Ok(false);
                    }
                }
            }
        }

        Ok(true)
    }

    async fn invoke_with_middleware(
        &self,
        event: &str,
        label: &str,
        middlewares: &[Middleware],
        handler: &ChatHandlerFn,
        ctx: ChatContext,
        tracker: &DispatchErrorState,
    ) {
        let handler_failed = Arc::new(AtomicBool::new(false));
        let failed_mw = Arc::new(Mutex::new(None::<String>));
        let res = if middlewares.is_empty() {
            let r = handler(ctx.clone()).await;
            if r.is_err() {
                handler_failed.store(true, Ordering::Release);
            }
            r
        } else {
            let h = handler.clone();
            let hf = handler_failed.clone();
            let next = Next::new(middlewares.to_vec().into(), move |c| {
                let h = h.clone();
                let hf = hf.clone();
                async move {
                    let r = h(c).await;
                    if r.is_err() {
                        hf.store(true, Ordering::Release);
                    }
                    r
                }
            })
            .with_error_tracker(failed_mw.clone());
            next.run(ctx.clone()).await
        };

        if let Err(err) = res {
            let from_handler = handler_failed.load(Ordering::Acquire);
            if from_handler
                && event == "command"
                && self.reply_on_invalid_input
                && let Error::InvalidInput(ref msg) = err
                && let Err(reply_err) = ctx.reply(msg.clone()).await
            {
                tracing::error!(%reply_err, command = label, "failed to send InvalidInput reply");
            }
            if from_handler {
                self.emit_error_tracked(event, label, err, Some(ctx), Some(tracker))
                    .await;
            } else {
                let mw_label = failed_mw
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                    .unwrap_or_else(|| "middleware".to_owned());
                self.emit_error_tracked("middleware", &mw_label, err, Some(ctx), Some(tracker))
                    .await;
            }
        }
    }

    async fn emit_error(
        &self,
        event: &str,
        handler: &str,
        error: Error,
        chat: Option<ChatContext>,
    ) {
        self.emit_error_tracked(event, handler, error, chat, None)
            .await;
    }

    async fn emit_error_tracked(
        &self,
        event: &str,
        handler: &str,
        error: Error,
        chat: Option<ChatContext>,
        tracker: Option<&DispatchErrorState>,
    ) {
        if let Some(t) = tracker {
            t.record(&error);
        }
        tracing::error!(event, handler, %error, "bot handler error");
        let err_ctx = ErrorContext {
            event: event.to_owned(),
            handler: handler.to_owned(),
            error: Arc::new(error),
            chat,
        };
        for on_err in &self.error_handlers {
            if let Err(meta_err) = on_err(err_ctx.clone()).await {
                tracing::error!(%meta_err, "error occurred inside on_error handler");
            }
        }
        for trait_handler in &self.trait_handlers {
            if let Err(meta_err) = trait_handler.on_error(err_ctx.clone()).await {
                tracing::error!(%meta_err, "error occurred inside EventHandler::on_error");
            }
        }
    }
}

#[derive(Default)]
struct DispatchErrorState {
    reported: AtomicBool,
    first_error: Mutex<Option<Error>>,
}

impl DispatchErrorState {
    fn record(&self, err: &Error) {
        self.reported.store(true, Ordering::Release);
        let mut slot = self.first_error.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_none() {
            *slot = Some(clone_error_for_middleware(err));
        }
    }

    fn was_reported(&self) -> bool {
        self.reported.load(Ordering::Acquire)
    }

    fn take_first(&self) -> Option<Error> {
        self.first_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
}

fn clone_error_for_middleware(err: &Error) -> Error {
    match err {
        Error::InvalidInput(msg) => Error::InvalidInput(msg.clone()),
        Error::Api { status, message } => Error::Api {
            status: *status,
            message: message.clone(),
        },
        Error::MissingState(name) => Error::MissingState(name),
        Error::Media(msg) => Error::Media(msg.clone()),
        Error::InvalidEndpoint { endpoint, reason } => Error::InvalidEndpoint {
            endpoint: endpoint.clone(),
            reason: reason.clone(),
        },
        Error::Context { context, source } => Error::Context {
            context: context.clone(),
            source: Box::new(clone_error_for_middleware(source)),
        },
        other => Error::Message(other.to_string()),
    }
}

/// Compute the wait duration until the next wall-clock occurrence of `hour:minute` at
/// `utc_offset_minutes` (always >= 1s).
fn duration_until_next_daily_at(hour: u8, minute: u8, utc_offset_minutes: i32) -> Duration {
    let now_utc_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let offset_secs = i64::from(utc_offset_minutes) * 60;
    let local_secs = now_utc_secs + offset_secs;
    let secs_per_day: i64 = 86_400;
    let current_sec_of_day = local_secs.rem_euclid(secs_per_day);
    let target_sec_of_day = i64::from(hour) * 3600 + i64::from(minute) * 60;
    let mut delta = target_sec_of_day - current_sec_of_day;
    if delta <= 0 {
        delta += secs_per_day;
    }
    Duration::from_secs(delta.max(1) as u64)
}

fn validate_subcommands(parent_path: &str, subs: &[Command], conflicts: &mut Vec<String>) {
    // Keyed by ASCII-lowercased trigger -> Vec<(sub_idx, raw_name, owner_name, case_insensitive)>
    let mut sub_seen: HashMap<String, Vec<(usize, String, String, bool)>> = HashMap::new();
    for (sub_idx, sub) in subs.iter().enumerate() {
        let full_path = format!("{parent_path} {}", sub.name);
        if sub.name.is_empty() || sub.name.chars().any(char::is_whitespace) {
            conflicts.push(format!(
                "subcommand name '{}' in group '{parent_path}' must not be empty or contain whitespace",
                sub.name
            ));
        }
        for alias in &sub.aliases {
            if alias.is_empty() || alias.chars().any(char::is_whitespace) {
                conflicts.push(format!(
                    "subcommand alias '{alias}' on '{full_path}' must not be empty or contain whitespace"
                ));
            }
        }
        if sub.handler.is_none() && sub.subcommands.is_empty() {
            conflicts.push(format!(
                "subcommand group '{full_path}' has no subcommands and no fallback handler"
            ));
        }

        let mut local_seen = HashSet::new();
        let sub_names =
            std::iter::once(sub.name.as_str()).chain(sub.aliases.iter().map(String::as_str));
        for sn in sub_names {
            let local_key = if sub.case_insensitive {
                sn.to_ascii_lowercase()
            } else {
                sn.to_owned()
            };
            if !local_seen.insert(local_key) {
                continue;
            }
            let bucket_key = sn.to_ascii_lowercase();
            let bucket = sub_seen.entry(bucket_key).or_default();
            if let Some((_, _, prev_name, _)) =
                bucket.iter().find(|(prev_idx, prev_raw, _, prev_ci)| {
                    *prev_idx != sub_idx && (*prev_raw == sn || *prev_ci || sub.case_insensitive)
                })
            {
                conflicts.push(format!(
                    "duplicate subcommand '{sn}' in group '{parent_path}' ('{prev_name}' vs '{}')",
                    sub.name
                ));
            } else {
                bucket.push((
                    sub_idx,
                    sn.to_owned(),
                    sub.name.clone(),
                    sub.case_insensitive,
                ));
            }
        }

        if !sub.subcommands.is_empty() {
            validate_subcommands(&full_path, &sub.subcommands, conflicts);
        }
    }
}

fn build_subcommand_manifest(sub: &Command) -> SubcommandManifest {
    SubcommandManifest {
        name: sub.name.clone(),
        aliases: sub.aliases.clone(),
        description: sub.description.clone(),
        usage: sub.usage.clone(),
        guards: sub.guards.iter().map(|g| g.name().to_owned()).collect(),
        hidden: sub.hidden,
        subcommands: sub
            .subcommands
            .iter()
            .map(build_subcommand_manifest)
            .collect(),
    }
}

/// Compute exponential backoff delay with ±20% jitter.
fn compute_backoff_delay(base: Duration, max: Duration, attempt: u32) -> Duration {
    let cap = max.max(base);
    let factor = 1u32.checked_shl(attempt.min(10)).unwrap_or(1024);
    let exp = base.saturating_mul(factor).min(cap);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    // Jitter factor in [0.80, 1.20]
    let jitter_bps: u64 = 8000 + u64::from(nanos % 4001);
    let ms = (exp.as_millis() as u64)
        .saturating_mul(jitter_bps)
        .saturating_div(10_000)
        .max(50);
    Duration::from_millis(ms).min(cap)
}

const MAX_WEBHOOK_BODY_BYTES: usize = 16 * 1024 * 1024;
const MAX_WEBHOOK_HEADER_BYTES: usize = 65_536;

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

enum WebhookReadError {
    Timeout,
    BadRequest(&'static str),
    PayloadTooLarge,
    Io(std::io::Error),
}

impl From<std::io::Error> for WebhookReadError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

async fn wait_webhook_shutdown(stop_rx: &mut watch::Receiver<bool>) {
    if *stop_rx.borrow() {
        return;
    }
    while stop_rx.changed().await.is_ok() {
        if *stop_rx.borrow() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

async fn read_with_deadline_or_stop(
    stream: &mut TcpStream,
    buf: &mut [u8],
    deadline: tokio::time::Instant,
    stop_rx: &mut watch::Receiver<bool>,
) -> std::result::Result<usize, WebhookReadError> {
    tokio::select! {
        biased;
        _ = wait_webhook_shutdown(stop_rx) => Err(WebhookReadError::Timeout),
        res = tokio::time::timeout_at(deadline, stream.read(buf)) => match res {
            Ok(Ok(n)) => Ok(n),
            Ok(Err(err)) => Err(WebhookReadError::Io(err)),
            Err(_) => Err(WebhookReadError::Timeout),
        },
    }
}

async fn read_chunked_body(
    stream: &mut TcpStream,
    initial: Vec<u8>,
    deadline: tokio::time::Instant,
    stop_rx: &mut watch::Receiver<bool>,
) -> std::result::Result<Vec<u8>, WebhookReadError> {
    let mut raw = initial;
    let mut cursor = 0usize;
    let mut decoded = Vec::new();
    let mut tmp = [0u8; 4096];

    loop {
        // 1. Read chunk-size line ending in `\r\n`
        let line_end = loop {
            if let Some(rel) = raw[cursor..].windows(2).position(|w| w == b"\r\n") {
                break cursor + rel;
            }
            if raw.len().saturating_sub(cursor) > 4096 {
                return Err(WebhookReadError::BadRequest("chunk header line too long"));
            }
            let n = read_with_deadline_or_stop(stream, &mut tmp, deadline, stop_rx).await?;
            if n == 0 {
                return Err(WebhookReadError::BadRequest(
                    "premature EOF in chunked body",
                ));
            }
            raw.extend_from_slice(&tmp[..n]);
        };

        let size_line = std::str::from_utf8(&raw[cursor..line_end])
            .map_err(|_| WebhookReadError::BadRequest("invalid UTF-8 in chunk size"))?;
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        if size_hex.is_empty() {
            return Err(WebhookReadError::BadRequest("empty chunk size"));
        }
        let chunk_size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| WebhookReadError::BadRequest("invalid hex chunk size"))?;
        cursor = line_end + 2;

        // 2. Final zero-length chunk: consume trailer lines until empty line `\r\n`
        if chunk_size == 0 {
            let mut trailer_bytes = 0usize;
            loop {
                while raw.len().saturating_sub(cursor) < 2 {
                    let n = read_with_deadline_or_stop(stream, &mut tmp, deadline, stop_rx).await?;
                    if n == 0 {
                        return Err(WebhookReadError::BadRequest(
                            "premature EOF in chunked trailer",
                        ));
                    }
                    raw.extend_from_slice(&tmp[..n]);
                }
                if &raw[cursor..cursor + 2] == b"\r\n" {
                    return Ok(decoded);
                }
                let next_crlf = loop {
                    if let Some(rel) = raw[cursor..].windows(2).position(|w| w == b"\r\n") {
                        break cursor + rel;
                    }
                    if trailer_bytes + raw.len().saturating_sub(cursor) > MAX_WEBHOOK_HEADER_BYTES {
                        return Err(WebhookReadError::BadRequest("chunked trailers too large"));
                    }
                    let n = read_with_deadline_or_stop(stream, &mut tmp, deadline, stop_rx).await?;
                    if n == 0 {
                        return Err(WebhookReadError::BadRequest(
                            "premature EOF in chunked trailer",
                        ));
                    }
                    raw.extend_from_slice(&tmp[..n]);
                };
                trailer_bytes = trailer_bytes.saturating_add(next_crlf + 2 - cursor);
                cursor = next_crlf + 2;
            }
        }

        // 3. Enforce max body size before buffering chunk payload
        if decoded.len().saturating_add(chunk_size) > MAX_WEBHOOK_BODY_BYTES {
            return Err(WebhookReadError::PayloadTooLarge);
        }

        let needed = chunk_size
            .checked_add(2)
            .ok_or(WebhookReadError::PayloadTooLarge)?;
        while raw.len().saturating_sub(cursor) < needed {
            let n = read_with_deadline_or_stop(stream, &mut tmp, deadline, stop_rx).await?;
            if n == 0 {
                return Err(WebhookReadError::BadRequest(
                    "premature EOF in chunked payload",
                ));
            }
            raw.extend_from_slice(&tmp[..n]);
        }

        if &raw[cursor + chunk_size..cursor + chunk_size + 2] != b"\r\n" {
            return Err(WebhookReadError::BadRequest(
                "missing CRLF after chunk data",
            ));
        }
        decoded.extend_from_slice(&raw[cursor..cursor + chunk_size]);
        cursor += needed;

        if cursor >= 8192 {
            raw.drain(..cursor);
            cursor = 0;
        }
    }
}

async fn handle_webhook_conn(
    mut stream: TcpStream,
    bot: Bot,
    permit_slot: Option<ConcurrencyPermitSlot>,
    async_tx: Option<mpsc::Sender<RawIrisEvent>>,
    mut stop_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let io_timeout = bot.webhook_timeout;
    let deadline = tokio::time::Instant::now() + io_timeout;
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 2048];

    let header_end = loop {
        let n =
            match read_with_deadline_or_stop(&mut stream, &mut tmp, deadline, &mut stop_rx).await {
                Ok(n) => n,
                Err(WebhookReadError::Io(err)) => return Err(err),
                Err(_) => {
                    if !*stop_rx.borrow() {
                        let _ = write_http_json_timed(
                            &mut stream,
                            408,
                            &json!({"error": "request timeout"}),
                            io_timeout,
                        )
                        .await;
                    }
                    return Ok(());
                }
            };
        if n == 0 {
            if !buf.is_empty() {
                let _ = write_http_json_timed(
                    &mut stream,
                    400,
                    &json!({"error": "premature EOF in request headers"}),
                    io_timeout,
                )
                .await;
            }
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        if buf.len() > MAX_WEBHOOK_HEADER_BYTES {
            write_http_json_timed(
                &mut stream,
                431,
                &json!({"error": "headers too large"}),
                io_timeout,
            )
            .await?;
            return Ok(());
        }
    };

    let header_str = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_str.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let Some(method) = parts.next() else {
        write_http_json_timed(
            &mut stream,
            400,
            &json!({"error": "malformed request line"}),
            io_timeout,
        )
        .await?;
        return Ok(());
    };
    let target = parts.next().unwrap_or("/");
    let path = target.split('?').next().unwrap_or(target);

    let mut content_length: Option<usize> = None;
    let mut bad_content_length = false;
    let mut is_chunked = false;
    let mut bad_transfer_encoding = false;
    let mut expect_100_continue = false;
    let mut x_iris_secret: Option<String> = None;
    let mut bearer_secret: Option<String> = None;

    for line in lines {
        if line.is_empty() {
            break;
        }
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let key = k.trim();
        let val = v.trim();
        if key.eq_ignore_ascii_case("content-length") {
            for item in val.split(',') {
                let trimmed = item.trim();
                match trimmed.parse::<usize>() {
                    Ok(parsed) => {
                        if let Some(prev) = content_length {
                            if prev != parsed {
                                bad_content_length = true;
                            }
                        } else {
                            content_length = Some(parsed);
                        }
                    }
                    Err(_) => bad_content_length = true,
                }
            }
        } else if key.eq_ignore_ascii_case("transfer-encoding") {
            for enc in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                if enc.eq_ignore_ascii_case("chunked") {
                    is_chunked = true;
                } else if !enc.eq_ignore_ascii_case("identity") {
                    bad_transfer_encoding = true;
                }
            }
        } else if key.eq_ignore_ascii_case("expect") {
            if val.eq_ignore_ascii_case("100-continue") {
                expect_100_continue = true;
            }
        } else if key.eq_ignore_ascii_case("x-iris-secret") {
            x_iris_secret = Some(val.to_owned());
        } else if key.eq_ignore_ascii_case("authorization")
            && val.len() >= 7
            && val[..7].eq_ignore_ascii_case("bearer ")
        {
            bearer_secret = Some(val[7..].trim().to_owned());
        }
    }

    if method == "GET" && (path == "/health" || path == "/") {
        write_http_json_timed(&mut stream, 200, &json!({"status": "ok"}), io_timeout).await?;
        return Ok(());
    }

    if method != "POST" {
        write_http_json_timed(
            &mut stream,
            405,
            &json!({"error": "method not allowed"}),
            io_timeout,
        )
        .await?;
        return Ok(());
    }

    if let Some(ref expected) = bot.webhook_secret {
        let secret_ok = x_iris_secret
            .as_deref()
            .is_some_and(|s| constant_time_eq(s.as_bytes(), expected.as_bytes()))
            || bearer_secret
                .as_deref()
                .is_some_and(|s| constant_time_eq(s.as_bytes(), expected.as_bytes()));
        if !secret_ok {
            write_http_json_timed(
                &mut stream,
                401,
                &json!({"error": "unauthorized"}),
                io_timeout,
            )
            .await?;
            return Ok(());
        }
    }

    if bad_content_length {
        write_http_json_timed(
            &mut stream,
            400,
            &json!({"error": "invalid or conflicting Content-Length"}),
            io_timeout,
        )
        .await?;
        return Ok(());
    }

    if bad_transfer_encoding {
        write_http_json_timed(
            &mut stream,
            400,
            &json!({"error": "unsupported Transfer-Encoding"}),
            io_timeout,
        )
        .await?;
        return Ok(());
    }

    if is_chunked && content_length.is_some() {
        write_http_json_timed(
            &mut stream,
            400,
            &json!({"error": "conflicting Transfer-Encoding and Content-Length"}),
            io_timeout,
        )
        .await?;
        return Ok(());
    }

    if content_length.is_some_and(|cl| cl > MAX_WEBHOOK_BODY_BYTES) {
        write_http_json_timed(
            &mut stream,
            413,
            &json!({"error": "payload too large"}),
            io_timeout,
        )
        .await?;
        return Ok(());
    }

    if !is_chunked && content_length.is_none() {
        write_http_json_timed(
            &mut stream,
            411,
            &json!({"error": "Content-Length or Transfer-Encoding: chunked required"}),
            io_timeout,
        )
        .await?;
        return Ok(());
    }

    let initial_body = buf[header_end..].to_vec();
    if expect_100_continue && (is_chunked || content_length.unwrap_or(0) > initial_body.len()) {
        match tokio::time::timeout(io_timeout, async {
            stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
            stream.flush().await
        })
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(err),
            Err(_) => return Ok(()),
        }
    }

    let body = if is_chunked {
        match read_chunked_body(&mut stream, initial_body, deadline, &mut stop_rx).await {
            Ok(decoded) => decoded,
            Err(WebhookReadError::Timeout) => {
                if !*stop_rx.borrow() {
                    let _ = write_http_json_timed(
                        &mut stream,
                        408,
                        &json!({"error": "request timeout"}),
                        io_timeout,
                    )
                    .await;
                }
                return Ok(());
            }
            Err(WebhookReadError::PayloadTooLarge) => {
                write_http_json_timed(
                    &mut stream,
                    413,
                    &json!({"error": "payload too large"}),
                    io_timeout,
                )
                .await?;
                return Ok(());
            }
            Err(WebhookReadError::BadRequest(msg)) => {
                write_http_json_timed(&mut stream, 400, &json!({"error": msg}), io_timeout).await?;
                return Ok(());
            }
            Err(WebhookReadError::Io(err)) => return Err(err),
        }
    } else {
        let expected_len = content_length.unwrap_or(0);
        let mut body = initial_body;
        while body.len() < expected_len {
            let n = match read_with_deadline_or_stop(&mut stream, &mut tmp, deadline, &mut stop_rx)
                .await
            {
                Ok(n) => n,
                Err(WebhookReadError::Io(err)) => return Err(err),
                Err(_) => {
                    if !*stop_rx.borrow() {
                        let _ = write_http_json_timed(
                            &mut stream,
                            408,
                            &json!({"error": "request timeout"}),
                            io_timeout,
                        )
                        .await;
                    }
                    return Ok(());
                }
            };
            if n == 0 {
                write_http_json_timed(
                    &mut stream,
                    400,
                    &json!({"error": "premature EOF before Content-Length bytes received"}),
                    io_timeout,
                )
                .await?;
                return Ok(());
            }
            body.extend_from_slice(&tmp[..n]);
        }
        body.truncate(expected_len);
        body
    };

    // If initial `/config` fetch failed on webhook startup, lazily sync once Iris is reachable.
    if !bot.webhook_config_synced.load(Ordering::Acquire)
        && let Ok(cfg) = bot.api.get_config().await
    {
        if cfg.bot_id > 0 {
            bot.bot_id.store(cfg.bot_id, Ordering::Relaxed);
        }
        bot.webhook_config_synced.store(true, Ordering::Release);
    }

    let raw_event: RawIrisEvent = match serde_json::from_slice(&body) {
        Ok(ev) => ev,
        Err(err) => {
            tracing::warn!(%err, "failed to parse Iris webhook JSON payload");
            write_http_json_timed(
                &mut stream,
                400,
                &json!({"success": false, "error": err.to_string()}),
                io_timeout,
            )
            .await?;
            return Ok(());
        }
    };

    if let Some(tx) = async_tx {
        let enqueued = tokio::select! {
            biased;
            _ = async {
                if *stop_rx.borrow() {
                    return;
                }
                while stop_rx.changed().await.is_ok() {
                    if *stop_rx.borrow() {
                        return;
                    }
                }
                std::future::pending::<()>().await;
            } => Err("server shutting down"),
            res = tokio::time::timeout(io_timeout, tx.send(raw_event)) => match res {
                Ok(Ok(())) => Ok(()),
                Ok(Err(_)) => Err("server shutting down"),
                Err(_) => Err("webhook dispatch queue full"),
            },
        };
        match enqueued {
            Ok(()) => {
                write_http_json_timed(&mut stream, 200, &json!({"success": true}), io_timeout)
                    .await?;
            }
            Err(msg) => {
                write_http_json_timed(
                    &mut stream,
                    503,
                    &json!({"success": false, "error": msg}),
                    io_timeout,
                )
                .await?;
            }
        }
    } else {
        match bot
            .handle_raw_event_with_runtime(raw_event, permit_slot, Some(stop_rx))
            .await
        {
            Ok(()) => {
                write_http_json_timed(&mut stream, 200, &json!({"success": true}), io_timeout)
                    .await?;
            }
            Err(err) => {
                tracing::warn!(%err, "failed to handle Iris webhook payload");
                write_http_json_timed(
                    &mut stream,
                    400,
                    &json!({"success": false, "error": err.to_string()}),
                    io_timeout,
                )
                .await?;
            }
        }
    }
    Ok(())
}

async fn write_http_json_timed(
    stream: &mut TcpStream,
    status: u16,
    body: &Value,
    timeout: Duration,
) -> std::io::Result<()> {
    match tokio::time::timeout(timeout, write_http_json(stream, status, body)).await {
        Ok(res) => res,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "webhook response write timed out",
        )),
    }
}

async fn write_http_json(stream: &mut TcpStream, status: u16, body: &Value) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        411 => "Length Required",
        413 => "Payload Too Large",
        431 => "Request Header Fields Too Large",
        503 => "Service Unavailable",
        _ => "Internal Server Error",
    };
    let payload = body.to_string();
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.flush().await
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;
    use crate::testing::{MockIrisServer, TestApp, TestMessage};

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    struct FullTraitHandler {
        feeds: Arc<AtomicUsize>,
        self_msgs: Arc<AtomicUsize>,
        errors: Arc<AtomicUsize>,
        ready_calls: Arc<AtomicUsize>,
    }

    impl EventHandler for FullTraitHandler {
        fn on_ready(&self, _app: AppContext) -> BoxFuture<'_, Result<()>> {
            self.ready_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        }

        fn on_feed(&self, _ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
            self.feeds.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        }

        fn on_self_message(&self, _ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
            self.self_msgs.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        }

        fn on_error(&self, _err: ErrorContext) -> BoxFuture<'_, Result<()>> {
            self.errors.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn test_max_concurrency_1_ask_no_deadlock_and_immediate_shutdown_cancel() -> Result<()> {
        let server = MockIrisServer::start().await?;
        server.set_bot_id(888_001);

        let immediate_bot_id = Arc::new(AtomicI64::new(0));
        let immediate_bot_id_c = immediate_bot_id.clone();

        let bot = Bot::with_parts(server.endpoint().clone(), KvStore::in_memory()?)
            .prefix("!")
            .max_concurrency(1)
            .auto_fetch_long_message(false)
            .every_immediate("check-bot-id", Duration::from_secs(60), move |app| {
                let slot = immediate_bot_id_c.clone();
                async move {
                    slot.store(app.bot_id().unwrap_or(-1), Ordering::SeqCst);
                    Ok(())
                }
            })
            .on_command("ask", |ctx| async move {
                match ctx.ask("이름?", Duration::from_secs(5)).await? {
                    Some(ans) => {
                        ctx.reply(format!("안녕,{}", ans.text())).await?;
                    }
                    None => {
                        ctx.reply("cancelled").await?;
                    }
                }
                Ok(())
            })
            .on_command("park", |ctx| async move {
                let _ = ctx.ask("대기중", Duration::from_secs(60)).await?;
                Ok(())
            });

        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            bot.run_until(async move {
                let _ = rx.await;
            })
            .await
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while server.ws_subscribers() == 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(server.ws_subscribers(), 1);

        // 1. `every_immediate` started AFTER `/config`, so `bot_id` is populated!
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while immediate_bot_id.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(immediate_bot_id.load(Ordering::SeqCst), 888_001);

        // 2. With `.max_concurrency(1)`, `!ask` parks -> drops permit -> reply arrives -> completes!
        server.broadcast_event(
            &TestMessage::new("!ask")
                .from(1001, "Alice")
                .into_raw_event(1),
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while server.recorded_replies().is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(server.recorded_replies()[0].as_text(), Some("이름?"));

        server.broadcast_event(
            &TestMessage::new("민수")
                .from(1001, "Alice")
                .into_raw_event(2),
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while server.recorded_replies().len() < 2 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(server.recorded_replies()[1].as_text(), Some("안녕,민수"));

        // 3. Active 60s `ctx.ask` must cancel IMMEDIATELY on shutdown!
        server.broadcast_event(
            &TestMessage::new("!park")
                .from(1001, "Alice")
                .into_raw_event(3),
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while server.recorded_replies().len() < 3 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let start = tokio::time::Instant::now();
        let _ = tx.send(());
        handle.await.unwrap()?;
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "shutdown must immediately cancel parked ctx.ask waiters"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_shutdown_timeout_aborts_stuck_handler_and_job() -> Result<()> {
        let server = MockIrisServer::start().await?;
        let handler_dropped = Arc::new(AtomicBool::new(false));
        let handler_dropped_c = handler_dropped.clone();
        let job_dropped = Arc::new(AtomicBool::new(false));
        let job_dropped_c = job_dropped.clone();
        let job_started = Arc::new(AtomicBool::new(false));
        let job_started_c = job_started.clone();

        let bot = Bot::with_parts(server.endpoint().clone(), KvStore::in_memory()?)
            .prefix("!")
            .shutdown_timeout(Duration::from_millis(80))
            .auto_fetch_long_message(false)
            .every_immediate("stuck-job", Duration::from_secs(60), move |_app| {
                let d = job_dropped_c.clone();
                let s = job_started_c.clone();
                async move {
                    let _guard = DropFlag(d);
                    s.store(true, Ordering::SeqCst);
                    std::future::pending::<()>().await;
                    Ok(())
                }
            })
            .on_command("stuck", move |ctx| {
                let d = handler_dropped_c.clone();
                async move {
                    let _guard = DropFlag(d);
                    ctx.reply("started").await?;
                    std::future::pending::<()>().await;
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
        while (server.ws_subscribers() == 0 || !job_started.load(Ordering::SeqCst))
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        server.broadcast_event(&TestMessage::new("!stuck").into_raw_event(10));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while server.recorded_replies().is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let _ = tx.send(());
        handle.await.unwrap()?;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        while (!handler_dropped.load(Ordering::SeqCst) || !job_dropped.load(Ordering::SeqCst))
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            handler_dropped.load(Ordering::SeqCst),
            "stuck handler task must be aborted on shutdown_timeout"
        );
        assert!(
            job_dropped.load(Ordering::SeqCst),
            "stuck scheduled job must be aborted on shutdown_timeout"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_ws_client_ping_pong_timeout_triggers_reconnect() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let ws_connects = Arc::new(AtomicUsize::new(0));
        let ws_connects_c = ws_connects.clone();

        // Raw mock server that accepts WS on /ws and intentionally NEVER answers client Ping!
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let connects = ws_connects_c.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.contains("Upgrade: websocket") || req.contains("upgrade: websocket") {
                        connects.fetch_add(1, Ordering::SeqCst);
                        // Accept WS using tungstenite on a prefixed stream is complex; instead
                        // do the tiny RFC 6455 handshake directly so we ignore Ping frames!
                        let key = req
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("sec-websocket-key")
                                    .then(|| v.trim().to_owned())
                            })
                            .unwrap_or_default();
                        let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(
                            key.as_bytes(),
                        );
                        let resp = format!(
                            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                        // Silently drain incoming frames (ignoring Ping!) until peer closes.
                        let mut sink = [0u8; 512];
                        while let Ok(r) = stream.read(&mut sink).await {
                            if r == 0 {
                                break;
                            }
                        }
                    } else {
                        let body = r#"{"bot_id":123,"bot_name":"PingBot"}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    }
                });
            }
        });

        let bot = Bot::builder(&addr.to_string())?
            .in_memory_kv()?
            .ws_ping_interval(Duration::from_millis(30))
            .ws_pong_timeout(Duration::from_millis(80))
            .reconnect_delay(Duration::from_millis(50))
            .max_reconnect_delay(Duration::from_millis(100));

        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            bot.run_until(async move {
                let _ = rx.await;
            })
            .await
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while ws_connects.load(Ordering::SeqCst) < 2 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let _ = tx.send(());
        handle.await.unwrap()?;
        srv.abort();
        assert!(
            ws_connects.load(Ordering::SeqCst) >= 2,
            "client must reconnect after Pong timeout"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_webhook_hardening_secret_chunked_100_continue_eof_timeout_and_async() -> Result<()>
    {
        let server = MockIrisServer::start().await?;
        let ready_hits = Arc::new(AtomicUsize::new(0));
        let ready_hits_c = ready_hits.clone();
        let job_hits = Arc::new(AtomicUsize::new(0));
        let job_hits_c = job_hits.clone();

        let bot = Bot::builder(server.url())?
            .in_memory_kv()?
            .prefix("!")
            .auto_fetch_long_message(false)
            .webhook_timeout(Duration::from_millis(200))
            .webhook_secret("s3cr3t")
            .on_ready(move |_app| {
                let r = ready_hits_c.clone();
                async move {
                    r.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            })
            .every_immediate("wh-job", Duration::from_secs(60), move |_app| {
                let j = job_hits_c.clone();
                async move {
                    j.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            })
            .on_command("echo", |ctx| async move {
                ctx.reply(format!("echo:{}", ctx.require_param()?)).await?;
                Ok(())
            });

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let wh_bot = bot.clone();
        let handle = tokio::spawn(async move {
            wh_bot
                .serve_webhook_listener(listener, async move {
                    let _ = rx.await;
                })
                .await
        });

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while ready_hits.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(ready_hits.load(Ordering::SeqCst), 1);
        assert!(job_hits.load(Ordering::SeqCst) >= 1);

        let event = TestMessage::new("!echo ok").into_raw_event(701);
        let payload = serde_json::to_vec(&event)?;

        // 1. Missing secret -> 401
        let http = reqwest::Client::new();
        let r_unauth = http
            .post(format!("http://{addr}/webhook"))
            .body(payload.clone())
            .send()
            .await?;
        assert_eq!(r_unauth.status().as_u16(), 401);

        // 2. X-Iris-Secret -> 200
        let r_header = http
            .post(format!("http://{addr}/webhook"))
            .header("X-Iris-Secret", "s3cr3t")
            .body(payload.clone())
            .send()
            .await?;
        assert_eq!(r_header.status().as_u16(), 200);

        // 3. Authorization: Bearer <secret> -> 200
        let r_bearer = http
            .post(format!("http://{addr}/webhook"))
            .header("Authorization", "Bearer s3cr3t")
            .body(payload.clone())
            .send()
            .await?;
        assert_eq!(r_bearer.status().as_u16(), 200);
        assert_eq!(server.drain_replies().len(), 2);

        // 4. Transfer-Encoding: chunked + Expect: 100-continue
        {
            let mut s = TcpStream::connect(addr).await?;
            let req_head = "POST /webhook HTTP/1.1\r\nHost: localhost\r\nX-Iris-Secret: s3cr3t\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n";
            s.write_all(req_head.as_bytes()).await?;
            let mut cont_buf = [0u8; 64];
            let n = s.read(&mut cont_buf).await?;
            assert!(
                String::from_utf8_lossy(&cont_buf[..n]).starts_with("HTTP/1.1 100 Continue"),
                "expected 100 Continue response"
            );
            let mid = payload.len() / 2;
            let chunk1 = format!("{:x};ext=1\r\n", mid);
            s.write_all(chunk1.as_bytes()).await?;
            s.write_all(&payload[..mid]).await?;
            s.write_all(b"\r\n").await?;
            let chunk2 = format!("{:x}\r\n", payload.len() - mid);
            s.write_all(chunk2.as_bytes()).await?;
            s.write_all(&payload[mid..]).await?;
            s.write_all(b"\r\n0\r\nX-Trailer: yes\r\n\r\n").await?;
            let mut resp = Vec::new();
            s.read_to_end(&mut resp).await?;
            assert!(String::from_utf8_lossy(&resp).starts_with("HTTP/1.1 200 OK"));
        }
        assert_eq!(server.drain_replies()[0].as_text(), Some("echo:ok"));

        // 5. Conflicting Content-Length -> 400
        {
            let mut s = TcpStream::connect(addr).await?;
            s.write_all(
                b"POST /webhook HTTP/1.1\r\nX-Iris-Secret: s3cr3t\r\nContent-Length: 5\r\nContent-Length: 10\r\n\r\n12345",
            )
            .await?;
            let mut resp = Vec::new();
            s.read_to_end(&mut resp).await?;
            assert!(String::from_utf8_lossy(&resp).starts_with("HTTP/1.1 400"));
        }

        // 6. Premature EOF before Content-Length -> 400
        {
            let mut s = TcpStream::connect(addr).await?;
            s.write_all(
                b"POST /webhook HTTP/1.1\r\nX-Iris-Secret: s3cr3t\r\nContent-Length: 500\r\n\r\n{\"msg\":\"hi\"}",
            )
            .await?;
            s.shutdown().await?;
            let mut resp = Vec::new();
            s.read_to_end(&mut resp).await?;
            assert!(String::from_utf8_lossy(&resp).starts_with("HTTP/1.1 400"));
        }

        // 7. Slowloris timeout -> 408
        {
            let mut s = TcpStream::connect(addr).await?;
            s.write_all(b"POST /webhook HTTP/1.1\r\n").await?;
            let mut resp = Vec::new();
            s.read_to_end(&mut resp).await?;
            assert!(String::from_utf8_lossy(&resp).starts_with("HTTP/1.1 408"));
        }

        let _ = tx.send(());
        handle.await.unwrap()?;

        // 8. Async dispatch mode responds 200 immediately before slow handler completes
        let async_bot = Bot::builder(server.url())?
            .in_memory_kv()?
            .prefix("!")
            .auto_fetch_long_message(false)
            .webhook_async_dispatch(true)
            .on_command("slow", |ctx| async move {
                tokio::time::sleep(Duration::from_millis(120)).await;
                ctx.reply("async-done").await?;
                Ok(())
            });
        let listener2 = TcpListener::bind("127.0.0.1:0").await?;
        let addr2 = listener2.local_addr()?;
        let (tx2, rx2) = tokio::sync::oneshot::channel::<()>();
        let handle2 = tokio::spawn(async move {
            async_bot
                .serve_webhook_listener(listener2, async move {
                    let _ = rx2.await;
                })
                .await
        });
        let start = tokio::time::Instant::now();
        let res = http
            .post(format!("http://{addr2}/webhook"))
            .json(&TestMessage::new("!slow").into_raw_event(801))
            .send()
            .await?;
        assert_eq!(res.status().as_u16(), 200);
        assert!(start.elapsed() < Duration::from_millis(100));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while server.recorded_replies().is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(server.drain_replies()[0].as_text(), Some("async-done"));
        let _ = tx2.send(());
        handle2.await.unwrap()?;
        Ok(())
    }

    #[tokio::test]
    async fn test_multiprefix_nested_groups_validate_middleware_reply_invalid_input_and_hooks()
    -> Result<()> {
        // 1. Multi-prefix: `.prefixes(["!", "/"])` + `Command::new("!ping")` must NOT generate `/!ping`
        let mp_bot = Bot::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .prefixes(["!", "/"])
            .on_command("!ping", |ctx| async move {
                ctx.reply("bang-ping").await?;
                Ok(())
            })
            .on_command("/status", |ctx| async move {
                ctx.reply("slash-status").await?;
                Ok(())
            })
            .on_command("echo", |ctx| async move {
                ctx.reply("both").await?;
                Ok(())
            })
            .with_help("/help");
        let manifest = mp_bot.manifest();
        assert_eq!(manifest.commands[0].effective_triggers, vec!["!ping"]);
        assert_eq!(manifest.commands[1].effective_triggers, vec!["/status"]);
        assert_eq!(
            manifest.commands[2].effective_triggers,
            vec!["!echo", "/echo"]
        );
        let infos = mp_bot.command_infos();
        assert_eq!(infos[0].name, "!ping");
        assert_eq!(infos[1].name, "/status");
        assert_eq!(infos[2].name, "!echo");
        assert_eq!(infos[3].name, "/help");

        let mp_app = TestApp::new(mp_bot).await?;
        assert_eq!(
            mp_app.send_message("!ping").await?.texts(),
            vec!["bang-ping"]
        );
        assert!(mp_app.send_message("/!ping").await?.is_empty());
        assert_eq!(
            mp_app.send_message("/status").await?.texts(),
            vec!["slash-status"]
        );
        assert!(mp_app.send_message("!/status").await?.is_empty());

        // 2. Strict `validate()` checks
        // Mixed case-sensitive + case_insensitive collision
        let mixed_ci = Bot::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .prefix("!")
            .command(Command::new("Ping", |_| async { Ok(()) }))
            .command(Command::new("ping", |_| async { Ok(()) }).case_insensitive());
        assert!(mixed_ci.validate().is_err());

        // Whitespace in prefix / command / alias
        let ws_prefix = Bot::builder("127.0.0.1:3000")?.in_memory_kv()?.prefix("! ");
        assert!(ws_prefix.validate().is_err());
        let ws_cmd = Bot::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .on_command("bad cmd", |_| async { Ok(()) });
        assert!(ws_cmd.validate().is_err());

        // Empty Command::group (no subcommands and no fallback)
        let empty_group = Bot::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .command(Command::group("empty"));
        assert!(empty_group.validate().is_err());

        // 3. Recursive nested subcommand groups + manifest + trigger_ready + run_scheduled_job
        let mw_observed_ok = Arc::new(Mutex::new(Vec::<bool>::new()));
        let mw_obs_c = mw_observed_ok.clone();
        let on_error_count = Arc::new(AtomicUsize::new(0));
        let on_error_c = on_error_count.clone();
        let job_runs = Arc::new(AtomicUsize::new(0));
        let job_runs_c = job_runs.clone();

        let feeds = Arc::new(AtomicUsize::new(0));
        let self_msgs = Arc::new(AtomicUsize::new(0));
        let trait_errs = Arc::new(AtomicUsize::new(0));
        let ready_calls = Arc::new(AtomicUsize::new(0));

        let nested_bot = Bot::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .prefix("!")
            .reply_on_invalid_input(true)
            .event_handler(FullTraitHandler {
                feeds: feeds.clone(),
                self_msgs: self_msgs.clone(),
                errors: trait_errs.clone(),
                ready_calls: ready_calls.clone(),
            })
            .middleware(Middleware::new("obs", move |ctx, next| {
                let obs = mw_obs_c.clone();
                async move {
                    if ctx.text() == "!mwfail" {
                        return Err(Error::msg("mw-boom"));
                    }
                    let res = next.run(ctx).await;
                    obs.lock().unwrap().push(res.is_ok());
                    res
                }
            }))
            .command(
                Command::group("admin").subcommand(Command::group("user").subcommand(
                    Command::new("ban", |ctx| async move {
                        let mut args = ctx.args();
                        let target: i64 = args.require("uid")?;
                        ctx.reply(format!("banned:{target}:{}", ctx.command()))
                            .await?;
                        Ok(())
                    }),
                )),
            )
            .every("daily", Duration::from_secs(3600), move |_app| {
                let j = job_runs_c.clone();
                async move {
                    j.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }
            })
            .on_error(move |_err| {
                let c = on_error_c.clone();
                async move {
                    c.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }
            });

        nested_bot.validate()?;
        let nested_manifest = nested_bot.manifest();
        assert_eq!(nested_manifest.commands[0].subcommands[0].name, "user");
        assert_eq!(
            nested_manifest.commands[0].subcommands[0].subcommands[0].name,
            "ban"
        );

        let app = TestApp::new(nested_bot).await?;
        // Nested group dispatch
        assert_eq!(
            app.send_message("!admin user ban 77").await?.texts(),
            vec!["banned:77:!admin user ban"]
        );
        // `reply_on_invalid_input(true)` replies automatically on missing arg & global middleware sees ok=false!
        let bad_reply = app.send_message("!admin user ban").await?;
        assert_eq!(
            bad_reply.texts(),
            vec!["필수 인자 `<uid>`가 누락되었습니다."]
        );
        // Global middleware error is routed to `on_error` + `EventHandler::on_error`!
        assert!(app.send_message("!mwfail").await?.is_empty());

        // EventHandler on_feed & on_self_message
        app.send(TestMessage::new("feed").origin("FEED")).await?;
        app.send(TestMessage::new("mine").origin("POST")).await?;
        assert_eq!(feeds.load(Ordering::Relaxed), 1);
        assert_eq!(self_msgs.load(Ordering::Relaxed), 1);

        // Middleware observed [true (!admin user ban 77), false (!admin user ban), true (FEED), true (POST)]
        assert_eq!(
            *mw_observed_ok.lock().unwrap(),
            vec![true, false, true, true]
        );
        // Exactly 2 errors emitted (!admin user ban InvalidInput + !mwfail middleware error), never double-emitted!
        assert_eq!(on_error_count.load(Ordering::Relaxed), 2);
        assert_eq!(trait_errs.load(Ordering::Relaxed), 2);

        // Deterministic trigger_ready & run_scheduled_job
        app.bot().trigger_ready().await?;
        assert_eq!(ready_calls.load(Ordering::Relaxed), 1);
        assert!(app.bot().run_scheduled_job("daily").await?);
        assert!(!app.bot().run_scheduled_job("nonexistent").await?);
        assert_eq!(job_runs.load(Ordering::Relaxed), 1);

        Ok(())
    }
}
