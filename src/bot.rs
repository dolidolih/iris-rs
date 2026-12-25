//! Main [`Bot`] (also aliased as [`Client`]) runtime.
//!
//! Combines modern Discord bot framework ergonomics (`serenity` / `poise` / `axum` style):
//! - Composable [`Router`]s, subcommand groups, prefix configuration, and auto-help
//! - Async [`Middleware`] layers and declarative [`Guard`] / [`crate::Check`] pre-checks
//! - Optional Serenity-style [`EventHandler`] trait alongside functional closures
//! - Interactive `ctx.wait_for_*` / `ctx.ask` collectors backed by an internal broadcast bus
//! - Concurrent WebSocket event loop with auto-reconnect, scheduled jobs, and graceful shutdown

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, broadcast, mpsc};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::api::IrisApi;
use crate::command::{
    ChatHandlerFn, Command, EventSubscription, MessageMatcher, RoutedCommand, Router,
    TriggerHandler, format_default_help, into_chat_handler,
};
use crate::endpoint::IrisEndpoint;
use crate::error::{Error, Result};
use crate::guard::{BoxFuture, Guard, GuardOutcome};
use crate::kv::KvStore;
use crate::middleware::{Middleware, Next};
use crate::models::{
    AppContext, ChatContext, CommandInfo, ErrorContext, EventKind, ExclusiveWaiters, RawIrisEvent,
    StateMap,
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
}

#[derive(Clone)]
struct ScheduledJob {
    name: String,
    interval: Duration,
    run_immediately: bool,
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
    scheduled_jobs: Vec<ScheduledJob>,
    max_concurrency: usize,
    reconnect_delay: Duration,
    max_reconnect_delay: Duration,
    shutdown_timeout: Duration,
    auto_fetch_long_message: bool,
    allow_self_commands: bool,
    enable_extension_on_connect: bool,
    help_triggers: Vec<String>,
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
            scheduled_jobs: Vec::new(),
            max_concurrency: 64,
            reconnect_delay: Duration::from_secs(3),
            max_reconnect_delay: Duration::from_secs(60),
            shutdown_timeout: Duration::from_secs(10),
            auto_fetch_long_message: true,
            allow_self_commands: false,
            enable_extension_on_connect: false,
            help_triggers: Vec::new(),
        }
    }

    /// Discord (`serenity` / `poise`) style alias for [`Bot::new`].
    pub fn builder(iris_url: &str) -> Result<Self> {
        Self::new(iris_url)
    }

    /// Create a `Bot` reading `IRIS_URL` from the environment (falling back to `"127.0.0.1:3000"`).
    pub fn from_env() -> Result<Self> {
        let url = std::env::var("IRIS_URL").unwrap_or_else(|_| "127.0.0.1:3000".to_owned());
        Self::new(&url)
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

    /// Add a default command prefix (e.g. `.prefix("!")`).
    ///
    /// Commands registered without this prefix (like `Command::new("ping", ...)`)
    /// automatically match `"!ping"` (and will NOT match bare `"ping"`). Commands
    /// that already include the prefix (`Command::new("!ping", ...)`) also match
    /// `"!ping"` without doubling.
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefixes.push(prefix.into());
        self
    }

    /// Add multiple command prefixes (e.g. `.prefixes(["!", "/"])`).
    pub fn prefixes<I, S>(mut self, prefixes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.prefixes.extend(prefixes.into_iter().map(Into::into));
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
        self
    }

    /// Configure the HTTP request timeout for [`IrisApi`] calls (default: 30s).
    pub fn http_timeout(mut self, timeout: Duration) -> Self {
        self.api = self.api.with_timeout(timeout);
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

    /// Whether to automatically download full text from KakaoTalk CDN for messages >= 3900 chars (default: `true`).
    pub fn auto_fetch_long_message(mut self, enabled: bool) -> Self {
        self.auto_fetch_long_message = enabled;
        self
    }

    /// Whether commands can also trigger on `EventKind::SelfMessage` (`origin == "WRITE"`, default: `false`).
    pub fn allow_self_commands(mut self, allow: bool) -> Self {
        self.allow_self_commands = allow;
        self
    }

    /// Automatically call `POST /config/extension {enable: true}` when connecting to Iris.
    pub fn enable_extension_on_connect(mut self, enable: bool) -> Self {
        self.enable_extension_on_connect = enable;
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
        self
    }

    // ── Router, Command, Event & Trait Handler Registration ────────────────────

    /// Mount a composable [`Router`] (`axum::Router` / Discord Cog style).
    pub fn merge(mut self, router: Router) -> Self {
        let (cmds, triggers, events) = router.into_flattened();
        self.commands.extend(cmds);
        self.triggers.extend(triggers);
        self.events.extend(events);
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
            guards: Vec::new(),
            middlewares: Vec::new(),
            command,
        });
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

    /// Register a top-level regex trigger.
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

    /// Triggered on bot's own saved messages (`origin == "WRITE"`).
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

    /// Schedule a periodic background task (e.g. reminders, feed polling, daily briefings).
    pub fn every<F, Fut>(mut self, name: impl Into<String>, interval: Duration, handler: F) -> Self
    where
        F: Fn(AppContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.scheduled_jobs.push(ScheduledJob {
            name: name.into(),
            interval,
            run_immediately: false,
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
            interval,
            run_immediately: true,
            handler: Arc::new(move |app| Box::pin(handler(app))),
        });
        self
    }

    // ── Runtime & Dispatch ─────────────────────────────────────────────────────

    /// Build a snapshot of [`CommandInfo`] for help generation and introspection.
    pub fn command_infos(&self) -> Vec<CommandInfo> {
        let default_prefix = self.prefixes.first().map(String::as_str);
        let mut list: Vec<CommandInfo> = self
            .commands
            .iter()
            .map(|c| c.command.to_info(c.group.as_deref(), default_prefix))
            .collect();
        if let Some((first, rest)) = self.help_triggers.split_first() {
            let fmt_name = |raw: &str| match default_prefix {
                Some(p) if !p.is_empty() && !raw.starts_with(p) => format!("{p}{raw}"),
                _ => raw.to_owned(),
            };
            list.push(CommandInfo {
                name: fmt_name(first),
                aliases: rest.iter().map(|s| fmt_name(s)).collect(),
                description: Some("사용 가능한 명령어 목록을 표시합니다".into()),
                usage: Some(fmt_name(first)),
                group: None,
                subcommands: Vec::new(),
                hidden: false,
            });
        }
        list
    }

    /// Validate bot configuration before startup, returning an error if duplicate command/alias
    /// triggers, duplicate subcommands, or invalid scheduled job intervals are detected.
    pub fn validate(&self) -> Result<()> {
        let mut conflicts = Vec::new();
        let mut seen_triggers: HashMap<String, String> = HashMap::new();

        for reg in &self.commands {
            let label = match &reg.group {
                Some(g) => format!("{g}::{}", reg.command.name),
                None => reg.command.name.clone(),
            };
            let mut local_seen = HashSet::new();
            for trig in reg.command.effective_triggers(&self.prefixes) {
                let norm = if reg.command.case_insensitive {
                    trig.to_ascii_lowercase()
                } else {
                    trig.clone()
                };
                if !local_seen.insert(norm.clone()) {
                    continue;
                }
                if let Some(prev) = seen_triggers.get(&norm) {
                    conflicts.push(format!(
                        "duplicate command trigger '{trig}' (registered by both '{prev}' and '{label}')"
                    ));
                } else {
                    seen_triggers.insert(norm, label.clone());
                }
            }

            // Check duplicate subcommands inside groups.
            let mut sub_seen: HashMap<String, String> = HashMap::new();
            for sub in &reg.command.subcommands {
                let sub_names = std::iter::once(sub.name.as_str())
                    .chain(sub.aliases.iter().map(String::as_str));
                for sn in sub_names {
                    let norm = if sub.case_insensitive {
                        sn.to_ascii_lowercase()
                    } else {
                        sn.to_owned()
                    };
                    if let Some(prev) = sub_seen.get(&norm) {
                        conflicts.push(format!(
                            "duplicate subcommand '{sn}' in group '{}' ('{prev}' vs '{}')",
                            reg.command.name, sub.name
                        ));
                    } else {
                        sub_seen.insert(norm, sub.name.clone());
                    }
                }
            }
        }

        // Check help trigger collisions against registered commands.
        let has_prefixes = self.prefixes.iter().any(|p| !p.is_empty());
        for help in &self.help_triggers {
            let help_has_prefix = self
                .prefixes
                .iter()
                .any(|p| !p.is_empty() && help.starts_with(p.as_str()));
            let mut help_tokens = Vec::new();
            if !has_prefixes || help_has_prefix {
                help_tokens.push(help.clone());
            }
            for prefix in &self.prefixes {
                if !prefix.is_empty() && !help.starts_with(prefix.as_str()) {
                    help_tokens.push(format!("{prefix}{help}"));
                }
            }
            for tok in help_tokens {
                if let Some(prev) = seen_triggers.get(&tok) {
                    conflicts.push(format!(
                        "help trigger '{tok}' collides with command '{prev}'"
                    ));
                }
            }
        }

        for job in &self.scheduled_jobs {
            if job.interval.is_zero() {
                conflicts.push(format!(
                    "scheduled job '{}' has Duration::ZERO interval",
                    job.name
                ));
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
    /// commands, subcommands, guards, triggers, events, and scheduled jobs.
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
                    .map(|s| SubcommandManifest {
                        name: s.name.clone(),
                        aliases: s.aliases.clone(),
                        description: s.description.clone(),
                        usage: s.usage.clone(),
                        guards: s.guards.iter().map(|g| g.name().to_owned()).collect(),
                        hidden: s.hidden,
                    })
                    .collect();
                CommandManifest {
                    name: reg.command.name.clone(),
                    aliases: reg.command.aliases.clone(),
                    effective_triggers: reg.command.effective_triggers(&self.prefixes),
                    description: reg.command.description.clone(),
                    usage: reg.command.usage.clone(),
                    group: reg.group.clone(),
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
        let raw_id = self.bot_id.load(Ordering::Relaxed);
        let bot_id = if raw_id > 0 { Some(raw_id) } else { None };
        AppContext::new(
            self.api.clone(),
            self.kv_store().clone(),
            self.state.clone(),
            bot_id,
            Arc::new(self.command_infos()),
            self.event_bus.clone(),
            self.exclusive_waiters.clone(),
            self.auto_fetch_long_message,
            self.allow_self_commands,
        )
    }

    /// Explicitly set the bot user ID (used by `TestApp` or webhook runners).
    pub fn set_bot_id(&self, bot_id: i64) {
        self.bot_id.store(bot_id, Ordering::Relaxed);
    }

    /// Connect to Iris `/ws` and process events until Ctrl-C (`SIGINT`) or `SIGTERM`.
    pub async fn run(&self) -> Result<()> {
        self.run_until(shutdown_signal()).await
    }

    /// Connect to Iris `/ws` and process events until `shutdown` resolves.
    pub async fn run_until(&self, shutdown: impl Future<Output = ()> + Send) -> Result<()> {
        // Initialize KV eagerly on startup so DB path/permission issues surface cleanly as Err.
        self.ensure_kv()?;
        if let Err(err) = self.validate() {
            tracing::warn!(%err, "bot configuration warning");
        }

        let sem = Arc::new(Semaphore::new(self.max_concurrency));
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);

        // Bounded queue + dispatcher task provides real backpressure (acquiring permits BEFORE
        // spawning) while keeping WebSocket Ping/Pong responsive and draining in-flight tasks on exit.
        let queue_cap = (self.max_concurrency.saturating_mul(4)).max(16);
        let (event_tx, mut event_rx) = mpsc::channel::<RawIrisEvent>(queue_cap);
        let dispatcher_bot = self.clone();
        let dispatcher_sem = sem.clone();
        let dispatcher_handle = tokio::spawn(async move {
            let mut in_flight: JoinSet<()> = JoinSet::new();
            while let Some(raw_event) = event_rx.recv().await {
                // Reap any already-completed tasks so JoinSet does not accumulate metadata.
                while in_flight.try_join_next().is_some() {}

                let Ok(permit) = dispatcher_sem.clone().acquire_owned().await else {
                    break;
                };
                let bot = dispatcher_bot.clone();
                in_flight.spawn(async move {
                    let _permit = permit;
                    if let Err(err) = bot.handle_raw_event(raw_event).await {
                        tracing::error!(%err, "failed to process Iris event");
                    }
                });
            }
            while in_flight.join_next().await.is_some() {}
        });

        // Spawn scheduled background jobs.
        let mut bg_handles = Vec::with_capacity(self.scheduled_jobs.len());
        for job in &self.scheduled_jobs {
            let bot = self.clone();
            let job = job.clone();
            let mut job_stop = stop_tx.subscribe();
            bg_handles.push(tokio::spawn(async move {
                let interval = if job.interval.is_zero() {
                    tracing::warn!(
                        job = %job.name,
                        "scheduled job interval was Duration::ZERO; clamping to 1ms"
                    );
                    Duration::from_millis(1)
                } else {
                    job.interval
                };
                let mut ticker = tokio::time::interval(interval);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                if !job.run_immediately {
                    ticker.tick().await;
                }
                loop {
                    tokio::select! {
                        _ = job_stop.changed() => break,
                        _ = ticker.tick() => {
                            let app = bot.app_context();
                            if let Err(err) = (job.handler)(app).await {
                                bot.emit_error("scheduler", &job.name, err, None).await;
                            }
                        }
                    }
                }
            }));
        }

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
                res = tokio_tungstenite::connect_async(&ws_url) => res,
            };

            match connect_res {
                Ok((ws_stream, _)) => {
                    reconnect_attempt = 0;
                    tracing::info!(%ws_url, "connected to Iris WebSocket");
                    match self.api.get_config().await {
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

                    if self.enable_extension_on_connect
                        && let Err(err) = self.api.set_extension_enabled(true).await
                    {
                        tracing::warn!(%err, "failed to enable Iris extension metadata");
                    }

                    if !has_connected_once {
                        has_connected_once = true;
                        for ready in &self.ready_handlers {
                            let app = self.app_context();
                            if let Err(err) = ready(app).await {
                                self.emit_error("ready", "on_ready", err, None).await;
                            }
                        }
                        for handler in &self.trait_handlers {
                            let app = self.app_context();
                            if let Err(err) = handler.on_ready(app).await {
                                self.emit_error("ready", "EventHandler::on_ready", err, None)
                                    .await;
                            }
                        }
                    } else {
                        for recon in &self.reconnect_handlers {
                            let app = self.app_context();
                            if let Err(err) = recon(app).await {
                                self.emit_error("reconnect", "on_reconnect", err, None)
                                    .await;
                            }
                        }
                        for handler in &self.trait_handlers {
                            let app = self.app_context();
                            if let Err(err) = handler.on_reconnect(app).await {
                                self.emit_error(
                                    "reconnect",
                                    "EventHandler::on_reconnect",
                                    err,
                                    None,
                                )
                                .await;
                            }
                        }
                    }

                    let (mut write, mut read) = ws_stream.split();
                    loop {
                        let next_msg = tokio::select! {
                            _ = &mut shutdown => {
                                let _ = stop_tx.send(true);
                                let _ = write.send(WsMessage::Close(None)).await;
                                break;
                            }
                            msg = read.next() => msg,
                        };

                        match next_msg {
                            Some(Ok(WsMessage::Text(text))) => {
                                match serde_json::from_str::<RawIrisEvent>(&text) {
                                    Ok(raw_event) => {
                                        tokio::select! {
                                            _ = &mut shutdown => {
                                                let _ = stop_tx.send(true);
                                                let _ = write.send(WsMessage::Close(None)).await;
                                                break;
                                            }
                                            sent = event_tx.send(raw_event) => {
                                                if sent.is_err() {
                                                    break;
                                                }
                                            }
                                        }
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
                                if let Err(err) = write.send(WsMessage::Pong(payload)).await {
                                    tracing::warn!(%err, "failed to send WebSocket Pong");
                                    break;
                                }
                            }
                            Some(Ok(WsMessage::Pong(_))) => {}
                            Some(Ok(WsMessage::Close(frame))) => {
                                tracing::warn!(?frame, "Iris WebSocket closed by server");
                                break;
                            }
                            Some(Ok(WsMessage::Binary(_))) | Some(Ok(WsMessage::Frame(_))) => {}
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

        // Graceful shutdown: stop producers and drain in-flight handlers & scheduled jobs.
        let _ = stop_tx.send(true);
        drop(event_tx);

        let drain_timeout = self.shutdown_timeout;
        let drain_fut = async {
            let _ = dispatcher_handle.await;
            for handle in bg_handles {
                let _ = handle.await;
            }
        };
        if tokio::time::timeout(drain_timeout, drain_fut)
            .await
            .is_err()
        {
            tracing::warn!(
                secs = drain_timeout.as_secs_f32(),
                "shutdown drain timed out; exiting"
            );
        }

        tracing::info!("Iris bot shut down cleanly");
        Ok(())
    }

    // ── Webhook Adapter ────────────────────────────────────────────────────────

    /// Parse a raw Iris webhook HTTP JSON payload and dispatch it through the bot pipeline.
    ///
    /// Useful when embedding `iris-rs` inside an existing web server (`axum`, `actix-web`, etc.).
    pub async fn handle_webhook_json(&self, body: &[u8]) -> Result<()> {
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
        self.ensure_kv()?;
        if let Err(err) = self.validate() {
            tracing::warn!(%err, "bot configuration warning");
        }
        if let Ok(cfg) = self.api.get_config().await
            && cfg.bot_id > 0
        {
            self.bot_id.store(cfg.bot_id, Ordering::Relaxed);
        }

        let sem = Arc::new(Semaphore::new(self.max_concurrency));
        let mut in_flight: JoinSet<()> = JoinSet::new();
        tokio::pin!(shutdown);

        tracing::info!(
            addr = %listener.local_addr().map(|a| a.to_string()).unwrap_or_default(),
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
                    let Ok(permit) = sem.clone().acquire_owned().await else {
                        break;
                    };
                    let bot = self.clone();
                    in_flight.spawn(async move {
                        let _permit = permit;
                        if let Err(err) = handle_webhook_conn(stream, bot).await {
                            tracing::debug!(%err, "webhook connection error");
                        }
                    });
                }
                Err(err) => {
                    tracing::error!(%err, "webhook accept error");
                }
            }
        }

        let drain_timeout = self.shutdown_timeout;
        let _ = tokio::time::timeout(drain_timeout, async {
            while in_flight.join_next().await.is_some() {}
        })
        .await;
        Ok(())
    }

    /// Process a single [`RawIrisEvent`] deterministically (awaiting all matching handlers).
    pub async fn handle_raw_event(&self, raw_event: RawIrisEvent) -> Result<()> {
        let ctx = ChatContext::from_raw_event(
            raw_event,
            self.app_context(),
            self.auto_fetch_long_message,
        )
        .await?;
        self.dispatch_context(ctx).await
    }

    /// Dispatch a constructed [`ChatContext`] through global middleware, global guards,
    /// interactive collectors, event listeners, commands, subcommands, and triggers.
    pub async fn dispatch_context(&self, ctx: ChatContext) -> Result<()> {
        if self.global_middlewares.is_empty() {
            return self.dispatch_inner(ctx).await;
        }

        let bot = self.clone();
        let next = Next::new(self.global_middlewares.clone().into(), move |c| {
            let bot = bot.clone();
            async move { bot.dispatch_inner(c).await }
        });
        next.run(ctx).await
    }

    async fn dispatch_inner(&self, ctx: ChatContext) -> Result<()> {
        // 1. Global guards run BEFORE collectors so banned/filtered users never wake prompts.
        if !self.run_guards(&self.global_guards, &ctx).await? {
            return Ok(());
        }

        // 2. Exclusive consuming waiters (e.g. `ctx.ask`) intercept answers so normal
        //    commands/triggers do not double-reply.
        if self.exclusive_waiters.try_deliver(&ctx) {
            return Ok(());
        }

        // 3. Passive broadcast bus for non-consuming `wait_for_*` listeners.
        let _ = self.event_bus.send(ctx.clone());

        // 4. Always fire `chat` event handlers
        self.dispatch_event_kind(EventKind::Chat, &ctx).await;

        // 5. Fire origin-specific event handlers + trait EventHandlers
        self.dispatch_event_kind(ctx.event, &ctx).await;
        self.dispatch_trait_handlers(&ctx).await;

        // 6. Fire commands, subcommands, auto-help, and triggers
        let should_dispatch_commands = ctx.event == EventKind::Message
            || (self.allow_self_commands && ctx.event == EventKind::SelfMessage);

        if should_dispatch_commands {
            if self.matches_help_trigger(ctx.command()) {
                let help_text = format_default_help(ctx.app.commands());
                if let Err(err) = ctx.reply(help_text).await {
                    self.emit_error("command", ctx.command(), err, Some(ctx.clone()))
                        .await;
                }
            }

            for reg in &self.commands {
                if !reg.command.matches_root(ctx.command(), &self.prefixes) {
                    continue;
                }
                self.dispatch_command(reg, &ctx).await;
            }

            for trigger in &self.triggers {
                if !trigger.matcher.matches(ctx.text()) {
                    continue;
                }
                if !self
                    .run_guards(&trigger.guards, &ctx)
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
                    ctx.clone(),
                )
                .await;
            }
        }

        Ok(())
    }

    fn matches_help_trigger(&self, token: &str) -> bool {
        let has_prefixes = self.prefixes.iter().any(|p| !p.is_empty());
        for trigger in &self.help_triggers {
            let trigger_has_prefix = self
                .prefixes
                .iter()
                .any(|p| !p.is_empty() && trigger.starts_with(p.as_str()));

            if (!has_prefixes || trigger_has_prefix) && token == trigger {
                return true;
            }
            for prefix in &self.prefixes {
                if !prefix.is_empty()
                    && !trigger.starts_with(prefix.as_str())
                    && let Some(rest) = token.strip_prefix(prefix.as_str())
                    && rest == trigger
                {
                    return true;
                }
            }
        }
        false
    }

    async fn dispatch_command(&self, reg: &RoutedCommand, ctx: &ChatContext) {
        let mut base_mw = reg.middlewares.clone();
        base_mw.extend(reg.command.middlewares.iter().cloned());

        // Subcommand group resolution
        if !reg.command.subcommands.is_empty() {
            let param_str = ctx.param().unwrap_or("").trim();
            if !param_str.is_empty() {
                let (sub_token, sub_rest) = match param_str.split_once(char::is_whitespace) {
                    Some((first, rest)) => (first, Some(rest.trim_start().to_owned())),
                    None => (param_str, None),
                };
                if let Some(sub) = reg
                    .command
                    .subcommands
                    .iter()
                    .find(|s| s.matches_subcommand(sub_token))
                {
                    let sub_ctx = ctx.for_subcommand(&sub.name, sub_rest);
                    // Evaluate router + root + subcommand guards atomically in two phases so
                    // an earlier cooldown is NOT consumed if a subcommand guard denies.
                    if !self
                        .run_guard_stages(&[
                            (&reg.guards, ctx),
                            (&reg.command.guards, ctx),
                            (&sub.guards, &sub_ctx),
                        ])
                        .await
                        .unwrap_or(false)
                    {
                        return;
                    }
                    base_mw.extend(sub.middlewares.iter().cloned());
                    if let Some(ref handler) = sub.handler {
                        let label = format!("{} {}", reg.command.name, sub.name);
                        self.invoke_with_middleware("command", &label, &base_mw, handler, sub_ctx)
                            .await;
                    }
                    return;
                }
            }

            if !self
                .run_guard_stages(&[(&reg.guards, ctx), (&reg.command.guards, ctx)])
                .await
                .unwrap_or(false)
            {
                return;
            }

            // No subcommand matched: run fallback if configured, otherwise print group usage.
            if let Some(ref fallback) = reg.command.handler {
                self.invoke_with_middleware(
                    "command",
                    &reg.command.name,
                    &base_mw,
                    fallback,
                    ctx.clone(),
                )
                .await;
            } else {
                let usage = reg.command.format_group_usage(ctx.command());
                if let Err(err) = ctx.reply(usage).await {
                    self.emit_error("command", &reg.command.name, err, Some(ctx.clone()))
                        .await;
                }
            }
            return;
        }

        if !self
            .run_guard_stages(&[(&reg.guards, ctx), (&reg.command.guards, ctx)])
            .await
            .unwrap_or(false)
        {
            return;
        }

        if let Some(ref handler) = reg.command.handler {
            self.invoke_with_middleware(
                "command",
                &reg.command.name,
                &base_mw,
                handler,
                ctx.clone(),
            )
            .await;
        }
    }

    async fn dispatch_event_kind(&self, kind: EventKind, ctx: &ChatContext) {
        for sub in &self.events {
            if sub.kind != kind {
                continue;
            }
            if !self.run_guards(&sub.guards, ctx).await.unwrap_or(false) {
                continue;
            }
            self.invoke_with_middleware(
                kind.as_str(),
                &sub.label,
                &sub.middlewares,
                &sub.handler,
                ctx.clone(),
            )
            .await;
        }
    }

    async fn dispatch_trait_handlers(&self, ctx: &ChatContext) {
        for handler in &self.trait_handlers {
            if let Err(err) = handler.on_chat(ctx.clone()).await {
                self.emit_error("chat", "EventHandler::on_chat", err, Some(ctx.clone()))
                    .await;
            }
            let res = match ctx.event {
                EventKind::Message => handler.on_message(ctx.clone()).await,
                EventKind::NewMember => handler.on_new_member(ctx.clone()).await,
                EventKind::DelMember => handler.on_del_member(ctx.clone()).await,
                EventKind::Deleted => handler.on_deleted(ctx.clone()).await,
                _ => Ok(()),
            };
            if let Err(err) = res {
                self.emit_error(ctx.event.as_str(), "EventHandler", err, Some(ctx.clone()))
                    .await;
            }
        }
    }

    async fn run_guards(&self, guards: &[Guard], ctx: &ChatContext) -> Result<bool> {
        self.run_guard_stages(&[(guards, ctx)]).await
    }

    /// Two-phase guard pipeline: check every guard across all stages without side effects,
    /// then commit stateful guards (such as cooldowns) only if every check passed.
    async fn run_guard_stages(&self, stages: &[(&[Guard], &ChatContext)]) -> Result<bool> {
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
                        self.emit_error("guard", guard.name(), err, Some((*ctx).clone()))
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
                        self.emit_error("guard", guard.name(), err, Some((*ctx).clone()))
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
    ) {
        let res = if middlewares.is_empty() {
            handler(ctx.clone()).await
        } else {
            let h = handler.clone();
            let next = Next::new(middlewares.to_vec().into(), move |c| h(c));
            next.run(ctx.clone()).await
        };

        if let Err(err) = res {
            self.emit_error(event, label, err, Some(ctx)).await;
        }
    }

    async fn emit_error(
        &self,
        event: &str,
        handler: &str,
        error: Error,
        chat: Option<ChatContext>,
    ) {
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

async fn handle_webhook_conn(mut stream: TcpStream, bot: Bot) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 2048];

    let header_end = loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        if buf.len() > 65536 {
            write_http_json(&mut stream, 431, &json!({"error": "headers too large"})).await?;
            return Ok(());
        }
    };

    let header_str = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_str.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("GET");
    let target = parts.next().unwrap_or("/");

    let mut content_length: usize = 0;
    for line in lines {
        if let Some((k, v)) = line.split_once(':')
            && k.eq_ignore_ascii_case("content-length")
        {
            content_length = v.trim().parse().unwrap_or(0);
        }
    }

    if method == "GET" && (target == "/health" || target == "/") {
        write_http_json(&mut stream, 200, &json!({"status": "ok"})).await?;
        return Ok(());
    }

    if method != "POST" {
        write_http_json(&mut stream, 405, &json!({"error": "method not allowed"})).await?;
        return Ok(());
    }

    if content_length > MAX_WEBHOOK_BODY_BYTES {
        write_http_json(&mut stream, 413, &json!({"error": "payload too large"})).await?;
        return Ok(());
    }

    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_length);

    match bot.handle_webhook_json(&body).await {
        Ok(()) => write_http_json(&mut stream, 200, &json!({"success": true})).await?,
        Err(err) => {
            tracing::warn!(%err, "failed to handle Iris webhook payload");
            write_http_json(
                &mut stream,
                400,
                &json!({"success": false, "error": err.to_string()}),
            )
            .await?;
        }
    }
    Ok(())
}

async fn write_http_json(stream: &mut TcpStream, status: u16, body: &Value) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        405 => "Method Not Allowed",
        413 => "Payload Too Large",
        431 => "Request Header Fields Too Large",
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
