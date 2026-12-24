//! Main [`Bot`] (also aliased as [`Client`]) runtime.
//!
//! Combines modern Discord bot framework ergonomics (`serenity` / `poise` / `axum` style):
//! - Composable [`Router`]s, subcommand groups, prefix configuration, and auto-help
//! - Async [`Middleware`] layers and declarative [`Guard`] / [`crate::Check`] pre-checks
//! - Optional Serenity-style [`EventHandler`] trait alongside functional closures
//! - Interactive `ctx.wait_for_*` / `ctx.ask` collectors backed by an internal broadcast bus
//! - Concurrent WebSocket event loop with auto-reconnect, scheduled jobs, and graceful shutdown

use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use tokio::sync::{broadcast, Semaphore};
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::api::IrisApi;
use crate::command::{
    format_default_help, into_chat_handler, ChatHandlerFn, Command, EventSubscription,
    MessageMatcher, RoutedCommand, Router, TriggerHandler,
};
use crate::endpoint::IrisEndpoint;
use crate::error::{Error, Result};
use crate::guard::{BoxFuture, Guard, GuardOutcome};
use crate::kv::KvStore;
use crate::middleware::{Middleware, Next};
use crate::models::{
    AppContext, ChatContext, CommandInfo, ErrorContext, EventKind, RawIrisEvent, StateMap,
};

type ErrorHandlerFn = Arc<dyn Fn(ErrorContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;
type ReadyHandlerFn = Arc<dyn Fn(AppContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;
type ScheduledHandlerFn = Arc<dyn Fn(AppContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// Optional Serenity-style trait for struct-based event handling.
///
/// Implement only the callbacks you need and register via `Bot::event_handler(MyHandler)`.
pub trait EventHandler: Send + Sync + 'static {
    /// Fired when the WebSocket connects and `/config` is fetched.
    fn on_ready(&self, _app: AppContext) -> BoxFuture<'_, Result<()>> {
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
    kv: KvStore,
    state: StateMap,
    bot_id: Arc<AtomicI64>,
    event_bus: broadcast::Sender<ChatContext>,
    prefixes: Vec<String>,
    global_guards: Vec<Guard>,
    global_middlewares: Vec<Middleware>,
    commands: Vec<RoutedCommand>,
    triggers: Vec<TriggerHandler>,
    events: Vec<EventSubscription>,
    trait_handlers: Vec<Arc<dyn EventHandler>>,
    error_handlers: Vec<ErrorHandlerFn>,
    ready_handlers: Vec<ReadyHandlerFn>,
    scheduled_jobs: Vec<ScheduledJob>,
    max_concurrency: usize,
    reconnect_delay: Duration,
    auto_fetch_long_message: bool,
    allow_self_commands: bool,
    enable_extension_on_connect: bool,
    help_triggers: Vec<String>,
}

impl Bot {
    /// Create a new `Bot` targeting `iris_url` (e.g. `"127.0.0.1:3000"`, `"http://host:3000"`).
    ///
    /// Opens `"iris.db"` in the current working directory (same default as `irispy-client`).
    pub fn new(iris_url: &str) -> Result<Self> {
        let endpoint = IrisEndpoint::parse(iris_url)?;
        let kv = KvStore::open_default()?;
        Ok(Self::with_parts(endpoint, kv))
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
        let api = IrisApi::new(endpoint.clone());
        let (event_bus, _) = broadcast::channel(256);
        Self {
            endpoint,
            api,
            kv,
            state: StateMap::new(),
            bot_id: Arc::new(AtomicI64::new(0)),
            event_bus,
            prefixes: Vec::new(),
            global_guards: Vec::new(),
            global_middlewares: Vec::new(),
            commands: Vec::new(),
            triggers: Vec::new(),
            events: Vec::new(),
            trait_handlers: Vec::new(),
            error_handlers: Vec::new(),
            ready_handlers: Vec::new(),
            scheduled_jobs: Vec::new(),
            max_concurrency: 64,
            reconnect_delay: Duration::from_secs(3),
            auto_fetch_long_message: true,
            allow_self_commands: false,
            enable_extension_on_connect: false,
            help_triggers: Vec::new(),
        }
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

    /// Access the bot's [`KvStore`].
    pub fn kv_store(&self) -> &KvStore {
        &self.kv
    }

    // ── Configuration Builders ─────────────────────────────────────────────────

    /// Add a default command prefix (e.g. `.prefix("!")`).
    ///
    /// Commands registered without this prefix (like `Command::new("ping", ...)`)
    /// automatically match `"!ping"`. Commands that already include the prefix
    /// (`Command::new("!ping", ...)`) also match `"!ping"` without doubling.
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
        self.kv = kv;
        self
    }

    /// Open a SQLite [`KvStore`] at a custom file path.
    pub fn kv_path(mut self, path: impl AsRef<Path>) -> Result<Self> {
        self.kv = KvStore::open(path)?;
        Ok(self)
    }

    /// Use an in-memory [`KvStore`] (no `iris.db` file created).
    pub fn in_memory_kv(mut self) -> Result<Self> {
        self.kv = KvStore::in_memory()?;
        Ok(self)
    }

    /// Override the Iris endpoint (used by `TestApp` or custom deployments).
    pub fn with_endpoint(mut self, endpoint: IrisEndpoint) -> Self {
        self.api = IrisApi::new(endpoint.clone());
        self.endpoint = endpoint;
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

    /// Delay between WebSocket reconnect attempts (default: 3 seconds).
    pub fn reconnect_delay(mut self, delay: Duration) -> Self {
        self.reconnect_delay = delay;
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

    /// Triggered each time the WebSocket connects and fetches `/config`.
    pub fn on_ready<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(AppContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.ready_handlers
            .push(Arc::new(move |app| Box::pin(handler(app))));
        self
    }

    /// Schedule a periodic background task (e.g. reminders, feed polling, daily briefings).
    pub fn every<F, Fut>(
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

    /// Build an [`AppContext`] snapshot with the currently known `bot_id`.
    pub fn app_context(&self) -> AppContext {
        let raw_id = self.bot_id.load(Ordering::Relaxed);
        let bot_id = if raw_id > 0 { Some(raw_id) } else { None };
        AppContext::new(
            self.api.clone(),
            self.kv.clone(),
            self.state.clone(),
            bot_id,
            Arc::new(self.command_infos()),
            self.event_bus.clone(),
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
        let sem = Arc::new(Semaphore::new(self.max_concurrency));
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);

        // Spawn scheduled background jobs.
        let mut bg_handles = Vec::with_capacity(self.scheduled_jobs.len());
        for job in &self.scheduled_jobs {
            let bot = self.clone();
            let job = job.clone();
            let mut job_stop = stop_tx.subscribe();
            bg_handles.push(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(job.interval);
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

                    if self.enable_extension_on_connect {
                        if let Err(err) = self.api.set_extension_enabled(true).await {
                            tracing::warn!(%err, "failed to enable Iris extension metadata");
                        }
                    }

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

                    let (_write, mut read) = ws_stream.split();
                    loop {
                        let next_msg = tokio::select! {
                            _ = &mut shutdown => {
                                let _ = stop_tx.send(true);
                                break;
                            }
                            msg = read.next() => msg,
                        };

                        match next_msg {
                            Some(Ok(WsMessage::Text(text))) => {
                                match serde_json::from_str::<RawIrisEvent>(&text) {
                                    Ok(raw_event) => {
                                        let bot = self.clone();
                                        let sem = sem.clone();
                                        tokio::spawn(async move {
                                            let Ok(_permit) = sem.acquire_owned().await else {
                                                return;
                                            };
                                            if let Err(err) = bot.handle_raw_event(raw_event).await
                                            {
                                                tracing::error!(%err, "failed to process Iris event");
                                            }
                                        });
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
                            Some(Ok(WsMessage::Ping(_))) | Some(Ok(WsMessage::Pong(_))) => {}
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

            tracing::info!(
                secs = self.reconnect_delay.as_secs_f32(),
                "reconnecting to Iris WebSocket"
            );
            tokio::select! {
                _ = &mut shutdown => {
                    let _ = stop_tx.send(true);
                    break;
                }
                _ = stop_rx.changed() => break,
                _ = tokio::time::sleep(self.reconnect_delay) => {}
            }
        }

        let _ = stop_tx.send(true);
        for handle in bg_handles {
            handle.abort();
        }
        tracing::info!("Iris bot shut down cleanly");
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

    /// Dispatch a constructed [`ChatContext`] through broadcast collectors, middleware,
    /// guards, event listeners, commands, subcommands, and triggers.
    pub async fn dispatch_context(&self, ctx: ChatContext) -> Result<()> {
        // Notify any active `wait_for_*` / `ask` collectors first.
        let _ = self.event_bus.send(ctx.clone());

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
        // 1. Global guards
        if !self.run_guards(&self.global_guards, &ctx).await? {
            return Ok(());
        }

        // 2. Always fire `chat` event handlers
        self.dispatch_event_kind(EventKind::Chat, &ctx).await;

        // 3. Fire origin-specific event handlers + trait EventHandlers
        self.dispatch_event_kind(ctx.event, &ctx).await;
        self.dispatch_trait_handlers(&ctx).await;

        // 4. Fire commands, subcommands, auto-help, and triggers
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
                if !self.run_guards(&trigger.guards, &ctx).await.unwrap_or(false) {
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
        for trigger in &self.help_triggers {
            if token == trigger {
                return true;
            }
            for prefix in &self.prefixes {
                if !prefix.is_empty() && !trigger.starts_with(prefix.as_str()) {
                    if let Some(rest) = token.strip_prefix(prefix.as_str()) {
                        if rest == trigger {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }

    async fn dispatch_command(&self, reg: &RoutedCommand, ctx: &ChatContext) {
        // Router-level guards, then root command guards
        if !self.run_guards(&reg.guards, ctx).await.unwrap_or(false) {
            return;
        }
        if !self
            .run_guards(&reg.command.guards, ctx)
            .await
            .unwrap_or(false)
        {
            return;
        }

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
                    if !self
                        .run_guards(&sub.guards, &sub_ctx)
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
                self.emit_error(
                    ctx.event.as_str(),
                    "EventHandler",
                    err,
                    Some(ctx.clone()),
                )
                .await;
            }
        }
    }

    async fn run_guards(&self, guards: &[Guard], ctx: &ChatContext) -> Result<bool> {
        for guard in guards {
            match guard.check(ctx).await {
                Ok(GuardOutcome::Allow) => {}
                Ok(GuardOutcome::Deny(maybe_reply)) => {
                    if let Some(reply_msg) = maybe_reply {
                        if let Err(err) = ctx.reply(reply_msg).await {
                            tracing::error!(%err, guard = guard.name(), "failed to send guard rejection reply");
                        }
                    }
                    return Ok(false);
                }
                Err(err) => {
                    self.emit_error("guard", guard.name(), err, Some(ctx.clone()))
                        .await;
                    return Ok(false);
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
