//! Declarative [`Command`], subcommand groups, and composable [`Router`] (`axum` / Discord Cog style).

use std::future::Future;
use std::sync::Arc;

use regex::Regex;

use crate::error::Result;
use crate::guard::{BoxFuture, Guard};
use crate::middleware::Middleware;
use crate::models::{ChatContext, CommandInfo, EventKind};

/// Type-erased async chat handler.
pub type ChatHandlerFn = Arc<dyn Fn(ChatContext) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// Wrap any `async fn(ChatContext) -> Result<()>` or async closure into [`ChatHandlerFn`].
pub fn into_chat_handler<F, Fut>(func: F) -> ChatHandlerFn
where
    F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    Arc::new(move |ctx| Box::pin(func(ctx)))
}

/// A chat command or subcommand group (Discord `poise` / `clap` style).
///
/// Works both with an explicit prefix (`Command::new("!ping", ping)`) and with
/// a bot-level prefix (`Bot::new(url)?.prefix("!").command(Command::new("ping", ping))`).
#[derive(Clone)]
pub struct Command {
    pub(crate) name: String,
    pub(crate) aliases: Vec<String>,
    pub(crate) description: Option<String>,
    pub(crate) usage: Option<String>,
    pub(crate) guards: Vec<Guard>,
    pub(crate) middlewares: Vec<Middleware>,
    pub(crate) case_insensitive: bool,
    pub(crate) allow_no_prefix: bool,
    pub(crate) hidden: bool,
    pub(crate) handler: Option<ChatHandlerFn>,
    pub(crate) subcommands: Vec<Command>,
}

impl Command {
    /// Create a leaf command matching `name` (e.g. `"ping"` with `.prefix("!")`, or `"!ping"`).
    pub fn new<F, Fut>(name: impl Into<String>, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        Self {
            name: name.into(),
            aliases: Vec::new(),
            description: None,
            usage: None,
            guards: Vec::new(),
            middlewares: Vec::new(),
            case_insensitive: false,
            allow_no_prefix: false,
            hidden: false,
            handler: Some(into_chat_handler(handler)),
            subcommands: Vec::new(),
        }
    }

    /// Create a command group containing subcommands (e.g. `!todo add <item>`, `!todo list`).
    ///
    /// If invoked without a matching subcommand and no `.fallback(...)` handler is set,
    /// automatically replies with the group's subcommand list.
    pub fn group(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            aliases: Vec::new(),
            description: None,
            usage: None,
            guards: Vec::new(),
            middlewares: Vec::new(),
            case_insensitive: false,
            allow_no_prefix: false,
            hidden: false,
            handler: None,
            subcommands: Vec::new(),
        }
    }

    /// Register a subcommand on a command group.
    pub fn subcommand(mut self, sub: Command) -> Self {
        self.subcommands.push(sub);
        self
    }

    /// Set a fallback handler when a command group is invoked without a matching subcommand.
    pub fn fallback<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.handler = Some(into_chat_handler(handler));
        self
    }

    /// Add an alternative trigger alias (e.g. `.alias("안녕")`).
    pub fn alias(mut self, alias: impl Into<String>) -> Self {
        self.aliases.push(alias.into());
        self
    }

    /// Add multiple aliases at once.
    pub fn aliases<I, S>(mut self, aliases: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.aliases.extend(aliases.into_iter().map(Into::into));
        self
    }

    /// Short description shown in auto-generated `!help`.
    pub fn desc(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Usage pattern shown in auto-generated `!help` (e.g. `"!날씨 <도시>"`).
    pub fn usage(mut self, usage: impl Into<String>) -> Self {
        self.usage = Some(usage.into());
        self
    }

    /// Attach a [`Guard`] / [`crate::Check`] to this command. Runs in registration order.
    pub fn guard(mut self, guard: Guard) -> Self {
        self.guards.push(guard);
        self
    }

    /// Discord-style alias for [`Command::guard`].
    pub fn check(self, check: Guard) -> Self {
        self.guard(check)
    }

    /// Attach a [`Middleware`] layer specifically to this command.
    pub fn middleware(mut self, middleware: Middleware) -> Self {
        self.middlewares.push(middleware);
        self
    }

    /// Match command name and aliases case-insensitively.
    pub fn case_insensitive(mut self) -> Self {
        self.case_insensitive = true;
        self
    }

    /// Allow this command to match without a bot-level prefix even when `.prefix(...)` is configured.
    pub fn no_prefix(mut self) -> Self {
        self.allow_no_prefix = true;
        self
    }

    /// Hide this command from auto-generated `!help` listings.
    pub fn hidden(mut self) -> Self {
        self.hidden = true;
        self
    }

    /// Match an incoming message's first token against this command (respecting bot-level prefixes).
    pub(crate) fn matches_root(&self, token: &str, prefixes: &[String]) -> bool {
        let eq = |candidate: &str, actual: &str| {
            if self.case_insensitive {
                candidate.eq_ignore_ascii_case(actual)
            } else {
                candidate == actual
            }
        };

        let has_prefixes = prefixes.iter().any(|p| !p.is_empty());
        let names =
            std::iter::once(self.name.as_str()).chain(self.aliases.iter().map(String::as_str));

        for name in names {
            let name_has_prefix = prefixes
                .iter()
                .any(|p| !p.is_empty() && name.starts_with(p.as_str()));

            // Exact literal match ONLY when no prefix is configured, the command name itself
            // already starts with a configured prefix (e.g. "!ping"), or `.no_prefix()` is set.
            if (!has_prefixes || name_has_prefix || self.allow_no_prefix) && eq(name, token) {
                return true;
            }
            // Prefix-stripped match (handles `.prefix("!")` + `Command::new("ping", ...)`);
            // skip if the name already starts with ANY configured prefix so `.prefixes(["!", "/"])`
            // + `Command::new("!ping")` never matches `"/!ping"`.
            if !name_has_prefix {
                for prefix in prefixes {
                    if !prefix.is_empty()
                        && let Some(rest) = token.strip_prefix(prefix.as_str())
                        && eq(name, rest)
                    {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// Compute every concrete trigger token this command responds to under `prefixes`
    /// (used for collision detection in `Bot::validate`).
    pub(crate) fn effective_triggers(&self, prefixes: &[String]) -> Vec<String> {
        let has_prefixes = prefixes.iter().any(|p| !p.is_empty());
        let names =
            std::iter::once(self.name.as_str()).chain(self.aliases.iter().map(String::as_str));
        let mut out = Vec::new();
        for name in names {
            let name_has_prefix = prefixes
                .iter()
                .any(|p| !p.is_empty() && name.starts_with(p.as_str()));
            if !has_prefixes || name_has_prefix || self.allow_no_prefix {
                out.push(name.to_owned());
            }
            if !name_has_prefix {
                for prefix in prefixes {
                    if !prefix.is_empty() {
                        out.push(format!("{prefix}{name}"));
                    }
                }
            }
        }
        out
    }

    /// Match a subcommand name/alias directly against `sub_token`.
    pub(crate) fn matches_subcommand(&self, sub_token: &str) -> bool {
        let eq = |a: &str, b: &str| {
            if self.case_insensitive {
                a.eq_ignore_ascii_case(b)
            } else {
                a == b
            }
        };
        eq(&self.name, sub_token) || self.aliases.iter().any(|a| eq(a, sub_token))
    }

    /// Format automatic usage help for a command group.
    pub(crate) fn format_group_usage(&self, invoked_as: &str) -> String {
        let mut lines = Vec::new();
        match &self.description {
            Some(desc) => lines.push(format!("[{invoked_as}] {desc}")),
            None => lines.push(format!("[{invoked_as} 하위 명령어]")),
        }
        for sub in &self.subcommands {
            if sub.hidden {
                continue;
            }
            let formatted_head = if let Some(ref usage) = sub.usage {
                let u = usage.trim();
                if u.starts_with(invoked_as)
                    || (u.starts_with(&self.name)
                        && u.as_bytes()
                            .get(self.name.len())
                            .is_some_and(|b| b.is_ascii_whitespace()))
                {
                    u.to_owned()
                } else {
                    format!("{invoked_as} {u}")
                }
            } else if !sub.subcommands.is_empty() {
                let nested: Vec<&str> = sub
                    .subcommands
                    .iter()
                    .filter(|c| !c.hidden)
                    .map(|c| c.name.as_str())
                    .collect();
                if nested.is_empty() {
                    format!("{invoked_as} {}", sub.name)
                } else {
                    format!("{invoked_as} {} <{}>", sub.name, nested.join("|"))
                }
            } else {
                format!("{invoked_as} {}", sub.name)
            };
            match &sub.description {
                Some(desc) => lines.push(format!("• {formatted_head} - {desc}")),
                None => lines.push(format!("• {formatted_head}")),
            }
        }
        lines.join("\n")
    }

    pub(crate) fn to_info(
        &self,
        group: Option<&str>,
        group_description: Option<&str>,
        prefixes: &[String],
    ) -> CommandInfo {
        let default_prefix = prefixes.iter().find(|p| !p.is_empty()).map(String::as_str);
        let format_name = |raw: &str| {
            let already_prefixed = prefixes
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
        let display_name = format_name(&self.name);
        let usage = self.usage.clone().or_else(|| {
            if !self.subcommands.is_empty() {
                let subs: Vec<&str> = self
                    .subcommands
                    .iter()
                    .filter(|s| !s.hidden)
                    .map(|s| s.name.as_str())
                    .collect();
                if subs.is_empty() {
                    Some(display_name.clone())
                } else {
                    Some(format!("{display_name} <{}>", subs.join("|")))
                }
            } else {
                None
            }
        });

        CommandInfo {
            name: display_name,
            aliases: self.aliases.iter().map(|a| format_name(a)).collect(),
            description: self.description.clone(),
            usage,
            group: group.map(ToOwned::to_owned),
            group_description: group_description.map(ToOwned::to_owned),
            subcommands: self
                .subcommands
                .iter()
                .filter(|s| !s.hidden)
                .map(|s| s.name.clone())
                .collect(),
            hidden: self.hidden,
        }
    }
}

/// Non-exact message matcher (prefix or regular expression) attached to a [`Router`] or [`crate::Bot`].
#[derive(Clone)]
pub(crate) enum MessageMatcher {
    Prefix(String),
    Regex(Regex),
}

impl MessageMatcher {
    pub fn label(&self) -> String {
        match self {
            Self::Prefix(p) => format!("prefix:{p}"),
            Self::Regex(r) => format!("regex:{}", r.as_str()),
        }
    }

    /// Match `text` and return captured groups (`vec![]` for prefix matches; `[0]` = full match
    /// and `[1..]` = capture groups for regex matches).
    pub fn captures(&self, text: &str) -> Option<Vec<String>> {
        match self {
            Self::Prefix(p) => text.starts_with(p).then(Vec::new),
            Self::Regex(r) => r.captures(text).map(|caps| {
                caps.iter()
                    .map(|m| m.map_or_else(String::new, |m| m.as_str().to_owned()))
                    .collect()
            }),
        }
    }
}

#[derive(Clone)]
pub(crate) struct TriggerHandler {
    pub label: String,
    pub matcher: MessageMatcher,
    pub guards: Vec<Guard>,
    pub middlewares: Vec<Middleware>,
    pub handler: ChatHandlerFn,
}

#[derive(Clone)]
pub(crate) struct EventSubscription {
    pub kind: EventKind,
    pub label: String,
    pub guards: Vec<Guard>,
    pub middlewares: Vec<Middleware>,
    pub handler: ChatHandlerFn,
}

#[derive(Clone)]
pub(crate) struct RoutedCommand {
    pub group: Option<String>,
    pub group_description: Option<String>,
    pub guards: Vec<Guard>,
    pub middlewares: Vec<Middleware>,
    pub command: Command,
}

/// Composable command & event router (`axum::Router` / Discord `Cog` style).
///
/// Group related commands, checks/guards, middleware, and event handlers together,
/// then compose them freely with `.merge(other_router)` or mount them on [`crate::Bot`].
#[derive(Clone, Default)]
pub struct Router {
    pub(crate) name: Option<String>,
    pub(crate) description: Option<String>,
    pub(crate) guards: Vec<Guard>,
    pub(crate) middlewares: Vec<Middleware>,
    pub(crate) commands: Vec<RoutedCommand>,
    pub(crate) triggers: Vec<TriggerHandler>,
    pub(crate) events: Vec<EventSubscription>,
}

impl Router {
    /// Create an empty, unnamed router.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a named router (used as a category header in auto-generated `!help`).
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: Some(name.into()),
            ..Self::default()
        }
    }

    /// Set a human-readable description for this router/module.
    pub fn description(mut self, desc: impl Into<String>) -> Self {
        self.description = Some(desc.into());
        self
    }

    /// Attach a [`Guard`] / [`crate::Check`] applied to every route inside this router.
    pub fn guard(mut self, guard: Guard) -> Self {
        self.guards.push(guard);
        self
    }

    /// Discord-style alias for [`Router::guard`].
    pub fn check(self, check: Guard) -> Self {
        self.guard(check)
    }

    /// Attach a [`Middleware`] layer applied to every route inside this router.
    pub fn middleware(mut self, middleware: Middleware) -> Self {
        self.middlewares.push(middleware);
        self
    }

    /// Axum-style alias for [`Router::middleware`].
    pub fn layer(self, middleware: Middleware) -> Self {
        self.middleware(middleware)
    }

    /// Register a [`Command`] (leaf or subcommand group).
    pub fn command(mut self, command: Command) -> Self {
        self.commands.push(RoutedCommand {
            group: self.name.clone(),
            group_description: self.description.clone(),
            guards: Vec::new(),
            middlewares: Vec::new(),
            command,
        });
        self
    }

    /// Shorthand to register a simple command.
    pub fn on_command<F, Fut>(self, name: impl Into<String>, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.command(Command::new(name, handler))
    }

    /// Register a prefix trigger.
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

    /// Register a regex trigger.
    pub fn on_regex<F, Fut>(mut self, pattern: &str, handler: F) -> Result<Self>
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let matcher = MessageMatcher::Regex(Regex::new(pattern)?);
        self.triggers.push(TriggerHandler {
            label: matcher.label(),
            matcher,
            guards: Vec::new(),
            middlewares: Vec::new(),
            handler: into_chat_handler(handler),
        });
        Ok(self)
    }

    /// Register an event listener scoped to this router.
    pub fn on_event<F, Fut>(mut self, kind: EventKind, handler: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let prefix = self.name.as_deref().unwrap_or("router");
        self.events.push(EventSubscription {
            kind,
            label: format!("{prefix}:{kind}"),
            guards: Vec::new(),
            middlewares: Vec::new(),
            handler: into_chat_handler(handler),
        });
        self
    }

    /// Merge another [`Router`] into this router, preserving each router's guards, middleware, and description.
    pub fn merge(mut self, other: Router) -> Self {
        let other_guards = other.guards;
        let other_mw = other.middlewares;
        let fallback_group = other.name.or_else(|| self.name.clone());
        let fallback_desc = other.description.or_else(|| self.description.clone());

        for mut cmd in other.commands {
            if cmd.group.is_none() {
                cmd.group = fallback_group.clone();
            }
            if cmd.group_description.is_none() {
                cmd.group_description = fallback_desc.clone();
            }
            let mut g = other_guards.clone();
            g.extend(cmd.guards);
            cmd.guards = g;

            let mut m = other_mw.clone();
            m.extend(cmd.middlewares);
            cmd.middlewares = m;
            self.commands.push(cmd);
        }

        for mut tr in other.triggers {
            let mut g = other_guards.clone();
            g.extend(tr.guards);
            tr.guards = g;

            let mut m = other_mw.clone();
            m.extend(tr.middlewares);
            tr.middlewares = m;
            self.triggers.push(tr);
        }

        for mut ev in other.events {
            let mut g = other_guards.clone();
            g.extend(ev.guards);
            ev.guards = g;

            let mut m = other_mw.clone();
            m.extend(ev.middlewares);
            ev.middlewares = m;
            self.events.push(ev);
        }

        self
    }

    /// Flatten this router's own guards/middleware onto all child entries (used when mounting on `Bot`).
    pub(crate) fn into_flattened(
        self,
    ) -> (
        Vec<RoutedCommand>,
        Vec<TriggerHandler>,
        Vec<EventSubscription>,
    ) {
        let Router {
            name,
            description,
            guards,
            middlewares,
            commands,
            triggers,
            events,
        } = self;

        let commands = commands
            .into_iter()
            .map(|mut c| {
                if c.group.is_none() {
                    c.group = name.clone();
                }
                if c.group_description.is_none() {
                    c.group_description = description.clone();
                }
                let mut g = guards.clone();
                g.extend(c.guards);
                c.guards = g;

                let mut m = middlewares.clone();
                m.extend(c.middlewares);
                c.middlewares = m;
                c
            })
            .collect();

        let triggers = triggers
            .into_iter()
            .map(|mut t| {
                let mut g = guards.clone();
                g.extend(t.guards);
                t.guards = g;

                let mut m = middlewares.clone();
                m.extend(t.middlewares);
                t.middlewares = m;
                t
            })
            .collect();

        let events = events
            .into_iter()
            .map(|mut e| {
                let mut g = guards.clone();
                g.extend(e.guards);
                e.guards = g;

                let mut m = middlewares.clone();
                m.extend(e.middlewares);
                e.middlewares = m;
                e
            })
            .collect();

        (commands, triggers, events)
    }
}

/// Format an automatic help message from the registered [`CommandInfo`] slice.
pub fn format_default_help(commands: &[CommandInfo]) -> String {
    let visible: Vec<&CommandInfo> = commands.iter().filter(|c| !c.hidden).collect();
    if visible.is_empty() {
        return "등록된 명령어가 없습니다.".to_string();
    }

    let mut lines = vec!["[명령어 목록]".to_string()];
    let mut groups: Vec<(Option<&str>, Vec<&CommandInfo>)> = Vec::new();
    for cmd in visible {
        let key = cmd.group.as_deref();
        if let Some((_, list)) = groups.iter_mut().find(|(g, _)| *g == key) {
            list.push(cmd);
        } else {
            groups.push((key, vec![cmd]));
        }
    }

    for (group, cmds) in groups {
        if let Some(name) = group {
            let group_desc = cmds.iter().find_map(|c| c.group_description.as_deref());
            match group_desc {
                Some(desc) => lines.push(format!("\n• {name} — {desc}")),
                None => lines.push(format!("\n• {name}")),
            }
        } else {
            lines.push(String::new());
        }
        for cmd in cmds {
            let head = cmd.usage.as_deref().unwrap_or(&cmd.name);
            let alias_part = if cmd.aliases.is_empty() {
                String::new()
            } else {
                format!(" ({})", cmd.aliases.join(", "))
            };
            match &cmd.description {
                Some(desc) => lines.push(format!("  {head}{alias_part} - {desc}")),
                None => lines.push(format!("  {head}{alias_part}")),
            }
        }
    }

    lines.join("\n")
}

/// Format detailed per-command help (e.g. `!help todo`) including aliases, usage,
/// router description, and nested subcommands.
pub(crate) fn format_command_help(
    cmd: &Command,
    group: Option<&str>,
    group_description: Option<&str>,
    prefixes: &[String],
) -> String {
    let default_prefix = prefixes.iter().find(|p| !p.is_empty()).map(String::as_str);
    let fmt_name = |raw: &str| {
        let already = prefixes
            .iter()
            .any(|p| !p.is_empty() && raw.starts_with(p.as_str()));
        if already {
            raw.to_owned()
        } else if let Some(p) = default_prefix {
            format!("{p}{raw}")
        } else {
            raw.to_owned()
        }
    };
    let display = fmt_name(&cmd.name);
    let mut lines = Vec::new();
    match &cmd.description {
        Some(desc) => lines.push(format!("[{display}] {desc}")),
        None => lines.push(format!("[{display}]")),
    }
    if let Some(g) = group {
        match group_description {
            Some(gd) => lines.push(format!("분류: {g} ({gd})")),
            None => lines.push(format!("분류: {g}")),
        }
    }
    if let Some(ref usage) = cmd.usage {
        lines.push(format!("사용법: {usage}"));
    }
    if !cmd.aliases.is_empty() {
        let aliases: Vec<String> = cmd.aliases.iter().map(|a| fmt_name(a)).collect();
        lines.push(format!("별칭: {}", aliases.join(", ")));
    }
    if !cmd.subcommands.is_empty() {
        lines.push(String::new());
        lines.push(cmd.format_group_usage(&display));
    }
    lines.join("\n")
}
