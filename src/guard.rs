//! Composable guards replacing Python decorators (`@has_param`, `@is_reply`, `@is_admin`, `@is_not_banned`)
//! plus extra production guards (`not_self`, `room_staff`, `in_rooms`, `cooldown`).

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::error::Result;
use crate::models::ChatContext;

/// Boxed `Send` future alias used internally by guards and handlers.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Result of evaluating a [`Guard`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuardOutcome {
    /// Allow execution to continue.
    Allow,
    /// Block execution, optionally replying to the room with an explanation message.
    Deny(Option<String>),
}

impl GuardOutcome {
    /// Silently reject execution without sending a chat message.
    pub fn deny() -> Self {
        Self::Deny(None)
    }

    /// Reject execution and automatically reply with `msg`.
    pub fn deny_with_reply(msg: impl Into<String>) -> Self {
        Self::Deny(Some(msg.into()))
    }
}

type GuardFn = Arc<dyn Fn(&ChatContext) -> BoxFuture<'_, Result<GuardOutcome>> + Send + Sync>;
type CommitFn = Arc<dyn Fn(&ChatContext) -> Result<GuardOutcome> + Send + Sync>;

/// Declarative pre-check attached to a [`crate::Bot`], [`crate::Router`], or [`crate::Command`].
///
/// Also re-exported as [`Check`] for Discord (`poise` / `discord.py`) familiarity.
#[derive(Clone)]
pub struct Guard {
    name: String,
    check: GuardFn,
    /// Optional second-phase commit for stateful guards (e.g. cooldowns) so earlier
    /// cooldown guards are NOT consumed when a later guard in the chain denies.
    commit: Option<CommitFn>,
}

/// Discord-style alias for [`Guard`].
pub type Check = Guard;

impl std::fmt::Debug for Guard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Guard").field("name", &self.name).finish()
    }
}

impl Guard {
    /// Guard name (for debugging/tracing).
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Evaluate the guard against a [`ChatContext`] (including committing stateful guards).
    pub async fn check(&self, ctx: &ChatContext) -> Result<GuardOutcome> {
        let outcome = (self.check)(ctx).await?;
        if outcome != GuardOutcome::Allow {
            return Ok(outcome);
        }
        if let Some(ref commit) = self.commit {
            return commit(ctx);
        }
        Ok(GuardOutcome::Allow)
    }

    /// Evaluate without committing stateful side effects (used by chained guard pipelines).
    pub(crate) async fn check_staged(&self, ctx: &ChatContext) -> Result<GuardOutcome> {
        (self.check)(ctx).await
    }

    /// Commit any stateful side effects once all guards in a chain have allowed execution.
    pub(crate) fn commit_staged(&self, ctx: &ChatContext) -> Result<GuardOutcome> {
        match &self.commit {
            Some(commit) => commit(ctx),
            None => Ok(GuardOutcome::Allow),
        }
    }

    /// Create a guard from a synchronous boolean predicate.
    pub fn predicate<F>(name: impl Into<String>, pred: F) -> Self
    where
        F: Fn(&ChatContext) -> bool + Send + Sync + 'static,
    {
        Self {
            name: name.into(),
            check: Arc::new(move |ctx| {
                let allowed = pred(ctx);
                Box::pin(async move {
                    if allowed {
                        Ok(GuardOutcome::Allow)
                    } else {
                        Ok(GuardOutcome::deny())
                    }
                })
            }),
            commit: None,
        }
    }

    /// Create a guard from an async closure returning `Result<GuardOutcome>`.
    pub fn custom<F, Fut>(name: impl Into<String>, func: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<GuardOutcome>> + Send + 'static,
    {
        Self {
            name: name.into(),
            check: Arc::new(move |ctx| {
                let owned = ctx.clone();
                Box::pin(func(owned))
            }),
            commit: None,
        }
    }

    /// Mirrors `@has_param` in `irispy-client`: only runs if `ctx.message.has_param` is true.
    pub fn has_param() -> Self {
        Self::predicate("has_param", |ctx| {
            ctx.message
                .param
                .as_deref()
                .is_some_and(|p| !p.trim().is_empty())
        })
    }

    /// Same as [`Guard::has_param`], but replies with `usage_reply` if no parameter is given.
    pub fn has_param_or_reply(usage_reply: impl Into<String>) -> Self {
        let reply = usage_reply.into();
        Self {
            name: "has_param_or_reply".into(),
            check: Arc::new(move |ctx| {
                let ok = ctx
                    .message
                    .param
                    .as_deref()
                    .is_some_and(|p| !p.trim().is_empty());
                let reply = reply.clone();
                Box::pin(async move {
                    if ok {
                        Ok(GuardOutcome::Allow)
                    } else {
                        Ok(GuardOutcome::deny_with_reply(reply))
                    }
                })
            }),
            commit: None,
        }
    }

    /// Mirrors `@is_reply` in `irispy-client`: requires a reply or thread message,
    /// otherwise automatically replies `"메세지에 답장하여 요청하세요."`.
    pub fn is_reply() -> Self {
        Self::is_reply_with_message("메세지에 답장하여 요청하세요.")
    }

    /// Same as [`Guard::is_reply`] with a custom rejection reply message.
    pub fn is_reply_with_message(reply_msg: impl Into<String>) -> Self {
        let reply_msg = reply_msg.into();
        Self {
            name: "is_reply".into(),
            check: Arc::new(move |ctx| {
                let ok = ctx.message.is_reply();
                let reply_msg = reply_msg.clone();
                Box::pin(async move {
                    if ok {
                        Ok(GuardOutcome::Allow)
                    } else {
                        Ok(GuardOutcome::deny_with_reply(reply_msg))
                    }
                })
            }),
            commit: None,
        }
    }

    /// Mirrors `@is_admin` in `irispy-client`: checks `ctx.sender.id` against `admin` in `KvStore`.
    pub fn is_admin() -> Self {
        Self {
            name: "is_admin".into(),
            check: Arc::new(|ctx| {
                let ctx = ctx.clone();
                Box::pin(async move {
                    let admins = ctx.kv().admins_async().await?;
                    if admins.is_empty() {
                        tracing::warn!(
                            "admin list is empty during is_admin check; run `iris-rs admin add <user_id>`"
                        );
                    }
                    if admins.contains(&ctx.sender.id) {
                        Ok(GuardOutcome::Allow)
                    } else {
                        Ok(GuardOutcome::deny())
                    }
                })
            }),
            commit: None,
        }
    }

    /// Same as [`Guard::is_admin`], replying with `msg` if the sender is not an admin.
    pub fn is_admin_or_reply(msg: impl Into<String>) -> Self {
        let msg = msg.into();
        Self {
            name: "is_admin_or_reply".into(),
            check: Arc::new(move |ctx| {
                let ctx = ctx.clone();
                let msg = msg.clone();
                Box::pin(async move {
                    if ctx.kv().is_admin_async(ctx.sender.id).await? {
                        Ok(GuardOutcome::Allow)
                    } else {
                        Ok(GuardOutcome::deny_with_reply(msg))
                    }
                })
            }),
            commit: None,
        }
    }

    /// Mirrors `@is_not_banned` in `irispy-client`: blocks users present in `ban` in `KvStore`.
    pub fn is_not_banned() -> Self {
        Self {
            name: "is_not_banned".into(),
            check: Arc::new(|ctx| {
                let ctx = ctx.clone();
                Box::pin(async move {
                    if ctx.kv().is_banned_async(ctx.sender.id).await? {
                        Ok(GuardOutcome::deny())
                    } else {
                        Ok(GuardOutcome::Allow)
                    }
                })
            }),
            commit: None,
        }
    }

    /// Ignore messages sent by the bot itself.
    pub fn not_self() -> Self {
        Self::predicate("not_self", |ctx| !ctx.is_from_bot())
    }

    /// Allow only OpenChat room hosts (`HOST`) or managers (`MANAGER`).
    pub fn room_staff() -> Self {
        Self {
            name: "room_staff".into(),
            check: Arc::new(|ctx| {
                let ctx = ctx.clone();
                Box::pin(async move {
                    if ctx.sender.member_type().await.is_room_staff() {
                        Ok(GuardOutcome::Allow)
                    } else {
                        Ok(GuardOutcome::deny())
                    }
                })
            }),
            commit: None,
        }
    }

    /// Allow only events from the specified room IDs.
    pub fn in_rooms<I: IntoIterator<Item = i64>>(room_ids: I) -> Self {
        let allowed: Arc<HashSet<i64>> = Arc::new(room_ids.into_iter().collect());
        Self::predicate("in_rooms", move |ctx| allowed.contains(&ctx.room.id))
    }

    /// Exclude events from the specified room IDs.
    pub fn exclude_rooms<I: IntoIterator<Item = i64>>(room_ids: I) -> Self {
        let excluded: Arc<HashSet<i64>> = Arc::new(room_ids.into_iter().collect());
        Self::predicate("exclude_rooms", move |ctx| !excluded.contains(&ctx.room.id))
    }

    /// Allow only rooms whose `room.room_type().await` matches `expected` (e.g. `"MultiChat"`, `"DirectChat"`).
    pub fn room_type(expected: impl Into<String>) -> Self {
        let expected = expected.into();
        Self {
            name: format!("room_type({expected})"),
            check: Arc::new(move |ctx| {
                let ctx = ctx.clone();
                let expected = expected.clone();
                Box::pin(async move {
                    if ctx.room.room_type().await == Some(expected.as_str()) {
                        Ok(GuardOutcome::Allow)
                    } else {
                        Ok(GuardOutcome::deny())
                    }
                })
            }),
            commit: None,
        }
    }

    /// Rate-limit a command/plugin per user. Silently drops requests during the cooldown window.
    pub fn cooldown_per_user(duration: Duration) -> Self {
        Self::cooldown_inner("cooldown_per_user", duration, false, None)
    }

    /// Rate-limit a command/plugin per user with a custom notice reply when rate-limited.
    pub fn cooldown_per_user_or_reply(duration: Duration, reply_msg: impl Into<String>) -> Self {
        Self::cooldown_inner("cooldown_per_user", duration, false, Some(reply_msg.into()))
    }

    /// Rate-limit a command/plugin per chat room.
    pub fn cooldown_per_room(duration: Duration) -> Self {
        Self::cooldown_inner("cooldown_per_room", duration, true, None)
    }

    /// Rate-limit a command/plugin per chat room with a custom notice reply when rate-limited.
    pub fn cooldown_per_room_or_reply(duration: Duration, reply_msg: impl Into<String>) -> Self {
        Self::cooldown_inner("cooldown_per_room", duration, true, Some(reply_msg.into()))
    }

    fn cooldown_inner(
        name: &'static str,
        duration: Duration,
        by_room: bool,
        deny_msg: Option<String>,
    ) -> Self {
        struct CooldownState {
            timestamps: HashMap<i64, Instant>,
            last_prune: Instant,
        }
        let state = Arc::new(Mutex::new(CooldownState {
            timestamps: HashMap::new(),
            last_prune: Instant::now(),
        }));
        let check_state = state.clone();
        let check_deny = deny_msg.clone();
        let commit_state = state;
        let commit_deny = deny_msg;

        Self {
            name: name.into(),
            // Phase 1: check without consuming cooldown yet (so a subsequent guard failure
            // such as `has_param` does not penalize the user).
            check: Arc::new(move |ctx| {
                let key = if by_room { ctx.room.id } else { ctx.sender.id };
                let allowed = {
                    let st = check_state.lock().unwrap_or_else(|e| e.into_inner());
                    let now = Instant::now();
                    !matches!(
                        st.timestamps.get(&key),
                        Some(&last) if now.duration_since(last) < duration
                    )
                };
                let deny_msg = check_deny.clone();
                Box::pin(async move {
                    if allowed {
                        Ok(GuardOutcome::Allow)
                    } else {
                        Ok(GuardOutcome::Deny(deny_msg))
                    }
                })
            }),
            // Phase 2: atomically re-check, record timestamp, and periodically prune expired keys.
            commit: Some(Arc::new(move |ctx| {
                let key = if by_room { ctx.room.id } else { ctx.sender.id };
                let mut st = commit_state.lock().unwrap_or_else(|e| e.into_inner());
                let now = Instant::now();
                if let Some(&last) = st.timestamps.get(&key)
                    && now.duration_since(last) < duration
                {
                    return Ok(GuardOutcome::Deny(commit_deny.clone()));
                }
                // Evict expired entries periodically to prevent unbounded memory growth.
                if st.timestamps.len() >= 256
                    && (st.timestamps.len() >= 4096
                        || now.duration_since(st.last_prune) >= duration)
                {
                    st.timestamps
                        .retain(|_, last| now.duration_since(*last) < duration);
                    st.last_prune = now;
                }
                st.timestamps.insert(key, now);
                Ok(GuardOutcome::Allow)
            })),
        }
    }
}
