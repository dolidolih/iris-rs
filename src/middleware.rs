//! Composable async middleware pipeline (`axum` / `grammY` / `tower` style).
//!
//! Middleware wraps event/command dispatch, allowing AI-generated bots to add
//! logging, timing, error recovery, rate limiting, metrics, or request filtering cleanly.
//!
//! # Example
//! ```rust
//! use iris_rs::prelude::*;
//!
//! let timing = Middleware::new("timing", |ctx, next| async move {
//!     let start = std::time::Instant::now();
//!     let res = next.run(ctx.clone()).await;
//!     tracing::info!(cmd = ctx.command(), elapsed_ms = start.elapsed().as_millis(), "handled");
//!     res
//! });
//! ```

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::error::Result;
use crate::guard::BoxFuture;
use crate::models::ChatContext;

/// Continuation representing the remaining middleware chain and final dispatch step.
pub struct Next {
    middlewares: Arc<[Middleware]>,
    index: usize,
    inner: Arc<dyn Fn(ChatContext) -> BoxFuture<'static, Result<()>> + Send + Sync>,
    failed_middleware: Option<Arc<Mutex<Option<String>>>>,
}

impl Next {
    pub(crate) fn new<F, Fut>(middlewares: Arc<[Middleware]>, inner: F) -> Self
    where
        F: Fn(ChatContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        Self {
            middlewares,
            index: 0,
            inner: Arc::new(move |ctx| Box::pin(inner(ctx))),
            failed_middleware: None,
        }
    }

    pub(crate) fn with_error_tracker(
        mut self,
        failed_middleware: Arc<Mutex<Option<String>>>,
    ) -> Self {
        self.failed_middleware = Some(failed_middleware);
        self
    }

    /// Invoke the next middleware in the chain (or the target handler if at the end).
    pub async fn run(mut self, ctx: ChatContext) -> Result<()> {
        if let Some(mw) = self.middlewares.get(self.index).cloned() {
            self.index += 1;
            let mw_name = mw.name.clone();
            let tracker = self.failed_middleware.clone();
            let res = (mw.func)(ctx, self).await;
            if res.is_err()
                && let Some(slot) = tracker
                && let Ok(mut guard) = slot.lock()
                && guard.is_none()
            {
                *guard = Some(mw_name);
            }
            res
        } else {
            (self.inner)(ctx).await
        }
    }
}

type MiddlewareFn = Arc<dyn Fn(ChatContext, Next) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// An async middleware layer wrapping [`ChatContext`] dispatch.
#[derive(Clone)]
pub struct Middleware {
    name: String,
    func: MiddlewareFn,
}

impl std::fmt::Debug for Middleware {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Middleware")
            .field("name", &self.name)
            .finish()
    }
}

impl Middleware {
    /// Construct a custom async middleware.
    pub fn new<F, Fut>(name: impl Into<String>, func: F) -> Self
    where
        F: Fn(ChatContext, Next) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        Self {
            name: name.into(),
            func: Arc::new(move |ctx, next| Box::pin(func(ctx, next))),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Built-in structured tracing logger middleware recording room, sender, event, and latency.
    pub fn logger() -> Self {
        Self::new("logger", |ctx, next| async move {
            let start = std::time::Instant::now();
            let room_id = ctx.room.id;
            let room_name = ctx.room.name.clone();
            let sender_id = ctx.sender.id;
            let sender_name = ctx.sender_name().to_owned();
            let event = ctx.event;
            let cmd = ctx.command().to_owned();

            let res = next.run(ctx).await;
            tracing::info!(
                room_id,
                room = %room_name,
                sender_id,
                sender = %sender_name,
                %event,
                cmd = %cmd,
                elapsed_ms = start.elapsed().as_millis() as u64,
                ok = res.is_ok(),
                "dispatched Iris event"
            );
            res
        })
    }

    /// Built-in middleware that skips all events sent by the bot itself.
    pub fn ignore_self() -> Self {
        Self::new("ignore_self", |ctx, next| async move {
            if ctx.is_from_bot() {
                return Ok(());
            }
            next.run(ctx).await
        })
    }

    /// Built-in middleware that deduplicates incoming events by `(room.id, message.id)` within
    /// `window` (useful to prevent duplicate handling across WebSocket reconnects or webhook retries).
    ///
    /// Events with `message.id == 0` are not deduplicated.
    pub fn dedup(window: Duration) -> Self {
        struct DedupState {
            seen: HashMap<(i64, i64), Instant>,
            last_prune: Instant,
        }
        let state = Arc::new(Mutex::new(DedupState {
            seen: HashMap::new(),
            last_prune: Instant::now(),
        }));
        Self::new("dedup", move |ctx, next| {
            let state = state.clone();
            async move {
                let msg_id = ctx.message.id;
                if msg_id != 0 && !window.is_zero() {
                    let key = (ctx.room.id, msg_id);
                    let now = Instant::now();
                    let is_dup = {
                        let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(&seen_at) = st.seen.get(&key)
                            && now.duration_since(seen_at) < window
                        {
                            true
                        } else {
                            let prune_interval =
                                window.clamp(Duration::from_secs(1), Duration::from_secs(30));
                            if st.seen.len() >= 256
                                && now.duration_since(st.last_prune) >= prune_interval
                            {
                                st.seen.retain(|_, ts| now.duration_since(*ts) < window);
                                st.last_prune = now;
                            }
                            st.seen.insert(key, now);
                            false
                        }
                    };
                    if is_dup {
                        tracing::debug!(room_id = ctx.room.id, msg_id, "skipping duplicate event");
                        return Ok(());
                    }
                }
                next.run(ctx).await
            }
        })
    }
}
