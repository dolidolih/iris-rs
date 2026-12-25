//! Shared typed State, scheduled background jobs, and optional Serenity-style `EventHandler` trait.
//!
//! Run: `IRIS_URL=127.0.0.1:3000 cargo run --example 04_state_scheduler_and_handler`

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use iris_rs::prelude::*;

#[derive(Clone)]
struct BotMetrics {
    messages_seen: Arc<AtomicU64>,
}

struct AuditHandler;

impl EventHandler for AuditHandler {
    fn on_ready(&self, app: AppContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            tracing::info!(bot_id = ?app.bot_id(), "AuditHandler ready!");
            Ok(())
        })
    }

    fn on_message(&self, ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if let Some(metrics) = ctx.try_state::<BotMetrics>() {
                metrics.messages_seen.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let iris_url = std::env::var("IRIS_URL").unwrap_or_else(|_| "127.0.0.1:3000".into());

    let metrics = BotMetrics {
        messages_seen: Arc::new(AtomicU64::new(0)),
    };

    let bot = Client::builder(&iris_url)?
        .prefix("!")
        .reply_on_invalid_input(true)
        .with_state(metrics)
        .event_handler(AuditHandler)
        .command(
            Command::new("통계", |ctx| async move {
                let metrics = ctx.state::<BotMetrics>()?;
                let count = metrics.messages_seen.load(Ordering::Relaxed);
                ctx.reply(format!("지금까지 수신한 메시지: {count}건"))
                    .await?;
                Ok(())
            })
            .desc("봇 메시지 수신 통계"),
        )
        .daily_at_kst("morning-heartbeat", 9, 0, |_app| async move {
            tracing::info!("09:00 KST daily job triggered");
            Ok(())
        })
        .every("heartbeat", Duration::from_secs(300), |app| async move {
            if let Ok(status) = app.api().process_status().await {
                tracing::info!(
                    observing = ?status.db_observing,
                    ws_subs = ?status.ws_subscribers,
                    "Iris daemon heartbeat"
                );
            }
            Ok(())
        })
        .on_shutdown(|_app| async move {
            tracing::info!("Bot shutting down gracefully");
            Ok(())
        })
        .on_error(|err| async move {
            tracing::error!(
                event = %err.event,
                handler = %err.handler,
                error = %err.error,
                "handler error"
            );
            Ok(())
        });

    bot.validate()?;
    bot.run().await
}
