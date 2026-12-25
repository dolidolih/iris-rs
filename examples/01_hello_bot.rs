//! Minimal Discord-style KakaoTalk bot in ~25 lines.
//!
//! Run: `IRIS_URL=127.0.0.1:3000 cargo run --example 01_hello_bot`

use iris_rs::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let iris_url = std::env::var("IRIS_URL").unwrap_or_else(|_| "127.0.0.1:3000".into());

    let bot = Client::builder(&iris_url)?
        .prefix("!")
        .middleware(Middleware::logger())
        .on_command("hi", |ctx| async move {
            ctx.reply(format!("안녕하세요, {}님!", ctx.sender_name()))
                .await?;
            Ok(())
        })
        .on_new_member(|ctx| async move {
            ctx.reply(format!("환영합니다, {}님!", ctx.sender_name()))
                .await?;
            Ok(())
        })
        .with_help_aliases(["help", "도움말"])
        .on_error(|err| async move {
            if let Error::InvalidInput(msg) = err.error.as_ref()
                && let Some(chat) = &err.chat
            {
                let _ = chat.reply(msg.clone()).await;
                return Ok(());
            }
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
