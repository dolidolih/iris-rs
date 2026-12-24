//! Minimal Discord-style KakaoTalk bot in ~20 lines.
//!
//! Run: `IRIS_URL=127.0.0.1:3000 cargo run --example 01_hello_bot`

use iris_rs::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_env_filter("info").init();

    let iris_url = std::env::var("IRIS_URL").unwrap_or_else(|_| "127.0.0.1:3000".into());

    Client::builder(&iris_url)?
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
        .run()
        .await
}
