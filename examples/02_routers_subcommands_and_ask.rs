//! Composable Routers, subcommand groups, quote-aware Args, Checks, Middleware,
//! non-blocking async KV (`*_async`), and interactive `ctx.ask(...)` conversations.
//!
//! Run: `IRIS_URL=127.0.0.1:3000 cargo run --example 02_routers_subcommands_and_ask`

use std::time::Duration;

use iris_rs::prelude::*;

fn todo_router() -> Router {
    Router::named("할 일")
        .check(Check::is_not_banned())
        .command(
            Command::group("todo")
                .alias("할일")
                .desc("방별 할 일 목록 관리")
                .subcommand(
                    Command::new("add", |ctx| async move {
                        let mut args = ctx.args();
                        let urgent = args.take_flag("--urgent");
                        let text = args.rest();
                        if text.is_empty() {
                            return Err(Error::InvalidInput(
                                "사용법: !todo add [--urgent] <내용>".into(),
                            ));
                        }
                        let key = format!("todos:{}", ctx.room.id);
                        let mut items: Vec<String> =
                            ctx.kv().get_async(&key).await?.unwrap_or_default();
                        let entry = if urgent {
                            format!("[긴급] {text}")
                        } else {
                            text.to_owned()
                        };
                        items.push(entry.clone());
                        ctx.kv().put_async(&key, &items).await?;
                        ctx.reply(format!("추가 완료 (#{}): {entry}", items.len()))
                            .await?;
                        Ok(())
                    })
                    .usage("add [--urgent] <내용>")
                    .desc("할 일 항목 추가"),
                )
                .subcommand(
                    Command::new("list", |ctx| async move {
                        let key = format!("todos:{}", ctx.room.id);
                        let items: Vec<String> =
                            ctx.kv().get_async(&key).await?.unwrap_or_default();
                        if items.is_empty() {
                            ctx.reply("등록된 할 일이 없습니다.").await?;
                            return Ok(());
                        }
                        let mut b = MessageBuilder::new().title("할 일 목록");
                        for (i, item) in items.iter().enumerate() {
                            b = b.line(format!("{}. {item}", i + 1));
                        }
                        ctx.send(Reply::builder(b)).await?;
                        Ok(())
                    })
                    .desc("할 일 목록 보기"),
                )
                .subcommand(
                    Command::new("done", |ctx| async move {
                        let mut args = ctx.args();
                        let num: usize = args.require("번호")?;
                        let key = format!("todos:{}", ctx.room.id);
                        let mut items: Vec<String> =
                            ctx.kv().get_async(&key).await?.unwrap_or_default();
                        if num == 0 || num > items.len() {
                            return Err(Error::InvalidInput("올바른 번호를 입력하세요.".into()));
                        }
                        let removed = items.remove(num - 1);
                        ctx.kv().put_async(&key, &items).await?;
                        ctx.reply(format!("완료 처리: {removed}")).await?;
                        Ok(())
                    })
                    .usage("done <번호>")
                    .desc("항목 완료 처리"),
                ),
        )
}

fn game_router() -> Router {
    Router::named("게임").command(
        Command::new("퀴즈", |ctx| async move {
            let answer = ctx
                .ask(
                    "대한민국의 수도는? (15초 안에 답하세요!)",
                    Duration::from_secs(15),
                )
                .await?;
            match answer {
                Some(reply) if reply.text().trim() == "서울" => {
                    ctx.reply(format!("정답입니다, {}님!", reply.sender_name()))
                        .await?;
                }
                Some(reply) => {
                    ctx.reply(format!(
                        "아쉽네요! '{}'은(는) 오답입니다. 정답은 서울!",
                        reply.text()
                    ))
                    .await?;
                }
                None => {
                    ctx.reply("시간 초과! 정답은 서울입니다.").await?;
                }
            }
            Ok(())
        })
        .check(Check::cooldown_per_room(Duration::from_secs(10)))
        .desc("간단한 퀴즈 시작"),
    )
}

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
        .merge(todo_router())
        .merge(game_router())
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
