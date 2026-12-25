//! Media, reply-source inspection, chat history (`room.messages` & `get_previous_chat`),
//! typed `ctx.db()` queries, deleted message recovery, full-text search,
//! and KakaoTalk "전체보기" (`read_more`) formatting.
//!
//! Run: `IRIS_URL=127.0.0.1:3000 cargo run --example 03_media_history_and_search`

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
        // Inspect replied-to message (uses Check::is_reply)
        .command(
            Command::new("원본", |ctx| async move {
                if let Some(src) = ctx.get_source().await? {
                    let reactions = src.get_reactions().await.unwrap_or_default();
                    let msg = MessageBuilder::new()
                        .title("답장 대상 메시지")
                        .field("보낸이", src.sender_name())
                        .field("내용", src.text())
                        .field("리액션 수", reactions.len())
                        .build();
                    ctx.reply(msg).await?;
                } else {
                    ctx.reply("원본 메시지를 찾을 수 없습니다.").await?;
                }
                Ok(())
            })
            .check(Check::is_reply())
            .desc("답장한 원본 메시지 정보 조회"),
        )
        // Inspect the immediately preceding message in the room
        .command(
            Command::new("이전", |ctx| async move {
                if let Some(prev) = ctx.get_previous_chat(1).await? {
                    ctx.reply(format!(
                        "이전 메시지 [{}]: {}",
                        prev.sender_name(),
                        prev.text()
                    ))
                    .await?;
                } else {
                    ctx.reply("이전 메시지를 찾을 수 없습니다.").await?;
                }
                Ok(())
            })
            .desc("직전 메시지 조회"),
        )
        // Paginated room message history via Iris v0.36+ GET /chat/{roomId}/messages
        .command(
            Command::new("최근", |ctx| async move {
                let mut args = ctx.args();
                let limit = args.next::<u32>()?.unwrap_or(5).clamp(1, 20);
                let page = ctx
                    .room
                    .messages(&RoomMessagesQuery::new().limit(limit))
                    .await?;
                if page.items.is_empty() {
                    ctx.reply("최근 메시지가 없습니다.").await?;
                    return Ok(());
                }
                let lines = page
                    .items
                    .iter()
                    .map(|m| format!("• [{}] {}", m.sender.as_deref().unwrap_or("?"), m.msg))
                    .collect::<Vec<_>>()
                    .join("\n");
                ctx.reply_read_more(format!("최근 메시지 {}건", page.items.len()), lines)
                    .await?;
                Ok(())
            })
            .usage("!최근 [개수]")
            .desc("이 채팅방의 최근 메시지 조회"),
        )
        // Typed KakaoDb query (auto-decryption safe SQL over POST /query)
        .command(
            Command::new("랭킹", |ctx| async move {
                let stats = ctx.db().room_message_stats(ctx.room.id, 0, 5).await?;
                if stats.is_empty() {
                    ctx.reply("집계된 채팅 기록이 없습니다.").await?;
                    return Ok(());
                }
                let mut b = MessageBuilder::new().title("채팅방 활동 TOP 5");
                for (i, row) in stats.iter().enumerate() {
                    let name = ctx
                        .api()
                        .get_user_name(row.user_id)
                        .await
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| row.user_id.to_string());
                    b = b.line(format!("{}. {name} — {}건", i + 1, row.msg_count));
                }
                ctx.send(Reply::builder(b)).await?;
                Ok(())
            })
            .desc("채팅방 메시지 수 상위 5명 (ctx.db() 활용)"),
        )
        // Full-text search via Iris v0.36+ SQLCipher index, folded with KakaoTalk read_more
        .command(
            Command::new("검색", |ctx| async move {
                let query = ctx.require_param()?;
                let hits = ctx
                    .api()
                    .search(&SearchRequest::new(query).room(ctx.room.id).limit(10))
                    .await?;
                if hits.is_empty() {
                    ctx.reply("검색 결과가 없습니다.").await?;
                    return Ok(());
                }
                let body = hits
                    .iter()
                    .map(|h| {
                        format!(
                            "• [{}] {}",
                            h.sender_name.as_deref().unwrap_or("?"),
                            h.preview
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                ctx.reply_read_more(format!("'{}' 검색 결과 ({}건)", query, hits.len()), body)
                    .await?;
                Ok(())
            })
            .check(Check::has_param())
            .desc("이 채팅방 메시지 전문 검색"),
        )
        // Recover deleted messages automatically when Iris broadcasts SYNCDLMSG/SYNCMODMSG
        .on_deleted(|ctx| async move {
            if let Some(rec) = ctx.get_deleted_recovery().await?
                && let Some(orig) = rec.original
            {
                tracing::info!(
                    room = %ctx.room.name,
                    who = ?rec.who,
                    original_sender = ?orig.sender,
                    original_msg = %orig.msg,
                    "deleted message recovered"
                );
            }
            Ok(())
        })
        // Send image from URL
        .command(
            Command::new("사진", |ctx| async move {
                let url = ctx.require_param()?;
                ctx.reply_image(MediaInput::url(url)).await?;
                Ok(())
            })
            .check(Check::has_param())
            .desc("URL 이미지를 채팅방으로 전송"),
        )
        .with_help("help")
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
