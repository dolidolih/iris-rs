# iris-rs

**AI-friendly Rust bot framework & ad-hoc CLI for [Iris](https://github.com/dolidolih/Iris) (KakaoTalk bot backend).**

`iris-rs` evolves [irispy-client](https://github.com/dolidolih/irispy-client) into a modern async Rust framework inspired by Discord/web ecosystems (**`serenity` / `poise` / `axum` / `grammY`**), giving coding agents and humans maximum freedom, zero borrow-checker friction, an offline test harness, and a Unix-composable ad-hoc CLI.

---

## Why `iris-rs`?

- **Discord-style Ergonomics AI Already Knows**: `Client` / `Bot` builder, `.prefix("!")`, composable `Router`s, subcommand groups (`Command::group`), quote-aware typed `Args`, async `Middleware`, declarative `Check` / `Guard` pre-conditions, interactive `ctx.ask(...)` / `ctx.wait_for_*` collectors, optional `EventHandler` trait, and fluent `Reply` / `MessageBuilder` (with KakaoTalk `"전체보기"` fold).
- **Zero Borrow-Checker Friction**: Every handler receives an owned, cheap-to-`Clone` `ChatContext` (`Send + Sync + 'static`) and returns a concrete `iris_rs::Result<()>` with `?` support across HTTP, JSON, SQLite, I/O, Regex, and KakaoLink.
- **Full Iris Server Coverage (Classic + v0.36+)**: WebSocket streaming with Ping/Pong keepalive, exponential-backoff reconnect, graceful shutdown draining, and built-in HTTP webhook receiver (`serve_webhook`), `/reply` (text, images, video, audio, files, threads), `/query` (single & bulk), `/decrypt`, `/aot`, `/rooms`, `/room/*`, `/user/*`, `/reactions/*`, `/chat/*` (history, prev/next, deleted recovery, purge), `/search` (SQLCipher full-text search), `/config/*`, `/process-status`, command validation (`validate()`), AI JSON manifest introspection (`manifest_json()`), plus full async **KakaoLink v4.0**.
- **Offline Testing (`TestApp` & `MockIrisServer`)**: AI agents can compile **and verify** every command, guard, subcommand, KV mutation, and interactive conversation with `cargo test` — no rooted Android device required.
- **Supercharged Ad-hoc CLI (`iris-rs`)**: Send messages/images (with stdin & `--room-name`), stream live `/ws` events as JSONL or run shell hooks (`--exec`), search history, query SQL, send KakaoLinks, inspect `iris.db`, run `iris-rs doctor`, scaffold projects (`iris-rs init`), and dump LLM docs (`iris-rs llms`).
- **`iris.db` Compatible**: Uses the exact same SQLite `kv_pairs` schema (`admin`, `ban`, `kakaolink_config`) as `irispy-client`'s `PyKV`.

---

## Quick Start (Rust SDK)

```rust
use iris_rs::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let iris_url = std::env::var("IRIS_URL").unwrap_or_else(|_| "127.0.0.1:3000".into());

    Client::builder(&iris_url)?
        .prefix("!")
        .middleware(Middleware::logger())
        .check(Check::is_not_banned())
        .on_command("hi", |ctx| async move {
            ctx.reply(format!("안녕하세요, {}님!", ctx.sender_name())).await?;
            Ok(())
        })
        .command(
            Command::group("todo")
                .desc("할 일 관리")
                .subcommand(
                    Command::new("add", |ctx| async move {
                        let item = ctx.require_param()?;
                        let mut todos: Vec<String> = ctx.kv().get("todos")?.unwrap_or_default();
                        todos.push(item.to_string());
                        ctx.kv().put("todos", &todos)?;
                        ctx.reply(format!("추가됨: {item}")).await?;
                        Ok(())
                    })
                    .usage("add <내용>")
                    .check(Check::has_param()),
                )
                .subcommand(Command::new("list", |ctx| async move {
                    let todos: Vec<String> = ctx.kv().get("todos")?.unwrap_or_default();
                    let body = if todos.is_empty() {
                        "비어 있습니다.".into()
                    } else {
                        todos
                            .iter()
                            .enumerate()
                            .map(|(i, t)| format!("{}. {t}", i + 1))
                            .collect::<Vec<_>>()
                            .join("\n")
                    };
                    ctx.reply(body).await?;
                    Ok(())
                })),
        )
        .with_help_aliases(["help", "도움말"])
        .run()
        .await
}
```

### Interactive Conversations (`wait_for` / `ask`, Discord-style)

```rust
async fn quiz(ctx: ChatContext) -> Result<()> {
    if let Some(ans) = ctx.ask("한국의 수도는? (15초)", std::time::Duration::from_secs(15)).await? {
        if ans.text().trim() == "서울" {
            ctx.reply("정답입니다!").await?;
        } else {
            ctx.reply("틀렸습니다!").await?;
        }
    } else {
        ctx.reply("시간 초과!").await?;
    }
    Ok(())
}
```

### Offline Unit Testing (No Android Device Needed)

```rust
#[tokio::test]
async fn test_bot() -> iris_rs::Result<()> {
    use iris_rs::testing::{TestApp, TestMessage};

    let app = TestApp::new(build_bot("127.0.0.1:3000")?).await?;
    let replies = app.send_message("!hi").await?;
    assert_eq!(replies.texts(), vec!["안녕하세요, Alice님!"]);

    app.add_admin(99)?;
    let replies = app.send(TestMessage::new("!admin-cmd").from(99, "Admin")).await?;
    assert!(!replies.is_empty());
    Ok(())
}
```

---

## Ad-hoc CLI (`iris-rs`)

Install locally:
```bash
cargo install --path .
```

All commands respect `--url` / `IRIS_URL` / `.env` and support `--json` or `--format text|json|jsonl|compact`.

```bash
# 1. Check Iris server health, bot_id_resolved, WS, and SQLCipher
iris-rs doctor

# 2. Discover room IDs (human or JSON)
iris-rs rooms --limit 20
iris-rs --json rooms --search "개발"

# 3. Send messages, stdin pipes, images, or files (by ID or --room-name!)
iris-rs send 123456789 "배포가 완료되었습니다."
echo "빌드 성공!" | iris-rs send --room-name "개발팀" --image report.png

# 4. Stream live events (tail chat, pipe JSONL to jq, or run ad-hoc shell hooks!)
iris-rs listen --room "개발팀"
iris-rs listen --format jsonl --origin MSG | jq -r '"\(.sender): \(.msg)"'
iris-rs listen --match '^!ping$' --exec 'iris-rs send "$IRIS_ROOM_ID" "pong!"'

# 5. Read room history, inspect messages, reactions, deleted recovery, full-text search
iris-rs history 123456789 --limit 30
iris-rs msg 3932471491267289089 --deleted
iris-rs search "회의록" --room 123456789
iris-rs query "SELECT id, name FROM chat_rooms LIMIT 5"

# 6. Send KakaoLink ad-hoc
iris-rs kakaolink config YOUR_APP_KEY https://example.com
iris-rs kakaolink send "내 채팅방" 12345 --args '{"title":"알림"}'

# 7. Manage iris.db admin/ban/kv
iris-rs admin add 123456789
iris-rs ban add 987654321
iris-rs kv list

# 8. Scaffold a new AI-ready bot project (modular or minimal)
iris-rs init my-bot --template modular

# 9. Print the compact LLM/AI handbook or KakaoTalk 26.10+ DB schema cheatsheet
iris-rs llms
iris-rs schema
iris-rs schema --live --table db1.chat_logs
```

---

## AI Documentation

- **[AGENTS.md](./AGENTS.md)** — Repository guide and best practices for coding agents.
- **[llms.txt](./llms.txt)** — Compact, copy-pasteable SDK & CLI cheatsheet (also printed via `iris-rs llms`).
- **[docs/kakao_db_schema.md](./docs/kakao_db_schema.md)** — Verified KakaoTalk Android 26.10.1 & Iris DB schema reference, ATTACH topology, auto-decryption rules, and SQL recipes (also via `iris-rs schema` and `ctx.db()`).
- **[examples/](./examples/)** — Working examples covering commands, subcommands, routers, middleware, `ask`/`wait_for`, media, history/search, scheduled jobs, Serenity-style `EventHandler`, and KakaoLink.

## License

MIT — see [dolidolih/irispy-client](https://github.com/dolidolih/irispy-client) and [dolidolih/Iris](https://github.com/dolidolih/Iris).
