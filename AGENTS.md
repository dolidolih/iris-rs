# AGENTS.md — `iris-rs` Framework Guide for Coding Agents

This repository provides **`iris-rs`**, an AI-friendly async Rust framework and ad-hoc CLI for [Iris](https://github.com/dolidolih/Iris) (KakaoTalk Android bot backend).

For a dense single-file API & CLI cheatsheet, read [llms.txt](./llms.txt) (or run `iris-rs llms`).

## Design Principles
1. **Give AIs freedom of architecture**: Do not force users into one rigid layout. A bot can be a 25-line single file, a composable set of `Router`s (`axum` / Discord Cog style), a Serenity-style `EventHandler` struct, a pure `IrisApi` HTTP script, a webhook server (`serve_webhook`), or an ad-hoc `iris-rs` CLI pipeline.
2. **Discord-familiar primitives**: Prefer `Client::builder(url)?` / `Client::from_env()?`, `.prefix("!")`, `Router`, `Command::group(...)`, quote-aware `ctx.args()`, `Check::*`, `Middleware::*` (including `Middleware::dedup`), `ctx.ask*` / `ctx.confirm` / `ctx.ask_choice` / `ctx.wait_for_*`, `ctx.db()`, `ctx.room_kv()` / `ctx.user_kv()`, `Bot::with_kakaolink_from_kv()` + `ctx.reply_kakaolink(...)`, and `Reply` / `MessageBuilder`.
3. **Zero borrow-checker traps & safe defaults**: Handlers always take owned `ChatContext` (`Clone + Send + Sync + 'static`) and return `iris_rs::Result<()>`. Share state via `.with_state(val)` + `ctx.state::<T>()?`, use non-blocking `ctx.kv().*_async` / `ctx.room_kv().update_async` inside async handlers, enable `.reply_on_invalid_input(true)` (or handle `Error::InvalidInput` in `.on_error(...)`), and validate upfront with `bot.validate()?` (and inspect via `bot.manifest_json()`).
4. **Always test offline**: Use `iris_rs::testing::{TestApp, TestMessage, MockIrisServer}` (including `app.spawn` + `wait_for_replies` + `app.dispatch`, `app.take_errors()`, `app.recorded_kakaolinks()`, `app.send_webhook(...)`, and native `ctx.db()` mocking) so every feature is verified with `cargo test` without requiring an Android phone.

## Module Map
- `src/bot.rs` — `Bot` (`Client` alias), `EventHandler` trait, WS loop (backpressure-safe Ping/Pong, `ws_connect_timeout`), built-in HTTP webhook server (`serve_webhook`), auto-reconnect, concurrency, subcommand dispatch, `on_unknown_command`, `on_regex_captures`, `on_shutdown`, `daily_at*` & `every*` schedulers, `validate()`, `manifest()`/`manifest_json()`, `with_kakaolink*`, broadcast event bus.
- `src/command.rs` — `Command` (leaf + `.group()` subcommands), composable `Router` (`.description()`, `.merge()`, `.check()`, `.layer()`), default `!help` & `!help <cmd>` formatters.
- `src/args.rs` — Quote-aware typed `Args` parser (`next::<T>()`, `require::<T>()`, `take_flag`, `take_option`, `take_option_as`, `rest`).
- `src/guard.rs` — `Guard` (`Check` alias): `has_param`, `is_reply`, `is_admin`, `is_not_banned`, `not_self`, `room_staff`, `in_rooms`, `exclude_rooms`, `room_type` / `room_type_is`, `cooldown_per_user`, `cooldown_per_room`, `predicate`, `custom`, `staged`.
- `src/middleware.rs` — `Middleware` & `Next` (`logger`, `ignore_self`, `dedup`, custom async layers).
- `src/fmt.rs` — `Reply` (`.auto_chunk()`), `MessageBuilder` (`.auto_fold()`), `split_chunks`, `read_more` (KakaoTalk `"전체보기"` fold).
- `src/api/` — `IrisApi` async HTTP client covering classic + Iris v0.36+ endpoints.
- `src/db.rs` — `KakaoDb` typed query facade (`ctx.db()`), `db::tables` / `db::cols` constants, live SQLite introspection, and embedded KakaoTalk 26.10.1 DB schema hints ([docs/kakao_db_schema.md](./docs/kakao_db_schema.md)).
- `src/models/` — `ChatContext`, `AppContext`, `ErrorContext`, `Message`, `FileAttachment`, `FeedEvent`, `ChatImage`, `Room`, `RoomType`, `User`, `MemberType`, `Avatar`, `EventKind`, `MessageType`.
- `src/kv.rs` — `KvStore` & `NamespacedKv` (SQLite `kv_pairs`, 100% compatible with `irispy-client`'s `iris.db`, plus atomic `update`/`try_update` and non-blocking `*_async` wrappers).
- `src/kakaolink/` — Async KakaoLink v4.0 client (`IrisLink`, `KakaoLink`) with `receiver_id` disambiguation & offline mock support.
- `src/testing.rs` — `MockIrisServer` (real local HTTP + WS + KakaoLink + KakaoDb SQL mock) & `TestApp` deterministic runner (`send`, `dispatch`, `spawn`, `wait_for_replies`, `send_webhook`, `take_errors`, `recorded_kakaolinks`).
- `src/cli/` — `iris-rs` ad-hoc CLI (`src/cli/mod.rs`), resumable host/Redroid/Aurora/KakaoTalk bootstrapper (`src/cli/setup.rs`, `docs/setup_guide.md`), native cross-platform `iris_control` replacement over ADB (`src/cli/iris_ctl.rs`), systemd service helper (`src/cli/service.rs`, supports `--user-service`), and `init` scaffolder (`src/cli/scaffold.rs`).

## Verification Commands
```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo clippy --all-features --all-targets -- -D warnings
cargo check --no-default-features --tests --examples
cargo test --all-targets
cargo test --doc
```
