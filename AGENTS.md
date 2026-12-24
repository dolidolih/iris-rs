# AGENTS.md — `iris-rs` Framework Guide for Coding Agents

This repository provides **`iris-rs`**, an AI-friendly async Rust framework and ad-hoc CLI for [Iris](https://github.com/dolidolih/Iris) (KakaoTalk Android bot backend).

For a dense single-file API & CLI cheatsheet, read [llms.txt](./llms.txt) (or run `iris-rs llms`).

## Design Principles
1. **Give AIs freedom of architecture**: Do not force users into one rigid layout. A bot can be a 25-line single file, a composable set of `Router`s (`axum` / Discord Cog style), a Serenity-style `EventHandler` struct, a pure `IrisApi` HTTP script, or an ad-hoc `iris-rs` CLI pipeline.
2. **Discord-familiar primitives**: Prefer `Client::builder(url)?`, `.prefix("!")`, `Router`, `Command::group(...)`, quote-aware `ctx.args()`, `Check::*`, `Middleware::*`, `ctx.ask(...)` / `ctx.wait_for_*`, and `Reply` / `MessageBuilder`.
3. **Zero borrow-checker traps**: Handlers always take owned `ChatContext` (`Clone + Send + Sync + 'static`) and return `iris_rs::Result<()>`. Share state via `.with_state(val)` + `ctx.state::<T>()?` instead of wrestling with `Arc` clones inside closures.
4. **Always test offline**: Use `iris_rs::testing::{TestApp, TestMessage, MockIrisServer}` so every feature is verified with `cargo test` without requiring an Android phone.

## Module Map
- `src/bot.rs` — `Bot` (`Client` alias), `EventHandler` trait, WS loop, auto-reconnect, concurrency, subcommand dispatch, scheduler, broadcast event bus.
- `src/command.rs` — `Command` (leaf + `.group()` subcommands), composable `Router` (`.merge()`, `.check()`, `.layer()`), default `!help` formatter.
- `src/args.rs` — Quote-aware typed `Args` parser (`next::<T>()`, `require::<T>()`, `take_flag`, `take_option`, `rest`).
- `src/guard.rs` — `Guard` (`Check` alias): `has_param`, `is_reply`, `is_admin`, `is_not_banned`, `not_self`, `room_staff`, `in_rooms`, `room_type`, `cooldown_per_user`, `cooldown_per_room`, `predicate`, `custom`.
- `src/middleware.rs` — `Middleware` & `Next` (`logger`, `ignore_self`, custom async layers).
- `src/fmt.rs` — `Reply`, `MessageBuilder`, `read_more` (KakaoTalk `"전체보기"` fold).
- `src/api/` — `IrisApi` async HTTP client covering classic + Iris v0.36+ endpoints.
- `src/db.rs` — `KakaoDb` typed query facade (`ctx.db()`), `db::tables` / `db::cols` constants, live SQLite introspection, and embedded KakaoTalk 26.10.1 DB schema hints ([docs/kakao_db_schema.md](./docs/kakao_db_schema.md)).
- `src/models/` — `ChatContext`, `AppContext`, `ErrorContext`, `Message`, `ChatImage`, `Room`, `User`, `MemberType`, `Avatar`, `EventKind`, `MessageType`.
- `src/kv.rs` — `KvStore` (SQLite `kv_pairs`, 100% compatible with `irispy-client`'s `iris.db`).
- `src/kakaolink/` — Async KakaoLink v4.0 client (`IrisLink`, `KakaoLink`).
- `src/testing.rs` — `MockIrisServer` (real local HTTP + WS) & `TestApp` deterministic runner.
- `src/cli/` — `iris-rs` ad-hoc CLI, systemd service helper, and `init` scaffolder.

## Verification Commands
```bash
cargo test
cargo clippy --all-targets
cargo test --doc
```
