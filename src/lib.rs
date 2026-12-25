#![cfg_attr(docsrs, feature(doc_auto_cfg))]
//! # `iris-rs` — AI-Friendly Rust Framework & CLI for Iris (KakaoTalk Bot Backend)
//!
//! `iris-rs` is a modern async Rust port and evolution of `irispy-client` designed for
//! both **AI-assisted bot development** and **ad-hoc CLI automation**.
//!
//! Its architecture borrows familiar concepts from modern Discord/web Rust frameworks
//! (`serenity`, `poise`, `axum`, `grammY`):
//! - [`Client`] / [`Bot`] builder with configurable prefixes, concurrency, WS Ping/Pong keepalive, exponential-backoff reconnect, graceful shutdown, `.validate()`, `.manifest_json()`, and built-in HTTP webhook receiver (`serve_webhook`)
//! - Composable [`Router`]s (mergeable feature modules with scoped checks & middleware)
//! - [`Command`] and nested subcommand groups (`Command::group("todo").subcommand(...)`) + auto-generated `!help`
//! - Quote-aware typed [`Args`] parser (`args.next::<i64>()?`, `args.take_flag("--all")`, `args.take_option_as::<u32>("--limit")?`)
//! - Async [`Middleware`] layers, two-phase [`Check`] / [`Guard`] pre-conditions, and optional Serenity-style [`EventHandler`] trait
//! - Interactive [`ChatContext::ask`] / [`ChatContext::confirm`] / [`ChatContext::wait_for_event`] collectors and `.every(...)` scheduler
//! - Fluent [`Reply`] & [`MessageBuilder`] (including KakaoTalk `"전체보기"` fold and `split_chunks`)
//! - Full coverage of Iris HTTP APIs (classic + Iris v0.36+ lookup/history/search/reactions/deleted recovery) and typed [`KakaoDb`] helpers
//! - SQLite [`KvStore`] / [`NamespacedKv`] compatible with `irispy-client`'s `iris.db` (`kv_pairs`) with atomic `update_async`
//! - Async KakaoLink v4.0 template sender (when the `kakaolink` Cargo feature is enabled)
//! - First-class offline [`testing::TestApp`] & [`testing::MockIrisServer`] for zero-device testing
//!
//! ## Quick Start
//! ```no_run
//! use iris_rs::prelude::*;
//!
//! #[tokio::main]
//! async fn main() -> Result<()> {
//!     Client::builder("127.0.0.1:3000")?
//!         .prefix("!")
//!         .middleware(Middleware::logger())
//!         .on_command("hi", |ctx| async move {
//!             ctx.reply(format!("Hello, {}!", ctx.sender_name())).await?;
//!             Ok(())
//!         })
//!         .with_help("help")
//!         .run()
//!         .await
//! }
//! ```

pub mod api;
pub mod args;
pub mod bot;
#[cfg(feature = "cli")]
pub mod cli;
pub mod command;
pub mod db;
pub mod endpoint;
pub mod error;
pub mod fmt;
pub mod guard;
#[cfg(feature = "kakaolink")]
pub mod kakaolink;
pub mod kv;
pub mod middleware;
pub mod models;
pub mod testing;

/// Embedded compact AI/LLM documentation (`llms.txt`).
pub const LLMS_TXT: &str = include_str!("../llms.txt");

/// Embedded end-to-end host/Redroid/KakaoTalk/Iris setup playbook (`docs/setup_guide.md`).
pub const SETUP_GUIDE_MD: &str = include_str!("../docs/setup_guide.md");

pub use api::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_HTTP_TIMEOUT, DEFAULT_MAX_DOWNLOAD_BYTES,
    DEFAULT_MAX_GET_RETRIES, IrisApi, MediaInput, MediaKind, RoomMessagesQuery, SearchRequest,
    SqlQuery,
};
pub use args::Args;
pub use bot::{Bot, BotManifest, Client, CommandManifest, EventHandler, SubcommandManifest};
pub use command::{Command, Router};
pub use db::{
    AttachedDb, ChatLogMetaRecord, ChatLogRecord, ChatRoomRecord, ChatThreadRecord, ColumnInfo,
    KAKAO_DB_SCHEMA_MD, KakaoDb, OpenChatMemberRecord, OpenLinkRecord, OpenProfileRecord,
    UserMessageCount,
};
pub use endpoint::{IrisEndpoint, read_dotenv_key};
pub use error::{Error, Result, ResultExt};
pub use fmt::{MessageBuilder, Reply, read_more, see_more_separator, split_chunks};
pub use guard::{BoxFuture, Check, Guard, GuardOutcome};
#[cfg(feature = "kakaolink")]
pub use kakaolink::{
    IrisLink, KakaoLink, KakaoLinkError, KakaoLinkSendRequest, SearchFrom, SearchRoomType,
};
pub use kv::{KakaoLinkConfig, KvEntry, KvStore, NamespacedKv};
pub use middleware::{Middleware, Next};
pub use models::{
    AppContext, Avatar, ChatContext, ChatImage, CommandInfo, ErrorContext, EventKind, FeedEvent,
    FeedMember, FileAttachment, MemberType, Message, MessageExtension, MessageType, RawIrisEvent,
    Room, RoomType, User,
};

/// Recommended single-line import for bot code: `use iris_rs::prelude::*;`.
pub mod prelude {
    pub use crate::api::{
        IrisApi, MediaInput, MediaKind, RoomMessagesQuery, SearchRequest, SqlQuery,
    };
    pub use crate::args::Args;
    pub use crate::bail;
    pub use crate::bot::{Bot, BotManifest, Client, EventHandler};
    pub use crate::command::{Command, Router};
    pub use crate::db::KakaoDb;
    pub use crate::endpoint::IrisEndpoint;
    pub use crate::error::{Error, Result, ResultExt};
    pub use crate::fmt::{MessageBuilder, Reply, read_more, split_chunks};
    pub use crate::guard::{BoxFuture, Check, Guard, GuardOutcome};
    #[cfg(feature = "kakaolink")]
    pub use crate::kakaolink::{IrisLink, KakaoLinkSendRequest, SearchFrom, SearchRoomType};
    pub use crate::kv::{KvStore, NamespacedKv};
    pub use crate::middleware::{Middleware, Next};
    pub use crate::models::{
        AppContext, ChatContext, ChatImage, CommandInfo, ErrorContext, EventKind, FeedEvent,
        FeedMember, FileAttachment, MemberType, Message, MessageType, Room, RoomType, User,
    };
}
