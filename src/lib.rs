//! # `iris-rs` — AI-Friendly Rust Framework & CLI for Iris (KakaoTalk Bot Backend)
//!
//! `iris-rs` is a modern async Rust port and evolution of `irispy-client` designed for
//! both **AI-assisted bot development** and **ad-hoc CLI automation**.
//!
//! Its architecture borrows familiar concepts from modern Discord/web Rust frameworks
//! (`serenity`, `poise`, `axum`, `grammY`):
//! - [`Client`] / [`Bot`] builder with configurable prefixes, concurrency, auto-reconnect, and graceful shutdown
//! - Composable [`Router`]s (mergeable feature modules with scoped checks & middleware)
//! - [`Command`] and subcommand groups (`Command::group("todo").subcommand(...)`) + auto-generated `!help`
//! - Quote-aware typed [`Args`] parser (`args.next::<i64>()?`, `args.take_flag("--all")`)
//! - Async [`Middleware`] layers and declarative [`Check`] / [`Guard`] pre-conditions
//! - Interactive [`ChatContext::ask`] / [`ChatContext::wait_for_message`] collectors
//! - Fluent [`Reply`] & [`MessageBuilder`] (including KakaoTalk `"전체보기"` fold)
//! - Full coverage of Iris HTTP APIs (classic + Iris v0.36+ lookup/history/search/reactions/deleted recovery)
//! - SQLite [`KvStore`] compatible with `irispy-client`'s `iris.db` (`kv_pairs`)
//! - Async [`IrisLink`] / [`KakaoLink`] v4.0 template sender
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

pub use api::{IrisApi, MediaInput, MediaKind, RoomMessagesQuery, SearchRequest, SqlQuery};
pub use args::Args;
pub use bot::{Bot, BotManifest, Client, CommandManifest, EventHandler, SubcommandManifest};
pub use command::{Command, Router};
pub use db::{KAKAO_DB_SCHEMA_MD, KakaoDb, OpenProfileRecord};
pub use endpoint::IrisEndpoint;
pub use error::{Error, Result, ResultExt};
pub use fmt::{MessageBuilder, Reply, read_more, see_more_separator};
pub use guard::{Check, Guard, GuardOutcome};
#[cfg(feature = "kakaolink")]
pub use kakaolink::{
    IrisLink, KakaoLink, KakaoLinkError, KakaoLinkSendRequest, SearchFrom, SearchRoomType,
};
pub use kv::{KakaoLinkConfig, KvEntry, KvStore};
pub use middleware::{Middleware, Next};
pub use models::{
    AppContext, Avatar, ChatContext, ChatImage, CommandInfo, ErrorContext, EventKind, MemberType,
    Message, MessageExtension, MessageType, RawIrisEvent, Room, User,
};

/// Recommended single-line import for bot code: `use iris_rs::prelude::*;`.
pub mod prelude {
    pub use crate::api::{IrisApi, MediaInput, MediaKind, RoomMessagesQuery, SearchRequest};
    pub use crate::args::Args;
    pub use crate::bail;
    pub use crate::bot::{Bot, Client, EventHandler};
    pub use crate::command::{Command, Router};
    pub use crate::db::KakaoDb;
    pub use crate::endpoint::IrisEndpoint;
    pub use crate::error::{Error, Result, ResultExt};
    pub use crate::fmt::{MessageBuilder, Reply, read_more};
    pub use crate::guard::{Check, Guard, GuardOutcome};
    #[cfg(feature = "kakaolink")]
    pub use crate::kakaolink::{IrisLink, KakaoLinkSendRequest, SearchFrom, SearchRoomType};
    pub use crate::kv::KvStore;
    pub use crate::middleware::{Middleware, Next};
    pub use crate::models::{
        AppContext, ChatContext, ErrorContext, EventKind, MemberType, Message, Room, User,
    };
}
