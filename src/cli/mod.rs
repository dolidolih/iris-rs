//! Full-featured ad-hoc & developer CLI for Iris (`iris-rs`).
//!
//! Designed for both **human terminal use** and **AI agent / Unix shell pipelines**:
//! - `--json` / `--format text|json|jsonl|compact`
//! - Auto-loads `.env` (`IRIS_URL`, `IRIS_DB`)
//! - Ad-hoc `send` (with stdin & `--room-name`), live `listen` (with JSONL & `--exec`),
//!   `rooms`, `user`, `history`, `msg`, `search`, `query`, `decrypt`, `kakaolink`,
//!   `config`, `doctor`, `daemon`, `purge-logs`, `admin`, `ban`, `kv`, `init`, `service`, `setup`, `iris`, `llms`, `schema`.

pub mod iris_ctl;
pub mod scaffold;
pub mod service;
pub mod setup;

use std::io::{self, IsTerminal, Read};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args as ClapArgs, Parser, Subcommand, ValueEnum};
use futures_util::{SinkExt, StreamExt};
use regex::Regex;
use serde_json::{Value, json};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::api::{IrisApi, MediaInput, RoomMessagesQuery, SearchRequest, json_as_i32, json_as_i64};
use crate::endpoint::IrisEndpoint;
use crate::error::{Error, Result};
use crate::kv::KvStore;
use crate::models::{MessageType, RawIrisEvent};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat {
    Text,
    Json,
    Jsonl,
    Compact,
}

#[derive(Debug, Parser)]
#[command(
    name = "iris-rs",
    version,
    about = "AI-friendly KakaoTalk (Iris) CLI & Rust bot framework tool",
    long_about = "Interact with an Iris server ad-hoc from the shell, stream live KakaoTalk events,\nquery/search history, manage iris.db, or scaffold an AI-ready Rust bot project."
)]
pub struct Cli {
    /// Iris server URL (e.g. 127.0.0.1:3000 or http://host:3000). Reads IRIS_URL and .env.
    #[arg(short, long, global = true, env = "IRIS_URL")]
    pub url: Option<String>,

    /// Output format (text, json, jsonl, compact).
    #[arg(short, long, global = true, value_enum, default_value_t = OutputFormat::Text)]
    pub format: OutputFormat,

    /// Shorthand for --format json.
    #[arg(long, global = true)]
    pub json: bool,

    /// Path to SQLite KV database (default: iris.db or IRIS_DB).
    #[arg(long, global = true, env = "IRIS_DB")]
    pub db: Option<PathBuf>,

    /// Suppress non-essential status lines.
    #[arg(short, long, global = true)]
    pub quiet: bool,

    #[command(subcommand)]
    pub command: Commands,
}

impl Cli {
    pub fn effective_format(&self) -> OutputFormat {
        if self.json {
            OutputFormat::Json
        } else {
            self.format
        }
    }

    pub fn resolve_url(&self) -> String {
        self.url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| {
                std::env::var("IRIS_URL")
                    .ok()
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
            })
            .or_else(|| read_dotenv_key("IRIS_URL"))
            .unwrap_or_else(|| "127.0.0.1:3000".to_owned())
    }

    pub fn resolve_db_path(&self) -> PathBuf {
        self.db
            .as_ref()
            .filter(|p| !p.as_os_str().is_empty())
            .cloned()
            .or_else(|| {
                std::env::var("IRIS_DB")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
                    .map(PathBuf::from)
            })
            .or_else(|| read_dotenv_key("IRIS_DB").map(PathBuf::from))
            .unwrap_or_else(|| PathBuf::from("iris.db"))
    }
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Send a text message, images, or media file to a room (supports stdin & --room-name).
    Send(SendArgs),

    /// Stream live WebSocket events from Iris (supports JSONL, filters, --count, and --exec hooks).
    Listen(ListenArgs),

    /// List recent rooms or inspect a room's metadata, members, or open-links.
    Rooms(RoomsArgs),

    /// Inspect a user's profile and display name.
    User {
        /// KakaoTalk user ID.
        user_id: i64,
    },

    /// Read paginated message history from a chat room.
    History(HistoryArgs),

    /// Inspect a single message log, adjacent messages, reactions, or deleted message recovery.
    Msg(MsgArgs),

    /// Full-text search messages via Iris's SQLCipher index.
    Search(SearchArgs),

    /// Run a raw SQL query against KakaoTalk's DB via POST /query.
    Query {
        /// SQL statement (use `?` placeholders for bind values).
        sql: String,
        /// Optional bind parameters (integer strings auto-parse as i64).
        bind: Vec<String>,
        /// Repeatable string bind parameter (always bound as SQL string without i64 coercion,
        /// e.g. `"01234"` or `"-1"`). Appended after any positional `bind` values.
        #[arg(long = "bind-str", allow_hyphen_values = true)]
        bind_str: Vec<String>,
    },

    /// Decrypt a KakaoTalk ciphertext payload via POST /decrypt.
    Decrypt {
        /// Encryption type integer (`v.enc`).
        enc: i32,
        /// Base64-encoded ciphertext.
        b64_ciphertext: String,
        /// Optional user ID seed (defaults to bot_id on server).
        #[arg(long)]
        user_id: Option<i64>,
    },

    /// Configure KakaoLink credentials or send a KakaoLink template ad-hoc.
    #[cfg(feature = "kakaolink")]
    Kakaolink {
        #[command(subcommand)]
        action: KakaoLinkCmd,
    },

    /// Diagnose Iris server health, config, WebSocket connectivity, and SQLCipher status.
    Doctor,

    /// View or update Iris server configuration (/config).
    Config {
        #[command(subcommand)]
        action: ConfigCmd,
    },

    /// Control the Iris Android daemon (stop or restart).
    Daemon {
        /// Command to send to Iris daemon.
        #[arg(value_enum)]
        action: DaemonAction,
    },

    /// Permanently purge chat_logs older than N days (requires --yes).
    PurgeLogs {
        /// Cutoff age in days (decimals allowed, e.g. 0.5 = 12 hours).
        #[arg(long, allow_hyphen_values = true)]
        days: f64,
        /// Confirm destructive deletion.
        #[arg(long)]
        yes: bool,
    },

    /// Manage admin user IDs in iris.db.
    Admin {
        #[command(subcommand)]
        action: AdminCmd,
    },

    /// Manage banned user IDs in iris.db.
    Ban {
        #[command(subcommand)]
        action: BanCmd,
    },

    /// Inspect or modify the SQLite KV store (iris.db).
    Kv {
        #[command(subcommand)]
        action: KvCmd,
    },

    /// Scaffold a new AI-ready iris-rs Rust bot project.
    Init(InitArgs),

    /// Create or manage a Linux systemd service unit for a bot.
    Service {
        #[command(subcommand)]
        action: ServiceCmd,
    },

    /// Bootstrap a full Redroid + Aurora Store + KakaoTalk + Iris host (Linux/Arch/Ubuntu/WSL2).
    Setup {
        #[command(subcommand)]
        action: setup::SetupCmd,
    },

    /// Native cross-platform Iris Android lifecycle control over ADB (replaces iris_control / iris_control.ps1).
    Iris {
        #[command(subcommand)]
        action: iris_ctl::IrisCmd,
    },

    /// Print the compact AI/LLM developer & CLI handbook (llms.txt) to stdout.
    Llms,

    /// Print the KakaoTalk 26.10+ & Iris DB schema reference, or introspect a live Iris server (--live).
    Schema(SchemaArgs),
}

#[derive(Debug, ClapArgs)]
pub struct SendArgs {
    /// Target room ID (optional if --room-name is supplied).
    #[arg(long = "room", short = 'r', conflicts_with = "room_name")]
    pub room_id: Option<i64>,

    /// Look up target room ID by display name substring (via GET /rooms).
    #[arg(long, conflicts_with = "room_id")]
    pub room_name: Option<String>,

    /// Positional room ID (if --room / --room-name not used) followed by message text.
    /// Use `-` or pipe stdin to send multi-line content.
    pub args: Vec<String>,

    /// Optional KakaoTalk thread ID.
    #[arg(long)]
    pub thread: Option<i64>,

    /// Attach one or more images (local path or HTTP URL).
    #[arg(long = "image", short = 'i')]
    pub images: Vec<String>,

    /// Attach a single video/audio/file media (local path or HTTP URL).
    #[arg(long)]
    pub media: Option<String>,
}

#[derive(Debug, ClapArgs)]
pub struct ListenArgs {
    /// Filter by room ID or room name substring.
    #[arg(long)]
    pub room: Option<String>,

    /// Filter by exact numeric room ID.
    #[arg(long)]
    pub room_id: Option<i64>,

    /// Filter by v.origin (e.g. MSG, NEWMEM, DELMEM, SYNCDLMSG). Repeatable.
    #[arg(long)]
    pub origin: Vec<String>,

    /// Filter by message type name (e.g. text, photo, video, deleted). Repeatable.
    #[arg(long = "type")]
    pub msg_type: Vec<String>,

    /// Only emit messages whose text matches this regular expression.
    #[arg(long = "match")]
    pub pattern: Option<String>,

    /// Exit automatically after receiving N matching events.
    #[arg(short = 'n', long)]
    pub count: Option<usize>,

    /// Execute a shell command (`sh -c`) for every matching event with IRIS_* env vars set.
    /// Runs asynchronously without blocking WebSocket Ping/Pong reception.
    #[arg(long)]
    pub exec: Option<String>,

    /// Maximum concurrent `--exec` hook processes (default: 8). Set to 1 for sequential hooks.
    #[arg(long, default_value_t = 8)]
    pub exec_concurrency: usize,

    /// Do not reconnect if the WebSocket closes.
    #[arg(long)]
    pub no_reconnect: bool,
}

#[derive(Debug, ClapArgs)]
pub struct RoomsArgs {
    /// Maximum number of recent rooms to fetch (1..=100).
    #[arg(long, default_value_t = 30)]
    pub limit: u32,

    /// Filter room list by name substring.
    #[arg(long)]
    pub search: Option<String>,

    /// Show members of a specific room ID.
    #[arg(long, conflicts_with_all = ["meta", "links"])]
    pub members: Option<i64>,

    /// Show full metadata of a specific room ID.
    #[arg(long, conflicts_with_all = ["members", "links"])]
    pub meta: Option<i64>,

    /// Show open-link metadata of a specific room ID.
    #[arg(long, conflicts_with_all = ["members", "meta"])]
    pub links: Option<i64>,
}

#[derive(Debug, ClapArgs)]
pub struct HistoryArgs {
    /// Chat room ID.
    pub room_id: i64,
    /// Number of messages (1..=100).
    #[arg(short = 'n', long, default_value_t = 20)]
    pub limit: u32,
    /// Cursor: messages with id < before.
    #[arg(long, conflicts_with_all = ["after", "around"])]
    pub before: Option<i64>,
    /// Cursor: messages with id > after.
    #[arg(long, conflicts_with_all = ["before", "around"])]
    pub after: Option<i64>,
    /// Cursor: messages around id.
    #[arg(long, conflicts_with_all = ["before", "after"])]
    pub around: Option<i64>,
    /// Filter by sender user ID.
    #[arg(long)]
    pub user: Option<i64>,
    /// Filter by comma-separated type names (e.g. text,photo).
    #[arg(long)]
    pub types: Option<String>,
    /// Filter messages created at or after this Unix epoch timestamp (seconds).
    #[arg(long = "from")]
    pub from_created_at: Option<i64>,
    /// Filter messages created at or before this Unix epoch timestamp (seconds).
    #[arg(long = "to")]
    pub to_created_at: Option<i64>,
}

#[derive(Debug, ClapArgs)]
pub struct MsgArgs {
    /// Snowflake chat log ID.
    pub log_id: i64,
    /// Fetch N-th previous message in the same room.
    #[arg(long, conflicts_with_all = ["next", "reactions", "deleted"])]
    pub prev: Option<u32>,
    /// Fetch N-th next message in the same room.
    #[arg(long, conflicts_with_all = ["prev", "reactions", "deleted"])]
    pub next: Option<u32>,
    /// Fetch emoji reactions attached to this message.
    #[arg(long, conflicts_with_all = ["prev", "next", "deleted"])]
    pub reactions: bool,
    /// Recover original text if this message (or marker) was deleted.
    #[arg(long, conflicts_with_all = ["prev", "next", "reactions"])]
    pub deleted: bool,
}

#[derive(Debug, ClapArgs)]
pub struct SearchArgs {
    /// Search query string.
    pub query: String,
    #[arg(short = 'n', long, default_value_t = 20)]
    pub limit: u32,
    #[arg(long)]
    pub room: Option<i64>,
    #[arg(long)]
    pub user: Option<i64>,
    #[arg(long)]
    pub types: Option<String>,
    /// Filter messages created at or after this Unix epoch timestamp (seconds).
    #[arg(long = "from")]
    pub from_created_at: Option<i64>,
    /// Filter messages created at or before this Unix epoch timestamp (seconds).
    #[arg(long = "to")]
    pub to_created_at: Option<i64>,
}

#[cfg(feature = "kakaolink")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum KakaoLinkFromArg {
    All,
    Friends,
    Chatrooms,
}

#[cfg(feature = "kakaolink")]
impl From<KakaoLinkFromArg> for crate::SearchFrom {
    fn from(arg: KakaoLinkFromArg) -> Self {
        match arg {
            KakaoLinkFromArg::All => Self::All,
            KakaoLinkFromArg::Friends => Self::Friends,
            KakaoLinkFromArg::Chatrooms => Self::Chatrooms,
        }
    }
}

#[cfg(feature = "kakaolink")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum KakaoLinkRoomTypeArg {
    All,
    OpenMulti,
    OpenDirect,
    Multi,
    Direct,
    Memo,
}

#[cfg(feature = "kakaolink")]
impl From<KakaoLinkRoomTypeArg> for crate::SearchRoomType {
    fn from(arg: KakaoLinkRoomTypeArg) -> Self {
        match arg {
            KakaoLinkRoomTypeArg::All => Self::All,
            KakaoLinkRoomTypeArg::OpenMulti => Self::OpenMultiChat,
            KakaoLinkRoomTypeArg::OpenDirect => Self::OpenDirectChat,
            KakaoLinkRoomTypeArg::Multi => Self::MultiChat,
            KakaoLinkRoomTypeArg::Direct => Self::DirectChat,
            KakaoLinkRoomTypeArg::Memo => Self::MemoChat,
        }
    }
}

#[cfg(feature = "kakaolink")]
#[derive(Debug, Subcommand)]
pub enum KakaoLinkCmd {
    /// Save KakaoLink app_key and origin into iris.db.
    Config { app_key: String, origin: String },
    /// Send a KakaoLink custom template message right from the CLI.
    Send {
        /// Target chatroom title or friend nickname.
        receiver: String,
        /// Kakao Developers custom template ID.
        template_id: i64,
        /// Template arguments as JSON object (default: "{}").
        #[arg(long, default_value = "{}")]
        args: String,
        /// Match receiver name by substring instead of exact match.
        #[arg(long)]
        contains: bool,
        /// Where to search for the receiver (`all`, `friends`, `chatrooms`).
        #[arg(long, value_enum, default_value_t = KakaoLinkFromArg::All)]
        from: KakaoLinkFromArg,
        /// Filter target chat room type (`all`, `open-multi`, `open-direct`, `multi`, `direct`, `memo`).
        #[arg(long, value_enum, default_value_t = KakaoLinkRoomTypeArg::All)]
        room_type: KakaoLinkRoomTypeArg,
        /// Override app_key stored in iris.db.
        #[arg(long)]
        app_key: Option<String>,
        /// Override origin stored in iris.db.
        #[arg(long)]
        origin: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ConfigKey {
    Endpoint,
    Botname,
    Dbrate,
    Sendrate,
    Botport,
    Types,
    Extension,
    Systemevents,
}

impl ConfigKey {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Endpoint => "endpoint",
            Self::Botname => "botname",
            Self::Dbrate => "dbrate",
            Self::Sendrate => "sendrate",
            Self::Botport => "botport",
            Self::Types => "types",
            Self::Extension => "extension",
            Self::Systemevents => "systemevents",
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum ConfigCmd {
    /// Show current Iris server configuration.
    Get,
    /// Update a server configuration item.
    Set {
        /// Configuration key to update.
        #[arg(value_enum)]
        key: ConfigKey,
        /// New value (comma-separated for `types`, or empty string to clear; true/false for booleans).
        #[arg(allow_hyphen_values = true)]
        value: String,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum DaemonAction {
    Stop,
    Restart,
}

#[derive(Debug, Subcommand)]
pub enum AdminCmd {
    Add { user_id: i64 },
    Del { user_id: i64 },
    List,
}

#[derive(Debug, Subcommand)]
pub enum BanCmd {
    Add {
        user_id: i64,
    },
    Del {
        user_id: i64,
    },
    /// List all banned users, or check a specific user ID.
    List {
        user_id: Option<i64>,
    },
}

#[derive(Debug, Subcommand)]
pub enum KvCmd {
    Get {
        key: String,
    },
    /// Store a value (parsed as JSON if valid, otherwise saved as a JSON string).
    Put {
        key: String,
        value: String,
        /// Always store value as a raw JSON string without JSON auto-parsing.
        #[arg(long)]
        string: bool,
    },
    Del {
        key: String,
    },
    List,
    Search {
        query: String,
    },
    SearchKey {
        query: String,
    },
    SearchJson {
        dot_path: String,
        query: String,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum TemplateArg {
    Modular,
    Minimal,
}

#[derive(Debug, ClapArgs)]
pub struct InitArgs {
    /// Target project directory (defaults to current directory).
    pub dir: Option<PathBuf>,
    /// Project layout template (`modular` with routers + tests, or `minimal` single-file).
    #[arg(long, value_enum, default_value_t = TemplateArg::Modular)]
    pub template: TemplateArg,
    /// Default Iris server URL written to .env.
    #[arg(long, default_value = "127.0.0.1:3000")]
    pub iris_url: String,
    /// Local path to `iris-rs` crate (uses GitHub dependency if omitted).
    #[arg(long, conflicts_with = "iris_rs_version")]
    pub iris_rs_path: Option<PathBuf>,
    /// Pin a crates.io version for `iris-rs` instead of the GitHub repository (e.g. `0.1`).
    #[arg(long, conflicts_with = "iris_rs_path")]
    pub iris_rs_version: Option<String>,
    /// Overwrite existing files.
    #[arg(long)]
    pub force: bool,
}

#[derive(Debug, ClapArgs)]
pub struct SchemaArgs {
    /// Query the live Iris server (`PRAGMA database_list` + `sqlite_master` / `table_info`) instead of printing the embedded handbook.
    #[arg(long)]
    pub live: bool,

    /// Inspect columns of a specific table in --live mode (e.g. `db1.chat_logs` or `db2.open_chat_member`).
    #[arg(long)]
    pub table: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum ServiceCmd {
    Create {
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long)]
        name: Option<String>,
        /// Linux user account to run the service under (defaults to $USER or root; ignored with --user-service).
        #[arg(long)]
        user: Option<String>,
        #[arg(long)]
        binary: Option<PathBuf>,
        #[arg(long)]
        env_file: Option<PathBuf>,
        #[arg(long)]
        working_dir: Option<PathBuf>,
        #[arg(long)]
        enable: bool,
        /// Install as a per-user systemd unit (`~/.config/systemd/user`, `systemctl --user`, no sudo).
        #[arg(long)]
        user_service: bool,
        /// Omit passing endpoint as a positional ExecStart arg (rely solely on Environment=IRIS_URL=...).
        #[arg(long)]
        no_endpoint_arg: bool,
        /// Print generated unit file to stdout without touching systemd directories.
        #[arg(long)]
        dry_run: bool,
    },
    Start {
        name: Option<String>,
        /// Target a per-user systemd service (`systemctl --user`).
        #[arg(long)]
        user_service: bool,
    },
    Stop {
        name: Option<String>,
        /// Target a per-user systemd service (`systemctl --user`).
        #[arg(long)]
        user_service: bool,
    },
    Restart {
        name: Option<String>,
        /// Target a per-user systemd service (`systemctl --user`).
        #[arg(long)]
        user_service: bool,
    },
    Status {
        name: Option<String>,
        /// Target a per-user systemd service (`systemctl --user`).
        #[arg(long)]
        user_service: bool,
    },
}

/// Entry point invoked by `src/bin/iris-rs.rs` (and callable directly in integration tests).
pub async fn run_cli(cli: Cli) -> Result<()> {
    let fmt = cli.effective_format();
    let quiet = cli.quiet;
    let url = cli.resolve_url();
    let db_path = cli.resolve_db_path();

    match cli.command {
        Commands::Llms => {
            match fmt {
                OutputFormat::Text => print!("{}", crate::LLMS_TXT),
                _ => print_json(&json!({ "content": crate::LLMS_TXT }), fmt),
            }
            Ok(())
        }

        Commands::Schema(args) => handle_schema(&url, args, fmt, quiet).await,

        Commands::Init(args) => {
            let target_dir = match args.dir {
                Some(d) => d,
                None => std::env::current_dir()?,
            };
            let resolved_for_name = std::fs::canonicalize(&target_dir).ok().or_else(|| {
                let abs = if target_dir.is_absolute() {
                    target_dir.clone()
                } else {
                    std::env::current_dir().ok()?.join(&target_dir)
                };
                if abs.file_name().is_some() {
                    Some(abs)
                } else {
                    std::env::current_dir().ok()
                }
            });
            let project_name = resolved_for_name
                .as_deref()
                .and_then(|p| p.file_name())
                .and_then(|n| n.to_str())
                .filter(|s| !s.is_empty() && *s != "." && *s != "..")
                .unwrap_or("my-iris-bot")
                .to_owned();
            let template = match args.template {
                TemplateArg::Modular => scaffold::ScaffoldTemplate::Modular,
                TemplateArg::Minimal => scaffold::ScaffoldTemplate::Minimal,
            };
            let summary = scaffold::scaffold_project(&scaffold::InitOptions {
                target_dir,
                project_name,
                iris_url: args.iris_url,
                template,
                iris_rs_path: args.iris_rs_path,
                iris_rs_version: args.iris_rs_version,
                force: args.force,
            })?;

            match fmt {
                OutputFormat::Json | OutputFormat::Jsonl | OutputFormat::Compact => {
                    print_json(
                        &json!({
                            "target_dir": summary.target_dir,
                            "created": summary.created,
                            "skipped": summary.skipped,
                        }),
                        fmt,
                    );
                }
                OutputFormat::Text => {
                    if !quiet {
                        println!(
                            "Initialized iris-rs project in {}",
                            summary.target_dir.display()
                        );
                        for p in &summary.created {
                            println!("  + {}", p.display());
                        }
                        for p in &summary.skipped {
                            println!(
                                "  = {} (kept existing; pass --force to overwrite)",
                                p.display()
                            );
                        }
                        println!("\nNext steps:");
                        println!("  cargo test   # verify offline with TestApp");
                        println!("  cargo run    # connect to Iris");
                    }
                }
            }
            Ok(())
        }

        Commands::Send(args) => handle_send(&url, args, fmt, quiet).await,
        Commands::Listen(args) => handle_listen(&url, args, fmt, quiet).await,
        Commands::Rooms(args) => handle_rooms(&url, args, fmt).await,

        Commands::User { user_id } => {
            let api = IrisApi::from_url(&url)?;
            let profile = api.get_user(user_id).await?;
            match fmt {
                OutputFormat::Text => match profile {
                    Some(u) => {
                        println!("id: {}", u.id);
                        println!("name: {}", u.name.as_deref().unwrap_or("(unknown)"));
                        if let Some(av) = u.profile_image_url {
                            println!("avatar: {av}");
                        }
                    }
                    None => println!("User {user_id} not found."),
                },
                _ => print_json(&json!(profile), fmt),
            }
            Ok(())
        }

        Commands::History(args) => handle_history(&url, args, fmt).await,
        Commands::Msg(args) => handle_msg(&url, args, fmt).await,
        Commands::Search(args) => handle_search(&url, args, fmt).await,

        Commands::Query {
            sql,
            bind,
            bind_str,
        } => {
            let api = IrisApi::from_url(&url)?;
            let mut bind_vals: Vec<Value> = bind
                .into_iter()
                .map(|s| {
                    if let Ok(n) = s.parse::<i64>() {
                        json!(n)
                    } else {
                        Value::String(s)
                    }
                })
                .collect();
            bind_vals.extend(bind_str.into_iter().map(Value::String));
            let rows = api.query(&sql, bind_vals).await?;
            match fmt {
                OutputFormat::Text => {
                    if rows.is_empty() {
                        println!("(0 rows)");
                    } else {
                        for (idx, row) in rows.iter().enumerate() {
                            println!("[{idx}] {}", serde_json::to_string(row)?);
                        }
                    }
                }
                OutputFormat::Jsonl => {
                    for row in &rows {
                        println!("{}", serde_json::to_string(row)?);
                    }
                }
                _ => print_json(&json!({ "rows": rows }), fmt),
            }
            Ok(())
        }

        Commands::Decrypt {
            enc,
            b64_ciphertext,
            user_id,
        } => {
            let api = IrisApi::from_url(&url)?;
            let plain = api.decrypt(enc, &b64_ciphertext, user_id).await?;
            match fmt {
                OutputFormat::Text => println!("{plain}"),
                _ => print_json(&json!({ "plain_text": plain }), fmt),
            }
            Ok(())
        }

        #[cfg(feature = "kakaolink")]
        Commands::Kakaolink { action } => match action {
            KakaoLinkCmd::Config { app_key, origin } => {
                let kv = KvStore::open(&db_path)?;
                kv.set_kakaolink_config(&app_key, &origin)?;
                match fmt {
                    OutputFormat::Text => {
                        if !quiet {
                            println!(
                                "Saved KakaoLink config to {}: app_key={app_key}, origin={origin}",
                                db_path.display()
                            );
                        }
                    }
                    _ => print_json(
                        &json!({ "ok": true, "app_key": app_key, "origin": origin }),
                        fmt,
                    ),
                }
                Ok(())
            }
            KakaoLinkCmd::Send {
                receiver,
                template_id,
                args,
                contains,
                from,
                room_type,
                app_key,
                origin,
            } => {
                let template_args: Value = serde_json::from_str(&args)?;
                let (resolved_key, resolved_origin) = match (app_key, origin) {
                    (Some(k), Some(o)) => (k, o),
                    (opt_k, opt_o) => {
                        let kv = KvStore::open(&db_path)?;
                        let stored = kv
                            .kakaolink_config()?
                            .ok_or(Error::KakaoLink(crate::KakaoLinkError::MissingConfig))?;
                        (
                            opt_k.unwrap_or(stored.app_key),
                            opt_o.unwrap_or(stored.origin),
                        )
                    }
                };
                let link = crate::IrisLink::new(&url, resolved_key, resolved_origin)?;
                let req = crate::KakaoLinkSendRequest::new(&receiver, template_id, template_args)
                    .search_exact(!contains)
                    .search_from(from.into())
                    .search_room_type(room_type.into());
                link.send(req).await?;
                match fmt {
                    OutputFormat::Text => {
                        if !quiet {
                            println!("Sent KakaoLink template {template_id} to '{receiver}'.");
                        }
                    }
                    _ => print_json(
                        &json!({ "ok": true, "receiver": receiver, "template_id": template_id }),
                        fmt,
                    ),
                }
                Ok(())
            }
        },

        Commands::Doctor => handle_doctor(&url, fmt).await,

        Commands::Config { action } => {
            let api = IrisApi::from_url(&url)?;
            match action {
                ConfigCmd::Get => {
                    let cfg = api.get_config().await?;
                    match fmt {
                        OutputFormat::Text => {
                            println!("bot_name:            {}", cfg.bot_name);
                            println!("bot_id:              {}", cfg.bot_id);
                            println!("bot_http_port:       {}", cfg.bot_http_port);
                            println!("web_server_endpoint: {}", cfg.web_server_endpoint);
                            println!("db_polling_rate:     {} ms", cfg.db_polling_rate);
                            println!("message_send_rate:   {} ms", cfg.message_send_rate);
                            println!("enable_extension:    {}", cfg.enable_extension);
                            println!("include_sys_events:  {}", cfg.include_system_events);
                            println!("broadcast_types:     {:?}", cfg.broadcast_types);
                        }
                        _ => print_json(&json!(cfg), fmt),
                    }
                    Ok(())
                }
                ConfigCmd::Set { key, value } => {
                    let resp = match key {
                        ConfigKey::Endpoint => api.set_webhook_endpoint(&value).await?,
                        ConfigKey::Botname => api.set_bot_name(&value).await?,
                        ConfigKey::Dbrate => {
                            let ms: i64 = value.parse().map_err(|_| {
                                Error::InvalidInput(format!(
                                    "invalid dbrate '{value}': expected a non-negative integer"
                                ))
                            })?;
                            if ms < 0 {
                                return Err(Error::InvalidInput(format!(
                                    "dbrate must be >= 0 (got {ms})"
                                )));
                            }
                            api.set_db_polling_rate(ms).await?
                        }
                        ConfigKey::Sendrate => {
                            let ms: i64 = value.parse().map_err(|_| {
                                Error::InvalidInput(format!(
                                    "invalid sendrate '{value}': expected a non-negative integer"
                                ))
                            })?;
                            if ms < 0 {
                                return Err(Error::InvalidInput(format!(
                                    "sendrate must be >= 0 (got {ms})"
                                )));
                            }
                            api.set_message_send_rate(ms).await?
                        }
                        ConfigKey::Botport => {
                            let port: u16 = value.parse().map_err(|_| {
                                Error::InvalidInput(format!(
                                    "invalid botport '{value}': expected integer 1..=65535"
                                ))
                            })?;
                            if port == 0 {
                                return Err(Error::InvalidInput(
                                    "botport must be between 1 and 65535 (got 0)".into(),
                                ));
                            }
                            api.set_bot_port(port).await?
                        }
                        ConfigKey::Types => {
                            let list: Vec<&str> = value
                                .split(',')
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .collect();
                            api.set_broadcast_types(&list).await?
                        }
                        ConfigKey::Extension => {
                            let enable: bool = value.parse().map_err(|_| {
                                Error::InvalidInput("expected 'true' or 'false'".into())
                            })?;
                            api.set_extension_enabled(enable).await?
                        }
                        ConfigKey::Systemevents => {
                            let enable: bool = value.parse().map_err(|_| {
                                Error::InvalidInput("expected 'true' or 'false'".into())
                            })?;
                            api.set_system_events_enabled(enable).await?
                        }
                    };
                    match fmt {
                        OutputFormat::Text => {
                            if !quiet {
                                println!(
                                    "Updated {}: {} ({})",
                                    key.as_str(),
                                    resp.success,
                                    resp.message.as_deref().unwrap_or("")
                                );
                            }
                        }
                        _ => print_json(&json!(resp), fmt),
                    }
                    Ok(())
                }
            }
        }

        Commands::Daemon { action } => {
            let api = IrisApi::from_url(&url)?;
            let cmd = match action {
                DaemonAction::Stop => "stop",
                DaemonAction::Restart => "restart",
            };
            let resp = api.process_command(cmd).await?;
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        println!(
                            "Daemon {cmd}: {} ({})",
                            resp.success,
                            resp.message.as_deref().unwrap_or("")
                        );
                    }
                }
                _ => print_json(&json!(resp), fmt),
            }
            Ok(())
        }

        Commands::PurgeLogs { days, yes } => {
            if !days.is_finite() || days <= 0.0 {
                return Err(Error::InvalidInput(format!(
                    "--days must be a positive finite number (got {days})"
                )));
            }
            if !yes {
                return Err(Error::InvalidInput(
                    "Refusing to delete chat_logs without `--yes`. Re-run with `--yes` to confirm."
                        .into(),
                ));
            }
            let api = IrisApi::from_url(&url)?;
            let res = api.purge_chat_logs(days).await?;
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        println!(
                            "Deleted {} chat_logs older than {} days.",
                            res.deleted, res.cutoff_days
                        );
                    }
                }
                _ => print_json(&json!(res), fmt),
            }
            Ok(())
        }

        Commands::Admin { action } => handle_admin(&db_path, action, fmt, quiet),
        Commands::Ban { action } => handle_ban(&db_path, action, fmt, quiet),
        Commands::Kv { action } => handle_kv(&db_path, action, fmt, quiet),

        Commands::Service { action } => match action {
            ServiceCmd::Create {
                endpoint,
                name,
                user,
                binary,
                env_file,
                working_dir,
                enable,
                user_service,
                no_endpoint_arg,
                dry_run,
            } => service::handle_create(service::ServiceCreateOptions {
                endpoint,
                default_endpoint: Some(url),
                name,
                user,
                binary,
                env_file,
                working_dir,
                enable,
                dry_run,
                user_service,
                no_endpoint_arg,
                quiet,
                format: fmt,
            }),
            ServiceCmd::Start { name, user_service } => {
                service::handle_action("start", name, user_service, fmt, quiet)
            }
            ServiceCmd::Stop { name, user_service } => {
                service::handle_action("stop", name, user_service, fmt, quiet)
            }
            ServiceCmd::Restart { name, user_service } => {
                service::handle_action("restart", name, user_service, fmt, quiet)
            }
            ServiceCmd::Status { name, user_service } => {
                service::handle_action("status", name, user_service, fmt, quiet)
            }
        },

        Commands::Setup { action } => setup::handle_setup_cmd(action, &url, fmt, quiet).await,
        Commands::Iris { action } => iris_ctl::handle_iris_cmd(action, &url, fmt, quiet).await,
    }
}

async fn handle_schema(url: &str, args: SchemaArgs, fmt: OutputFormat, quiet: bool) -> Result<()> {
    if !args.live && args.table.is_none() {
        match fmt {
            OutputFormat::Text => print!("{}", crate::KAKAO_DB_SCHEMA_MD),
            _ => print_json(&json!({ "content": crate::KAKAO_DB_SCHEMA_MD }), fmt),
        }
        return Ok(());
    }

    let db = IrisApi::from_url(url)?.db();
    if let Some(table_spec) = args.table {
        let (schema, table) = match table_spec.split_once('.') {
            Some((s, t)) => (s, t),
            None => ("db1", table_spec.as_str()),
        };
        let cols = db.table_columns(schema, table).await?;
        if cols.is_empty() {
            return Err(Error::InvalidInput(format!(
                "table '{schema}.{table}' not found or has no columns"
            )));
        }
        match fmt {
            OutputFormat::Text => {
                println!("Columns of {schema}.{table}:");
                for c in &cols {
                    let pk = if c.pk > 0 {
                        format!(" PK({})", c.pk)
                    } else {
                        String::new()
                    };
                    let nn = if c.not_null { " NOT NULL" } else { "" };
                    let def = c
                        .default_value
                        .as_deref()
                        .map(|d| format!(" DEFAULT {d}"))
                        .unwrap_or_default();
                    println!(
                        "  {:2}  {:<28} {}{}{}{}",
                        c.cid, c.name, c.col_type, nn, pk, def
                    );
                }
            }
            _ => print_json(
                &json!({ "schema": schema, "table": table, "columns": cols }),
                fmt,
            ),
        }
        return Ok(());
    }

    let dbs = db.attached_databases().await?;
    let mut schema_tables = serde_json::Map::new();
    let mut schema_errors = serde_json::Map::new();
    for attached in &dbs {
        if attached.name == "main" {
            continue;
        }
        match db.tables(&attached.name).await {
            Ok(tables) => {
                schema_tables.insert(attached.name.clone(), json!(tables));
            }
            Err(err) => {
                if !quiet {
                    emit_cli_warning(
                        fmt,
                        &format!(
                            "failed to list tables for schema '{}': {err}",
                            attached.name
                        ),
                    );
                }
                schema_errors.insert(attached.name.clone(), json!(err.to_string()));
                schema_tables.insert(attached.name.clone(), json!([]));
            }
        }
    }

    match fmt {
        OutputFormat::Text => {
            println!("Attached SQLite databases on {url}:");
            for d in &dbs {
                println!(
                    "  [{}] {:<6} {}",
                    d.seq,
                    d.name,
                    if d.file.is_empty() {
                        ":memory:"
                    } else {
                        &d.file
                    }
                );
                if let Some(err) = schema_errors.get(&d.name).and_then(Value::as_str) {
                    println!("       [WARN] failed to list tables: {err}");
                } else if let Some(tbls) = schema_tables.get(&d.name).and_then(Value::as_array) {
                    let names: Vec<&str> = tbls.iter().filter_map(Value::as_str).collect();
                    println!("       tables ({}): {}", names.len(), names.join(", "));
                }
            }
            println!("\nTip: inspect columns with `iris-rs schema --live --table db1.chat_logs`");
        }
        _ => {
            let mut body = json!({ "databases": dbs, "tables": schema_tables });
            if !schema_errors.is_empty() {
                body["errors"] = Value::Object(schema_errors);
            }
            print_json(&body, fmt);
        }
    }
    Ok(())
}

async fn handle_send(url: &str, args: SendArgs, fmt: OutputFormat, quiet: bool) -> Result<()> {
    let api = IrisApi::from_url(url)?;

    let (room_id, msg_tokens) = if let Some(id) = args.room_id {
        (id, args.args)
    } else if let Some(ref name_query) = args.room_name {
        let rooms = api.list_rooms(Some(500)).await?;
        let exact: Vec<_> = rooms
            .iter()
            .filter(|r| r.name.as_deref() == Some(name_query.as_str()))
            .collect();
        let found = if exact.len() == 1 {
            exact[0]
        } else if exact.len() > 1 {
            let candidates = exact
                .iter()
                .map(|r| format!("{}: {}", r.id, r.name.as_deref().unwrap_or("(unnamed)")))
                .collect::<Vec<_>>()
                .join(", ");
            return Err(Error::InvalidInput(format!(
                "ambiguous --room-name '{name_query}' matched {} rooms ({candidates}). Use --room <id>.",
                exact.len()
            )));
        } else {
            let partial: Vec<_> = rooms
                .iter()
                .filter(|r| {
                    r.name
                        .as_deref()
                        .is_some_and(|n| n.contains(name_query.as_str()))
                })
                .collect();
            match partial.as_slice() {
                [] => {
                    return Err(Error::InvalidInput(format!(
                        "no room found matching --room-name '{name_query}'"
                    )));
                }
                [only] => *only,
                many => {
                    let candidates = many
                        .iter()
                        .map(|r| format!("{}: {}", r.id, r.name.as_deref().unwrap_or("(unnamed)")))
                        .collect::<Vec<_>>()
                        .join(", ");
                    return Err(Error::InvalidInput(format!(
                        "ambiguous --room-name '{name_query}' matched {} rooms ({candidates}). Use --room <id> or a more specific name.",
                        many.len()
                    )));
                }
            }
        };
        let id = found.id_i64().ok_or_else(|| {
            Error::Message(format!("invalid room id '{}' returned by /rooms", found.id))
        })?;
        (id, args.args)
    } else if let Some((first, rest)) = args.args.split_first() {
        let id = first.parse::<i64>().map_err(|_| {
            Error::InvalidInput(format!(
                "expected numeric room_id (or pass --room-name), got '{first}'"
            ))
        })?;
        (id, rest.to_vec())
    } else {
        return Err(Error::InvalidInput(
            "provide <room_id>, --room <id>, or --room-name <name>".into(),
        ));
    };

    let mut message_text = if msg_tokens.len() == 1 && msg_tokens[0] == "-" {
        let mut s = String::new();
        io::stdin().read_to_string(&mut s)?;
        Some(s.trim_end_matches(['\r', '\n']).to_owned())
    } else if !msg_tokens.is_empty() {
        Some(msg_tokens.join(" "))
    } else if !io::stdin().is_terminal() {
        let mut s = String::new();
        io::stdin().read_to_string(&mut s)?;
        let trimmed = s.trim_end_matches(['\r', '\n']).to_owned();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        }
    } else {
        None
    };

    if message_text.is_none() && args.images.is_empty() && args.media.is_none() {
        return Err(Error::InvalidInput(
            "nothing to send: provide message text, stdin, --image, or --media".into(),
        ));
    }

    let mut results = Vec::new();
    if let Some(text) = message_text.take() {
        let resp = api.reply(room_id, text, args.thread).await?;
        results.push(json!({ "kind": "text", "response": resp }));
    }

    if !args.images.is_empty() {
        let inputs: Vec<MediaInput> = args.images.into_iter().map(media_input_from_arg).collect();
        let resp = api.reply_images(room_id, inputs, args.thread).await?;
        results.push(json!({ "kind": "images", "response": resp }));
    }

    if let Some(media_arg) = args.media {
        let input = media_input_from_arg(media_arg);
        let resp = api.reply_media(room_id, input, args.thread).await?;
        results.push(json!({ "kind": "media", "response": resp }));
    }

    match fmt {
        OutputFormat::Text => {
            if !quiet {
                println!("Sent {} payload(s) to room {room_id}.", results.len());
            }
        }
        _ => print_json(&json!({ "room_id": room_id, "sent": results }), fmt),
    }
    Ok(())
}

fn media_input_from_arg(arg: String) -> MediaInput {
    if arg.starts_with("http://") || arg.starts_with("https://") {
        MediaInput::url(arg)
    } else {
        MediaInput::file(arg)
    }
}

fn raw_field_str(raw: &Value, key: &str) -> String {
    match raw.get(key) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

async fn handle_listen(url: &str, args: ListenArgs, fmt: OutputFormat, quiet: bool) -> Result<()> {
    let endpoint = IrisEndpoint::parse(url)?;
    let matcher = match &args.pattern {
        Some(p) => Some(Regex::new(p)?),
        None => None,
    };

    let exec_sem = Arc::new(Semaphore::new(args.exec_concurrency.max(1)));
    let mut exec_tasks: JoinSet<()> = JoinSet::new();
    let mut seen: usize = 0;

    'outer: loop {
        if !quiet && matches!(fmt, OutputFormat::Text) {
            eprintln!("Connecting to {} ...", endpoint.ws_url());
        }

        let connect = tokio::select! {
            _ = tokio::signal::ctrl_c() => break 'outer,
            res = tokio::time::timeout(
                Duration::from_secs(15),
                tokio_tungstenite::connect_async(endpoint.ws_url()),
            ) => res,
        };
        let connect = match connect {
            Ok(res) => res,
            Err(_) => {
                let err_msg = format!(
                    "WebSocket connect timed out after 15s ({})",
                    endpoint.ws_url()
                );
                if args.no_reconnect {
                    return Err(Error::WebSocket(err_msg));
                }
                if !quiet {
                    emit_cli_warning(fmt, &format!("{err_msg} (retrying in 3s)"));
                }
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => break 'outer,
                    _ = tokio::time::sleep(Duration::from_secs(3)) => continue 'outer,
                }
            }
        };
        match connect {
            Ok((ws, _)) => {
                if !quiet && matches!(fmt, OutputFormat::Text) {
                    eprintln!("Connected. Streaming events (Ctrl-C to exit)...");
                }
                let (mut write, mut read) = ws.split();
                loop {
                    while exec_tasks.try_join_next().is_some() {}

                    let msg = tokio::select! {
                        _ = tokio::signal::ctrl_c() => {
                            let _ = write.send(WsMessage::Close(None)).await;
                            break 'outer;
                        }
                        m = read.next() => m,
                    };

                    let text = match msg {
                        Some(Ok(WsMessage::Text(text))) => text,
                        Some(Ok(WsMessage::Ping(payload))) => {
                            if let Err(err) = write.send(WsMessage::Pong(payload)).await {
                                if !quiet {
                                    emit_cli_warning(fmt, &format!("WebSocket pong failed: {err}"));
                                }
                                break;
                            }
                            continue;
                        }
                        Some(Ok(WsMessage::Pong(_)))
                        | Some(Ok(WsMessage::Binary(_)))
                        | Some(Ok(WsMessage::Frame(_))) => continue,
                        Some(Ok(WsMessage::Close(_))) | None => break,
                        Some(Err(err)) => {
                            if !quiet {
                                emit_cli_warning(fmt, &format!("WebSocket receive error: {err}"));
                            }
                            break;
                        }
                    };

                    let Ok(ev) = serde_json::from_str::<RawIrisEvent>(&text) else {
                        continue;
                    };

                    let room_id = raw_field_str(&ev.raw, "chat_id");
                    let room_name = ev.room.as_deref().unwrap_or("");
                    let sender_id = raw_field_str(&ev.raw, "user_id");
                    let sender_name = ev.sender.as_deref().unwrap_or("Unknown");
                    let msg_id = raw_field_str(&ev.raw, "id");
                    let msg_type_code = ev.raw.get("type").and_then(json_as_i32).unwrap_or(0);
                    let v_json: Value = ev.raw["v"]
                        .as_str()
                        .and_then(|s| serde_json::from_str(s).ok())
                        .unwrap_or(Value::Null);
                    let origin = v_json["origin"].as_str().unwrap_or("");
                    let type_name = ev
                        .extension
                        .as_ref()
                        .and_then(|e| e.type_name.as_deref())
                        .unwrap_or_else(|| MessageType::classify(msg_type_code, origin));

                    if let Some(target_room_id) = args.room_id {
                        let ev_room_id = ev.raw.get("chat_id").and_then(json_as_i64);
                        if ev_room_id != Some(target_room_id) {
                            continue;
                        }
                    }
                    if let Some(ref rf) = args.room
                        && room_id != *rf
                        && !room_name.contains(rf.as_str())
                    {
                        continue;
                    }
                    if !args.origin.is_empty()
                        && !args.origin.iter().any(|o| o.eq_ignore_ascii_case(origin))
                    {
                        continue;
                    }
                    if !args.msg_type.is_empty()
                        && !args
                            .msg_type
                            .iter()
                            .any(|t| t.eq_ignore_ascii_case(type_name))
                    {
                        continue;
                    }
                    if let Some(ref rx) = matcher
                        && !rx.is_match(&ev.msg)
                    {
                        continue;
                    }

                    match fmt {
                        OutputFormat::Text => {
                            println!(
                                "[{origin}:{type_name}] [{room_name}({room_id})] {sender_name}({sender_id}): {}",
                                ev.msg
                            );
                        }
                        OutputFormat::Jsonl | OutputFormat::Compact => {
                            println!("{}", serde_json::to_string(&ev)?);
                        }
                        OutputFormat::Json => {
                            println!("{}", serde_json::to_string_pretty(&ev)?);
                        }
                    }

                    if let Some(ref exec_cmd) = args.exec {
                        let permit = tokio::select! {
                            _ = tokio::signal::ctrl_c() => {
                                let _ = write.send(WsMessage::Close(None)).await;
                                break 'outer;
                            }
                            res = exec_sem.clone().acquire_owned() => match res {
                                Ok(p) => p,
                                Err(_) => break 'outer,
                            }
                        };

                        let event_json = serde_json::to_string(&ev)?;
                        let exec_cmd = exec_cmd.clone();
                        let url_owned = url.to_owned();
                        let room_id_owned = room_id.clone();
                        let room_name_owned = room_name.to_owned();
                        let sender_id_owned = sender_id.clone();
                        let sender_name_owned = sender_name.to_owned();
                        let msg_owned = ev.msg.clone();
                        let msg_id_owned = msg_id.clone();
                        let origin_owned = origin.to_owned();
                        let type_name_owned = type_name.to_owned();

                        exec_tasks.spawn(async move {
                            let _permit = permit;
                            let status = tokio::process::Command::new("sh")
                                .arg("-c")
                                .arg(&exec_cmd)
                                .env("IRIS_URL", url_owned)
                                .env("IRIS_ROOM_ID", room_id_owned)
                                .env("IRIS_ROOM_NAME", room_name_owned)
                                .env("IRIS_SENDER_ID", sender_id_owned)
                                .env("IRIS_SENDER_NAME", sender_name_owned)
                                .env("IRIS_MSG", msg_owned)
                                .env("IRIS_MSG_ID", msg_id_owned)
                                .env("IRIS_ORIGIN", origin_owned)
                                .env("IRIS_TYPE", type_name_owned)
                                .env("IRIS_EVENT_JSON", event_json)
                                .stdout(Stdio::inherit())
                                .stderr(Stdio::inherit())
                                .status()
                                .await;
                            match status {
                                Ok(exit) if !exit.success() => {
                                    if !quiet {
                                        emit_cli_warning(
                                            fmt,
                                            &format!("--exec exited with {exit}"),
                                        );
                                    }
                                }
                                Ok(_) => {}
                                Err(err) => {
                                    if !quiet {
                                        emit_cli_warning(fmt, &format!("--exec failed: {err}"));
                                    }
                                }
                            }
                        });
                    }

                    seen += 1;
                    if let Some(limit) = args.count
                        && seen >= limit
                    {
                        let _ = write.send(WsMessage::Close(None)).await;
                        break 'outer;
                    }
                }
            }
            Err(err) => {
                if args.no_reconnect {
                    return Err(Error::WebSocket(err.to_string()));
                }
                if !quiet {
                    emit_cli_warning(
                        fmt,
                        &format!("WebSocket connect error: {err} (retrying in 3s)"),
                    );
                }
            }
        }

        if args.no_reconnect {
            break;
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = tokio::time::sleep(Duration::from_secs(3)) => {}
        }
    }

    // Drain any in-flight `--exec` hooks cleanly (capped at 10s or a second Ctrl-C).
    if !exec_tasks.is_empty() {
        let drain = async { while exec_tasks.join_next().await.is_some() {} };
        tokio::select! {
            _ = drain => {}
            _ = tokio::time::sleep(Duration::from_secs(10)) => {
                if !quiet {
                    emit_cli_warning(
                        fmt,
                        "Timed out waiting 10s for --exec hooks to finish; aborting remaining tasks.",
                    );
                }
                exec_tasks.abort_all();
            }
            _ = tokio::signal::ctrl_c() => {
                if !quiet {
                    emit_cli_warning(
                        fmt,
                        "Interrupted while draining --exec hooks; aborting remaining tasks.",
                    );
                }
                exec_tasks.abort_all();
            }
        }
    }
    Ok(())
}

async fn handle_rooms(url: &str, args: RoomsArgs, fmt: OutputFormat) -> Result<()> {
    let api = IrisApi::from_url(url)?;

    if let Some(room_id) = args.members {
        let members = api.get_room_members(room_id).await?;
        match fmt {
            OutputFormat::Text => {
                for m in &members {
                    println!(
                        "{}\t{}",
                        m.user_id,
                        m.nickname.as_deref().unwrap_or("(unknown)")
                    );
                }
            }
            OutputFormat::Jsonl => {
                for m in &members {
                    println!("{}", serde_json::to_string(m)?);
                }
            }
            _ => print_json(&json!({ "room_id": room_id, "members": members }), fmt),
        }
        return Ok(());
    }

    if let Some(room_id) = args.meta {
        let meta = api.get_room_meta(room_id).await?;
        print_json(
            &json!(meta),
            if fmt == OutputFormat::Text {
                OutputFormat::Json
            } else {
                fmt
            },
        );
        return Ok(());
    }

    if let Some(room_id) = args.links {
        let links = api.get_room_links(room_id).await?;
        print_json(
            &json!(links),
            if fmt == OutputFormat::Text {
                OutputFormat::Json
            } else {
                fmt
            },
        );
        return Ok(());
    }

    let mut rooms = api.list_rooms(Some(args.limit)).await?;
    if let Some(ref q) = args.search {
        rooms.retain(|r| r.name.as_deref().is_some_and(|n| n.contains(q.as_str())));
    }

    match fmt {
        OutputFormat::Text => {
            if rooms.is_empty() {
                println!("(no rooms)");
            } else {
                for r in &rooms {
                    println!(
                        "{}\t{}\t{}",
                        r.id,
                        r.name.as_deref().unwrap_or("(unnamed)"),
                        r.updated_at.as_deref().unwrap_or("")
                    );
                }
            }
        }
        OutputFormat::Jsonl => {
            for r in &rooms {
                println!("{}", serde_json::to_string(r)?);
            }
        }
        _ => print_json(&json!({ "rooms": rooms }), fmt),
    }
    Ok(())
}

async fn handle_history(url: &str, args: HistoryArgs, fmt: OutputFormat) -> Result<()> {
    let api = IrisApi::from_url(url)?;
    let mut query = RoomMessagesQuery::new().limit(args.limit);
    if let Some(b) = args.before {
        query = query.before(b);
    } else if let Some(a) = args.after {
        query = query.after(a);
    } else if let Some(ar) = args.around {
        query = query.around(ar);
    }
    if let Some(uid) = args.user {
        query = query.user_id(uid);
    }
    if let (Some(f), Some(t)) = (args.from_created_at, args.to_created_at)
        && f > t
    {
        return Err(Error::InvalidInput(format!(
            "--from ({f}) must be <= --to ({t})"
        )));
    }
    if let Some(ts) = args.types {
        query = query.types(ts.split(',').map(str::trim).filter(|s| !s.is_empty()));
    }
    if let Some(from) = args.from_created_at {
        query.from_created_at = Some(from);
    }
    if let Some(to) = args.to_created_at {
        query.to_created_at = Some(to);
    }

    let page = api.get_room_messages(args.room_id, &query).await?;
    match fmt {
        OutputFormat::Text => {
            for item in &page.items {
                let id = raw_field_str(&item.raw, "id");
                let sender = item.sender.as_deref().unwrap_or("Unknown");
                println!("[{id}] {sender}: {}", item.msg);
            }
            if page.has_more
                && let Some(ref cur) = page.next_cursor
            {
                let cursor_flag = if args.after.is_some() {
                    "--after"
                } else {
                    "--before"
                };
                println!("--- more available: {cursor_flag} {cur} ---");
            }
        }
        OutputFormat::Jsonl => {
            for item in &page.items {
                println!("{}", serde_json::to_string(item)?);
            }
        }
        _ => print_json(&json!(page), fmt),
    }
    Ok(())
}

async fn handle_msg(url: &str, args: MsgArgs, fmt: OutputFormat) -> Result<()> {
    let api = IrisApi::from_url(url)?;

    if args.reactions {
        let rx = api.get_reactions(args.log_id).await?;
        match fmt {
            OutputFormat::Text => {
                if rx.is_empty() {
                    println!("(no reactions)");
                } else {
                    for r in &rx {
                        println!(
                            "{} x{} (id={:?})",
                            r.label.as_deref().unwrap_or("?"),
                            r.count,
                            r.id
                        );
                    }
                }
            }
            OutputFormat::Jsonl => {
                for r in &rx {
                    println!("{}", serde_json::to_string(r)?);
                }
            }
            _ => print_json(&json!({ "log_id": args.log_id, "reactions": rx }), fmt),
        }
        return Ok(());
    }

    if args.deleted {
        let rec = api.get_deleted_chat(args.log_id).await?;
        match fmt {
            OutputFormat::Text => match rec {
                Some(d) => {
                    println!(
                        "deleted: {} (by {})",
                        d.deleted,
                        d.who.as_deref().unwrap_or("?")
                    );
                    if let Some(orig) = d.original {
                        println!(
                            "original [{}]: {}",
                            orig.sender.as_deref().unwrap_or("?"),
                            orig.msg
                        );
                    }
                }
                None => println!("Not a deleted message."),
            },
            _ => print_json(&json!(rec), fmt),
        }
        return Ok(());
    }

    let frame = if let Some(n) = args.prev {
        api.get_previous_frame(args.log_id, n).await?
    } else if let Some(n) = args.next {
        api.get_next_frame(args.log_id, n).await?
    } else {
        api.get_chat(args.log_id).await?
    };

    match fmt {
        OutputFormat::Text => match frame {
            Some(ev) => {
                println!(
                    "[{}] [{}] {}: {}",
                    raw_field_str(&ev.raw, "id"),
                    ev.room.as_deref().unwrap_or(""),
                    ev.sender.as_deref().unwrap_or("Unknown"),
                    ev.msg
                );
            }
            None => println!("Message not found."),
        },
        _ => print_json(&json!(frame), fmt),
    }
    Ok(())
}

async fn handle_search(url: &str, args: SearchArgs, fmt: OutputFormat) -> Result<()> {
    let api = IrisApi::from_url(url)?;
    let mut req = SearchRequest::new(&args.query).limit(args.limit);
    if let Some(r) = args.room {
        req = req.room(r);
    }
    if let Some(u) = args.user {
        req = req.user_id(u);
    }
    if let (Some(f), Some(t)) = (args.from_created_at, args.to_created_at)
        && f > t
    {
        return Err(Error::InvalidInput(format!(
            "--from ({f}) must be <= --to ({t})"
        )));
    }
    if let Some(ts) = args.types {
        req = req.types(ts.split(',').map(str::trim).filter(|s| !s.is_empty()));
    }
    if let Some(from) = args.from_created_at {
        req.from_created_at = Some(from);
    }
    if let Some(to) = args.to_created_at {
        req.to_created_at = Some(to);
    }

    let hits = api.search(&req).await?;
    match fmt {
        OutputFormat::Text => {
            if hits.is_empty() {
                println!("(no hits)");
            } else {
                for h in &hits {
                    let meta = match (&h.room_name, &h.sender_name) {
                        (Some(r), Some(s)) => format!(" [{r} / {s}]"),
                        (Some(r), None) => format!(" [{r}]"),
                        _ => String::new(),
                    };
                    println!("[{}]{meta} {}", h.id, h.preview);
                }
            }
        }
        OutputFormat::Jsonl => {
            for h in &hits {
                println!("{}", serde_json::to_string(h)?);
            }
        }
        _ => print_json(&json!({ "hits": hits }), fmt),
    }
    Ok(())
}

async fn handle_doctor(url: &str, fmt: OutputFormat) -> Result<()> {
    let endpoint = IrisEndpoint::parse(url)?;
    let api = IrisApi::new(endpoint.clone())
        .with_timeout(Duration::from_secs(5))
        .with_max_get_retries(0);

    let cfg_probe = async {
        match tokio::time::timeout(Duration::from_secs(5), api.get_config()).await {
            Ok(res) => res,
            Err(_) => Err(Error::msg("GET /config timed out after 5s")),
        }
    };
    let status_probe = async {
        match tokio::time::timeout(Duration::from_secs(5), api.process_status()).await {
            Ok(res) => res,
            Err(_) => Err(Error::msg("GET /process-status timed out after 5s")),
        }
    };
    let ws_url = endpoint.ws_url();
    let ws_probe = async {
        match tokio::time::timeout(
            Duration::from_secs(5),
            tokio_tungstenite::connect_async(ws_url),
        )
        .await
        {
            Ok(Ok((mut ws, _))) => {
                let _ = tokio::time::timeout(Duration::from_secs(1), ws.close(None)).await;
                Ok(())
            }
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("WebSocket connect timed out after 5s".to_owned()),
        }
    };

    let (config, status, ws_res) = tokio::join!(cfg_probe, status_probe, ws_probe);
    let ws_ok = ws_res.is_ok();

    match fmt {
        OutputFormat::Text => {
            println!("Iris Doctor — {}", endpoint.http_base());
            match &config {
                Ok(c) => println!(
                    "  [OK]   GET /config         bot='{}' id={} port={}",
                    c.bot_name, c.bot_id, c.bot_http_port
                ),
                Err(e) => println!("  [FAIL] GET /config         {e}"),
            }
            match &status {
                Ok(s) => {
                    let mut parts = Vec::new();
                    if let Some(v) = s.server_running {
                        parts.push(format!("running={v}"));
                    }
                    if let Some(v) = s.db_observing {
                        parts.push(format!("observing={v}"));
                    }
                    if let Some(v) = s.bot_id_resolved {
                        parts.push(format!("bot_id_resolved={v}"));
                    }
                    if let Some(v) = s.ws_subscribers {
                        parts.push(format!("ws_subs={v}"));
                    }
                    println!("  [OK]   GET /process-status {}", parts.join(" "));
                    if let Some(ref sc) = s.sqlcipher {
                        println!(
                            "         SQLCipher           loaded={} source={:?} crypto_db={:?} user_db={:?}",
                            sc.loaded,
                            sc.source,
                            sc.crypto_database_readable,
                            sc.crypto_user_database_readable
                        );
                    }
                }
                Err(e) => println!("  [WARN] GET /process-status {e} (older Iris server?)"),
            }
            match &ws_res {
                Ok(()) => println!("  [OK]   WS  /ws             {ws_url}"),
                Err(e) => println!("  [FAIL] WS  /ws             {ws_url} ({e})"),
            }
        }
        _ => print_json(
            &json!({
                "endpoint": endpoint.http_base(),
                "ws_url": ws_url,
                "ws_ok": ws_ok,
                "ws_error": ws_res.as_ref().err(),
                "config": config.as_ref().ok(),
                "config_error": config.as_ref().err().map(ToString::to_string),
                "process_status": status.as_ref().ok(),
                "process_status_error": status.as_ref().err().map(ToString::to_string),
            }),
            fmt,
        ),
    }

    if config.is_err() || !ws_ok {
        let mut reasons = Vec::new();
        if let Err(ref e) = config {
            reasons.push(format!("GET /config failed: {e}"));
        }
        if let Err(ref e) = ws_res {
            reasons.push(format!("WS /ws failed: {e}"));
        }
        return Err(Error::msg(format!(
            "Iris doctor checks failed for {}: {}",
            endpoint.http_base(),
            reasons.join("; ")
        )));
    }
    Ok(())
}

fn handle_admin(db_path: &Path, action: AdminCmd, fmt: OutputFormat, quiet: bool) -> Result<()> {
    let kv = KvStore::open(db_path)?;
    match action {
        AdminCmd::Add { user_id } => {
            let added = kv.add_admin(user_id)?;
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        if added {
                            println!("Added admin {user_id}.");
                        } else {
                            println!("User {user_id} is already an admin.");
                        }
                    }
                }
                _ => print_json(&json!({ "added": added, "user_id": user_id }), fmt),
            }
        }
        AdminCmd::Del { user_id } => {
            let removed = kv.remove_admin(user_id)?;
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        if removed {
                            println!("Removed admin {user_id}.");
                        } else {
                            println!("User {user_id} was not in admin list.");
                        }
                    }
                }
                _ => print_json(&json!({ "removed": removed, "user_id": user_id }), fmt),
            }
        }
        AdminCmd::List => {
            let admins = kv.admins()?;
            match fmt {
                OutputFormat::Text => {
                    if admins.is_empty() {
                        if !quiet {
                            println!("Admin list is empty.");
                        }
                    } else {
                        for id in &admins {
                            println!("- {id}");
                        }
                    }
                }
                OutputFormat::Jsonl => {
                    for id in &admins {
                        println!("{}", json!({ "user_id": id }));
                    }
                }
                _ => print_json(&json!({ "admins": admins }), fmt),
            }
        }
    }
    Ok(())
}

fn handle_ban(db_path: &Path, action: BanCmd, fmt: OutputFormat, quiet: bool) -> Result<()> {
    let kv = KvStore::open(db_path)?;
    match action {
        BanCmd::Add { user_id } => {
            let added = kv.add_ban(user_id)?;
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        if added {
                            println!("Banned user {user_id}.");
                        } else {
                            println!("User {user_id} is already banned.");
                        }
                    }
                }
                _ => print_json(&json!({ "added": added, "user_id": user_id }), fmt),
            }
        }
        BanCmd::Del { user_id } => {
            let removed = kv.remove_ban(user_id)?;
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        if removed {
                            println!("Unbanned user {user_id}.");
                        } else {
                            println!("User {user_id} was not banned.");
                        }
                    }
                }
                _ => print_json(&json!({ "removed": removed, "user_id": user_id }), fmt),
            }
        }
        BanCmd::List { user_id } => match user_id {
            Some(uid) => {
                let banned = kv.is_banned(uid)?;
                match fmt {
                    OutputFormat::Text => {
                        if banned {
                            println!("User {uid} IS banned.");
                        } else {
                            println!("User {uid} is NOT banned.");
                        }
                    }
                    _ => print_json(&json!({ "user_id": uid, "banned": banned }), fmt),
                }
            }
            None => {
                let bans = kv.bans()?;
                match fmt {
                    OutputFormat::Text => {
                        if bans.is_empty() {
                            if !quiet {
                                println!("Ban list is empty.");
                            }
                        } else {
                            for id in &bans {
                                println!("- {id}");
                            }
                        }
                    }
                    OutputFormat::Jsonl => {
                        for id in &bans {
                            println!("{}", json!({ "user_id": id }));
                        }
                    }
                    _ => print_json(&json!({ "bans": bans }), fmt),
                }
            }
        },
    }
    Ok(())
}

fn handle_kv(db_path: &Path, action: KvCmd, fmt: OutputFormat, quiet: bool) -> Result<()> {
    let kv = KvStore::open(db_path)?;
    match action {
        KvCmd::Get { key } => {
            let val = kv.get_raw(&key)?;
            match fmt {
                OutputFormat::Text => match val {
                    Some(v) => println!("{}", serde_json::to_string_pretty(&v)?),
                    None => println!("(not found)"),
                },
                _ => print_json(&json!({ "key": key, "value": val }), fmt),
            }
        }
        KvCmd::Put { key, value, string } => {
            let parsed = if string {
                Value::String(value)
            } else {
                serde_json::from_str::<Value>(&value).unwrap_or(Value::String(value))
            };
            kv.put(&key, &parsed)?;
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        println!("Stored '{key}'.");
                    }
                }
                _ => print_json(&json!({ "ok": true, "key": key, "value": parsed }), fmt),
            }
        }
        KvCmd::Del { key } => {
            let deleted = kv.delete(&key)?;
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        println!(
                            "{}",
                            if deleted {
                                format!("Deleted '{key}'.")
                            } else {
                                format!("Key '{key}' not found.")
                            }
                        );
                    }
                }
                _ => print_json(&json!({ "deleted": deleted, "key": key }), fmt),
            }
        }
        KvCmd::List => {
            let keys = kv.list_keys()?;
            match fmt {
                OutputFormat::Text => {
                    for k in &keys {
                        println!("{k}");
                    }
                }
                OutputFormat::Jsonl => {
                    for k in &keys {
                        println!("{}", json!({ "key": k }));
                    }
                }
                _ => print_json(&json!({ "keys": keys }), fmt),
            }
        }
        KvCmd::Search { query } => {
            let entries = kv.search(&query)?;
            print_kv_entries(&entries, fmt);
        }
        KvCmd::SearchKey { query } => {
            let entries = kv.search_key(&query)?;
            print_kv_entries(&entries, fmt);
        }
        KvCmd::SearchJson { dot_path, query } => {
            let entries = kv.search_json(&dot_path, &query)?;
            print_kv_entries(&entries, fmt);
        }
    }
    Ok(())
}

fn print_kv_entries(entries: &[crate::KvEntry], fmt: OutputFormat) {
    match fmt {
        OutputFormat::Text => {
            if entries.is_empty() {
                println!("(no matches)");
            } else {
                for e in entries {
                    println!("{} = {}", e.key, e.value);
                }
            }
        }
        OutputFormat::Jsonl => {
            for e in entries {
                println!("{}", serde_json::to_string(e).unwrap_or_default());
            }
        }
        _ => print_json(&json!({ "entries": entries }), fmt),
    }
}

pub(crate) fn print_json(val: &Value, fmt: OutputFormat) {
    match fmt {
        OutputFormat::Compact | OutputFormat::Jsonl => {
            println!("{}", serde_json::to_string(val).unwrap_or_default());
        }
        _ => {
            println!("{}", serde_json::to_string_pretty(val).unwrap_or_default());
        }
    }
}

pub(crate) fn emit_cli_warning(fmt: OutputFormat, msg: &str) {
    match fmt {
        OutputFormat::Text => eprintln!("warning: {msg}"),
        _ => eprintln!("{}", json!({ "warning": msg })),
    }
}

pub(crate) use crate::endpoint::read_dotenv_key;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_dotenv_handles_export_quotes_and_inline_comments() {
        let dir = tempfile::tempdir().unwrap();
        let env_path = dir.path().join(".env");
        let content = r#"
# comment line
IRIS_URL=127.0.0.1:3000 # trailing comment
export IRIS_DB="data/my db.sqlite" # quoted with spaces
export IRIS_SERVICE_NAME='my-bot' # single quoted
ESCAPED="hello \"world\""
HASH_KEEP=foo#bar
EMPTY_COMMENT=# only comment
"#;
        std::fs::write(&env_path, content).unwrap();
        assert_eq!(
            crate::endpoint::read_dotenv_key_from(&env_path, "IRIS_URL").as_deref(),
            Some("127.0.0.1:3000")
        );
        assert_eq!(
            crate::endpoint::read_dotenv_key_from(&env_path, "IRIS_DB").as_deref(),
            Some("data/my db.sqlite")
        );
        assert_eq!(
            crate::endpoint::read_dotenv_key_from(&env_path, "IRIS_SERVICE_NAME").as_deref(),
            Some("my-bot")
        );
        assert_eq!(
            crate::endpoint::read_dotenv_key_from(&env_path, "ESCAPED").as_deref(),
            Some("hello \"world\"")
        );
        assert_eq!(
            crate::endpoint::read_dotenv_key_from(&env_path, "HASH_KEEP").as_deref(),
            Some("foo#bar")
        );
        assert_eq!(
            crate::endpoint::read_dotenv_key_from(&env_path, "EMPTY_COMMENT"),
            None
        );
    }

    #[test]
    fn clap_enforces_mutually_exclusive_flags_and_new_options() {
        // Conflicting flags are rejected by clap
        assert!(
            Cli::try_parse_from(["iris-rs", "send", "--room", "1", "--room-name", "a"]).is_err()
        );
        assert!(
            Cli::try_parse_from(["iris-rs", "history", "1", "--before", "10", "--after", "5"])
                .is_err()
        );
        assert!(
            Cli::try_parse_from(["iris-rs", "msg", "1", "--prev", "1", "--reactions"]).is_err()
        );
        assert!(
            Cli::try_parse_from(["iris-rs", "rooms", "--members", "1", "--meta", "1"]).is_err()
        );
        assert!(
            Cli::try_parse_from([
                "iris-rs",
                "init",
                "--iris-rs-path",
                ".",
                "--iris-rs-version",
                "0.1"
            ])
            .is_err()
        );

        // New options parse cleanly
        let q = Cli::try_parse_from([
            "iris-rs",
            "query",
            "SELECT ?, ?",
            "42",
            "--bind-str",
            "-1",
            "--bind-str",
            "01234",
            "--json",
        ])
        .expect("query --bind-str should parse");
        assert!(q.json);
        match q.command {
            Commands::Query { bind, bind_str, .. } => {
                assert_eq!(bind, vec!["42"]);
                assert_eq!(bind_str, vec!["-1", "01234"]);
            }
            _ => panic!("expected Query"),
        }

        let kv = Cli::try_parse_from(["iris-rs", "kv", "put", "k", "123", "--string"])
            .expect("kv put --string should parse");
        match kv.command {
            Commands::Kv {
                action: KvCmd::Put { string, .. },
            } => assert!(string),
            _ => panic!("expected Kv Put"),
        }

        let hist = Cli::try_parse_from([
            "iris-rs",
            "history",
            "2001",
            "--from",
            "1700000000",
            "--to",
            "1800000000",
        ])
        .expect("history --from/--to should parse");
        match hist.command {
            Commands::History(h) => {
                assert_eq!(h.from_created_at, Some(1_700_000_000));
                assert_eq!(h.to_created_at, Some(1_800_000_000));
            }
            _ => panic!("expected History"),
        }

        let cfg = Cli::try_parse_from(["iris-rs", "config", "set", "botport", "3000"])
            .expect("config set enum should parse");
        match cfg.command {
            Commands::Config {
                action: ConfigCmd::Set { key, .. },
            } => assert_eq!(key, ConfigKey::Botport),
            _ => panic!("expected Config Set"),
        }
        assert!(Cli::try_parse_from(["iris-rs", "config", "set", "bogus", "1"]).is_err());

        let lst = Cli::try_parse_from(["iris-rs", "listen", "--room-id", "2001"])
            .expect("listen --room-id should parse");
        match lst.command {
            Commands::Listen(l) => assert_eq!(l.room_id, Some(2001)),
            _ => panic!("expected Listen"),
        }

        // `setup` & `iris` subcommands parse cleanly
        assert!(Cli::try_parse_from(["iris-rs", "--json", "setup", "status"]).is_ok());
        assert!(Cli::try_parse_from(["iris-rs", "setup", "guide", "--os", "arch"]).is_ok());
        assert!(Cli::try_parse_from(["iris-rs", "setup", "guide", "--os", "wsl2"]).is_ok());
        assert!(Cli::try_parse_from(["iris-rs", "setup", "binder", "--dry-run"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "iris-rs",
                "setup",
                "redroid",
                "--dry-run",
                "--bind",
                "127.0.0.1",
                "--adb-port",
                "5555",
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from(["iris-rs", "setup", "aurora", "--launch", "--dry-run"]).is_ok()
        );
        assert!(Cli::try_parse_from(["iris-rs", "iris", "devices"]).is_ok());
        assert!(Cli::try_parse_from(["iris-rs", "iris", "connect", "127.0.0.1:5555"]).is_ok());
        assert!(
            Cli::try_parse_from(["iris-rs", "iris", "install", "--version", "v0.36.0"]).is_ok()
        );
        assert!(Cli::try_parse_from(["iris-rs", "iris", "start", "--foreground"]).is_ok());
        assert!(Cli::try_parse_from(["iris-rs", "iris", "stop"]).is_ok());
        assert!(Cli::try_parse_from(["iris-rs", "iris", "restart"]).is_ok());
        assert!(Cli::try_parse_from(["iris-rs", "iris", "status"]).is_ok());
        assert!(Cli::try_parse_from(["iris-rs", "iris", "check-kakao"]).is_ok());
    }

    #[cfg(feature = "kakaolink")]
    #[test]
    fn clap_parses_kakaolink_from_and_room_type() {
        let cli = Cli::try_parse_from([
            "iris-rs",
            "kakaolink",
            "send",
            "DevRoom",
            "12345",
            "--from",
            "chatrooms",
            "--room-type",
            "open-multi",
            "--app-key",
            "OVERRIDE_KEY",
        ])
        .expect("kakaolink send flags should parse");
        match cli.command {
            Commands::Kakaolink {
                action:
                    KakaoLinkCmd::Send {
                        from,
                        room_type,
                        app_key,
                        origin,
                        ..
                    },
            } => {
                assert_eq!(from, KakaoLinkFromArg::Chatrooms);
                assert_eq!(room_type, KakaoLinkRoomTypeArg::OpenMulti);
                assert_eq!(app_key.as_deref(), Some("OVERRIDE_KEY"));
                assert_eq!(origin, None);
            }
            _ => panic!("expected Kakaolink Send"),
        }
    }
}
