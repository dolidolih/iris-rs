//! Full-featured ad-hoc & developer CLI for Iris (`iris-rs`).
//!
//! Designed for both **human terminal use** and **AI agent / Unix shell pipelines**:
//! - `--json` / `--format text|json|jsonl|compact`
//! - Auto-loads `.env` (`IRIS_URL`, `IRIS_DB`)
//! - Ad-hoc `send` (with stdin & `--room-name`), live `listen` (with JSONL & `--exec`),
//!   `rooms`, `user`, `history`, `msg`, `search`, `query`, `decrypt`, `kakaolink`,
//!   `config`, `doctor`, `daemon`, `purge-logs`, `admin`, `ban`, `kv`, `init`, `service`, `llms`.

pub mod scaffold;
pub mod service;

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

use crate::api::{IrisApi, MediaInput, RoomMessagesQuery, SearchRequest, json_as_i32};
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
    #[arg(short, long, global = true)]
    pub url: Option<String>,

    /// Output format (text, json, jsonl, compact).
    #[arg(short, long, global = true, value_enum, default_value_t = OutputFormat::Text)]
    pub format: OutputFormat,

    /// Shorthand for --format json.
    #[arg(long, global = true)]
    pub json: bool,

    /// Path to SQLite KV database (default: iris.db or IRIS_DB).
    #[arg(long, global = true)]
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
            .clone()
            .or_else(|| std::env::var("IRIS_URL").ok().filter(|s| !s.is_empty()))
            .or_else(|| read_dotenv_key("IRIS_URL"))
            .unwrap_or_else(|| "127.0.0.1:3000".to_owned())
    }

    pub fn resolve_db_path(&self) -> PathBuf {
        self.db
            .clone()
            .or_else(|| {
                std::env::var("IRIS_DB")
                    .ok()
                    .filter(|s| !s.is_empty())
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
        /// Optional bind parameters.
        bind: Vec<String>,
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
        #[arg(long)]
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

    /// Print the compact AI/LLM developer & CLI handbook (llms.txt) to stdout.
    Llms,

    /// Print the KakaoTalk 26.10+ & Iris DB schema reference, or introspect a live Iris server (--live).
    Schema(SchemaArgs),
}

#[derive(Debug, ClapArgs)]
pub struct SendArgs {
    /// Target room ID (optional if --room-name is supplied).
    #[arg(long = "room", short = 'r')]
    pub room_id: Option<i64>,

    /// Look up target room ID by display name substring (via GET /rooms).
    #[arg(long)]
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
    #[arg(long)]
    pub members: Option<i64>,

    /// Show full metadata of a specific room ID.
    #[arg(long)]
    pub meta: Option<i64>,

    /// Show open-link metadata of a specific room ID.
    #[arg(long)]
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
    #[arg(long)]
    pub before: Option<i64>,
    /// Cursor: messages with id > after.
    #[arg(long)]
    pub after: Option<i64>,
    /// Cursor: messages around id.
    #[arg(long)]
    pub around: Option<i64>,
    /// Filter by sender user ID.
    #[arg(long)]
    pub user: Option<i64>,
    /// Filter by comma-separated type names (e.g. text,photo).
    #[arg(long)]
    pub types: Option<String>,
}

#[derive(Debug, ClapArgs)]
pub struct MsgArgs {
    /// Snowflake chat log ID.
    pub log_id: i64,
    /// Fetch N-th previous message in the same room.
    #[arg(long)]
    pub prev: Option<u32>,
    /// Fetch N-th next message in the same room.
    #[arg(long)]
    pub next: Option<u32>,
    /// Fetch emoji reactions attached to this message.
    #[arg(long)]
    pub reactions: bool,
    /// Recover original text if this message (or marker) was deleted.
    #[arg(long)]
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
        /// Override app_key stored in iris.db.
        #[arg(long)]
        app_key: Option<String>,
        /// Override origin stored in iris.db.
        #[arg(long)]
        origin: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum ConfigCmd {
    /// Show current Iris server configuration.
    Get,
    /// Update a server configuration item.
    Set {
        /// Key: endpoint | botname | dbrate | sendrate | botport | types | extension | systemevents
        key: String,
        /// New value (comma-separated for `types`, or empty string to clear; true/false for booleans).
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
    #[arg(long)]
    pub iris_rs_path: Option<PathBuf>,
    /// Pin a crates.io version for `iris-rs` instead of the GitHub repository (e.g. `0.1`).
    #[arg(long)]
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
        #[arg(long)]
        binary: Option<PathBuf>,
        #[arg(long)]
        env_file: Option<PathBuf>,
        #[arg(long)]
        working_dir: Option<PathBuf>,
        #[arg(long)]
        enable: bool,
        /// Print generated unit file to stdout without touching /etc/systemd/system.
        #[arg(long)]
        dry_run: bool,
    },
    Start {
        name: Option<String>,
    },
    Stop {
        name: Option<String>,
    },
    Restart {
        name: Option<String>,
    },
    Status {
        name: Option<String>,
    },
}

/// Entry point invoked by `src/bin/iris-rs.rs` (and callable directly in integration tests).
pub async fn run_cli(cli: Cli) -> Result<()> {
    let fmt = cli.effective_format();
    let url = cli.resolve_url();
    let db_path = cli.resolve_db_path();

    match cli.command {
        Commands::Llms => {
            print!("{}", crate::LLMS_TXT);
            Ok(())
        }

        Commands::Schema(args) => handle_schema(&url, args, fmt).await,

        Commands::Init(args) => {
            let target_dir = match args.dir {
                Some(d) => d,
                None => std::env::current_dir()?,
            };
            let project_name = target_dir
                .file_name()
                .and_then(|n| n.to_str())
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
            Ok(())
        }

        Commands::Send(args) => handle_send(&url, args, fmt).await,
        Commands::Listen(args) => handle_listen(&url, args, fmt, cli.quiet).await,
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

        Commands::Query { sql, bind } => {
            let api = IrisApi::from_url(&url)?;
            let bind_vals: Vec<Value> = bind
                .into_iter()
                .map(|s| {
                    if let Ok(n) = s.parse::<i64>() {
                        json!(n)
                    } else {
                        Value::String(s)
                    }
                })
                .collect();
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
                        println!(
                            "Saved KakaoLink config to {}: app_key={app_key}, origin={origin}",
                            db_path.display()
                        );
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
                app_key,
                origin,
            } => {
                let template_args: Value = serde_json::from_str(&args)?;
                let link = match (app_key, origin) {
                    (Some(k), Some(o)) => crate::IrisLink::new(&url, k, o)?,
                    _ => {
                        let kv = KvStore::open(&db_path)?;
                        crate::IrisLink::from_kv(&url, &kv)?
                    }
                };
                let req = crate::KakaoLinkSendRequest::new(&receiver, template_id, template_args)
                    .search_exact(!contains);
                link.send(req).await?;
                match fmt {
                    OutputFormat::Text => {
                        println!("Sent KakaoLink template {template_id} to '{receiver}'.")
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
                    let resp = match key.as_str() {
                        "endpoint" => api.set_webhook_endpoint(&value).await?,
                        "botname" => api.set_bot_name(&value).await?,
                        "dbrate" => api.set_db_polling_rate(value.parse()?).await?,
                        "sendrate" => api.set_message_send_rate(value.parse()?).await?,
                        "botport" => api.set_bot_port(value.parse()?).await?,
                        "types" => {
                            let list: Vec<&str> = value
                                .split(',')
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .collect();
                            api.set_broadcast_types(&list).await?
                        }
                        "extension" => {
                            let enable: bool = value.parse().map_err(|_| {
                                Error::InvalidInput("expected 'true' or 'false'".into())
                            })?;
                            api.set_extension_enabled(enable).await?
                        }
                        "systemevents" => {
                            let enable: bool = value.parse().map_err(|_| {
                                Error::InvalidInput("expected 'true' or 'false'".into())
                            })?;
                            api.set_system_events_enabled(enable).await?
                        }
                        other => {
                            return Err(Error::InvalidInput(format!(
                                "unknown config key '{other}' (valid: endpoint, botname, dbrate, sendrate, botport, types, extension, systemevents)"
                            )));
                        }
                    };
                    match fmt {
                        OutputFormat::Text => {
                            println!(
                                "Updated {key}: {} ({})",
                                resp.success,
                                resp.message.as_deref().unwrap_or("")
                            );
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
                OutputFormat::Text => println!(
                    "Daemon {cmd}: {} ({})",
                    resp.success,
                    resp.message.as_deref().unwrap_or("")
                ),
                _ => print_json(&json!(resp), fmt),
            }
            Ok(())
        }

        Commands::PurgeLogs { days, yes } => {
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
                    println!(
                        "Deleted {} chat_logs older than {} days.",
                        res.deleted, res.cutoff_days
                    );
                }
                _ => print_json(&json!(res), fmt),
            }
            Ok(())
        }

        Commands::Admin { action } => handle_admin(&db_path, action, fmt),
        Commands::Ban { action } => handle_ban(&db_path, action, fmt),
        Commands::Kv { action } => handle_kv(&db_path, action, fmt),

        Commands::Service { action } => match action {
            ServiceCmd::Create {
                endpoint,
                name,
                binary,
                env_file,
                working_dir,
                enable,
                dry_run,
            } => service::handle_create(service::ServiceCreateOptions {
                endpoint,
                name,
                binary,
                env_file,
                working_dir,
                enable,
                dry_run,
            }),
            ServiceCmd::Start { name } => service::handle_action("start", name),
            ServiceCmd::Stop { name } => service::handle_action("stop", name),
            ServiceCmd::Restart { name } => service::handle_action("restart", name),
            ServiceCmd::Status { name } => service::handle_action("status", name),
        },
    }
}

async fn handle_schema(url: &str, args: SchemaArgs, fmt: OutputFormat) -> Result<()> {
    if !args.live && args.table.is_none() {
        print!("{}", crate::KAKAO_DB_SCHEMA_MD);
        return Ok(());
    }

    let db = IrisApi::from_url(url)?.db();
    if let Some(table_spec) = args.table {
        let (schema, table) = match table_spec.split_once('.') {
            Some((s, t)) => (s, t),
            None => ("db1", table_spec.as_str()),
        };
        let cols = db.table_columns(schema, table).await?;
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
    for attached in &dbs {
        if attached.name == "main" {
            continue;
        }
        let tables = db.tables(&attached.name).await.unwrap_or_default();
        schema_tables.insert(attached.name.clone(), json!(tables));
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
                if let Some(tbls) = schema_tables.get(&d.name).and_then(Value::as_array) {
                    let names: Vec<&str> = tbls.iter().filter_map(Value::as_str).collect();
                    println!("       tables ({}): {}", names.len(), names.join(", "));
                }
            }
            println!("\nTip: inspect columns with `iris-rs schema --live --table db1.chat_logs`");
        }
        _ => print_json(&json!({ "databases": dbs, "tables": schema_tables }), fmt),
    }
    Ok(())
}

async fn handle_send(url: &str, args: SendArgs, fmt: OutputFormat) -> Result<()> {
    let api = IrisApi::from_url(url)?;

    let (room_id, msg_tokens) = if let Some(id) = args.room_id {
        (id, args.args)
    } else if let Some(ref name_query) = args.room_name {
        let rooms = api.list_rooms(Some(100)).await?;
        let found = rooms
            .iter()
            .find(|r| r.name.as_deref() == Some(name_query.as_str()))
            .or_else(|| {
                rooms.iter().find(|r| {
                    r.name
                        .as_deref()
                        .is_some_and(|n| n.contains(name_query.as_str()))
                })
            })
            .ok_or_else(|| {
                Error::InvalidInput(format!("no room found matching --room-name '{name_query}'"))
            })?;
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
        Some(s.trim_end_matches('\n').to_owned())
    } else if !msg_tokens.is_empty() {
        Some(msg_tokens.join(" "))
    } else if args.images.is_empty() && args.media.is_none() && !io::stdin().is_terminal() {
        let mut s = String::new();
        io::stdin().read_to_string(&mut s)?;
        let trimmed = s.trim_end_matches('\n').to_owned();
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
        OutputFormat::Text => println!("Sent {} payload(s) to room {room_id}.", results.len()),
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

        let connect = tokio_tungstenite::connect_async(endpoint.ws_url()).await;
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
                                    eprintln!("WebSocket pong failed: {err}");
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
                                eprintln!("WebSocket receive error: {err}");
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
                        let sem = exec_sem.clone();

                        exec_tasks.spawn(async move {
                            let Ok(_permit) = sem.acquire_owned().await else {
                                return;
                            };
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
                            if let Err(err) = status {
                                eprintln!("--exec failed: {err}");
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
                    eprintln!("WebSocket connect error: {err} (retrying in 3s)");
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

    // Drain any in-flight `--exec` hooks cleanly before exiting.
    while exec_tasks.join_next().await.is_some() {}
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
    if let Some(ts) = args.types {
        query = query.types(ts.split(',').map(str::trim).filter(|s| !s.is_empty()));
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
                println!("--- more available: --before {cur} ---");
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
    if let Some(ts) = args.types {
        req = req.types(ts.split(',').map(str::trim).filter(|s| !s.is_empty()));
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
    let api = IrisApi::new(endpoint.clone());

    let config = api.get_config().await;
    let status = api.process_status().await;
    let ws_ok = tokio::time::timeout(
        Duration::from_secs(3),
        tokio_tungstenite::connect_async(endpoint.ws_url()),
    )
    .await
    .map(|r| r.is_ok())
    .unwrap_or(false);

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
            println!(
                "  [{}]   WS  /ws             {}",
                if ws_ok { "OK" } else { "FAIL" },
                endpoint.ws_url()
            );
        }
        _ => print_json(
            &json!({
                "endpoint": endpoint.http_base(),
                "ws_url": endpoint.ws_url(),
                "ws_ok": ws_ok,
                "config": config.as_ref().ok(),
                "config_error": config.as_ref().err().map(ToString::to_string),
                "process_status": status.as_ref().ok(),
                "process_status_error": status.as_ref().err().map(ToString::to_string),
            }),
            fmt,
        ),
    }

    if config.is_err() && !ws_ok {
        return Err(Error::msg(format!(
            "Iris server at {} is unreachable",
            endpoint.http_base()
        )));
    }
    Ok(())
}

fn handle_admin(db_path: &Path, action: AdminCmd, fmt: OutputFormat) -> Result<()> {
    let kv = KvStore::open(db_path)?;
    match action {
        AdminCmd::Add { user_id } => {
            let added = kv.add_admin(user_id)?;
            match fmt {
                OutputFormat::Text => {
                    if added {
                        println!("Added admin {user_id}.");
                    } else {
                        println!("User {user_id} is already an admin.");
                    }
                }
                _ => print_json(&json!({ "added": added, "user_id": user_id }), fmt),
            }
        }
        AdminCmd::Del { user_id } => {
            let removed = kv.remove_admin(user_id)?;
            match fmt {
                OutputFormat::Text => {
                    if removed {
                        println!("Removed admin {user_id}.");
                    } else {
                        println!("User {user_id} was not in admin list.");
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
                        println!("Admin list is empty.");
                    } else {
                        for id in &admins {
                            println!("- {id}");
                        }
                    }
                }
                _ => print_json(&json!({ "admins": admins }), fmt),
            }
        }
    }
    Ok(())
}

fn handle_ban(db_path: &Path, action: BanCmd, fmt: OutputFormat) -> Result<()> {
    let kv = KvStore::open(db_path)?;
    match action {
        BanCmd::Add { user_id } => {
            let added = kv.add_ban(user_id)?;
            match fmt {
                OutputFormat::Text => {
                    if added {
                        println!("Banned user {user_id}.");
                    } else {
                        println!("User {user_id} is already banned.");
                    }
                }
                _ => print_json(&json!({ "added": added, "user_id": user_id }), fmt),
            }
        }
        BanCmd::Del { user_id } => {
            let removed = kv.remove_ban(user_id)?;
            match fmt {
                OutputFormat::Text => {
                    if removed {
                        println!("Unbanned user {user_id}.");
                    } else {
                        println!("User {user_id} was not banned.");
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
                            println!("Ban list is empty.");
                        } else {
                            for id in &bans {
                                println!("- {id}");
                            }
                        }
                    }
                    _ => print_json(&json!({ "bans": bans }), fmt),
                }
            }
        },
    }
    Ok(())
}

fn handle_kv(db_path: &Path, action: KvCmd, fmt: OutputFormat) -> Result<()> {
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
        KvCmd::Put { key, value } => {
            let parsed = serde_json::from_str::<Value>(&value).unwrap_or(Value::String(value));
            kv.put(&key, &parsed)?;
            match fmt {
                OutputFormat::Text => println!("Stored '{key}'."),
                _ => print_json(&json!({ "ok": true, "key": key, "value": parsed }), fmt),
            }
        }
        KvCmd::Del { key } => {
            let deleted = kv.delete(&key)?;
            match fmt {
                OutputFormat::Text => {
                    println!(
                        "{}",
                        if deleted {
                            format!("Deleted '{key}'.")
                        } else {
                            format!("Key '{key}' not found.")
                        }
                    );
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

fn print_json(val: &Value, fmt: OutputFormat) {
    match fmt {
        OutputFormat::Compact | OutputFormat::Jsonl => {
            println!("{}", serde_json::to_string(val).unwrap_or_default());
        }
        _ => {
            println!("{}", serde_json::to_string_pretty(val).unwrap_or_default());
        }
    }
}

fn read_dotenv_key(key: &str) -> Option<String> {
    let content = std::fs::read_to_string(".env").ok()?;
    let prefix = format!("{key}=");
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix(&prefix) {
            let val = rest.trim().trim_matches(|c| c == '\'' || c == '"');
            if !val.is_empty() {
                return Some(val.to_owned());
            }
        }
    }
    None
}
