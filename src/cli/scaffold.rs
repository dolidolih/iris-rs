//! AI-ready Rust bot project scaffolder (`iris-rs init`).
//!
//! Supports two flexible starting templates (`modular` and `minimal`) so users and
//! coding agents can pick the layout that best fits their bot.

use std::fs;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};
use crate::kv::KvStore;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScaffoldTemplate {
    Modular,
    Minimal,
}

pub struct InitOptions {
    pub target_dir: PathBuf,
    pub project_name: String,
    pub iris_url: String,
    pub template: ScaffoldTemplate,
    pub iris_rs_path: Option<PathBuf>,
    pub iris_rs_version: Option<String>,
    pub force: bool,
}

pub struct InitSummary {
    pub target_dir: PathBuf,
    pub created: Vec<PathBuf>,
    pub skipped: Vec<PathBuf>,
}

/// Generate a complete, compilable, AI-documented Iris Rust bot project.
pub fn scaffold_project(opts: &InitOptions) -> Result<InitSummary> {
    fs::create_dir_all(&opts.target_dir)?;

    let mut created = Vec::new();
    let mut skipped = Vec::new();

    let crate_name = sanitize_crate_name(&opts.project_name);
    let crate_ident = crate_name.replace('-', "_");

    let dependency_spec = match (&opts.iris_rs_path, &opts.iris_rs_version) {
        (Some(p), _) => format!(
            "iris-rs = {{ path = {:?}, default-features = false, features = [\"kakaolink\"] }}",
            p.to_string_lossy()
        ),
        (None, Some(ver)) => format!(
            "iris-rs = {{ version = {:?}, default-features = false, features = [\"kakaolink\"] }}",
            ver
        ),
        (None, None) => "iris-rs = { git = \"https://github.com/dolidolih/iris-rs\", default-features = false, features = [\"kakaolink\"] }".to_string(),
    };

    let cargo_toml = format!(
        r#"[package]
name = "{crate_name}"
version = "0.1.0"
edition = "2024"

[dependencies]
{dep}
tokio = {{ version = "1", features = ["full"] }}
serde = {{ version = "1", features = ["derive"] }}
serde_json = "1"
tracing = "0.1"
tracing-subscriber = {{ version = "0.3", features = ["env-filter"] }}
"#,
        dep = dependency_spec,
    );

    let env_content = format!(
        "# Iris bot environment variables\nIRIS_URL={}\nIRIS_DB=iris.db\nIRIS_SERVICE_NAME={}.service\nRUST_LOG=info\n",
        opts.iris_url, crate_name,
    );

    let agents_md = build_agents_md(&opts.project_name, opts.template);
    let claude_md = "Read [AGENTS.md](./AGENTS.md) for this bot's architecture, conventions, and test commands.\n";

    write_if_allowed(
        &opts.target_dir.join("Cargo.toml"),
        &cargo_toml,
        opts.force,
        &mut created,
        &mut skipped,
    )?;
    write_if_allowed(
        &opts.target_dir.join(".env"),
        &env_content,
        opts.force,
        &mut created,
        &mut skipped,
    )?;
    write_if_allowed(
        &opts.target_dir.join(".gitignore"),
        "/target\niris.db*\n.env\n*.log\n",
        opts.force,
        &mut created,
        &mut skipped,
    )?;
    write_if_allowed(
        &opts.target_dir.join("AGENTS.md"),
        &agents_md,
        opts.force,
        &mut created,
        &mut skipped,
    )?;
    write_if_allowed(
        &opts.target_dir.join("CLAUDE.md"),
        claude_md,
        opts.force,
        &mut created,
        &mut skipped,
    )?;

    match opts.template {
        ScaffoldTemplate::Modular => {
            let modular_main_rs = render_modular_main_rs(&crate_ident);
            let modular_test_rs = render_modular_test_rs(&crate_ident);

            write_if_allowed(
                &opts.target_dir.join("src/lib.rs"),
                MODULAR_LIB_RS,
                opts.force,
                &mut created,
                &mut skipped,
            )?;
            write_if_allowed(
                &opts.target_dir.join("src/main.rs"),
                &modular_main_rs,
                opts.force,
                &mut created,
                &mut skipped,
            )?;
            write_if_allowed(
                &opts.target_dir.join("src/bot.rs"),
                MODULAR_BOT_RS,
                opts.force,
                &mut created,
                &mut skipped,
            )?;
            write_if_allowed(
                &opts.target_dir.join("src/routers/mod.rs"),
                MODULAR_ROUTERS_MOD_RS,
                opts.force,
                &mut created,
                &mut skipped,
            )?;
            write_if_allowed(
                &opts.target_dir.join("src/routers/general.rs"),
                MODULAR_GENERAL_RS,
                opts.force,
                &mut created,
                &mut skipped,
            )?;
            write_if_allowed(
                &opts.target_dir.join("tests/bot_test.rs"),
                &modular_test_rs,
                opts.force,
                &mut created,
                &mut skipped,
            )?;
        }
        ScaffoldTemplate::Minimal => {
            write_if_allowed(
                &opts.target_dir.join("src/main.rs"),
                MINIMAL_MAIN_RS,
                opts.force,
                &mut created,
                &mut skipped,
            )?;
        }
    }

    // Initialize iris.db with empty admin & ban lists (PyKV-compatible).
    let db_path = opts.target_dir.join("iris.db");
    let db_existed = db_path.exists();
    let kv = KvStore::open(&db_path)?;
    kv.ensure_defaults()?;
    if db_existed {
        if !skipped.contains(&db_path) {
            skipped.push(db_path);
        }
    } else if !created.contains(&db_path) {
        created.push(db_path);
    }

    Ok(InitSummary {
        target_dir: opts.target_dir.clone(),
        created,
        skipped,
    })
}

fn write_if_allowed(
    path: &Path,
    content: &str,
    force: bool,
    created: &mut Vec<PathBuf>,
    skipped: &mut Vec<PathBuf>,
) -> Result<()> {
    if path.exists() && !force {
        skipped.push(path.to_path_buf());
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, content).map_err(Error::Io)?;
    created.push(path.to_path_buf());
    Ok(())
}

fn sanitize_crate_name(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches(|c| c == '-' || c == '_');
    if trimmed.is_empty() || trimmed.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        format!("iris-bot-{trimmed}")
            .trim_end_matches('-')
            .to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn build_agents_md(project_name: &str, template: ScaffoldTemplate) -> String {
    let layout = match template {
        ScaffoldTemplate::Modular => {
            "- `src/lib.rs`: exports `bot` and `routers` so binaries and integration tests share one crate cleanly.\n\
             - `src/main.rs`: loads `.env` (`IRIS_URL`, `IRIS_DB`, `RUST_LOG`), supports `--validate` / `--manifest`, validates commands, and runs the bot.\n\
             - `src/bot.rs`: builds and wires the `Client` (`build_bot(iris_url)` — also imported by `tests/bot_test.rs`).\n\
             - `src/routers/`: feature modules returning composable `Router`s (add new features freely here or refactor as needed).\n\
             - `tests/bot_test.rs`: offline tests using `iris_rs::testing::{TestApp, TestMessage}`."
        }
        ScaffoldTemplate::Minimal => {
            "- `src/main.rs`: self-contained bot entrypoint (`.env` loader, `--validate` / `--manifest`, `on_error`) + inline `#[cfg(test)]` tests using `TestApp`.\n\
             - Feel free to split into `src/lib.rs` + modules/routers whenever the bot grows."
        }
    };

    format!(
        r#"# AGENTS.md — {project_name}

This is a KakaoTalk bot built with **`iris-rs`** (a Discord-inspired async Rust framework for Iris).

## Layout
{layout}

## How to Develop Features
1. Need the full `iris-rs` SDK & CLI cheatsheet? Run `iris-rs llms` (or `iris-rs schema` / `iris-rs schema --live` for KakaoTalk 26.10+ DB structure & SQL auto-decryption rules).
2. Handlers are simple `async fn(ctx: ChatContext) -> Result<()>`. `ChatContext` is `Clone + Send + Sync + 'static`.
3. Use `Client::builder(url)?.prefix("!")`, composable `Router::named("...")`, `Command::new(...)`, `Command::group(...)` for subcommands, `ctx.args()` for quote-aware typed argument parsing, `Check::*` for pre-conditions, `Middleware::*` for cross-cutting concerns, and `ctx.ask(...)` / `ctx.wait_for_*` for multi-turn interactions.
4. **Input errors (`Error::InvalidInput`)**: `ctx.require_param()?` and `args.require::<T>("name")?` return `Error::InvalidInput(msg)`. The default `on_error` handler replies `msg` directly to the room while logging all other errors.
5. **Startup validation & AI introspection**: Keep `bot.validate()?` in startup and tests to catch duplicate triggers, alias collisions, or invalid schedules. Run `cargo run -- --validate` to verify configuration offline and `cargo run -- --manifest` (backed by `bot.manifest_json()`) to inspect all registered commands, guards, and jobs as JSON.
6. **Non-blocking KV & shared state**: Prefer async SQLite KV helpers (`ctx.kv().get_async(...)`, `ctx.kv().put_async(...)`, `ctx.kv().delete_async(...)`, `ctx.kv().is_admin_async(...)`) inside async handlers so SQLite I/O never blocks Tokio workers. Share external clients/config across handlers with `.with_state(my_state)` + `ctx.state::<MyState>()?`.
7. **KakaoTalk DB queries**: Prefer `ctx.db()` (`recent_logs`, `room_info`, `room_threads`, `open_chat_members`, `room_message_stats`) and `ctx.api().get_user(id)` / `ctx.api().search(...)` (note: KakaoTalk 26.10+ removed `db2.friends` and moved friends to SQLCipher). If writing raw SQL via `ctx.api().query(...)`, always include `user_id, v` for `db1.chat_logs` and `enc` for `db2.open_chat_member` so Iris auto-decrypts them.
8. **Always verify offline with `cargo test`!** Use `iris_rs::testing::{{TestApp, TestMessage}}` (`TestMessage::new(...).from(...).in_room(...).as_reply_to(...)`) to test replies, guards, subcommands, and KV state without an Android device. For multi-turn `ctx.ask(...)` flows, launch the first command concurrently via `let handle = app.spawn(TestMessage::new("!quiz"));`, wait for the prompt via `app.wait_for_replies(1, timeout).await`, then send the user's answer!

## Commands
- Test offline: `cargo test`
- Validate commands offline: `cargo run -- --validate`
- Export command manifest JSON: `cargo run -- --manifest`
- Check compile: `cargo check`
- Run live: `IRIS_URL=127.0.0.1:3000 cargo run`
"#
    )
}

const MODULAR_LIB_RS: &str = r#"pub mod bot;
pub mod routers;
"#;

const DOTENV_HELPER_RS: &str = r#"fn read_dotenv(key: &str) -> Option<String> {
    let content = std::fs::read_to_string(".env").ok()?;
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let trimmed = trimmed
            .strip_prefix("export")
            .filter(|rest| rest.starts_with(char::is_whitespace))
            .map(str::trim_start)
            .unwrap_or(trimmed);
        let Some((k, raw_val)) = trimmed.split_once('=') else {
            continue;
        };
        if k.trim() != key {
            continue;
        }
        let val = raw_val.trim();
        let parsed = if let Some(rest) = val.strip_prefix('"') {
            rest.split('"').next().unwrap_or("").to_owned()
        } else if let Some(rest) = val.strip_prefix('\'') {
            rest.split('\'').next().unwrap_or("").to_owned()
        } else {
            let bytes = val.as_bytes();
            let end = bytes
                .iter()
                .enumerate()
                .find(|&(i, &b)| b == b'#' && (i == 0 || bytes[i - 1].is_ascii_whitespace()))
                .map(|(i, _)| i)
                .unwrap_or(val.len());
            val[..end].trim().to_owned()
        };
        if !parsed.is_empty() {
            return Some(parsed);
        }
    }
    None
}

fn env_or_dotenv(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| read_dotenv(key))
}"#;

fn render_modular_main_rs(crate_ident: &str) -> String {
    format!(
        r#"use {crate_ident}::bot::build_bot;
use iris_rs::prelude::*;

{DOTENV_HELPER_RS}

#[tokio::main]
async fn main() -> Result<()> {{
    let rust_log = env_or_dotenv("RUST_LOG").unwrap_or_else(|| "info".into());
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(rust_log))
        .init();

    let cli_args: Vec<String> = std::env::args().skip(1).collect();
    let validate_only = cli_args.iter().any(|a| a == "--validate");
    let show_manifest = cli_args.iter().any(|a| a == "--manifest");
    let positional_url = cli_args.into_iter().find(|a| !a.starts_with('-'));

    let iris_url = positional_url
        .or_else(|| env_or_dotenv("IRIS_URL"))
        .unwrap_or_else(|| "127.0.0.1:3000".into());

    let mut bot = build_bot(&iris_url)?;

    if show_manifest {{
        println!("{{}}", serde_json::to_string_pretty(&bot.manifest_json())?);
        return Ok(());
    }}

    bot.validate()?;
    if validate_only {{
        println!("Bot configuration is valid.");
        return Ok(());
    }}

    if let Some(db_path) = env_or_dotenv("IRIS_DB") {{
        bot = bot.kv_path(db_path)?;
    }}

    tracing::info!(%iris_url, "starting KakaoTalk bot");
    bot.run().await
}}
"#
    )
}

const MODULAR_BOT_RS: &str = r#"use iris_rs::prelude::*;

use crate::routers;

/// Build the configured bot client.
///
/// Keeping construction in a pure function makes offline testing via `TestApp` trivial.
pub fn build_bot(iris_url: &str) -> Result<Client> {
    Ok(Client::builder(iris_url)?
        .prefix("!")
        .middleware(Middleware::logger())
        .check(Check::is_not_banned())
        .merge(routers::all())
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
        }))
}
"#;

const MODULAR_ROUTERS_MOD_RS: &str = r#"pub mod general;

use iris_rs::Router;

/// Combine all feature routers. Add new routers here as you grow the bot.
pub fn all() -> Router {
    Router::new().merge(general::router())
}
"#;

const MODULAR_GENERAL_RS: &str = r#"use iris_rs::prelude::*;

pub fn router() -> Router {
    Router::named("기본")
        .description("기본 인사 및 에코 명령어")
        .command(
            Command::new("hi", hi)
                .alias("안녕")
                .desc("인사 메시지를 보냅니다"),
        )
        .command(
            Command::new("echo", echo)
                .usage("!echo <메시지>")
                .desc("입력한 텍스트를 그대로 따라 말합니다")
                .check(Check::has_param_or_reply("사용법: !echo <메시지>")),
        )
}

async fn hi(ctx: ChatContext) -> Result<()> {
    ctx.reply(format!("안녕하세요, {}님!", ctx.sender_name()))
        .await?;
    Ok(())
}

async fn echo(ctx: ChatContext) -> Result<()> {
    let text = ctx.require_param()?;
    ctx.reply(text).await?;
    Ok(())
}
"#;

fn render_modular_test_rs(crate_ident: &str) -> String {
    format!(
        r#"use {crate_ident}::bot;
use iris_rs::prelude::*;
use iris_rs::testing::TestApp;

#[tokio::test]
async fn test_hi_and_echo() -> Result<()> {{
    let client = bot::build_bot("127.0.0.1:3000")?;
    client.validate()?;

    let app = TestApp::new(client).await?;

    let replies = app.send_message("!hi").await?;
    assert_eq!(replies.texts(), vec!["안녕하세요, Alice님!"]);

    let replies = app.send_message("!echo 테스트").await?;
    assert_eq!(replies.texts(), vec!["테스트"]);

    let replies = app.send_message("!help").await?;
    assert!(replies.first_text().unwrap().contains("!hi"));
    Ok(())
}}
"#
    )
}

const MINIMAL_MAIN_RS: &str = r#"use iris_rs::prelude::*;

fn build_bot(iris_url: &str) -> Result<Client> {
    Ok(Client::builder(iris_url)?
        .prefix("!")
        .middleware(Middleware::logger())
        .check(Check::is_not_banned())
        .on_command("hi", |ctx| async move {
            ctx.reply(format!("안녕하세요, {}님!", ctx.sender_name()))
                .await?;
            Ok(())
        })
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
        }))
}

fn read_dotenv(key: &str) -> Option<String> {
    let content = std::fs::read_to_string(".env").ok()?;
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let trimmed = trimmed
            .strip_prefix("export")
            .filter(|rest| rest.starts_with(char::is_whitespace))
            .map(str::trim_start)
            .unwrap_or(trimmed);
        let Some((k, raw_val)) = trimmed.split_once('=') else {
            continue;
        };
        if k.trim() != key {
            continue;
        }
        let val = raw_val.trim();
        let parsed = if let Some(rest) = val.strip_prefix('"') {
            rest.split('"').next().unwrap_or("").to_owned()
        } else if let Some(rest) = val.strip_prefix('\'') {
            rest.split('\'').next().unwrap_or("").to_owned()
        } else {
            let bytes = val.as_bytes();
            let end = bytes
                .iter()
                .enumerate()
                .find(|&(i, &b)| b == b'#' && (i == 0 || bytes[i - 1].is_ascii_whitespace()))
                .map(|(i, _)| i)
                .unwrap_or(val.len());
            val[..end].trim().to_owned()
        };
        if !parsed.is_empty() {
            return Some(parsed);
        }
    }
    None
}

fn env_or_dotenv(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| read_dotenv(key))
}

#[tokio::main]
async fn main() -> Result<()> {
    let rust_log = env_or_dotenv("RUST_LOG").unwrap_or_else(|| "info".into());
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(rust_log))
        .init();

    let cli_args: Vec<String> = std::env::args().skip(1).collect();
    let validate_only = cli_args.iter().any(|a| a == "--validate");
    let show_manifest = cli_args.iter().any(|a| a == "--manifest");
    let positional_url = cli_args.into_iter().find(|a| !a.starts_with('-'));

    let iris_url = positional_url
        .or_else(|| env_or_dotenv("IRIS_URL"))
        .unwrap_or_else(|| "127.0.0.1:3000".into());

    let mut bot = build_bot(&iris_url)?;

    if show_manifest {
        println!("{}", serde_json::to_string_pretty(&bot.manifest_json())?);
        return Ok(());
    }

    bot.validate()?;
    if validate_only {
        println!("Bot configuration is valid.");
        return Ok(());
    }

    if let Some(db_path) = env_or_dotenv("IRIS_DB") {
        bot = bot.kv_path(db_path)?;
    }

    tracing::info!(%iris_url, "starting KakaoTalk bot");
    bot.run().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use iris_rs::testing::TestApp;

    #[tokio::test]
    async fn test_hi() -> Result<()> {
        let client = build_bot("127.0.0.1:3000")?;
        client.validate()?;
        let app = TestApp::new(client).await?;
        let replies = app.send_message("!hi").await?;
        assert_eq!(replies.texts(), vec!["안녕하세요, Alice님!"]);
        Ok(())
    }
}
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modular_scaffold_generates_lib_and_tracks_existing_db_as_skipped() -> Result<()> {
        let tmp = tempfile::TempDir::new()?;
        let opts = InitOptions {
            target_dir: tmp.path().to_path_buf(),
            project_name: "my-cool-bot".into(),
            iris_url: "127.0.0.1:3000".into(),
            template: ScaffoldTemplate::Modular,
            iris_rs_path: None,
            iris_rs_version: Some("0.1".into()),
            force: false,
        };

        let first = scaffold_project(&opts)?;
        let db_path = tmp.path().join("iris.db");
        assert!(first.created.contains(&db_path));
        assert!(!first.skipped.contains(&db_path));
        assert!(tmp.path().join("src/lib.rs").exists());

        let main_rs = fs::read_to_string(tmp.path().join("src/main.rs"))?;
        assert!(main_rs.contains("use my_cool_bot::bot::build_bot;"));
        assert!(main_rs.contains("--validate"));
        assert!(main_rs.contains("--manifest"));

        let test_rs = fs::read_to_string(tmp.path().join("tests/bot_test.rs"))?;
        assert!(test_rs.contains("use my_cool_bot::bot;"));
        assert!(!test_rs.contains("#[path"));
        assert!(test_rs.contains("client.validate()?"));

        // Second run without --force marks existing iris.db as skipped, not created.
        let second = scaffold_project(&opts)?;
        assert!(!second.created.contains(&db_path));
        assert!(second.skipped.contains(&db_path));
        Ok(())
    }
}
