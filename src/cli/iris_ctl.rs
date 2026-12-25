//! Native cross-platform Rust replacement for `dolidolih/Iris`'s `iris_control` & `iris_control.ps1`.
//!
//! Provides non-interactive, JSON-capable ADB lifecycle management for Iris on Redroid or
//! rooted Android devices (`devices`, `connect`, `install`, `start`, `stop`, `restart`,
//! `status`, `check-kakao`), with pure-Rust MD5 checksum verification.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Subcommand;
use serde::Serialize;
use serde_json::json;
use tokio::process::Command;

use super::{OutputFormat, emit_cli_warning, print_json};
use crate::api::IrisApi;
use crate::error::{Error, Result};

pub const IRIS_LATEST_APK_URL: &str =
    "https://github.com/dolidolih/Iris/releases/latest/download/Iris.apk";
pub const IRIS_APK_REMOTE_PATH: &str = "/data/local/tmp/Iris.apk";
pub const IRIS_MAIN_CLASS: &str = "party.qwer.iris.Main";
pub const IRIS_PROCESS_NAME: &str = "qwer";
pub const IRIS_PROCESS_KEYWORD: &str = "app_process";
pub const DEFAULT_ADB_TARGET: &str = "127.0.0.1:5555";

#[derive(Debug, Subcommand)]
pub enum IrisCmd {
    /// List connected ADB devices (never blocks on interactive selection prompts).
    Devices,

    /// Connect to a network ADB device (e.g. Redroid at 127.0.0.1:5555).
    Connect {
        /// ADB `host:port` target.
        #[arg(default_value = DEFAULT_ADB_TARGET)]
        target: String,
    },

    /// Download Iris.apk (with MD5 verification) and push it to /data/local/tmp/Iris.apk.
    Install {
        /// Target ADB device serial (auto-selected when exactly one device is connected).
        #[arg(short = 's', long)]
        device: Option<String>,
        /// Direct URL to an Iris.apk release asset (overrides --version).
        #[arg(long, conflicts_with_all = ["version", "apk_file"])]
        url: Option<String>,
        /// Specific GitHub release tag (e.g. `v0.36.0`) instead of `latest`.
        #[arg(long, conflicts_with = "apk_file")]
        version: Option<String>,
        /// Push a local Iris.apk file instead of downloading from GitHub Releases.
        #[arg(long)]
        apk_file: Option<PathBuf>,
        /// Skip `.MD5` checksum download and verification.
        #[arg(long)]
        skip_md5: bool,
    },

    /// Start Iris on the connected Android/Redroid device.
    Start {
        /// Target ADB device serial (auto-selected when exactly one device is connected).
        #[arg(short = 's', long)]
        device: Option<String>,
        /// Run Iris in the foreground and stream logs directly to this terminal (Ctrl+C to exit).
        #[arg(short = 'v', long, alias = "verbose")]
        foreground: bool,
    },

    /// Stop the running Iris process on the Android/Redroid device.
    Stop {
        /// Target ADB device serial (auto-selected when exactly one device is connected).
        #[arg(short = 's', long)]
        device: Option<String>,
    },

    /// Restart the Iris process on the Android/Redroid device (stop + start).
    Restart {
        /// Target ADB device serial (auto-selected when exactly one device is connected).
        #[arg(short = 's', long)]
        device: Option<String>,
    },

    /// Show combined ADB process status, APK presence, and HTTP `/process-status` health.
    Status {
        /// Target ADB device serial (auto-selected when exactly one device is connected).
        #[arg(short = 's', long)]
        device: Option<String>,
    },

    /// Verify that KakaoTalk is installed, logged in, and has initialized KakaoTalk.db with at least one sent message.
    CheckKakao {
        /// Target ADB device serial (auto-selected when exactly one device is connected).
        #[arg(short = 's', long)]
        device: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AdbDevice {
    pub serial: String,
    pub state: String,
    pub details: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct KakaoCheckReport {
    pub device: String,
    pub package_installed: bool,
    pub db_exists: bool,
    pub db_size_bytes: Option<u64>,
    pub sqlite3_available: bool,
    pub total_logs: Option<u64>,
    pub outgoing_logs: Option<u64>,
    pub iris_bot_id_resolved: Option<bool>,
    pub ready: bool,
    pub checkpoint: String,
    pub instruction: Option<String>,
}

/// Guard that deletes a temporary file on drop.
pub(crate) struct TempFileGuard {
    pub path: PathBuf,
}

impl TempFileGuard {
    pub fn new(prefix: &str, ext: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let name = format!("iris-rs-{prefix}-{}-{nanos}.{ext}", std::process::id());
        Self {
            path: std::env::temp_dir().join(name),
        }
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub async fn handle_iris_cmd(
    action: IrisCmd,
    iris_url: &str,
    fmt: OutputFormat,
    quiet: bool,
) -> Result<()> {
    match action {
        IrisCmd::Devices => {
            ensure_adb_installed().await?;
            let devices = list_adb_devices().await?;
            match fmt {
                OutputFormat::Text => {
                    if devices.is_empty() {
                        println!(
                            "(no ADB devices connected — run `iris-rs iris connect {DEFAULT_ADB_TARGET}`)"
                        );
                    } else {
                        for d in &devices {
                            if d.details.is_empty() {
                                println!("{}\t{}", d.serial, d.state);
                            } else {
                                println!("{}\t{}\t{}", d.serial, d.state, d.details);
                            }
                        }
                    }
                }
                OutputFormat::Jsonl => {
                    for d in &devices {
                        println!("{}", serde_json::to_string(d)?);
                    }
                }
                _ => print_json(&json!({ "devices": devices }), fmt),
            }
            Ok(())
        }
        IrisCmd::Connect { target } => {
            ensure_adb_installed().await?;
            let out = run_adb_raw(&["connect", &target]).await?;
            let combined = format!("{}{}", out.stdout, out.stderr).trim().to_owned();
            let connected = out.success
                && (combined.contains("connected to") || combined.contains("already connected"));
            if !connected {
                return Err(Error::msg(format!(
                    "failed to connect ADB to '{target}': {combined}"
                )));
            }
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        println!("Connected ADB to {target}: {combined}");
                    }
                }
                _ => print_json(
                    &json!({ "ok": true, "target": target, "message": combined }),
                    fmt,
                ),
            }
            Ok(())
        }
        IrisCmd::Install {
            device,
            url,
            version,
            apk_file,
            skip_md5,
        } => {
            ensure_adb_installed().await?;
            let serial = resolve_connected_serial(device.as_deref()).await?;

            let mut md5_verified = false;
            let md5_calculated: Option<String>;
            let source_desc: String;
            let _tmp_guard: Option<TempFileGuard>;

            let local_apk_path: PathBuf = if let Some(path) = apk_file {
                if !path.is_file() {
                    return Err(Error::InvalidInput(format!(
                        "APK file not found: {}",
                        path.display()
                    )));
                }
                let bytes = tokio::fs::read(&path).await?;
                md5_calculated = Some(md5_hex(&bytes));
                source_desc = path.display().to_string();
                _tmp_guard = None;
                path
            } else {
                let apk_url = resolve_iris_apk_url(url.as_deref(), version.as_deref());
                source_desc = apk_url.clone();
                if matches!(fmt, OutputFormat::Text) && !quiet {
                    println!("Downloading Iris.apk from {apk_url} ...");
                }
                let http = reqwest::Client::builder()
                    .connect_timeout(Duration::from_secs(15))
                    .timeout(Duration::from_secs(120))
                    .build()?;
                let resp = http.get(&apk_url).send().await?;
                if !resp.status().is_success() {
                    return Err(Error::msg(format!(
                        "failed to download Iris.apk from '{apk_url}': HTTP {}",
                        resp.status()
                    )));
                }
                let apk_bytes = resp.bytes().await?;
                let actual_md5 = md5_hex(&apk_bytes);
                md5_calculated = Some(actual_md5.clone());

                if !skip_md5 {
                    let md5_url = format!("{apk_url}.MD5");
                    match http.get(&md5_url).send().await {
                        Ok(r) if r.status().is_success() => {
                            let md5_text = r.text().await.unwrap_or_default();
                            if let Some(expected_md5) = parse_md5_file(&md5_text) {
                                if expected_md5 != actual_md5 {
                                    return Err(Error::msg(format!(
                                        "Iris.apk MD5 mismatch (expected {expected_md5}, got {actual_md5})"
                                    )));
                                }
                                md5_verified = true;
                            } else {
                                emit_cli_warning(
                                    fmt,
                                    &format!("could not parse MD5 file from {md5_url}; continuing"),
                                );
                            }
                        }
                        Ok(r) => {
                            emit_cli_warning(
                                fmt,
                                &format!(
                                    "MD5 checksum unavailable ({md5_url}: HTTP {}); continuing without MD5 check",
                                    r.status()
                                ),
                            );
                        }
                        Err(err) => {
                            emit_cli_warning(
                                fmt,
                                &format!(
                                    "failed to fetch MD5 checksum ({err}); continuing without MD5 check"
                                ),
                            );
                        }
                    }
                }

                let guard = TempFileGuard::new("iris", "apk");
                tokio::fs::write(&guard.path, &apk_bytes).await?;
                let p = guard.path.clone();
                _tmp_guard = Some(guard);
                p
            };

            let push_out = run_adb_device(
                &serial,
                &[
                    "push",
                    &local_apk_path.to_string_lossy(),
                    IRIS_APK_REMOTE_PATH,
                ],
            )
            .await?;
            if !push_out.success {
                return Err(Error::msg(format!(
                    "adb push failed for {serial}: {}{}",
                    push_out.stdout, push_out.stderr
                )));
            }

            let verify = run_adb_device(
                &serial,
                &["shell", &format!("ls -l {IRIS_APK_REMOTE_PATH}")],
            )
            .await?;
            if !verify.success {
                return Err(Error::msg(format!(
                    "failed to verify {IRIS_APK_REMOTE_PATH} on {serial}"
                )));
            }

            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        println!(
                            "Installed Iris.apk to {serial}:{IRIS_APK_REMOTE_PATH} (md5_verified={md5_verified})."
                        );
                        println!("Next step: iris-rs iris start -s {serial}");
                    }
                }
                _ => print_json(
                    &json!({
                        "ok": true,
                        "device": serial,
                        "source": source_desc,
                        "remote_path": IRIS_APK_REMOTE_PATH,
                        "md5": md5_calculated,
                        "md5_verified": md5_verified,
                    }),
                    fmt,
                ),
            }
            Ok(())
        }
        IrisCmd::Start { device, foreground } => {
            ensure_adb_installed().await?;
            let serial = resolve_connected_serial(device.as_deref()).await?;

            if let Some(pid) = get_iris_pid(&serial).await? {
                if foreground {
                    return Err(Error::InvalidInput(format!(
                        "Iris is already running on {serial} (PID {pid}); run `iris-rs iris stop -s {serial}` first"
                    )));
                }
                match fmt {
                    OutputFormat::Text => {
                        if !quiet {
                            println!("Iris is already running on {serial} (PID {pid}).");
                        }
                    }
                    _ => print_json(
                        &json!({
                            "ok": true,
                            "device": serial,
                            "already_running": true,
                            "pid": pid,
                        }),
                        fmt,
                    ),
                }
                return Ok(());
            }

            if !remote_file_exists(&serial, IRIS_APK_REMOTE_PATH).await? {
                return Err(Error::InvalidInput(format!(
                    "{IRIS_APK_REMOTE_PATH} not found on {serial}; run `iris-rs iris install -s {serial}` first"
                )));
            }

            if foreground {
                if matches!(fmt, OutputFormat::Text) && !quiet {
                    println!(
                        "Starting Iris in foreground on {serial} (Ctrl+C to detach; use `iris-rs iris stop` if it stays running)..."
                    );
                }
                let cmd = format!(
                    "su root sh -c \"CLASSPATH={IRIS_APK_REMOTE_PATH} app_process / {IRIS_MAIN_CLASS}\""
                );
                let status = Command::new("adb")
                    .args(["-s", &serial, "shell", &cmd])
                    .stdin(Stdio::inherit())
                    .stdout(Stdio::inherit())
                    .stderr(Stdio::inherit())
                    .status()
                    .await?;
                if !status.success() {
                    return Err(Error::msg(format!(
                        "Iris foreground process exited with {status}"
                    )));
                }
                return Ok(());
            }

            let pid = start_iris_background(&serial).await?;
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        println!("Started Iris on {serial} (PID {pid}).");
                        println!("Verify with: iris-rs --url {iris_url} doctor");
                    }
                }
                _ => print_json(
                    &json!({
                        "ok": true,
                        "device": serial,
                        "already_running": false,
                        "pid": pid,
                    }),
                    fmt,
                ),
            }
            Ok(())
        }
        IrisCmd::Stop { device } => {
            ensure_adb_installed().await?;
            let serial = resolve_connected_serial(device.as_deref()).await?;
            let prev_pid = stop_iris_process(&serial).await?;
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        match prev_pid {
                            Some(pid) => println!("Stopped Iris on {serial} (was PID {pid})."),
                            None => println!("Iris is not running on {serial}."),
                        }
                    }
                }
                _ => print_json(
                    &json!({
                        "ok": true,
                        "device": serial,
                        "stopped": prev_pid.is_some(),
                        "previous_pid": prev_pid,
                    }),
                    fmt,
                ),
            }
            Ok(())
        }
        IrisCmd::Restart { device } => {
            ensure_adb_installed().await?;
            let serial = resolve_connected_serial(device.as_deref()).await?;
            let prev_pid = stop_iris_process(&serial).await?;
            if !remote_file_exists(&serial, IRIS_APK_REMOTE_PATH).await? {
                return Err(Error::InvalidInput(format!(
                    "{IRIS_APK_REMOTE_PATH} not found on {serial}; run `iris-rs iris install -s {serial}` first"
                )));
            }
            let new_pid = start_iris_background(&serial).await?;
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        println!(
                            "Restarted Iris on {serial} (previous={prev_pid:?}, new PID={new_pid})."
                        );
                    }
                }
                _ => print_json(
                    &json!({
                        "ok": true,
                        "device": serial,
                        "previous_pid": prev_pid,
                        "pid": new_pid,
                    }),
                    fmt,
                ),
            }
            Ok(())
        }
        IrisCmd::Status { device } => {
            ensure_adb_installed().await?;
            let serial = resolve_connected_serial(device.as_deref()).await?;
            let apk_installed = remote_file_exists(&serial, IRIS_APK_REMOTE_PATH).await?;
            let pid = get_iris_pid(&serial).await?;
            let http_probe = probe_iris_http(iris_url).await;

            match fmt {
                OutputFormat::Text => {
                    println!("Device:        {serial}");
                    println!(
                        "Iris APK:      {}",
                        if apk_installed {
                            IRIS_APK_REMOTE_PATH
                        } else {
                            "not installed"
                        }
                    );
                    println!(
                        "ADB Process:   {}",
                        pid.map(|p| format!("running (PID {p})"))
                            .unwrap_or_else(|| "stopped".into())
                    );
                    println!(
                        "HTTP Probe:    {iris_url} -> {}",
                        if http_probe.reachable {
                            "reachable"
                        } else {
                            "unreachable"
                        }
                    );
                    if let Some(resolved) = http_probe.bot_id_resolved {
                        println!("bot_id_resolved: {resolved}");
                    }
                    if let Some(obs) = http_probe.db_observing {
                        println!("db_observing:    {obs}");
                    }
                }
                _ => print_json(
                    &json!({
                        "device": serial,
                        "apk_installed": apk_installed,
                        "running": pid.is_some(),
                        "pid": pid,
                        "http_url": iris_url,
                        "http_reachable": http_probe.reachable,
                        "bot_id_resolved": http_probe.bot_id_resolved,
                        "db_observing": http_probe.db_observing,
                        "ws_subscribers": http_probe.ws_subscribers,
                    }),
                    fmt,
                ),
            }
            Ok(())
        }
        IrisCmd::CheckKakao { device } => {
            ensure_adb_installed().await?;
            let serial = resolve_connected_serial(device.as_deref()).await?;
            let report = inspect_kakao_on_device(&serial, Some(iris_url)).await?;
            match fmt {
                OutputFormat::Text => {
                    println!("Device:            {}", report.device);
                    println!(
                        "KakaoTalk app:     {}",
                        if report.package_installed {
                            "installed"
                        } else {
                            "NOT installed"
                        }
                    );
                    println!(
                        "KakaoTalk.db:      {}{}",
                        if report.db_exists {
                            "present"
                        } else {
                            "missing"
                        },
                        report
                            .db_size_bytes
                            .map(|b| format!(" ({b} bytes)"))
                            .unwrap_or_default()
                    );
                    if let Some(out) = report.outgoing_logs {
                        println!(
                            "Sent messages:     {out} (total chat_logs: {})",
                            report.total_logs.unwrap_or(0)
                        );
                    }
                    if let Some(resolved) = report.iris_bot_id_resolved {
                        println!("Iris bot_id ready: {resolved}");
                    }
                    println!(
                        "Ready for Iris:    {} [{}]",
                        report.ready, report.checkpoint
                    );
                    if let Some(ref instr) = report.instruction {
                        println!("Next action:       {instr}");
                    }
                }
                _ => print_json(&serde_json::to_value(&report)?, fmt),
            }
            Ok(())
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct IrisHttpProbe {
    pub reachable: bool,
    pub bot_id_resolved: Option<bool>,
    pub db_observing: Option<bool>,
    pub ws_subscribers: Option<u32>,
}

pub(crate) async fn probe_iris_http(iris_url: &str) -> IrisHttpProbe {
    let Ok(api) = IrisApi::from_url(iris_url) else {
        return IrisHttpProbe::default();
    };
    let api = api
        .with_timeout(Duration::from_secs(3))
        .with_connect_timeout(Duration::from_secs(2))
        .with_max_get_retries(0);
    if let Ok(ps) = api.process_status().await {
        return IrisHttpProbe {
            reachable: true,
            bot_id_resolved: ps.bot_id_resolved,
            db_observing: ps.db_observing,
            ws_subscribers: ps.ws_subscribers,
        };
    }
    if let Ok(cfg) = api.get_config().await {
        return IrisHttpProbe {
            reachable: true,
            bot_id_resolved: Some(cfg.bot_id > 0),
            db_observing: None,
            ws_subscribers: None,
        };
    }
    IrisHttpProbe::default()
}

pub(crate) struct CmdOutput {
    pub success: bool,
    pub stdout: String,
    pub stderr: String,
}

pub(crate) async fn is_adb_installed() -> bool {
    Command::new("adb")
        .arg("version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|s| s.success())
}

pub(crate) async fn ensure_adb_installed() -> Result<()> {
    if is_adb_installed().await {
        return Ok(());
    }
    Err(Error::InvalidInput(
        "`adb` is not installed or not in PATH (install `adb` on Ubuntu/Debian, `android-tools` on Arch/Fedora, or Android Platform Tools on Windows/macOS)".into(),
    ))
}

pub(crate) async fn run_adb_raw(args: &[&str]) -> Result<CmdOutput> {
    let out = Command::new("adb").args(args).output().await?;
    Ok(CmdOutput {
        success: out.status.success(),
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    })
}

pub(crate) async fn run_adb_device(serial: &str, args: &[&str]) -> Result<CmdOutput> {
    let mut full = Vec::with_capacity(args.len() + 2);
    full.push("-s");
    full.push(serial);
    full.extend_from_slice(args);
    run_adb_raw(&full).await
}

pub(crate) async fn list_adb_devices() -> Result<Vec<AdbDevice>> {
    let out = run_adb_raw(&["devices", "-l"]).await?;
    if !out.success {
        return Err(Error::msg(format!(
            "`adb devices` failed: {}",
            out.stderr.trim()
        )));
    }
    Ok(parse_adb_devices(&out.stdout))
}

pub(crate) async fn resolve_connected_serial(requested: Option<&str>) -> Result<String> {
    let devices = list_adb_devices().await?;
    resolve_adb_serial(requested, &devices)
}

pub(crate) async fn remote_file_exists(serial: &str, remote_path: &str) -> Result<bool> {
    let out = run_adb_device(serial, &["shell", &format!("[ -f '{remote_path}' ]")]).await?;
    Ok(out.success)
}

pub(crate) async fn get_iris_pid(serial: &str) -> Result<Option<u32>> {
    let out = run_adb_device(
        serial,
        &["shell", "ps -ef 2>/dev/null || ps -f 2>/dev/null || ps"],
    )
    .await?;
    Ok(parse_iris_pid(&out.stdout))
}

pub(crate) async fn has_adb_root(serial: &str) -> bool {
    run_adb_device(serial, &["shell", "su root id -u"])
        .await
        .is_ok_and(|out| out.success && out.stdout.trim() == "0")
}

async fn start_iris_background(serial: &str) -> Result<u32> {
    let launch_cmd = format!(
        "su root sh -c 'nohup env CLASSPATH={IRIS_APK_REMOTE_PATH} app_process / {IRIS_MAIN_CLASS} </dev/null >/dev/null 2>&1 &'"
    );
    let _ = run_adb_device(serial, &["shell", &launch_cmd]).await?;

    for _ in 0..8 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        if let Some(pid) = get_iris_pid(serial).await? {
            return Ok(pid);
        }
    }
    Err(Error::msg(format!(
        "failed to start Iris on {serial} (process did not appear within 4s; run `iris-rs iris start -s {serial} --foreground` to view logs)"
    )))
}

async fn stop_iris_process(serial: &str) -> Result<Option<u32>> {
    let Some(pid) = get_iris_pid(serial).await? else {
        return Ok(None);
    };
    let kill_cmd = format!("su root sh -c 'kill -s SIGKILL {pid}'");
    let _ = run_adb_device(serial, &["shell", &kill_cmd]).await?;
    for _ in 0..6 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        if get_iris_pid(serial).await?.is_none() {
            return Ok(Some(pid));
        }
    }
    Err(Error::msg(format!(
        "failed to stop Iris PID {pid} on {serial}; process still running"
    )))
}

pub(crate) async fn inspect_kakao_on_device(
    serial: &str,
    iris_url: Option<&str>,
) -> Result<KakaoCheckReport> {
    let pm_out = run_adb_device(serial, &["shell", "pm path com.kakao.talk"]).await?;
    let db_script = r#"su root sh -c '
DB=/data/data/com.kakao.talk/databases/KakaoTalk.db
if [ -f "$DB" ]; then
  echo "DB_EXISTS=1"
  SZ=$(stat -c %s "$DB" 2>/dev/null || ls -l "$DB" 2>/dev/null | awk "{print \$5}")
  echo "DB_SIZE=$SZ"
  if command -v sqlite3 >/dev/null 2>&1; then
    echo "SQLITE3=1"
    TOT=$(sqlite3 "$DB" "SELECT COUNT(*) FROM chat_logs;" 2>/dev/null || echo "")
    OUT=$(sqlite3 "$DB" "SELECT COUNT(*) FROM chat_logs WHERE v LIKE '\''%WRITE%'\'' OR v LIKE '\''%POST%'\'';" 2>/dev/null || echo "")
    echo "TOTAL_LOGS=$TOT"
    echo "OUTGOING_LOGS=$OUT"
  else
    echo "SQLITE3=0"
  fi
else
  echo "DB_EXISTS=0"
fi'"#;
    let db_out = run_adb_device(serial, &["shell", db_script]).await?;
    let iris_bot_id_resolved = match iris_url {
        Some(url) => probe_iris_http(url).await.bot_id_resolved,
        None => None,
    };
    Ok(parse_kakao_check(
        serial,
        &pm_out.stdout,
        &db_out.stdout,
        iris_bot_id_resolved,
    ))
}

pub fn resolve_iris_apk_url(explicit_url: Option<&str>, version: Option<&str>) -> String {
    if let Some(u) = explicit_url {
        return u.to_owned();
    }
    if let Some(ver) = version {
        let trimmed = ver.trim().trim_start_matches('/');
        return format!("https://github.com/dolidolih/Iris/releases/download/{trimmed}/Iris.apk");
    }
    IRIS_LATEST_APK_URL.to_owned()
}

pub fn parse_adb_devices(output: &str) -> Vec<AdbDevice> {
    let mut devices = Vec::new();
    for line in output.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with("List of devices") || trimmed.starts_with('*')
        {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let Some(serial) = parts.next() else {
            continue;
        };
        let Some(state) = parts.next() else {
            continue;
        };
        let details = parts.collect::<Vec<_>>().join(" ");
        devices.push(AdbDevice {
            serial: serial.to_owned(),
            state: state.to_owned(),
            details,
        });
    }
    devices
}

pub fn resolve_adb_serial(requested: Option<&str>, devices: &[AdbDevice]) -> Result<String> {
    if let Some(req) = requested {
        let trimmed = req.trim();
        if trimmed.is_empty() {
            return Err(Error::InvalidInput(
                "device serial must not be empty".into(),
            ));
        }
        return Ok(trimmed.to_owned());
    }
    let ready: Vec<&AdbDevice> = devices.iter().filter(|d| d.state == "device").collect();
    match ready.as_slice() {
        [] => Err(Error::InvalidInput(format!(
            "no online ADB devices found; connect Redroid via `iris-rs iris connect {DEFAULT_ADB_TARGET}` or attach a USB device"
        ))),
        [one] => Ok(one.serial.clone()),
        many => {
            let list = many
                .iter()
                .map(|d| d.serial.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            Err(Error::InvalidInput(format!(
                "multiple ADB devices connected ({list}); pass `--device <serial>` explicitly"
            )))
        }
    }
}

pub fn parse_iris_pid(ps_output: &str) -> Option<u32> {
    for line in ps_output.lines() {
        let has_iris = (line.contains(IRIS_PROCESS_NAME) && line.contains(IRIS_PROCESS_KEYWORD))
            || line.contains(IRIS_MAIN_CLASS);
        if !has_iris || line.contains("sh -c") || line.contains("grep") {
            continue;
        }
        let cols: Vec<&str> = line.split_whitespace().collect();
        // `ps -f` / `ps -ef` puts PID in column 1 (0-indexed: USER PID PPID ...).
        if let Some(pid) = cols.get(1).and_then(|c| c.parse::<u32>().ok()) {
            return Some(pid);
        }
        // Fallback: first numeric token on the line.
        if let Some(pid) = cols.iter().find_map(|c| c.parse::<u32>().ok()) {
            return Some(pid);
        }
    }
    None
}

pub fn parse_kakao_check(
    device: &str,
    pm_output: &str,
    db_output: &str,
    iris_bot_id_resolved: Option<bool>,
) -> KakaoCheckReport {
    let package_installed = pm_output.lines().any(|l| l.trim().starts_with("package:"));
    let mut db_exists = false;
    let mut db_size_bytes = None;
    let mut sqlite3_available = false;
    let mut total_logs = None;
    let mut outgoing_logs = None;

    for line in db_output.lines() {
        if let Some((k, v)) = line.trim().split_once('=') {
            match k {
                "DB_EXISTS" => db_exists = v.trim() == "1",
                "DB_SIZE" => db_size_bytes = v.trim().parse::<u64>().ok(),
                "SQLITE3" => sqlite3_available = v.trim() == "1",
                "TOTAL_LOGS" => total_logs = v.trim().parse::<u64>().ok(),
                "OUTGOING_LOGS" => outgoing_logs = v.trim().parse::<u64>().ok(),
                _ => {}
            }
        }
    }

    let (ready, checkpoint, instruction) = if !package_installed {
        (
            false,
            "HUMAN".to_owned(),
            Some(format!(
                "KakaoTalk is not installed on {device}. Run `iris-rs setup aurora -s {device} --launch`, open `scrcpy -s {device}`, and install the latest KakaoTalk from Aurora Store."
            )),
        )
    } else if !db_exists {
        (
            false,
            "HUMAN".to_owned(),
            Some(format!(
                "KakaoTalk is installed but not signed in yet (`KakaoTalk.db` missing). Open `scrcpy -s {device}`, sign in to KakaoTalk, and send at least 1 message (e.g. in '나와의 채팅')."
            )),
        )
    } else if iris_bot_id_resolved == Some(true) {
        (true, "DONE".to_owned(), None)
    } else if sqlite3_available {
        if outgoing_logs.unwrap_or(0) > 0 {
            (true, "AUTO".to_owned(), None)
        } else {
            (
                false,
                "HUMAN".to_owned(),
                Some(format!(
                    "KakaoTalk is signed in, but no outgoing message was found yet. Open `scrcpy -s {device}` and send at least 1 message (e.g. to '나와의 채팅') so Iris can resolve your bot_id."
                )),
            )
        }
    } else if iris_bot_id_resolved == Some(false) {
        (
            false,
            "HUMAN".to_owned(),
            Some(format!(
                "Iris reports `bot_id_resolved = false`. Open `scrcpy -s {device}` and send at least 1 message in KakaoTalk (e.g. '나와의 채팅'), then restart Iris."
            )),
        )
    } else {
        // `KakaoTalk.db` exists but `sqlite3` binary is absent on Android: let Iris install/start proceed and verify via `iris-rs doctor`.
        (
            true,
            "AUTO".to_owned(),
            Some(
                "KakaoTalk.db exists (device lacks `sqlite3` CLI for direct row inspection). Ensure you have sent at least 1 message in KakaoTalk, then verify `bot_id_resolved: true` via `iris-rs doctor` after starting Iris.".into(),
            ),
        )
    };

    KakaoCheckReport {
        device: device.to_owned(),
        package_installed,
        db_exists,
        db_size_bytes,
        sqlite3_available,
        total_logs,
        outgoing_logs,
        iris_bot_id_resolved,
        ready,
        checkpoint,
        instruction,
    }
}

pub fn parse_md5_file(content: &str) -> Option<String> {
    let token = content.split_whitespace().next()?;
    if token.len() == 32 && token.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(token.to_ascii_lowercase())
    } else {
        None
    }
}

/// Pure-Rust RFC 1321 MD5 digest returned as 32 lowercase hex characters.
///
/// Used solely to verify `Iris.apk` integrity against `Iris.apk.MD5` from GitHub Releases
/// without requiring an external `md5sum` binary or additional crate dependency.
pub fn md5_hex(input: &[u8]) -> String {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];

    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity(input.len() + 72);
    msg.extend_from_slice(input);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());

    let mut a0: u32 = 0x6745_2301;
    let mut b0: u32 = 0xefcd_ab89;
    let mut c0: u32 = 0x98ba_dcfe;
    let mut d0: u32 = 0x1032_5476;

    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            m[i] = u32::from_le_bytes(*word);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | ((!b) & d), i),
                16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | (!d)), (7 * i) % 16),
            };
            let temp = d;
            d = c;
            c = b;
            let sum = a.wrapping_add(f).wrapping_add(K[i]).wrapping_add(m[g]);
            b = b.wrapping_add(sum.rotate_left(S[i]));
            a = temp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }

    let mut digest = [0u8; 16];
    digest[0..4].copy_from_slice(&a0.to_le_bytes());
    digest[4..8].copy_from_slice(&b0.to_le_bytes());
    digest[8..12].copy_from_slice(&c0.to_le_bytes());
    digest[12..16].copy_from_slice(&d0.to_le_bytes());

    let mut hex = String::with_capacity(32);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn md5_matches_rfc1321_test_vectors() {
        assert_eq!(md5_hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(md5_hex(b"a"), "0cc175b9c0f1b6a831c399e269772661");
        assert_eq!(md5_hex(b"abc"), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            md5_hex(b"message digest"),
            "f96b697d7cb7938d525a2f31aaf161d0"
        );
        assert_eq!(
            md5_hex(b"abcdefghijklmnopqrstuvwxyz"),
            "c3fcd3d76192e4007dfb496cca67e13b"
        );
    }

    #[test]
    fn parse_md5_adb_devices_and_iris_pid() {
        assert_eq!(
            parse_md5_file("900150983CD24FB0D6963F7D28E17F72  Iris.apk\n").as_deref(),
            Some("900150983cd24fb0d6963f7d28e17f72")
        );
        assert_eq!(parse_md5_file("not-a-hash"), None);

        let devices = parse_adb_devices(
            "* daemon not running; starting now at tcp:5037\n\
             List of devices attached\n\
             127.0.0.1:5555         device product:redroid model:SM_T970\n\
             emulator-5554          offline\n",
        );
        assert_eq!(devices.len(), 2);
        assert_eq!(
            resolve_adb_serial(None, &devices).unwrap(),
            "127.0.0.1:5555"
        );

        let multi = vec![
            AdbDevice {
                serial: "127.0.0.1:5555".into(),
                state: "device".into(),
                details: String::new(),
            },
            AdbDevice {
                serial: "USB123".into(),
                state: "device".into(),
                details: String::new(),
            },
        ];
        assert!(resolve_adb_serial(None, &multi).is_err());
        assert_eq!(
            resolve_adb_serial(Some("USB123"), &multi).unwrap(),
            "USB123"
        );

        let ps = "\
root          1      0 0 10:00:00 ?     00:00:01 init
root       4100   4099 0 10:01:00 ?     00:00:00 sh -c CLASSPATH=/data/local/tmp/Iris.apk app_process / party.qwer.iris.Main
root       4101   4100 0 10:01:00 ?     00:00:02 app_process / party.qwer.iris.Main
";
        assert_eq!(parse_iris_pid(ps), Some(4101));
    }

    #[test]
    fn parse_kakao_check_transitions() {
        let missing = parse_kakao_check("127.0.0.1:5555", "", "DB_EXISTS=0", None);
        assert!(!missing.ready);
        assert_eq!(missing.checkpoint, "HUMAN");

        let no_msg = parse_kakao_check(
            "127.0.0.1:5555",
            "package:/data/app/com.kakao.talk/base.apk",
            "DB_EXISTS=1\nDB_SIZE=65536\nSQLITE3=1\nTOTAL_LOGS=0\nOUTGOING_LOGS=0\n",
            None,
        );
        assert!(!no_msg.ready);
        assert_eq!(no_msg.checkpoint, "HUMAN");

        let ready = parse_kakao_check(
            "127.0.0.1:5555",
            "package:/data/app/com.kakao.talk/base.apk",
            "DB_EXISTS=1\nDB_SIZE=65536\nSQLITE3=1\nTOTAL_LOGS=3\nOUTGOING_LOGS=1\n",
            None,
        );
        assert!(ready.ready);
        assert_eq!(ready.checkpoint, "AUTO");
    }
}
