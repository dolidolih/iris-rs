//! Resumable environment bootstrap & setup state machine (`iris-rs setup ...`).
//!
//! Guides both humans and AI coding agents from a fresh Linux (Ubuntu, Arch, Debian,
//! Fedora, etc.) or Windows (WSL2) host all the way to a verified
//! `Redroid -> Aurora Store -> KakaoTalk -> Iris -> iris-rs` deployment.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use clap::{Args as ClapArgs, Subcommand, ValueEnum};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::process::Command;

use super::iris_ctl::{
    DEFAULT_ADB_TARGET, IRIS_APK_REMOTE_PATH, KakaoCheckReport, TempFileGuard,
    ensure_adb_installed, get_iris_pid, has_adb_root, inspect_kakao_on_device, is_adb_installed,
    list_adb_devices, probe_iris_http, remote_file_exists, resolve_adb_serial,
    resolve_connected_serial, run_adb_device,
};
use super::{OutputFormat, print_json};
use crate::error::{Error, Result};

/// Embedded complete setup playbook (`docs/setup_guide.md`).
pub const SETUP_GUIDE_MD: &str = crate::SETUP_GUIDE_MD;

pub const DEFAULT_REDROID_IMAGE: &str = "redroid/redroid:14.0.0-latest";
pub const DEFAULT_REDROID_NAME: &str = "redroid";
pub const DEFAULT_REDROID_MODEL: &str = "SM-T970";
pub const DEFAULT_REDROID_BRAND: &str = "Samsung";
pub const AURORA_FDROID_API_URL: &str = "https://f-droid.org/api/v1/packages/com.aurora.store";
pub const AURORA_PACKAGE_NAME: &str = "com.aurora.store";

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SetupOs {
    Auto,
    All,
    Ubuntu,
    Arch,
    Debian,
    Fedora,
    Linux,
    Wsl2,
    Windows,
    Macos,
}

#[derive(Debug, Subcommand)]
pub enum SetupCmd {
    /// Inspect host OS, kernel binder, Docker, Redroid, ADB, KakaoTalk, and Iris, returning the exact next step.
    Status {
        /// Optional ADB serial to inspect (auto-selected when one device is connected).
        #[arg(short = 's', long)]
        device: Option<String>,
        /// Docker container name for Redroid.
        #[arg(long, default_value = DEFAULT_REDROID_NAME)]
        container_name: String,
    },

    /// Print the OS-specific Redroid + KakaoTalk + Iris bootstrap playbook (offline).
    Guide {
        /// Target OS/distro (`auto` detects the current host; `all` prints the complete playbook).
        #[arg(long, value_enum, default_value_t = SetupOs::Auto)]
        os: SetupOs,
    },

    /// Load and persist Android Binder kernel support on Linux (supports --dry-run).
    Binder {
        /// Print commands and systemd unit without modifying the host.
        #[arg(long)]
        dry_run: bool,
    },

    /// Launch (or preview via --dry-run) the Redroid Android 14 container for Iris.
    Redroid(RedroidArgs),

    /// Download and install official Aurora Store (from F-Droid) onto Redroid via ADB so you can install latest KakaoTalk.
    Aurora {
        /// Target ADB device serial (auto-selected when exactly one device is connected).
        #[arg(short = 's', long)]
        device: Option<String>,
        /// Install a local Aurora Store APK file instead of downloading from F-Droid.
        #[arg(long, conflicts_with = "apk_url")]
        apk_file: Option<PathBuf>,
        /// Override download URL for Aurora Store APK.
        #[arg(long)]
        apk_url: Option<String>,
        /// Launch Aurora Store inside Android immediately after installing.
        #[arg(long)]
        launch: bool,
        /// Resolve APK URL and print planned ADB actions without executing them.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Debug, Clone, ClapArgs)]
pub struct RedroidArgs {
    /// Docker container name.
    #[arg(long, default_value = DEFAULT_REDROID_NAME)]
    pub name: String,

    /// Redroid container image (14.0.0-latest includes ARM translation out of the box).
    #[arg(long, default_value = DEFAULT_REDROID_IMAGE)]
    pub image: String,

    /// Host directory mounted to `/data` inside Redroid (defaults to `~/redroid-data`).
    #[arg(long)]
    pub data_dir: Option<PathBuf>,

    /// Host bind IP for exposed ports (`127.0.0.1` by default to prevent LAN exposure of root ADB; use `0.0.0.0` only behind a firewall).
    #[arg(long, default_value = "127.0.0.1")]
    pub bind: String,

    /// Host port mapped to container ADB port `5555`.
    #[arg(long, default_value_t = 5555)]
    pub adb_port: u16,

    /// Host port mapped to container Iris HTTP port `3000`.
    #[arg(long, default_value_t = 3000)]
    pub iris_port: u16,

    /// Android `ro.product.model` property (tablet default `SM-T970` enables KakaoTalk sub-device login).
    #[arg(long, default_value = DEFAULT_REDROID_MODEL)]
    pub model: String,

    /// Android `ro.product.brand` property.
    #[arg(long, default_value = DEFAULT_REDROID_BRAND)]
    pub brand: String,

    /// Additional `key=value` Android boot properties passed to Redroid (repeatable).
    #[arg(long = "prop")]
    pub extra_props: Vec<String>,

    /// Print the exact `docker run` command without running it.
    #[arg(long)]
    pub dry_run: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HostProfile {
    pub os: String,
    pub arch: String,
    pub distro: SetupOs,
    pub distro_id: Option<String>,
    pub distro_version: Option<String>,
    pub pretty_name: Option<String>,
    pub is_wsl2: bool,
    pub kernel: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BinderStatus {
    pub ready: bool,
    /// `"binderfs"`, `"binder_device"`, `"available_unloaded"`, `"missing"`, or `"host_managed"`.
    pub mode: String,
    pub dev_binderfs: bool,
    pub dev_binder: bool,
    pub filesystem_registered: bool,
    pub kernel_config_binder: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DockerStatus {
    pub installed: bool,
    pub daemon_running: bool,
    pub permission_ok: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RedroidStatus {
    pub container_name: String,
    pub exists: bool,
    pub running: bool,
    pub status_text: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AdbStatus {
    pub installed: bool,
    pub scrcpy_installed: bool,
    pub selected_device: Option<String>,
    pub online_devices: Vec<String>,
    pub root_ok: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IrisSetupStatus {
    pub apk_installed: Option<bool>,
    pub pid: Option<u32>,
    pub http_url: String,
    pub http_reachable: bool,
    pub bot_id_resolved: Option<bool>,
    pub db_observing: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NextStep {
    pub step: String,
    /// `"AUTO"`, `"REBOOT"`, `"HUMAN"`, or `"DONE"`.
    pub checkpoint: String,
    pub summary: String,
    pub commands: Vec<String>,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SetupStatusReport {
    pub host: HostProfile,
    pub binder: BinderStatus,
    pub docker: DockerStatus,
    pub redroid: RedroidStatus,
    pub adb: AdbStatus,
    pub kakao: Option<KakaoCheckReport>,
    pub iris: IrisSetupStatus,
    pub next_step: NextStep,
}

pub async fn handle_setup_cmd(
    action: SetupCmd,
    iris_url: &str,
    fmt: OutputFormat,
    quiet: bool,
) -> Result<()> {
    match action {
        SetupCmd::Status {
            device,
            container_name,
        } => {
            let report = collect_setup_status(device.as_deref(), &container_name, iris_url).await;
            match fmt {
                OutputFormat::Text => print_status_text(&report),
                _ => print_json(&serde_json::to_value(&report)?, fmt),
            }
            Ok(())
        }
        SetupCmd::Guide { os } => {
            let resolved = match os {
                SetupOs::Auto => detect_host_profile().distro,
                other => other,
            };
            let content = render_guide_for_os(resolved);
            match fmt {
                OutputFormat::Text => print!("{content}"),
                _ => print_json(&json!({ "os": resolved, "content": content }), fmt),
            }
            Ok(())
        }
        SetupCmd::Binder { dry_run } => handle_setup_binder(dry_run, fmt, quiet).await,
        SetupCmd::Redroid(args) => handle_setup_redroid(args, fmt, quiet).await,
        SetupCmd::Aurora {
            device,
            apk_file,
            apk_url,
            launch,
            dry_run,
        } => {
            handle_setup_aurora(
                device.as_deref(),
                apk_file,
                apk_url,
                launch,
                dry_run,
                fmt,
                quiet,
            )
            .await
        }
    }
}

fn print_status_text(r: &SetupStatusReport) {
    let icon = |ok: bool| if ok { "OK" } else { "MISSING" };
    println!("=== iris-rs setup status ===");
    println!(
        "1. Host:      {} ({}, {:?}, wsl2={}, kernel={})",
        r.host.pretty_name.as_deref().unwrap_or(r.host.os.as_str()),
        r.host.arch,
        r.host.distro,
        r.host.is_wsl2,
        r.host.kernel.as_deref().unwrap_or("unknown")
    );
    println!(
        "2. Binder:    [{}] mode={}",
        icon(r.binder.ready),
        r.binder.mode
    );
    println!(
        "3. Docker:    [{}] installed={}, daemon={}",
        icon(r.docker.installed && r.docker.daemon_running && r.docker.permission_ok),
        r.docker.installed,
        r.docker.daemon_running
    );
    println!(
        "4. Redroid:   [{}] container='{}', exists={}, running={}",
        icon(r.redroid.running),
        r.redroid.container_name,
        r.redroid.exists,
        r.redroid.running
    );
    println!(
        "5. ADB:       [{}] adb={}, scrcpy={}, device={}",
        icon(r.adb.installed && r.adb.selected_device.is_some()),
        r.adb.installed,
        r.adb.scrcpy_installed,
        r.adb.selected_device.as_deref().unwrap_or("none")
    );
    let kakao_ok = r.kakao.as_ref().is_some_and(|k| k.ready);
    println!(
        "6. KakaoTalk: [{}] {}",
        icon(kakao_ok),
        match &r.kakao {
            Some(k) => format!(
                "installed={}, db_exists={}, outgoing_logs={:?}",
                k.package_installed, k.db_exists, k.outgoing_logs
            ),
            None => "device not connected yet".into(),
        }
    );
    let iris_ok = r.iris.http_reachable && r.iris.bot_id_resolved == Some(true);
    println!(
        "7. Iris:      [{}] apk={:?}, pid={:?}, http={} (bot_id_resolved={:?})",
        icon(iris_ok),
        r.iris.apk_installed,
        r.iris.pid,
        r.iris.http_reachable,
        r.iris.bot_id_resolved
    );
    println!();
    println!(
        "Next Step [{}]: {} — {}",
        r.next_step.checkpoint, r.next_step.step, r.next_step.summary
    );
    for cmd in &r.next_step.commands {
        println!("  $ {cmd}");
    }
    for note in &r.next_step.notes {
        println!("  * {note}");
    }
}

async fn collect_setup_status(
    requested_device: Option<&str>,
    container_name: &str,
    iris_url: &str,
) -> SetupStatusReport {
    let host = detect_host_profile();
    let binder = detect_binder_status(&host);
    let docker = detect_docker_status().await;
    let redroid = detect_redroid_status(&docker, container_name).await;

    let adb_installed = is_adb_installed().await;
    let scrcpy_installed = command_succeeds("scrcpy", &["--version"]).await;
    let devices = if adb_installed {
        list_adb_devices().await.unwrap_or_default()
    } else {
        Vec::new()
    };
    let online_devices: Vec<String> = devices
        .iter()
        .filter(|d| d.state == "device")
        .map(|d| d.serial.clone())
        .collect();
    let selected_device = if adb_installed {
        resolve_adb_serial(requested_device, &devices).ok()
    } else {
        None
    };
    let root_ok = match selected_device.as_deref() {
        Some(serial) => Some(has_adb_root(serial).await),
        None => None,
    };

    let adb = AdbStatus {
        installed: adb_installed,
        scrcpy_installed,
        selected_device: selected_device.clone(),
        online_devices,
        root_ok,
    };

    let http_probe = probe_iris_http(iris_url).await;
    let (kakao, apk_installed, pid) = if let Some(serial) = selected_device.as_deref() {
        let kakao = inspect_kakao_on_device(serial, Some(iris_url)).await.ok();
        let apk = remote_file_exists(serial, IRIS_APK_REMOTE_PATH).await.ok();
        let pid = get_iris_pid(serial).await.ok().flatten();
        (kakao, apk, pid)
    } else {
        (None, None, None)
    };

    let iris = IrisSetupStatus {
        apk_installed,
        pid,
        http_url: iris_url.to_owned(),
        http_reachable: http_probe.reachable,
        bot_id_resolved: http_probe.bot_id_resolved,
        db_observing: http_probe.db_observing,
    };

    let mut report = SetupStatusReport {
        host,
        binder,
        docker,
        redroid,
        adb,
        kakao,
        iris,
        next_step: NextStep {
            step: String::new(),
            checkpoint: String::new(),
            summary: String::new(),
            commands: Vec::new(),
            notes: Vec::new(),
        },
    };
    report.next_step = compute_next_step(&report);
    report
}

async fn command_succeeds(program: &str, args: &[&str]) -> bool {
    Command::new(program)
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|s| s.success())
}

pub fn detect_host_profile() -> HostProfile {
    let os_release = fs::read_to_string("/etc/os-release").ok();
    let proc_version = fs::read_to_string("/proc/version").ok();
    let kernel = fs::read_to_string("/proc/sys/kernel/osrelease")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let mut profile = classify_host(
        std::env::consts::OS,
        std::env::consts::ARCH,
        os_release.as_deref(),
        proc_version.as_deref(),
    );
    profile.kernel = kernel;
    profile
}

pub fn classify_host(
    os: &str,
    arch: &str,
    os_release: Option<&str>,
    proc_version: Option<&str>,
) -> HostProfile {
    let is_wsl2 = proc_version.is_some_and(|v| {
        let lower = v.to_ascii_lowercase();
        lower.contains("microsoft") || lower.contains("wsl")
    });

    if os == "windows" {
        return HostProfile {
            os: os.to_owned(),
            arch: arch.to_owned(),
            distro: SetupOs::Windows,
            distro_id: Some("windows".into()),
            distro_version: None,
            pretty_name: Some("Windows".into()),
            is_wsl2: false,
            kernel: None,
        };
    }
    if os == "macos" {
        return HostProfile {
            os: os.to_owned(),
            arch: arch.to_owned(),
            distro: SetupOs::Macos,
            distro_id: Some("macos".into()),
            distro_version: None,
            pretty_name: Some("macOS".into()),
            is_wsl2: false,
            kernel: None,
        };
    }

    let mut id = None;
    let mut id_like = None;
    let mut version_id = None;
    let mut pretty_name = None;

    if let Some(content) = os_release {
        for line in content.lines() {
            let trimmed = line.trim();
            if let Some((k, v)) = trimmed.split_once('=') {
                let clean = v.trim().trim_matches('"').trim_matches('\'').to_owned();
                match k {
                    "ID" => id = Some(clean.to_ascii_lowercase()),
                    "ID_LIKE" => id_like = Some(clean.to_ascii_lowercase()),
                    "VERSION_ID" => version_id = Some(clean),
                    "PRETTY_NAME" => pretty_name = Some(clean),
                    _ => {}
                }
            }
        }
    }

    let distro = if is_wsl2 {
        SetupOs::Wsl2
    } else {
        let id_str = id.as_deref().unwrap_or("");
        let like_str = id_like.as_deref().unwrap_or("");
        if id_str == "ubuntu" || like_str.split_whitespace().any(|t| t == "ubuntu") {
            SetupOs::Ubuntu
        } else if matches!(
            id_str,
            "arch" | "endeavouros" | "cachyos" | "manjaro" | "garuda"
        ) || like_str.split_whitespace().any(|t| t == "arch")
        {
            SetupOs::Arch
        } else if id_str == "debian" || like_str.split_whitespace().any(|t| t == "debian") {
            SetupOs::Debian
        } else if matches!(id_str, "fedora" | "rhel" | "centos" | "rocky" | "almalinux")
            || like_str
                .split_whitespace()
                .any(|t| matches!(t, "fedora" | "rhel"))
        {
            SetupOs::Fedora
        } else {
            SetupOs::Linux
        }
    };

    HostProfile {
        os: os.to_owned(),
        arch: arch.to_owned(),
        distro,
        distro_id: id,
        distro_version: version_id,
        pretty_name,
        is_wsl2,
        kernel: None,
    }
}

fn detect_binder_status(host: &HostProfile) -> BinderStatus {
    if host.os != "linux" {
        return BinderStatus {
            ready: false,
            mode: "host_managed".into(),
            dev_binderfs: false,
            dev_binder: false,
            filesystem_registered: false,
            kernel_config_binder: None,
        };
    }

    let dev_binderfs = Path::new("/dev/binderfs/binder-control").exists()
        || Path::new("/dev/binderfs/binder").exists();
    let dev_binder = Path::new("/dev/binder").exists();
    let proc_fs = fs::read_to_string("/proc/filesystems").unwrap_or_default();

    let boot_config = host
        .kernel
        .as_deref()
        .and_then(|k| fs::read_to_string(format!("/boot/config-{k}")).ok());

    detect_binder_from_inputs(dev_binderfs, dev_binder, &proc_fs, boot_config.as_deref())
}

pub fn detect_binder_from_inputs(
    dev_binderfs: bool,
    dev_binder: bool,
    proc_filesystems: &str,
    kernel_config: Option<&str>,
) -> BinderStatus {
    let filesystem_registered = proc_filesystems
        .lines()
        .any(|line| line.split_whitespace().any(|tok| tok == "binder"));

    let kernel_config_binder = kernel_config.map(|cfg| {
        cfg.lines().any(|l| {
            let t = l.trim();
            t == "CONFIG_ANDROID_BINDER_IPC=y"
                || t == "CONFIG_ANDROID_BINDER_IPC=m"
                || t == "CONFIG_ANDROID_BINDERFS=y"
        })
    });

    let (ready, mode) = if dev_binderfs || filesystem_registered {
        (true, "binderfs".to_owned())
    } else if dev_binder {
        (true, "binder_device".to_owned())
    } else if kernel_config_binder == Some(true) {
        (false, "available_unloaded".to_owned())
    } else {
        (false, "missing".to_owned())
    };

    BinderStatus {
        ready,
        mode,
        dev_binderfs,
        dev_binder,
        filesystem_registered,
        kernel_config_binder,
    }
}

async fn detect_docker_status() -> DockerStatus {
    let installed = command_succeeds("docker", &["--version"]).await;
    if !installed {
        return DockerStatus {
            installed: false,
            daemon_running: false,
            permission_ok: false,
            error: Some("`docker` binary not found in PATH".into()),
        };
    }
    match Command::new("docker")
        .args(["info", "--format", "{{.ServerVersion}}"])
        .output()
        .await
    {
        Ok(out) if out.status.success() => DockerStatus {
            installed: true,
            daemon_running: true,
            permission_ok: true,
            error: None,
        },
        Ok(out) => {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            let perm_denied = stderr.to_ascii_lowercase().contains("permission denied");
            DockerStatus {
                installed: true,
                daemon_running: perm_denied,
                permission_ok: !perm_denied,
                error: Some(stderr),
            }
        }
        Err(err) => DockerStatus {
            installed: true,
            daemon_running: false,
            permission_ok: false,
            error: Some(err.to_string()),
        },
    }
}

async fn detect_redroid_status(docker: &DockerStatus, container_name: &str) -> RedroidStatus {
    if !docker.installed || !docker.daemon_running || !docker.permission_ok {
        return RedroidStatus {
            container_name: container_name.to_owned(),
            exists: false,
            running: false,
            status_text: None,
        };
    }
    let filter = format!("name=^{container_name}$");
    let out = Command::new("docker")
        .args([
            "ps",
            "-a",
            "--filter",
            &filter,
            "--format",
            "{{.State}}|{{.Status}}",
        ])
        .output()
        .await;
    match out {
        Ok(o) if o.status.success() => {
            let line = String::from_utf8_lossy(&o.stdout)
                .lines()
                .next()
                .unwrap_or("")
                .trim()
                .to_owned();
            if line.is_empty() {
                RedroidStatus {
                    container_name: container_name.to_owned(),
                    exists: false,
                    running: false,
                    status_text: None,
                }
            } else {
                let (state, status) = line.split_once('|').unwrap_or((line.as_str(), ""));
                RedroidStatus {
                    container_name: container_name.to_owned(),
                    exists: true,
                    running: state.eq_ignore_ascii_case("running"),
                    status_text: Some(status.to_owned()),
                }
            }
        }
        _ => RedroidStatus {
            container_name: container_name.to_owned(),
            exists: false,
            running: false,
            status_text: None,
        },
    }
}

pub fn compute_next_step(r: &SetupStatusReport) -> NextStep {
    // Fast-path: if Iris HTTP is already healthy and `bot_id_resolved == true` (e.g. remote Iris server),
    // the environment is ready for bot development regardless of local Redroid/binder state!
    if r.iris.http_reachable && r.iris.bot_id_resolved == Some(true) {
        return NextStep {
            step: "ready".into(),
            checkpoint: "DONE".into(),
            summary: format!(
                "Iris at {} is healthy with bot_id resolved. Ready to scaffold and run your iris-rs bot!",
                r.iris.http_url
            ),
            commands: vec![
                format!("iris-rs --url {} doctor", r.iris.http_url),
                format!(
                    "iris-rs init my-kakao-bot --template modular --iris-url {}",
                    r.iris.http_url
                ),
            ],
            notes: vec![
                "Inside your bot project, run `cargo test` for offline verification and `iris-rs service create --user-service --enable` to deploy.".into(),
            ],
        };
    }

    // 1. Windows host (outside WSL2): guide into WSL2 custom kernel
    if r.host.distro == SetupOs::Windows {
        return NextStep {
            step: "setup_wsl2".into(),
            checkpoint: "REBOOT".into(),
            summary: "Windows requires WSL2 with a Binder-enabled Linux kernel to run Redroid (or connect to a remote Iris server with `--url`).".into(),
            commands: vec!["iris-rs setup guide --os wsl2".into()],
            notes: vec![
                "Follow the WSL2 custom kernel build steps (`CONFIG_ANDROID_BINDER_IPC=y`, `CONFIG_ANDROID_BINDERFS=y`), update `%USERPROFILE%\\.wslconfig`, run `wsl --shutdown`, and re-run `iris-rs setup status` inside WSL2.".into(),
            ],
        };
    }

    // 2. Kernel Binder
    if r.host.os == "linux" && !r.binder.ready {
        return match r.host.distro {
            SetupOs::Arch => NextStep {
                step: "install_binder_arch_zen".into(),
                checkpoint: "REBOOT".into(),
                summary: "Install `linux-zen` on Arch Linux (built-in Android Binder / binderfs) and reboot into it.".into(),
                commands: vec![
                    "sudo pacman -Syu --needed linux-zen linux-zen-headers docker android-tools scrcpy".into(),
                    "iris-rs setup guide --os arch".into(),
                ],
                notes: vec![
                    "Update your bootloader (GRUB / systemd-boot / Limine), reboot into `linux-zen`, verify `uname -r` includes `zen`, then re-run `iris-rs setup status`.".into(),
                ],
            },
            SetupOs::Wsl2 => NextStep {
                step: "build_wsl2_binder_kernel".into(),
                checkpoint: "REBOOT".into(),
                summary: "WSL2 kernel lacks Android Binder; build a custom WSL2 kernel with `CONFIG_ANDROID_BINDER_IPC=y` and restart WSL2.".into(),
                commands: vec!["iris-rs setup guide --os wsl2".into()],
                notes: vec![
                    "After placing `bzImage` in `%USERPROFILE%\\.wslconfig`, run `wsl --shutdown` in PowerShell, re-open WSL2, and re-run `iris-rs setup status`.".into(),
                ],
            },
            SetupOs::Ubuntu => NextStep {
                step: "enable_binder_ubuntu".into(),
                checkpoint: "AUTO".into(),
                summary: "Load and persist the `binder_linux` kernel module on Ubuntu.".into(),
                commands: vec![
                    "sudo apt-get update && sudo apt-get install -y \"linux-modules-extra-$(uname -r)\"".into(),
                    "iris-rs setup binder".into(),
                ],
                notes: vec![
                    "Preview changes first with `iris-rs setup binder --dry-run`.".into(),
                ],
            },
            _ => NextStep {
                step: "enable_binder_linux".into(),
                checkpoint: if r.binder.mode == "available_unloaded" {
                    "AUTO".into()
                } else {
                    "REBOOT".into()
                },
                summary: "Enable kernel Android Binder (`binderfs` or `binder_linux`) for Redroid.".into(),
                commands: vec![
                    "iris-rs setup binder --dry-run".into(),
                    format!("iris-rs setup guide --os {:?}", r.host.distro).to_ascii_lowercase(),
                ],
                notes: vec![
                    "If your stock kernel lacks Binder, install a Binder-enabled kernel (e.g. Zen/Liquorix) or `binder_linux-dkms` and reboot.".into(),
                ],
            },
        };
    }

    // 3. Docker
    if !r.docker.installed || !r.docker.daemon_running || !r.docker.permission_ok {
        let mut cmds = Vec::new();
        if !r.docker.installed {
            cmds.push(match r.host.distro {
                SetupOs::Arch => {
                    "sudo pacman -S --needed docker && sudo systemctl enable --now docker".into()
                }
                SetupOs::Fedora => {
                    "sudo dnf install -y docker && sudo systemctl enable --now docker".into()
                }
                _ => "iris-rs setup guide --os auto".into(),
            });
        } else if !r.docker.permission_ok {
            cmds.push("sudo usermod -aG docker \"$USER\" && newgrp docker".into());
        } else {
            cmds.push("sudo systemctl enable --now docker".into());
        }
        return NextStep {
            step: "setup_docker".into(),
            checkpoint: "AUTO".into(),
            summary: if !r.docker.installed {
                "Install and start Docker to run Redroid.".into()
            } else if !r.docker.permission_ok {
                "Docker is running, but the current user lacks permission to access the Docker socket.".into()
            } else {
                "Start the Docker daemon.".into()
            },
            commands: cmds,
            notes: r.docker.error.iter().cloned().collect(),
        };
    }

    // 4. Redroid container
    if !r.redroid.running && r.adb.selected_device.is_none() {
        let cmd = if r.redroid.exists {
            format!("docker start {}", r.redroid.container_name)
        } else {
            format!("iris-rs setup redroid --name {}", r.redroid.container_name)
        };
        return NextStep {
            step: "start_redroid".into(),
            checkpoint: "AUTO".into(),
            summary: if r.redroid.exists {
                format!("Start existing stopped Redroid container '{}'.", r.redroid.container_name)
            } else {
                "Create and launch the Redroid Android 14 container (`redroid/redroid:14.0.0-latest`).".into()
            },
            commands: vec![cmd],
            notes: vec![
                "Uses `ro.product.model=SM-T970 ro.product.brand=Samsung` and binds 127.0.0.1:5555/3000 safely by default.".into(),
            ],
        };
    }

    // 5. ADB installed & connected
    if !r.adb.installed {
        let install_cmd = match r.host.distro {
            SetupOs::Arch => "sudo pacman -S --needed android-tools scrcpy",
            SetupOs::Fedora => "sudo dnf install -y android-tools scrcpy",
            SetupOs::Ubuntu | SetupOs::Debian | SetupOs::Wsl2 => {
                "sudo apt-get update && sudo apt-get install -y adb scrcpy"
            }
            SetupOs::Macos => "brew install android-platform-tools scrcpy",
            _ => "iris-rs setup guide --os auto",
        };
        return NextStep {
            step: "install_adb".into(),
            checkpoint: "AUTO".into(),
            summary: "Install `adb` (and `scrcpy` for KakaoTalk GUI login).".into(),
            commands: vec![install_cmd.into()],
            notes: Vec::new(),
        };
    }

    let Some(serial) = r.adb.selected_device.as_deref() else {
        return NextStep {
            step: "connect_adb".into(),
            checkpoint: "AUTO".into(),
            summary: "Connect ADB to the running Redroid container (wait ~15s after first boot if connection is refused).".into(),
            commands: vec![format!("iris-rs iris connect {DEFAULT_ADB_TARGET}")],
            notes: if r.adb.online_devices.len() > 1 {
                vec![format!(
                    "Multiple ADB devices detected ({}); re-run with `--device <serial>`.",
                    r.adb.online_devices.join(", ")
                )]
            } else {
                Vec::new()
            },
        };
    };

    // 6. KakaoTalk installed + signed in + first message sent
    if let Some(ref kakao) = r.kakao
        && !kakao.ready
    {
        if !kakao.package_installed {
            return NextStep {
                step: "install_kakaotalk_via_aurora".into(),
                checkpoint: "HUMAN".into(),
                summary: "Install Aurora Store onto Redroid, then install the latest KakaoTalk in the GUI.".into(),
                commands: vec![
                    format!("iris-rs setup aurora -s {serial} --launch"),
                    format!("scrcpy -s {serial}"),
                ],
                notes: vec![
                    "In Aurora Store (Anonymous login), search for and install the latest KakaoTalk.".into(),
                    "Then sign in to KakaoTalk and send at least 1 message (e.g. in '나와의 채팅'), and re-run `iris-rs setup status`.".into(),
                ],
            };
        }
        return NextStep {
            step: "kakaotalk_login_and_first_message".into(),
            checkpoint: "HUMAN".into(),
            summary: "Sign in to KakaoTalk inside Redroid and send at least 1 message so `KakaoTalk.db` and `bot_id` initialize.".into(),
            commands: vec![
                format!("scrcpy -s {serial}"),
                format!("iris-rs iris check-kakao -s {serial}"),
            ],
            notes: kakao.instruction.iter().cloned().collect(),
        };
    }

    // 7. Iris APK install -> start -> verify
    if r.iris.apk_installed != Some(true) {
        return NextStep {
            step: "install_iris".into(),
            checkpoint: "AUTO".into(),
            summary: "Download latest `Iris.apk` (with MD5 check) and push to `/data/local/tmp/Iris.apk`.".into(),
            commands: vec![format!("iris-rs iris install -s {serial}")],
            notes: Vec::new(),
        };
    }

    if r.iris.pid.is_none() {
        return NextStep {
            step: "start_iris".into(),
            checkpoint: "AUTO".into(),
            summary: "Start the Iris Android server inside Redroid.".into(),
            commands: vec![format!("iris-rs iris start -s {serial}")],
            notes: Vec::new(),
        };
    }

    if !r.iris.http_reachable || r.iris.bot_id_resolved != Some(true) {
        return NextStep {
            step: "verify_iris".into(),
            checkpoint: if r.iris.bot_id_resolved == Some(false) {
                "HUMAN".into()
            } else {
                "AUTO".into()
            },
            summary: if r.iris.bot_id_resolved == Some(false) {
                "Iris is running, but `bot_id_resolved` is false — send at least 1 message in KakaoTalk and restart Iris.".into()
            } else {
                format!(
                    "Verify Iris HTTP/WebSocket reachability at {}.",
                    r.iris.http_url
                )
            },
            commands: vec![
                format!("iris-rs --url {} doctor", r.iris.http_url),
                format!("iris-rs iris restart -s {serial}"),
            ],
            notes: Vec::new(),
        };
    }

    NextStep {
        step: "ready".into(),
        checkpoint: "DONE".into(),
        summary: "All prerequisites and Iris are ready.".into(),
        commands: vec![format!(
            "iris-rs init my-kakao-bot --template modular --iris-url {}",
            r.iris.http_url
        )],
        notes: Vec::new(),
    }
}

pub fn render_binder_service_unit(use_binderfs_mount: bool) -> String {
    if use_binderfs_mount {
        r#"[Unit]
Description=Mount Android binderfs for Redroid
After=local-fs.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/sh -c 'mkdir -p /dev/binderfs && (mountpoint -q /dev/binderfs || mount -t binder binder /dev/binderfs)'

[Install]
WantedBy=multi-user.target
"#
        .to_owned()
    } else {
        r#"[Unit]
Description=Auto load Android binder_linux module for Redroid
After=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/sbin/modprobe binder_linux devices="binder,hwbinder,vndbinder"

[Install]
WantedBy=multi-user.target
"#
        .to_owned()
    }
}

async fn handle_setup_binder(dry_run: bool, fmt: OutputFormat, quiet: bool) -> Result<()> {
    let host = detect_host_profile();
    if host.os != "linux" || host.is_wsl2 {
        let msg = if host.is_wsl2 || host.distro == SetupOs::Windows {
            "On Windows/WSL2, Android Binder must be compiled into your custom WSL2 kernel (`iris-rs setup guide --os wsl2`)."
        } else {
            "`iris-rs setup binder` is for Linux hosts; see `iris-rs setup guide`."
        };
        return Err(Error::InvalidInput(msg.into()));
    }

    let binder = detect_binder_status(&host);
    let use_binderfs = binder.filesystem_registered || binder.dev_binderfs;
    let unit = render_binder_service_unit(use_binderfs);
    let dest = "/etc/systemd/system/binder.service";

    if dry_run {
        match fmt {
            OutputFormat::Text => {
                println!("# Target unit: {dest}");
                println!(
                    "# Mode: {}",
                    if use_binderfs {
                        "binderfs"
                    } else {
                        "binder_linux"
                    }
                );
                println!("{unit}");
            }
            _ => print_json(
                &json!({
                    "dry_run": true,
                    "dest": dest,
                    "mode": if use_binderfs { "binderfs" } else { "binder_linux" },
                    "already_ready": binder.ready,
                    "unit": unit,
                }),
                fmt,
            ),
        }
        return Ok(());
    }

    let is_root = fs::read_to_string("/proc/self/status")
        .ok()
        .is_some_and(|s| {
            s.lines().any(|l| {
                l.strip_prefix("Uid:")
                    .and_then(|rest| rest.split_whitespace().nth(1))
                    == Some("0")
            })
        });

    if use_binderfs {
        let script = "mkdir -p /dev/binderfs && (mountpoint -q /dev/binderfs || mount -t binder binder /dev/binderfs)";
        run_privileged(is_root, "sh", &["-c", script]).await?;
    } else {
        run_privileged(
            is_root,
            "modprobe",
            &["binder_linux", "devices=binder,hwbinder,vndbinder"],
        )
        .await
        .map_err(|e| {
            Error::msg(format!(
                "modprobe binder_linux failed ({e}). Run `iris-rs setup guide --os auto` to install binder kernel support for your distro."
            ))
        })?;
    }

    // Persist via systemd unit if systemctl exists
    let systemd_installed = command_succeeds("systemctl", &["--version"]).await;
    if systemd_installed {
        let mut child = if is_root {
            Command::new("tee")
                .arg(dest)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()?
        } else {
            Command::new("sudo")
                .args(["tee", dest])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()?
        };
        if let Some(mut stdin) = child.stdin.take() {
            use tokio::io::AsyncWriteExt;
            stdin.write_all(unit.as_bytes()).await?;
        }
        let status = child.wait().await?;
        if !status.success() {
            return Err(Error::msg(format!("failed to write {dest}")));
        }
        run_privileged(is_root, "systemctl", &["daemon-reload"]).await?;
        run_privileged(is_root, "systemctl", &["enable", "--now", "binder.service"]).await?;
    }

    match fmt {
        OutputFormat::Text => {
            if !quiet {
                println!(
                    "Android Binder enabled (mode={}{}).",
                    if use_binderfs {
                        "binderfs"
                    } else {
                        "binder_linux"
                    },
                    if systemd_installed {
                        ", persisted via binder.service"
                    } else {
                        ""
                    }
                );
            }
        }
        _ => print_json(
            &json!({
                "ok": true,
                "mode": if use_binderfs { "binderfs" } else { "binder_linux" },
                "systemd_persisted": systemd_installed,
                "dest": dest,
            }),
            fmt,
        ),
    }
    Ok(())
}

async fn run_privileged(is_root: bool, prog: &str, args: &[&str]) -> Result<()> {
    let out = if is_root {
        Command::new(prog).args(args).output().await?
    } else {
        Command::new("sudo").arg(prog).args(args).output().await?
    };
    if !out.status.success() {
        return Err(Error::msg(format!(
            "`{} {}` failed: {}",
            prog,
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(())
}

fn default_redroid_data_dir() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(|h| PathBuf::from(h).join("redroid-data"))
        .unwrap_or_else(|| PathBuf::from("redroid-data"))
}

pub fn build_redroid_docker_args(args: &RedroidArgs, data_dir: &Path) -> Vec<String> {
    let adb_mapping = format!("{}:{}:5555", args.bind, args.adb_port);
    let iris_mapping = format!("{}:{}:3000", args.bind, args.iris_port);
    let vol_mapping = format!("{}:/data", data_dir.display());
    let mut cmd = vec![
        "run".into(),
        "-itd".into(),
        "--privileged".into(),
        "--name".into(),
        args.name.clone(),
        "-v".into(),
        vol_mapping,
        "-p".into(),
        adb_mapping,
        "-p".into(),
        iris_mapping,
        "--restart=always".into(),
        args.image.clone(),
        format!("ro.product.model={}", args.model),
        format!("ro.product.brand={}", args.brand),
    ];
    for prop in &args.extra_props {
        cmd.push(prop.clone());
    }
    cmd
}

async fn handle_setup_redroid(args: RedroidArgs, fmt: OutputFormat, quiet: bool) -> Result<()> {
    let data_dir = args
        .data_dir
        .clone()
        .unwrap_or_else(default_redroid_data_dir);
    let docker_args = build_redroid_docker_args(&args, &data_dir);
    let rendered_cmd = format!(
        "docker {}",
        docker_args
            .iter()
            .map(|a| {
                if a.contains(' ') {
                    format!("\"{a}\"")
                } else {
                    a.clone()
                }
            })
            .collect::<Vec<_>>()
            .join(" ")
    );

    if args.dry_run {
        match fmt {
            OutputFormat::Text => println!("{rendered_cmd}"),
            _ => print_json(
                &json!({
                    "dry_run": true,
                    "container_name": args.name,
                    "image": args.image,
                    "data_dir": data_dir,
                    "command": rendered_cmd,
                    "args": docker_args,
                }),
                fmt,
            ),
        }
        return Ok(());
    }

    let host = detect_host_profile();
    if host.os == "linux" {
        let binder = detect_binder_status(&host);
        if !binder.ready {
            return Err(Error::InvalidInput(
                "Android Binder is not ready on this host. Run `iris-rs setup status` and enable Binder first.".into(),
            ));
        }
    }
    let docker = detect_docker_status().await;
    if !docker.installed || !docker.daemon_running || !docker.permission_ok {
        return Err(Error::InvalidInput(format!(
            "Docker is not ready ({}). Fix Docker first and re-run.",
            docker.error.as_deref().unwrap_or("unavailable")
        )));
    }

    let existing = detect_redroid_status(&docker, &args.name).await;
    if existing.exists {
        if existing.running {
            match fmt {
                OutputFormat::Text => {
                    if !quiet {
                        println!("Redroid container '{}' is already running.", args.name);
                    }
                }
                _ => print_json(
                    &json!({
                        "ok": true,
                        "container_name": args.name,
                        "already_running": true,
                    }),
                    fmt,
                ),
            }
            return Ok(());
        }
        let start_out = Command::new("docker")
            .args(["start", &args.name])
            .output()
            .await?;
        if !start_out.status.success() {
            return Err(Error::msg(format!(
                "`docker start {}` failed: {}",
                args.name,
                String::from_utf8_lossy(&start_out.stderr).trim()
            )));
        }
        match fmt {
            OutputFormat::Text => {
                if !quiet {
                    println!("Started existing Redroid container '{}'.", args.name);
                    println!(
                        "Next step: iris-rs iris connect {}:{}",
                        args.bind, args.adb_port
                    );
                }
            }
            _ => print_json(
                &json!({
                    "ok": true,
                    "container_name": args.name,
                    "restarted_existing": true,
                    "adb_target": format!("{}:{}", args.bind, args.adb_port),
                }),
                fmt,
            ),
        }
        return Ok(());
    }

    fs::create_dir_all(&data_dir)?;
    if matches!(fmt, OutputFormat::Text) && !quiet {
        println!(
            "Creating Redroid container '{}' from {} (first image pull may take a few minutes)...",
            args.name, args.image
        );
    }
    let out = Command::new("docker").args(&docker_args).output().await?;
    if !out.status.success() {
        return Err(Error::msg(format!(
            "`docker run` for Redroid failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    let container_id = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    let adb_target = format!(
        "{}:{}",
        if args.bind == "0.0.0.0" {
            "127.0.0.1"
        } else {
            args.bind.as_str()
        },
        args.adb_port
    );

    match fmt {
        OutputFormat::Text => {
            if !quiet {
                println!(
                    "Started Redroid container '{}' (id={}).",
                    args.name,
                    &container_id[..container_id.len().min(12)]
                );
                println!("Wait ~15 seconds for Android boot, then run:");
                println!("  iris-rs iris connect {adb_target}");
                println!("  iris-rs setup aurora -s {adb_target} --launch");
            }
        }
        _ => print_json(
            &json!({
                "ok": true,
                "container_name": args.name,
                "container_id": container_id,
                "image": args.image,
                "data_dir": data_dir,
                "adb_target": adb_target,
                "iris_url": format!("127.0.0.1:{}", args.iris_port),
            }),
            fmt,
        ),
    }
    Ok(())
}

pub fn parse_fdroid_aurora_apk_url(meta: &Value) -> Result<(String, Option<String>)> {
    let packages = meta.get("packages").and_then(Value::as_array);
    if let Some(first) = packages.and_then(|p| p.first())
        && let Some(code) = first.get("versionCode").and_then(Value::as_i64)
    {
        let ver_name = first
            .get("versionName")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        return Ok((
            format!("https://f-droid.org/repo/{AURORA_PACKAGE_NAME}_{code}.apk"),
            ver_name,
        ));
    }
    if let Some(code) = meta.get("suggestedVersionCode").and_then(Value::as_i64) {
        return Ok((
            format!("https://f-droid.org/repo/{AURORA_PACKAGE_NAME}_{code}.apk"),
            None,
        ));
    }
    Err(Error::msg(
        "could not resolve Aurora Store versionCode from F-Droid API response",
    ))
}

async fn handle_setup_aurora(
    device: Option<&str>,
    apk_file: Option<PathBuf>,
    apk_url: Option<String>,
    launch: bool,
    dry_run: bool,
    fmt: OutputFormat,
    quiet: bool,
) -> Result<()> {
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(120))
        .build()?;

    let (resolved_url, version_name) = if apk_file.is_some() {
        (None, None)
    } else if let Some(u) = apk_url {
        (Some(u), None)
    } else {
        let meta: Value = http.get(AURORA_FDROID_API_URL).send().await?.json().await?;
        let (u, v) = parse_fdroid_aurora_apk_url(&meta)?;
        (Some(u), v)
    };

    if dry_run {
        let serial_hint = device.unwrap_or(DEFAULT_ADB_TARGET);
        match fmt {
            OutputFormat::Text => {
                println!(
                    "Aurora Store source: {}",
                    apk_file
                        .as_ref()
                        .map(|p| p.display().to_string())
                        .or_else(|| resolved_url.clone())
                        .unwrap_or_default()
                );
                println!("Planned ADB install: adb -s {serial_hint} install -r <AuroraStore.apk>");
                if launch {
                    println!(
                        "Planned launch:      adb -s {serial_hint} shell monkey -p {AURORA_PACKAGE_NAME} -c android.intent.category.LAUNCHER 1"
                    );
                }
            }
            _ => print_json(
                &json!({
                    "dry_run": true,
                    "device": serial_hint,
                    "apk_url": resolved_url,
                    "apk_file": apk_file,
                    "version": version_name,
                    "launch": launch,
                }),
                fmt,
            ),
        }
        return Ok(());
    }

    ensure_adb_installed().await?;
    let serial = resolve_connected_serial(device).await?;
    let _tmp_guard: Option<TempFileGuard>;

    let local_apk = if let Some(path) = apk_file {
        if !path.is_file() {
            return Err(Error::InvalidInput(format!(
                "Aurora Store APK not found: {}",
                path.display()
            )));
        }
        _tmp_guard = None;
        path
    } else {
        let url = resolved_url.as_deref().expect("resolved_url present");
        if matches!(fmt, OutputFormat::Text) && !quiet {
            println!("Downloading Aurora Store APK from {url} ...");
        }
        let resp = http.get(url).send().await?;
        if !resp.status().is_success() {
            return Err(Error::msg(format!(
                "failed to download Aurora Store APK from '{url}': HTTP {}",
                resp.status()
            )));
        }
        let bytes = resp.bytes().await?;
        let guard = TempFileGuard::new("aurora", "apk");
        tokio::fs::write(&guard.path, &bytes).await?;
        let p = guard.path.clone();
        _tmp_guard = Some(guard);
        p
    };

    let install_out =
        run_adb_device(&serial, &["install", "-r", &local_apk.to_string_lossy()]).await?;
    if !install_out.success || !install_out.stdout.contains("Success") {
        return Err(Error::msg(format!(
            "failed to install Aurora Store on {serial}: {}{}",
            install_out.stdout, install_out.stderr
        )));
    }

    let mut launched = false;
    if launch {
        let launch_out = run_adb_device(
            &serial,
            &[
                "shell",
                &format!("monkey -p {AURORA_PACKAGE_NAME} -c android.intent.category.LAUNCHER 1"),
            ],
        )
        .await?;
        launched = launch_out.success;
    }

    match fmt {
        OutputFormat::Text => {
            if !quiet {
                println!(
                    "Installed Aurora Store{} on {serial} (launched={launched}).",
                    version_name
                        .as_deref()
                        .map(|v| format!(" v{v}"))
                        .unwrap_or_default()
                );
                println!("[HUMAN] Next steps:");
                println!("  1. Open GUI: scrcpy -s {serial}");
                println!("  2. In Aurora Store (Anonymous login), install the latest KakaoTalk.");
                println!(
                    "  3. Open KakaoTalk, sign in, and send at least 1 message (e.g. '나와의 채팅')."
                );
                println!("  4. Verify: iris-rs iris check-kakao -s {serial}");
            }
        }
        _ => print_json(
            &json!({
                "ok": true,
                "device": serial,
                "version": version_name,
                "launched": launched,
                "checkpoint": "HUMAN",
                "next_commands": [
                    format!("scrcpy -s {serial}"),
                    format!("iris-rs iris check-kakao -s {serial}"),
                ],
                "instruction": "Install latest KakaoTalk via Aurora Store, sign in, and send at least 1 message so KakaoTalk.db and bot_id initialize.",
            }),
            fmt,
        ),
    }
    Ok(())
}

pub fn render_guide_for_os(os: SetupOs) -> String {
    if matches!(os, SetupOs::All | SetupOs::Auto) {
        return SETUP_GUIDE_MD.to_owned();
    }

    let header = match os {
        SetupOs::Ubuntu => {
            "## Quick Focus: Ubuntu (22.04 / 24.04+)\n\
            1. `sudo apt-get update && sudo apt-get install -y \"linux-modules-extra-$(uname -r)\" adb scrcpy ca-certificates curl`\n\
            2. Install Docker CE if missing, then run `iris-rs setup binder`.\n\
            3. `iris-rs setup redroid` -> `iris-rs iris connect 127.0.0.1:5555` -> `iris-rs setup aurora --launch`.\n\
            4. [HUMAN] `scrcpy -s 127.0.0.1:5555` -> install KakaoTalk via Aurora Store -> sign in -> send 1 message.\n\
            5. `iris-rs iris check-kakao` -> `iris-rs iris install` -> `iris-rs iris start` -> `iris-rs doctor`.\n\n"
        }
        SetupOs::Arch => {
            "## Quick Focus: Arch Linux / EndeavourOS / CachyOS\n\
            1. `sudo pacman -Syu --needed linux-zen linux-zen-headers docker android-tools scrcpy`\n\
            2. `sudo systemctl enable --now docker && sudo usermod -aG docker \"$USER\"`\n\
            3. Update your bootloader (GRUB / systemd-boot / Limine) and **[REBOOT]** into `linux-zen` (built-in Binder/binderfs).\n\
            4. Verify `uname -r` includes `zen`, run `iris-rs setup status` (if `/dev/binderfs` isn't mounted, run `iris-rs setup binder`).\n\
            5. `iris-rs setup redroid` -> `iris-rs iris connect 127.0.0.1:5555` -> `iris-rs setup aurora --launch`.\n\
            6. [HUMAN] `scrcpy -s 127.0.0.1:5555` -> install KakaoTalk via Aurora Store -> sign in -> send 1 message.\n\
            7. `iris-rs iris check-kakao` -> `iris-rs iris install` -> `iris-rs iris start` -> `iris-rs doctor`.\n\n"
        }
        SetupOs::Wsl2 | SetupOs::Windows => {
            "## Quick Focus: Windows (WSL2)\n\
            1. Build `microsoft/WSL2-Linux-Kernel` with `CONFIG_ANDROID=y`, `CONFIG_ANDROID_BINDER_IPC=y`, `CONFIG_ANDROID_BINDERFS=y`, `CONFIG_ANDROID_BINDER_DEVICES=\"binder,hwbinder,vndbinder\"`.\n\
            2. Point `%USERPROFILE%\\.wslconfig` `[wsl2] kernel=...` to your built `bzImage` and **[REBOOT]** via `wsl --shutdown`.\n\
            3. Inside WSL2, ensure Docker + `adb` + `scrcpy` are ready and verify `iris-rs setup status`.\n\
            4. `iris-rs setup redroid` -> `iris-rs iris connect 127.0.0.1:5555` -> `iris-rs setup aurora --launch`.\n\
            5. [HUMAN] `scrcpy -s 127.0.0.1:5555` -> install KakaoTalk via Aurora Store -> sign in -> send 1 message.\n\
            6. `iris-rs iris check-kakao` -> `iris-rs iris install` -> `iris-rs iris start` -> `iris-rs doctor`.\n\n"
        }
        SetupOs::Debian | SetupOs::Fedora | SetupOs::Linux => {
            "## Quick Focus: Debian / Fedora / Other Linux\n\
            1. Check kernel Binder support (`grep -i binder /proc/filesystems` or `/boot/config-$(uname -r)`).\n\
            2. If present, run `iris-rs setup binder`; otherwise install a Binder-enabled kernel (Zen/Liquorix) or `binder_linux-dkms` and **[REBOOT]**.\n\
            3. Install Docker, `adb` (`android-tools`), and `scrcpy`.\n\
            4. `iris-rs setup redroid` -> `iris-rs iris connect 127.0.0.1:5555` -> `iris-rs setup aurora --launch`.\n\
            5. [HUMAN] `scrcpy -s 127.0.0.1:5555` -> install KakaoTalk via Aurora Store -> sign in -> send 1 message.\n\
            6. `iris-rs iris check-kakao` -> `iris-rs iris install` -> `iris-rs iris start` -> `iris-rs doctor`.\n\n"
        }
        SetupOs::Macos => {
            "## Quick Focus: macOS\n\
            macOS cannot run Linux kernel Binder natively for Redroid; run Redroid + Iris on a Linux/WSL2 host or rooted Android device, then connect from macOS via `iris-rs --url <HOST_IP>:3000 doctor` or `iris-rs iris connect <HOST_IP>:5555`.\n\n"
        }
        SetupOs::Auto | SetupOs::All => unreachable!(),
    };

    format!("{header}---\n\n{SETUP_GUIDE_MD}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_host_detects_ubuntu_arch_fedora_debian_and_wsl2() {
        let ubuntu = classify_host(
            "linux",
            "x86_64",
            Some("ID=ubuntu\nVERSION_ID=\"24.04\"\nPRETTY_NAME=\"Ubuntu 24.04 LTS\"\n"),
            Some("Linux version 6.8.0-generic"),
        );
        assert_eq!(ubuntu.distro, SetupOs::Ubuntu);
        assert!(!ubuntu.is_wsl2);

        let arch = classify_host(
            "linux",
            "x86_64",
            Some("ID=cachyos\nID_LIKE=arch\nPRETTY_NAME=\"CachyOS Linux\"\n"),
            Some("Linux version 6.12.0-zen1"),
        );
        assert_eq!(arch.distro, SetupOs::Arch);

        let wsl = classify_host(
            "linux",
            "x86_64",
            Some("ID=ubuntu\nVERSION_ID=\"24.04\"\n"),
            Some("Linux version 5.15.153.1-microsoft-standard-WSL2"),
        );
        assert_eq!(wsl.distro, SetupOs::Wsl2);
        assert!(wsl.is_wsl2);

        let fedora = classify_host(
            "linux",
            "x86_64",
            Some("ID=fedora\nVERSION_ID=41\n"),
            Some("Linux version 6.11.0-fc41"),
        );
        assert_eq!(fedora.distro, SetupOs::Fedora);
    }

    #[test]
    fn detect_binder_identifies_binderfs_device_and_unloaded() {
        let bfs = detect_binder_from_inputs(false, false, "nodev\tbinder\n", None);
        assert!(bfs.ready);
        assert_eq!(bfs.mode, "binderfs");

        let dev = detect_binder_from_inputs(false, true, "nodev\ttmpfs\n", None);
        assert!(dev.ready);
        assert_eq!(dev.mode, "binder_device");

        let unloaded = detect_binder_from_inputs(
            false,
            false,
            "nodev\ttmpfs\n",
            Some("CONFIG_ANDROID_BINDER_IPC=m\n"),
        );
        assert!(!unloaded.ready);
        assert_eq!(unloaded.mode, "available_unloaded");

        let missing = detect_binder_from_inputs(false, false, "nodev\ttmpfs\n", Some("# none\n"));
        assert!(!missing.ready);
        assert_eq!(missing.mode, "missing");
    }

    #[test]
    fn build_redroid_args_uses_safe_loopback_and_tablet_props() {
        let args = RedroidArgs {
            name: "redroid".into(),
            image: DEFAULT_REDROID_IMAGE.into(),
            data_dir: None,
            bind: "127.0.0.1".into(),
            adb_port: 5555,
            iris_port: 3000,
            model: DEFAULT_REDROID_MODEL.into(),
            brand: DEFAULT_REDROID_BRAND.into(),
            extra_props: vec!["androidboot.redroid_fps=30".into()],
            dry_run: true,
        };
        let built = build_redroid_docker_args(&args, Path::new("/home/u/redroid-data"));
        assert!(built.contains(&"127.0.0.1:5555:5555".to_owned()));
        assert!(built.contains(&"127.0.0.1:3000:3000".to_owned()));
        assert!(built.contains(&"redroid/redroid:14.0.0-latest".to_owned()));
        assert!(built.contains(&"ro.product.model=SM-T970".to_owned()));
        assert!(built.contains(&"ro.product.brand=Samsung".to_owned()));
        assert!(built.contains(&"androidboot.redroid_fps=30".to_owned()));
    }

    #[test]
    fn parse_fdroid_aurora_apk_url_prefers_latest_package() {
        let sample = json!({
            "packageName": "com.aurora.store",
            "suggestedVersionCode": 76,
            "packages": [
                { "versionName": "4.8.6", "versionCode": 78 },
                { "versionName": "4.8.5", "versionCode": 77 }
            ]
        });
        let (url, ver) = parse_fdroid_aurora_apk_url(&sample).unwrap();
        assert_eq!(url, "https://f-droid.org/repo/com.aurora.store_78.apk");
        assert_eq!(ver.as_deref(), Some("4.8.6"));
    }

    #[test]
    fn state_machine_progresses_cleanly_through_all_checkpoints() {
        let mut r = SetupStatusReport {
            host: classify_host(
                "linux",
                "x86_64",
                Some("ID=arch\nPRETTY_NAME=\"Arch Linux\"\n"),
                Some("Linux version 6.12.0-arch1"),
            ),
            binder: detect_binder_from_inputs(false, false, "", None),
            docker: DockerStatus {
                installed: false,
                daemon_running: false,
                permission_ok: false,
                error: None,
            },
            redroid: RedroidStatus {
                container_name: "redroid".into(),
                exists: false,
                running: false,
                status_text: None,
            },
            adb: AdbStatus {
                installed: false,
                scrcpy_installed: false,
                selected_device: None,
                online_devices: vec![],
                root_ok: None,
            },
            kakao: None,
            iris: IrisSetupStatus {
                apk_installed: None,
                pid: None,
                http_url: "127.0.0.1:3000".into(),
                http_reachable: false,
                bot_id_resolved: None,
                db_observing: None,
            },
            next_step: NextStep {
                step: String::new(),
                checkpoint: String::new(),
                summary: String::new(),
                commands: vec![],
                notes: vec![],
            },
        };

        // 1. Arch missing binder -> REBOOT (linux-zen)
        let s1 = compute_next_step(&r);
        assert_eq!(s1.step, "install_binder_arch_zen");
        assert_eq!(s1.checkpoint, "REBOOT");

        // 2. Binder ready, docker missing -> AUTO
        r.binder.ready = true;
        assert_eq!(compute_next_step(&r).step, "setup_docker");

        // 3. Docker ready, redroid missing -> AUTO
        r.docker = DockerStatus {
            installed: true,
            daemon_running: true,
            permission_ok: true,
            error: None,
        };
        assert_eq!(compute_next_step(&r).step, "start_redroid");

        // 4. Redroid running, adb missing -> AUTO
        r.redroid.running = true;
        assert_eq!(compute_next_step(&r).step, "install_adb");

        // 5. ADB installed, not connected -> AUTO
        r.adb.installed = true;
        assert_eq!(compute_next_step(&r).step, "connect_adb");

        // 6. ADB connected, KakaoTalk not installed -> HUMAN (Aurora Store)
        r.adb.selected_device = Some("127.0.0.1:5555".into());
        r.kakao = Some(super::super::iris_ctl::parse_kakao_check(
            "127.0.0.1:5555",
            "",
            "DB_EXISTS=0",
            None,
        ));
        let s6 = compute_next_step(&r);
        assert_eq!(s6.step, "install_kakaotalk_via_aurora");
        assert_eq!(s6.checkpoint, "HUMAN");

        // 7. KakaoTalk installed, no outgoing message yet -> HUMAN
        r.kakao = Some(super::super::iris_ctl::parse_kakao_check(
            "127.0.0.1:5555",
            "package:/data/app/com.kakao.talk/base.apk",
            "DB_EXISTS=1\nSQLITE3=1\nTOTAL_LOGS=0\nOUTGOING_LOGS=0\n",
            None,
        ));
        let s7 = compute_next_step(&r);
        assert_eq!(s7.step, "kakaotalk_login_and_first_message");
        assert_eq!(s7.checkpoint, "HUMAN");

        // 8. KakaoTalk ready -> install_iris -> start_iris -> ready (DONE)
        r.kakao = Some(super::super::iris_ctl::parse_kakao_check(
            "127.0.0.1:5555",
            "package:/data/app/com.kakao.talk/base.apk",
            "DB_EXISTS=1\nSQLITE3=1\nTOTAL_LOGS=2\nOUTGOING_LOGS=1\n",
            None,
        ));
        assert_eq!(compute_next_step(&r).step, "install_iris");

        r.iris.apk_installed = Some(true);
        assert_eq!(compute_next_step(&r).step, "start_iris");

        r.iris.pid = Some(1234);
        r.iris.http_reachable = true;
        r.iris.bot_id_resolved = Some(true);
        let done = compute_next_step(&r);
        assert_eq!(done.step, "ready");
        assert_eq!(done.checkpoint, "DONE");
    }
}
