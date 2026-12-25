//! Systemd service unit generation and lifecycle management (`iris-rs service ...`).
//!
//! Supports both interactive prompts and fully non-interactive flags (`--dry-run`, `--endpoint`,
//! `--name`, `--binary`, `--env-file`, `--user`) so AI agents and scripts never hang on stdin.

use std::fs;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::json;

use super::{OutputFormat, print_json, read_dotenv_key};
use crate::error::{Error, Result};

pub const DEFAULT_SERVICE_NAME: &str = "iris-rs.service";

pub struct ServiceCreateOptions {
    pub endpoint: Option<String>,
    pub default_endpoint: Option<String>,
    pub name: Option<String>,
    pub user: Option<String>,
    pub binary: Option<PathBuf>,
    pub env_file: Option<PathBuf>,
    pub working_dir: Option<PathBuf>,
    pub enable: bool,
    pub dry_run: bool,
    pub user_service: bool,
    pub no_endpoint_arg: bool,
    pub quiet: bool,
    pub format: OutputFormat,
}

fn ensure_no_control_chars(field: &str, value: &str) -> Result<()> {
    if value.chars().any(char::is_control) {
        return Err(Error::InvalidInput(format!(
            "systemd field '{field}' must not contain control characters"
        )));
    }
    Ok(())
}

/// Escape literal `%` characters as `%%` so systemd does not treat them as unit specifiers.
fn escape_systemd_specifiers(value: &str) -> String {
    value.replace('%', "%%")
}

/// Quote a systemd `ExecStart=` argument only when needed (and escape `%` as `%%`).
fn quote_systemd_exec_arg(value: &str) -> String {
    let spec_escaped = escape_systemd_specifiers(value);
    if spec_escaped
        .chars()
        .any(|c| c.is_whitespace() || c == '"' || c == '\'' || c == '\\')
    {
        let escaped = spec_escaped.replace('\\', "\\\\").replace('"', "\\\"");
        format!("\"{escaped}\"")
    } else {
        spec_escaped
    }
}

/// Format a systemd `Environment=` directive cleanly, quoting the entire `KEY=VALUE` pair
/// when `VALUE` contains whitespace, quotes, or backslashes, and escaping `%` as `%%`.
fn format_systemd_env(key: &str, value: &str) -> String {
    let spec_escaped = escape_systemd_specifiers(value);
    let pair = format!("{key}={spec_escaped}");
    if spec_escaped
        .chars()
        .any(|c| c.is_whitespace() || c == '"' || c == '\'' || c == '\\')
    {
        let escaped = pair.replace('\\', "\\\\").replace('"', "\\\"");
        format!("Environment=\"{escaped}\"")
    } else {
        format!("Environment={pair}")
    }
}

/// Validate that a systemd unit name has no path traversal or illegal characters.
pub fn validate_service_name(name: &str) -> Result<String> {
    let normalized = normalize_service_name(name.trim());
    let base = normalized.strip_suffix(".service").unwrap_or(&normalized);
    if base.is_empty()
        || base.contains('/')
        || base.contains('\\')
        || base.contains("..")
        || !base
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'@'))
    {
        return Err(Error::InvalidInput(format!(
            "invalid systemd service name '{name}' (allowed: ASCII letters, digits, '-', '_', '.', '@')"
        )));
    }
    Ok(normalized)
}

pub fn render_unit_file(
    user: &str,
    working_dir: &Path,
    env_file: &Path,
    binary: &Path,
    endpoint: &str,
) -> Result<String> {
    render_unit_file_with_options(user, working_dir, env_file, binary, endpoint, false, false)
}

pub fn render_unit_file_with_options(
    user: &str,
    working_dir: &Path,
    env_file: &Path,
    binary: &Path,
    endpoint: &str,
    user_service: bool,
    no_endpoint_arg: bool,
) -> Result<String> {
    let cwd_s = working_dir.to_string_lossy();
    let env_s = env_file.to_string_lossy();
    let bin_s = binary.to_string_lossy();

    ensure_no_control_chars("User", user)?;
    ensure_no_control_chars("WorkingDirectory", &cwd_s)?;
    ensure_no_control_chars("EnvironmentFile", &env_s)?;
    ensure_no_control_chars("ExecStart binary", &bin_s)?;
    ensure_no_control_chars("IRIS_URL", endpoint)?;

    if !user_service && (user.is_empty() || user.chars().any(char::is_whitespace)) {
        return Err(Error::InvalidInput(format!(
            "systemd field 'User' must be non-empty and contain no whitespace (got '{user}')"
        )));
    }
    if bin_s.is_empty() {
        return Err(Error::InvalidInput(
            "systemd field 'ExecStart binary' must not be empty".into(),
        ));
    }

    // Systemd parses `WorkingDirectory=` and `EnvironmentFile=-...` literally without shell quotes
    // (wrapping `"-/path"` in quotes is rejected by systemd as non-absolute), while `%` still
    // expands unit specifiers and must be escaped as `%%`.
    let user_line = if user_service {
        String::new()
    } else {
        let user_esc = escape_systemd_specifiers(user);
        format!("User={user_esc}\n")
    };
    let cwd_esc = escape_systemd_specifiers(&cwd_s);
    let env_esc = escape_systemd_specifiers(&env_s);
    let env_line = format_systemd_env("IRIS_URL", endpoint);
    let bin_q = quote_systemd_exec_arg(&bin_s);
    let exec_start = if no_endpoint_arg {
        bin_q
    } else {
        let ep_q = quote_systemd_exec_arg(endpoint);
        format!("{bin_q} {ep_q}")
    };
    let wanted_by = if user_service {
        "default.target"
    } else {
        "multi-user.target"
    };

    Ok(format!(
        r#"# Generated by iris-rs
[Unit]
Description=Iris Rust Bot Service
After=network.target

[Service]
Type=simple
{user_line}WorkingDirectory={cwd_esc}
EnvironmentFile=-{env_esc}
{env_line}
ExecStart={exec_start}
Restart=always
RestartSec=3s
NoNewPrivileges=true

[Install]
WantedBy={wanted_by}
"#
    ))
}

fn is_root_uid() -> bool {
    if let Ok(status) = fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("Uid:")
                && let Some(euid) = rest.split_whitespace().nth(1)
            {
                return euid == "0";
            }
        }
    }
    false
}

pub fn handle_create(opts: ServiceCreateOptions) -> Result<()> {
    let cwd = match opts.working_dir {
        Some(p) => p,
        None => std::env::current_dir()?,
    };
    let cwd = fs::canonicalize(&cwd).unwrap_or(cwd);
    let interactive = matches!(opts.format, OutputFormat::Text) && io::stdin().is_terminal();

    let endpoint = match opts.endpoint.filter(|s| !s.trim().is_empty()) {
        Some(ep) => ep,
        None => {
            let fallback = opts
                .default_endpoint
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "127.0.0.1:3000".into());
            if interactive {
                prompt("Iris endpoint (e.g. 127.0.0.1:3000)", Some(&fallback))?
            } else {
                fallback
            }
        }
    };
    let raw_name = match opts.name.filter(|s| !s.trim().is_empty()) {
        Some(n) => n,
        None => {
            let default_name =
                resolve_service_name_from_env().unwrap_or_else(|| DEFAULT_SERVICE_NAME.into());
            if interactive {
                prompt("Systemd service name", Some(&default_name))?
            } else {
                default_name
            }
        }
    };
    let service_name = validate_service_name(&raw_name)?;

    let default_bin = cwd.join("target/release").join(
        cwd.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("iris-bot"),
    );
    let binary = opts.binary.unwrap_or(default_bin);
    let env_file = opts.env_file.unwrap_or_else(|| cwd.join(".env"));
    let user = match opts.user {
        Some(u) if !u.trim().is_empty() => u,
        _ => std::env::var("USER").unwrap_or_else(|_| "root".into()),
    };

    let content = render_unit_file_with_options(
        &user,
        &cwd,
        &env_file,
        &binary,
        &endpoint,
        opts.user_service,
        opts.no_endpoint_arg,
    )?;
    let dest = if opts.user_service {
        let home = std::env::var("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("."));
        home.join(".config/systemd/user").join(&service_name)
    } else {
        PathBuf::from("/etc/systemd/system").join(&service_name)
    };

    if opts.dry_run {
        match opts.format {
            OutputFormat::Text => println!("{content}"),
            fmt => print_json(
                &json!({
                    "service_name": service_name,
                    "dest": dest,
                    "user": user,
                    "user_service": opts.user_service,
                    "working_dir": cwd,
                    "env_file": env_file,
                    "binary": binary,
                    "endpoint": endpoint,
                    "dry_run": true,
                    "unit": content,
                }),
                fmt,
            ),
        }
        return Ok(());
    }

    if matches!(opts.format, OutputFormat::Text) && !opts.quiet {
        println!("Generated unit file:\n{content}");
        println!("Installing to {}...", dest.display());
    }

    if opts.user_service || is_root_uid() {
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&dest, content.as_bytes())?;
    } else {
        // Stream directly to `sudo tee` instead of writing a predictable `/tmp/*.tmp` file.
        let mut child = Command::new("sudo")
            .args(["tee", &dest.to_string_lossy()])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(content.as_bytes())?;
        }
        let status = child.wait()?;
        if !status.success() {
            return Err(Error::msg(format!(
                "failed to install service file to {}",
                dest.display()
            )));
        }
    }

    run_systemctl(&["daemon-reload"], opts.user_service)?;

    if opts.enable {
        run_systemctl(&["enable", "--now", &service_name], opts.user_service)?;
    }

    match opts.format {
        OutputFormat::Text => {
            if !opts.quiet {
                println!("Installed {service_name}.");
                if opts.enable {
                    println!("Enabled and started {service_name}.");
                } else {
                    let prefix = if opts.user_service {
                        "systemctl --user"
                    } else {
                        "sudo systemctl"
                    };
                    let jprefix = if opts.user_service {
                        "journalctl --user"
                    } else {
                        "journalctl"
                    };
                    println!("Next steps:");
                    println!("  {prefix} enable --now {service_name}");
                    println!("  {jprefix} -u {service_name} -f");
                }
            }
        }
        fmt => print_json(
            &json!({
                "ok": true,
                "service_name": service_name,
                "dest": dest,
                "user_service": opts.user_service,
                "enabled": opts.enable,
            }),
            fmt,
        ),
    }
    Ok(())
}

pub fn handle_action(
    action: &str,
    service_name: Option<String>,
    user_service: bool,
    fmt: OutputFormat,
    quiet: bool,
) -> Result<()> {
    let raw_name = service_name
        .or_else(resolve_service_name_from_env)
        .unwrap_or_else(|| DEFAULT_SERVICE_NAME.to_owned());
    let name = validate_service_name(&raw_name)?;

    if action == "status" {
        let mut cmd = Command::new("systemctl");
        if user_service {
            cmd.arg("--user");
        }
        cmd.args(["status", &name]);
        match fmt {
            OutputFormat::Text => {
                let status = cmd.status()?;
                if status.success() || status.code() == Some(3) {
                    return Ok(());
                }
                return Err(Error::msg(format!(
                    "`systemctl status {name}` exited with {status}"
                )));
            }
            _ => {
                let output = cmd.output()?;
                let code = output.status.code().unwrap_or(-1);
                let active = output.status.success();
                print_json(
                    &json!({
                        "service_name": name,
                        "user_service": user_service,
                        "active": active,
                        "exit_code": code,
                        "stdout": String::from_utf8_lossy(&output.stdout),
                        "stderr": String::from_utf8_lossy(&output.stderr),
                    }),
                    fmt,
                );
                if active || code == 3 {
                    return Ok(());
                }
                return Err(Error::msg(format!(
                    "`systemctl status {name}` exited with code {code}"
                )));
            }
        }
    }

    run_systemctl(&[action, &name], user_service)?;
    match fmt {
        OutputFormat::Text => {
            if !quiet {
                println!("Executed `{action}` on {name}.");
            }
        }
        _ => print_json(
            &json!({
                "ok": true,
                "action": action,
                "service_name": name,
                "user_service": user_service,
            }),
            fmt,
        ),
    }
    Ok(())
}

pub fn resolve_service_name_from_env() -> Option<String> {
    if let Ok(val) = std::env::var("IRIS_SERVICE_NAME") {
        let trimmed = val.trim().trim_matches(|c| c == '\'' || c == '"');
        if !trimmed.is_empty() {
            return Some(normalize_service_name(trimmed));
        }
    }
    read_dotenv_key("IRIS_SERVICE_NAME").map(|val| normalize_service_name(&val))
}

fn normalize_service_name(name: &str) -> String {
    if name.ends_with(".service") {
        name.to_owned()
    } else {
        format!("{name}.service")
    }
}

fn run_systemctl(args: &[&str], user_service: bool) -> Result<()> {
    let status = if user_service {
        Command::new("systemctl")
            .arg("--user")
            .args(args)
            .status()?
    } else if is_root_uid() {
        Command::new("systemctl").args(args).status()?
    } else {
        Command::new("sudo").arg("systemctl").args(args).status()?
    };
    if !status.success() {
        let prefix = if user_service {
            "systemctl --user"
        } else if is_root_uid() {
            "systemctl"
        } else {
            "sudo systemctl"
        };
        return Err(Error::msg(format!(
            "`{prefix} {}` exited with {status}",
            args.join(" ")
        )));
    }
    Ok(())
}

fn prompt(label: &str, default: Option<&str>) -> Result<String> {
    match default {
        Some(d) => print!("{label} [{d}]: "),
        None => print!("{label}: "),
    }
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    let trimmed = line.trim();
    if trimmed.is_empty() {
        default
            .map(ToOwned::to_owned)
            .ok_or_else(|| Error::InvalidInput(format!("{label} is required")))
    } else {
        Ok(trimmed.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_unit_handles_spaces_and_percent_specifiers_safely() {
        let unit = render_unit_file(
            "botuser",
            Path::new("/opt/my bot/dir%1"),
            Path::new("/opt/my bot/.env%2"),
            Path::new("/opt/my bot/bin/iris%bot"),
            "http://127.0.0.1:3000/my path/%20",
        )
        .expect("unit should render");

        assert!(unit.contains("User=botuser\n"));
        assert!(unit.contains("WorkingDirectory=/opt/my bot/dir%%1\n"));
        assert!(unit.contains("EnvironmentFile=-/opt/my bot/.env%%2\n"));
        assert!(unit.contains("Environment=\"IRIS_URL=http://127.0.0.1:3000/my path/%%20\"\n"));
        assert!(unit.contains(
            "ExecStart=\"/opt/my bot/bin/iris%%bot\" \"http://127.0.0.1:3000/my path/%%20\"\n"
        ));
    }

    #[test]
    fn render_unit_keeps_simple_values_clean() {
        let unit = render_unit_file(
            "alice",
            Path::new("/srv/bot"),
            Path::new("/srv/bot/.env"),
            Path::new("/srv/bot/target/release/bot"),
            "127.0.0.1:3000",
        )
        .expect("unit should render");

        assert!(unit.contains("WorkingDirectory=/srv/bot\n"));
        assert!(unit.contains("EnvironmentFile=-/srv/bot/.env\n"));
        assert!(unit.contains("Environment=IRIS_URL=127.0.0.1:3000\n"));
        assert!(unit.contains("ExecStart=/srv/bot/target/release/bot 127.0.0.1:3000\n"));
    }

    #[test]
    fn render_unit_escapes_quotes_and_backslashes_in_env() {
        let unit = render_unit_file(
            "alice",
            Path::new("/srv/bot"),
            Path::new("/srv/bot/.env"),
            Path::new("/srv/bot/bot"),
            r#"http://host/a"b\c%d"#,
        )
        .expect("unit should render");

        assert!(unit.contains("Environment=\"IRIS_URL=http://host/a\\\"b\\\\c%%d\"\n"));
    }

    #[test]
    fn render_unit_rejects_control_chars_and_invalid_user() {
        assert!(
            render_unit_file(
                "alice",
                Path::new("/srv/bot\nExecStart=/bin/evil"),
                Path::new("/srv/bot/.env"),
                Path::new("/srv/bot/bot"),
                "127.0.0.1:3000",
            )
            .is_err()
        );
        assert!(
            render_unit_file(
                "bad user",
                Path::new("/srv/bot"),
                Path::new("/srv/bot/.env"),
                Path::new("/srv/bot/bot"),
                "127.0.0.1:3000",
            )
            .is_err()
        );
    }

    #[test]
    fn render_unit_supports_user_service_and_no_endpoint_arg() {
        let unit = render_unit_file_with_options(
            "",
            Path::new("/home/alice/bot"),
            Path::new("/home/alice/bot/.env"),
            Path::new("/home/alice/bot/target/release/bot"),
            "127.0.0.1:3000",
            true,
            true,
        )
        .expect("user unit should render");

        assert!(unit.contains("Type=simple\n"));
        assert!(unit.contains("NoNewPrivileges=true\n"));
        assert!(!unit.contains("User="));
        assert!(unit.contains("Environment=IRIS_URL=127.0.0.1:3000\n"));
        assert!(unit.contains("ExecStart=/home/alice/bot/target/release/bot\n"));
        assert!(unit.contains("WantedBy=default.target\n"));
    }
}
