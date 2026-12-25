use clap::Parser;
use iris_rs::cli::{Cli, OutputFormat, run_cli};
use serde_json::json;

fn is_json_format(val: &str) -> bool {
    matches!(val, "json" | "jsonl" | "compact")
}

fn argv_requests_json() -> bool {
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--" {
            break;
        }
        if arg == "--json" {
            return true;
        }
        if let Some(val) = arg.strip_prefix("--format=") {
            if is_json_format(val) {
                return true;
            }
        } else if let Some(val) = arg.strip_prefix("-f=") {
            if is_json_format(val) {
                return true;
            }
        } else if arg == "--format" || arg == "-f" {
            if let Some(val) = args.next()
                && is_json_format(&val)
            {
                return true;
            }
        } else if arg.starts_with('-') && !arg.starts_with("--") && arg.len() > 2 {
            // Handle bundled short flags like `-qf json`, `-qf=json`, or `-fjson`.
            let flags = &arg[1..];
            if let Some(pos) = flags.find('f') {
                let tail = &flags[pos + 1..];
                let val = tail.strip_prefix('=').unwrap_or(tail);
                if val.is_empty() {
                    if let Some(next_val) = args.next()
                        && is_json_format(&next_val)
                    {
                        return true;
                    }
                } else if is_json_format(val) {
                    return true;
                }
            }
        }
    }
    false
}

#[tokio::main]
async fn main() {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(err) => {
            if err.use_stderr() && argv_requests_json() {
                eprintln!("{}", json!({ "error": err.to_string().trim() }));
                std::process::exit(err.exit_code());
            }
            err.exit();
        }
    };
    let fmt = cli.effective_format();
    if let Err(err) = run_cli(cli).await {
        match fmt {
            OutputFormat::Json | OutputFormat::Jsonl | OutputFormat::Compact => {
                eprintln!("{}", json!({ "error": err.to_string() }));
            }
            OutputFormat::Text => {
                eprintln!("error: {err}");
            }
        }
        std::process::exit(1);
    }
}
