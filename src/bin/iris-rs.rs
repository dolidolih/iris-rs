use clap::Parser;
use iris_rs::cli::{Cli, OutputFormat, run_cli};
use serde_json::json;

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
            if matches!(val, "json" | "jsonl" | "compact") {
                return true;
            }
        } else if (arg == "--format" || arg == "-f")
            && let Some(val) = args.next()
            && matches!(val.as_str(), "json" | "jsonl" | "compact")
        {
            return true;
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
