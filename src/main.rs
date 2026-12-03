use std::process::ExitCode;
use std::sync::Arc;

use xiaozhi_server_rs::{logging, serve, Config};

/// Only one flag exists: `-c|--config FILE`, default `config.toml`
fn parse_config_arg(args: impl Iterator<Item = String>) -> anyhow::Result<String> {
    let mut args = args;
    let mut config = "config.toml".to_string();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-c" | "--config" => {
                config = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("missing value for {arg}"))?;
            }
            "-V" | "--version" => {
                println!("{} {}", env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "-h" | "--help" => {
                println!(
                    "{name} {}\n\nUsage: {name} [-c|--config <FILE>]\n\nOptions:\n  -c, --config <FILE>  Path to the configuration file [default: config.toml]\n  -h, --help           Print help\n  -V, --version        Print version",
                    env!("CARGO_PKG_VERSION"),
                    name = env!("CARGO_PKG_NAME")
                );
                std::process::exit(0);
            }
            other => anyhow::bail!("unexpected argument {other:?}; try --help"),
        }
    }
    Ok(config)
}

#[tokio::main]
async fn main() -> ExitCode {
    run().await.unwrap_or_else(|error| {
        eprintln!("Error: {}", logging::ascii(&format!("{error:#}")));
        ExitCode::FAILURE
    })
}

async fn run() -> anyhow::Result<ExitCode> {
    let config = parse_config_arg(std::env::args().skip(1))?;
    let cfg = Arc::new(Config::load(&config)?);
    let _log_guard = logging::init(&cfg.log);

    serve(cfg, config).await?;
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> impl Iterator<Item = String> {
        list.iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>()
            .into_iter()
    }

    #[test]
    fn config_flag_parsing() {
        assert_eq!(parse_config_arg(args(&[])).unwrap(), "config.toml");
        assert_eq!(
            parse_config_arg(args(&["--config", "a.toml"])).unwrap(),
            "a.toml"
        );
        assert_eq!(parse_config_arg(args(&["-c", "b.toml"])).unwrap(), "b.toml");
        assert!(parse_config_arg(args(&["-c"])).is_err());
        assert!(parse_config_arg(args(&["--nope"])).is_err());
    }
}
