use std::{path::PathBuf, process::ExitCode};
fn arguments() -> Result<Option<Option<PathBuf>>, &'static str> {
    let mut args = std::env::args_os().skip(1);
    let mut path = None;
    while let Some(arg) = args.next() {
        if arg == "--help" {
            return Ok(None);
        }
        if arg != "--config" || path.is_some() {
            return Err("expected one --config PATH");
        }
        path = Some(PathBuf::from(args.next().ok_or("missing config path")?));
    }
    Ok(Some(path))
}
fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(path) = arguments()? else {
        println!(
            "Usage: market-data-server [--config PATH]\nStart the bounded MDSE REST server; Ctrl-C/SIGTERM drains accepted writes."
        );
        return Ok(());
    };
    let config = market_data_server::Config::load(path.as_deref(), std::env::vars_os())?;
    let raw_token = match std::env::var("MARKET_API_TOKEN") {
        Ok(token) => Some(token),
        Err(std::env::VarError::NotPresent) => None,
        Err(_) => return Err("invalid bearer credential".into()),
    };
    let token = raw_token
        .filter(|s| !s.is_empty())
        .map(market_data_server::http::Bearer::new)
        .transpose()?;
    let level = match config.logging.level.as_str() {
        "trace" => tracing::level_filters::LevelFilter::TRACE,
        "debug" => tracing::level_filters::LevelFilter::DEBUG,
        "info" => tracing::level_filters::LevelFilter::INFO,
        "warn" => tracing::level_filters::LevelFilter::WARN,
        "error" => tracing::level_filters::LevelFilter::ERROR,
        _ => tracing::level_filters::LevelFilter::OFF,
    };
    if config.logging.format == "json" {
        tracing_subscriber::fmt()
            .with_max_level(level)
            .json()
            .try_init()
            .map_err(|_| "logging initialization failed")?;
    } else {
        tracing_subscriber::fmt()
            .with_max_level(level)
            .try_init()
            .map_err(|_| "logging initialization failed")?;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads((config.server.max_concurrent_requests as usize).clamp(1, 64))
        .thread_stack_size(1_048_576)
        .enable_all()
        .build()?;
    runtime.block_on(market_data_server::runtime::run(
        config,
        token,
        market_data_server::runtime::signal(),
    ))
}
fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => {
            eprintln!(
                "Server startup or shutdown failed; check configuration, storage and documented limits."
            );
            ExitCode::FAILURE
        }
    }
}
