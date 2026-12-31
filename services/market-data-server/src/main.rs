mod import;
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
    let args: Vec<_> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    if args
        .first()
        .is_some_and(|v| v == std::path::Path::new("--import-m10"))
    {
        if !(2..=3).contains(&args.len()) {
            return Err("--import-m10 SOURCE [NEW_ROOT]".into());
        }
        import::run(&args[1], args.get(2).map(PathBuf::as_path))?;
        return Ok(());
    }
    let Some(path) = arguments()? else {
        println!(
            "Usage: market-data-server [--config PATH]\nStart the bounded MDSE REST server; Ctrl-C/SIGTERM drains accepted writes."
        );
        return Ok(());
    };
    if std::env::var_os("MARKET_API_TOKEN").is_some() {
        eprintln!("M11 refuses legacy MARKET_API_TOKEN. Isolate HTTP before migrating.");
        return Err("legacy auth".into());
    }
    let config = market_data_server::Config::load(path.as_deref(), std::env::vars_os())?;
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
