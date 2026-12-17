use std::{path::PathBuf, process::ExitCode};

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let mut config_path = None;
    while let Some(arg) = args.next() {
        if arg == "--help" {
            println!(
                "Usage: market-data-server [--config PATH]\nM1: validate configuration and exit. REST and storage lifecycle arrive in M6."
            );
            return Ok(());
        }
        if arg != "--config" || config_path.is_some() {
            return Err("expected a single --config PATH".into());
        }
        config_path = Some(PathBuf::from(
            args.next().ok_or("--config requires a path")?,
        ));
    }
    let _config = market_data_server::Config::load(config_path.as_deref(), std::env::vars_os())?;
    println!("Configuration valid. M1 bootstrap complete; no listener or storage engine started.");
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => {
            // Parser errors can include source text. Keep secrets and internal paths out of output.
            eprintln!(
                "Configuration validation failed; check the selected file, environment overrides and documented limits."
            );
            ExitCode::FAILURE
        }
    }
}
