use market_bench::{Error, Options};
use std::{io::Read, path::PathBuf};
fn run() -> Result<(), Error> {
    let mut args = std::env::args_os().skip(1);
    let mut config = None;
    let mut root = None;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--help") => {
                println!(
                    "Usage: market-bench [--config TOML] [--root EMPTY_DIRECTORY]\nRelease-only measurements; defaults are Small=100000 rows. --root is never cleared automatically."
                );
                return Ok(());
            }
            Some("--config") if config.is_none() => {
                config = Some(PathBuf::from(args.next().ok_or("missing config path")?))
            }
            Some("--root") if root.is_none() => {
                root = Some(PathBuf::from(args.next().ok_or("missing root path")?))
            }
            _ => return Err("invalid benchmark argument".into()),
        }
    }
    let options: Options = if let Some(path) = config {
        let mut text = String::new();
        std::fs::File::open(path)?
            .take(65_537)
            .read_to_string(&mut text)?;
        if text.len() > 65_536 {
            return Err("benchmark config exceeds 64 KiB".into());
        }
        toml::from_str(&text)?
    } else {
        Options::default()
    };
    options.validate()?;
    if cfg!(debug_assertions) {
        eprintln!(
            "WARNING: debug profile; output is a correctness smoke, not a performance result"
        );
    }
    eprintln!("MDSE_PID {}", std::process::id());
    let temporary = if root.is_none() {
        Some(tempfile::tempdir()?)
    } else {
        None
    };
    let path = root
        .as_deref()
        .or_else(|| temporary.as_ref().map(|t| t.path()))
        .ok_or("missing root")?;
    let started = std::time::Instant::now();
    let mut report = market_bench::workload::run(&options, path)?;
    report["process_workload_seconds"] = serde_json::json!(started.elapsed().as_secs_f64());
    report["build_profile"] = serde_json::json!(if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    });
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}
fn main() {
    if let Err(error) = run() {
        eprintln!("benchmark failed: {error}");
        std::process::exit(1);
    }
}
