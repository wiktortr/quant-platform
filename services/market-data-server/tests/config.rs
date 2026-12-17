use market_data_server::Config;
use std::{ffi::OsString, path::PathBuf, process::Command};

fn env(values: &[(&str, &str)]) -> Vec<(OsString, OsString)> {
    values
        .iter()
        .map(|(k, v)| ((*k).into(), (*v).into()))
        .collect()
}

// Keep the isolated application environment while letting instrumented subprocesses
// write their profiles into the coverage run's directory rather than the repository.
fn isolated_command(binary: &str) -> Command {
    let mut command = Command::new(binary);
    command.env_clear();
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", profile);
    }
    command
}

#[test]
fn defaults_and_partial_file_are_usable() {
    let config = Config::from_toml("", []).unwrap();
    assert_eq!(config.server.port, 8080);
    assert_eq!(config.datasets.trades.max_trade_id_bytes, 256);
    assert_eq!(
        config.datasets.trades.partitioning.interval.get(),
        86_400_000_000_000
    );
    let config = Config::from_toml("[server]\nport = 9000", []).unwrap();
    assert_eq!(config.server.port, 9000);
    assert_eq!(config.storage.memory_budget_mb, 256);
}

#[test]
fn environment_overrides_file_and_preserves_string_values() {
    let config = Config::from_toml(
        "[server]\nport = 9000",
        env(&[
            ("MARKET__SERVER__PORT", "9090"),
            ("MARKET__STORAGE__DATA_DIR", "dir with spaces/123"),
            ("MARKET__DATASETS__TRADES__PARTITIONING__INTERVAL", "1h"),
            ("MARKET__DATASETS__TRADES__COMPRESSION__ENABLED", "false"),
        ]),
    )
    .unwrap();
    assert_eq!(config.server.port, 9090);
    assert_eq!(config.storage.data_dir, "dir with spaces/123");
    assert_eq!(
        config.datasets.trades.partitioning.interval.get(),
        3_600_000_000_000
    );
    assert!(!config.datasets.trades.compression.enabled);
}

#[test]
fn invalid_fields_units_and_resource_combinations_are_rejected() {
    for input in [
        "unknown = 1",
        "[server]\nporrt = 80",
        "[storage]\nunknown = 1",
        "[server]\nport = 0",
        "[server]\nport = 65536",
        "[server]\nmax_batch_rows = -1",
        "[server]\nmax_query_rows = 1",
        "[server]\nmax_concurrent_queries = 17",
        "[storage]\nmemory_budget_mb = 96",
        "[storage]\nread_mode = 'invalid'",
        "[storage]\nmax_open_files = 0",
        "[storage]\ndata_dir = ''",
        "[storage]\nmemory_budget_mb = 9223372036854775807",
        "[storage]\nmaintenance_memory_reserve_mb = 1",
        "[datasets.trades]\nmax_trade_id_bytes = 999999999",
        "[datasets.trades]\nlayout_version = 2",
        "[datasets.trades]\nenabled = false",
        "[datasets.trades.partitioning]\ninterval = '1ms'",
        "[datasets.trades.partitioning]\ninterval = '0s'",
        "[datasets.trades.partitioning]\ntimezone = 'Europe/Warsaw'",
        "[datasets.trades.buffer]\nflush_interval = '1y'",
        "[datasets.trades.segment]\nblock_rows = 4294967296",
        "[datasets.trades.segment]\nsort_on_seal = false",
        "[datasets.trades.compression]\nworkers = 0",
        "[datasets.trades.compression]\ncodec = 'gzip'",
        "[datasets.trades.compression]\nlevel = 23",
        "[datasets.trades.retention]\nduration = '999999999w'",
        "[maintenance]\nmax_pending_tasks = 0",
        "[logging]\nformat = 'yaml'",
        "[metrics]\nunknown = true",
    ] {
        assert!(Config::from_toml(input, []).is_err(), "accepted {input}");
    }
    for pair in [
        ("MARKET__SERVER__PORRT", "90"),
        ("MARKET__SERVER__PORT", "x"),
        ("MARKET__METRICS__ENABLED", "1"),
        ("MARKET__SERVER", "x"),
        ("MARKET__", "x"),
    ] {
        assert!(
            Config::from_toml("", env(&[pair])).is_err(),
            "accepted {pair:?}"
        );
    }
    assert!(Config::from_toml(&"x".repeat(1_048_577), []).is_err());
}

#[test]
fn listener_policy_requires_token_or_explicit_opt_in() {
    let input = "[server]\nhost = '0.0.0.0'";
    assert!(Config::from_toml(input, []).is_err());
    assert!(Config::from_toml(input, env(&[("MARKET_API_TOKEN", "")])).is_err());
    let config = Config::from_toml(input, env(&[("MARKET_API_TOKEN", "test-secret")])).unwrap();
    assert!(!format!("{config:?}").contains("test-secret"));
    assert!(
        Config::from_toml(
            &format!("{input}\nallow_unauthenticated_non_loopback = true"),
            []
        )
        .is_ok()
    );
    assert!(Config::from_toml("[server]\nhost = '::1'", []).is_ok());
    assert!(Config::from_toml("[server]\nhost = '::'", []).is_err());
}

#[test]
fn cli_path_beats_environment_and_missing_files_fail() {
    let selected = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../configs/default.toml");
    let variables = env(&[("MARKET_CONFIG_PATH", "/nonexistent/mdse.toml")]);
    assert!(Config::load(Some(&selected), variables.clone()).is_ok());
    assert!(Config::load(None, variables).is_err());
    assert!(
        Config::load(
            None,
            vec![(
                OsString::from("MARKET_CONFIG_PATH"),
                selected.into_os_string()
            )]
        )
        .is_ok()
    );
}

#[test]
fn bootstrap_binary_reports_validation_only() {
    let binary = env!("CARGO_BIN_EXE_market-data-server");
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = isolated_command(binary)
        .current_dir(&root)
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("no listener"));
    assert!(
        isolated_command(binary)
            .arg("--help")
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        isolated_command(binary)
            .current_dir(&root)
            .args(["--config", "configs/default.toml"])
            .output()
            .unwrap()
            .status
            .success()
    );
    let output = isolated_command(binary)
        .current_dir(&root)
        .env("MARKET__SERVER__PORT", "bad-test-secret")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("bad-test-secret"));
    for args in [
        vec!["--config"],
        vec!["--unknown"],
        vec!["--config", "x", "--config", "y"],
    ] {
        assert!(
            !isolated_command(binary)
                .args(args)
                .output()
                .unwrap()
                .status
                .success()
        );
    }
}
