"""Start metadata and generate private RustRover Cargo run/debug profiles."""

import os
import re
import secrets
import subprocess
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ROOT / "infrastructure/compose"
ENV = COMPOSE / ".env.dev"


def profile(service, env):
    package = "market-kraken" if service.startswith("market-kraken-") else service
    root = ET.Element("component", name="ProjectRunConfigurationManager")
    cfg = ET.SubElement(
        root,
        "configuration",
        name=f"MDSE dev - {service}",
        type="CargoCommandRunConfiguration",
        factoryName="Cargo Command",
    )
    for name, value in {
        "command": f"run --package {package} --bin {service}",
        "workingDirectory": "file://$PROJECT_DIR$",
        "channel": "DEFAULT",
        "requiredFeatures": "true",
        "backtrace": "SHORT",
        "emulateTerminal": "true",
    }.items():
        ET.SubElement(cfg, "option", name=name, value=value)
    envs = ET.SubElement(cfg, "envs")
    for key, value in env.items():
        ET.SubElement(envs, "env", name=key, value=value)
    method = ET.SubElement(cfg, "method", v="2")
    ET.SubElement(method, "option", name="CARGO.BUILD_TASK_PROVIDER", enabled="true")
    ET.indent(root)
    folder = ROOT / ".run"
    folder.mkdir(exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=folder, delete=False) as out:
        ET.ElementTree(root).write(out, encoding="utf-8")
    os.replace(out.name, folder / f"MDSE-dev-{service}.run.xml")


def main():
    keys = ("SYNC_PASSWORD", "LIVE_PASSWORD", "ENGINE_PASSWORD", "METADATA_PORT")
    if not ENV.exists():
        values = {k: os.environ.get(k, secrets.token_hex(24)) for k in keys[:3]}
        values["METADATA_PORT"] = os.environ.get("METADATA_PORT", "5433")
    else:
        values = dict(
            line.split("=", 1) for line in ENV.read_text().splitlines() if line
        )
    if len({values.get(k) for k in keys[:3]}) != 3:
        raise SystemExit("Use a separate password for each role")
    if any(not re.fullmatch(r"[a-zA-Z0-9._~-]+", values.get(k, "")) for k in keys[:3]):
        raise SystemExit("Use non-empty URL-safe dev passwords in .env.m11.dev")
    port = values.get("METADATA_PORT", "")
    if not re.fullmatch(r"[0-9]{1,5}", port) or not 1 <= int(port) <= 65535:
        raise SystemExit("Invalid METADATA_PORT")
    if not ENV.exists():
        with open(ENV, "x", opener=lambda p, flags: os.open(p, flags, 0o600)) as f:
            for k in keys:
                print(f"{k}={values[k]}", file=f)
    compose = [
        "docker",
        "compose",
        "-p",
        "mdse-dev-m11",
        "--env-file",
        str(ENV),
        "-f",
        str(COMPOSE / "compose.dev.yaml"),
    ]
    subprocess.run(
        compose + ["up", "-d", "--wait", "--wait-timeout", "90"],
        env={**os.environ, **values},
        check=True,
    )
    for role in ("sync", "live", "engine"):
        password = values[f"{role.upper()}_PASSWORD"]
        subprocess.run(
            compose
            + [
                "exec",
                "-T",
                "-e",
                "PGPASSWORD",
                "metadata",
                "psql",
                "-h",
                "127.0.0.1",
                "-U",
                f"mdse_{role}",
                "-d",
                "metadata",
                "-c",
                "SELECT 1 FROM subscriptions LIMIT 0",
            ],
            env={**os.environ, **values, "PGPASSWORD": password},
            stdout=subprocess.DEVNULL,
            check=True,
        )
        if role == "engine":
            continue
        profile(
            f"market-kraken-{role}",
            {
                "KRAKEN_CONFIG_PATH": "configs/kraken.toml",
                f"KRAKEN_{role.upper()}_DATABASE_URL": f"postgresql://mdse_{role}:{password}@127.0.0.1:{port}/metadata",
            },
        )
    profile(
        "market-data-server",
        {
            "MARKET_CONFIG_PATH": "configs/development.toml",
            "MDSE_DATABASE_URL": f"postgresql://mdse_engine:{values['ENGINE_PASSWORD']}@127.0.0.1:{port}/metadata",
            "MARKET__INGEST__ENABLED": "true",
        },
    )
    profile("market-event-console", {"MARKET_CONFIG_PATH": "configs/development.toml"})
    print(f"RustRover profiles ready. Metadata on 127.0.0.1:{port}")


if __name__ == "__main__":
    main()
