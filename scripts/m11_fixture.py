"""Isolated PostgreSQL fixtures for server process tests. Never use developer DSNs."""

import os
import pathlib
import subprocess
import time
from contextlib import contextmanager

ROOT = pathlib.Path(__file__).resolve().parents[1]


def migrate(uri):
    subprocess.run(
        [
            pathlib.Path(os.environ.get("M11_BIN_DIR", ROOT / "target/release"))
            / "market-kraken-sync",
            "migrate",
        ],
        env={**os.environ, "KRAKEN_SYNC_DATABASE_URL": uri},
        check=True,
    )
    os.environ["MDSE_DATABASE_URL"] = uri


def connect_fixture(container, database="postgres", reader=False):
    for _ in range(90):
        if not subprocess.run(
            [
                "docker",
                "exec",
                container,
                "pg_isready",
                "-h",
                "127.0.0.1",
                "-U",
                "postgres",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ).returncode:
            break
        time.sleep(0.25)
    if reader:
        subprocess.run(
            [
                "docker",
                "exec",
                container,
                "psql",
                "-U",
                "postgres",
                "-c",
                "CREATE ROLE mdse_live LOGIN PASSWORD 'reader'",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
    host = subprocess.check_output(
        ["docker", "port", container, "5432/tcp"], text=True
    ).strip()
    migrate(f"postgresql://postgres:fixture@{host}/{database}")


@contextmanager
def database(*, statement_stats=False):
    name = subprocess.check_output(
        [
            "docker",
            "run",
            "--rm",
            "-d",
            "-p",
            "127.0.0.1::5432",
            "-e",
            "POSTGRES_PASSWORD=fixture",
            "postgres:17-alpine",
            *(
                ["-c", "shared_preload_libraries=pg_stat_statements"]
                if statement_stats
                else []
            ),
        ],
        text=True,
    ).strip()
    prior = os.environ.get("MDSE_DATABASE_URL")
    try:
        connect_fixture(name)
        yield name
    finally:
        subprocess.run(["docker", "stop", name], check=True, stdout=subprocess.DEVNULL)
        os.environ.pop("MDSE_DATABASE_URL", None)
        if prior is not None:
            os.environ["MDSE_DATABASE_URL"] = prior
