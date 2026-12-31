"""K09/K14. Public channels only, no connection to the exchange."""

import json
import os
import pathlib
import subprocess
import tempfile
import threading
import time
from contextlib import ExitStack
from http.server import ThreadingHTTPServer
from urllib.error import URLError

from m10_bench import BINS, OPENER, call, engine, port
from m10_matrix import metrics
from m10_smoke import SYMBOL, Rest, docker, iso
from websockets.exceptions import ConnectionClosed
from websockets.sync.server import serve


def until(check, seconds=15):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            if check():
                return
        except (URLError, ConnectionError):
            pass
        time.sleep(0.1)
    raise TimeoutError(check)


def check(db, folder):
    host = docker("port", db, "5432/tcp")

    def sql(statement):
        return docker("exec", db, "psql", "-U", "postgres", "-Atqc", statement)

    def ready():
        return (
            subprocess.run(
                [
                    "docker",
                    "exec",
                    db,
                    "pg_isready",
                    "-h",
                    "127.0.0.1",
                    "-U",
                    "postgres",
                ],
                stdout=subprocess.DEVNULL,
            ).returncode
            == 0
        )

    until(ready)
    from m11_fixture import connect_fixture
    connect_fixture(db, reader=True)
    sessions = []
    delivered = threading.Event()

    def feed(sock):
        try:
            assert (
                json.loads(sock.recv(timeout=10))["params"]["channel"] == "instrument"
            )
            pair = dict(
                symbol=SYMBOL, status="online", price_precision=1, qty_precision=4
            )
            sock.send(
                json.dumps(
                    dict(channel="instrument", type="snapshot", data=dict(pairs=[pair]))
                )
            )
            sock.send(
                json.dumps(
                    dict(
                        method="subscribe",
                        success=True,
                        result=dict(symbol="*", channel="instrument"),
                    )
                )
            )
            assert json.loads(sock.recv(timeout=10))["params"]["symbol"] == [SYMBOL]
            sessions.append(sock)
            n = len(sessions)
            sock.send(
                json.dumps(
                    dict(
                        method="subscribe",
                        success=n != 1,
                        result=dict(symbol=SYMBOL, channel="trade"),
                    )
                )
            )
            if n == 1:
                return
            # The WS library still answers pings while Unified heartbeats are missing.
            if n == 2:
                sock.recv(timeout=45)
                raise AssertionError("unexpected subscription")
            while True:
                sock.send('{"channel":"heartbeat"}')
                if delivered.is_set():
                    delivered.clear()
                    row = dict(
                        symbol=SYMBOL,
                        timestamp=iso(int(time.time())),
                        price=10,
                        qty="0.0001",
                        trade_id=n,
                    )
                    sock.send(json.dumps(dict(channel="trade", data=[row])))
                time.sleep(0.3)
        except ConnectionClosed:
            pass

    with (
        ExitStack() as engines,
        ThreadingHTTPServer(("127.0.0.1", 0), Rest) as rest,
        serve(feed, "127.0.0.1", 0) as ws,
        (folder / "log").open("wb") as log,
    ):
        base, router, *_ = engines.enter_context(engine(folder))
        for service in [rest, ws]:
            threading.Thread(target=service.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{rest.server_port}"
        bind = f"127.0.0.1:{port()}"
        syncbind = f"127.0.0.1:{port()}"
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(("MARKET_", "KRAKEN_"))
        }
        env.update(
            KRAKEN_SYNC_DATABASE_URL=f"postgresql://postgres:fixture@{host}/postgres",
            KRAKEN_LIVE_DATABASE_URL=f"postgresql://mdse_live:reader@{host}/postgres",
            KRAKEN_MDSE_URL=base,
            KRAKEN_CONNECT=router,
            KRAKEN_SPOT_REST=url,
            KRAKEN_DERIVATIVES_REST=url,
            KRAKEN_DERIVATIVES_WS=f"ws://127.0.0.1:{ws.socket.getsockname()[1]}",
            KRAKEN_SYNC_URL="http://" + syncbind,
            KRAKEN_SYNC_BIND=syncbind,
            KRAKEN_LIVE_BIND=bind,
            KRAKEN_POLICY_SECONDS="1",
            KRAKEN_ACK_MS="250",
            KRAKEN_MAX_RETRIES="2",
            KRAKEN_POLICY_TTL_SECONDS="3",
        )

        def sync(*args):
            subprocess.run(
                [BINS / "market-kraken-sync", *args],
                env=env,
                stdout=log,
                stderr=log,
                check=True,
                timeout=60,
            )

        def start(which):
            return subprocess.Popen(
                [BINS / ("market-kraken-" + which)], env=env, stdout=log, stderr=log
            )

        def status():
            return metrics("http://" + bind)

        sync("catalog")
        uid = sql("SELECT id FROM instruments WHERE market='derivatives'")
        sync("set", uid, "true", "false", "0")
        sync("register")
        live = start("live")
        daemon = None
        try:
            until(lambda: len(sessions) == 2)
            until(lambda: status()["kraken_active"] == 1)
            assert status()["kraken_pending_gaps"] == 1
            before = time.monotonic()
            until(lambda: len(sessions) == 3, 45)
            assert time.monotonic() - before >= 28
            until(lambda: status()["kraken_active"] == 1)
            assert status()["kraken_pending_gaps"] == 1
            daemon = start("sync")
            until(lambda: status()["kraken_pending_gaps"] == 0)
            assert sql("SELECT count(*) FROM sync_gaps WHERE status='pending'") == "1"
            assert sql("SELECT count(*) FROM sync_progress") == "0"
            daemon.terminate()
            assert daemon.wait(timeout=20) == 0
            daemon = None
            delivered.set()
            until(lambda: status()["kraken_received"] == 1)
            docker("stop", "-t", "5", db)
            until(lambda: status()["kraken_active"] == 0, 10)
            try:
                OPENER.open("http://" + bind + "/health/ready", timeout=3)
                raise AssertionError("ready while disconnected")
            except URLError as e:
                assert e.code == 503
            assert call(base, "/api/v1/storage/ingest/stats")["accepted"] == "1"
            assert len(sessions) == 3
            docker("start", db)
            until(ready)
            until(lambda: len(sessions) == 4 and status()["kraken_active"] == 1, 25)
            daemon = start("sync")
            until(lambda: status()["kraken_pending_gaps"] == 0)
            delivered.set()
            until(lambda: status()["kraken_received"] == 2)
            assert (
                sql(
                    "SELECT count(*) FROM information_schema.columns WHERE table_schema='public' AND column_name IN ('price','volume','quantity','trade_id','open','close')"
                )
                == "0"
            )
            # A stopped MDSE cannot ACK. Exhaust the bounded retries, restore
            # MDSE on the same addresses, then require exactly one new execution.
            engines.close()
            delivered.set()
            until(lambda: status()["kraken_reconnects"] >= 4)
            assert status()["kraken_received"] == 2
            engines.enter_context(
                engine(folder, endpoints=(int(base.rsplit(":", 1)[1]), router))
            )
            until(lambda: len(sessions) >= 5 and status()["kraken_active"] == 1, 30)
            delivered.set()
            until(lambda: status()["kraken_received"] == 3)
            until(lambda: status()["kraken_pending_gaps"] == 0)
            assert call(base, "/api/v1/storage/ingest/stats")["accepted"] == "1"
            print("K09/K14 passed", status())
        finally:
            live.terminate()
            assert live.wait(timeout=15) == 0
            if daemon:
                daemon.terminate()
                assert daemon.wait(timeout=20) == 0
            log.flush()
            output = (folder / "log").read_text()
            assert "postgres:fixture" not in output and "mdse_live:reader" not in output
            assert "heartbeat timeout" in output and "subscription rejected" in output


if __name__ == "__main__":
    db = docker(
        "run",
        "-d",
        "-p",
        f"127.0.0.1:{port()}:5432",
        "-e",
        "POSTGRES_PASSWORD=fixture",
        "postgres:17-alpine",
    )
    try:
        with tempfile.TemporaryDirectory() as root:
            check(db, pathlib.Path(root))
    finally:
        docker("rm", "-fv", db)
