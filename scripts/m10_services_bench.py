"""One-hour fixture recovery and Unified -> ACK -> read through real services."""

import json
import os
import pathlib
import queue
import subprocess
import tempfile
import threading
import time
from http.server import ThreadingHTTPServer

import zmq
from m10_bench import BINS, call, dealer, engine, port
from m10_smoke import SYMBOL, Rest, docker, iso
from websockets.sync.server import serve


class History(Rest):
    def do_GET(self):
        if not self.path.startswith("/history?"):
            return super().do_GET()
        rows = [
            dict(
                sequence_id=k,
                time=iso(self.server.end - k * 60),
                price=10,
                size="0.005",
                side="buy",
            )
            for k in range(1, 62)
        ]
        body = json.dumps(dict(history=rows)).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def finish(proc):
    _, status, usage = os.wait4(proc.pid, 0)
    proc.returncode = os.waitstatus_to_exitcode(status)
    assert proc.returncode == 0
    return dict(cpu=usage.ru_utime + usage.ru_stime, rss=usage.ru_maxrss)


def run(db, rep):
    started = queue.Queue(1)
    advance = threading.Event()
    clock = time.monotonic_ns
    end = int(time.time())

    def feed(ws):
        req = json.loads(ws.recv(timeout=10))
        assert req["params"]["channel"] == "instrument"
        pair = dict(symbol=SYMBOL, price_precision=1, qty_precision=4, status="online")
        ws.send(
            json.dumps(
                dict(channel="instrument", type="snapshot", data=dict(pairs=[pair]))
            )
        )
        ws.send(
            json.dumps(
                dict(
                    method="subscribe",
                    success=True,
                    result=dict(symbol="*", channel="instrument"),
                )
            )
        )
        req = json.loads(ws.recv(timeout=10))
        assert req["params"]["symbol"] == [SYMBOL]
        ws.send(
            json.dumps(
                dict(
                    method="subscribe",
                    success=True,
                    result=dict(symbol=SYMBOL, channel="trade"),
                )
            )
        )
        for k in range(100, 131):
            row = dict(
                symbol=SYMBOL,
                side="buy",
                price=10,
                qty="0.005",
                trade_id=k,
                timestamp=iso(end),
            )
            msg = json.dumps(dict(channel="trade", data=[row]))
            started.put(clock(), timeout=10)
            ws.send(msg)
            if not advance.wait(15):
                return
            advance.clear()
        advance.wait(10)

    dbname = f"bench{rep}"
    docker("exec", db, "createdb", "-U", "postgres", dbname)
    from m11_fixture import connect_fixture
    connect_fixture(db, dbname)
    host = docker("port", db, "5432/tcp")
    usage = {}
    with (
        tempfile.TemporaryDirectory() as root,
        engine(pathlib.Path(root), usage) as (base, router, *_),
        ThreadingHTTPServer(("127.0.0.1", 0), History) as rest,
        serve(feed, "127.0.0.1", 0) as ws,
        dealer(router) as backend,
        zmq.Context.instance().socket(zmq.ROUTER) as front,
    ):
        rest.end = end
        for service in [rest, ws]:
            threading.Thread(target=service.serve_forever, daemon=True).start()
        front.rcvtimeo = 15000
        front.linger = 0
        addr = f"tcp://127.0.0.1:{port()}"
        front.bind(addr)
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(("MARKET_", "KRAKEN_"))
        }
        uri = f"postgresql://postgres:fixture@{host}/{dbname}"
        url = f"http://127.0.0.1:{rest.server_port}"
        env.update(
            KRAKEN_SYNC_DATABASE_URL=uri,
            KRAKEN_LIVE_DATABASE_URL=uri,
            KRAKEN_MDSE_URL=base,
            KRAKEN_CONNECT=addr,
            KRAKEN_SPOT_REST=url,
            KRAKEN_DERIVATIVES_REST=url,
            KRAKEN_CHARTS=url,
            KRAKEN_DERIVATIVES_WS=f"ws://127.0.0.1:{ws.socket.getsockname()[1]}",
            KRAKEN_SYNC_URL=f"http://127.0.0.1:{port()}",
            KRAKEN_LIVE_BIND=f"127.0.0.1:{port()}",
        )

        def sync(*args):
            return subprocess.check_output(
                [BINS / "market-kraken-sync", *args], env=env, text=True, timeout=60
            )

        sync("catalog")
        uid = next(
            x["id"]
            for x in map(json.loads, sync("list").splitlines()[1:])
            if x["market"] == "derivatives"
        )
        sync("set", uid, "true", "true", "0")
        sync("register")
        docker(
            "exec",
            db,
            "psql",
            "-U",
            "postgres",
            "-d",
            dbname,
            "-c",
            f"UPDATE instrument_policy SET history_from={(end - 3600) * 10**9} WHERE id='{uid}'",
        )
        start = clock()
        proc = subprocess.Popen(
            [BINS / "market-kraken-sync", "once"], env=env, stdout=subprocess.DEVNULL
        )
        sync_usage = finish(proc)
        history_us = (clock() - start) // 1000

        def read():
            return call(
                base,
                f"/api/v1/trades/{uid}?from={(end - 3600) * 10**9}&to={(end + 1) * 10**9}&columns=trade_id",
            )["trades"]

        assert len(read()) == 60
        samples = []
        proc = subprocess.Popen([BINS / "market-kraken-live"], env=env)
        try:
            for n in range(31):
                start = started.get(timeout=15)
                route, payload = front.recv_multipart()
                backend.send(payload)
                ack = backend.recv()
                front.send_multipart([route, ack])
                elapsed = clock() - start
                assert json.loads(ack)["inserted"] == 1
                rows = read()
                assert (
                    len(rows) == 61 + n
                    and rows[-1]["trade_id"] == f"derivatives:{100 + n}"
                )
                if n:
                    samples.append([elapsed // 1000, (clock() - start) // 1000])
                advance.set()
            assert len({r["trade_id"] for r in rows}) == 91
        finally:
            proc.terminate()
            live_usage = finish(proc)
            advance.set()
            rest.shutdown()
    print(
        json.dumps(
            dict(
                rep=rep,
                history_us=history_us,
                history_rows=60,
                live=samples,
                sync_usage=sync_usage,
                live_usage=live_usage,
                engine_usage=usage,
            )
        ),
        flush=True,
    )


if __name__ == "__main__":
    db = docker(
        "run",
        "--rm",
        "-d",
        "-p",
        "127.0.0.1::5432",
        "-e",
        "POSTGRES_PASSWORD=fixture",
        "postgres:17-alpine",
    )
    try:
        for _ in range(80):
            if (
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
            ):
                break
            time.sleep(0.25)
        for rep in range(3):
            run(db, rep)
    finally:
        docker("stop", db)
