"""Both production adapters, local HTTP/WS Kraken, PostgreSQL and an ACK loss proxy."""

import argparse
import itertools
import json
import os
import pathlib
import subprocess
import tempfile
import threading
import time
from http.server import ThreadingHTTPServer

import zmq
from m10_bench import BINS, OPENER, call, dealer, engine, port
from m10_services_bench import finish
from m10_smoke import Rest, docker, iso
from websockets.sync.server import serve

clock = time.monotonic_ns


def emit(**row):
    print(json.dumps(row, separators=(",", ":")), flush=True)


def metrics(base):
    with OPENER.open(base + "/metrics", timeout=5) as r:
        return {
            k: int(v)
            for line in r.read(131072).decode().splitlines()
            if line.startswith(("kraken_", "mdse_events_", "mdse_managed_memory_bytes"))
            for k, v in [line.split()]
        }


class Fixture(Rest):
    def do_GET(self):
        if self.path == "/instruments":
            data = dict(
                result="success",
                instruments=[
                    dict(
                        symbol=f"PF_TEST{i}",
                        base="BTC",
                        quote="USD",
                        contractSize=1,
                        contractValueTradePrecision=0,
                        tickSize=1,
                        tradeable=True,
                        openingDate="2025-01-01",
                        isin=f"test{i}",
                    )
                    for i in range(100)
                ],
            )
        elif self.path.startswith("/history?"):
            if self.server.fail:
                self.server.fail = False
                self.connection.close()
                return
            if self.server.barrier is not None:
                self.server.barrier.wait(timeout=10)
            data = dict(history=self.server.rows)
        else:
            return super().do_GET()
        body = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def run(db, mode, root):
    name = f"pool{mode}"
    docker("exec", db, "createdb", "-U", "postgres", name)
    from m11_fixture import connect_fixture
    connect_fixture(db, name)

    def sql(stmt):
        return docker("exec", db, "psql", "-U", "postgres", "-d", name, "-Atqc", stmt)

    uri = f"postgresql://postgres:fixture@{docker('port', db, '5432/tcp')}/{name}"
    stamp = int(time.time()) - 2
    tick = stamp * 10**9
    start = tick // 14400000000000 * 14400000000000
    symbols = [f"PF_TEST{i}" for i in range(100)]
    subs = set()
    sockets = []

    def feed(sock):
        sockets.append(sock)
        for msg in sock:
            req = json.loads(msg)
            p = req["params"]
            if p["channel"] == "instrument":
                pairs = [
                    dict(symbol=s, price_precision=0, qty_precision=0, status="online")
                    for s in symbols
                ]
                sock.send(
                    json.dumps(
                        dict(
                            channel="instrument",
                            type="snapshot",
                            data=dict(pairs=pairs),
                        )
                    )
                )
                sym = "*"
            else:
                sym = p["symbol"][0]
                assert sym not in subs
                subs.add(sym)
            sock.send(
                json.dumps(
                    dict(
                        method="subscribe",
                        success=True,
                        result=dict(symbol=sym, channel=p["channel"]),
                    )
                )
            )

    usage = {}
    expected = {s: set() for s in symbols}
    with (
        engine(root, usage) as (base, router, slow, count, _),
        ThreadingHTTPServer(("127.0.0.1", 0), Fixture) as rest,
        serve(feed, "127.0.0.1", 0) as ws,
        dealer(router) as backend,
        zmq.Context.instance().socket(zmq.ROUTER) as front,
    ):
        for service in [rest, ws]:
            threading.Thread(target=service.serve_forever, daemon=True).start()
        front.rcvtimeo = 20000
        front.linger = 0
        addr = f"tcp://127.0.0.1:{port()}"
        front.bind(addr)
        url = f"http://127.0.0.1:{rest.server_port}"
        bind = f"127.0.0.1:{port()}"
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(("MARKET_", "KRAKEN_"))
        }
        env.update(
            KRAKEN_SYNC_DATABASE_URL=uri,
            KRAKEN_LIVE_DATABASE_URL=uri,
            KRAKEN_MDSE_URL=base,
            KRAKEN_CONNECT=addr,
            KRAKEN_SPOT_REST=url,
            KRAKEN_DERIVATIVES_REST=url,
            KRAKEN_DERIVATIVES_WS=f"ws://127.0.0.1:{ws.socket.getsockname()[1]}",
            KRAKEN_SYNC_URL=f"http://127.0.0.1:{port()}",
            KRAKEN_LIVE_BIND=bind,
            KRAKEN_POLICY_SECONDS="1",
            KRAKEN_OVERLAP_SECONDS="3600",
            KRAKEN_ACK_MS="500",
        )

        def sync(*args):
            subprocess.run(
                [BINS / "market-kraken-sync", *args],
                env=env,
                stdout=subprocess.DEVNULL,
                check=True,
                timeout=120,
            )

        sync("catalog")
        keys = dict(
            line.split("|")
            for line in sql(
                "SELECT product,id FROM instruments WHERE market='derivatives'"
            ).splitlines()
        )
        ids = {s: keys[f"test{i}"] for i, s in enumerate(symbols)}
        settings = (
            "mode='derived',intervals=ARRAY['1m','1h','4h']"
            if mode
            else "mode='off',intervals=ARRAY[]::text[]"
        )
        sql(
            f"UPDATE instrument_policy SET {settings} WHERE id IN (SELECT id FROM instruments WHERE market='derivatives')"
        )
        live = subprocess.Popen([BINS / "market-kraken-live"], env=env)
        seq = itertools.count(1000, 1000)
        carry = 0
        api = base + "/api/v1"

        def read(api, s, a, b):
            path = f"/trades/{ids[s]}?from={a}&to={b}&limit=1000&columns=trade_id"
            page = call(api, path)
            found = []
            while True:
                found.extend(t["trade_id"] for t in page["trades"])
                if not page.get("next_cursor"):
                    break
                page = call(api, path + "&cursor=" + page["next_cursor"])
            assert len(found) == len(set(found))
            return set(found)

        try:
            last = 0
            received = 0
            for n in (1, 10, 100):
                active = symbols[:n]
                sql(
                    "UPDATE instrument_policy SET live_enabled=true,sync_enabled=true WHERE id IN ("
                    + ",".join("'" + ids[s] + "'" for s in active)
                    + ")"
                )
                sync("register")
                for _ in range(600):
                    if (
                        len(subs) == n
                        and metrics("http://" + bind)["kraken_active"] == n
                    ):
                        break
                    time.sleep(0.05)
                else:
                    raise TimeoutError(subs)
                cases = list(
                    itertools.product(
                        ("base", "slow", "repeat", "loss"),
                        (1, 64, 256),
                        ("live", "history", "both"),
                        range(3),
                    )
                )
                warm = [("warm", 1, "both", 0) for _ in range(n - last)]
                for j, (fault, size, path, rep) in enumerate(warm + cases):
                    s = active[(last + j) % n]
                    slow.set() if fault == "slow" else slow.clear()
                    k = next(seq)
                    when = iso(stamp).replace("Z", f".{k:09}Z")
                    amount = 0
                    if fault == "repeat":
                        carry += size
                        amount = min(size - 1, carry // 100)
                        carry -= amount * 100
                    nums = list(range(k, k + size - amount)) + [k] * amount
                    # The parallel paths overlap by one execution.
                    hist = (
                        [x + size - 1 - amount for x in nums]
                        if path == "both"
                        else nums
                    )
                    rest.rows = [
                        dict(sequence_id=x, time=when, price=10, size=1, side="buy")
                        for x in hist
                    ] + [
                        dict(
                            sequence_id=0,
                            time=iso(stamp - 100000),
                            price=10,
                            size=1,
                            side="buy",
                        )
                    ]
                    rest.fail = fault == "loss" and path == "history"
                    msg = json.dumps(
                        dict(
                            channel="trade",
                            data=[
                                dict(
                                    symbol=s,
                                    side="buy",
                                    price=10,
                                    qty=1,
                                    trade_id=x,
                                    timestamp=when,
                                )
                                for x in nums
                            ],
                        )
                    )
                    # Release the REST page and the WS frame together.
                    rest.barrier = threading.Barrier(2) if path == "both" else None
                    begin = clock()
                    record = {}
                    if path != "live":
                        proc = subprocess.Popen(
                            [BINS / "market-kraken-sync", "once", ids[s]],
                            env=env,
                            stdout=subprocess.DEVNULL,
                        )
                        expected[s].update(f"derivatives:{x}" for x in hist)
                    if path != "history":
                        if rest.barrier is not None:
                            rest.barrier.wait(timeout=10)
                        sockets[-1].send(msg)
                        route, data = front.recv_multipart()
                        backend.send(data)
                        ack = backend.recv()
                        if fault == "loss":
                            route, again = front.recv_multipart()
                            assert data == again
                            backend.send(again)
                            ack = backend.recv()
                        sent = clock()
                        front.send_multipart([route, ack])
                        assert json.loads(ack)["status"] == "ok"
                        live_ids = {f"derivatives:{x}" for x in nums}
                        expected[s].update(live_ids)
                        assert live_ids <= read(api, s, tick + k, tick + k + 1)
                        elapsed = (clock() - sent) // 1000
                        m = metrics("http://" + bind)
                        received += size
                        for _ in range(100):
                            if m["kraken_received"] == received:
                                break
                            time.sleep(0.005)
                            m = metrics("http://" + bind)
                        assert m["kraken_received"] == received
                        record.update(
                            ws_ack_us=m["kraken_ws_ack_us"],
                            read_upper_us=m["kraken_ws_ack_us"] + elapsed,
                        )
                    else:
                        sockets[-1].send('{"channel":"heartbeat"}')
                    if path != "live":
                        record["sync"] = finish(proc)
                    duration = (clock() - begin) // 1000
                    if fault != "warm":
                        emit(
                            mode=mode,
                            n=n,
                            fault=fault,
                            size=size,
                            path=path,
                            rep=rep,
                            us=duration,
                            new=len(set(hist + nums))
                            if path == "both"
                            else len(set(nums)),
                            **record,
                        )
                last = n
            slow.clear()
            for _ in range(600):
                m = metrics(base)
                if not m["mdse_events_pending"] and count[0] == sum(
                    v for k, v in m.items() if k.startswith("mdse_events_sent_total")
                ):
                    break
                time.sleep(0.05)
            else:
                raise TimeoutError("drain")
            stats = call(api, "/storage/ingest/stats")
            assert sum(map(len, expected.values())) == int(stats["accepted"])
            emit(
                mode=mode,
                stats=stats,
                metrics=m,
                live=metrics("http://" + bind),
                events=count[0],
            )
        finally:
            live.terminate()
            live_usage = finish(live)
            rest.shutdown()
    with engine(root) as (base, _, _, _, restart):
        for s in symbols:
            assert read(base + "/api/v1", s, tick, tick + 1000000000) == expected[s], s
            if mode:
                rows = call(
                    base,
                    f"/api/v1/candles/{ids[s]}?interval=4h&from={start}&to={start + 14400000000000}&source=derived",
                )["items"]
                assert int(rows[0]["volume"]) == len(expected[s])
        emit(
            mode=mode,
            usage=usage,
            live_usage=live_usage,
            restart=restart,
            bytes=sum(p.stat().st_size for p in root.rglob("*") if p.is_file()),
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode",
        type=int,
        choices=(0, 1),
        help="Run just one independent aggregation mode",
    )
    args = parser.parse_args()
    db = docker(
        "run",
        "--rm",
        "-d",
        "--tmpfs",
        "/var/lib/postgresql/data:rw,size=256m",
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
        for mode in (0, 1) if args.mode is None else (args.mode,):
            with tempfile.TemporaryDirectory() as tmp:
                run(db, mode, pathlib.Path(tmp))
    finally:
        docker("stop", db)
