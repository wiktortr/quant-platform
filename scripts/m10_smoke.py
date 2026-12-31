"""Offline Kraken fixture with disposable PostgreSQL, MDSE and real ZeroMQ."""

import concurrent.futures
import json
import os
import pathlib
import subprocess
import tempfile
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from m10_bench import BINS, batch, call, dealer, engine, port
from websockets.sync.server import serve

NOW = int(time.time()) - 3
SYMBOL = "PF_XBTUSD"
SESSIONS = []
# A closed minute five minutes before the fixture boundary.
WINDOW = NOW // 60 * 60 - 300
EXECUTIONS = {31: (10, "buy"), 32: (14, "sell"), 33: (8, "buy"), 34: (11, "sell")}


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Rest(BaseHTTPRequestHandler):
    broken = False
    first = True
    symbol = SYMBOL
    series = "2025-01-01"
    precision = 4
    overlap = False
    stalled = False
    extra = 0
    close = 10

    def log_message(self, *args):
        pass

    def do_GET(self):
        path = urlparse(self.path)
        q = parse_qs(path.query)
        pair = q.get("pair", [""])[0]
        if path.path == "/AssetPairs":
            data = dict(
                result={
                    f"A{i:02}USD": dict(
                        wsname=f"A{i:02}/USD",
                        pair_decimals=2,
                        lot_decimals=8,
                        status="online",
                    )
                    for i in range(1, 13)
                    if i != 4
                }
            )
            if Rest.broken:
                data["count"] = 12
        elif path.path == "/instruments":
            data = dict(
                result="success",
                instruments=[
                    dict(
                        symbol=Rest.symbol,
                        base="XBT",
                        quote="USD",
                        contractSize=1,
                        contractValueTradePrecision=Rest.precision,
                        tickSize="0.1",
                        tradeable=True,
                        openingDate=Rest.series,
                        isin="fixture",
                    )
                ],
            )
        elif path.path == "/Trades":
            data = dict(
                result={
                    pair: [["1", "0.001", NOW, "b", "m", "", 1]],
                    "last": str(NOW * 10**9),
                }
            )
        elif path.path == "/history":
            if Rest.first:
                Rest.first = False
                self.send_error(429)
                return
            data = dict(
                history=[
                    dict(sequence_id=k, time=iso(t), price=10, size="0.005", side="buy")
                    for k, t in (
                        [(1, NOW)] if Rest.stalled else [(1, NOW), (0, NOW - 90000)]
                    )
                ]
            )
            if Rest.overlap and not Rest.stalled:
                # The provider makes execution 33 available only after reconnect.
                for k in [31, 32, 33] if len(SESSIONS) >= 2 else [31, 32]:
                    price, side = EXECUTIONS[k]
                    data["history"].insert(
                        -1,
                        dict(
                            sequence_id=k,
                            time=iso(WINDOW + k),
                            price=price,
                            size="0.005",
                            side=side,
                        ),
                    )
            for k in range(Rest.extra):
                data["history"].insert(
                    0,
                    dict(
                        sequence_id=10 + k,
                        time=iso(NOW),
                        price=10,
                        size="0.005",
                        side="buy",
                    ),
                )
        elif path.path == "/OHLC":
            step = int(q["interval"][0]) * 60
            data = dict(
                result={pair: [[NOW // step * step, 1, 1, 1, 1, 1, "0.001", 1]]}
            )
        else:
            step = {"1m": 60, "1h": 3600, "4h": 14400}[path.path.split("/")[-1]]
            data = dict(
                candles=[
                    dict(
                        time=NOW // step * step * 1000,
                        open=10,
                        high=10,
                        low=10,
                        close=10,
                        volume="0.005",
                    )
                ]
            )
            if step == 60:
                data["candles"].insert(
                    0,
                    dict(
                        time=(NOW // 60 - 1) * 60000,
                        open=10,
                        high=11,
                        low=10,
                        close=Rest.close,
                        volume="0.005",
                    ),
                )
        body = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def unified(ws):
    for msg in ws:
        req = json.loads(msg)
        p = req["params"]
        assert p["asset_class"] == "derivatives"
        if p["channel"] == "instrument":
            ws.send(
                json.dumps(
                    dict(
                        channel="instrument",
                        type="snapshot",
                        data=dict(
                            pairs=[
                                dict(
                                    symbol=SYMBOL,
                                    price_precision=1,
                                    qty_precision=4,
                                    status="online",
                                )
                            ]
                        ),
                    )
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
            continue
        assert p["symbol"] == [SYMBOL]
        SESSIONS.append(req["method"])
        ws.send(
            json.dumps(
                dict(
                    method=req["method"],
                    success=True,
                    result=dict(symbol=SYMBOL, channel="trade"),
                )
            )
        )
        ws.send(
            json.dumps(
                dict(
                    channel="trade",
                    data=[
                        dict(
                            symbol=SYMBOL,
                            side="buy",
                            price=10,
                            qty="0.005",
                            trade_id=k,
                            timestamp=iso(NOW),
                        )
                        for k in ([1, 2] if req["method"] == "subscribe" else [3])
                    ],
                )
            )
        )
        if req["method"] == "subscribe" and Rest.overlap:
            k = 32 if len(SESSIONS) == 1 else 34
            price, side = EXECUTIONS[k]
            ws.send(
                json.dumps(
                    dict(
                        channel="trade",
                        data=[
                            dict(
                                symbol=SYMBOL,
                                side=side,
                                price=price,
                                qty="0.005",
                                trade_id=k,
                                timestamp=iso(WINDOW + k),
                            )
                        ],
                    )
                )
            )
        if len(SESSIONS) == 1:
            time.sleep(0.2)
            return


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


class Interrupt(BaseHTTPRequestHandler):
    """Stop the CLI on either side of flush while the server stays online."""

    def log_message(self, *args):
        pass

    def forward(self):
        body = None
        if self.command == "POST":
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        flush = self.path.endswith("/storage/flush")
        if not flush or self.server.after:
            data = call(self.server.base, self.path, body)
        if flush:
            self.server.blocked.set()
            self.server.resume.wait(10)
            return
        payload = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = do_POST = forward


def check(folder, db, url, ws, base, router):
    def sql(stmt):
        return docker("exec", db, "psql", "-U", "postgres", "-Atqc", stmt)

    for _ in range(60):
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

    Rest.overlap = True
    host = docker("port", db, "5432/tcp")
    env = {
        k: v for k, v in os.environ.items() if not k.startswith(("MARKET_", "KRAKEN_"))
    }
    env.update(
        KRAKEN_SYNC_DATABASE_URL=f"postgresql://postgres:fixture@{host}/postgres",
        KRAKEN_LIVE_DATABASE_URL=f"postgresql://mdse_live:reader@{host}/postgres",
        KRAKEN_MDSE_URL=base,
        KRAKEN_CONNECT=router,
        KRAKEN_SPOT_REST=url,
        KRAKEN_DERIVATIVES_REST=url,
        KRAKEN_CHARTS=url,
        KRAKEN_DERIVATIVES_WS=ws,
        KRAKEN_POLICY_SECONDS="1",
        KRAKEN_OVERLAP_SECONDS="900",
        KRAKEN_LIVE_BIND=f"127.0.0.1:{port()}",
        KRAKEN_SYNC_BIND=f"127.0.0.1:{port()}",
    )
    env["KRAKEN_SYNC_URL"] = "http://" + env["KRAKEN_SYNC_BIND"]

    def sync(*args, fail=False):
        result = subprocess.run(
            [BINS / "market-kraken-sync", *args],
            env=env,
            timeout=300,
            capture_output=True,
            text=True,
        )
        assert bool(result.returncode) == fail, (args, result.stdout, result.stderr)
        return result.stdout

    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        list(pool.map(sync, ["catalog", "catalog"]))
    assert sql("SELECT count(*) FROM instruments") == "12"
    assert sql("SELECT has_table_privilege('mdse_live','instruments','SELECT')") == "f"
    Rest.broken = True
    sync("catalog", fail=True)
    Rest.broken = False
    assert sql("SELECT count(*) FROM instruments WHERE status='online'") == "12"
    sql(
        "UPDATE catalog.assets SET ranking_id=kraken_key,kind_id=1,sub_kind_id=CASE WHEN kraken_key='A02' THEN (SELECT id FROM catalog.asset_sub_kinds WHERE code='stablecoin') END"
    )
    ranking = folder / "ranking.csv"
    example = pathlib.Path("docs/kraken-m10/ranking.csv").read_text()
    ranking.write_text(example.replace("2026-12-17T00:00:00Z", iso(NOW)))
    expired = folder / "expired.csv"
    expired.write_text(example.replace("2026-12-17T00:00:00Z", iso(NOW - 86401)))
    sync("apply", expired, "0", fail=True)
    incomplete = folder / "short.csv"
    incomplete.write_text("\n".join(ranking.read_text().splitlines()[:-1]))
    sync("apply", incomplete, "0", fail=True)
    preview=json.loads(sync("preview", ranking, "0"))
    body=dict(csv=ranking.read_text(),expected_revision=0)
    assert call(base,"/api/v1/collection/selections/preview",body)==preview
    assert [r["external_asset_id"] for r in preview["items"] if r["selected"]]==[f"A{i:02}" for i in [1,3,5,6,7,8,9,10,11,12]]
    assert sql("SELECT count(*) FROM instrument_policy WHERE live_enabled OR sync_enabled")=="0"
    call(base,"/api/v1/collection/selections/apply",dict(body,preview_id="stale"),409)
    applied=call(base,"/api/v1/collection/selections/apply",dict(body,preview_id=preview["preview_id"]))
    assert applied["revision"]==1
    assert sql("SELECT count(*) FROM collection.selection_items WHERE selected")=="10"
    assert sql("SELECT count(*) FROM instrument_policy WHERE live_enabled AND sync_enabled")=="10"
    sync("apply", ranking, "0", fail=True)
    sync("apply", ranking, "1")
    assert sql("SELECT revision FROM control") == "1"
    # Simulate interruption between successful MDSE registration and marking ready.
    pending = sql(
        "SELECT id FROM instrument_policy WHERE sync_enabled ORDER BY id LIMIT 1"
    )
    call(
        base,
        "/api/v1/instruments",
        dict(
            uuid=pending,
            price_scale=2,
            quantity_scale=8,
            candles=dict(
                mode="hybrid", intervals=["1m", "1h", "4h"], allowed_lateness="5s"
            ),
        ),
        201,
    )
    sync("register")
    assert (
        sql("SELECT registration FROM instruments WHERE id='" + pending + "'")
        == "ready"
    )
    assert (
        sql(
            "SELECT count(*) FROM subscriptions WHERE sync AND NOT live AND spot_live_unavailable"
        )
        == "10"
    )
    uid = sql("SELECT id FROM instruments WHERE market='derivatives'")
    sync("set", uid, "true", "true", "1")
    existing = "019b2a1c-7f10-7000-8000-123456789ab1"
    call(
        base,
        "/api/v1/instruments",
        dict(uuid=existing, price_scale=2, quantity_scale=8),
        201,
    )
    sync("bind", sql("SELECT id FROM instruments WHERE base='A02'"), existing, "2")
    assert (
        sql("SELECT count(*) FROM instrument_aliases WHERE id='" + existing + "'")
        == "2"
    )
    sync("once")
    assert (
        sql(
            "SELECT count(*) FROM sync_progress WHERE state='unverified' AND dataset='trades'"
        )
        == "11"
    )
    assert (
        sql(
            "SELECT count(*) FROM sync_progress WHERE state='unverified' AND dataset='direct'"
        )
        == "33"
    )
    api = base + "/api/v1"
    query = f"/trades/{uid}?from={NOW * 10**9}&to={(NOW + 1) * 10**9}"
    assert len(call(api, query)["trades"]) == 1
    daemon = subprocess.Popen([BINS / "market-kraken-sync"], env=env)
    live = subprocess.Popen([BINS / "market-kraken-live"], env=env)
    try:
        for _ in range(300):
            if len(SESSIONS) >= 2 and len(call(api, query)["trades"]) == 2:
                break
            time.sleep(0.1)
        assert SESSIONS == ["subscribe"] * 2, SESSIONS
        assert sql("SELECT count(*) FROM sync_gaps WHERE reason='disconnect'") == "1"
        sync("set", uid, "false", "true", "3")
        time.sleep(2.5)
        assert SESSIONS[-1] == "unsubscribe", SESSIONS
        assert len(call(api, query)["trades"]) == 2
    finally:
        live.terminate()
        live.wait(timeout=20)
        daemon.terminate()
        daemon.wait(timeout=30)
    t = str(NOW * 10**9)
    rows = [
        dict(
            trade_id="lost",
            exchange_ts=t,
            receive_ts=t,
            side="sell",
            price="1",
            quantity="1",
        )
    ]
    b = dict(batch(uid, 1, rows, "retry"), price_scale=1, quantity_scale=4)
    with dealer(router) as s:
        s.send(b"bad")
        assert s.recv_json()["status"] == "rejected"
        s.send_json(b)
        assert s.poll(30000)
    with dealer(router) as s:
        s.send_json(b)
        assert s.recv_json()["duplicates"] == 1

    def ingest(status, **kwargs):
        return call(api, "/ingest/trades", dict(b, **kwargs), status)

    assert ingest(200, batch_id="new")["duplicates"] == 1
    ingest(400, schema_version=2)
    ingest(409, price_scale=2)
    ingest(409, settings_revision=2)
    ingest(409, trades=[dict(rows[0], price="2")])
    ingest(413, trades=rows * 257)
    ingest(404, instrument_id="019b2a1c-7f10-7000-8000-123456789abc")
    assert len(call(api, query)["trades"]) == 3
    # Test all policy combinations without a background reconciler.
    sync("set", uid, "true", "false", "4")
    assert sql("SELECT count(*) FROM subscriptions WHERE live AND NOT sync") == "1"
    sync("set", uid, "false", "false", "5")
    assert sql("SELECT count(*) FROM subscriptions WHERE live") == "0"
    sql(
        "UPDATE instrument_policy SET sync_enabled=false,live_enabled=false WHERE id<>'"
        + uid
        + "'"
    )
    sync("set", uid, "false", "true", "6")
    Rest.stalled = True
    sync("once", fail=True)
    assert (
        sql("SELECT count(*) FROM sync_gaps WHERE reason='unverified_history'") == "1"
    )
    Rest.stalled = False
    sync("once")
    assert len(call(api, query)["trades"]) == 3
    old_start = (NOW // 60 - 1) * 60000000000
    direct = f"/candles/{uid}?interval=1m&from={old_start}&to={old_start + 60000000000}&source=direct"
    assert call(api, direct)["items"][0]["revision"] == 1
    Rest.close = 11
    for after in (False, True):
        Rest.extra += 1
        mark = sql(
            "SELECT verified_to FROM sync_progress WHERE id='"
            + uid
            + "' AND dataset='trades'"
        )
        with ThreadingHTTPServer(("127.0.0.1", 0), Interrupt) as proxy:
            proxy.blocked, proxy.resume = threading.Event(), threading.Event()
            proxy.base, proxy.after = base, after
            threading.Thread(target=proxy.serve_forever, daemon=True).start()
            proc = subprocess.Popen(
                [BINS / "market-kraken-sync", "once"],
                env=dict(env, KRAKEN_MDSE_URL=f"http://127.0.0.1:{proxy.server_port}"),
            )
            try:
                assert proxy.blocked.wait(40)
            finally:
                proc.kill()
                proc.wait(timeout=10)
                proxy.resume.set()
                proxy.shutdown()
        assert mark == sql(
            "SELECT verified_to FROM sync_progress WHERE id='"
            + uid
            + "' AND dataset='trades'"
        )
        sync("once")
        assert len(call(api, query)["trades"]) == 3 + Rest.extra
        assert call(api, direct)["items"][0]["revision"] == 2
    # Independent evidence for one complete, closed minute. A stale input
    # revision cannot authorize the rebuild, even if direct is available.
    before = call(api, direct)["items"][0]

    def revision():
        return str(call(api, f"/storage/trades/{uid}/stats")["input_revision"])

    previous = revision()
    evidence = [
        dict(
            rows[0],
            trade_id=f"repair-{idx}",
            exchange_ts=str(old_start + idx),
            side="buy",
            quantity="25",
            price=str(100 + 10 * idx),
        )
        for idx in (0, 1)
    ]
    assert ingest(200, trades=evidence, batch_id="repair")["inserted"] == 2
    bounds = (uid, str(old_start), str(old_start + 60000000000), "1m")
    sync("confirm", *bounds, previous, "old-proof", fail=True)
    data = call(api, f"/trades/{uid}?from={bounds[1]}&to={bounds[2]}")["trades"]
    assert [row["trade_id"] for row in data] == ["repair-0", "repair-1"]
    sync("confirm", *bounds, revision(), "two-verified-executions")
    assert before == call(api, direct)["items"][0]
    candle = call(api, direct.replace("source=direct", "source=derived&strict=true"))[
        "items"
    ][0]
    assert [
        candle[k]
        for k in ("open", "high", "low", "close", "volume", "trade_count", "coverage")
    ] == ["100", "110", "100", "110", "50", "2", "complete"], candle
    assert candle["by_type"]["unknown"]["buy_volume"] == "50"
    # K13. ID 32 arrived twice and 33 was absent from live.
    lo, hi = str(WINDOW * 10**9), str((WINDOW + 60) * 10**9)
    union = call(api, f"/trades/{uid}?from={lo}&to={hi}")["trades"]
    assert [r["trade_id"] for r in union] == [f"derivatives:{k}" for k in EXECUTIONS], (
        union
    )
    sync("confirm", uid, lo, hi, "1m", revision(), "verified-union")
    repaired = call(
        api, f"/candles/{uid}?interval=1m&from={lo}&to={hi}&source=derived&strict=true"
    )["items"][0]
    assert [
        repaired[k]
        for k in (
            "open",
            "high",
            "low",
            "close",
            "volume",
            "trade_count",
            "delta_volume",
        )
    ] == ["100", "140", "80", "110", "200", "4", "0"], repaired
    assert repaired["by_type"]["unknown"] == dict(
        volume="200",
        trade_count="4",
        buy_volume="100",
        sell_volume="100",
        unknown_volume="0",
        buy_count="2",
        sell_count="2",
        unknown_count="0",
    )
    Rest.symbol = "PF_NEW"
    sync("catalog")
    assert sql("SELECT id FROM instrument_aliases WHERE symbol='PF_NEW' LIMIT 1") == uid
    Rest.precision = 5
    sync("catalog")
    assert (
        sql("SELECT registration FROM instruments WHERE id='" + uid + "'") == "conflict"
    )
    Rest.series = "2026-01-01"
    sync("catalog")
    assert (
        sql(
            "SELECT id FROM instrument_aliases WHERE symbol='PF_NEW' AND valid_until IS NULL LIMIT 1"
        )
        != uid
    )
    print("Kraken fixture passed", call(api, "/storage/ingest/stats"))


if __name__ == "__main__":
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
        from m11_fixture import connect_fixture
        connect_fixture(db,reader=True)
        with (
            tempfile.TemporaryDirectory() as root,
            engine(pathlib.Path(root)) as (base, router, *_),
            ThreadingHTTPServer(("127.0.0.1", 0), Rest) as rest,
            serve(unified, "127.0.0.1", 0) as ws,
        ):
            for server in [ws, rest]:
                threading.Thread(target=server.serve_forever, daemon=True).start()
            check(
                pathlib.Path(root),
                db,
                f"http://127.0.0.1:{rest.server_port}",
                f"ws://127.0.0.1:{ws.socket.getsockname()[1]}",
                base,
                router,
            )
    finally:
        docker("stop", db)
