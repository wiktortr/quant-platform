"""Loopback MDSE transport benchmark. Requires release binaries and pyzmq."""

import concurrent.futures
import contextlib
import itertools
import json
import os
import pathlib
import subprocess
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request

import zmq
from m9_smoke import BINS, OPENER, port


def call(base, path, body=None, status=200):
    req = Request(
        base + path,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        resp = OPENER.open(req, timeout=60)
    except HTTPError as exc:
        resp = exc
    with resp:
        data = json.loads(resp.read(8388608))
        assert resp.status == status, (path, resp.status, data)
        return data


@contextlib.contextmanager
def engine(root, usage=None, endpoints=None):
    push, router = [f"tcp://127.0.0.1:{port()}" for _ in range(2)]
    host = port()
    if endpoints:
        host, router = endpoints
    base = f"http://127.0.0.1:{host}"
    env = {
        k: v for k, v in os.environ.items() if not k.startswith(("MARKET_", "KRAKEN_"))
    }
    env.update(
        MARKET__EVENTS__ZEROMQ__BIND=push,
        MARKET__INGEST__ENABLED="true",
        MARKET__INGEST__BIND=router,
        MARKET__SERVER__PORT=str(host),
        MARKET__STORAGE__DATA_DIR=str(root / "data"),
        MARKET__STORAGE__MEMORY_BUDGET_MB="2048",
        MARKET__DATASETS__TRADES__BUFFER__MAX_SIZE_MB="1",
        MARKET__STORAGE__SHUTDOWN_TIMEOUT="10m",
        MARKET__DATASETS__TRADES__RETENTION__ENABLED="false",
        MARKET__DATASETS__TRADES__BUFFER__FLUSH_INTERVAL="1h",
    )
    done, slow = threading.Event(), threading.Event()
    count = [0]

    def drain():
        with zmq.Context.instance().socket(zmq.PULL) as s:
            s.connect(push)
            while not done.is_set():
                if s.poll(50):
                    s.recv()
                    count[0] += 1
                    if slow.is_set() and count[0] % 64 == 0:
                        time.sleep(0.002)

    worker = threading.Thread(target=drain)
    worker.start()
    start = time.monotonic()
    proc = subprocess.Popen(
        [BINS / "market-data-server"], env=env, stdout=subprocess.DEVNULL
    )
    try:
        for _ in range(3000):
            assert proc.poll() is None, "engine failed"
            try:
                call(base, "/health/ready")
                break
            except (URLError, AssertionError):
                time.sleep(0.02)
        else:
            raise TimeoutError("engine")
        yield base, router, slow, count, time.monotonic() - start
    finally:
        proc.terminate()
        try:
            if usage is not None and proc.returncode is None:
                _, status, r = os.wait4(proc.pid, 0)
                proc.returncode = os.waitstatus_to_exitcode(status)
                usage.update(user=r.ru_utime, system=r.ru_stime, rss=r.ru_maxrss)
            assert proc.wait(timeout=620) == 0
        finally:
            done.set()
            worker.join()


def dealer(router):
    s = zmq.Context.instance().socket(zmq.DEALER)
    s.linger, s.rcvtimeo, s.sndtimeo = 0, 30000, 30000
    s.connect(router)
    return s


def batch(uid, rev, rows, key):
    return dict(
        schema_version=1,
        operation="ingest.trades",
        batch_id=str(key),
        instrument_id=uid,
        price_scale=2,
        quantity_scale=0,
        settings_revision=rev,
        trades=rows,
    )


def run(root, rev, pool):
    ids = [f"019b2a1c-7f10-7000-8000-{i:012x}" for i in range(100)]
    clock = time.monotonic_ns
    counter = itertools.count()
    ts = time.time_ns()
    totals = dict.fromkeys(ids, 0)
    usage = {}
    expected_ids = {uid: set() for uid in ids}
    with engine(root, usage) as (base, router, slow, events, startup):
        api = base + "/api/v1"
        repeated = 0
        guard = threading.Lock()

        def send(uid, size, transport, fault):
            nonlocal repeated
            key = next(counter)
            t = str(ts + key)
            rows = [
                dict(
                    trade_id=f"{key}-{i}",
                    price="123",
                    quantity="1",
                    side="buy",
                    exchange_ts=t,
                    receive_ts=t,
                )
                for i in range(size)
            ]
            repeats = 0
            if fault == "repeat" and transport != "legacy":
                with guard:
                    repeated += size
                    repeats = min(size - 1, repeated // 100)
                    repeated -= 100 * repeats
                if repeats:
                    rows[-repeats:] = [rows[0]] * repeats
            b = batch(uid, rev, rows, key)
            start = clock()
            if transport == "legacy":
                call(api, "/trades", dict(instrument_id=uid, trades=rows))
            else:
                if transport == "zmq":
                    with dealer(router) as s:
                        s.send_json(b)
                        ack = s.recv_json()
                    if fault == "reconnect":
                        with dealer(router) as s:
                            s.send_json(b)
                            assert s.recv_json()["duplicates"] == size
                else:
                    ack = call(api, "/ingest/trades", b)
                assert ack["inserted"] == size - repeats, ack
            elapsed = clock() - start
            data = call(
                api,
                f"/trades/{uid}?from={t}&to={int(t) + 1}&limit=256&columns=trade_id",
            )
            assert sorted(x["trade_id"] for x in data["trades"]) == sorted(
                set(x["trade_id"] for x in rows)
            )
            visible = (clock() - start) // 1000
            with guard:
                expected_ids[uid].update(x["trade_id"] for x in rows)
            return [elapsed // 1000, visible, size - repeats]

        for n in (1, 10, 100):
            for uid in ids[:n]:
                if totals[uid]:
                    continue
                meta = dict(uuid=uid, price_scale=2, quantity_scale=0)
                if rev:
                    meta["candles"] = dict(
                        mode="hybrid",
                        intervals=["1m", "1h", "4h"],
                        allowed_lateness="5s",
                    )
                call(api, "/instruments", meta, 201)
                send(uid, 1, "zmq", "warmup")
                totals[uid] += 1
            for fault, size, path, rep in itertools.product(
                ("base", "repeat", "slow", "reconnect"),
                (1, 64, 256),
                ("legacy", "rest", "zmq", "both"),
                range(3),
            ):
                if fault == "reconnect" and path not in ("both", "zmq"):
                    continue
                slow.set() if fault == "slow" else slow.clear()
                jobs = []
                start = clock()
                for route in ["zmq", "rest"] if path == "both" else [path]:
                    uid = ids[sum(totals.values()) % n]
                    jobs.append((uid, pool.submit(send, uid, size, route, fault)))
                    totals[uid] += size
                result = [j.result() for _, j in jobs]
                for (uid, _), v in zip(jobs, result):
                    totals[uid] -= size - v[2]
                print(
                    json.dumps(
                        dict(
                            mode=rev,
                            n=n,
                            fault=fault,
                            size=size,
                            path=path,
                            rep=rep,
                            us=(clock() - start) // 1000,
                            samples=result,
                        )
                    ),
                    flush=True,
                )
        slow.clear()
        for _ in range(1200):
            with OPENER.open(base + "/metrics", timeout=5) as resp:
                m = {
                    x.split()[0]: int(x.split()[1])
                    for x in resp.read(1048576).decode().splitlines()
                    if x.startswith(("mdse_managed_memory_bytes", "mdse_events_"))
                }
            if not m["mdse_events_pending"] and events[0] == sum(
                v for k, v in m.items() if k.startswith("mdse_events_sent_total")
            ):
                break
            time.sleep(0.05)
        else:
            raise TimeoutError("undrained events")
        assert m['mdse_events_sent_total{event="trade.accepted"}'] == sum(
            totals.values()
        )
        print(
            json.dumps(
                dict(
                    mode=rev,
                    metrics=m,
                    startup=startup,
                    stats=call(api, "/storage/ingest/stats"),
                    events=events[0],
                    expected=sum(totals.values()),
                )
            ),
            flush=True,
        )
    with engine(root) as (base, _, _, _, restart):
        for uid, expected in totals.items():
            data = call(
                base,
                f"/api/v1/trades/{uid}?from={ts}&to={ts + 10000000}&limit=1000&columns=trade_id",
            )
            actual = set()
            while True:
                for row in data["trades"]:
                    assert row["trade_id"] not in actual
                    actual.add(row["trade_id"])
                if not data.get("next_cursor"):
                    break
                data = call(
                    base,
                    f"/api/v1/trades/{uid}?from={ts}&to={ts + 10000000}&limit=1000&columns=trade_id&cursor={data['next_cursor']}",
                )
            assert actual == expected_ids[uid] and len(actual) == expected
            if rev:
                window = 14400000000000
                start = ts // window * window
                items = call(
                    base,
                    f"/api/v1/candles/{uid}?interval=4h&from={start}&to={start + window}&source=derived",
                )["items"]
                assert int(items[0]["volume"]) == expected, uid
        print(
            json.dumps(
                dict(
                    mode=rev,
                    usage=usage,
                    restart=restart,
                    bytes=sum(p.stat().st_size for p in root.rglob("*") if p.is_file()),
                )
            ),
            flush=True,
        )


if __name__ == "__main__":
    from m11_fixture import database
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        for mode in (0, 1):
            with database(), tempfile.TemporaryDirectory() as folder:
                run(pathlib.Path(folder), mode, pool)
