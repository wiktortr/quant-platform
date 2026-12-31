"""K05–K07 provider admission, event counts, suffix retry and restart."""

import os
import pathlib
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import zmq
from m9_smoke import UID
from m10_bench import BINS, batch, call, dealer, port
from m10_faults import until


@contextmanager
def server(folder, router, events, host, failed=False):
    env = {k: v for k, v in os.environ.items() if not k.startswith("MARKET_")}
    env.update(
        MARKET__EVENTS__ZEROMQ__BIND=events,
        MARKET__INGEST__ENABLED="true",
        MARKET__INGEST__BIND=router,
        MARKET__SERVER__PORT=str(host),
        MARKET__STORAGE__DATA_DIR=str(folder / "data"),
        MARKET__STORAGE__MAX_ACTIVE_BUFFERS="1",
        MARKET__EVENTS__ZEROMQ__MAX_QUEUE_MESSAGES="8",
        MARKET__DATASETS__TRADES__BUFFER__FLUSH_INTERVAL="1h",
    )
    base = f"http://127.0.0.1:{host}"
    with (folder / "server.log").open("ab") as log:
        proc = subprocess.Popen(
            [BINS / "market-data-server"], env=env, stdout=log, stderr=log
        )
        try:
            until(lambda: call(base, "/health/ready"))
            yield base + "/api/v1"
        finally:
            proc.terminate()
            result = proc.wait(timeout=45)
            assert result == 0 or failed, (folder / "server.log").read_text()[-600:]


def run(root):
    host = port()
    router, events = [f"tcp://127.0.0.1:{port()}" for _ in range(2)]

    def sender(payload):
        with dealer(router) as sock:
            sock.send_json(payload)
            return sock.recv_json()

    def trade(i, ts):
        return dict(
            trade_id=str(i),
            exchange_ts=str(ts),
            receive_ts=str(ts),
            price="10",
            quantity="1",
            side="buy",
        )

    ts = (time.time_ns() // 60000000000 + 1) * 60000000000
    with (
        server(root, router, events, host, True) as api,
        zmq.Context.instance().socket(zmq.PULL) as receiver,
    ):
        receiver.rcvtimeo = 10000
        call(
            api,
            "/instruments",
            dict(
                uuid=UID,
                price_scale=2,
                quantity_scale=0,
                candles=dict(
                    mode="hybrid", intervals=["1m", "1h", "4h"], allowed_lateness="5s"
                ),
            ),
            201,
        )

        def post(b, status=200):
            return call(api, "/ingest/trades", b, status)

        path = f"/trades/{UID}?from={ts}&to={ts + 1}"
        bad = batch(UID, 1, [trade(0, 0)], "expired")
        assert post(bad, 422)["processed"] == 0
        assert sender(bad)["status"] == "rejected"

        def payload(i):
            return batch(UID, 1, [trade(i, ts), trade(i + 1, ts)], i)

        assert post(payload(0))["inserted"] == 2
        assert sender(payload(0))["duplicates"] == 2
        assert post(payload(2), 429)["retryable"]
        assert sender(payload(2))["retryable"]
        assert len(call(api, path)["trades"]) == 2
        receiver.connect(events)

        def drain():
            records = [receiver.recv_json() for _ in range(8)]
            assert sum(r["event"] == "trade.accepted" for r in records) == 2
            assert sum(r["event"] == "candle.aggregated" for r in records) == 6

        drain()
        assert sender(payload(2))["inserted"] == 2
        changed = payload(2)
        changed["trades"][0]["receive_ts"] = str(ts + 1)
        assert post(changed)["duplicates"] == 2
        drain()
        with ThreadPoolExecutor(2) as pool:
            other = pool.submit(sender, payload(4))
            r = post(payload(4))
            assert r["inserted"] + other.result()["inserted"] == 2
        drain()
        assert len(call(api, path)["trades"]) == 6
        for period, width in [("1m", 60), ("1h", 3600), ("4h", 14400)]:
            a = ts // (width * 10**9) * (width * 10**9)
            assert (
                call(
                    api,
                    f"/candles/{UID}?interval={period}&from={a}&to={a + width * 10**9}",
                )["items"][0]["volume"]
                == "6"
            )
        assert not receiver.poll(150)
        # Obstruct tomorrow's partition. The single active slot must seal today's prefix.
        other_id = "019b2a1c-7f10-7000-8000-123456789ab2"
        call(
            api,
            "/instruments",
            dict(uuid=other_id, price_scale=2, quantity_scale=0),
            201,
        )
        tomorrow = ts + 86400000000000
        target = (
            root
            / "data"
            / "datasets"
            / "trades"
            / "layout_v1"
            / other_id
            / time.strftime("%Y-%m-%dT00-00-00Z", time.gmtime(tomorrow // 10**9))
        )
        target.parent.mkdir(exist_ok=True, parents=True)
        target.write_text("fixture")
        partial = batch(
            other_id, 0, [trade(7, ts), trade(7, ts), trade(8, tomorrow)], "partial"
        )
        ack = sender(partial)
        assert [
            ack[k]
            for k in ("status", "processed", "inserted", "duplicates", "error_index")
        ] == ["partial", 2, 1, 1, 2], ack
        assert receiver.recv_json()["event"] == "trade.accepted"
    target.rename(root / "removed-obstruction")
    with (
        server(root, router, events, host) as api,
        zmq.Context.instance().socket(zmq.PULL) as receiver,
    ):
        receiver.connect(events)
        receiver.rcvtimeo = 10000
        assert (
            sender(dict(partial, trades=partial["trades"][2:], batch_id="suffix"))[
                "inserted"
            ]
            == 1
        )
        assert receiver.recv_json()["event"] == "trade.accepted"
        assert sender(partial)["duplicates"] == 3
        assert (
            len(call(api, f"/trades/{other_id}?from={ts}&to={tomorrow + 1}")["trades"])
            == 2
        )
        assert len(call(api, path)["trades"]) == 6
    print("K05–K07 passed", ack)


if __name__ == "__main__":
    from m11_fixture import database
    with database(), tempfile.TemporaryDirectory() as folder:
        run(pathlib.Path(folder))
