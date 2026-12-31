"""Measure observable close lag relative to end + allowed lateness."""

import json
import pathlib
import tempfile
import time

from m10_bench import batch, call, dealer, engine

SECOND = 10**9


def run(root):
    with engine(root) as (base, router, *_), dealer(router) as sock:
        api = base + "/api/v1"
        for rep in range(3):
            uid = f"019b2a1c-7f10-7000-8000-{rep:012x}"
            end = time.time_ns() // (60 * SECOND) * (60 * SECOND)
            start = end - 60 * SECOND
            late = (time.time_ns() - end) // SECOND + 5
            call(
                api,
                "/instruments",
                dict(
                    uuid=uid,
                    price_scale=2,
                    quantity_scale=0,
                    candles=dict(
                        mode="hybrid",
                        intervals=["1m", "1h", "4h"],
                        allowed_lateness=f"{late}s",
                    ),
                ),
                201,
            )
            path = f"/candles/{uid}?interval=1m&from={start}&to={end}&source=derived"
            rows = [
                dict(
                    trade_id="probe",
                    price="1",
                    quantity="1",
                    side="buy",
                    exchange_ts=str(end - 1),
                    receive_ts=str(time.time_ns()),
                )
            ]
            sock.send_json(batch(uid, 1, rows, rep))
            assert sock.recv_json()["inserted"] == 1
            assert call(api, path)["items"][0]["state"] == "open"
            due = time.monotonic_ns() + end + late * SECOND - time.time_ns()
            time.sleep(max(0, (due - time.monotonic_ns()) / SECOND))
            while call(api, path)["items"][0]["state"] != "closed":
                assert time.monotonic_ns() - due < 5 * SECOND
                time.sleep(0.005)
            print(
                json.dumps(
                    dict(
                        rep=rep,
                        allowed_lateness_s=late,
                        observable_lag_us=(time.monotonic_ns() - due) // 1000,
                    )
                ),
                flush=True,
            )


if __name__ == "__main__":
    from m11_fixture import database
    with database(), tempfile.TemporaryDirectory() as folder:
        run(pathlib.Path(folder))
