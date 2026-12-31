"""Measure registry restarts and loss of SQL after a verified startup."""

import json, os, subprocess, tempfile, time
from pathlib import Path
from m11_smoke import database, engine, request, sql, UID, OPENER
from m10_bench import batch, dealer


def metrics(base):
    with OPENER.open(base + "/metrics", timeout=5) as r:
        return {
            k: int(v)
            for line in r.read().decode().splitlines()
            if line.startswith(("mdse_metadata", "mdse_registry"))
            for k, v in [line.split()]
        }


def wait(base, expected):
    start = time.monotonic()
    for _ in range(120):
        if metrics(base)["mdse_metadata_up"] == expected:
            return time.monotonic() - start
        time.sleep(0.1)
    raise TimeoutError("metadata health")


def run():
    with database() as db, tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        with engine(root) as (base, *_):
            request(
                base,
                "instruments",
                dict(uuid=UID, price_scale=2, quantity_scale=0),
                201,
            )
        for size in [1, 100, 10000]:
            if size > 1:
                sql(
                    db,
                    f"""
    BEGIN;
    CREATE TEMP TABLE ids ON COMMIT DROP AS SELECT ('019b2a1c-7f10-7000-9000-'||lpad(n::text,12,'0'))::uuid id
      FROM generate_series((SELECT count(*) FROM engine.instrument_registry),{size - 1}) n;
    INSERT INTO engine.instrument_registry(instrument_id,storage_instance_id,price_scale,quantity_scale,applied_revision)
      SELECT ids.id,s.id,2,0,1 FROM ids CROSS JOIN engine.storage_instances s;
    INSERT INTO engine.candle_settings(instrument_id,mode,revision,allowed_lateness_ns) SELECT id,'off',0,5000000000 FROM ids;
    INSERT INTO engine.configuration_history(instrument_id,configuration_type,revision,new_value,operation_id,apply_state)
      SELECT ids.id,'registration',1,jsonb_set(h.new_value,'{{uuid}}',to_jsonb(ids.id)),system.new_id(),'applied'
      FROM ids CROSS JOIN engine.configuration_history h WHERE h.instrument_id='{UID}';
    COMMIT;""",
                )
            usage = {}
            with engine(root, usage) as (base, _, _, _, ready):
                m = metrics(base)
                assert m["mdse_registry_entries"] == size
            print(
                json.dumps(dict(size=size, ready_s=ready, usage=usage, metrics=m)),
                flush=True,
            )
        sql(
            db,
            "CREATE ROLE adapter LOGIN PASSWORD 'fixture'; GRANT USAGE ON SCHEMA engine,system,catalog TO adapter; GRANT SELECT,UPDATE ON ALL TABLES IN SCHEMA engine TO adapter; GRANT SELECT ON ALL TABLES IN SCHEMA system,catalog TO adapter;",
        )
        os.environ["MDSE_DATABASE_URL"] = os.environ["MDSE_DATABASE_URL"].replace(
            "postgres:fixture@", "adapter:fixture@"
        )
        with engine(root) as (base, router, *_):
            sql(
                db,
                "ALTER ROLE adapter NOLOGIN; SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename='adapter';",
            )
            loss = wait(base, 0)
            request(base, "providers", status=503)
            assert request(base, "instruments/" + UID)["price_scale"] == 2
            with OPENER.open(base + "/health/ready") as r:
                assert r.status == 200
            sock = dealer(router)
            try:
                stamp = time.time_ns()
                rows = [
                    dict(
                        trade_id="offline",
                        price="12",
                        quantity="1",
                        exchange_ts=str(stamp),
                        receive_ts=str(stamp),
                        side="buy",
                    )
                ]
                t = time.perf_counter_ns()
                sock.send_json(batch(UID, 0, rows, "offline"))
                ack = sock.recv_json()
                us = (time.perf_counter_ns() - t) // 1000
                assert ack["inserted"] == 1, ack
                assert (
                    len(
                        request(base, f"trades/{UID}?from={stamp}&to={stamp + 1}")[
                            "trades"
                        ]
                    )
                    == 1
                )
            finally:
                sock.close(0)
            sql(db, "ALTER ROLE adapter LOGIN")
            recovery = wait(base, 1)
            assert request(base, "providers")["items"]
            print(
                json.dumps(
                    dict(
                        loss_detected_s=loss, recovery_s=recovery, offline_ingest_us=us
                    )
                ),
                flush=True,
            )


if __name__ == "__main__":
    run()
