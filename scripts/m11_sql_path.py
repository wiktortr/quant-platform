"""Count all engine SQL statements, excluding the observer via separate roles."""

import json
import os
import tempfile
import time
from pathlib import Path

from m10_bench import batch, dealer
from m11_registry import metrics
from m11_smoke import UID, database, engine, request, sql


def main():
    with database(statement_stats=True) as db, tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        with engine(root) as (base, *_):
            request(
                base,
                "instruments",
                {"uuid": UID, "price_scale": 2, "quantity_scale": 0},
                201,
            )
        sql(
            db,
            """CREATE EXTENSION pg_stat_statements;
            CREATE ROLE observed LOGIN PASSWORD 'fixture';
            GRANT USAGE ON SCHEMA engine,system,catalog TO observed;
            GRANT SELECT,UPDATE ON ALL TABLES IN SCHEMA engine TO observed;
            GRANT SELECT ON ALL TABLES IN SCHEMA system,catalog TO observed;""",
        )
        os.environ["MDSE_DATABASE_URL"] = os.environ["MDSE_DATABASE_URL"].replace(
            "postgres:fixture@", "observed:fixture@"
        )
        with engine(root) as (base, router, *_):
            # The first scheduled reconciliation reloads the committed snapshot.
            deadline = time.monotonic() + 15
            while not metrics(base)["mdse_metadata_last_success_ns"]:
                assert time.monotonic() < deadline, "initial reconciliation timeout"
                time.sleep(0.1)
            sql(db, "SELECT pg_stat_statements_reset()")
            sock = dealer(router)
            try:
                for i in range(100):
                    stamp = time.time_ns()
                    row = {
                        "trade_id": str(i),
                        "price": "12",
                        "quantity": "1",
                        "exchange_ts": str(stamp),
                        "receive_ts": str(stamp),
                        "side": "buy",
                    }
                    sock.send_json(batch(UID, 0, [row], i))
                    ack = sock.recv_json()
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
            time.sleep(2.2)
            calls = json.loads(
                sql(
                    db,
                    """SELECT json_object_agg(query,calls) FROM pg_stat_statements
                WHERE userid='observed'::regrole""",
                )
            )
            probes = {
                "SELECT version,checksum FROM system.schema_versions ORDER BY version LIMIT $1",
                "SELECT id::text FROM engine.storage_instances WHERE storage_format_version=$1",
                "SELECT coalesce(max(id),$1) FROM engine.configuration_history",
            }
            assert set(calls) == probes, calls
            assert max(calls.values()) - min(calls.values()) <= 1, calls
            print(
                json.dumps(
                    {
                        "ingest": 100,
                        "reads": 100,
                        "reconciliation": calls,
                        "data_sql": 0,
                    }
                )
            )


if __name__ == "__main__":
    main()
