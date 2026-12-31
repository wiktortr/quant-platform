"""Measure isolated catalog publication and compare indexed and source lookup."""

import argparse
import concurrent.futures
import json
import tempfile
import time
from pathlib import Path

from m11_bench import database, engine, request, seed, sql


def measure(size):
    with database() as db, tempfile.TemporaryDirectory() as tmp:
        seed(db, size)
        plans = {}
        ids = []
        for relation in ("search_source", "instrument_search"):
            query = (
                f"SELECT listing_id FROM catalog.{relation} WHERE symbol='X00000001'"
            )
            ids.append(sql(db, query))
            plans[relation] = json.loads(
                sql(db, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query)
            )
        assert ids[0] and ids[0] == ids[1]
        index_bytes = int(
            sql(db, "SELECT pg_indexes_size('catalog.instrument_search')")
        )
        with engine(Path(tmp)) as (base, *_):

            def lookup():
                start = time.monotonic_ns()
                page = request(base, "catalog/search?q=X00000001&limit=1")
                return [(time.monotonic_ns() - start) // 1000, page["items"][0]["name"]]

            before = lookup()[1]
            start = time.monotonic()
            changed = int(
                sql(
                    db,
                    f"""WITH chosen AS (
                SELECT id FROM catalog.instruments ORDER BY id LIMIT {size // 100}
            ), changed AS (
                UPDATE catalog.instruments SET name='Updated '||name
                WHERE id IN (SELECT id FROM chosen) RETURNING id
            ) SELECT count(*) FROM changed""",
                )
            )
            assert changed == size // 100
            update_s = time.monotonic() - start
            samples = []
            with concurrent.futures.ThreadPoolExecutor(1) as pool:
                start = time.monotonic()
                rebuild = pool.submit(sql, db, "SELECT catalog.reindex_feed(1)")
                while not rebuild.done() and len(samples) < 10000:
                    samples.append(lookup())
                rebuild.result()
                rebuild_s = time.monotonic() - start
            after = lookup()
            assert after[1] == "Updated " + before
            assert all(name in (before, after[1]) for _, name in samples)
            return {
                "size": size,
                "changed": changed,
                "update_s": update_s,
                "rebuild_s": rebuild_s,
                "index_bytes": index_bytes,
                "plans": plans,
                "concurrent_reads": samples,
                "after": after,
            }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--size", type=int, default=10000)
    args = parser.parse_args()
    if not 100 <= args.size <= 5000000:
        parser.error("size must be between 100 and 5000000")
    print(json.dumps(measure(args.size)))
