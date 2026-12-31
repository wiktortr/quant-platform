"""Generate deterministic, isolated stock listings and measure real search HTTP requests."""

import argparse, concurrent.futures, json, tempfile, time
from pathlib import Path
from m11_smoke import database, engine, request, sql


def seed(db, size):
    for start in range(1, size + 1, 10000):
        sql(
            db,
            f"""
  BEGIN;
  CREATE TEMP TABLE fixture ON COMMIT DROP AS SELECT n,
    ('019b2a1c-7f10-7000-8000-'||lpad(n::text,12,'0'))::uuid iid,
    ('019b2a1c-7f10-7000-9000-'||lpad(n::text,12,'0'))::uuid lid,
    'X'||lpad(n::text,8,'0') sym FROM generate_series({start},{min(start + 9999, size)}) n;
  INSERT INTO catalog.instruments(id,symbol,name,asset_class_id,instrument_type_id,is_tradable,value_unit,status)
  SELECT iid,sym,'Equity '||md5(n::text),2,2,true,'price','active' FROM fixture;
  INSERT INTO catalog.instrument_listings(id,instrument_id,feed_id,exchange_id,provider_product_id,symbol,exchange_status,catalog_generation)
  SELECT lid,iid,1,1,sym,sym,'online',1 FROM fixture;
  INSERT INTO catalog.instrument_aliases(listing_id,feed_id,alias_type,symbol) SELECT lid,1,'display','alias'||n FROM fixture;
  INSERT INTO catalog.instrument_identifiers(instrument_id,scheme,value) SELECT iid,'ISIN','US'||lpad(n::text,10,'0') FROM fixture;
  COMMIT;""",
        )
    sql(
        db,
        "SELECT catalog.reindex_feed(1); VACUUM ANALYZE catalog.instrument_search; ANALYZE;",
    )


def run(a):
    with database() as db, tempfile.TemporaryDirectory() as tmp:
        t = time.monotonic()
        seed(db, a.size)
        print(
            json.dumps(
                dict(
                    size=a.size,
                    generator_s=time.monotonic() - t,
                    db_bytes=int(
                        sql(db, "SELECT pg_database_size(current_database())")
                    ),
                )
            ),
            flush=True,
        )
        with engine(Path(tmp)) as (base, _, _, _, ready):
            print(json.dumps(dict(ready_s=ready)), flush=True)
            cases = [
                "X00000001",
                "US0000000001",
                "alias1",
                "missingword",
                "X0000000",
                "c4ca4238a0b923820dcc509a6f75849b",
                "c4ca4238a0b923820dcc509a6f75849a",
            ]

            def query(i):
                q = cases[i % len(cases)]
                t = time.perf_counter_ns()
                rows = request(base, "catalog/search?limit=10&q=" + q)["items"]
                elapsed = (time.perf_counter_ns() - t) // 1000
                if q in cases[:3]:
                    assert rows and rows[0]["symbol"] == "X00000001", q
                if q == "missingword":
                    assert not rows
                return [
                    q,
                    elapsed,
                    next(
                        (
                            j + 1
                            for j, r in enumerate(rows)
                            if r["symbol"] == "X00000001"
                        ),
                        None,
                    ),
                ]

            print(
                json.dumps(dict(first=[query(i) for i in range(len(cases))])),
                flush=True,
            )
            for clients in a.clients:
                with concurrent.futures.ThreadPoolExecutor(clients) as pool:
                    for rep in range(a.series):
                        t = time.monotonic()
                        samples = list(pool.map(query, range(a.queries)))
                        times = sorted(r[1] for r in samples)
                        print(
                            json.dumps(
                                dict(
                                    clients=clients,
                                    series=rep,
                                    qps=len(times) / (time.monotonic() - t),
                                    us=[
                                        times[int(len(times) * p)]
                                        for p in (0.5, 0.95, 0.99)
                                    ],
                                    samples=samples,
                                )
                            ),
                            flush=True,
                        )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--size", type=int, default=10000)
    p.add_argument("--queries", type=int, default=1000)
    p.add_argument("--series", type=int, default=1)
    p.add_argument("--clients", type=int, nargs="+", default=[1])
    run(p.parse_args())
