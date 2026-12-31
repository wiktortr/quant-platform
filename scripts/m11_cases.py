"""Per-case REST samples for a deterministic 90% stock / 10% option catalog."""

import argparse
import concurrent.futures
import json
import tempfile
import time
from pathlib import Path
from urllib.parse import urlencode

from m11_bench import database, engine, request, seed, sql


def extend(db):
    sql(
        db,
        """
    BEGIN;
    INSERT INTO catalog.assets(id,code,name,asset_class_id,kind_id)
    VALUES(system.new_id(),'USD','US dollar',4,2);
    CREATE TEMP TABLE opts ON COMMIT DROP AS
      SELECT id, right(symbol,8)::int AS n FROM catalog.instruments
      WHERE right(symbol,1)='0';
    UPDATE catalog.instruments SET instrument_type_id=(SELECT id FROM catalog.instrument_types WHERE code='OPTION')
      WHERE id IN (SELECT id FROM opts);
    INSERT INTO catalog.derivative_details(instrument_id,underlying_instrument_id,expiration_at,contract_size,contract_unit)
      SELECT id,'019b2a1c-7f10-7000-8000-000000000001','2030-01-01T00:00:00Z',100,'shares' FROM opts;
    INSERT INTO catalog.option_details(instrument_id,option_type,strike_price,strike_currency_id,exercise_style)
      SELECT id,'call',n/10,(SELECT id FROM catalog.assets WHERE code='USD'),'european' FROM opts;
    UPDATE catalog.instrument_listings SET symbol='COMMON' WHERE right(symbol,2)='01' AND symbol<>'X00000001';
    COMMIT;
    SELECT catalog.reindex_feed(1);
    VACUUM ANALYZE catalog.instrument_search;
    ANALYZE;
    """,
    )


def run(args):
    with database() as db, tempfile.TemporaryDirectory() as tmp:
        seed(db, args.size)
        extend(db)
        with engine(Path(tmp)) as (base, *_):
            cases = {
                "symbol": "q=X00000001",
                "isin": "q=US0000000001",
                "alias": "q=alias1",
                "miss": "q=missingword",
                "prefix": "q=X0000000",
                "text": "q=c4ca4238a0b923820dcc509a6f75849b",
                "typo": "q=c4ca4238a0b923820dcc509a6f75849a",
                "common": "q=COMMON",
                "options": "option_type=call&strike_from=1&strike_to=10",
            }

            def fetch(params):
                return request(base, "catalog/search?limit=5&" + params)

            first = fetch(cases["common"])
            seen = {r["listing_id"] for r in first["items"]}
            cases["page2"] = (
                cases["common"] + "&" + urlencode({"cursor": first["next_cursor"]})
            )

            def measure(case):
                start = time.monotonic_ns()
                rows = fetch(cases[case])["items"]
                elapsed = (time.monotonic_ns() - start) // 1000
                assert bool(rows) == (case != "miss"), case
                if case == "page2":
                    assert seen.isdisjoint(r["listing_id"] for r in rows)
                if case in ("page2", "common"):
                    assert all(r["symbol"] == "COMMON" for r in rows)
                elif case == "options":
                    assert all(r["instrument_type"] == "OPTION" for r in rows)
                elif rows:
                    assert rows[0]["symbol"] == "X00000001", case
                return elapsed

            print(
                json.dumps(
                    {
                        "size": args.size,
                        "warmup": {case: measure(case) for case in cases},
                    }
                ),
                flush=True,
            )
            for clients in [1, 8]:
                with concurrent.futures.ThreadPoolExecutor(clients) as pool:
                    for case in cases:
                        for series in range(args.series):
                            start = time.monotonic()
                            samples = list(pool.map(measure, [case] * args.queries))
                            qps = len(samples) / (time.monotonic() - start)
                            print(
                                json.dumps(
                                    {
                                        "case": case,
                                        "clients": clients,
                                        "series": series,
                                        "qps": qps,
                                        "us": [
                                            sorted(samples)[int(p * len(samples))]
                                            for p in (0.5, 0.95, 0.99)
                                        ],
                                        "samples": samples,
                                    }
                                ),
                                flush=True,
                            )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument(
        "--size", type=int, choices=[10000, 100000, 1000000, 5000000], default=10000
    )
    p.add_argument("--queries", type=int, default=1000)
    p.add_argument("--series", type=int, default=3)
    args = p.parse_args()
    if not 1 <= args.queries <= 10000 or not 1 <= args.series <= 100:
        p.error("expected 1..10000 queries and 1..100 series")
    run(args)
