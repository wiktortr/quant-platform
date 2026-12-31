"""Rehearse M10 -> M11 -> M10 with independent SQL databases and data roots."""

import contextlib, hashlib, json, os, secrets, subprocess, sys, tempfile, time
from pathlib import Path
from urllib.error import URLError
from m10_bench import engine, port
from m11_smoke import UID, BINS, database, request, sql
from m11_fixture import migrate

LISTING = "019b2a1c-7f10-7000-8000-123456789abd"


@contextlib.contextmanager
def baseline(exe, source):
    host = port()
    token = secrets.token_hex(24)
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("MARKET_", "KRAKEN_", "MDSE_"))
    }
    env.update(
        MARKET_API_TOKEN=token,
        MARKET__SERVER__PORT=str(host),
        MARKET__STORAGE__DATA_DIR=str(source),
        MARKET__DATASETS__TRADES__RETENTION__ENABLED="false",
        MARKET__EVENTS__ZEROMQ__BIND=f"tcp://127.0.0.1:{port()}",
    )
    proc = subprocess.Popen([exe], env=env, stdout=subprocess.DEVNULL)
    base = f"http://127.0.0.1:{host}"
    try:
        for _ in range(300):
            assert proc.poll() is None
            try:
                request(base, "instruments", status=401)
                break
            except URLError:
                time.sleep(0.03)
        else:
            raise TimeoutError("M10 startup")
        yield lambda *a, **kw: request(base, *a, Authorization="Bearer " + token, **kw)
    finally:
        proc.terminate()
        assert proc.wait(timeout=45) == 0


def inventory(root):
    return {
        str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in root.rglob("*")
        if p.is_file() and p.name != ".engine.lock"
    }


def run(exe):
    with database() as db, tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        src = root / "baseline"
        uri = os.environ["MDSE_DATABASE_URL"].rsplit("/", 1)[0]
        sql(db, "CREATE DATABASE old_metadata")
        sql(
            db,
            "\\connect old_metadata\n"
            + Path("infrastructure/migrations/metadata/001.sql").read_text()
            + f"""
  INSERT INTO assets(id,code) VALUES ('BTC','BTC'),('USD','USD');
  INSERT INTO instruments(id,market,product,series,base,quote,kind,unit,multiplier,tick,qty_step,ps,qs,status,registration,generation,settings_revision)
  VALUES ('{LISTING}','spot','XBTUSD','','BTC','USD','spot','BTC',1,0.01,1,2,0,'online','ready',1,1);
  INSERT INTO instrument_aliases(id,market,protocol,symbol) VALUES ('{LISTING}','spot','rest','XBTUSD'),('{LISTING}','spot','ws','BTC/USD');
  INSERT INTO instrument_policy(id,history_from,live_enabled,sync_enabled,manual,revision,intervals) VALUES ('{LISTING}',1700000000000000001,true,true,true,1,ARRAY['1m']);
  UPDATE control SET revision=1;
  INSERT INTO selection_versions(revision,as_of,source,method,ranking) VALUES(1,now(),'fixture','market_cap',ARRAY['1:BTC']);
  INSERT INTO sync_gaps(id,dataset,from_ns,to_ns,reason) VALUES ('{LISTING}','trades',1700000000000000001,1700000000000000002,'fixture');
  """,
        )
        ts = time.time_ns()

        def write(api, n):
            tick = dict(
                exchange_ts=str(ts + n),
                receive_ts=str(ts + n),
                trade_id=str(n),
                price="123",
                quantity="10",
                side="buy",
            )
            api("trades", dict(instrument_id=LISTING, trades=[tick]))
            api("storage/flush", {})

        query = f"trades/{LISTING}?from={ts}&to={ts + 3}"
        with baseline(exe, src) as api:
            api("instruments", dict(uuid=UID, price_scale=4, quantity_scale=1), 201)
            api(
                "instruments",
                dict(
                    uuid=LISTING,
                    price_scale=2,
                    quantity_scale=0,
                    candles=dict(
                        mode="hybrid", intervals=["1m"], allowed_lateness="3s"
                    ),
                ),
                201,
            )
            before = [api("instruments/" + k) for k in (UID, LISTING)]
            write(api, 0)
            rows = api(query)["trades"]
        manifest = inventory(src)
        t = time.monotonic()
        sql(db, "CREATE DATABASE upgraded TEMPLATE old_metadata")
        target = uri + "/upgraded"
        migrate(target)
        migrate(target)
        assert (
            sql(db, "\\connect upgraded\nSELECT to_ns-from_ns FROM system.sync_gaps")
            == "1"
        )
        assert (
            sql(
                db,
                "\\connect upgraded\nSELECT count(*) FROM catalog.instrument_aliases",
            )
            == "2"
        )
        assert (
            sql(
                db,
                "\\connect upgraded\nSELECT history_from_ns FROM collection.instrument_policy WHERE manual_override",
            )
            == "1700000000000000001"
        )
        cmd = [BINS / "market-data-server", "--import-m10", src]

        def convert(*args, success=True):
            r = subprocess.run(cmd + list(args), capture_output=True, text=True)
            assert (r.returncode == 0) == success, r.stderr

        convert()
        sql(
            db,
            "\\connect upgraded\nALTER TABLE engine.instrument_registry ADD CONSTRAINT fault CHECK(price_scale<>2)",
        )
        convert(root / "data", success=False)
        assert (
            sql(
                db,
                "\\connect upgraded\nSELECT count(*) FROM engine.instrument_registry",
            )
            == "1"
        )
        sql(
            db,
            "\\connect upgraded\nALTER TABLE engine.instrument_registry DROP CONSTRAINT fault",
        )
        convert(root / "data")
        migration = time.monotonic() - t
        assert manifest == inventory(src)
        with engine(root) as (base, *_):

            def check(*a, **kw):
                return request(base, *a, **kw)

            assert [check("instruments/" + k) for k in (UID, LISTING)] == before
            assert check(query)["trades"] == rows
            sub = check("collection/subscriptions")["items"][0]
            assert sub["sync"] and sub["spot_live_unavailable"] and not sub["live"]
        with baseline(exe, src) as api:
            assert api(query)["trades"] == rows
        with engine(root) as (base, *_):
            write(check, 1)
            delta = check(query)["trades"]
            assert len(delta) == 2
        t = time.monotonic()
        with baseline(exe, src) as api:
            assert api(query)["trades"] == rows
            assert [api("instruments/" + k) for k in (UID, LISTING)] == before
            write(api, 1)
            assert api(query)["trades"] == delta
        print(
            json.dumps(
                dict(
                    migration_s=migration,
                    rollback_s=time.monotonic() - t,
                    restored_rows=len(delta),
                    replayed=1,
                    source_files=len(manifest),
                    copy_bytes=sum(
                        p.stat().st_size
                        for p in (root / "data").rglob("*")
                        if p.is_file()
                    ),
                )
            )
        )


if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve())
