"""Registry fail-closed checks, SQL atomicity and real adapter job leasing."""

import concurrent.futures, json, os, subprocess, tempfile, threading, time
from pathlib import Path
from http.server import ThreadingHTTPServer
from urllib.error import URLError, HTTPError
from m10_bench import port
from m10_smoke import Rest, NOW, iso
from m11_smoke import UID, BINS, OPENER, engine, database, request, sql


def unavailable(root, uri):
    host = port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("MARKET_")}
    env.update(
        MDSE_DATABASE_URL=uri,
        MARKET__SERVER__PORT=str(host),
        MARKET__STORAGE__DATA_DIR=str(root / "data"),
    )
    proc = subprocess.Popen(
        [BINS / "market-data-server"], env=env, stdout=subprocess.DEVNULL
    )
    base = f"http://127.0.0.1:{host}"
    try:
        for _ in range(120):
            assert proc.poll() is None
            try:
                with OPENER.open(base + "/health/live", timeout=2) as r:
                    assert r.status == 200
                break
            except URLError:
                time.sleep(0.05)
        else:
            raise TimeoutError("liveness")
        try:
            OPENER.open(base + "/health/ready", timeout=2)
        except HTTPError as e:
            assert e.code == 503
        else:
            raise AssertionError("unsafe startup")
    finally:
        proc.terminate()
        assert proc.wait(timeout=15) == 0


class Delayed(Rest):
    blocked = threading.Event()
    resume = threading.Event()

    def do_GET(self):
        if self.path.startswith("/Trades") and not self.resume.is_set():
            self.blocked.set()
            assert self.resume.wait(8)
        super().do_GET()


def worker_checks(api, base, db):
    with (
        ThreadingHTTPServer(("127.0.0.1", 0), Delayed) as fixture,
        concurrent.futures.ThreadPoolExecutor(2) as workers,
    ):
        threading.Thread(target=fixture.serve_forever, daemon=True).start()
        env = {k: v for k, v in os.environ.items() if not k.startswith("KRAKEN_")}
        env.update(
            KRAKEN_SYNC_DATABASE_URL=env["MDSE_DATABASE_URL"],
            KRAKEN_SPOT_REST=f"http://127.0.0.1:{fixture.server_port}",
            KRAKEN_MDSE_URL=base,
        )

        def cli(*args):
            return subprocess.run(
                [BINS / "market-kraken-sync", *args],
                capture_output=True,
                env=env,
                timeout=40,
                text=True,
            )

        def submit(key, **fields):
            return api(
                "sync/jobs", dict(feed_id=1, **fields), 202, **{"Idempotency-Key": key}
            )["id"]

        def check(jid, state):
            job = api("sync/jobs/" + jid)
            assert job["state"] == state, job
            return job

        jid = submit("one", job_type="catalog")
        tasks = [workers.submit(cli, "job") for _ in range(2)]
        for t in tasks:
            p = t.result()
            assert p.returncode == 0, p.stderr
        assert check(jid, "succeeded")["attempts"] == 1
        assert len(api("sync/catalog-runs")["items"]) == 1
        before = api("catalog/search?q=A01USD")
        assert cli("reindex", "1").returncode == 0
        assert (
            api("catalog/search?q=A01USD")["items"][0]["listing_id"]
            == before["items"][0]["listing_id"]
        )
        listing = api("catalog/search?q=A01USD")["items"][0]["listing_id"]
        assert json.loads(cli("search", "q=A01USD").stdout) == api(
            "catalog/search?q=A01USD"
        )
        api(
            "collection/policies/" + listing,
            dict(expected_revision=0, sync_enabled=True),
            200,
            "PATCH",
        )
        assert cli("register").returncode == 0
        args = dict(
            job_type="history",
            listing_id=listing,
            history_from=iso(NOW - 1),
            history_until=iso(NOW + 1),
        )
        jid = submit("cancel", **args)
        t = workers.submit(cli, "job")
        assert Delayed.blocked.wait(6)
        check(jid, "running")
        api("sync/jobs/" + jid + "/cancel", {}, 202)
        Delayed.resume.set()
        t.result()
        check(jid, "cancelled")
        assert sql(db, "SELECT count(*) FROM sync_progress") == "0"
        jid = submit("recover", **args)
        sql(
            db,
            f"UPDATE system.sync_jobs SET lease_until=now()-interval '1 minute',state='running',attempts=1,lease_generation=1 WHERE id='{jid}'",
        )
        p = cli("job")
        assert p.returncode == 0, p.stderr
        assert check(jid, "succeeded")["attempts"] == 2
        jid = submit("exhausted", **args)
        sql(
            db,
            f"UPDATE system.sync_jobs SET lease_until=now()-interval '1 minute',state='running',attempts=3 WHERE id='{jid}'",
        )
        assert cli("job").returncode == 0
        assert check(jid, "failed")["error_code"] == "LEASE_EXHAUSTED"
        fixture.shutdown()


def run():
    with database() as db, tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        uri = os.environ["MDSE_DATABASE_URL"]
        unavailable(root, "postgresql://127.0.0.1:1/metadata")
        with engine(root) as (base, *_):

            def api(*args, **kwargs):
                return request(base, *args, **kwargs)

            meta = dict(uuid=UID, price_scale=2, quantity_scale=4)
            api("instruments", meta, 201)
            path = "instruments/" + UID + "/settings"
            sql(
                db,
                """CREATE FUNCTION fail_metadata() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture'; END$$;
    CREATE TRIGGER fault BEFORE INSERT ON engine.configuration_history FOR EACH ROW WHEN (NEW.revision=2) EXECUTE FUNCTION fail_metadata();""",
            )
            flags = dict(read_enabled=True, write_enabled=False)
            tag = {"If-Match": '"1"'}
            api(path, flags, 503, "PUT", **tag)
            assert api(path)["revision"] == 1
            sql(
                db,
                "DROP TRIGGER fault ON engine.configuration_history; CREATE TRIGGER fault BEFORE UPDATE ON engine.configuration_history FOR EACH ROW WHEN (NEW.revision=2) EXECUTE FUNCTION fail_metadata()",
            )
            failure = api(path, flags, 503, "PUT", **tag)
            assert failure["operation_id"]
            api(path, status=503)
            api("instruments", dict(meta, uuid=UID[:-1] + "d"), 201)
            assert (
                api(
                    "instruments/"
                    + UID
                    + "/configuration-history?operation_id="
                    + failure["operation_id"]
                )["items"][0]["apply_state"]
                == "pending"
            )
            sql(db, "DROP TRIGGER fault ON engine.configuration_history")
            for _ in range(100):
                if (
                    sql(
                        db,
                        "SELECT count(*) FROM engine.configuration_history WHERE apply_state='pending'",
                    )
                    == "0"
                ):
                    break
                time.sleep(0.05)
            assert api(path)["revision"] == 2
            worker_checks(api, base, db)
        marker = root / "data/.mdse-instance"
        saved = marker.read_bytes()
        marker.write_bytes(b"wrong")
        unavailable(root, uri)
        assert marker.read_bytes() == b"wrong"
        marker.unlink()
        unavailable(root, uri)
        assert not marker.exists()
        marker.write_bytes(saved)
        orphan = root / "data/datasets/trades/layout_v1" / (UID[:-1] + "e")
        orphan.mkdir()
        unavailable(root, uri)
        orphan.rmdir()
        sql(db, "UPDATE system.schema_versions SET checksum='wrong' WHERE version=2")
        unavailable(root, uri)
        print("M11 fault, lease and recovery checks passed")


if __name__ == "__main__":
    run()
