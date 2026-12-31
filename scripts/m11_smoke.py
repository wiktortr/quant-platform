"""Offline catalog, registry, API and migration contract checks."""

import json, os, subprocess, tempfile
from pathlib import Path
from urllib.request import Request
from urllib.error import HTTPError
from m10_bench import engine, OPENER, BINS
from m11_fixture import database

UID = "019b2a1c-7f10-7000-8000-123456789abc"


def request(base, path, body=None, status=200, method=None, **headers):
    req = Request(
        base + "/api/v1/" + path,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json", **headers},
        method=method,
    )
    try:
        r = OPENER.open(req, timeout=30)
    except HTTPError as exc:
        r = exc
    with r:
        data = json.load(r)
        assert r.status == status, (path, r.status, data)
        if status == 201 and path != "instruments":
            assert r.headers["Location"]
        return data


def sql(container, query):
    return subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            container,
            "psql",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "postgres",
        ],
        input=query,
        text=True,
        check=True,
        capture_output=True,
    ).stdout.strip()


def typed_instruments(api):
    types = {r["code"]: r["id"] for r in api("instrument-types")["items"]}
    currency = api(
        "assets", dict(code="EUR", name="Euro", kind_id=2, asset_class_id=4), 201
    )["id"]

    def create(code, terms=None, status=201, **fields):
        obj = dict(
            symbol=code,
            name="Instrument " + code,
            asset_class_id=2,
            instrument_type_id=types[code],
            status="active",
            is_tradable=code not in ("INDEX", "INTEREST_RATE"),
            value_unit="percent" if code == "INTEREST_RATE" else "price",
            **fields,
        )
        if terms is not None:
            obj["details"] = terms
        return api("catalog/instruments", obj, status)

    stock = create("STOCK")["id"]
    derivative = dict(
        underlying_instrument_id=stock,
        expiration_at="2027-12-01T00:00:00Z",
        contract_size="10",
        contract_unit="shares",
    )
    create("OPTION", status=422, derivative_details=derivative)
    for side in ["put", "call"]:
        create(
            "OPTION",
            dict(
                strike_price="100.25",
                strike_currency_id=currency,
                option_type=side,
                exercise_style="european",
            ),
            derivative_details=derivative,
        )
    assert len(api("catalog/instruments/" + stock + "/options")["items"]) == 2
    create("PERPETUAL", status=422, derivative_details=derivative)
    create("FUTURE", derivative_details=derivative)
    create("ETF", dict(fund_manager="Example", is_ucits=True))
    create("INDEX", dict(administrator="Example", index_type="equity"))
    create(
        "BOND",
        dict(
            bond_type="sovereign",
            issue_date="2026-01-01",
            maturity_date="2036-01-01",
            face_value="1000",
            currency_id=currency,
            coupon_type="fixed",
            is_callable=False,
            is_puttable=False,
            is_convertible=False,
        ),
    )
    rate = create(
        "INTEREST_RATE",
        dict(
            category="rates",
            publisher="Example",
            frequency="monthly",
            is_revisable=False,
        ),
    )
    assert api("catalog/instruments/" + rate["id"])["details"]["publisher"] == "Example"


def main():
    with database() as db, tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        source = root / "snapshot"
        layout = source / "datasets/trades/layout_v1"
        (layout / UID).mkdir(parents=True)
        (source / ".engine.lock").touch()
        (layout / UID / "metadata.toml").write_text(
            f'metadata_version=2\nuuid="{UID}"\nprice_scale=2\nquantity_scale=4\n'
        )
        (layout / "layout.toml").write_text(
            'layout_version=1\npartition_interval_ns=86400000000000\npartition_anchor_ns=0\ntimezone="UTC"\n'
        )
        cmd = [BINS / "market-data-server", "--import-m10", source]
        subprocess.run(cmd, check=True)
        assert sql(db, "SELECT count(*) FROM engine.instrument_registry") == "0"
        subprocess.run(cmd + [root / "data"], check=True)
        assert (layout / UID / "metadata.toml").exists()
        with engine(root) as (base, *_):

            def api(*args, **kwargs):
                return request(base, *args, **kwargs)

            for path in [
                "providers",
                "asset-classes",
                "asset-kinds",
                "instrument-types",
                "issuers",
                "exchanges",
                "assets",
                "providers/1/feeds",
                "catalog/instruments",
                "catalog/listings",
                "collection/policies",
                "collection/subscriptions",
                "collection/selections",
                "sync/gaps",
                "sync/status",
                "sync/progress",
                "sync/catalog-runs",
                "catalog/search?q=BTC",
            ]:
                api(path)
            api("providers", status=403, Host="untrusted.invalid")
            api("providers", {}, 403, Origin="https://untrusted.invalid")
            api(
                "providers",
                {"code": "TEST", "provider_type": "broker", "name": "Test"},
                201,
            )
            page = api("providers?limit=1")
            assert (
                api("providers?limit=1&cursor=" + page["next_cursor"])["items"][0][
                    "code"
                ]
                == "TEST"
            )
            tag = {"If-Match": '"1"'}
            api("providers/2", {"name": "Changed"}, 428, "PATCH")
            api("providers/2", {"name": "Changed"}, 200, "PATCH", **tag)
            api("providers/2", {"name": "Stale"}, 412, "PATCH", **tag)
            sub = next(
                x["id"]
                for x in api("asset-sub-kinds?kind=crypto")["items"]
                if x["code"] == "stablecoin"
            )
            typed_instruments(api)
            asset = dict(
                code="USDT", name="Tether", asset_class_id=1, kind_id=1, sub_kind_id=sub
            )
            api("assets", asset, 201)
            api("assets", dict(asset, kind_id=2), 422)
            assert (
                api("assets?kind=crypto&sub_kind=stablecoin")["items"][0]["code"]
                == "USDT"
            )
            path = "instruments/" + UID
            assert api(path)["price_scale"] == 2
            flags = dict(read_enabled=True, write_enabled=False)
            api(path + "/settings", flags, 200, "PUT", **tag)
            assert len(api(path + "/configuration-history")["items"]) == 2
            key = {"Idempotency-Key": "fixture"}
            body = dict(job_type="catalog", feed_id=1)
            job = api("sync/jobs", body, 202, **key)
            assert api("sync/jobs", body, 202, **key)["id"] == job["id"]
            api("sync/jobs", dict(body, feed_id=2), 409, **key)
            jid = "sync/jobs/" + job["id"]
            api(jid + "/cancel", {}, 202)
            assert api(jid)["state"] == "cancelled"
            sql(
                db,
                """
   INSERT INTO assets(id,code) VALUES ('USD','USD'),('USDC','USDC'),('BTC','BTC');
   INSERT INTO instruments(id,market,product,series,base,quote,kind,unit,multiplier,tick,qty_step,ps,qs,status,generation)
   SELECT system.new_id()::text,'spot','BTC'||n,'','BTC','USD','spot','BTC',1,1,1,2,4,'online',1 FROM generate_series(1,100)n;
   INSERT INTO instrument_policy(id) SELECT id FROM instruments;
   SELECT catalog.publish_kraken('spot');
   """,
            )
            assert api("assets?kind=crypto&sub_kind=stablecoin")["items"][-1][
                "code"
            ] == "USDC" or any(
                a["code"] == "USDC"
                for a in api("assets?kind=crypto&sub_kind=stablecoin")["items"]
            )
            page = api("catalog/search?q=BTC&limit=1")
            assert page["next_cursor"]
            subprocess.run(
                [
                    "cargo",
                    "test",
                    "--locked",
                    "-p",
                    "market-data-server",
                    "--test",
                    "rest",
                    "catalog_sdk_roundtrip",
                    "--",
                    "--ignored",
                ],
                env=dict(os.environ, M11_TEST_HTTP=base),
                check=True,
            )
            ids = [
                r["listing_id"] for r in api("collection/policies?limit=100")["items"]
            ]
            assert len(ids) == 100
            items = [
                dict(
                    listing_id=k,
                    live_enabled=True,
                    sync_enabled=True,
                    history_from="2025-01-01T00:00:00.000000001Z",
                )
                for k in ids
            ]
            batch = "collection/policies/batch"
            api(batch, dict(expected_revision=0, items=items + [items[0]]), 400)
            api(batch, dict(expected_revision=0, items=items[:-1] + [items[0]]), 400)
            api(
                batch,
                dict(
                    expected_revision=0,
                    items=items[:-1] + [dict(listing_id=UID, live_enabled=True)],
                ),
                404,
            )
            assert not sql(db, "SELECT id FROM instrument_policy WHERE live_enabled")
            assert api(batch, dict(expected_revision=0, items=items))["revision"] == 1
            assert (
                api("collection/policies/" + ids[0])["history_from_ns"]
                == "1735689600000000001"
            )
            api(
                "catalog/search?q=BTC&limit=1&cursor=" + page["next_cursor"], status=409
            )
            assert not api("collection/subscriptions")["items"]
            api(
                "collection/policies/" + ids[0],
                dict(expected_revision=0, priority=4),
                409,
                "PATCH",
            )
            assert api("instruments?status=active")["items"][0]["uuid"] == UID
            assert api(path + "?include=settings,catalog")["catalog"] is None
            assert not list((root / "data").rglob("metadata.toml"))
        with engine(root) as (base, *_):
            assert request(base, path + "/settings")["write_enabled"] is False
        print("M11 offline checks passed")


if __name__ == "__main__":
    main()
