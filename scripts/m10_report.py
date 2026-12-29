"""Validate the complete M10 adapter grid and regenerate Markdown tables."""

import itertools
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "benchmarks/results/m10"


def quantiles(rows, key):
    values = sorted(r[key] for r in rows)
    return " / ".join(
        str(values[math.ceil(len(values) * p) - 1]) for p in (0.5, 0.95, 0.99)
    )


def rate(rows):
    return round(sum(r["new"] for r in rows) * 1000000 / sum(r["us"] for r in rows))


def generate(path):
    with path.open() as stream:
        data = [json.loads(line) for line in stream]
    samples = [r for r in data if "rep" in r]
    expected = set(
        itertools.product(
            (0, 1),
            (1, 10, 100),
            (1, 64, 256),
            ("live", "history", "both"),
            ("base", "slow", "repeat", "loss"),
            range(3),
        )
    )
    actual = {
        (r["mode"], r["n"], r["size"], r["path"], r["fault"], r["rep"]) for r in samples
    }
    assert len(samples) == len(expected) and actual == expected
    print(
        "| Tryb | Ruch | Bazowy | Wolny odbiornik | Powtórki | Przerwa | ACK µs | Odczyt µs |"
    )
    print("|---|---|---:|---:|---:|---:|---|---|")
    for mode, name in enumerate(("off", "1m+1h+4h")):
        for route in ("live", "history", "both"):
            group = [r for r in samples if r["mode"] == mode and r["path"] == route]
            regular = [r for r in group if r["fault"] == "base"]
            rates = [
                rate([r for r in group if r["fault"] == f])
                for f in ("base", "slow", "repeat", "loss")
            ]
            times = [
                quantiles(regular, key) if route != "history" else "—"
                for key in ("ws_ack_us", "read_upper_us")
            ]
            print("| " + " | ".join(map(str, [name, route, *rates, *times])) + " |")
    print()
    print("| Tryb | Proces | CPU s | Szczyt RSS B |")
    print("|---|---|---:|---:|")
    notes = []
    for mode, name in enumerate(("off", "1m+1h+4h")):
        [result] = [r for r in data if r["mode"] == mode and "usage" in r]
        [totals] = [r for r in data if r["mode"] == mode and "stats" in r]
        sync = [r["sync"] for r in samples if r["mode"] == mode and "sync" in r]
        mdse = result["usage"]
        live = result["live_usage"]
        for who, cpu, rss in [
            ("MDSE", mdse["user"] + mdse["system"], mdse["rss"]),
            ("live", live["cpu"], live["rss"]),
            ("sync", sum(s["cpu"] for s in sync), max(s["rss"] for s in sync)),
        ]:
            print(f"| {name} | {who} | {cpu:.3f} | {rss} |")
        m = totals["metrics"]
        s = totals["stats"]
        h = totals["live"]
        assert all(int(s[k]) == 0 for k in ("partial", "conflicts", "rejected"))
        assert h["kraken_errors"] == h["kraken_gaps"] == m["mdse_events_pending"] == 0
        assert h["kraken_active"] == h["kraken_desired"] == 100
        assert sum(r["new"] for r in samples if r["mode"] == mode) + 100 == int(
            s["accepted"]
        )
        assert m['mdse_events_sent_total{event="trade.accepted"}'] == int(s["accepted"])
        assert totals["events"] == sum(
            v for k, v in m.items() if k.startswith("mdse_events_sent_total")
        )
        notes.append(
            f"- {name} – {s['accepted']} nowych transakcji, {s['duplicates']} duplikatów, {h['kraken_retries']} ponowień live, {totals['events']} zdarzeń, szczyt kolejki {m['mdse_events_peak_pending']}, pamięć zarządzana {m['mdse_managed_memory_bytes']} B, katalog {result['bytes']} B, restart {result['restart']:.3f} s."
        )
    print()
    print(*notes, sep="\n")


if __name__ == "__main__":
    generate(ROOT / "matrix.jsonl")
