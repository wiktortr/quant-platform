"""Validate the mixed search series and write the measured M11 report."""

import json
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1] / "benchmarks/results/m11"


def read(name):
    return [json.loads(row) for row in (ROOT / name).read_text().splitlines()]


def generate():
    lines = [
        """# M11 — wyniki lokalne

Darwin arm64, Rust 1.99.1, lokalny Docker i PostgreSQL 17. Procesy testowe współdzieliły host. Wyniki opisują ten przebieg. Nie stanowią gwarancji dla produkcji.

## Wyszukiwanie HTTP

Po zbudowaniu workspace w trybie release wykonaj dla każdego N poniższe polecenie. Wymagany jest Docker. Generator używa kolejnych numerów od 1 do N, bez losowania. Każda akcja ma własny ticker, jeden alias, syntetyczny ISIN i jeden listing na tym samym feedzie. Nie ma opcji ani wspólnych tickerów.

```sh
python3 scripts/m11_bench.py --size "$N" --clients 1 8 --series 3 --queries 1000
```

Mediany z trzech serii po 1000 zapytań na liczbę klientów. Każda seria przeplata ticker, ISIN, alias, brak wyniku, prefiks, tekst i literówkę. Pierwsze siedem odczytów wyłączono z rozgrzanych serii. Rozmiar obejmuje całą bazę. Czas przygotowania obejmuje generator, budowę projekcji i analizę. Surowe pliki index-series zawierają czas każdego żądania w µs i pozycję oczekiwanego wyniku.

| Oferty | Klienci | Przygotowanie s | Baza MiB | Pierwszy ticker ms | p50 ms | p95 ms | p99 ms | zap./s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|"""
    ]
    for n in (10000, 100000, 1000000, 5000000):
        name = f"index-series-{n}.jsonl"
        rows = read(name)
        assert len(rows) == 9 and rows[0]["size"] == n, name
        for clients in (1, 8):
            runs = [r for r in rows[3:] if r["clients"] == clients]
            assert sorted(r["series"] for r in runs) == [0, 1, 2]
            for r in runs:
                samples = r["samples"]
                assert len(samples) == 1000
                assert all(
                    rank == (None if q == "missingword" else 1)
                    for q, _, rank in samples
                )
                assert [
                    sorted(t for _, t, _ in samples)[i] for i in [500, 950, 990]
                ] == r["us"]
            values = [
                rows[0]["generator_s"],
                rows[0]["db_bytes"] / 2**20,
                rows[2]["first"][0][1] / 1000,
            ]
            values.extend(median(r["us"][i] for r in runs) / 1000 for i in range(3))
            values.append(median(r["qps"] for r in runs))
            lines.append(
                f"| [{n}]({name}) | {clients} | "
                + " | ".join(f"{v:.2f}" for v in values)
                + " |"
            )
    cases = read("cases-10000.jsonl")
    assert len(cases) == 61 and len(cases[0]["warmup"]) == 10
    lines.extend(
        [
            "",
            "## Oddzielne scenariusze na 10 tys. ofert",
            "",
            "Skrypt [m11_cases.py](../../../scripts/m11_cases.py) używa 90% akcji i 10% opcji call. 99 ofert ma symbol COMMON. Wersja debug, osobne [próbki](cases-10000.jsonl), mediana trzech serii po 1000 żądań. Kontrola page2 sprawdza brak powtórzeń względem pierwszej strony. Nie porównuj tych opóźnień bezpośrednio z wersją release.",
            "",
            "| Scenariusz | Klienci | p50 ms | p95 ms | p99 ms | zap./s |",
            "|---|---:|---:|---:|---:|---:|",
        ]
    )
    for case in cases[0]["warmup"]:
        for clients in (1, 8):
            group = [
                r for r in cases[1:] if r["case"] == case and r["clients"] == clients
            ]
            assert sorted(r["series"] for r in group) == [0, 1, 2]
            for r in group:
                assert len(r["samples"]) == 1000
                assert [sorted(r["samples"])[i] for i in [500, 950, 990]] == r["us"]
            values = [median(r["us"][i] for r in group) / 1000 for i in range(3)]
            values.append(median(r["qps"] for r in group))
            lines.append(
                f"| {case} | {clients} | "
                + " | ".join(f"{v:.2f}" for v in values)
                + " |"
            )
    pub = read("publish-10000.json")[0]
    reg = read("registry-batched.jsonl")
    lines.append(f"""
Wcześniejsza próba 5 mln zakończyła się HTTP 503 po starcie serwera. Pliki search, indexed i series sprzed optymalizacji pozostają materiałem porównawczym. Pliki final zawierają krótkie kontrole po zmianach indeksów. Pomiary wyszukiwania wykonano przed końcowymi zmianami walidacji zapisów i SDK.

## Publikacja i rejestr

- [Aktualizacja i plany SQL](publish-10000.json) z scripts/m11_publish.py. Dla 10 tys. ofert zmiana {pub["changed"]} nazw trwała {pub["update_s"]:.3f} s, pełna odbudowa SQL {pub["rebuild_s"]:.3f} s. Indeksy projekcji zajęły {pub["index_bytes"] / 2**20:.2f} MiB. Podczas odbudowy wykonano {len(pub["concurrent_reads"])} odczytów HTTP na wersji debug. Sprawdzono zgodność ID z widoku źródłowego i projekcji dla dokładnego symbolu oraz widoczność nowej nazwy. Czasy zawierają wywołania docker exec.
- [Rejestr](registry-batched.jsonl) dla 10 tys. UUID osiągnął gotowość w {reg[2]["ready_s"]:.3f} s wobec 54,982 s [przed grupowaniem synchronizacji katalogu](registry.jsonl). RSS procesu wyniosło {reg[2]["usage"]["rss"] / 2**20:.2f} MiB. Wykrycie utraty SQL trwało {reg[3]["loss_detected_s"]:.3f} s, odzyskanie {reg[3]["recovery_s"]:.3f} s. Próba zapisu przy niedostępnej bazie trwała {reg[3]["offline_ingest_us"]} µs.
- [Licznik SQL](sql-path.json) z scripts/m11_sql_path.py. Po pierwszym uzgodnieniu wyzerowano pg_stat_statements w izolowanym kontenerze. Dla 100 zapisów ZeroMQ i 100 odczytów REST rola silnika wykonała tylko trzy zapytania okresowego uzgodnienia (wersja schematu, identyfikator magazynu i rewizja historii). W tej próbie żadne dodatkowe zapytanie nie pochodziło ze ścieżki danych.
- [Próba powrotu](cutover.json) na małej kopii testowej trwała 5,312 s. Przywrócono dwa rekordy. Świeże środowisko M11 pomija przenoszenie danych.
- [Macierz ingest](matrix.md) i [próbki](matrix.jsonl) obejmują tryby off i hybrid, live i historię, powtórki, przerwę oraz wolnego odbiorcę.

## Granice pomiarów

Dla katalogów powyżej 10 tys. zweryfikowano serie mieszane. Pełny plan z [kryteriów odbioru](../../../docs/catalog-m11/acceptance.md) wymaga osobnych serii dla każdego scenariusza, opcji, popularnych symboli, kolejnych stron i publikacji pod obciążeniem na wszystkich skalach oraz szerszego pomiaru zasobów i blokad. Pomiar pierwszego odczytu nie obejmuje czyszczenia systemowej pamięci podręcznej.
""")
    (ROOT / "report.md").write_text("\n".join(lines))


if __name__ == "__main__":
    generate()
