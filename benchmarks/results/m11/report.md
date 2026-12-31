# M11 — wyniki lokalne

Darwin arm64, Rust 1.99.1, lokalny Docker i PostgreSQL 17. Procesy testowe współdzieliły host. Wyniki opisują ten przebieg. Nie stanowią gwarancji dla produkcji.

## Wyszukiwanie HTTP

Po zbudowaniu workspace w trybie release wykonaj dla każdego N poniższe polecenie. Wymagany jest Docker. Generator używa kolejnych numerów od 1 do N, bez losowania. Każda akcja ma własny ticker, jeden alias, syntetyczny ISIN i jeden listing na tym samym feedzie. Nie ma opcji ani wspólnych tickerów.

```sh
python3 scripts/m11_bench.py --size "$N" --clients 1 8 --series 3 --queries 1000
```

Mediany z trzech serii po 1000 zapytań na liczbę klientów. Każda seria przeplata ticker, ISIN, alias, brak wyniku, prefiks, tekst i literówkę. Pierwsze siedem odczytów wyłączono z rozgrzanych serii. Rozmiar obejmuje całą bazę. Czas przygotowania obejmuje generator, budowę projekcji i analizę. Surowe pliki index-series zawierają czas każdego żądania w µs i pozycję oczekiwanego wyniku.

| Oferty | Klienci | Przygotowanie s | Baza MiB | Pierwszy ticker ms | p50 ms | p95 ms | p99 ms | zap./s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| [10000](index-series-10000.jsonl) | 1 | 1.49 | 41.61 | 10.60 | 5.17 | 6.55 | 7.56 | 188.34 |
| [10000](index-series-10000.jsonl) | 8 | 1.49 | 41.61 | 10.60 | 8.59 | 11.34 | 12.87 | 891.45 |
| [100000](index-series-100000.jsonl) | 1 | 14.99 | 230.64 | 11.31 | 5.51 | 8.13 | 9.12 | 166.34 |
| [100000](index-series-100000.jsonl) | 8 | 14.99 | 230.64 | 11.31 | 9.46 | 13.66 | 17.01 | 812.67 |
| [1000000](index-series-1000000.jsonl) | 1 | 153.08 | 2157.46 | 18.49 | 6.34 | 27.82 | 29.15 | 83.07 |
| [1000000](index-series-1000000.jsonl) | 8 | 153.08 | 2157.46 | 18.49 | 8.95 | 32.86 | 36.93 | 528.16 |
| [5000000](index-series-5000000.jsonl) | 1 | 1098.71 | 10003.15 | 250.79 | 9.85 | 116.00 | 123.63 | 25.43 |
| [5000000](index-series-5000000.jsonl) | 8 | 1098.71 | 10003.15 | 250.79 | 11.85 | 136.73 | 149.31 | 172.03 |

## Oddzielne scenariusze na 10 tys. ofert

Skrypt [m11_cases.py](../../../scripts/m11_cases.py) używa 90% akcji i 10% opcji call. 99 ofert ma symbol COMMON. Wersja debug, osobne [próbki](cases-10000.jsonl), mediana trzech serii po 1000 żądań. Kontrola page2 sprawdza brak powtórzeń względem pierwszej strony. Nie porównuj tych opóźnień bezpośrednio z wersją release.

| Scenariusz | Klienci | p50 ms | p95 ms | p99 ms | zap./s |
|---|---:|---:|---:|---:|---:|
| symbol | 1 | 6.86 | 12.63 | 19.81 | 129.51 |
| symbol | 8 | 9.22 | 12.01 | 14.32 | 824.48 |
| isin | 1 | 7.57 | 24.27 | 70.03 | 98.75 |
| isin | 8 | 9.39 | 12.01 | 13.78 | 834.03 |
| alias | 1 | 7.00 | 10.54 | 16.10 | 131.60 |
| alias | 8 | 9.26 | 11.91 | 13.67 | 843.73 |
| miss | 1 | 5.62 | 8.29 | 11.71 | 166.47 |
| miss | 8 | 8.94 | 11.86 | 13.03 | 866.81 |
| prefix | 1 | 6.32 | 8.89 | 13.66 | 149.08 |
| prefix | 8 | 10.19 | 13.08 | 15.02 | 766.07 |
| text | 1 | 23.39 | 28.79 | 32.06 | 41.73 |
| text | 8 | 30.64 | 34.72 | 37.33 | 258.24 |
| typo | 1 | 5.85 | 7.21 | 8.47 | 167.59 |
| typo | 8 | 9.69 | 12.69 | 14.04 | 805.67 |
| common | 1 | 7.30 | 8.83 | 9.58 | 134.26 |
| common | 8 | 11.71 | 14.95 | 19.56 | 659.99 |
| options | 1 | 14.41 | 18.78 | 20.54 | 66.70 |
| options | 8 | 18.85 | 22.25 | 23.77 | 421.20 |
| page2 | 1 | 7.50 | 9.35 | 10.78 | 129.69 |
| page2 | 8 | 11.76 | 15.04 | 16.74 | 666.52 |

Wcześniejsza próba 5 mln zakończyła się HTTP 503 po starcie serwera. Pliki search, indexed i series sprzed optymalizacji pozostają materiałem porównawczym. Pliki final zawierają krótkie kontrole po zmianach indeksów. Pomiary wyszukiwania wykonano przed końcowymi zmianami walidacji zapisów i SDK.

## Publikacja i rejestr

- [Aktualizacja i plany SQL](publish-10000.json) z scripts/m11_publish.py. Dla 10 tys. ofert zmiana 100 nazw trwała 0.101 s, pełna odbudowa SQL 1.423 s. Indeksy projekcji zajęły 19.33 MiB. Podczas odbudowy wykonano 68 odczytów HTTP na wersji debug. Sprawdzono zgodność ID z widoku źródłowego i projekcji dla dokładnego symbolu oraz widoczność nowej nazwy. Czasy zawierają wywołania docker exec.
- [Rejestr](registry-batched.jsonl) dla 10 tys. UUID osiągnął gotowość w 1.315 s wobec 54,982 s [przed grupowaniem synchronizacji katalogu](registry.jsonl). RSS procesu wyniosło 27.73 MiB. Wykrycie utraty SQL trwało 1.877 s, odzyskanie 2.190 s. Próba zapisu przy niedostępnej bazie trwała 22641 µs.
- [Licznik SQL](sql-path.json) z scripts/m11_sql_path.py. Po pierwszym uzgodnieniu wyzerowano pg_stat_statements w izolowanym kontenerze. Dla 100 zapisów ZeroMQ i 100 odczytów REST rola silnika wykonała tylko trzy zapytania okresowego uzgodnienia (wersja schematu, identyfikator magazynu i rewizja historii). W tej próbie żadne dodatkowe zapytanie nie pochodziło ze ścieżki danych.
- [Próba powrotu](cutover.json) na małej kopii testowej trwała 5,312 s. Przywrócono dwa rekordy. Świeże środowisko M11 pomija przenoszenie danych.
- [Macierz ingest](matrix.md) i [próbki](matrix.jsonl) obejmują tryby off i hybrid, live i historię, powtórki, przerwę oraz wolnego odbiorcę.

## Granice pomiarów

Dla katalogów powyżej 10 tys. zweryfikowano serie mieszane. Pełny plan z [kryteriów odbioru](../../../docs/catalog-m11/acceptance.md) wymaga osobnych serii dla każdego scenariusza, opcji, popularnych symboli, kolejnych stron i publikacji pod obciążeniem na wszystkich skalach oraz szerszego pomiaru zasobów i blokad. Pomiar pierwszego odczytu nie obejmuje czyszczenia systemowej pamięci podręcznej.
