# M11 — uruchomienie lokalne i odbiór

Środowisko deweloperskie zaczyna od pustej bazy i pustego katalogu danych. Nie wymaga importu M10. PostgreSQL trzyma metadane. Transakcje i świece pozostają w plikach MDSE.

## RustRover

1. Uruchom Docker i wykonaj z katalogu repozytorium `python3 scripts/rustrover_dev.py`. Skrypt uruchamia PostgreSQL przez `infrastructure/compose/compose.dev.yaml` i generuje cztery prywatne konfiguracje w `.run`. Ponowne uruchomienie używa zapisanych haseł i odświeża profile.
2. W oknie Database wybierz bazę `metadata` na `127.0.0.1:5433`. Użyj roli `mdse_sync` i wartości `SYNC_PASSWORD` z lokalnego `infrastructure/compose/.env.m11.dev`. Wybierz schematy catalog, collection, system i engine. Uprawnienia do tabel zależą od roli. Nie dodawaj haseł ani wygenerowanych profili do Git.
3. Uruchom kolejno profile MDSE-dev dla `market-event-console`, `market-data-server`, `market-kraken-sync` i `market-kraken-live`. Zaczekaj na gotowość silnika przed startem klientów. Profile można debugować oddzielnie.
4. Sprawdź stan i wyszukiwanie. Pusta lista przed synchronizacją jest poprawna.

```sh
curl -fsS http://127.0.0.1:8080/health/ready
curl -fsS 'http://127.0.0.1:8080/api/v1/catalog/search?q=BTC&limit=10'
curl -fsS http://127.0.0.1:8080/metrics | grep -E 'mdse_(metadata|registry)'
```

**Każdy klient z dostępem do HTTP może zmieniać ustawienia i zlecać operacje.** Używaj loopback lub izolowanej sieci Compose. Usuń MARKET_API_TOKEN. Pełny stos uruchom w osobnym projekcie poleceniem `docker compose -p mdse-m11 -f infrastructure/compose/compose.yaml up --build -d` po ustawieniu niezależnych, losowych ENGINE_PASSWORD, SYNC_PASSWORD i LIVE_PASSWORD bez znaków specjalnych URL. Najpierw zatrzymaj lokalne procesy używające tych samych portów.

## Pierwszy wybór Kraken

W kopii profilu sync dodawaj po `--` po jednym poleceniu CLI. Zachowaj jego zmienne środowiskowe. Wykonaj `catalog`, następnie `list 0`. Sprawdź identyfikatory aktywów i mapowanie na aktualny ranking. Przykładowe argumenty dla rankingu używającego kluczy bitcoin i tether to `classify BTC crypto bitcoin` i `classify USDT crypto stablecoin tether`. Powtórz dla pozostałych aktywów. USDT ma rodzaj crypto i podrodzaj stablecoin.

Przygotuj aktualny CSV według [wzoru](../kraken-m10/ranking.csv). Pobierz rewizję R z pierwszego wiersza `list 0`. Sprawdź `preview ranking.csv R` i dopiero po weryfikacji ofert, zakresu historii oraz liczby kwalifikujących się pozycji uruchom `apply ranking.csv R`. Po konflikcie odśwież rewizję i powtórz podgląd. Sprawdź wynik przez `list 0`. Sam start nie aktywuje Top 10. Unified obsługuje live dla dostępnych pochodnych. Spot live pozostaje zablokowany. Zobacz [operacje Kraken](../kraken-m10/operations.md).

## Diagnostyka

- Każda instancja używa własnej pary bazy i katalogu. Profil development używa `data/development-m11`, domyślny TOML używa `data/mdse`. Nie kopiuj znacznika `.mdse-instance` między katalogami. Przy niezgodności zatrzymaj serwer i sprawdź MDSE_DATABASE_URL, ścieżkę i wersję schematu. Przywracaj obie części z tego samego punktu.
- Przy braku bazy na starcie serwer ponawia połączenie. Po załadowaniu rejestru obserwuj mdse_metadata_up i mdse_registry_pending. Przy awarii operacje zależne od SQL mogą zwracać 503. Sprawdź stan operacji przed ponowieniem zapisu. Dla idempotentnego ponowienia zachowaj klucz i treść.
- Przy braku wyników wyszukiwania sprawdź feed, filtry i stan importu. Polecenie sync `reindex 1` odbudowuje projekcję dla feedu o ID 1. Dobierz ID z własnego katalogu. Po zmianie rewizji rozpocznij stronicowanie od początku.

## Dowody lokalne

| Zakres | Powtarzalna kontrola |
|---|---|
| M11.1–3 | scripts/m11_smoke.py, inicjalizacja schematów, katalog, relacje, typy i ograniczenia |
| M11.4–6 | scripts/m11_registry.py, scripts/m11_sql_path.py i scripts/m11_faults.py, start, utrata SQL, powrót i przerwanie zmian |
| M11.7 | scripts/m6_smoke.py, scripts/m11_smoke.py, OpenAPI i klient Rust |
| M11.8 | scripts/m10_smoke.py, scripts/m10_faults.py, scripts/m10_ingest.py i scripts/m11_faults.py |
| M11.9 | scripts/m11_bench.py, [wyniki](../../benchmarks/results/m11/report.md) |
| M11.10 | scripts/m10_compose.sh, scripts/m8_smoke.py, scripts/rustrover_dev.py i opcjonalnie scripts/m11_cutover.py na izolowanej kopii |

Próby lokalne nie potwierdzają zdalnego przebiegu CI ani wszystkich wariantów [macierzy odbioru](acceptance.md). M9 i M10 zachowują kontrakty danych. Testy serwera używają teraz PostgreSQL przy starcie i izolowanego HTTP bez Bearer. TOML opisuje proces, a rejestr pochodzi z bazy.
