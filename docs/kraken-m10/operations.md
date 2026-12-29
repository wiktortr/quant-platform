# Uruchomienie M10

Do działania samego MDSE wystarcza dotychczasowa konfiguracja. REST dostawcy korzysta z istniejącego mechanizmu Bearer. Wejście ZeroMQ jest domyślnie wyłączone. Brak uwierzytelniania i szyfrowania na ZeroMQ, wewnętrznym HTTP i połączeniu PostgreSQL wymaga prywatnej sieci. W pełnym stosie nie publikuj portów 5432, 5556, 5557, 8091 ani 8092.

## Compose

Przed pierwszym uruchomieniem ustaw MARKET_API_TOKEN oraz odrębne SYNC_PASSWORD i LIVE_PASSWORD w środowisku. Hasła trafiają do URI, użyj np. losowych ciągów szesnastkowych. Zapisz je w menedżerze sekretów. Ustawienie nowych zmiennych nie zmienia haseł w istniejącej bazie.

```sh
export COMPOSE_FILE=infrastructure/compose/compose.yaml
docker compose build
docker compose up -d --wait
docker compose exec market-kraken-sync market-kraken-sync list 0
docker compose exec market-kraken-sync curl -fsS http://127.0.0.1:8091/health/ready
docker compose exec market-kraken-live curl -fsS http://127.0.0.1:8092/metrics
```

Compose sprawdza żywotność adapterów. Readiness sprawdź niezależnie. Nowa baza ma pusty wybór. Katalog aktualizuje się po uruchomieniu sync i następnie co 6 h. Flagi są sprawdzane co 10 s. Dostęp do plików MDSE ma tylko market-data-server. Przed zatrzymaniem wyłącz kolejno live, sync i MDSE, a po opróżnieniu kolejki konsolę. Zachowaj oba wolumeny.

## RustRover

Z katalogu repozytorium wykonaj `python3 scripts/rustrover_dev.py`. Skrypt uruchamia tylko bazę projektu mdse-dev i generuje cztery lokalne konfiguracje Cargo w `.run`. Przy pierwszym uruchomieniu pobiera SYNC_PASSWORD, LIVE_PASSWORD i METADATA_PORT ze środowiska lub generuje hasła i używa portu 5432. Dla istniejącej bazy ustaw jej dotychczasowe hasła przed pierwszym uruchomieniem. Kolejne uruchomienia korzystają z `infrastructure/compose/.env.dev`. Zachowaj ten plik przez cały okres używania wolumenu. Plik i profile zawierają jawne dane lokalne i są ignorowane przez Git. Nie udostępniaj ich. Skrypt nadpisuje profile MDSE-dev przy każdym wywołaniu.

W RustRover wybierz kolejno konfiguracje z prefiksem **MDSE dev -** i uruchamiaj je przez Run lub Debug. Konsola odbiera zdarzenia na 5556, serwer przyjmuje dane na 5557 i udostępnia REST na 8080. Sync używa 8091, live 8092. Serwer zapisuje do `data/development`. Najpierw uruchom market-event-console i market-data-server, potem market-kraken-sync i market-kraken-live. Nowa baza ma pusty wybór subskrypcji. Spot live pozostaje zablokowany.

Po zakończeniu zatrzymaj aplikacje w IDE. Bazę możesz zatrzymać bez usuwania danych poleceniem `docker compose -p mdse-dev --env-file infrastructure/compose/.env.dev -f infrastructure/compose/compose.dev.yaml stop`. Aby uruchomić ją ponownie, wykonaj skrypt. Poniższe ręczne tworzenie bazy jest alternatywą dla skryptu.

## Dev

Z katalogu repozytorium uruchom sam PostgreSQL 17. Projekt `mdse-dev` ma oddzielny wolumen. Użyj innych haseł niż dla pełnego stosu. Wygeneruj je tylko przy pierwszym uruchomieniu i zachowaj. Nie ustawiaj wspólnego COMPOSE_PROJECT_NAME dla obu projektów.

```sh
export SYNC_PASSWORD="$(openssl rand -hex 24)"
export LIVE_PASSWORD="$(openssl rand -hex 24)"
export METADATA_PORT=5432
docker compose -f infrastructure/compose/compose.dev.yaml up -d --wait
export KRAKEN_SYNC_DATABASE_URL="postgresql://mdse_sync:${SYNC_PASSWORD}@127.0.0.1:${METADATA_PORT}/kraken"
export KRAKEN_LIVE_DATABASE_URL="postgresql://mdse_live:${LIVE_PASSWORD}@127.0.0.1:${METADATA_PORT}/kraken"
docker compose -f infrastructure/compose/compose.dev.yaml exec metadata psql -U mdse_sync -d kraken -c 'TABLE schema_versions'
```

Port jest dostępny wyłącznie na 127.0.0.1. Jeśli 5432 jest zajęty, zmień METADATA_PORT przed startem. [Inicjalizacja](../../infrastructure/migrations/metadata/init.sh) na pustym wolumenie tworzy czytelnika i wykonuje [migrację](../../infrastructure/migrations/metadata/001.sql) w jednej transakcji. Ten sam SQL jest wkompilowany w sync. Na istniejącej bazie z rolami zastosuj go bez kasowania danych.

```sh
docker compose -f infrastructure/compose/compose.dev.yaml exec -T metadata psql -U mdse_sync -d kraken -1 -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/sql/001.sql
```

Uruchamiaj wybrane procesy osobno z odpowiednimi zmiennymi środowiska. Live wymaga aktywnej polityki dla pochodnych i działającego wejścia MDSE. Polecenie list pozwala sprawdzić bazę bez połączenia z Kraken.

```sh
cargo run -p market-kraken --bin market-kraken-sync -- list 0
MARKET__INGEST__ENABLED=true cargo run -p market-data-server -- --config configs/development.toml
cargo run -p market-event-console
cargo run -p market-kraken --bin market-kraken-sync
cargo run -p market-kraken --bin market-kraken-live
```

Po testach użyj `docker compose -f infrastructure/compose/compose.dev.yaml down`. Wolumen pozostanie dostępny.

## Procesy lokalne i CLI

Po `cargo build --workspace --release --locked` użyj binariów z target/release. Wskaż bazę migracji w KRAKEN_SYNC_DATABASE_URL i odrębnego czytelnika w KRAKEN_LIVE_DATABASE_URL. Dla serwera ustaw MARKET__INGEST__ENABLED=true. Ustawienia [adapterów](../../configs/kraken.toml) można nadpisać przez KRAKEN_CONFIG_PATH, następnie przez KRAKEN_ i nazwę klucza wielkimi literami. Przykład to KRAKEN_POLICY_SECONDS=10. KRAKEN_DERIVATIVES_WS wskazuje wyłącznie Unified. Przy aktywnej autoryzacji przekaż MARKET_API_TOKEN procesowi sync. Oba adaptery bez argumentów pracują jako usługi.

Poniższe polecenia przyjmuje market-kraken-sync. W kontenerze użyj prefiksu `docker compose exec market-kraken-sync market-kraken-sync`. Plik CSV musi być czytelny dla procesu, np. z dodatkowego montowania tylko do odczytu.

| Argumenty | Wynik |
|---|---|
| migrate, catalog | Migracja lub odświeżenie obu rynków. Jedna nieudana klasa nie blokuje drugiej |
| list [offset] | Globalna rewizja, następnie maksymalnie 1000 wpisów JSON, w tym seria, flagi, blokada Spot, stan historii i początek luki |
| classify ASSET KIND RANK_ID | Jawne przypisanie ID rankingu i klasy np. crypto lub stablecoin do zweryfikowanego aktywa. Kod XBT jest kanonizowany do BTC |
| bind UUID_KATALOGU UUID_M9 REWIZJA | Przed aktywacją zastępuje oczekujący UUID znanym UUID M9 po kontroli skal. Wymaga opóźnienia 5s |
| preview CSV REWIZJA, apply CSV REWIZJA | Porównanie i atomowe zastosowanie wyboru. Użyj globalnej rewizji z pierwszego wiersza list. Zestawienie ma mieć najwyżej 24 h i nagłówek jak [próbka](ranking.csv) |
| set UUID LIVE SYNC REWIZJA | Podaj true lub false dla obu flag. Ręczna zmiana chroni przed nadpisaniem przez ranking |
| register, once | Rejestracja i odczyt zwrotny albo rejestracja z pojedynczym cyklem historii |
| once UUID | Wznawia historię jednego zarejestrowanego instrumentu z aktywnym sync. Odmawia dla UUID spoza widoku subskrypcji. Nie rejestruje innych instrumentów |
| confirm UUID OD DO INTERWAŁ INPUT_REVISION EVIDENCE_ID | Po niezależnej weryfikacji kompletności zakresu UTC w ns, wyrównanego do interwału, operator poświadcza pokrycie. Polecenie zleca rebuild, sprawdza wynik i wykonuje flush. Po konflikcie ponownie sprawdź dane i wersję |

TOP 10 dotyczy dziesięciu różnych aktywów Spot/USD według dostarczonego rankingu kapitalizacji. Obie flagi są ustawiane. **Spot live jest zablokowany**, więc sam profil uruchamia historię i zero subskrypcji. Dla live wybierz jawnie właściwą serię pochodną przez set. Nigdy nie zastępuj pary kontraktem automatycznie. Rejestracja domyślnie włącza hybrid 1m, 1h i 4h.

## Diagnostyka i przywracanie

- Obie usługi udostępniają /health/live, /health/ready i /metrics na prywatnych portach 8091 (sync) i 8092 (live). Porównaj kraken_desired, kraken_active, kraken_blocked_spot, kraken_errors, kraken_reconnects, kraken_gaps i kraken_ack_us. Bieżące wartości dotyczą procesu. Sprawdź również logi i sync_progress. Po utracie PostgreSQL live używa ostatniej polityki maksymalnie przez skonfigurowany TTL podczas odpytywania.
- [Wejście i potwierdzenia](engine.md) są niezależne od konsoli. GET /api/v1/storage/ingest/stats pokazuje retencję, limity i liczniki. ACK oznacza widoczność buforowanego prefiksu. Po utracie ACK ponów żądanie. Po błędzie partial kontynuuj od processed. Nie omijaj niezgodności skal lub ID przez zmianę identyfikatora wykonania.
- Wykonuj spójne kopie rejestru i plików MDSE oraz osobny pg_dump -Fc bazy kraken po wstrzymaniu zapisu i flush. Odtwórz role, PostgreSQL oraz odpowiadający mu magazyn M9 przy wyłączonych adapterach. Sprawdź list, UUID, skale, rewizje, register i once przed wznowieniem live. Bez zachowanego katalogu przypisz istniejące UUID jawnie przed włączeniem flag.
- [Migracja 001](../../infrastructure/migrations/metadata/001.sql) korzysta z blokady transakcyjnej. Dane cenowe i treści ramek nie trafiają do tabel. Identyfikatory, rewizje, granice i kursory służą do wznowień. Rola mdse_live musi istnieć przed migracją, aby otrzymać SELECT na subscriptions. W Compose powstaje przy inicjalizacji pustego wolumenu. Sync w lokalnym Compose używa właściciela klastra, dla docelowego wdrożenia wydziel właściciela samego schematu.
- Zbyt stara historia i brak postępu wymagają sprawdzenia sync_gaps. Zapis strony i odczyt ID nie dowodzą kompletności. Porównaj niezależne źródło przed confirm. Przy odbudowie po utracie całej bazy wróć do spójnej pary kopii. M10 nie zmienia segmentów ani gwarancji trwałości M9.

### Reakcja na przerwę w odbiorze

Klient live oddziela komunikaty Unified od ramek sterujących. Sam Pong nie odnawia 30-sekundowego limitu aktywności strumienia. Po zmianie zestawu na otwartym połączeniu nowe subskrypcje mają własny czas na potwierdzenie. Licznik kraken_ws_ack_us mierzy ostatnie opóźnienie od odczytu wiadomości WS do rozliczenia partii danego symbolu, łącznie z normalizacją i ponowieniami. kraken_ack_us obejmuje ostatnią próbę wysłania.

Jeśli sync jest niedostępny, live łączy zakresy dla tego samego UUID w pamięci. Osobny wątek wysyła zgłoszenia i usuwa tylko wersję potwierdzoną kodem 202. kraken_pending_gaps pokazuje liczbę UUID oczekujących na odpowiedź. Limit to max_active. W razie przekroczenia limitu lub zamknięcia procesu sprawdź wpisy unreported gap i uzgodnij wskazane przedziały. Kolejka nie jest trwała. Awaria zasilania wymaga niezależnego sprawdzenia ostatniego zakresu. Przy live-only zgłoszenie pozostaje w PostgreSQL do decyzji operatora.
