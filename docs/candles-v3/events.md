# C11 — Powiadomienia ZeroMQ i serwis konsolowy

M9 wymaga wysłania wiadomości po każdym przyjętym trade, po każdym przyjętym
rekordzie importu direct oraz po każdej aktualizacji agregatu derived.
Dotyczy to zarówno świec otwartych, jak i zamkniętych. Osobny proces
market-event-console odbiera wiadomości i wypisuje każdą jako jeden wiersz
JSON na stdout. Diagnostyka trafia na stderr. Proces nie otwiera plików
silnika, nie agreguje danych i nie pobiera ich od dostawcy.

## Kontrakt v1

| event | Kiedy wysłać | data |
|---|---|---|
| trade.accepted | Każdy przyjęty wiersz, także przy mode=off | Pełny trade z typem i sekwencją |
| candle.received | Każdy przyjęty snapshot direct | Pełna świeca direct i wynik inserted, updated lub unchanged |
| candle.aggregated | Każde przeliczenie live po unikalnym wykonaniu dla każdego aktywnego interwału, zamknięcie zegarem lub publikacja zmienionego wyniku odbudowy | Pełna świeca derived |

Jedna ramka UTF-8 JSON na zdarzenie. Koperta zawiera schema_version=1,
event, instrument_id i data. W data stosuj nazwy, precyzję liczb i null
z [REST](api.md). Świeca zawiera także interval, start_ts, end_ts, source,
state, revision, coverage, stale, OHLCV i statystyki. Przykład transakcji:

```json
{"schema_version":1,"event":"trade.accepted","instrument_id":"019b2a1c-7f10-7000-8000-123456789abc","data":{"exchange_ts":"1797465610000000000","receive_ts":"1797465661000000001","price":"10000","quantity":"2","side":"buy","trade_id":"t0","trade_type":"fill","sequence_id":"100"}}
```

- Wydawaj wiadomości dopiero po publikacji odpowiadającego im zapisu lub
  wyniku w silniku. Przy częściowym przyjęciu uwzględnij tylko przyjęte pozycje.
  Nie czekaj na flush. W obrębie UUID zachowaj kolejność przetwarzania.
  Dla danego ticka najpierw wyślij trade, następnie jego agregaty.
- Dwa unikalne ticki w jednym batchu i trzy aktywne interwały dają dwa
  trade.accepted oraz sześć candle.aggregated, nawet w tych samych oknach.
  Zachowaj kolejne wartości pośrednie. Odczyt REST po publikacji batcha
  może już zwracać ostatnią wartość. Duplikat pominięty przez agregator
  nie generuje dodatkowej aktualizacji derived.
- Dla spóźnionego trade zgłoś przyjęcie od razu. Po naprawie wyślij wynik
  każdego zmienionego okna. Sam znacznik dirty nie jest przeliczeniem.
  Replay nie emituje historycznych ticków ani kroków pośrednich. Sam odczyt,
  flush, kompresja i niezmieniona odbudowa nie generują zdarzeń.
- Serwer wysyła przez PUSH, jeden proces konsolowy odbiera przez PULL.
  Pojedynczy worker posiada gniazdo nadawcze. Ogranicz liczbę i bajty
  wiadomości w kolejce, rozmiar ramki, bufory gniazd i czas oczekiwania.
  Rezerwuj budżet na cały przyrost przed przyjęciem danych. Przy braku
  miejsca zastosuj ograniczone oczekiwanie lub 429 BACKPRESSURE przed
  przyjęciem. Dla zamknięć i napraw zachowaj pracę do ponowienia.
- Przy niedostępnym odbiorcy ponawiaj niewysłane wiadomości z ograniczonej
  kolejki. Raportuj jej rozmiar, opóźnienie, błędy i niewysłane wiadomości
  przy zamykaniu. Nie wykonuj operacji sieciowych pod blokadą silnika.
  Sukces REST oznacza widoczność i przekazanie zdarzeń do kolejki.
  Wysłanie do gniazda nie potwierdza wypisania na stdout. Awaria procesu
  lub zerwanie połączenia może spowodować utratę wiadomości. Brak trwałego
  dziennika, potwierdzeń odbiorcy i gwarancji exactly-once.

## Ograniczenia i obsługa błędów

[Przykładowa konfiguracja](examples/config-fragment.toml) określa limity
obu procesów. Przed przyjęciem uwzględnij liczbę interwałów i rozmiar danych.
Jeżeli nawet pusta kolejka nie pomieści batcha, zwróć 413 BATCH_TOO_LARGE.
Przy chwilowym przeciążeniu stosuj 429. Zachowaj zasoby dla zamknięć i napraw.
Odbiorca sprawdza długość ramki, wersję, typ i wymagane pola. Odrzuca błędną
wiadomość, zgłasza błąd na stderr i kontynuuje pracę. Nie wypisuje surowych
uszkodzonych danych. [Test T11](../testing.md) obejmuje również uruchomienie
obu procesów w Compose.
