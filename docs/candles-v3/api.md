# REST · rozszerzenia /api/v1

Dotychczasowe ścieżki pozostają czynne. Zachowaj dotychczasowe zasady dostępu, limity, błędy JSON i stronicowanie. M9 nie wprowadza dodatkowych ról. Wszystkie czasy, ceny, ilości, sekwencje i duże liczniki przesyłaj jako dziesiętne stringi. Rewizje konfiguracji i świecy to dodatnie liczby całkowite do 2^53−1. Serwer odrzuca ich przepełnienie.

## Metadane

POST /api/v1/instruments akceptuje dodatkową sekcję candles. GET /api/v1/instruments/{uuid} domyślnie zwraca konfigurację i rewizję (0 dla braku). Zmiana przez PUT /api/v1/instruments/{uuid}/candles z If-Match: "0" dla pierwszej zmiany lub ostatnim ETag. Pełne zastąpienie sekcji, bez zmiany skal.

```json
{"mode":"hybrid","intervals":["1m","1h","4h"],"allowed_lateness":"5s"}
```

200 z nową konfiguracją, revision, effective_from_ns i nagłówkiem ETag. 412 dla nieaktualnej rewizji, 428 dla braku warunku. Powtórzenie niezmienionej konfiguracji z aktualną rewizją nie inicjuje ponownej odbudowy.

## Transakcje

POST /api/v1/trades rozszerza trade o opcjonalne trade_type i sequence_id. Wejściowe type jest aliasem trade_type. Sprzeczne wartości dają 422. Brak side lub typu oznacza unknown. Stare żądania i projekcje pozostają poprawne. GET trades pozwala jawnie odczytać nowe kolumny. [Przykładowy batch](examples/trades.json).

## Import bezpośredni

POST /api/v1/candles przyjmuje [batch](examples/direct.json) dla jednego instrumentu i interwału. Nie wymaga żadnego trade. Zapisuje tylko direct. Osobne interwały wymagają osobnych wpisów. Import 1m sam nie generuje 1h.

- Wymagane w rekordzie: start_ts, open, high, low, close, volume, state, revision. end_ts wylicza serwer. state to open lub closed. coverage opcjonalne. Ceny jak w trades. Ilości i liczniki nieujemne. low ≤ min(open,close) ≤ max(open,close) ≤ high. Wymagaj wyrównania czasu, zgodności interwału i sensownego zamknięcia (end ≤ teraz dla closed).
- Opcjonalne trade_count i trzy wolumeny stron. Jeśli podano buy i sell, brakującą resztę przypisz do unknown po walidacji. Przy jednym polu odrzuć niejednoznaczny rozkład. Podobnie trzy liczniki wymagają trade_count. Jawne zero jest informacją. Brak rozkładu zwracaj jako null, delta_volume także null. by_type opcjonalne jako kompletny rozkład spójny z licznikami i stronami. Delta jest polem wynikowym.
- Każde żądanie podaje pełny snapshot wartości. Pierwsza rewizja 1. Wyższa zastępuje poprzednią, nigdy nie dodaje przyrostu. Ta sama rewizja i identyczna znormalizowana treść daje unchanged. Inna treść pod tą samą rewizją lub starsza rewizja daje 409. Przejście closed → open zabronione. Korekta closed → closed wymaga wyższej rewizji i correction_reason. Nowy brak opcjonalnych danych nie dziedziczy statystyk ze starej rewizji.
- Waliduj cały batch przed przyjęciem, odrzuć powtórzone klucze w batchu. Dla częściowego błędu I/O raportuj przyjęte pozycje jak w v2. Jedna logiczna operacja aktualizacji na klucz. 200 wskazuje widoczność, zgodnie z polityką buffered v2.

```json
{"inserted":1,"updated":0,"unchanged":0,"durability":"buffered"}
```

## Odczyt

GET /api/v1/candles/{uuid}?interval=1m&from=1797465600000000000&to=1797465720000000000&source=effective&include_open=true

Wymagane interval, from i to odnoszą się do start_ts w [from,to). Opcje source=effective|direct|derived, include_open=true domyślnie, strict=false, columns, limit, cursor. Sortuj po start_ts rosnąco. Filtr explicit source nie korzysta z drugiego źródła. strict=true zgłasza 409 INCOMPLETE_DATA przy stale, coverage innym niż complete lub znanej luce dla żądanego zakresu. Brak rekordu nie dowodzi braku transakcji.

200 zwraca instrument_id, interval, items, next_cursor i warnings. Element zawiera start_ts, end_ts, source, state, revision, coverage, stale, opcjonalne reason, OHLCV i statystyki z [kontraktu](aggregation.md). Projekcja zawsze zachowuje identyfikację, wersję, stan i informacje o jakości. Nieznane opcjonalne metryki zwracaj jawnie jako null. Wzorcowy fragment elementu przy imporcie:

```json
{"start_ts":"1797465600000000000","end_ts":"1797465660000000000","source":"direct","state":"closed","revision":1,"coverage":"unverified","stale":false,"open":"10000","high":"10500","low":"9900","close":"10300","volume":"50","trade_count":null,"buy_volume":null,"sell_volume":null,"unknown_volume":null,"delta_volume":null,"buy_count":null,"sell_count":null,"unknown_count":null,"by_type":null}
```

Kursor wiąże filtry, UUID i wersję odczytu. Zmiana wyniku unieważnia kursor zgodnie z 409 CURSOR_STALE. Do odświeżania bieżącego wykresu pobieraj ponownie ostatnie okna, zastępując element K. Porównuj parę (source, revision), bo zmiana źródła może zmniejszyć numer rewizji. Rewizję derived zwiększa zmiana treści, jakości lub stanu. Niezmieniony replay jej nie zwiększa. Dla direct stale wynikające z upływu czasu odświeżaj niezależnie od rewizji dostawcy.

## Operacje utrzymaniowe

- POST /api/v1/candles/{uuid}/rebuild przyjmuje interval, from, to (pełne okna) i dry_run. 202 zwraca job_id. GET /api/v1/candles/jobs/{job_id} zwraca status queued/running/completed/partial/failed, liczbę zmienionych okien i listę zakresów pominiętych z przyczyną. Nie modyfikuj direct. Ogranicz pamięć, liczbę zadań i długość raportu.
- PUT /api/v1/storage/trades/{uuid}/coverage przyjmuje from, to, status=complete|partial|unverified, evidence_id i input_revision z inspekcji trades. 409 przy zmianie danych. Zapisuj dowód i rewizję. Ponowienie jest idempotentne. Przy zmianie pokrycia odśwież affected derived. Deklaracja dotyczy całego zakresu UTC. Complete wymaga ciągłego pokrycia okna, konflikt rozstrzyga najnowsza zaakceptowana deklaracja dla części wspólnej. Nie sugeruj weryfikacji pełności przez samą bazę.
- GET /api/v1/storage/candles/{uuid}/stats oraz /partitions i /segments pod tym samym prefiksem instrumentu. Szczegóły przez /api/v1/storage/candles/{uuid}/partitions/{partition}/segments/{segment}. Wymagane interval i source=direct|derived. Obsłuż filtry z v2. Pokaż rozmiary, generacje, liczbę fizycznych wersji i widocznych świec osobno, open, closed, stale, needs_backfill, ostatnie zamknięcie i opóźnienie. Istniejące /storage/datasets, /storage/stats, /storage/flush obejmują candles. Flush nie zamyka okna przed czasem.

## Okresowe uzupełnianie danych

Osobny klient porównuje dane dostawcy z odczytem konkretnego źródła i inspekcją. Dla aktywnego direct wysyła brakujące wartości lub pełne korekty przez POST /api/v1/candles. Dla derived uzupełnia dostępne brakujące wykonania przez POST /api/v1/trades w granicach retencji. Sprzeczna treść pod istniejącym ID pozostaje konfliktem. Potwierdza coverage tylko z dowodem kompletności i aktualną input_revision. W razie potrzeby zleca rebuild i sprawdza wynik zadania. Sam import OHLCV nie potwierdza kompletności trades.

## Błędy i obserwowalność

400 INVALID_INTERVAL, 404 INSTRUMENT_NOT_FOUND, 409 SOURCE_DISABLED, REVISION_CONFLICT, TRADE_ID_CONFLICT, 422 INVALID_OHLC, MISALIGNED_WINDOW, INVALID_BREAKDOWN, NUMERIC_OVERFLOW, 429 BACKPRESSURE, 503 RECOVERY_IN_PROGRESS. Pozostałe jak w v2. Dla błędu rekordu podaj indeks i pole. Ujmij wszystkie odpowiedzi, opcjonalne pola i enumy w OpenAPI oraz kliencie Rust.
