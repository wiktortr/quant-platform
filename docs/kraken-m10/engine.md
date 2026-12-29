# M10 — rozszerzenia MDSE

Opis dotyczy implementacji [ADR 0018](../decisions/0018-m10-kraken.md). M9 zachowuje dotychczasowe REST, import direct i powiadomienia ZeroMQ.

## E01. Wspólny zapis dostawcy

Dodaj w market-storage operację przyjmującą jeden UUID i ograniczoną partię znormalizowanych transakcji. Wywołują ją dwa adaptery market-data-server. Live korzysta z ZeroMQ, historia z  `POST /api/v1/ingest/trades`. Wspólne modele żądania i wyniku należą do market-protocol. Uaktualnij market-client i OpenAPI przy implementacji. Silnik nie łączy się z giełdą ani PostgreSQL.

- Rejestracja i konfiguracja świec używają REST M9. Sprawdź UUID, skale oraz rewizję ustawień przed przyjęciem. Dla live obsługuj także mode=off. Rewizja polityki PostgreSQL służy diagnostyce adaptera. Silnik weryfikuje swoją lokalną rewizję ustawień.
- Właściciel zapisu sprawdza duplikaty w tej samej kolejce co zapisy REST M9, zmiany konfiguracji i odbudowy. Przeszukuje także aktywny bufor, surowe dane sprzed aktywacji i segmenty skompresowane. Obsługa jest niezależna od włączenia agregacji. Ponowienie po restarcie i zmiana batch_id podlegają tej samej regule.
- Identyczne wykonanie według UUID + trade_id i pól [M9](../candles-v3/aggregation.md) z innym receive_ts jest duplikatem. Pomiń je w nowej operacji przed dopisaniem do archiwum. Zmiana treści pod tym samym ID zgłasza konflikt bez nadpisania. Zachowaj istniejące zachowanie `POST /api/v1/trades` M9. Gwarancja dotyczy zakresu zachowanych danych, poza retencją zwracaj jawny błąd.
- Zatwierdzaj nowe trades razem ze wszystkimi aktywnymi agregatami albo ich znacznikami naprawy. Zarezerwuj budżet i kolejkę zdarzeń przed publikacją. Tylko nowe przyjęte wykonania generują trade.accepted i odpowiednie aktualizacje derived. Powtórzenie istniejącego zapisu nie generuje kolejnego zdarzenia. Import direct nadal realizuje kontrakt M9, w tym wynik unchanged po rzeczywistym ponowieniu POST.
- Po ACK odczyt REST widzi zaakceptowane dane, także przed flush. Zapis buforowany zachowuje model utraty danych M9. Brak gwarancji exactly-once na całej trasie.

## E02. Normalizacja w adapterach

Zachowaj kontrakt TradeRecord M9. Parsuj liczby dziesiętne dokładnie, sprawdzaj zakres i64 i skale bez zaokrąglania przez f64. Używaj czasu wykonania UTC w ns, oddzielnego czasu odbioru i ilości w jednostce przypisanej do UUID. Nie dodawaj liczby kontraktów do ilości aktywa bazowego. Dla pochodnych waliduj mnożnik i rodzaj kontraktu. Zmiana jednostki blokuje zapis do istniejącej serii.

Normalizuj stronę agresora oraz typ wykonania. Nie mapuj market/limit na trade_type. Dla obu wejść uzgodnij wspólną reprezentację brakujących pól i precyzję czasu na podstawie próbek tego samego wykonania. Numer wiadomości WS nie jest automatycznie sequence_id wykonania. Użyj stabilnego identyfikatora giełdy w przestrzeni rynku i serii. Porównaj reprezentacje REST/WS dla Spot i pochodnych. W razie braku wspólnej tożsamości wstrzymaj import pokrywających się transakcji, pozostaw lukę i alarm. Nie deduplikuj tylko po czasie, cenie i ilości.

## E03. Oddzielny kanał wejściowy ZeroMQ

Domyślnie wyłączony. Po włączeniu market-data-server wiąże ROUTER na prywatnym adresie, lokalnie tcp://127.0.0.1:5557. Proces live łączy DEALER. M9 PUSH na 5556 pozostaje odrębny. Nie wystawiaj portu ingest publicznie. Używaj prywatnej sieci Compose bez publikacji portu na hoście. Pozostaw zasady dostępu REST bez zmian. Wymagaj jawnej konfiguracji zaufanego interfejsu dla nasłuchu poza loopback.

Jedna ramka aplikacyjna UTF-8 JSON na partię oraz jedna na odpowiedź. Tożsamość routingu ZeroMQ pozostaje poza JSON. Przykładowe żądanie z syntetycznym wykonaniem dla skal 2 i 0 oraz rewizji 1 ma postać

```json
{
  "schema_version": 1,
  "operation": "ingest.trades",
  "batch_id": "live-session-42-0001",
  "instrument_id": "019b2a1c-7f10-7000-8000-123456789abc",
  "price_scale": 2,
  "quantity_scale": 0,
  "settings_revision": 1,
  "trades": [
    {"trade_id":"spot:fixture:123","exchange_ts":"1797465610000000000","receive_ts":"1797465610010000000","price":"10500","quantity":"4","side":"buy","trade_type":"unknown","sequence_id":null}
  ]
}
```

Odpowiedź dla pierwszego przyjęcia

```json
{"schema_version":1,"batch_id":"live-session-42-0001","status":"ok","processed":1,"inserted":1,"duplicates":0,"retryable":false,"error":null,"error_index":null}
```

- `batch_id` jest niepustym identyfikatorem korelacji do 128 bajtów. Wysyłaj jedną nierozliczoną partię na UUID i ogranicz liczbę równolegle obsługiwanych UUID. Zachowaj kolejność w obrębie źródła i UUID. Weryfikuj korelację i odrzucaj spóźnione odpowiedzi dla zakończonych partii.
- `processed = inserted + duplicates` określa długość rozliczonego prefiksu w kolejności pierwotnego żądania. Dla ok obejmuje całą partię. Dla partial jest dodatni i mniejszy od jej długości. Dla rejected wynosi 0. Zwróć kod błędu i indeks pierwszej nierozliczonej pozycji, jeżeli jest znany. Błąd walidacji całej partii nie zmienia danych. Wadliwa ramka bez możliwego do odczytania ID dostaje ograniczony błąd protokołu z batch_id=null.
- Dla partial ponawiaj tylko nierozliczony sufiks z nowym batch_id po usunięciu przyczyny. Po utracie ACK ponów tę samą partię i ID. Wynik może wtedy zawierać duplicates. Nie wnioskuj o przyjęciu z samego send. Po wyczerpaniu prób zgłoś lukę.
- REST i ZeroMQ stosują te same kody domenowe. REST dla ok zwraca 200, dla partial 200 z jawnym statusem i przyczyną. Dla rejected stosuj 400 dla złej ramki, 404 dla nieznanego UUID, 409 dla konfliktu ID, skal lub rewizji, 413 dla zbyt dużej partii, 422 dla błędów danych i retencji, 429 dla przeciążenia i 503 dla chwilowej niedostępności. Tylko chwilowe odmowy ponawiaj automatycznie. Przy 413 dziel partię, za duży pojedynczy rekord oznacz jako błąd. Przy konflikcie konfiguracji odśwież mapowanie przed wznowieniem.

## E04. Granice zasobów i operacje

Ustal niezależne limity bajtów, liczby rekordów, ramek, HWM obu gniazd, czasu ACK, liczby prób, pamięci na serializację, oczekujących zadań i równoległych zapytań. Weryfikuj przed alokacją, ustaw limit odbioru na gnieździe. Nie przyjmuj części interwałów po błędzie rezerwacji. Przy przeciążeniu ogranicz najpierw historię, zachowaj zasoby dla live, zamknięć i napraw. Gdy nie można spowolnić giełdy, zamknij sesję kontrolowanie i zgłoś zakres do uzgodnienia. Nie buforuj bez ograniczeń.

Udostępnij przez inspekcję MDSE limity ingest, retencję, liczniki accepted, duplicates, conflicts, partial, odrzuceń i opóźnienie obsługi. Procesy raportują rewizję katalogu, oczekiwane i potwierdzone subskrypcje, wiek heartbeat, reconnect, ACK, stan kolejek, opóźnienie synchronizacji, luki i najstarszy nierozliczony zakres. Szczegóły per UUID w ograniczonym stronicowanym widoku lub CLI. Nie umieszczaj ID transakcji w etykietach metryk.

Przy SIGTERM zatrzymaj dopływ, rozlicz przyjęte partie do limitu czasu, odnotuj niepewny zakres i dopiero potem zamknij odbiornik MDSE. Konsola pozostaje dostępna podczas opróżniania kolejki wyjściowej. Po restarcie uzgodnij niezależnie ostatni trwały zakres.
