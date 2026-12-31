# M11 — Rejestr i działanie serwera

Wymagania [ADR 0020](../decisions/0020-m11-postgres-registry.md) i [ADR 0021](../decisions/0021-m11-registry-consistency.md). Stan weryfikacji opisuje [instrukcja](runbook.md).

## E01. Granice odpowiedzialności

| Komponent | Odpowiedzialność |
|---|---|
| market-types | Wspólne identyfikatory, skale i wartości domenowe bez zależności wewnętrznych. |
| market-metadata | Nowy crate z repozytoriami, transakcjami, pulą, migracjami, zapytaniami i typowanymi błędami. Może używać market-types. Bez zależności od serwera i klienta HTTP. |
| market-storage | Przyjmuje zweryfikowany rejestr i spójne zmiany przez interfejs domenowy. Obsługuje kolumny, indeksy, agregację i lokalne pokrycie. Testy biblioteki i benchmarki korzystają z rejestru w pamięci. |
| market-data-server | Składa rejestr, storage, repozytoria i transporty. Jedyny właściciel zmian aktywnej konfiguracji MDSE. Udostępnia REST. |
| market-kraken-sync i live | Sync aktualizuje katalog i postęp, używa wspólnych operacji polityki, realizuje zadania i wywołuje rejestr przez REST. Live czyta dozwolony widok. |
| market-protocol i market-client | Kontrakty transportowe bez SQL oraz klient Rust. Brak wymogu sterownika PostgreSQL u klienta. |

Migracje pozostają w infrastructure/migrations/metadata. Oddzielić rolę instalacji i DDL od ról działania. Serwer odczytuje katalog i diagnostykę, zapisuje rejestr, dozwolone metadane, polityki i polecenia. Sync nie zmienia bezpośrednio tabel engine. Live może odczytywać wyłącznie swój widok. Hasła i pełne URI nie mogą trafić do logów, błędów, metryk ani historii. Ograniczyć pulę, oczekiwanie na połączenie, zapytania, czas blokad, kolejki i rozmiar wyników. Praca SQL nie zajmuje wątku właściciela zapisu innych instrumentów.

## E02. Schemat engine

Identyfikatory domenowe to UUID v7. Rewizje są nieujemne i rosną ze sprawdzeniem przepełnienia. Czas operacyjny to timestamptz UTC, granice danych i opóźnienia w ns to bigint. Znak ? dopuszcza NULL.

| Tabela | Klucze, kolumny i znaczenie |
|---|---|
| storage_instances | id PK powiązany z katalogiem głównym, name nazwa, description? opis, storage_format_version oczekiwana wersja, created_at i updated_at znaczniki administracyjne, last_started_at? ostatni prawidłowy start. |
| instrument_registry | instrument_id PK to UUID MDSE. storage_instance_id FK właściciel. listing_id? unikalny FK do catalog.instrument_listings, równy instrument_id jeśli podany. price_scale i quantity_scale to niezmienne smallint zgodne z walidacją M9. status cyklu życia, write_enabled i read_enabled domyślnie true, revision wersja rejestru, applied_revision? ostatnia zastosowana wersja, created_at, updated_at, archived_at? czas archiwizacji. |
| candle_settings | instrument_id PK/FK, mode według M9, allowed_lateness_ns nieujemne opóźnienie, revision wersja ustawień świec, created_at i updated_at. Brak ustawień oznacza off zgodnie z M9. |
| candle_intervals | PK (instrument_id, interval_code), FK do candle_settings. enabled aktywność, enabled_at i disabled_at? zmiany administracyjne, revision wersja zestawu. Granica aktywacji w czasie danych jest odrębna od czasu administracyjnego. |
| configuration_history | id bigint PK, instrument_id FK, configuration_type rodzaj zmiany, revision wersja rejestru, previous_value? i new_value ograniczone JSONB bez sekretów, change_reason? uzasadnienie, changed_by? proces, changed_at czas zatwierdzenia, operation_id unikalny identyfikator operacji, activation_ns? granica M9, apply_state stan, applied_at? potwierdzenie, error_code? diagnostyka. Jedna operacja zmiany zestawu ma jedną historię i jeden wynik. |
| retention_policies | Projekt rezerwy. id PK, instrument_id FK, dataset trades/candles, interval_code? dla świec, enabled, retention_seconds? dodatni czas lub NULL dla bezterminowej polityki, revision, updated_at. Jeden wpis na zakres, także dla NULL. Bez aktywacji kasowania i zapisu polityk w M11. |

Każdy zarejestrowany instrument ma własną rewizję rejestru. Zmiana świec zwiększa również wersję ustawień świec według M9. Zachowujemy niezależność rewizji świec direct i derived, wejścia do rebuild, konfiguracji świec, katalogu i polityki pobierania. Nie zwiększamy licznika zmiany za samo ponowienie. Dane nagłówków i interwały z jednej rewizji są widoczne razem. Wartości historyczne nie są edytowalne poza statusem realizacji operacji.

## E03. Start, budżety i działanie

1. Wczytać lokalne ustawienia procesu, sprawdzić politykę listenera i uzyskać blokadę właściciela. Oczekiwanie na bazę może udostępniać diagnostykę. Przed weryfikacją bez zapisu danych rynkowych, rejestracji, retencji ani przyjmowania ramek do późniejszego odtworzenia.
2. Zweryfikować migracje, tożsamość magazynu, wersję layout i zgodność rejestru z katalogami trades i candles. Ładować stronami w jednym spójnym obrazie. Rezerwować pamięć na wpisy, wersje przypięte przez czytelników i publikację zmian. Nie pobierać katalogu wszystkich ofert. Brak budżetu oznacza niegotowość z diagnostyką, bez częściowego startu.
3. Brak katalogu fizycznego dla poprawnego instrumentu bez danych nie wymaga segmentu. Nieznany katalog UUID, konflikt skal z potwierdzonymi metadanymi lub niezgodność magazynu blokują start bez naprawy przez zgadywanie. Przywrócić pokrycie, rozliczyć operacje pending i wznowić kontrolę rewizji przed gotowością.
4. Nie wykonujemy SQL na ścieżce pojedynczego trade, importu direct, batchu REST/ZeroMQ, agregacji, odczytu znanego instrumentu bez rozszerzeń, flush ani kompresji. Także nieznany UUID nie powoduje doraźnego pobrania z bazy. Oddzielić sondy połączeń od operacji na danych.
5. write_enabled steruje nowym zapisem rynkowym przez wszystkie transporty. read_enabled steruje odczytem danych rynkowych. Obie flagi nie zastępują uwierzytelniania. Wyłączenie nie usuwa danych i nie przerywa utrwalania przyjętych operacji. Nadal dostępna jest diagnostyka i możliwość ponownego włączenia. Archiwizacja jest logiczna, nie oznacza usunięcia segmentów.

## E04. Zmiana i naprawa

- Najpierw sprawdzić domenę, oczekiwaną rewizję, status i dostępny budżet. Serializować zmiany dla UUID, zatrzymać przyjęcie nowych operacji zależnych od zmiany, rozliczyć wcześniejsze partie i ustalić granicę aktywacji M9. Zachować przypięte wersje dla rozpoczętych odczytów.
- W jednej transakcji porównać rewizję i zapisać ustawienia, cały zestaw interwałów, granicę i historię pending. Wycofanie przed commit pozostawia poprzedni stan. Przy utracie odpowiedzi po commit sprawdzić operation_id i treść przed ponowieniem. Konflikt treści dla tego samego ID odrzucić.
- Po commit zastosować lokalne skutki według granicy M9, zachować coverage.toml, opublikować spójną wersję w RAM, oznaczyć applied i zaktualizować applied_revision. Dopiero wtedy odblokować i potwierdzić. Nie dopuszczać do użycia wersji pending przez widok subskrypcji. Błąd nie może skutkować jednoczesną pracą na dwóch konfiguracjach.
- Po awarii rozpoznać, czy lokalne skutki dla danej rewizji już zastosowano. Odtworzyć brakujące kroki idempotentnie, bez przesuwania granicy, podwójnych świec lub zgubienia luk. Niezgodność niepozwalająca na automatyczne rozstrzygnięcie oznacza conflict i wymaga operatora. Nie deklarować atomowości SQL z plikami ani dodatkowej trwałości ACK.
- Powiadomienia mogą przyspieszać aktualizację. Okresowe sprawdzanie rewizji i pełne uzgodnienie po reconnect są obowiązkowe. Bezpośrednie zmiany SQL rejestru poza protokołem są niedozwolone.

## E05. Dostępność

| Stan | Zachowanie |
|---|---|
| Brak bazy przy starcie | Liveness działa, readiness HTTP 503. Ponowienia z rosnącym ograniczonym odstępem i obsługą SIGTERM. Brak rezerwowego odczytu TOML. |
| Utrata SQL po poprawnym starcie | Readiness ścieżki danych pozostaje 200 dla działającego silnika, metryki zgłaszają degradację metadata. Znane uzgodnione UUID pracują dalej. Żądania wymagające bazy zwracają 503 bez częściowego sukcesu. TTL live M10 wciąż obowiązuje. |
| Nierozliczona zmiana jednego UUID | Odrzucić operacje na tym UUID jako tymczasowo niedostępne, pozostałe pracują. Nie buforować nieograniczonych żądań. |
| Powrót bazy | Sprawdzić instancję, wersje i listę zmian. Nie akceptować starszej lub obcej bazy. Konflikt tożsamości magazynu oznacza niegotowość i zatrzymanie nowych operacji na danych do wyjaśnienia. |
| Zamykanie bez SQL | Zatrzymać przyjęcia, opróżnić kolejki i wykonać lokalny flush według dotychczasowych limitów. Nowy start ponownie wymaga SQL. |

Raportować dostępność bazy, gotowość rejestru, liczbę i bajty wpisów, oczekujące zmiany, konflikty, czas ładowania, błędy puli, ponowienia i ostatnie udane uzgodnienie. Ograniczyć liczbę etykiet metryk. Bez UUID jako etykiety czasu wykonania.
