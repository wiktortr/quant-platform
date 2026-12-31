# M11 — REST API metadanych i sterowania

Kontrakt docelowy [ADR 0022](../decisions/0022-m11-rest-access.md). Prefiks wszystkich ścieżek w tabelach to `/api/v1`. [OpenAPI](../openapi.json) opisuje dostępne ścieżki M11. Stan weryfikacji podaje [instrukcja](runbook.md). Publiczny kontrakt oznacza interfejs klientów w izolowanym środowisku.

## A01. Wspólne reguły

- Serwer zwraca JSON zgodnie z konwencjami [API M9/M10](../api.md). UUID v7 w postaci kanonicznej, kody słowników stabilne, wartości dokładne i ns jako dziesiętne teksty. Daty administracyjne RFC 3339 UTC. Daty kalendarzowe YYYY-MM-DD. Rewizje konfiguracji zgodne z limitem M9 do 2^53−1. Nie konwertować czasu nanosekundowego przez float.
- Listy nowych zasobów zwracają items i next_cursor, maksymalnie 100 elementów, domyślnie 25. Stały porządek z ID rozstrzygającym remis. Kursor powiązany z filtrami i wersją. Stary kursor daje 409 CURSOR_STALE. Zachować limity ciała, odpowiedzi, równoległości i czasu. Bez udostępniania dowolnych kolumn SQL i parametrów sortowania spoza listy.
- Nowe zasoby wersjonowane zwracają ETag. Dla PUT i PATCH wymagamy If-Match, poza operacjami polityki i wyboru z globalnym expected_revision w ciele. Brak warunku HTTP daje 428, stary ETag 412, konflikt globalnej rewizji 409. Nowe edytowalne rekordy katalogu wymagają własnej rewizji zmienianej atomowo z edycją. Nie utożsamiać jej z wersją wyszukiwarki.
- POST tworzący rekord zwraca 201 i Location, odczyt lub skuteczna zmiana 200, przyjęcie zadania 202 i Location. Dla ponawialnych nowych poleceń stosować Idempotency-Key powiązany z operacją i treścią. Powtórzenie zwraca tę samą tożsamość, inna treść z tym samym kluczem daje 409. Dotychczasowy POST rejestracji zachowuje zachowanie M9.
- Odrzucać nieznane pola i próby modyfikacji chronionych właściwości. 400 dla błędnego formatu, 404 dla braku zasobu, 409 dla konfliktu stanu, 413 dla przekroczenia rozmiaru, 422 dla błędu domeny, 429 dla przeciążenia i 503 dla wymaganej niedostępnej bazy lub nieuzgodnionego UUID. Błąd nie ujawnia zapytania SQL, hasła ani stosu. Zmiana niedokończona zwraca identyfikator operacji do sprawdzenia w historii.
- Pokrycie domeny nie oznacza uniwersalnego CRUD. Dane obliczane, migracje, dzierżawy, stan wykonania i audyt mają określonych właścicieli. Nie wystawiać DELETE usuwającego historię ani arbitralnych zapisów do tabel technicznych.

## A02. Dostawcy, instrumenty i wyszukiwanie

| Metody | Ścieżki | Zakres |
|---|---|---|
| GET, POST | `/providers`, `/exchanges`, `/assets` | Lista i tworzenie według słownika. Sam wpis nie uruchamia nowego adaptera. |
| GET, PATCH | `/providers/{id}`, `/exchanges/{id}`, `/assets/{id}` | Szczegóły, edycja opisów, dopuszczalnych statusów i klasyfikacji z walidacją powiązań. |
| GET | `/providers/{id}/feeds`, `/providers/{id}/instruments`, `/exchanges/{id}/instruments` | Feedy i listingi ograniczone do właściciela lub giełdy. |
| GET | `/asset-classes`, `/asset-kinds`, `/asset-sub-kinds`, `/instrument-types`, `/issuers`, `/issuers/{id}` | Słowniki i emitenci. Podtypy filtrowane po kind. Dla assets wspólny filtr kind i sub_kind. |
| GET, POST | `/catalog/instruments` | Lista definicji ekonomicznych i tworzenie ręczne z typowanym rozszerzeniem. |
| GET, PATCH | `/catalog/instruments/{id}` | Definicja, szczegóły rodzaju, emitent, identyfikatory, źródło opisów i ręczne korekty. Usunięcie korekty przez NULL. |
| GET | `/catalog/instruments/{id}/listings`, `/catalog/instruments/{id}/identifiers` | Źródła i identyfikatory z okresem ważności. |
| GET | `/catalog/instruments/{id}/derivatives`, `/catalog/instruments/{id}/options` | Pochodne i łańcuch opcji według terminu, strike, strony oraz ID. Bez wyceny i Greeks. |
| GET | `/catalog/listings`, `/catalog/listings/{id}` | Stan źródła, aliasy, parametry deklarowane przez dostawcę, możliwości i powód blokady. |
| GET | `/catalog/search` | Parametr q, filtry, sortowanie i stronicowanie [B04](behavior.md). |

Przykłady zapytań to `/assets?kind=crypto&sub_kind=stablecoin`, `/catalog/search?q=BTC&provider=KRAKEN` i `/catalog/search?tradable=false&instrument_type=INTEREST_RATE`. Parametry filtrów to provider, feed, exchange, asset_class, instrument_type, kind, sub_kind, currency, country, issuer, tradable, live, history, status, active, underlying_id, option_type, strike_from, strike_to, expiry_from, expiry_to. Wyszukiwarka zwraca oba UUID dla listingu. Samodzielne definicje bez źródła można znaleźć przez listę katalogu.

## A03. Rejestr i konfiguracja

| Metody | Ścieżki | Zakres |
|---|---|---|
| GET, POST | `/instruments` | Rejestr MDSE, filtrowanie i rejestracja ręczna albo z listingiem. Filtry provider, exchange, instrument_type, status i listing_id. |
| GET, PATCH | `/instruments/{uuid}` | Dotychczasowe szczegóły, opcjonalne rozszerzenia, zmiana stanu administracyjnego. Zakaz zmiany UUID, magazynu i skal. |
| GET, PUT | `/instruments/{uuid}/settings` | Pełny zestaw flag read_enabled i write_enabled, rewizja rejestru. |
| GET, PUT | `/instruments/{uuid}/candles` | Nowy GET i zachowany PUT M9. ETag rewizji świec, If-Match początkowo "0", pełna zamiana, revision i effective_from_ns. |
| GET | `/instruments/{uuid}/configuration-history` | Stronicowany audyt z opcjonalnym filtrem operation_id, stanem zastosowania, przyczyną i rewizją. |
| GET, PUT | `/instruments/{uuid}/retention` | Zarezerwowane poza aktywnym kontraktem do osobnego zatwierdzenia zasad kasowania. Nie publikować jako działających tras. |

Bez include zachować kształt i znaczenie odpowiedzi dotychczasowych klientów. GET szczegółów obsługuje podzbiór `?include=catalog,provider,settings,collection`. Sekcje dodają odpowiednio opis i identyfikatory, dostawcę z feedem i giełdą, flagi wraz z rewizją rejestru oraz intencje i skuteczność polityki. Brak powiązania daje null. Brak SQL dla wymaganej sekcji daje 503 zamiast mylącej pustej odpowiedzi. Samo ustawienie świec nie zmienia polityki pobierania.

## A04. Sterowanie pobieraniem

| Metody | Ścieżki | Zakres |
|---|---|---|
| GET | `/collection/policies`, `/collection/subscriptions` | Intencje i skuteczna konfiguracja wraz z powodem rozbieżności. Nie utożsamiać subskrypcji z potwierdzeniem WS. |
| GET, PUT, PATCH | `/collection/policies/{uuid}` | UUID listingu. Pełne zastąpienie lub wskazane pola. Można wybrać listing przed rejestracją. |
| POST | `/collection/policies/batch` | Jedna rewizja i transakcja dla 1–100 różnych listingów. Konflikt dowolnej pozycji wycofuje całość. |
| GET | `/collection/selections` | Historia wersji, wyników i przyczyn wykluczenia. |
| POST | `/collection/selections/preview`, `/collection/selections/apply` | Zestawienie i profil zgodne z B02, oczekiwana rewizja, identyfikator podglądu i ponowna walidacja przed zapisem. Nie przyjmować ścieżek plików serwera. |

Przykładowe ciało PATCH polityki

```json
{"expected_revision":5,"live_enabled":true,"sync_enabled":true,"history_from":"2025-01-01T00:00:00Z","priority":100}
```

history_from i history_until przyjmują UTC z dokładnością do ns, NULL usuwa granicę. sync_interval_seconds musi być dodatni. Zmiana ręczna chroni wybór przed nadpisaniem. Zwrócić nową rewizję i oddzielnie stan zastosowania przez adaptery.

## A05. Synchronizacja

| Metody | Ścieżki | Zakres |
|---|---|---|
| GET | `/sync/status`, `/sync/progress`, `/sync/progress/{uuid}` | Stan, ostatnia próba, błąd, granice i postęp według listingu oraz zbioru. |
| GET | `/sync/gaps`, `/sync/gaps/{id}`, `/sync/catalog-runs` | Luki, dowody i historia odświeżeń. |
| POST | `/sync/jobs` | Zlecenie odświeżenia katalogu dla feedu lub synchronizacji historii wybranego listingu i zakresu. |
| GET | `/sync/jobs/{id}` | Stan, próby, postęp, daty i kod błędu. |
| POST | `/sync/jobs/{id}/cancel` | Idempotentna prośba o anulowanie. Dla niezakończonego zadania 202. Nie cofa przyjętych danych. |

Zadanie wymaga aktywnego obsługiwanego źródła. Historia wymaga włączonej polityki, poprawnego zakresu i rejestracji ready. Odmowa lub anulowanie nie przesuwa kursora. Serwer tylko waliduje, zapisuje i odczytuje zadania. Cykl wykonania określa [B05](behavior.md).

## A06. Dostęp i zgodność

Wyłączyć Bearer dla całego HTTP MDSE, również zapisów, inspekcji i zleceń. Klient i sync nie wysyłają Authorization. Zaktualizować wszystkie securitySchemes, wymagania security, przykłady, testy i oczekiwane odpowiedzi 401 zależne od Bearer. Bez nowych ról użytkowników. Nie ufać nagłówkom tożsamości. Sprawdzać Host względem dozwolonych adresów, odrzucać niezaufany Origin dla operacji zmieniających stan i wymagać właściwego Content-Type dla ciał JSON. Zachować hasła PostgreSQL i zabezpieczenia transportów opisane w [ADR 0022](../decisions/0022-m11-rest-access.md). Dokumentacja wdrożenia musi jawnie ostrzegać o dostępności operacji administracyjnych.

Każda działająca metoda wymaga OpenAPI z typami, limitami, przykładami sukcesu i błędów, zgodnego klienta Rust oraz testów HTTP i SDK. Zachować stare ścieżki trades, candles, coverage, jobs odbudowy, ingest, inspekcji, health i metryk. Zlecenia synchronizacji mają odrębną przestrzeń ID od odbudowy świec.
