# ADR 0018 — Granice integracji Kraken i PostgreSQL

> M11 changes PostgreSQL access and startup under [ADR 0020](0020-m11-postgres-registry.md). Earlier releases retain this decision. See also [ADR 0022](0022-m11-rest-access.md) for HTTP authentication.

**Zaakceptowano dla [M10](../milestones/m10.md).** Decyzja uzupełniająca użytkownika ogranicza live do Unified WebSocket. Blokujemy Spot live przy zachowaniu intencji operatora i niezależnej synchronizacji Spot REST. Nie przełączamy na inne WebSocket ani na kontrakt zastępczy. Włączenie Spot wymaga osobnej decyzji po walidacji źródła.

1. `market-kraken-sync` zarządza katalogiem i historią. `market-kraken-live` obsługuje strumień. Wspólne mapowania są kodem bibliotecznym obu adapterów. Silnik nie zna nazw rynków Kraken.
2. PostgreSQL przechowuje metadane integracji i jej konfigurację. To ograniczone rozszerzenie zakresu po M9. [ADR 0004](0004-instrument-identity-and-metadata.md) nadal obowiązuje w silniku. Lokalny rejestr rozstrzyga UUID i skale przy zapisie. Brak PostgreSQL nie blokuje startu, zapisu ani odczytu MDSE. Nie ma podwójnego zapisu danych rynkowych.
3. Stosujemy osobne gniazdo DEALER/ROUTER dla live z potwierdzeniami aplikacyjnymi. [PUSH/PULL M9](0017-m9-zeromq-events.md) pozostaje kanałem zdarzeń do konsoli. Rozdzielenie chroni przed pomyleniem publikacji z przyjęciem zapisu. Historia używa REST, co pozwala wykorzystać inspekcję, import direct i naprawy M9.
4. Oba wejścia dostawcy korzystają z tej samej operacji właściciela zapisu. Usuwa to wyścig pomiędzy sprawdzeniem ID przez klienta i zapisem. Nowa operacja pomija powtórzenia w dostępnym archiwum. Zwykły zapis M9 nadal dopuszcza surowe duplikaty. Bez WAL i trwałego dziennika potwierdzeń wymagane jest uzgodnienie po restarcie.
5. Profil TOP 10 oznacza kapitalizację aktywów z datowanego zestawienia operatora. Wybór USD i pojedynczego rynku Spot na aktywo ogranicza początkową liczbę strumieni do dziesięciu. Włączenie pochodnych wymaga wskazania konkretnego kontraktu. Ranking obrotów na Kraken mierzyłby inną cechę. Zmiana składu wymaga jawnego zastosowania kolejnej wersji zestawienia.

Konsekwencją jest konieczność utrzymania migracji, kopii katalogu, weryfikacji spójności identyfikatorów między źródłami i napraw po awariach. [ADR 0009](0009-transport-independent-engine.md) zachowuje granicę transportu. M10 nie wymaga zmiany segmentów, CURRENT, committed_rows, UUID ani gwarancji trwałości M9.
