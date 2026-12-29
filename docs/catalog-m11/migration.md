# M11 — Plan przejścia z M10

Projekt procedury po akceptacji [ADR 0019](../decisions/0019-m11-instrument-catalog.md). Obecnie obowiązują baza kraken i [migracja 001](../../infrastructure/migrations/metadata/001.sql). Ta specyfikacja nie zleca wykonania migracji.

## Przygotowanie

1. Zachować opublikowany plik 001. Wszystkie kolejne migracje i inicjalizacja pozostają pod infrastructure/migrations/metadata. Świeża baza metadata i aktualizacja kopii M10 mają prowadzić do tego samego schematu. Zapewnić zgodność PostgreSQL 17, pg_trgm, unaccent, kontrolę wersji, sum, uprawnień i wolnego miejsca. Nieznana wersja lub błędna suma zatrzymuje proces przed zapisem.
2. Przygotować raport próbny bez zmian. Policzyć relacje, konflikty, brakujące FK, niedozwolone UUID, niejednoznaczne aliasy, daty i klasyfikacje. Ustalić powiązania z lokalnym rejestrem przez REST. Nie wymagać obecności w MDSE produktów pending. Brak lub różnica dla ready blokuje przełączenie.
3. Wstrzymać live, opróżnić kolejki i rozliczyć zgłoszenia luk. Zatrzymać sync i inne zapisy, zapisać rewizje, wykonać kontrolowany flush i spójną kopię metadanych oraz danych MDSE po zatrzymaniu właściciela. Zweryfikować odtworzenie w izolacji. Zachować starą konfigurację i wersje binariów. Nie usuwać wolumenów.
4. Przenieść kopię do oddzielnego celu pod blokadą migracji. Stosować ograniczone partie, trwałą mapę identyfikatorów i punkty wznowienia powiązane z wersją źródła. Nie publikować niekompletnego celu. Równoległy start czeka lub kończy się kontrolowanym błędem. Wznowienie nie generuje nowych ID dla rozliczonych rekordów.

## Mapowanie

| Źródło M10 | Cel i reguły |
|---|---|
| assets | Zachować mapę starego tekstowego id do UUID oraz ranking_id. crypto → crypto/NULL, stablecoin, wrapped i leveraged → crypto z odpowiednim podtypem, fiat → fiat/NULL, unknown → unknown/NULL. Zatwierdzone mapowania USDT i USDC → crypto/stablecoin. Sprzeczność zgłosić do rozstrzygnięcia. Nie klasyfikować niezweryfikowanego tokenu po samym tickerze. |
| instruments | Utworzyć Kraken, miejsce notowań i feed SPOT lub DERIVATIVES zgodnie z market. Zachować product i series oraz oryginalny UUID jako listing_id, wygenerować osobny instrument_id. Bez dowodu wspólnej tożsamości tworzyć odrębne definicje. Odwzorować base, quote i settlement przez mapę aktywów. |
| Parametry | ps i qs → price_scale i quantity_scale, tick i qty_step → tick_size i quantity_step. Zachować mnożnik, jednostkę, stan i rewizję. expiry parsować z jawną strefą do UTC. Niepoprawny czas lub utrata precyzji wymaga raportu i rozstrzygnięcia. observed_at oznacza pierwszą znaną obserwację przy migracji. Zachować odniesienie do generacji M10 w raporcie. |
| instrument_aliases | Zachować listing, protokół, symbol i wszystkie okresy. Sprawdzić zgodność rynku z feedem oraz brak nakładania. |
| instrument_policy, control | Zachować flagi, manual, źródło, tryb, interwały, history_from w ns i rewizje. Nowe granice i okres domyślnie NULL, priorytet jednakowy. Nie wykonywać rankingu. |
| selection_versions | Odtworzyć źródło, czasy, metodę, rewizję i kolejność rankingu. Oddzielać po pierwszym separatorze miejsca. Dla nieznanych historycznych decyzji zapisać wynik NULL z powodem legacy_unknown. |
| sync_progress, sync_gaps | Zachować kursory, zakresy, rewizje, dzierżawy, statusy, błędy i dowody. Brak interwału reprezentuje pusty kod. Nie zgadywać dat sukcesu ani wykrycia. Nie oznaczać luk jako naprawionych. |
| subscriptions | Odtworzyć projekcję i uprawnienia. Porównać intencje oraz skuteczne zbiory ID per kanał. Każdą różnicę wyjaśnić przed przełączeniem. |

## Przełączenie i powrót

- Zweryfikować mapy, sumy kontrolne wartości, liczności, brak osieroconych odwołań, scalony raport konfliktów i odbudowaną wyszukiwarkę. Dla świeżej instalacji utworzyć słowniki i role bez subskrypcji. Zapewnić powtarzalność migracji z CLI i inicjalizacji Docker.
- Zachować dwa pliki Compose i osobne wolumeny dev oraz pełnego stosu. Zmiana POSTGRES_DB na istniejącym wolumenie nie zastępuje migracji. Przełączyć razem adresy obu adapterów, healthcheck, testy, SQL administracyjne, generator profili RustRover i Data Source na metadata oraz nowe schematy. Nie kopiować haseł do repozytorium. Zachować lokalny port dev i prywatną bazę pełnego stosu.
- Sprawdzić najpierw MDSE, potem sync, na końcu live. Weryfikować ID, stan rejestracji, liczniki, historię, brak podwojenia wolumenu i odbiór zdarzeń. Utrzymać blokadę zapisów operatora do końca kontroli.
- Przed wznowieniem zapisów powrót polega na zatrzymaniu nowych procesów i przywróceniu poprzednich adresów oraz wersji. Po wznowieniu zapisów zabezpieczyć oba stany, rozliczyć różnice polityk i danych, odtworzyć spójną parę kopii w izolacji i wykonać kontrolowane uzgodnienie zaległości. Udokumentować ryzyko nieodtwarzalnych danych. Nie przełączać w ciemno na stary kursor. Usunięcie starej bazy wymaga osobnej decyzji.
