# M11 — Plan przejścia z M10

Wymagania przełączenia według [ADR 0020](../decisions/0020-m11-postgres-registry.md) i [ADR 0021](../decisions/0021-m11-registry-consistency.md). Dla M10 zachowaj bazę kraken i migrację 001. Dla M11 użyj osobnej kopii według [instrukcji](runbook.md).

Świeża instalacja deweloperska korzysta z [pustego katalogu i osobnej bazy](runbook.md). Poniższy plan dotyczy zachowania danych starszej instalacji.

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
| Parametry | ps i qs → provider_price_scale i provider_quantity_scale, tick i qty_step → tick_size i quantity_step. Zachować mnożnik, jednostkę, stan i rewizję. expiry parsować z jawną strefą do UTC. Niepoprawny czas lub utrata precyzji wymaga raportu i rozstrzygnięcia. observed_at oznacza pierwszą znaną obserwację przy migracji. Zachować odniesienie do generacji M10 w raporcie. |
| instrument_aliases | Zachować listing, protokół, symbol i wszystkie okresy. Sprawdzić zgodność rynku z feedem oraz brak nakładania. |
| instrument_policy, control | Zachować flagi, manual, źródło, history_from w ns i rewizje. Tryb i interwały porównać z rejestrem, dla pending zachować intencję pierwszej rejestracji. Nowe granice i okres domyślnie NULL, priorytet jednakowy. Nie wykonywać rankingu. |
| selection_versions | Odtworzyć źródło, czasy, metodę, rewizję i kolejność rankingu. Oddzielać po pierwszym separatorze miejsca. Dla nieznanych historycznych decyzji zapisać wynik NULL z powodem legacy_unknown. |
| sync_progress, sync_gaps | Zachować kursory, zakresy, rewizje, dzierżawy, statusy, błędy i dowody. Brak interwału reprezentuje pusty kod. Nie zgadywać dat sukcesu ani wykrycia. Nie oznaczać luk jako naprawionych. |
| subscriptions | Odtworzyć projekcję i uprawnienia. Porównać intencje oraz skuteczne zbiory ID per kanał. Każdą różnicę wyjaśnić przed przełączeniem. |

## Import rejestru M9/M10

1. Na zatrzymanej kopii wyliczyć wszystkie katalogi UUID, także bez transakcji, ręczne i tylko ze świecami. Odczytać metadata.toml w obsługiwanej wersji M9. Sprawdzić zgodność UUID ze ścieżką, skale, tryb, interwały, opóźnienie, rewizje, granice aktywacji i powiązania coverage.toml. Brak pliku dla istniejących danych, niezgodność, nieobsługiwana wersja lub podwójne mapowanie blokują import. Raportować konkretne UUID i powód.
2. Przenieść niezmienione skale i ustawienia z pliku do engine.instrument_registry, candle_settings i candle_intervals. Brak sekcji świec daje off z rewizją 0. Zapisać wpis historii importu ze stanem zastosowania, bez wymyślania brakujących zmian. Zachować czas danych i dotychczasowe pokrycie. Powiązać po UUID, nigdy po tickerze. Ręczne ID bez odpowiednika mają listing_id NULL. Sam wpis katalogu pending nie tworzy rejestracji. Sprzeczne parametry ready wymagają rozstrzygnięcia.
3. Dla nowego pustego magazynu ustanowić unikalny UUID instancji oraz trwały, wersjonowany znacznik w katalogu głównym. Dla migracji zapisać ten sam identyfikator w celu SQL i na kopii magazynu dopiero po weryfikacji. Zapis pliku tymczasowego, synchronizacja, atomowa publikacja i synchronizacja katalogu. Rejestrować fazę migracji. Przerwanie między krokami wymaga wznowienia migratorem. Zwykły start nie tworzy brakującego znacznika na niepustym katalogu. Nie generować nowej tożsamości przy ponowieniu.
4. Odseparować stare metadata.toml od aktywnej kopii po potwierdzonym imporcie. Zachować je w kopii powrotnej M10. Nie zmieniać layout.toml, coverage.toml, segmentów, CURRENT ani committed_rows w ramach przenoszenia rejestru. Zapobiec uruchomieniu starej wersji na nowym katalogu przez oddzielne ścieżki i wyłączność właściciela.
5. Sprawdzić restart na kopii bez metadata.toml i zbadać rzeczywiste wartości stałoprzecinkowe, świece, luki, konfigurację i odczyt zwrotny względem M10. Rejestr i jego historia muszą odpowiadać wszystkim UUID bez dodatkowej rejestracji. Przy niezgodności przerwać przełączenie.

## Przełączenie i powrót

- Zweryfikować mapy, sumy kontrolne wartości, liczności, brak osieroconych odwołań, scalony raport konfliktów i odbudowaną wyszukiwarkę. Dla świeżej instalacji utworzyć słowniki i role bez subskrypcji. Zapewnić powtarzalność migracji z CLI i inicjalizacji Docker.
- Zachować dwa pliki Compose i osobne wolumeny dev oraz pełnego stosu. Zmiana POSTGRES_DB na istniejącym wolumenie nie zastępuje migracji. Przełączyć razem adresy serwera i obu adapterów, healthcheck, testy, SQL administracyjne, generator profili RustRover i Data Source na metadata oraz cztery schematy. Wygenerować oddzielne dane dostępowe roli serwera. Przetestować instalację świeżą i istniejące wolumeny. Nie kopiować haseł do repozytorium. Zachować lokalny port dev i prywatną bazę pełnego stosu.
- Sprawdzić najpierw MDSE, potem sync, na końcu live. Weryfikować ID, stan rejestracji, liczniki, historię, brak podwojenia wolumenu i odbiór zdarzeń. Utrzymać blokadę zapisów operatora do końca kontroli.
- Przed wznowieniem zapisów powrót polega na zatrzymaniu nowych procesów i przywróceniu poprzednich adresów oraz wersji. Po wznowieniu zapisów zabezpieczyć oba stany, rozliczyć różnice polityk i danych, odtworzyć spójną parę kopii w izolacji i wykonać kontrolowane uzgodnienie zaległości. Udokumentować ryzyko nieodtwarzalnych danych. Nie przełączać w ciemno na stary kursor. Usunięcie starej bazy wymaga osobnej decyzji.
- Przed zdjęciem Bearer sprawdzić prywatny listener, mapowania hosta, izolację sieci i reguły dostępu. Dopiero na izolowanym celu usunąć stare zmienne i nagłówki M11. Przy powrocie przywrócić M10 z jego konfiguracją Bearer i potwierdzić odmowę bez tokenu przed wznowieniem ruchu. Nie kopiować sekretów do raportu.
