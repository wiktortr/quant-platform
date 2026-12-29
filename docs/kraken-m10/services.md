# Dwa serwisy Kraken i katalog instrumentów

Wymagania [M10](../milestones/m10.md) dotyczą publicznych danych rynkowych. Obie aplikacje to niezależne procesy Rust w Cargo Workspace. Współdzielą normalizację i modele dostawcy. Nie otwierają plików MDSE. Każda ma osobny cykl życia, konfigurację TOML z nadpisaniem przez środowisko, health, readiness i metryki.

## S01. Katalog jako pierwszy krok synchronizacji

1. `market-kraken-sync` wykonuje wersjonowane migracje pod blokadą i odświeża osobno pełny katalog par Spot oraz kontraktów Derivatives. Pobiera też metadane aktywów potrzebne do mapowania aliasów. Nie ogranicza katalogu do wybranej dziesiątki.
2. Dla każdej klasy rynku sprawdza poprawność odpowiedzi, błędy API, kompletność stron, unikalność i spójność jednostek. Publikuje kompletną wersję w jednej transakcji PostgreSQL. Błąd, pusta lub niepełna odpowiedź zachowuje ostatnią dobrą wersję i zgłasza degradację danego rynku. Nie usuwa historii ani konfiguracji.
3. Klucz instrumentu składa się z dostawcy, klasy rynku i trwałej tożsamości produktu wraz z serią kontraktu. Zmiana aliasu zachowuje UUID. Nowa seria lub ponownie użyty symbol bez dowodu ciągłości wymaga odrębnej tożsamości. Przechowuj rozróżnienie Spot, perpetual i kontraktów wygasających. Nieobsługiwane typy pozostają w katalogu z przyczyną blokady.
4. Po udanym odświeżeniu oznacz brakujące produkty jako niedostępne. Zawieszaj nasłuch dla produktów bez prawa do bieżących transakcji, zachowując możliwość jawnej synchronizacji historycznej wygasłej serii. Rozróżnij stan oczekiwany i faktyczny.
5. Przed aktywacją zapisz UUID v7 w PostgreSQL, następnie zarejestruj go przez REST MDSE z niezmiennymi skalami i polityką świec. Porównaj odczyt zwrotny. Dopiero zgodność daje stan `ready`. Po awarii wznów z tym samym UUID. Dla istniejącego magazynu M9 wymagaj jawnego przypisania znanych UUID. Nigdy nie dopasowuj ich po samych skalach. Konflikt skali, jednostki lub aliasu blokuje instrument i wywołuje alarm.

## S02. PostgreSQL wyłącznie dla metadanych

Minimalny model logiczny. Wszystkie czasy administracyjne są w UTC. Zmiany polityki korzystają z transakcji i oczekiwanej rewizji.

| Relacja | Klucze, właściwości i ograniczenia |
|---|---|
| `assets` | Stabilny identyfikator aktywa, kod kanoniczny, aliasy, klasyfikacja i identyfikator rankingu. Bez dopasowania wyłącznie po tickerze |
| `instruments` | PK UUID v7, unikalny klucz S01, base, quote, typ, termin, waluta rozliczenia, mnożnik, jednostka quantity, krok ceny i ilości, skale, status giełdy, status rejestracji, wersja katalogu i czas obserwacji |
| `instrument_aliases` | FK UUID, rynek, protokół, symbol REST/WS, przedział ważności. Jeden aktywny cel mapowania dla aliasu w danym źródle |
| `selection_versions` | Identyfikator i czas zestawienia, źródło, metoda, lista identyfikatorów aktywów z pozycjami, rewizja i data zastosowania. Bez kwot kapitalizacji |
| `instrument_policy` | PK/FK UUID, niezależne `live_enabled` i `sync_enabled` domyślnie false, początek historii, interwały i tryb świec, źródło decyzji, ręczna blokada nadpisania, rewizja |
| `sync_progress` | PK UUID + rodzaj danych + interwał, kursor dostawcy, zweryfikowana granica, stan zadania, dzierżawa, czas próby i kod błędu |
| `sync_gaps` | UUID, rodzaj danych, zakres [od, do), status, przyczyna, odniesienie do dowodu. Łącz sąsiednie luki tej samej klasy |

PostgreSQL nie zawiera transakcji, OHLCV, cen, wolumenów, surowych odpowiedzi, ramek, kolejek ani kopii segmentów. Kursory i luki to metadane postępu. Migracje mają klucze obce, unikalności, walidację zakresów, indeksy aktywnych polityk i oczekujących napraw. Utrata katalogu wymaga odtworzenia z kopii i porównania z rejestrem MDSE przed wznowieniem. Rola live czyta widok aktywnych subskrypcji. Zapisy katalogu, postępu i polityki wykonuje sync. Dane połączeń pochodzą z sekretów.

## S03. Wybór TOP 10 i sterowanie

Profil startowy przyjmuje **10 różnych kryptowalut według kapitalizacji**, każda z jedną aktywną parą Spot/USD. Ranking pochodzi z datowanego pliku operatora z identyfikatorami aktywów i kolejnością. Nie wymaga trzeciego serwisu. Źródło i czas muszą być jawne. Brak lub przeterminowanie rankingu blokuje zastosowanie nowego profilu. Nie podstawiaj fikcyjnej listy. [Przykład](ranking.csv) służy wyłącznie do testów.

- Przejdź po rosnącym numerze miejsca, przy remisie po kanonicznym ID. Pomiń duplikaty, fiat, stablecoiny, reprezentacje opakowane, produkty lewarowane, niejednoznaczne mapowania i niedostępne pary. Klasyfikację pobierz z zatwierdzonych metadanych. Zapisz przyczyny pominięcia i dobierz kolejne kwalifikujące się pozycje.
- Narzędzie CLI w procesie sync udostępnia listę instrumentów i stanów, podgląd różnic, zastosowanie profilu z oczekiwaną rewizją oraz zmianę flag per UUID. Pierwsze zastosowanie ustawia obie flagi dla wybranych dziesięciu. Pozostałe pozostają wyłączone. Brak dziesięciu kwalifikujących się pozycji lub konflikt ręcznych ustawień blokuje całą zmianę i zwraca raport. Ponowienie tej samej wersji jest idempotentne.
- Kolejne odświeżenia katalogu zachowują wybór. Rotacja wymaga jawnej operacji. Poza profilem startowym operator może świadomie rozszerzyć listę o kolejne pary i konkretne pochodne, w tym kilka kontraktów na ten sam instrument bazowy. Limit początkowy nie jest globalnym limitem silnika.
- Rewizja polityki zmienia się atomowo. Oba procesy porównują pełny stan co 10 s i po odzyskaniu połączenia. Przy dostępnych zależnościach rozpocznij zmianę w ciągu dwóch cykli. Odrzucaj nieaktualne rewizje. Po wyłączeniu zatrzymaj nowe żądania, rozlicz przyjęte partie, usuń subskrypcję i ignoruj spóźnione ramki poprzedniej sesji. Zachowaj dane.

| live | sync | Działanie |
|---|---|---|
| false | false | Tylko metadane katalogu |
| true | false | Tylko bieżące transakcje. Luki raportuj bez automatycznego pobierania historii |
| false | true | Historia i cykliczne naprawy bez subskrypcji |
| true | true | Bieżące transakcje i niezależne uzupełnianie historii |

## S04. Strumień live

**Obowiązujące ograniczenie ADR 0018.** Dla Spot flaga live oznacza wyłącznie żądanie operatora. Widok subscriptions zwraca live=false i spot_live_unavailable=true dla wybranych par. Brak automatycznego zastępowania przez pochodne. Tabela S03 opisuje zachowanie dostępnych źródeł.

`market-kraken-live` czyta wyłącznie aktywne, zarejestrowane instrumenty z flagą live. Używa publicznego [Unified WebSocket](https://docs.kraken.com/exchange/api-reference/unified-websocket) i kanałów instrument oraz trade. Rozpoznaje klasę rynku i symbole z właściwego katalogu. Kraken zapowiada [wyłączenie starszego WebSocket Derivatives](https://docs.kraken.com/exchange/api-reference/futures-websocket/trade) 1 marca 2027 r.

- Sprawdzaj potwierdzenie każdej subskrypcji i anulowania. Obsłuż heartbeat, ping/pong, brak odpowiedzi, błędy giełdy, limity subskrypcji, ponowne połączenie z wykładniczym opóźnieniem, losowym rozproszeniem i górnym limitem. Cisza handlowa sama nie oznacza awarii.
- Rozpakuj wszystkie wykonania z wiadomości. Weryfikuj snapshot, delty, powtórzenia i kolejność w ramach sesji. Nie traktuj snapshotu jako pełnej historii. Przekazuj wyłącznie znormalizowane trades zgodnie z [kontraktem wejścia](engine.md). Świece live wylicza MDSE.
- Po utracie połączenia, braku ACK lub przepełnieniu zgłoś potencjalną lukę przez ograniczony interfejs wewnętrzny sync, z UUID, zakresem i przyczyną. Sync scala zgłoszenia i okresowo sprawdza ostatnie zakresy niezależnie od powiadomień. Po starcie uzgadnia od ostatniej potwierdzonej granicy. Jeśli sync jest wyłączony, luka pozostaje widoczna.
- Przy niedostępnym PostgreSQL nie rozpoczynaj nowych subskrypcji. Istniejące mogą działać z ostatnią poprawną wersją maksymalnie 5 min, następnie zatrzymaj je i oznacz degradację. Po powrocie pobierz pełną wersję. Awaria samego procesu sync nie zatrzymuje aktywnych subskrypcji przy dostępnym katalogu.

### Zgłoszenie przerwy

Prywatny endpoint sync `POST /internal/v1/gaps` przyjmuje `instrument_id`, `session_id`, `from`, `to` w ns UTC jako tekst dziesiętny oraz `reason` z listy disconnect, timeout, overflow, restart, policy_expired. Przedział jest prawostronnie otwarty. Gdy nie znamy początku, przyjmij ostatnią potwierdzoną granicę uzgodnienia lub początek polityki. Odrzuć nieznany UUID, błędny zakres lub ramkę większą niż 4 KiB. Odpowiedz 202 po utrwaleniu metadanych luki, również przy ponowieniu. Błędy 429 i 503 pozwalają na ograniczone ponowienie. Interfejs pozostaje w sieci prywatnej, bez dostępu do plików MDSE. Udokumentuj go oddzielnie od publicznego OpenAPI silnika.

## S05. Historia i naprawy

Drugi krok `market-kraken-sync` działa dla `ready && sync_enabled`. Uruchamia się po publikacji katalogu, cyklicznie i na żądanie z CLI. Nie blokuje przyjmowania live. Jedna dzierżawa na UUID, rodzaj danych i interwał zapobiega równoległemu przesuwaniu tego samego kursora.

1. Zapisz granicę czasu T dla zadania. Gdy oba źródła są włączone, uruchom live od razu po rejestracji i zachowaj czas potwierdzenia subskrypcji. Pobierz historię do T, następnie ponownie sprawdź zakres wokół styku z live. Przy braku potwierdzenia live pozostaw zakres do ponownego uzgodnienia.
2. Pobieraj trades w zakresie polityki i retencji MDSE. Starsze lub niedostępne zakresy uzupełniaj świecami direct tylko w trybie direct lub hybrid i przy zgodnych jednostkach. Osobno raportuj pokrycie trades i OHLCV. Przy braku obsługi rozdzielczości pozostaw lukę. Nie generuj fikcyjnych transakcji.
3. Stronicuj zgodnie z kursorem dostawcy. Kontroluj postęp, powtórzone strony, granice czasu i wiele wykonań z tym samym czasem. Respektuj limity zapytań i Retry-After. Przy błędach lub braku postępu przerwij po ograniczonej liczbie prób, pozostaw zakres do naprawy i nie przesuwaj granicy potwierdzenia przez lukę.
4. Po potwierdzeniu zapisu wykonaj ograniczony zakresowo flush i weryfikację odczytu przed utrwaleniem postępu. Kursor pobierania nie stanowi dowodu kompletności. Po restarcie porównaj stan MDSE i cofnij punkt wznowienia w razie utraty końcówki. Ponowna strona musi być bezpieczna.
5. Import direct porównuje pełne znormalizowane wartości pod kluczem UUID + interwał + start. Pierwsza rewizja to 1. Identyczną wersję pomiń. Zmiana zamkniętej świecy wymaga wyższej rewizji i `correction_reason`. Po konflikcie ponownie odczytaj direct. Poprawki danych historycznych nie naruszają wersji derived.
6. Przy potwierdzonym ciągłym zakresie trades użyj aktualnej `input_revision` i `evidence_id` M9. Po 409 ponownie zweryfikuj dane. Zleć rebuild tylko dla dotkniętych pełnych okien i sprawdź wynik zadania. Brak dowodu oznacza unverified, znana luka partial. Brak transakcji w przedziale sam nie rozstrzyga kompletności.

## S06. Źródła i ograniczenia Kraken

- Katalog korzysta z [Spot AssetPairs](https://docs.kraken.com/api-reference/market-data/get-tradable-asset-pairs) i [Derivatives instruments](https://docs.kraken.com/api-reference/instrument-details/get-instruments). Weryfikuj aliasy REST i WS, jednostki kontraktu oraz dokładność niezależnie dla każdego produktu.
- [Spot Trades](https://docs.kraken.com/api-reference/market-data/get-recent-trades) i [Spot OHLC](https://docs.kraken.com/api-reference/market-data/get-ohlc-data) mają osobne kursory. OHLC udostępnia do 720 ostatnich zamkniętych wpisów oraz bieżący otwarty. Parametr since nie zapewnia dostępu do starszych świec.
- [Derivatives history](https://docs.kraken.com/api-reference/market-data/get-trade-history) zwraca do 100 transakcji sprzed lastTime i sięga maksymalnie 7 dni lub ostatniego restartu silnika giełdy, zależnie od krótszego okresu. To ograniczenie konkretnego endpointu. Dla [świec pochodnych](https://docs.kraken.com/api-reference/candles/market-candles) wybieraj wyłącznie typ trade. Sprawdzaj dostępne rozdzielczości, jednostki czasu i wolumenu.
- [Mapowanie M9](../candles-v3/kraken.md) jest punktem odniesienia dla REST. Potwierdź pola Unified WebSocket oddzielnie. Nie przenoś automatycznie kontraktu starego feedu na nowy.
