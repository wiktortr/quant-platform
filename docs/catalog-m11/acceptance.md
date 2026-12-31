# M11 — Odbiór i plan pomiarów

Scenariusze odbiorowe [M11](../milestones/m11.md). PostgreSQL 17 w izolacji, kontrolowany czas UTC, syntetyczny drugi dostawca, lokalny Kraken REST/Unified oraz kopia M10 z danymi. Testy publiczne prowadzić osobno zgodnie z M10. Poniżej oczekiwania, bez wyników pomiarów.

| ID | Próba i kryterium zaliczenia |
|---|---|
| CATALOG-01 | Pusty cel, dwie inicjalizacje i dwa równoczesne migratory dają jeden komplet schematów, słowników i wersji. Brak rozszerzenia lub niezgodna suma blokuje publikację. |
| CATALOG-02 | USDT i USDC są crypto/stablecoin, BTC crypto/native, USD fiat/sovereign. Baza odrzuca fiat/stablecoin, brak rodzica i duplikat kodu pod jednym rodzicem. crypto/NULL przechodzi. |
| CATALOG-03 | Dwa feedy dostawcy i dwóch dostawców tego samego rynku mogą używać identycznego symbolu. Brak giełdy dla wskaźnika jest poprawny. Rola live nie czyta tabel ani innych źródeł i nie modyfikuje polityk. |
| CATALOG-04 | Jedna definicja akcji i dwa niezależne listingi dają dwa UUID MDSE. Równobrzmiący ticker bez dowodu nie powoduje scalenia. Sprawdzić bind M10 i utrzymanie skal. |
| CATALOG-05 | Zmiana symbolu zachowuje UUID, nowa seria otrzymuje nowy UUID. Nakładające się aliasy transportowe i sprzeczne feedy są odrzucane. Zmiana jednostki powoduje conflict. |
| CATALOG-06 | Niepełny, starszy lub przerwany katalog nie zmienia opublikowanych wyników. Pełny oznacza braki wyłącznie w swoim feedzie. Korekty nazwy i opisu przetrwają refresh, wyczyszczenie odsłania aktualną nazwę dostawcy. |
| CATALOG-07 | Opcje call i put z różnymi strike i terminami tworzą odrębne serie. Brak bazowego lub strike blokuje kompletność. FUTURE wymaga terminu, PERPETUAL go wyklucza. |
| CATALOG-08 | Akcja, ETF, obligacja stała, zmienna i zerokuponowa. Sprawdzić inicjalizację pozostałych typów słownika, relację ETF z indeksem, walutę, nominał, odwrócone daty i brak referencji zmiennego kuponu. |
| CATALOG-09 | Indeks, stopa i CPI są wyszukiwalne bez stron pary. Widoczna jednostka, częstotliwość i możliwe rewizje. Zero rejestracji, subskrypcji i zapisów fikcyjnych trades. |
| CATALOG-10 | Cztery kombinacje flag, zmiana podczas strony, restart, TTL, utrata DB i wyłączenie feedu. Zatrzymać nowe pobrania, zachować luki i kursory. Po udanym starcie znane, uzgodnione UUID nadal działają podczas awarii bazy. |
| CATALOG-11 | Powtórzyć K03 z A02 crypto/stablecoin i A04 bez pary. Wynik A01, A03 oraz A05–A12. Dodatkowy test z wrapped, leveraged, liquid_staking, NULL, unknown i duplikatem. Zmiana wykluczeń wpływa dopiero po apply. |
| CATALOG-12 | Podgląd bez zapisu, konflikt ręczny, stara rewizja, za mało par, przyszły lub stary plik, powtórzenie i równoległy apply. Sprawdzić audyt, brak częściowej zmiany i izolację pochodnych. |
| CATALOG-13 | TOP 10 daje dziesięć intencji Spot i zero live. Historia działa przy braku aliasu WS. Ręczna seria perpetual obsługuje wspólny strumień historii i live. Sprawdzić granice historii, własny okres, priorytet i brak zagłodzenia. |
| CATALOG-14 | BTC, BTC/USD, BTCUSD, XBT, pełna nazwa, ISIN, nazwa bez diakrytyków, literówka, Apple call i stopa. Porównać kolejność z przygotowaną listą oczekiwań. Kilka aliasów nie powiela listingu. |
| CATALOG-15 | Łączenie filtrów, nieaktywne serie, pusta fraza, znaki SQL, zbyt długi tekst, limit 101, błędny kursor. Na stałej wersji wszystkie strony bez powtórzeń i pominięć. Po zmianie wersji wymagany nowy odczyt. |
| CATALOG-16 | Odbudowa podczas odświeżenia, przerwanie i ponowienie. Bez mieszania generacji. Porównać ID i treść z niezależnym odczytem tabel. |
| CATALOG-17 | Migracja pełnej kopii M10 i ponowienie po przerwaniu w połowie partii. Porównać UUID, skale, aliasy, ręczne flagi, ranking, luki i granice różniące się o 1 ns. Błędne dane blokują przełączenie. |
| CATALOG-18 | Przećwiczyć powrót przed i po wznowieniu zapisów na izolowanych kopiach. Udowodnić spójność z MDSE, wykazać ewentualne luki, czas odtworzenia i wymagane miejsce. |
| CATALOG-19 | Obie konfiguracje Compose, inicjalizacja samego dev, wymiana kontenerów, cztery profile RustRover, Data Source, CLI, skrypty operatora i brak sekretów w logach. |
| CATALOG-20 | Pełne bramki Cargo, T01–T11, K01–K16, porównanie OpenAPI, SDK, ramek i formatu danych, CI oraz raport wydajności i ograniczeń. |
| CATALOG-21 | Na świeżej bazie sprawdzić cztery schematy, role, tajność URI i brak DDL w rolach aplikacji. Budowa i testy market-storage bez PostgreSQL i zależności od market-metadata. |
| CATALOG-22 | Ręczny UUID bez listingu, rejestracja z listingiem, ponowienie i odrzucenie innego UUID lub zmiany skal. Po rejestracji nie powstaje metadata.toml. Restart pozwala odczytać identyczne wartości. |
| CATALOG-23 | Import rejestru z off, hybrid, interwałami i opóźnieniem. Kontrola ETag, revision, effective_from_ns, zachowania granic i coverage.toml. Przerwać import i wznowić bez nowych UUID. |
| CATALOG-24 | Obcy, brakujący albo uszkodzony znacznik, obca baza i osierocony katalog blokują otwarcie bez modyfikacji danych. Pustą instancję można utworzyć raz. |
| CATALOG-25 | Start bez SQL daje live i 503 ready, ograniczone ponowienia oraz poprawny SIGTERM. Po powrocie pełna walidacja przed przyjęciem zapisu. Brak budżetu oznacza brak częściowego startu. |
| CATALOG-26 | Po starcie odłączyć bazę. Znany UUID nadal przyjmuje REST i ZMQ, import, agregację, zapytania, flush i kompresję. Rejestracja, wyszukiwanie i polityki zwracają 503. Sprawdzić zamknięcie i brak startu z lokalnego TOML. |
| CATALOG-27 | Wstrzyknąć błąd przed commit, utratę odpowiedzi po commit i zatrzymanie po lokalnej aktywacji, publikacji RAM oraz przed ACK. Powtórzyć operację po restarcie. Jedna rewizja, jedna granica, brak mieszanych ustawień i duplikatów. |
| CATALOG-28 | Dwie równoległe zmiany tego samego UUID z jedną rewizją. Jedna skuteczna zmiana, konflikt drugiej, przypięty odczyt spójny. Zmiana flag blokuje nowe operacje bez utraty przyjętych. Drugi UUID działa podczas uzgodnienia pierwszego. |
| CATALOG-29 | Porównać każdą metodę A02–A05 z OpenAPI, klientem i HTTP. Przetestować brak include, wszystkie sekcje, ręczny UUID, błędy FK, niezmienność skal, 412, 428, 409, limity, brak aktywnych mutacji retencji i brak sekretów. |
| CATALOG-30 | Potwierdzić działanie dozwolonych odczytów i zapisów bez Authorization. Serwer odrzuca starą konfigurację ochrony. Brak wymagań Bearer w OpenAPI, SDK, CI, Compose, profilach IDE i aktywnych przykładach M11. |
| CATALOG-31 | Domyślny listener lokalny, jawna izolacja kontenera, port hosta tylko na loopback. Odrzucić niezaufany Host i obcy Origin przy zmianie danych, nieautoryzowane wystawienie listenera i globalne CORS. Zachować odmowę PostgreSQL przy błędnym haśle. |
| CATALOG-32 | Transakcja batch dla 100 polityk, przekroczenie limitu, podwójne ID i konflikt ostatniej pozycji. Bez efektów częściowych. Preview i apply z CLI i REST dają zgodne wyniki. |
| CATALOG-33 | Dwa procesy sync, ten sam klucz zlecenia, inna treść, awaria wykonawcy, przejęcie, spóźniony wynik, anulowanie queued i running, wyczerpanie prób i kolejki. Brak podwójnego postępu lub utraty już przyjętych danych. |
| CATALOG-34 | Porównać REST i CLI dla tych samych filtrów i rewizji, warunków opcji, pustych wyników oraz ponowienia po zmianie wersji. Potwierdzić jakość i koszty na wszystkich skalach. |
| CATALOG-35 | Pomiar zapytań SQL z rozróżnieniem sond i uzgodnień. Zero zapytań przypisanych do operacji ścieżki danych. Zbadać opóźnienia również przy zajętej puli i zmianie konfiguracji innego UUID. |
| CATALOG-36 | Pełna próba M10 → M11 → M10 na kopii z instrumentami ręcznymi i Kraken. Porównać wcześniejsze zachowanie Bearer po powrocie, identyfikatory, stan danych i dostęp z RustRover. |

Dla T01–T11 i K01–K16 zachować semantykę danych. Asercje specyficzne dla lokalnego rejestru, startu bez PostgreSQL i Bearer wykonać na bazowej wersji M10, a na M11 zastąpić odpowiednikami 22–31. Nie pomijać pozostałych części scenariuszy.

## Benchmarki

1. Wygenerować deterministyczne katalogi 10 tys., 100 tys., 1 mln i 5 mln listingów. Zapisać ziarno, rozkład klas, udział serii opcji, liczbę aliasów, wspólnych symboli i feedów. Zachować identyczne zapytania kontrolne. Oddzielić dane i czas generatora.
2. Dla każdego rozmiaru zmierzyć dokładny ticker i ISIN, prefiks, alias, pełny tekst, literówkę, brak wyniku, częsty symbol, filtry opcji, pierwszą i kolejną stronę. Porównać odniesienie na tabelach z projekcją dla równoważnych zapytań. Sprawdzić oczekiwane ID, pozycję pierwszego poprawnego wyniku i udział poprawnych wyników w pierwszej dziesiątce.
3. Rozdzielić pierwsze wykonanie i rozgrzany cache, jednego i ośmiu klientów oraz ruch podczas publikacji zmian. Minimum trzy niezależne serie po 1000 mierzonych zapytań na scenariusz po rozgrzewce. Raportować p50/p95/p99, zapytania/s, błędy i timeouty. Nie traktować pierwszego odczytu jako gwarancji zimnego cache.
4. Mierzyć import, zmianę 1% rekordów, koszt indeksów, odbudowę, opóźnienie widoczności, odczyt aktywnych polityk, migrację i powrót. Zebrać CPU, RSS, miejsce na dysku, blokady, plany EXPLAIN ANALYZE z BUFFERS, wersje, sprzęt, konfigurację i limity. Porównać koszty synchronizacji z M10 na tym samym zbiorze Kraken.
5. Mały wariant poprawności w CI, pełna macierz przed odbiorem. Zachować instrukcję, surowe próbki i raport w benchmarks/results/m11/. Brak wykonania skali wykazać jako lukę. Progi wydajności zaproponować po pomiarach. Niezgodność danych lub utrata izolacji źródeł blokuje odbiór niezależnie od czasu.
6. Osobno od wielkości katalogu zmieniać liczbę zarejestrowanych UUID (1, 100, 10 tys. i przekroczenie budżetu). Zmierzyć czas do ready, bajty na wpis, szczyt podczas publikacji, opóźnienie zastosowania i uzgodnienia po awarii, czasy oczekiwania na pulę oraz liczbę i typ zapytań SQL.
7. Powtórzyć [macierz M10](../kraken-m10/acceptance.md) na porównywalnym sprzęcie i ustawieniach, z bazą dostępną oraz osobną próbą utraty SQL po starcie. Podczas awarii wysyłać bezpośrednio do MDSE, ponieważ adaptery nadal respektują TTL. Porównać REST i ZeroMQ, off i agregację, p50/p95/p99, przepustowość, ID, OHLCV i wolumen po restarcie. Rozdzielić wyniki biblioteki od serwera i koszty sterowania od ingest.
