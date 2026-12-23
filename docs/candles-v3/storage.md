# Integracja z istniejącym MDSE

## Moduły i ścieżka zapisu

W market-types rozszerz Trade, dodaj Candle, Interval, TradeType, CandleSource i CandleCoverage. W market-storage umieść agregator jako osobny moduł ze wspólnymi operacjami apply, close i replay. market-protocol, market-client i market-data-server rozszerz o kontrakty REST. Nie uzależniaj agregatora od transportu ani symboli Kraken.

Właściciel zapisu instrumentu serializuje przyjęcie zdarzenia, zmianę konfiguracji i przełączenie widoku. Rezerwuj pamięć na cały przyrost przed publikacją. Granica widoczności obejmuje wszystkie interwały. Przy korekcie historycznej dopuszczalny jest atomowy zapis informacji dirty w miejscu kosztownego przeliczenia. Retry, flush, seal i zmiana generacji nie są nowymi wykonaniami.

Stan typowego okna obejmuje OHLCV, klucze pierwszego i ostatniego wykonania, liczniki oraz macierz typ × strona. W pamięci utrzymuj otwarte okna i ograniczoną kolejkę napraw. Typowy koszt aktualizacji O(liczba interwałów) poza wyszukaniem ID. Do deduplikacji stosuj ograniczony cache i wyszukiwanie na dysku na podstawie odbudowywalnego indeksu ID lub równoważne rozwiązanie. Porównuj pełne identyfikatory przy trafieniu. Filtr probabilistyczny sam nie rozstrzyga o odrzuceniu. Przy braku budżetu stosuj backpressure.

## Zgodność i format

- Stary format trades odczytuj bez nadpisywania. Nowe segmenty mają kolejną wersję schematu, opcjonalne trade_type.col (u8), sequence_id.col (u64 z bitmapą ważności) i dla other surowe etykiety UTF-8 z offsetami. Wartości typu kolejno 0 unknown, 1 fill, 2 liquidation, 3 partial_liquidation, 4 assignment, 5 unwind, 6 rfq, 7 termination, 8 block, 9 other. Odrzuć nadmiarowy sequence_id. Stare segmenty dają unknown i null. Przy rozszerzeniu zmień odpowiednio deskryptory indeksów i sum kontrolnych. Nie zmieniaj interpretacji historycznych bajtów.
- Przykładowa ścieżka datasets/candles/layout_v1/{uuid}/{interval}/{source}/{partition}/{segment}/. Użyj tego samego rejestru instrumentów, bez kopiowania skal i UUID do segmentów. Partycjonuj po start_ts niezależnie od trades.
- Stosuj obowiązujące reguły v2 dla committed_rows, CURRENT, pinowania generacji, mmap, kontrolowanych alokacji, little-endian i niezależnej kompresji blokowej. time.idx dotyczy start_ts. Każda rewizja zawiera pełną wartość. Zewnętrzny indeks najnowszej wersji K+source odbudowuj z rekordów. Nie zakładaj, że ostatni fizyczny segment zawiera największą rewizję. Usuwanie starszych rewizji nie może odsłonić nieaktualnych danych.
- Start i ceny i64, wolumeny i128, liczniki u64, rewizja u64, stan i jakość u8. Zapisuj macierz dla derived jako kolumny ilości i liczebności per typ × strona. Sumy brzegowe można wyprowadzać przy odczycie. Dla direct dopuszczaj same sumy brzegowe. Rozróżnij obecność opcjonalnych grup za pomocą bitmap ważności. Opisz fizyczne identyfikatory kolumn, bitmapy i nowe wersje w dokumentacji repozytorium.
- Otwarte derived aktualizuj w RAM, unikaj zapisu pełnej rewizji na każdy tick. Zapisuj trwałą wersję przy zamknięciu lub korekcie. Otwarte direct muszą uczestniczyć w zwykłym flush, gdyż nie mają trades do odtworzenia. Widok effective nie wymaga osobnego datasetu.

## Restart i retencja

1. Rejestruj wersje wejściowych segmentów i granice committed_rows użyte do przeliczenia. Identyfikuj również nowe segmenty opóźnionych transakcji. Utrwalaj pochodzenie w metadanych technicznych i indeksach. Nie wprowadzaj WAL. Jeśli dowody są niepełne, wykonaj porównanie z aktualnym katalogiem i bezpieczny replay dotkniętych zakresów.
2. Przed trwałą publikacją zamkniętego derived utrwal odpowiedni prefiks wejścia i metadane. Odbudowa zawsze zastępuje cały wynik, bez ponownego dodawania sumy. Po restarcie odtwórz otwarte okna, sprawdź zamknięte względem zmian trades i wznów naprawy. Nieudowodnione wyniki oznacz stale. Buforowane potwierdzenie nadal może oznaczać utratę ostatnich danych po awarii.
3. Przed usunięciem trades upewnij się, że wszystkie zależne okna wybranych interwałów zostały zamknięte i bezpiecznie opublikowane albo jawnie wstrzymaj retencję i zgłoś alert. Zapisz fakt planowego wygaśnięcia źródła. Wstrzymanie musi być widoczne w inspekcji. Przy braku miejsca ograniczaj przyjęcia. Nie usuwaj trades potrzebnych do otwartego okna lub oczekującej naprawy.
4. Retencja candles działa niezależnie, domyślnie wyłączona. Dotyczy wszystkich wersji danego klucza po end_ts. Po wygaśnięciu trades zachowaj wyniki i ich jakość. Rebuild bez źródła nie może zastąpić istniejącego wyniku zerem. Monitoruj zajętość dysku.
5. Aktualizacja z v2 nie uruchamia historycznego przeliczenia wszystkich instrumentów. Przed wdrożeniem wykonaj kopię danych i próbę odczytu starego katalogu. Po pierwszym zapisie nowego schematu starszy serwer wymaga odtworzenia zgodnej kopii lub osobnej migracji.
