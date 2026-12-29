# Odbiór M10

Testy automatyczne używają deterministycznego serwera REST/WS Kraken, kontrolowanego zegara, tymczasowego PostgreSQL i odizolowanych katalogów MDSE. Weryfikuj dane przez publiczne interfejsy oraz niezależną kontrolę stanu katalogu. Zewnętrzny Kraken nie jest zależnością CI.

| ID | Próba i wymagany wynik |
|---|---|
| K01 | Dwukrotna migracja, dwa równoczesne procesy sync, pełny katalog obu klas. Jedna tożsamość na produkt, brak podwójnego utworzenia. Po przerwaniu pobierania Spot zachowaj poprzednią wersję Spot i pozwól odświeżyć pochodne. |
| K02 | Zmień alias, wycofaj produkt, wprowadź nową serię pod starym symbolem. Zachowaj UUID przy zmianie aliasu i rozdziel serie. Przerwij proces po rejestracji w MDSE przed ready. Wznowienie wykorzystuje ten sam UUID. Zmiana skali blokuje zapis. |
| K03 | Dla [rankingu](ranking.csv) ustaw czas 2026-12-17 01:00 UTC. A02 to stablecoin, A04 nie ma Spot/USD, pozostałe mają po jednej aktywnej parze i kontrakcie perpetual. Oczekuj obu flag dla Spot A01, A03 oraz A05–A12 i zera aktywnych pochodnych. Sprawdź brak zmian po powtórzeniu, odrzucenie starej wersji, braku dziesiątej pary i przeterminowanego pliku. |
| K04 | Wymuś cztery kombinacje flag, również dla pochodnych, i zmianę podczas pobierania strony. W ciągu dwóch cykli rozpocznij zastosowanie nowej rewizji bez restartu. Odświeżenie katalogu nie zmienia ręcznego wyboru. Po wyłączeniu brak nowego pobierania i utraty zapisanej historii. |
| K05 | Wprowadź tę samą partię po obu transportach w obu kolejnościach i równolegle. Dwa nowe ID i trzy interwały dają dwa surowe wiersze, dwie wiadomości trade i sześć aktualizacji open. Sprawdź duplikat w jednym batchu, inny receive_ts, konflikt ceny, mode=off, kompresję i restart. Zachowaj semantykę zwykłego REST M9. |
| K06 | Utrać ACK po przyjęciu, wyślij ponownie z tym samym i nowym ID partii. Wymuś częściowy zapis dla [nowy, duplikat, nowy]. Po rozliczeniu dwóch pozycji processed=2, inserted=1, duplicates=1. Ponowienie sufiksu daje dokładnie dwa nowe wykonania w całej próbie. |
| K07 | Nieznana wersja, błędna ramka, nieznany UUID, stare ustawienia, przekroczenie skali, retencji, rozmiaru i budżetu. Sprawdź kody, brak częściowo widocznych interwałów, odzyskanie po 429 i działanie REST M9 przy wyłączonym wejściu. |
| K08 | Dla Spot potwierdź blokadę subskrypcji Unified i działanie REST. Dla pochodnych odtwórz zweryfikowane wiadomości Unified WS. Sprawdź wiele wykonań w ramce, aliasy, bardzo małe ilości, typy, jednostki, brak strony i różne precyzje czasu. Sprzeczne ID lub niepewna jednostka nie mogą podwoić agregatu. |
| K09 | Odmowa subskrypcji, brak heartbeat, zerwanie sesji i spóźniona ramka po unsubscribe. Odtwórz jedynie aktualny wybór, odnotuj lukę i nie twórz drugiej równoległej subskrypcji tego samego rynku. |
| K10 | Sprawdź strony z granicznym czasem, powtórzonym kursorem, błędem 429 i limitem historii Kraken. Nie zapętlaj klienta. Starsze niedostępne dane oznacz jako lukę. Bieżące OHLC pozostaje open. Zgodne direct nie dowodzi pokrycia trades. |
| K11 | Zatrzymaj sync przed flush, po flush i przed zapisaniem kursora. Wznów na niepustym katalogu. Porównaj widoczne dane z przebiegiem bez awarii. Nie przesuwaj pokrycia przez niepotwierdzoną stronę. |
| K12 | Popraw zamknięte direct wyższą rewizją, ponów żądanie, uzupełnij brakujące trades i wymuś konflikt input_revision. Dopiero zweryfikowany zakres po ponownym odczycie może uzyskać complete. Rebuild nie zmienia direct. |
| K13 | W trakcie historii dla [T−24h,T) odtwórz live od T−5 min, przerwij live i napraw lukę. Wynik OHLCV, macierzy typów, liczników i ID odpowiada unikalnej sumie zbiorów wejścia. Dla live-only luka pozostaje zgłoszona bez pobrania. |
| K14 | Wyłącz kolejno PostgreSQL, sync, live, konsolę i MDSE. Sprawdź czas ważności polityki, zatrzymanie wzrostu kolejek, degradację, SIGTERM, odtworzenie i brak zależności silnika od PostgreSQL. Zweryfikuj brak danych cenowych w bazie oraz sekretów w logach. |
| K15 | Compose uruchamia dwa nowe serwisy, PostgreSQL, serwer i konsolę. Jedynie serwer montuje dane MDSE. Sprawdź niezależne wolumeny, prywatne porty, migrację i wymianę kontenerów. Uruchom T01–T11, pełne bramki Cargo, testy SDK, OpenAPI i ramek. |
| K16 | Opublikuj wyniki poniższych pomiarów, przegląd migracji i osobny protokół testu publicznych źródeł. Niezgodność identyfikatorów między źródłami blokuje aktywację danego mapowania i musi być opisana. |

## Pomiary

Dla tego samego wydania, sprzętu, zegara, budżetów i ustawień flush porównaj dotychczasowe REST, nowe REST i ZeroMQ. Użyj 1, 10 i 100 instrumentów oraz partii 1, 64 i 256. Porównaj off i 1m+1h+4h. Uruchom live samodzielnie, historię samodzielnie i oba równocześnie. Powtórz z wolną konsolą, przerwą sieci i 1% powtórzeń. Rozgrzewkę wyłącz z pomiaru. Wykonaj co najmniej trzy powtórzenia i zapisz również surowe wyniki.

Raportuj nowe trades/s, wiersze historii/s, czas nadrobienia godziny przerwy, p50/p95/p99 od lokalnego odbioru WS do ACK i do odczytu REST, opóźnienie zamknięcia świec, liczbę ponowień, konfliktów, luk i odrzuceń. Oddziel czas giełdy od pomiarów monotonicznych. Raportuj CPU i RSS per proces, pamięć zarządzaną silnika, maksymalne kolejki, rozmiar katalogu i czasy restartów. Po opróżnieniu kolejek wymagaj zgodności wszystkich rozliczonych ID z oczekiwanym zbiorem, bez podwojonego wolumenu i bez niezgłoszonych strat. Progi wydajności ustal po pomiarach.

Test z publicznym Kraken ma być ograniczony czasowo i respektować limity. Dla co najmniej jednej pary Spot i jednego kontraktu porównaj katalog, potwierdzenie subskrypcji, wspólne wykonania REST/WS, kroki cen i jednostki ilości. Dla Spot do czasu udostępnienia Unified sprawdź odmowę i brak subskrypcji w live. Odróżnij brak aktywności od niezgodności. Zapisz datę i wyniki bez kluczy i danych prywatnych.
