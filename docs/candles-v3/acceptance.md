# Odbiór, regresja i benchmarki

Użyj sterowanego zegara i odizolowanych katalogów. [Wejście](examples/trades.json) zakłada skale 2 i 0, zegar startowy 2026-12-17 00:01:01 UTC i 5 s tolerancji. [Wyniki](examples/expected.json) zawierają wybrane pola po zamknięciu do 04:00:05 UTC. Dane celowo są nieuporządkowane. Test importu wykonaj osobno.

| Test | Działanie i oczekiwany wynik |
|---|---|
| T01 | Uruchom silnik w pustym katalogu. Zarejestruj instrument bez candles. GET zwraca off, pustą listę i rewizję 0. Po restarcie nie powstają świece. Włącz 1m, 1h i 4h tylko dla A, dla B wyłącznie 5m. Testuj konflikt If-Match, zmianę w połowie okna, usunięcie i ponowne włączenie. 60m i 1h w jednej liście dają błąd. |
| T02 | Zarejestruj UUID bez trades. Import direct zwraca OHLCV i null w brakujących metrykach. Powtórzenie nie tworzy nowego rekordu. Wariant open v1 → open v2 → closed v3 zastępuje wartości. Sprawdź konflikt rewizji, zły czas, low > open i niespójny podział. |
| T03 | Po pierwszym ticku trzy odczyty przed flush zwracają OHLC równy jego cenie. Tick dokładnie na 00:01 należy do następnej minuty. O 00:01:05 wcześniejsze okno jest closed bez kolejnej transakcji. Cisza do 04:00:05 nie generuje pustych rekordów. |
| T04 | Porównaj wektory ze wszystkimi polami oczekiwanymi. Pierwsza minuta ma 10 jednostek, z czego 4 to sprzedaż z likwidacji. Sprawdź każdy typ, unknown, other, typ bez strony, stronę bez typu, sumy macierzy, duże i128 i odrzucenie przepełnień. |
| T05 | Zmień kolejność batchy, dodaj remis czasowy z różnymi sekwencjami i bez nich. Porównaj live z replay, po sortowaniu, restarcie i kompresji. Sprawdź UTC, 03:59:59.999999999, 04:00:00 i poniedziałek 00:00. |
| T06 | Ponów ID po reconnect i restarcie. Liczniki bez zmian. Zmień cenę pod starym ID, oczekuj konfliktu. Po zamknięciu dodaj do pierwszej minuty unikalny buy fill o cenie 9800 i ilości 2 w sekundzie 55. Po naprawie low=close=9800, volume=12, delta=3, trade_count=5. Zmień też 1h i 4h, pozostaw drugą minutę bez zmian. |
| T07 | Połącz przykłady direct i derived dla tego samego K. Gdy oba closed i unverified, effective ma 50 i null dla stron. Po potwierdzeniu pierwszej minuty ma 10 i podział stron. Nie może zwrócić 60. Odczyty direct i derived nadal niezależne. |
| T08 | Przerwij zapis przed i po CURRENT oraz między flush trades a publikacją derived. Zrestartuj. Wynik odpowiada odzyskanym danym, a luki są widoczne. Wymuś retencję surowych danych. Zweryfikuj zachowanie świec i odrzucenie niebezpiecznej odbudowy. |
| T09 | Sprawdź zakres [from,to), projekcję, stary kursor, metadane i statystyki. Rozróżnij liczbę wersji od liczby okien. Zasymuluj zewnętrzny program przez REST. Uzupełnij brakującą świecę direct, popraw zamkniętą wyższą rewizją z correction_reason i ponów żądanie bez podwojenia wyniku. Osobno uzupełnij brakujące trades, sprawdź odrzucenie starej input_revision, potwierdź pokrycie z dowodem i zleć rebuild bez zmiany direct. Uruchom testy OpenAPI i aktualnego klienta. |
| T10 | Zatrzymaj workera, zapełnij kolejkę, wymuś brak budżetu i równoległy odczyt. Wymagaj jawnej odmowy lub kontrolowanego oczekiwania, nigdy zniknięcia pojedynczego interwału po sukcesie zapisu. |
| T11 | Uruchom serwer i osobny odbiornik ZeroMQ. Sprawdź każdy wiersz stdout zgodnie z [kontraktem](events.md). Dwa ticki w jednym batchu dla 1m, 1h i 4h dają 2 transakcje i 6 aktualizacji open przed flush. Zegar zamyka kolejno trzy okna bez nowych ticków. Sprawdź także mode=off, direct open i closed, unchanged, korektę po rebuild, odrzucenie rekordu, zatrzymanie i powrót odbiorcy oraz pełną kolejkę. |

## Pomiary

Porównaj ten sam commit przy off, 1m, 1m+1h+4h oraz wszystkich dziewięciu interwałach. Powtórz dla 1 i 100 instrumentów, batchy 1/1000/8192, danych uporządkowanych oraz 1% opóźnionych. Mierz oddzielnie REST i bibliotekę. Użyj identycznego ziarna, tego samego sprzętu i trybu synchronizacji. Sprawdź też import 1 mln świec, odczyt ostatnich 1000 i odtworzenie po restarcie.

Raportuj trades/s, candles/s importu i rebuild, p50/p95/p99 od przyjęcia do widoczności, odchylenie zamknięcia od end+lateness, zaległe naprawy, pamięć zarządzaną, RSS, CPU, rozmiar indeksów, liczbę plików i zapisane bajty. Podaj narzut względem off. Nie mieszaj czasu sieci z czasem giełdowym. Ustal docelowe SLO po pomiarach. Warunek funkcjonalny: odczyt po sukcesie zwykłego zapisu widzi zmienioną świecę, dla korekty co najmniej flagę stale.

Zmierz również [koszt publikacji zdarzeń](../benchmarks.md), liczbę wiadomości odebranych przez konsolę i wpływ wolnego odbiorcy na przyjmowanie zapisów.

Warunkiem odbioru są T01–T11, restart na danych M9 i bezpieczna odmowa otwarcia nieobsługiwanej wersji, aktualizacja README i dokumentacji, raport z pomiarów oraz działające CI i Docker Compose.
