# M10 – pomiary lokalne 2026-12-24

Rust stable 1.99.1, release, Darwin arm64. [Surowe próbki transportu](transport.jsonl) i [obu serwisów](services.jsonl) zapisano jako JSON Lines. Czasy pochodzą z zegara monotonicznego klienta. Pomiary wykonano na współdzielonym komputerze, częściowo podczas kompilacji i testów. Wyniki służą do wykrywania kosztów i sprawdzenia poprawności. Nie określają przepustowości produkcyjnej.

## Transport MDSE

`python3 scripts/m10_bench.py` uruchamia serwer w nowym katalogu dla każdego trybu. Budżet 2048 MiB, bufor 1 MiB, flush 1 h, retencja wyłączona, odbiornik PULL. Po jednym zapisie rozgrzewającym na nowy UUID. Kolejne pule 1, 10 i 100 zarejestrowanych instrumentów. Każda próba dotyczy jednej partii na ścieżkę z puli, przy obu wejściach są dwa zadania. Rozmiary 1, 64, 256. Trzy powtórzenia każdej kombinacji. Przebiegi base, slow (2 ms pauzy co 64 zdarzenia), repeat (około 1% powtórzeń na wejściach dostawcy) i reconnect (nowy DEALER i powtórzenie przyjętej partii w wariantach z ZeroMQ). Łącznie 756 prób. Każde żądanie ZeroMQ otwiera DEALER. Test mierzy także koszt nawiązania połączenia.

Poniższa tabela łączy rozmiary i pule dla base. Wiersze/s to liczba nowych rekordów podzielona przez sumę czasów prób z kontrolnym GET, z uwzględnieniem obu równoległych partii. Percentyle nearest rank w µs liczone z 27 partii na wiersz lub 54 dla obu wejść. Pierwsza kolumna czasu zawiera opóźnienie do odpowiedzi, druga do weryfikacji REST. W pliku samples zapisano te dwa czasy i liczbę nowych rekordów. Us oznacza czas całej próby.

| Agregacja | Ścieżka | Wiersze/s | ACK p50 / p95 / p99 | GET p50 / p95 / p99 |
|---|---|---:|---|---|
| off | REST M9 | 31 446 | 1690 / 4775 / 5304 | 2439 / 6238 / 7242 |
| off | REST ingest | 31 579 | 1911 / 4694 / 6026 | 2624 / 5764 / 7067 |
| off | ZeroMQ | 29 096 | 1972 / 4261 / 4290 | 2856 / 5504 / 5727 |
| off | oba | 40 119 | 2310 / 6681 / 8442 | 3277 / 8811 / 10593 |
| 1m+1h+4h | REST M9 | 13 636 | 4080 / 16461 / 19866 | 4845 / 17769 / 21374 |
| 1m+1h+4h | REST ingest | 11 509 | 4482 / 20541 / 20927 | 5215 / 22204 / 22305 |
| 1m+1h+4h | ZeroMQ | 12 746 | 4345 / 20235 / 20826 | 5110 / 21663 / 22215 |
| 1m+1h+4h | oba | 14 327 | 6108 / 30586 / 36516 | 8163 / 34601 / 38670 |

Po opróżnieniu kolejek każdy tryb dał 51 987 nowych transakcji z rozgrzewką, w tym 43 320 na wejściach dostawcy. Oba wejścia rozliczyły 5893 duplikaty łącznie, bez konfliktów, odrzuceń lub partial. Po restarcie sprawdzono zbiory ID per UUID i wolumen 4h przy aktywnej agregacji. Odbiornik dostał 51 987 lub 207 948 wiadomości, w tym 155 961 aktualizacji agregatów w drugim trybie.

| Wskaźnik serwera | off | 1m+1h+4h |
|---|---:|---:|
| CPU user + system, s | 14,91 | 17,03 |
| RSS szczyt, B | 58 671 104 | 114 769 920 |
| Pamięć zarządzana na końcu, B | 194 834 850 | 197 559 594 |
| Szczyt kolejki zdarzeń | 3882 | 72 612 |
| Ponowienia publikacji | 1 | 10 |
| Katalog po restarcie, B | 3 707 092 | 3 742 534 |
| Start z danymi do ready, s | 1,545 | 2,847 |

## Serwisy

`python3 scripts/m10_services_bench.py` uruchamia trzy niezależne bazy i katalogi danych. Jedna syntetyczna godzina dla kontraktu obejmuje 60 wykonań, po jednym na minutę. Sync once z pobraniem, zapisem, flush, weryfikacją i próbkami direct trwał 15,43 / 14,50 / 18,20 s, łącznie 3,74 wiersza historii/s. Następnie każda próba przesłała 31 wykonań live, pierwsze pominięto w percentylach. Sprawdzono 91 unikalnych ID na próbę. Lokalna atrapa Unified wysyła pojedyncze wykonania przez stałe połączenie. Pomiar obejmuje WS od chwili tuż przed wysłaniem do przekazania ACK przez pośrednika ZeroMQ i kontrolnego GET. Dla 90 próbek uzyskano p50/p95/p99 1186/11195/12200 µs i 2751/17707/20481 µs. Nie odejmowano opóźnienia atrapy ani pośrednika.

Maksymalne RSS z wait4 w bajtach wyniosły 10 010 624 dla sync, 9 814 016 dla live i 19 660 800 dla MDSE. Czasy CPU na próbę mieściły się odpowiednio w 0,029–0,035 s, 0,025–0,038 s i 1,42–1,57 s.

[Próba zamknięcia](close.jsonl) używa scripts/m10_close.py, okna 1m i zegara serwera z close_tick 250 ms. Kontrola GET potwierdziła open przed terminem i closed po upływie 63,503 / 226,498 / 129,026 ms od końca okna powiększonego o allowed_lateness. Próbkowanie co 5 ms i obsługa GET są wliczone w wynik.

## K16 – pełna macierz usług

[Surowe dane](matrix.jsonl) obejmują 648 prób i cztery rekordy podsumowania. [Generator](../../../scripts/m10_matrix.py) uruchamia lokalne REST i WS, PostgreSQL 17, MDSE, stały proces live i proces sync w trybie `once UUID`. [Walidator](../../../scripts/m10_report.py) sprawdza kompletność kombinacji i odtwarza tabele. [Instrukcja uruchomienia](../../../docs/testing.md#m10-acceptance).

Dla obu trybów agregacji wykonano po trzy powtórzenia każdej kombinacji 1, 10 i 100 aktywnych instrumentów, partii 1, 64 i 256 oraz czterech wariantów ruchu. Każda próba dotyczy jednego instrumentu wybranego rotacyjnie. W trybie both bariera synchronizuje odpowiedź historii z wysłaniem ramki live. Źródła współdzielą jedno wykonanie. Pominięto w czasach po jednej rozgrzewce dla każdego nowego UUID.

Wolny odbiornik przerywa odczyt na 2 ms co 64 zdarzenia. Wariant powtórek wprowadza 1% duplikatów rozliczanych w strumieniu. Przerwa oznacza utratę pierwszego ACK w pośredniku ZeroMQ i retransmisję po 500 ms albo zerwanie pierwszego żądania HTTP dla samej historii. Podczas pierwszej próby z agregacją i równoległymi testami wyczerpano limit ponowień live. Odrzucono cały niepełny przebieg tego trybu i powtórzono go osobno.

Przepustowość oznacza liczbę nowych unikalnych wykonań na sekundę obliczoną z sum czasów prób. Wlicza sprawdzenie odczytu i metryk live oraz start procesu sync dla historii. Kolumny czasowe pokazują p50 / p95 / p99 metodą najbliższej rangi dla ruchu bazowego. Zegar monotoniczny live mierzy czas od odebrania ramki do dopasowanego ACK. Górna granica czasu odczytu dodaje czas od przekazania ACK przez pośrednika do weryfikacji ID przez GET, co może dwukrotnie uwzględniać przesłanie ACK. Znaczniki czasu giełdy służą wyłącznie do identyfikacji zakresów.

CPU i RSS z wait4 obejmują pierwszy proces MDSE i cały proces live wraz z rozgrzewką. Dla sync podano sumę czasu CPU i największy RSS procesów z mierzonych prób.

| Tryb | Ruch | Bazowy | Wolny odbiornik | Powtórki | Przerwa | ACK µs | Odczyt µs |
|---|---|---:|---:|---:|---:|---|---|
| off | live | 55496 | 46413 | 66368 | 194 | 950 / 3428 / 3864 | 1473 / 4720 / 5552 |
| off | history | 1151 | 1307 | 1639 | 98 | — | — |
| off | both | 1110 | 4836 | 2452 | 371 | 1022 / 2678 / 2880 | 1925 / 10296 / 11406 |
| 1m+1h+4h | live | 14734 | 15605 | 14831 | 179 | 3400 / 24881 / 26189 | 4544 / 26774 / 28666 |
| 1m+1h+4h | history | 197 | 182 | 188 | 51 | — | — |
| 1m+1h+4h | both | 638 | 671 | 663 | 325 | 5548 / 23820 / 27974 | 7534 / 49233 / 349073 |

| Tryb | Proces | CPU s | Szczyt RSS B |
|---|---|---:|---:|
| off | MDSE | 6.644 | 57704448 |
| off | live | 0.266 | 11583488 |
| off | sync | 1.604 | 10797056 |
| 1m+1h+4h | MDSE | 28.112 | 46219264 |
| 1m+1h+4h | live | 0.599 | 10813440 |
| 1m+1h+4h | sync | 2.622 | 10846208 |

- off – 46102 nowych transakcji, 6100 duplikatów, 54 ponowień live, 46102 zdarzeń, szczyt kolejki 256, pamięć zarządzana 195479084 B, katalog 3838153 B, restart 0.953 s.
- 1m+1h+4h – 46102 nowych transakcji, 6100 duplikatów, 54 ponowień live, 184409 zdarzeń, szczyt kolejki 5660, pamięć zarządzana 195110956 B, katalog 4219703 B, restart 3.939 s.

Liczniki końcowe obejmują rozgrzewkę. W obu trybach po opróżnieniu kolejek i restarcie odczytano oczekiwane zbiory ID dla wszystkich 100 instrumentów. Przy włączonej agregacji wolumen 4h każdego instrumentu odpowiadał liczbie unikalnych wykonań. W ukończonych przebiegach nie odnotowano konfliktów, odrzuceń ani luk. Krótkie próby na współdzielonym komputerze są wrażliwe na koszty zapisu i startu procesów. Przed ustaleniem progów należy powtórzyć test pod ciągłym obciążeniem na wydzielonej maszynie.
