# Wymagania przyrostowe · etap 3

## Zakres odbioru

| ID | Zachowanie wymagane w tym etapie | Test |
|---|---|---|
| C01 | Rejestracja instrumentu z konfiguracją candles i zmiana interwałów bez zmiany UUID lub skal. Brak ustawień oznacza tryb off. | T01 |
| C02 | Zapis jednej lub wielu świec zewnętrznych bez wpisów w trades, w tym aktualizacja bieżącej świecy. | T02 |
| C03 | Po przyjęciu batcha trades aktualne wartości każdego aktywnego interwału są dostępne do odczytu. | T03 |
| C04 | OHLCV, liczby i wolumeny wg strony agresora, rodzaju wykonania i ich kombinacji. | T04 |
| C05 | Wynik zależy od czasu wykonania, jest odtwarzalny po restarcie i niezależny od kolejności dostawy. | T05 |
| C06 | Obsługa duplikatów, spóźnień, korekt zamkniętych okien i braków historii. | T06 |
| C07 | Rozdzielenie źródeł, jednoznaczny wybór rekordu, brak podwójnego wolumenu. | T07 |
| C08 | Trwały dataset candles, odczyt po kompresji i wygaśnięciu trades, naprawa po awarii. | T08 |
| C09 | Odczyt zakresu, inspekcja, paginacja, odbudowa oraz aktualizacja klienta Rust i OpenAPI. | T09 |
| C10 | Limity pamięci, kontrola przeciążenia i porównanie wydajności względem trybu off. | T10 |
| C11 | [ZeroMQ](events.md) po każdym przyjętym trade, imporcie direct i każdej agregacji derived (open i closed). Osobny serwis wypisuje wiadomości w konsoli. | T11 |

## Konfiguracja instrumentu

Sekcja [candles] w istniejącym metadata.toml należy do instrumentu, również gdy nie ma katalogu z segmentami trades. Przykład w [metadata.toml](examples/metadata.toml). Jeden rejestr pozostaje źródłem prawdy o skalach. Brak sekcji oznacza wyłączone liczenie i pustą listę. Ponowny POST bez candles nie resetuje sekcji.

| mode | Gotowe świece | Liczenie z trades |
|---|---|---|
| off | wyłączone | wyłączone |
| direct | tak | wyłączone |
| derived | wyłączone | tak |
| hybrid | tak | tak, obie serie osobno |

Tryb określa produkcję danych. Odczyt historyczny pozostaje możliwy po wyłączeniu. Każdy interwał z listy działa w wybranym trybie. Lista początkowa może być różna dla każdego UUID. Obsłuż co najmniej 1m, 5m, 15m, 30m, 1h, 4h, 12h, 1d, 1w. Dodatkowe stałe interwały lokalne dopuszczalne po walidacji. Normalizuj np. 60m do 1h i odrzuć powtórzenia. Bez miesięcy kalendarzowych. Odrzuć 0, wartości ujemne, przepełnienia i przekroczenie limitu. Pusta lista tylko dla off.

Zmianę konfiguracji serializuj z przyjmowaniem batchy. Zapisz atomowo nową rewizję metadanych i moment aktywacji. Odpowiedź zwraca granicę obowiązywania. Nowy interwał derived zaczyna od bieżącego okna. Przelicz już przyjęte trades tego okna z jednego snapshotu, potem zastosuj przyrosty dokładnie raz. Przy braku pełnego początku oznacz partial lub unverified. Starsze okna przeliczane wyłącznie na żądanie. Usunięcie interwału zamraża otwarte okna derived jako przerwane (closed, partial, reason=disabled). Nie kasuj historii. Przy ponownym włączeniu odtwórz aktualne okno z dostępnego zakresu i nie dodawaj go do starej wartości.

Dla direct wyłączenie zatrzymuje import i zachowuje ostatni stan oraz rewizję dostawcy. Proponujemy oznaczyć przerwaną otwartą świecę lokalnie jako stale do czasu aktualizacji. Po ponownym włączeniu zewnętrzny program może przesłać brakujące świece i korekty przez [REST](api.md).

Globalny fragment [config-fragment.toml](examples/config-fragment.toml) podlega dotychczasowemu TOML + ENV, np. MARKET__DATASETS__CANDLES__CLOSE_TICK=250ms. Globalne enabled=false wstrzymuje tworzenie świec i udostępnia historię. Czas wstrzymania oznacz jako wymagający przeliczenia. Nie zastępuj list instrumentów domyślną listą globalną.

## Realizacja

1. Zainicjalizuj aktualny schemat w pustym katalogu. Dodaj pola trade, ustawienia instrumentu i wektory referencyjne.
2. Udostępnij dataset candles, zapis direct, zapytania, korekty i inspekcję.
3. Dodaj wspólny agregator dla replay i live, aktualizacje w RAM, zamykanie zegarem oraz typy i strony.
4. Wdróż hybrid, kontrolę pokrycia, odbudowę, retencję i recovery. Wykonaj testy równoległości.
5. Dodaj wysyłanie zdarzeń i konsolowy serwis odbiorczy.
6. Uzupełnij README, specyfikację dysku, instrukcję pierwszego uruchomienia i restartu, OpenAPI i klienta. Opublikuj wyniki pomiarów oraz ograniczenia.

Etap zachowuje single-node, brak WAL i PostgreSQL, fizyczne kolumny, zewnętrzne indeksy, generacje i CURRENT. Poza zakresem są nowe konektory, dedykowany serwis agregacji, frontend, DSL, wskaźniki i świece wolumenowe. Czas rzeczywisty oznacza aktualizację wartości na wejściu. Klient może odpytywać REST. Serwer równolegle wysyła zdarzenia przez ZeroMQ.
