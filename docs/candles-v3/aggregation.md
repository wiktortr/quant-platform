# Kontrakt obliczeń i wyboru źródła

## Identyfikacja

K = (instrument_id, interval, start_ts). Fizyczna wersja dodaje source i revision. Źródła direct i derived mają oddzielne rosnące rewizje. Widok effective zwraca najwyżej jeden rekord dla K, zawsze z faktycznym źródłem. Zakres v3 obejmuje świece transakcyjne. Nie łącz cen mark i indeksu z ceną transakcyjną.

Czas to i64 ns UTC. Dla interwału D wyznacz start = A + floor((exchange_ts − A)/D) × D, end = start + D. Kotwica A to epoka UTC, dla 1w poniedziałek 1970-01-05 00:00 UTC. Użyj dzielenia podłogowego i szerszych obliczeń pośrednich. Okno [start,end) obejmuje lewą granicę. 4h zaczyna się o 00, 04, 08, 12, 16 i 20 UTC. Nigdy nie zaokrąglaj niedopasowanego importu do innej granicy.

## Funkcja agregacji

Dla każdego aktywnego D aktualizuj okno bezpośrednio z zaakceptowanych zdarzeń. Nie czekaj na zamknięcie 1m. Pierwsza transakcja ustawia cztery ceny. Open i close wyznacza minimum i maksimum klucza porządku, high i low wyznacza cena. Klucz to (exchange_ts, brak_sequence, sequence_lub_0, trade_id jako bajty UTF-8), z sekwencją liczbową przed jej brakiem. Zachowaj klucze skrajnych zdarzeń w akumulatorze. Przy remisach bez sekwencji porządek jest powtarzalny, lecz może odbiegać od giełdy. receive_ts i położenie w segmencie nie rozstrzygają remisu.

| Pole | Definicja dla derived |
|---|---|
| open, high, low, close | i64, skala price_scale |
| volume | suma quantity w jednostkach instrumentu, nie nominał w USD |
| trade_count | liczba unikalnych wykonań |
| buy_volume, sell_volume, unknown_volume | sumy ilości według strony agresora |
| buy_count, sell_count, unknown_count | odpowiadające liczebności |
| delta_volume | buy_volume − sell_volume, bez nieznanej strony |
| by_type | dla każdego typu volume, trade_count i sześć pól podziału wg strony |

Podział po typach obejmuje fill, liquidation, partial_liquidation, assignment, unwind, rfq, termination, block, other, unknown. Brak typu to unknown. Nową rozpoznaną tekstowo, ale nieobsługiwaną etykietę zalicz do other i zachowaj surowy tekst w trade. Jedno wykonanie ma dokładnie jedną stronę i jeden typ. Do OHLCV wchodzą wszystkie przyjęte wykonania. Np. sprzedaż typu liquidation o ilości 3 zwiększa wolumen całkowity o 3, sell_volume o 3 i by_type.liquidation.sell_volume o 3. Podziałów nie sumuje się ze sobą.

Wolumen i delta używają i128, liczniki u64, operacje sprawdzane. Przepełnienie przerywa przyjęcie danego zdarzenia przed publikacją. Zakaz saturacji i liczenia na f64. Suma trzech stron i niezależnie suma typów musi równać się volume. Analogicznie dla liczników i dla każdej strony w podziale na typy. Puste klasy w znanym rozkładzie mają zero. by_type może pomijać puste klasy. Brak całego rozkładu ma wartość null.

## Czas i brakujące dane

- Stan open jest widoczny zaraz po przyjęciu batcha. W jednej operacji publikuje się wszystkie objęte interwały i widoczne trades. Nie wykonuj pełnego skanu historii w typowej ścieżce nowego ticka.
- Zegar UTC zamyka niepuste okno przy now >= end + allowed_lateness, także bez następnego ticka. W czasie tolerancji poprzednia świeca może pozostać open obok nowej. Opóźnienie przejścia kontroluje close_tick. Cofnięcie zegara nie otwiera ponownie closed.
- Nie twórz automatycznie świecy w pustym oknie. Jawna świeca direct o volume=0 jest dozwolona. Brak danych, zerowy wolumen i nieznany podział są odrębne.
- Dla direct stan określa dostawca. Nie zamykaj automatycznie nieodświeżonej wartości. Po przekroczeniu końca i tolerancji oznacz niezamkniętą wersję jako stale=true. Nie uwzględniaj jej w effective, jeśli jest dostępny aktualny kandydat.
- Zamknięcie opisuje upływ czasu. Osobne coverage: complete oznacza potwierdzony zakres, partial znaną lukę lub część okna, unverified brak dowodu. Dla direct przyjmij deklarację źródła, domyślnie unverified. Dla derived domyślnie unverified. Upływ czasu, liczba rekordów i sam brak skoków sekwencji nie potwierdzają krańców okna.
- Zaufany proces importu lub synchronizacji potwierdza pełne przedziały przez operację coverage z API. Znana luka unieważnia pokrywające się potwierdzenie. Przy spóźnionym nowym wykonaniu w potwierdzonym zamkniętym oknie cofaj complete do unverified i ponownie weryfikuj. Przechowuj potwierdzenia z identyfikatorem wersji danych. Stan coverage nie zmienia się wyłącznie dlatego, że wygasła retencja surowych danych.

## Konflikty, replay i wybór

Do liczenia deduplikuj po (instrument_id, stabilny trade_id) w zakresie dostępnych trades, włącznie z aktywnym buforem. Ponowienie tego samego zdarzenia z innym receive_ts nic nie wnosi. Identyczność wymaga równego exchange_ts, price, quantity, side, trade_type i sequence_id po normalizacji. Inna treść pod tym samym ID oznacza konflikt, nie automatyczną korektę. Zgłoś go i nie doliczaj spornej kopii. Zachowaj zachowanie surowego archiwum v2, jeśli przechowuje duplikaty. Dla nowych zapisów z włączoną agregacją sprawdzaj konflikt przed przyjęciem. Dla starych sprzecznych kopii oznacz okna jako partial i przerwij zastąpienie poprawnej wersji. Ten sam identyfikator na różnych instrumentach jest dozwolony.

Dla późnego trade po zamknięciu oznacz okno dirty we wszystkich właściwych interwałach. Przelicz z pełnego dostępnego źródła, używając tej samej funkcji co live. Podczas odbudowy poprzednia wersja ma stale=true. Zastąp ją po sprawdzeniu rewizji wejścia. Przy zmianie powtórz lub dołącz przyrost raz. Jeśli retencja, uszkodzenie albo luka uniemożliwia bezpieczne odtworzenie, zachowaj poprzednią wersję z ostrzeżeniem i ustaw needs_backfill. Przy braku poprzedniej wersji udostępnij informację o luce w inspekcji.

Kolejność effective dla jednego K w trybie hybrid i dla historycznych serii po zmianie trybu:
1. Odrzuć przestarzałe wersje, jeśli istnieje aktualna. Jeśli wszystkie są stale, zwróć ostrzeżenie i oznaczoną wersję lub błąd w trybie strict.
2. Preferuj closed przed open, następnie complete przed unverified przed partial.
3. Przy równym stanie i jakości wybierz derived dla complete, a direct w innych przypadkach. Jeśli istnieje tylko jeden kandydat, zwróć go z rzeczywistym coverage.
4. Filtr include_open=false zastosuj przed wyborem. Nigdy nie sumuj wolumenów źródeł, nie dołączaj statystyk z innej wersji i nie twórz hybrydowego OHLC z fragmentów jednego okna. Porównanie jest dostępne przez dwa osobne zapytania źródłowe.

Przykład: import 4h zawiera volume=800. Od trzeciej godziny silnik zarejestrował 140 jednostek. Widok zwraca całe 800 ze źródła direct, gdy obie świece są zamknięte, direct jest unverified, a derived partial. Po pełnym backfillu i potwierdzeniu zakresu wybiera wynik derived. Obie wersje źródłowe pozostają dostępne.
