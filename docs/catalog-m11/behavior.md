# M11 — Reguły katalogu i wyszukiwania

Wymagania [M11](../milestones/m11.md) dla [modelu metadanych](schema.md). Obowiązują zasady M10 poza opisanymi zmianami.

## B01. Publikacja katalogu

Sync zapisuje próbę w catalog_runs i sprawdza kompletność, rozmiar, unikalność oraz jednostki zgodnie z S01 M10. Jedna transakcja na feed publikuje wersję, aliasy, statusy i odpowiadające zmiany wyszukiwarki. Równoległe publikacje tego samego feedu serializujemy. Starsza próba nie może zastąpić nowszej. Brak produktu w kompletnej odpowiedzi oznacza missing tylko w tym feedzie. Awaria lub niepełna odpowiedź zapisuje wynik próby i pozostawia poprzedni katalog.

Zmiana aliasu zamyka stary okres. Ponowne użycie symbolu przez nową serię wymaga nowego UUID. Przy braku dowodu ciągłości wstrzymujemy powiązanie do weryfikacji. Zmiana skali, jednostki, aktywa, mnożnika lub rozliczenia powoduje conflict bez podmiany zatwierdzonych parametrów. Korekta ekonomicznego powiązania nie przenosi historii ani polityk między listingami. Żadna synchronizacja nie nadpisuje ręcznej edycji.

Dla pola prezentacyjnego kolejność to ręczna korekta, sprawdzona nazwa katalogowa, nazwa źródłowa i deterministyczna etykieta z symbolu i typu. Opis może pozostać pusty. Nazwę ograniczamy do 255 znaków, krótki opis do 1024, symbol do 128. Odrzucamy nieprawidłową długość bez cichego obcinania klucza. Zwracamy zwykły tekst i źródło etykiety. Przy indeksowaniu uwzględniamy także pierwotną nazwę dostawcy.

## B02. Selekcja i klasyfikacja

CLI sync zachowuje list, classify, preview, apply, set, bind, register, once i confirm. Operacje na dawnym UUID wskazują listing. Klasyfikacja obsługuje jawne kind, opcjonalny sub_kind i klucz rankingu. Starsze argumenty mapujemy według [reguł migracji](migration.md). Niejednoznaczny kod aktywa wymaga UUID. Korekta klasyfikacji unieważnia stary podgląd wyboru. Nie zmienia aktywnych flag samoczynnie.

1. Profil TOP 10 jest przypisany do Kraken Spot/USD. Zachowujemy format CSV, limit 1 MiB, jeden czas UTC i źródło, dodatnie pozycje, wiek od 0 do 24 h i jawne zastosowanie. Sortujemy po pozycji i identyfikatorze wejścia. Pomijamy duplikaty również po kanonicznym UUID aktywa.
2. Wymagamy potwierdzonego kind crypto. Domyślne wykluczenia to stablecoin, wrapped i leveraged zgodnie z M10. Profil dopuszcza opcjonalne wykluczenie liquid_staking w profilu. Lista przyjmuje wyłącznie znane podtypy crypto. Nieznany rodzaj odpada. Dla zatwierdzonego crypto z NULL podtypu zachowujemy kwalifikację M10 i sygnalizujemy brak szczegółu w podglądzie. Warunek musi jawnie obsługiwać NULL. USDT i USDC z podtypem stablecoin odpadają w ustawieniach domyślnych.
3. Dla każdego aktywa wymagamy dokładnie jednej dostępnej pary USD w tym feedzie, bez konfliktu i z obsługą historii. Zapisujemy przyczyny pominięcia i dobieramy kolejne aktywa do dziesięciu. Brak dziesiątej pary, konflikt z ręcznym wyborem lub zmiana rewizji blokują całość.
4. Preview pokazuje dodania, wyłączenia, blokady, przyczyny i rewizję bez zapisu. Apply ponownie sprawdza dane i zgodność wyniku z podglądem, jeżeli go dostarczono. Pod blokadą aktualizuje tylko objęte profilem polityki oraz audyt i rewizję w jednej transakcji. Powtórzenie bez zmian nie tworzy wersji. Inne feedy i jawnie wybrane pochodne pozostają bez zmian.
5. Obie intencje wybranych par są włączone. Spot live pozostaje zablokowany bez zastępowania kontraktem. Ręczne set konkretnego listingu zachowuje niezależne flagi, ochronę i sprawdzenie oczekiwanej rewizji. Zmiany zaczynają obowiązywać w ciągu dwóch cykli odczytu przy dostępnych zależnościach.

## B03. Dostęp i wykonanie

Sync rejestruje w MDSE tylko obsługiwane listingi z aktywną polityką, po sprawdzeniu kompletności parametrów. Odczyt zwrotny UUID, skal i ustawień poprzedza ready. Nieobsługiwane konstrukcje, w tym indeksy i stopy, pozostają wyszukiwalne z uzasadnieniem. Nie syntetyzujemy transakcji ani ilości dla obserwacji.

Widok collection.subscriptions wystawia listing_id, identyfikator i kod feedu, dostawcę, symbole rest i ws, skale, rewizje, interwały, tryb, granice historii, priorytet, intencje i skuteczne flagi live oraz sync z przyczyną blokady. Zachowujemy informację spot_live_unavailable. Odczyt roli live ograniczamy do potrzebnych kolumn widoku dla Kraken. Brak dostępu do tabel, polityk zapisu i danych innych dostawców.

Wymagane są aktywny dostawca i feed, zgodność możliwości feedu i listingu, ready, właściwy stan produktu i ważny alias odpowiedniego kanału. Brak WS nie blokuje historii REST. Live wymaga online i Unified Derivatives, historia dopuszcza jawnie wybraną serię wygasłą. CLI pokazuje również pominięte listingi i przyczyny. Zachować limity, TTL, odstępy ponowień, obsługę późnych ramek, raportowanie luk, metryki, blokadę niepotwierdzonych granic i semantykę M10. Priorytet porządkuje gotowe zadania z ochroną przed zagłodzeniem. Własny okres zastępuje globalny tylko dla danego listingu. Odcięcie historii respektuje przedział [od, do).

## B04. Wyszukiwanie dla przyszłego UI

GET /api/v1/catalog/search i polecenie search w sync korzystają z identycznego parametryzowanego zapytania market-metadata. [API](api.md) określa nazwy filtrów i format odpowiedzi.

| Element | Kontrakt |
|---|---|
| Wejście | Tekst po przycięciu do 128 znaków maksimum, limit domyślny 25, zakres 1–100, opcjonalny nieprzezroczysty kursor. Za długi tekst odrzucamy. Pusty tekst wymaga filtra. |
| Filtry | Dostawca, feed, giełda, klasa, typ, kind i sub_kind aktywa bazowego, waluta, kraj, emitent, zbywalność, dostępność live lub historii, stan i aktywność. Opcje dodatkowo po bazie, stronie, zakresie strike i wygaśnięcia. AND między grupami, OR wewnątrz grupy. |
| Wynik | Jeden wiersz na listing, oba UUID, symbol, nazwa i jej źródło, opis, typ, klasa, giełda, dostawca, feed, jednostka, dostępność, blokada, flagi polityki i pole dopasowania. Oddzielne wyniki dla każdej serii. Domyślnie aktywne, z możliwością włączenia wygasłych i brakujących. |
| Strony | Porządek po kategorii trafienia, malejącej punktacji, normalized_symbol i listing_id. Kursor zawiera klucz ostatniego wiersza, wersję publikacji oraz powiązanie z filtrami i tekstem. Niezgodny lub przeterminowany kursor wymaga rozpoczęcia od pierwszej strony. Bez głębokiego OFFSET. |

**catalog.instrument_search** to odtwarzalna projekcja. listing_id PK/FK wskazuje źródło, instrument_id definicję. symbol i name przechowują etykiety, normalized_symbol klucz bez separatorów, aliases i identifiers tablice tekstowe, search_text znormalizowane warianty, search_vector słowa nazw i opisów. provider_id, exchange_id?, feed_id, asset_class_id, instrument_type_id, is_tradable i is_active obsługują filtry, updated_at określa aktualność. Pozostałe warunki dołączamy po indeksowanych kluczach. Instrukcje operacyjne zawsze rozstrzygamy na tabelach źródłowych.

- Zachowujemy oryginał. Normalizujemy wielkość liter, akcenty i odstępy. Dla symboli dodajemy wariant bez spacji, ukośników, kropek, łączników i podkreśleń. Kolizja normalizacji nie łączy rekordów. XBT i BTC wiąże potwierdzony alias. Nie traktujemy tekstu jako wyrażenia SQL, wzorca użytkownika ani składni tsquery.
- Kolejność trafień to dokładny identyfikator, symbol, alias, prefiks symbolu, prefiks nazwy, wszystkie słowa, fragment nazwy, podobieństwo i opis. Trafienie wieloma drogami zachowuje najlepszą kategorię. Jeden lub dwa znaki dopuszczają tylko dopasowanie dokładne i prefiks. Wielowyrazowe zapytania uwzględniają typ, bazę i stronę opcji.
- PostgreSQL z pg_trgm i unaccent. B-tree dla kluczy, prefiksów i filtrów, GIN dla tablic, trójgramów i tsvector. Normalizacja przy budowie projekcji. Ograniczony czas zapytania i liczba kandydatów wyszukiwania przybliżonego. Dokładne trafienia nie mogą zginąć przez wcześniejszy limit.
- Zmiana aliasu, identyfikatora, nazwy, klasy lub statusu odświeża powiązane wyniki i wersję. Pełna odbudowa partiami do osobnej generacji z kontrolą zmian współbieżnych. Publikacja po porównaniu liczby i zbioru ID oraz wersji. Awaria zachowuje poprzednią generację. Wyniki nie mogą ujawniać sekretów.

## B05. Zlecenia synchronizacji

Serwer i CLI współdzielą walidację, rewizje i transakcje. Serwer umieszcza polecenie w system.sync_jobs. Sync pobiera wyłącznie zadania własnego feedu w ograniczonych partiach. Obowiązują limity równoległości, kolejki, prób, czasu i rozmiaru zlecenia. Przekroczenie limitu odrzuca zlecenie przed zapisem. Nie wolno przyjmować dowolnego URL ani SQL.

- Dozwolony przebieg to queued → running → succeeded lub failed. Anulowanie queued daje cancelled. Dla running zapisujemy cancel_requested i zatrzymujemy kolejne strony po rozliczeniu już wysłanej partii. Stan końcowy jest nieodwracalny.
- Przejęcie pod blokadą nadaje dzierżawę i zwiększa jej numer. Tylko aktualny właściciel z aktualnym numerem przedłuża dzierżawę, przesuwa kursor i kończy pracę. Po wygaśnięciu przejąć od ostatniej zweryfikowanej granicy. Ponownie dostarczone wykonania podlegają deduplikacji M10.
- Zadania okresowe i ręczne korzystają z jednej blokady dla danego listingu i zbioru. Przed każdą stroną sprawdzić politykę i anulowanie. Zmiana wyłączająca pobieranie zatrzymuje nowe żądania. Nie przyznawać complete bez dowodu. Awaria DB nie zezwala na dalsze niekontrolowane pobieranie.
- Utrzymywać historię wyników i licznik prób z ograniczoną diagnostyką. Nie logować treści stron ani sekretów. Widok polityki, metryki live i postęp historii opisują różne stany.
