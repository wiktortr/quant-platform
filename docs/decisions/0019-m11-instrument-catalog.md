# ADR 0019 — Katalog instrumentów wielu dostawców

**Status propozycji** — do akceptacji przed implementacją [M11](../milestones/m11.md). Uzgodniono klasyfikację USDT jako `crypto / stablecoin`. Pozostałe decyzje opisują projekt. Nadal obowiązują [ADR 0004](0004-instrument-identity-and-metadata.md) i [ADR 0018](0018-m10-kraken.md).

## Kontekst

W M10 klucz produktu zawiera rynek, produkt i serię. Dostawca jest domyślny. Zapis braku produktu podczas odświeżenia obejmuje cały rynek. Dwa źródła mogłyby wzajemnie oznaczać swoje produkty jako brakujące. Obowiązkowe base i quote utrudniają opis indeksów i stóp. Płaska kategoria stablecoin gubi informację o przynależności do kryptowalut. Zapytanie rankingu M10 sprawdza wyłącznie kind = crypto, więc sama zmiana słownika włączyłaby stablecoiny do wyboru.

## Proponowane decyzje

1. Baza PostgreSQL `metadata` zawiera schematy `catalog`, `collection` i `system`. Korzystają z niej wyłącznie dotychczasowe adaptery oraz narzędzia administracyjne. MDSE uruchamia się bez PostgreSQL. W bazie pozostają definicje, warunki kontraktowe, konfiguracja i postęp. Wykluczamy przebiegi cen, stóp, wolumenów, ramki i sekrety.
2. Dostawca udostępnia strumień (feed). Giełda opisuje miejsce notowania i może być nieznana lub nie dotyczyć produktu. REST i WS tej samej serii mają aliasy jednego listingu. Niezależne źródła mają odrębne listingi, nawet dla tego samego papieru. Feed wyznacza granicę odświeżenia katalogu.
3. Instrument ekonomiczny ma UUID v7 katalogu. Listing oznacza pojedynczą serię danych i zachowuje UUID v7 używany w MDSE. Polityki, postęp, luki i wszystkie wywołania MDSE używają listing_id. Łączenie definicji wymaga potwierdzonej tożsamości. Symbol, nazwa, skale i podobieństwo wyników wyszukiwarki nie wystarczają. Niezależnych notowań nie sumujemy.
4. Klasa ekspozycji i konstrukcja instrumentu są niezależne. Aktywo ma nadrzędny kind i opcjonalny sub_kind z kontrolą pary w PostgreSQL. Rozszerzenia 1:1 zawierają typowane warunki produktu. Stopa referencyjna może występować w katalogu bez możliwości handlu lub zapisu w MDSE.
5. Utrzymujemy jedną odbudowywalną projekcję wyszukiwarki na listing, indeksy PostgreSQL i deterministyczne sortowanie. M11 dostarcza wewnętrzny kontrakt zapytania i narzędzie w sync. Publiczny endpoint i aplikacja UI wymagają kolejnego zakresu.
6. Zmiana bazy następuje w kontrolowanym oknie przez kopię do odrębnej bazy i przełączenie obu adapterów po weryfikacji. Oryginał pozostaje do odtworzenia. Nie zmieniamy formatu MDSE, autoryzacji, semantyki potwierdzeń, deduplikacji, blokady Spot ani transportów.

## Rozważone warianty i skutki

| Wariant | Ocena |
|---|---|
| Dopisanie exchange do istniejącego klucza | Nie rozróżnia dostawców tej samej giełdy ani kilku feedów jednego dostawcy. |
| Jeden UUID dla wszystkich notowań | Miesza niezależne identyfikatory transakcji, skale i wyniki agregacji. |
| Płaski ENUM lub dowolny JSON | Utrudnia walidację zależności rodzaju i podtypu oraz filtrowanie warunków kontraktu. |
| Wyszukiwanie po złączeniach przy każdym zapytaniu | Prostsze zapisy, większy koszt przeszukiwania wielu aliasów i serii opcji. |
| Osobny silnik wyszukiwania | Wprowadza kolejną usługę i mechanizm uzgadniania danych. Najpierw mierzymy PostgreSQL. |

Kosztem są dodatkowe relacje, utrzymanie projekcji, rozszerzenia PostgreSQL i przejściowo dwie kopie metadanych. Wymagamy testów izolacji źródeł, odwracalnego przełączenia i pomiarów do 5 mln listingów. [Specyfikacja](../catalog-m11/schema.md) i [reguły działania](../catalog-m11/behavior.md) precyzują decyzje.
