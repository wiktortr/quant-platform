# ADR 0019 — Katalog instrumentów wielu dostawców

**Zaakceptowano dla [M11](../milestones/m11.md).** Stan lokalny opisuje [instrukcja](../catalog-m11/runbook.md). [ADR 0020](0020-m11-postgres-registry.md) zmienia lokalizację rejestru z ADR 0004 i zakres dostępu z ADR 0018. [ADR 0021](0021-m11-registry-consistency.md) określa zachowanie serwera, a [ADR 0022](0022-m11-rest-access.md) kontrakt HTTP.

## Kontekst

W M10 klucz produktu zawiera rynek, produkt i serię. Dostawca jest domyślny. Zapis braku produktu podczas odświeżenia obejmuje cały rynek. Dwa źródła mogłyby wzajemnie oznaczać swoje produkty jako brakujące. Obowiązkowe base i quote utrudniają opis indeksów i stóp. Płaska kategoria stablecoin gubi informację o przynależności do kryptowalut. Zapytanie rankingu M10 sprawdza wyłącznie kind = crypto, więc sama zmiana słownika włączyłaby stablecoiny do wyboru.

## Decyzje

1. Baza PostgreSQL `metadata` zawiera schematy `catalog`, `collection`, `engine` i `system`. Dostęp przez market-metadata mają serwer i adaptery Kraken w zakresie swoich ról. Sam market-storage nie korzysta z bazy. W bazie pozostają definicje, warunki kontraktowe, konfiguracja i postęp. Wykluczamy przebiegi cen, stóp, wolumenów, ramki i sekrety.
2. Dostawca udostępnia strumień (feed). Giełda opisuje miejsce notowania i może być nieznana lub nie dotyczyć produktu. REST i WS tej samej serii mają aliasy jednego listingu. Niezależne źródła mają odrębne listingi, nawet dla tego samego papieru. Feed wyznacza granicę odświeżenia katalogu.
3. Instrument ekonomiczny ma UUID v7 katalogu. Listing oznacza pojedynczą serię danych i zachowuje UUID v7 używany w MDSE. Polityki, postęp i luki używają listing_id. Dla źródła zewnętrznego listing_id jest równy UUID rejestru MDSE. Ręczna rejestracja bez listingu pozostaje możliwa. Łączenie definicji wymaga potwierdzonej tożsamości. Symbol, nazwa, skale i podobieństwo wyników wyszukiwarki nie wystarczają. Niezależnych notowań nie sumujemy.
4. Klasa ekspozycji i konstrukcja instrumentu są niezależne. Aktywo ma nadrzędny kind i opcjonalny sub_kind z kontrolą pary w PostgreSQL. Rozszerzenia 1:1 zawierają typowane warunki produktu. Stopa referencyjna może występować w katalogu bez możliwości handlu lub zapisu w MDSE.
5. Utrzymujemy jedną odbudowywalną projekcję wyszukiwarki na listing, indeksy PostgreSQL i deterministyczne sortowanie. REST serwera i CLI sync współdzielą kontrakt wyszukiwania. Aplikacja UI pozostaje poza M11.
6. Zmiana bazy następuje w kontrolowanym oknie przez kopię do odrębnej bazy i przełączenie serwera oraz obu adapterów po weryfikacji. Oryginał pozostaje do odtworzenia. Nie zmieniamy binarnych segmentów MDSE, semantyki potwierdzeń danych, deduplikacji, blokady Spot ani transportów.
7. Dla USDT i USDC obowiązuje crypto/stablecoin. Złożony FK wymusza zgodność kind i sub_kind. Profil TOP 10 w M11 wyklucza stablecoin, wrapped i leveraged, dopuszcza dodatkowe wykluczenia oraz rozróżnia zatwierdzone crypto bez podtypu od unknown. Pochodne wymagają jawnego wskazania serii.

## Rozważone warianty i skutki

| Wariant | Ocena |
|---|---|
| Dopisanie exchange do istniejącego klucza | Nie rozróżnia dostawców tej samej giełdy ani kilku feedów jednego dostawcy. |
| Jeden UUID dla wszystkich notowań | Miesza niezależne identyfikatory transakcji, skale i wyniki agregacji. |
| Płaski ENUM lub dowolny JSON | Utrudnia walidację zależności rodzaju i podtypu oraz filtrowanie warunków kontraktu. |
| Wyszukiwanie po złączeniach przy każdym zapytaniu | Prostsze zapisy, większy koszt przeszukiwania wielu aliasów i serii opcji. |
| Osobny silnik wyszukiwania | Wprowadza kolejną usługę i mechanizm uzgadniania danych. Najpierw mierzymy PostgreSQL. |

Kosztem są dodatkowe relacje, utrzymanie projekcji, rozszerzenia PostgreSQL i przejściowo dwie kopie metadanych. Wymagamy testów izolacji źródeł, odwracalnego przełączenia i pomiarów do 5 mln listingów. [Specyfikacja](../catalog-m11/schema.md) i [reguły działania](../catalog-m11/behavior.md) precyzują decyzje.
