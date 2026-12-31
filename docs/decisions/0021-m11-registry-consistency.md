# ADR 0021 — Rejestr w pamięci, rewizje i utrata PostgreSQL

**Zaakceptowano dla [M11](../milestones/m11.md).** Uzupełnia [ADR 0020](0020-m11-postgres-registry.md).

## Kontekst i decyzja

Zapis transakcji, import direct i agregacja nie mogą oczekiwać na zapytanie do katalogu. Serwer przed gotowością ładuje z PostgreSQL spójny obraz zarejestrowanych instrumentów w granicach budżetu pamięci. Przekazuje bibliotece niemodyfikowalne wersje konfiguracji. Dane opisowe i wyszukiwarka pozostają poza tym obrazem. Operacja na instrumencie widzi jedną wersję od walidacji przez agregację do publikacji zdarzeń.

1. Nowy start bez zweryfikowanej bazy pozostaje żywy i niegotowy. Ograniczony czas pojedynczej próby i odstęp ponowień z górnym limitem. Nie otwieramy zapisu, nie zgadujemy skal i nie używamy starego TOML jako rezerwy.
2. Zmiany przechodzą przez właściciela instrumentu. Walidacja, rezerwacja zasobów, blokada nowych operacji na zmienianym UUID, rozliczenie poprzednich, kontrola rewizji, utrwalenie intencji i historii w SQL, uzgodnienie aktywacji lokalnej oraz publikacja w RAM poprzedzają potwierdzenie. Zakończenie odnotowujemy w SQL. Nie utrzymujemy transakcji SQL przez operacje dyskowe. Nie ma wspólnej transakcji plików i PostgreSQL.
3. Niepewny wynik zatwierdzenia lub niedokończona aktywacja blokuje dotknięty UUID do uzgodnienia. Powtórzenie nie tworzy drugiej rewizji. Konflikt parametrów lub tożsamości wymaga jawnego rozstrzygnięcia. Po restarcie odtwarzamy niezakończone zmiany przed gotowością.
4. Po udanym starcie utrata bazy oznacza degradację. Znane, uzgodnione UUID zachowują odczyt, zapis, agregację, flush i kompresję. Rejestracja, zmiana konfiguracji i operacje wymagające SQL są niedostępne. Po powrocie sprawdzamy tożsamość magazynu, rewizje i spójność przed odblokowaniem zmian. Rewizja cofnięta lub sprzeczne skale nie mogą zastąpić poprawnej wersji w pamięci.

## Alternatywy i skutki

Zapytanie SQL na transakcję wiązałoby czas zapisu z bazą. Trwała kopia rejestru w TOML tworzyłaby inne źródło odtworzenia. Kosztem wybranego modelu są pamięć, czas startu i okresowa niedostępność konkretnego UUID podczas uzgodnienia. Zmiana flag dostępu nie jest skuteczna do chwili zastosowania. Zachowujemy znaczenie buforowanego ACK M10. [Kontrakt operacyjny](../catalog-m11/engine.md) określa stany i diagnostykę.
