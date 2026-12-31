# ADR 0020 — PostgreSQL jako rejestr instrumentów MDSE

**Zaakceptowano dla [M11](../milestones/m11.md).** Obowiązuje po przełączeniu magazynu. M10 nadal używa lokalnego metadata.toml.

## Kontekst

Dotychczas UUID, skale i konfiguracja świec są zapisane lokalnie, podczas gdy adaptery utrzymują własny opis produktu. Centralne zarządzanie wymaga jednoznacznego właściciela konfiguracji. Bez skal nie da się poprawnie zinterpretować kolumn stałoprzecinkowych.

## Decyzja

- [Katalog](0019-m11-instrument-catalog.md) opisuje źródło. Schemat engine w tej samej bazie metadata jest jedynym trwałym rejestrem UUID v7, niezmiennych skal MDSE, uprawnień odczytu i zapisu instrumentu, konfiguracji świec, rewizji i historii zmian. Rejestr może zawierać ręczny instrument bez listingu. Dla powiązanego źródła listing_id musi być równy instrument_id rejestru. UUID definicji ekonomicznej pozostaje odrębny.
- market-metadata skupia połączenia, migracje i repozytoria współdzielone przez market-data-server i oba procesy Kraken. Serwer zarządza rejestrem. Sync rejestruje przez REST, live czyta ograniczony widok. Żadna aplikacja nie omija właściciela silnika przy zmianie aktywnej konfiguracji. Biblioteka market-storage przyjmuje zweryfikowane dane domenowe bez zależności od SQL, HTTP, ZeroMQ ani adapterów.
- Konfiguracja uruchomieniowa pozostaje w TOML i środowisku. Na dysku pozostają identyfikator magazynu, layout.toml, coverage.toml, generacje, CURRENT, committed_rows, indeksy i kolumny. Szczegóły fizycznego pokrycia pozostają lokalne. Stan pobierania w PostgreSQL nie dowodzi kompletności danych.
- Jeden właściciel i jeden aktywny magazyn. Trwały identyfikator katalogu głównego musi zgadzać się z engine.storage_instances przed otwarciem danych. Po migracji nie odczytujemy ani nie aktualizujemy metadata.toml podczas pracy. Zasady importu i powrotu opisuje [procedura](../catalog-m11/migration.md).
- Rezerwujemy model polityki retencji. Uruchomienie kasowania według nowych reguł per instrument oraz operacje modyfikujące tę politykę wymagają oddzielnej decyzji o bezpieczeństwie usuwania. Dotychczasowa retencja i zabezpieczenia M9 pozostają w mocy.

## Zakres zastąpienia

Zastępuje dla M11 zapis rejestru w plikach z [ADR 0004](0004-instrument-identity-and-metadata.md), miejsce utrwalania ustawień z [ADR 0016](0016-m9-time-candles.md) oraz wyłączność adapterów na PostgreSQL i start serwera bez bazy z [ADR 0018](0018-m10-kraken.md). Nie zmienia UUID w ścieżkach, formatu segmentu, granic publikacji, trwałości ani zakazu WAL w MDSE.

## Alternatywy i skutki

Równoległe edytowalne rejestry TOML i SQL wymagałyby wyboru zwycięzcy po awarii. Przeniesienie stanu segmentów do SQL wymagałoby koordynacji niezależnych operacji trwałych. Zachowujemy granicę na poziomie konfiguracji. Kosztem jest obowiązkowa dostępność PostgreSQL przy starcie i wspólna procedura kopii oraz odtworzenia. [ADR 0021](0021-m11-registry-consistency.md) określa uzgodnienie.
