# MDSE v3 · Świece czasowe

Rozszerzenie ukończonego etapu v2 dla developera i agenta AI. Pakiet można rozpakować w katalogu repozytorium. Wszystkie materiały są w docs/candles-v3/. Nie zastępują bieżącej konfiguracji ani pliku AGENTS.md.

## Oczekiwany rezultat

Po zapisaniu transakcji aplikacja odczyta przez REST bieżące świece wszystkich interwałów instrumentu, zanim nastąpi flush. Ten sam endpoint zwróci świece zaimportowane dla instrumentu bez historii transakcji. Dla każdej świecy klient pozna źródło, stan, jakość i wersję.

| Dokument | Kiedy użyć |
|---|---|
| [Wymagania i plan](requirements.md) | Zakres, przykład migracji i kryteria odbioru |
| [Kontrakt agregacji](aggregation.md) | Czas, statystyki, korekty i wybór źródła |
| [REST i inspekcja](api.md) | Rejestracja, aktualizacja, import, odczyt i naprawa |
| [Przechowywanie](storage.md) | Zmiany w Rust, zgodność wsteczna i restart |
| [Kraken Derivatives](kraken.md) | Pola źródłowe, ograniczenia i odnośniki |
| [Testy i benchmarki](acceptance.md) | Scenariusze odbiorowe i obciążenie |
| [Metadane](examples/metadata.toml) · [Konfiguracja](examples/config-fragment.toml) | Przykłady do scalenia z projektem |
| [Transakcje](examples/trades.json) · [Oczekiwane wyniki](examples/expected.json) · [Import](examples/direct.json) | Wektory testowe w surowych jednostkach |

## Status decyzji

Wymagania użytkownika obejmują zapis gotowych świec bez trades, obliczanie w czasie rzeczywistym, listę interwałów per instrument oraz statystyki side i type. Poniższe reguły szczegółowe są proponowanym kontraktem wdrożeniowym. Ważniejsze założenia to trzy tryby źródeł, brak sztucznych świec, 5 s tolerancji, rewizje i jawne potwierdzenie kompletności przy przełączaniu źródła. Nie wymagamy nowego transportu ani napisania klienta giełdy.

Podstawą jest opis v2 z rozmowy. Przed zmianami porównaj faktyczne modele, formaty, kody odpowiedzi i nazwy modułów z opisem. W razie różnic zachowaj działające kontrakty v2 i opisz sposób integracji w PR. Wzory JSON są rozszerzeniami API. Przykładowe dane są syntetyczne.
