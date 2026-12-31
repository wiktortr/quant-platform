# ADR 0022 — Jednolite REST API i tymczasowy brak uwierzytelniania HTTP

**Zaakceptowano dla [M11](../milestones/m11.md).** M10 obsługiwało Bearer. W M11 HTTP wymaga izolacji sieciowej.

## Decyzja i uzasadnienie

market-data-server udostępni katalog, wyszukiwanie, rejestr, konfigurację pobierania, diagnostykę i zlecenia synchronizacji. Przyszłe UI używa HTTP. Serwer nie łączy się z giełdą. Sync wykonuje zadania, live utrzymuje subskrypcje. Wspólne repozytoria gwarantują takie same reguły CLI i HTTP. [Kontrakt](../catalog-m11/api.md) zachowuje dotychczasowe reprezentacje bez opt-in oraz rozdziela UUID katalogu i MDSE.

Na czas pracy lokalnej usuwamy middleware Bearer i MARKET_API_TOKEN z serwera, klienta, adapterów, OpenAPI, testów, przykładów i uruchomień M11. Zastępuje to wymagania Bearer wcześniejszych wersji, w tym [wdrożenia M8](0015-m8-single-owner-container.md). Stary token nie daje żadnej ochrony. Przy wykryciu starej konfiguracji zabezpieczeń start ma zwrócić czytelny błąd migracji bez ujawniania wartości. Nie ma automatycznego przełączenia publicznego wdrożenia na tryb anonimowy.

## Granice i konsekwencje

Każdy proces z dostępem do HTTP może wykonywać również operacje administracyjne. Brak identyfikacji użytkownika uniemożliwia przypisanie zmiany konkretnej osobie. Dopuszczamy wyłącznie loopback i jawnie izolowaną sieć kontenerów. Host publikuje REST tylko na 127.0.0.1. Zachowujemy prywatność transportów, role i hasła PostgreSQL, walidację, limity, kontrolę rewizji oraz ochronę danych. Nie dopuszczamy ogólnego CORS ani dostępu z niezaufanych stron. Wystawienie poza zaufane środowisko wymaga wcześniejszego wdrożenia nowego zabezpieczenia i osobnej decyzji.

Zachowanie dotychczasowego wspólnego tokenu utrzymywałoby tymczasowy kontrakt klientów. Nowy system tokenów, role użytkowników, OIDC i publiczne wdrożenie odkładamy. Brak Bearer jest świadomą zmianą kompatybilności bezpieczeństwa, którą trzeba osobno opisać w wydaniu i przetestować także przy powrocie do M10.
