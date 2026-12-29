# Próba publiczna Kraken, 24 grudnia 2026 UTC

Próba używała wyłącznie publicznych danych, tymczasowego PostgreSQL 17 i odizolowanego katalogu MDSE. Źródła i ograniczenia udokumentowano w [S06](services.md). Odpytywanie giełdy nie jest częścią automatycznych testów.

- Katalog REST AssetPairs zwrócił 1441 par. Derivatives instruments zwrócił 213 produktów, z których 201 zakwalifikowano jako online, a 12 jako nieobsługiwane. Wartości są wynikiem pojedynczego odświeżenia.
- Unified v2 o 11:21 UTC odrzucił asset_class=spot z komunikatem `'params.asset_class' currently supports only 'derivatives'`. Stan giełdy online w statusie nie dowodzi dostępności subskrypcji. Zgodnie z decyzją użytkownika widok subscriptions wyklucza Spot. Wcześniejsza diagnostyka BTC/USD porównała 50 wspólnych ID starego Spot WS i REST. Dla 11 wykonań różnica wyniosła 1 µs. Ten wynik nie potwierdza zgodności Spot z Unified. Brak alternatywnego feedu w serwisie.
- Unified v2 potwierdził subskrypcję instrument dla derivatives i wskazał PF_XBTUSD, krok ceny 1 USD, krok ilości 0,0001 i precyzję ilości 4. REST wskazał tickSize=1, contractSize=1. Dla wykonania 11:23:06.195410911 UTC odczytano 48166, buy i 0,0050 w obu źródłach. WS trade_id 118916902 odpowiada REST sequence_id 118916902. Pole REST trade_id miało wartość 23. Obie ścieżki zapisują derivatives:118916902 w obrębie UUID. Typ bez potwierdzonego wspólnego znaczenia pozostaje unknown.
- Próba binariów release na PF_XBTUSD z limitem oczekiwania 25 s pokazała jedną żądaną i potwierdzoną subskrypcję trade, dwie transakcje odebrane przez live i dwie przyjęte przez MDSE przez ZeroMQ. Liczniki konfliktów, odrzuceń i ponowień wyniosły zero. Nie jest to dowód zgodności wszystkich typów kontraktów lub kompletności historii.

Diagnostyka kanału instrument jest dostępna przez `cargo run -p market-kraken --example probe`. Nie włączaj innych klas na podstawie samego braku błędów w próbce.
