# M11 — Model i słownik metadanych

Wymagania [M11](../milestones/m11.md). Nazwy w sekcjach odnoszą się do schematów PostgreSQL. Każdy wiersz opisuje jedną relację. Znak ? dopuszcza NULL. Identyfikatory słowników to smallint, źródeł integer, encji biznesowych UUID v7, numerów technicznych i rewizji bigint. FK dziedziczy typ celu. Stosujemy tekst dla kodów i etykiet, boolean dla flag, numeric dla dokładnych parametrów, date dla dat, timestamptz w UTC dla zdarzeń administracyjnych i bigint dla czasu Unix w ns. Przedziały są lewostronnie domknięte. Daty końcowe muszą następować po początkowych. Zakaz kaskadowego usuwania historii i polityk.

Schematy catalog, collection i system uzupełnia [schemat engine](engine.md). Pola revision edytowalnych zasobów katalogu służą kontroli współbieżności REST. Zmiana skali u dostawcy nie modyfikuje zapisanych kolumn ani skali rejestru.

## catalog — słowniki i źródła

Słowniki mają PK id, unikalny stabilny code, nazwę name i opcjonalny opis description. W sub_kinds kod jest unikalny w obrębie rodzaju. sort_order oznacza kolejność w filtrach. created_at i updated_at oznaczają utworzenie i ostatnią zmianę.

| Tabela | Dodatkowe kolumny i znaczenie |
|---|---|
| providers | provider_type określa exchange, broker, data_vendor, central_bank, economic_data lub internal. website? to strona informacyjna, enabled zezwala na użycie integracji. created_at, updated_at. |
| exchanges | mic? to kod MIC, country_code? to dwuliterowy kraj, timezone? to nazwa IANA, website? to strona, active oznacza aktywność miejsca notowania. |
| feeds | provider_id wskazuje dostawcę. code jest unikalny w parze z provider_id. supports_live i supports_history określają możliwości integracji, delay_seconds? deklarowane nieujemne opóźnienie, enabled dostępność. |
| asset_classes | sort_order. Klasy CRYPTO, EQUITY, FIXED_INCOME, FOREX, COMMODITY, REAL_ESTATE, INTEREST_RATE, MACROECONOMIC, VOLATILITY, MULTI_ASSET i OTHER. |
| instrument_types | sort_order, is_derivative opisuje konstrukcję, default_tradable podpowiada wartość przy tworzeniu definicji. |
| asset_kinds | Główna kategoria aktywa. Kody crypto, fiat, commodity, unknown. |
| asset_sub_kinds | kind_id wskazuje rodzica. Unikalne pary (kind_id, code) i (kind_id, id). |

Minimalne podtypy crypto to native, token, governance, stablecoin, wrapped, leveraged, liquid_staking. Dla fiat przewidujemy sovereign i supranational, dla commodity precious_metal i energy. Podtyp opisuje jedną główną cechę klasyfikacyjną. Nie wnioskujemy go z symbolu. Brak danych oznacza NULL. Nowe pozycje słownika wymagają kontrolowanego dodania oraz testu reguł wyboru.

## catalog — encje

| Tabela | Kolumny i znaczenie |
|---|---|
| assets | id PK, code symbol aktywa, name pełna nazwa, description? opis, asset_class_id klasa, kind_id obowiązkowy rodzaj, sub_kind_id? podtyp, iso_code? kod ISO 4217, ranking_id? unikalny klucz dotychczasowego rankingu, active dostępność, created_at, updated_at. |
| issuers | id PK, name nazwa prawna, short_name? skrót, description? działalność, issuer_type rodzaj emitenta, country_code? kraj, lei? unikalny LEI, sector? sektor, industry? branża, website? strona. |
| instruments | id PK definicji ekonomicznej, symbol preferowany ticker, name pełna nazwa, short_name? skrót, description? krótki opis, asset_class_id ekspozycja, instrument_type_id konstrukcja, issuer_id? emitent, base_asset_id? i quote_asset_id? strony pary, currency_id? aktywo denominacji, country_code? kraj, is_tradable zbywalność, value_unit jednostka, inception_date? początek, termination_date? koniec, status cykl życia, created_at, updated_at. |
| instrument_overrides | instrument_id PK/FK, name?, short_name?, description? ręczne wartości nadrzędne, updated_at czas edycji. NULL przywraca pole źródłowe. |
| instrument_identifiers | id PK techniczny, instrument_id FK, scheme standard, value identyfikator, valid_from? i valid_to? daty ważności. Obsługa ISIN, FIGI, CUSIP, SEDOL, WKN i klasyfikacji CFI. CFI nie jest unikalnym kluczem instrumentu. |

Obowiązkowy FK assets.kind_id do asset_kinds oraz złożony FK (kind_id, sub_kind_id) do asset_sub_kinds(kind_id, id) dopuszczają brak podtypu i odrzucają niezgodną parę. Dla unknown podtyp musi być pusty. USDT i USDC mają klasę CRYPTO, kind crypto i sub_kind stablecoin. BTC ma crypto/native, USD fiat/sovereign, XAU commodity/precious_metal. Sam code aktywa ani symbol instrumentu nie musi być globalnie unikalny.

Typy obejmują SPOT, STOCK, PREFERRED_STOCK, ETF, ETN, MUTUAL_FUND, BOND, TREASURY_BILL, FUTURE, PERPETUAL, OPTION, SWAP, CFD, WARRANT, INDEX, INTEREST_RATE, YIELD, ECONOMIC_INDICATOR, REFERENCE_RATE i SYNTHETIC. Dla par Spot wymagane są dwie różne strony. Indeks i stopa nie wymagają pary. Jednostki value_unit obejmują price, percent, basis_points, index_points, currency, ratio i count. Zbywalność nie nadaje uprawnień do źródła.

## catalog.instrument_listings — jedna seria jednego feedu

| Kolumny | Znaczenie |
|---|---|
| id PK, instrument_id FK | UUID MDSE oraz osobny UUID definicji ekonomicznej. |
| feed_id, exchange_id? | Źródło i opcjonalna giełda. Dostawca wynika z feedu. |
| provider_product_id, provider_series_id | Trwały klucz produktu oraz serii. Dla produktu bez serii zachowujemy pusty ciąg. Unikalna trójka z feed_id. Jeśli identyfikator jest lokalny dla giełdy, adapter uwzględnia ją w kluczu produktu. |
| symbol, provider_name? | Symbol i oryginalna nazwa u dostawcy. |
| settlement_asset_id?, quantity_unit?, contract_multiplier? | Aktywo rozliczenia, jednostka ilości i mnożnik stosowany przez adapter. |
| provider_price_scale?, provider_quantity_scale? | Liczba miejsc dziesiętnych 0–18. Obie wymagane dla rejestracji trades. Opisują źródło. Skale zapisu są niezmienne w engine.instrument_registry. |
| tick_size?, quantity_step?, minimum_quantity? | Krok ceny, krok ilości i minimum. Znane kroki i mnożnik muszą być dodatnie, minimum nieujemne. |
| exchange_status, registration_status | Stan produktu u dostawcy oraz niezależnie pending, ready, conflict, unsupported albo error. |
| supports_live, supports_history, unsupported_reason? | Dostępność kanałów i przyczyna ograniczenia. |
| catalog_generation | Identyfikator ostatniej potwierdzonej wersji katalogu feedu. |
| first_seen_at, last_seen_at | Pierwsza i ostatnia obserwacja w kompletnym katalogu. |

**instrument_aliases** zawiera techniczny id PK, listing_id i feed_id ze wspólnym FK do listingu, alias_type (rest, ws, display, search, historical), symbol oraz valid_from i valid_to?. Dla rest i ws wykluczamy nachodzące okresy tego samego symbolu w obrębie feedu i protokołu oraz dwóch symboli jednego listingu w danym protokole. Aliasy tekstowe mogą być wieloznaczne.

## catalog — warunki kontraktowe

Każda tabela ma instrument_id jako PK/FK do instruments. option_details wskazuje przez ten sam klucz derivative_details. Wymagamy zgodności rodzaju i rozszerzenia przy zatwierdzeniu transakcji. Niepełna definicja pozostaje widoczna ze statusem incomplete i blokadą rejestracji. Nie tworzymy fikcyjnych parametrów.

| Tabela | Kolumny i reguły |
|---|---|
| derivative_details | underlying_instrument_id? lub underlying_asset_id? wskazuje jeden instrument albo aktywo bazowe prostego kontraktu. expiration_at? wygaśnięcie, last_trading_at? koniec obrotu, settlement_date? dzień rozliczenia, settlement_type? cash/physical/other, contract_size i contract_unit rozmiar i jednostka kontraktu, is_inverse? konstrukcja odwrotna, funding_interval_seconds? dodatni okres finansowania. PERPETUAL bez wygaśnięcia, FUTURE i OPTION z wygaśnięciem. |
| option_details | option_type call/put, strike_price cena wykonania, strike_currency_id waluta, exercise_style american/european/bermudan, exercise_start_date? początek wykonania, expiration_type? cykl serii. Odrębne serie dla różnych strike, terminów i stron. |
| bond_details | bond_type rodzaj długu, issue_date emisja, maturity_date? wykup po emisji lub NULL dla bezterminowych, face_value dodatni nominał, currency_id waluta, coupon_type rodzaj kuponu, coupon_rate? stały kupon w procentach, coupon_frequency? płatności rocznie, reference_rate_id? instrument referencyjny, spread_bps? marża, day_count_convention? konwencja odsetek, is_callable, is_puttable, is_convertible prawa wykupu i konwersji. Kupon zmienny wymaga referencji, zerowy nie wymaga płatności. |
| fund_details | benchmark_instrument_id? wzorzec, fund_manager? zarządzający, domicile? kraj, replication_method? sposób replikacji, distribution_policy? wypłata lub akumulacja, expense_ratio? roczny koszt w procentach, leverage_factor? krotność ekspozycji ze znakiem, is_currency_hedged? zabezpieczenie, is_ucits? klasyfikacja. |
| index_details | administrator podmiot zarządzający, index_type rodzaj indeksu, weighting_method? zasada ważenia, base_date? i base_value? definicja podstawy, rebalance_frequency? częstość zmian, methodology_url? dokumentacja. |
| economic_details | category kategoria, publisher wydawca, country_code? kraj, region_code? region, frequency częstość obserwacji, release_frequency? częstość publikacji, seasonal_adjustment? korekta sezonowa, tenor? termin, rate_basis? konwencja, is_revisable możliwość rewizji, methodology_url? dokumentacja. |

## collection i system

| Relacja | Kolumny i znaczenie |
|---|---|
| collection.instrument_policy | listing_id PK/FK, live_enabled i sync_enabled niezależne intencje domyślnie false, history_from_ns? i history_until_ns? granice historii, sync_interval_seconds? dodatni okres, priority priorytet, source pochodzenie, manual_override ochrona, revision wersja, updated_at czas zmiany. |
| collection.selection_versions | id UUID PK, name nazwa profilu, feed_id zakres, revision rewizja, source pochodzenie, method metoda, excluded_sub_kinds lista wykluczeń, as_of czas zestawienia, applied_at czas zatwierdzenia. |
| collection.selection_items | selection_id FK i ordinal kolejność wejścia tworzą PK. position miejsce z możliwym remisem, external_asset_id identyfikator wejścia, asset_id? i listing_id? rozpoznane cele, selected? wynik, reason? powód. NULL wyniku tylko dla nieodtwarzalnych decyzji historycznych. |
| system.schema_versions | version PK numer migracji, applied_at data, checksum suma kontrolna treści. |
| system.control | singleton PK jeden rekord, revision globalna wersja polityki, search_revision wersja publikacji wyszukiwarki. |
| system.catalog_runs | id numer próby, feed_id źródło, started_at i finished_at? czas, status wynik, instruments_received, instruments_created, instruments_updated i instruments_missing liczniki, error_code? i error_message? ograniczona diagnostyka bez sekretów. |
| system.sync_progress | PK (listing_id, dataset, interval_code). Pusty interwał dla trades. cursor? pozycja, verified_to_ns? granica, window_start_ns? i window_end_ns? zakres, input_revision? rewizja danych, state stan, lease_until? dzierżawa, last_attempt_at? próba, last_success_at? sukces, error_code? błąd, retry_count liczba ponowień. |
| system.sync_gaps | id UUID PK, listing_id, dataset i interval_code zakres logiczny, from_ns i to_ns granice, reason przyczyna, status stan, detected_at? wykrycie, resolved_at? naprawa, retry_count liczba prób, evidence? odniesienie do dowodu. |

**system.sync_jobs** zawiera id UUID v7 PK, idempotency_key unikalny klucz ponowienia, request_hash odcisk znormalizowanej treści, job_type (catalog lub history), feed_id źródło, listing_id? cel historii, dataset? zbiór, from_ns? i to_ns? granice historii, policy_revision oczekiwana wersja, state stan, attempts liczba prób, lease_owner? wykonawca, lease_until? ważność dzierżawy, lease_generation numer przejęcia, created_at, started_at?, finished_at?, cancel_requested_at? oraz error_code?. Historia wymaga zgodnego feedu i listingu oraz niepustego zakresu. Indeksuj oczekujące zadania według feedu i czasu. Postęp jest w sync_progress, rynek w MDSE.

Polityka pobierania nie powiela konfiguracji świec. Dla niezarejestrowanych listingów initial_candle_mode? i initial_candle_intervals? w collection.instrument_policy zachowują intencję pierwszej rejestracji. Nie sterują aktywnym silnikiem. Po rejestracji widok pobiera obowiązujące interwały, tryb i rewizję ze schematu engine. Znaczenie widoku collection.subscriptions i pól catalog.instrument_search definiuje [kontrakt działania](behavior.md). Wszystkie FK wymagają indeksów na ścieżkach złączeń. Zachować częściowe indeksy aktywnych polityk i luk oczekujących.
