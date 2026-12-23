# Mapowanie Kraken Derivatives

Weryfikacja dokumentacji 23.12.2026. Poniższe kontrakty dotyczą publicznych danych instrumentów pochodnych. Przekształcenia wykonuje klient wprowadzający dane. Sam silnik zachowuje neutralny model.

## Historia REST

[Get trade history](https://docs.kraken.com/api-reference/market-data/get-trade-history) — GET /derivatives/api/v3/history, wymagany symbol, opcjonalne lastTime oraz includeMTFData. Do 100 najnowszych wpisów przed znacznikiem czasu, malejąco. Zasięg ogranicza 7 dni albo ostatni restart silnika giełdy, zależnie od tego, co skraca historię. Ten endpoint nie gwarantuje odtworzenia miesiąca trades. Przy stronach z tym samym czasem kontroluj identyfikatory i postęp, sygnalizuj nierozstrzygnięte luki.

| Pole | Obsługa |
|---|---|
| symbol z żądania | mapowanie do UUID instrumentu po stronie klienta |
| time | czas wykonania UTC na exchange_ts w ns, zachować precyzję |
| price, size | liczby dziesiętne na surowe i64 wg skal, bez pośredniego f64 i cichego zaokrąglania |
| side | buy/sell po stronie takera, brak daje unknown |
| type | klasyfikacja wykonania, szczegóły poniżej |
| uid | preferowany wspólny identyfikator po potwierdzeniu zgodności źródeł |
| trade_id | indeks wykonania kontraktu, awaryjny klucz z przestrzenią nazw rynku i serii |
| sequence_id | tekst liczbowy, sekwencja per rynek, sortowanie numeryczne i wykrywanie potencjalnych luk |
| result, serverTime | kontrola odpowiedzi, nigdy czas wykonania ani lokalny receive_ts |

Rozwinięty schemat history[].type podaje fill, liquidation (w tym covered), partial liquidation (mapuj na partial_liquidation), assignment, unwind oraz rfq. termination i block pozostają w kontrakcie dla zgodności. REST opisuje wykonania po zakończeniu konta jako unwind. Nie łącz samodzielnie partial_liquidation z liquidation. Nie interpretuj typu jako market/limit.

Pozostałe pola MTF widoczne w przykładzie odpowiedzi: instrument_identification_type, isin, execution_venue, price_notation, price_currency, notional_amount, notional_currency, publication_time, publication_venue, transaction_identification_code i to_be_cleared. Nie są wymagane w świecy. Nie dodawaj kwot w różnych walutach ani nie utożsamiaj size z wartością nominalną. Rekordy obliczeń indeksu bez size nie są transakcjami.

## Strumień i świece

[Trade — Derivatives WebSocket](https://docs.kraken.com/exchange/api-reference/futures-websocket/trade) opisuje snapshot oraz aktualizacje. product_id identyfikuje produkt, time jest w ms, qty to ilość. uid, side, type i price mapuj zgodnie z kontraktem adaptera. seq to numer wiadomości subskrypcji. Nie podstawiaj go automatycznie za REST sequence_id. Snapshot i delty mogą powtarzać wykonania. Przed łączeniem źródeł potwierdź zgodność identyfikatorów i normalizacji. Jeśli nie da się ustalić tożsamości, nie sumuj nakładających się strumieni. Zachowaj pokrycie unverified. [Kraken zaleca Unified WebSocket dla nowej integracji](https://docs.kraken.com/exchange/api-reference/futures-websocket). Kontrakt starego feedu nie jest gwarancją pól nowego.

[Market Candles](https://docs.kraken.com/api-reference/candles/market-candles) — GET /api/charts/v1/{tick_type}/{symbol}/{resolution}. Korzystaj z trade. Parametry from/to są w sekundach, przykład time w odpowiedzi jest w ms. Kontroluj jednostkę oraz początek okna testem kontraktowym. Obsłuż count i more_candles. Sprawdź dostępność rozdzielczości dla rynku. Dane direct pochodzą z time, open, high, low, close, volume. Potwierdź jednostkę wolumenu i granice tygodnia przed łączeniem z derived. Samo OHLCV nie dostarcza liczby wykonań, podziału wg agresora, typów ani pewności zamknięcia ostatniego okna. Ostatnie otwarte okno importuj jako open i odświeżaj. Nie zgaduj rozkładu na podstawie koloru świecy.
