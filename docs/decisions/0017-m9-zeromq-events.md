# ADR 0017 — M9 ZeroMQ event delivery

**Required scope.** Publish received trades, imported candles and derived
updates in both open and closed states to a separate console service.
REST remains the command and query interface. ADR 0009 still applies.

**Implemented design.** Use PUSH/PULL for the single consumer. Keep change
capture at the storage owner so timer closures and background corrections
follow the same path as REST writes. The server owns the socket and maps
domain events to [versioned messages](../candles-v3/events.md). The console
prints each message and has no access to the data root.

**Consequences.** A bounded queue and admission control preserve pending
work under temporary pressure. A stalled console can eventually throttle
ingestion. Sending without receiver acknowledgments cannot guarantee delivery
after a failure. Durable delivery and multiple independent subscribers would
require separate decisions.
