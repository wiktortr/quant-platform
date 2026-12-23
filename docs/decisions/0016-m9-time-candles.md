# ADR 0016 — Time candles within the storage engine

**Proposed for M9.** The [v3 package](../candles-v3/README.md) distinguishes
required behavior from proposed implementation details. Existing v2 decisions
remain in force for published data and clients.

## Context and proposal

Direct OHLCV may be the only history. Derived candles can change after closure
and must survive raw retention. Keep two independently revisioned series in
one candle dataset. Resolve effective at read time. Combining snapshots would
double-count executions and could attach a breakdown to unrelated prices.

Keep the registry in its existing location even for direct-only instruments.
Extend ADR 0007 with start-based candle partitions and end-based expiry.
Use the existing storage owner for coordinated visibility and bounded repair
workers for replay. Preserve ADRs 0003 and 0006. A common in-memory snapshot
does not make two filesystem publications crash-atomic. Persist input provenance
and reconcile on restart. Retention can stall and require admission throttling.

## Decisions pending before affected implementation

- **Instrument responses.** In v2, market-client decodes registration, detail
  and list items as RegisterInstrument, which rejects unknown fields in
  market-protocol/src/lib.rs. Unconditionally adding candles/revision to GET
  detail breaks that client even with revision zero. Agree on a compatible
  representation, for example explicit opt-in for enriched metadata, before
  changing responses. Test an unchanged v2 client and the enriched v3 flow.
- **Operator access.** M6 has a shared optional bearer credential. Specify how
  trusted coverage and rebuild callers are distinguished from ordinary clients
  and how access fails closed when credentials are absent. T09 requires 401/403.
- **Disk contract.** Approve the [schema extension](../storage-format.md),
  exact column and bitmap encodings, provenance and index versions before
  writing new bytes. The sample global settings disable candle retention and
  omit its duration. Define the cutoff configuration before enabling expiry.
- **Disable and resume.** The [interval removal rule](../candles-v3/requirements.md)
  freezes open windows, while [direct revisions](../candles-v3/api.md) belong
  to the supplier and prohibit reopening. Specify how interrupted direct
  windows and subsequent supplier updates are represented without inventing
  supplier revisions. Keep timer-based closure exclusive to derived windows.
