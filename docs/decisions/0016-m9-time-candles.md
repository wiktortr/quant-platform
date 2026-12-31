# ADR 0016 — Time candles within the storage engine

> M11 changes persistence of candle settings under [ADR 0020](0020-m11-postgres-registry.md). Earlier releases retain this decision. See also [ADR 0022](0022-m11-rest-access.md) for HTTP authentication.

**Accepted scope for M9.** MDSE has no production
data to migrate. M1–M8 describe the previous implementation.

## Decisions

1. **Instrument metadata.** GET /api/v1/instruments/{uuid} returns candle
   settings and their revision by default, including off, empty intervals
   and revision zero when unconfigured. Update the Rust client and OpenAPI
   together. Old strict metadata clients may reject the enriched response.
   No opt-in query or parallel metadata representation is required.
2. **Access.** Defer new authorization work. Keep the existing server policy
   and regression tests. M9 adds no operator role, separate credential or
   role-specific 401/403 gate. Any caller admitted by that policy can submit
   coverage and rebuild requests. Restrict deployment to trusted callers.
   Keep evidence, input revision checks and bounded admission.
3. **Storage.** Initialize an empty data root on first deployment and support
   reopening the current format. Reject unsupported formats explicitly without
   rewriting or deleting data. A future standalone upgrade tool will handle
   migration. M9 requires neither historical readers nor mixed-schema operation.
   Version the new files and document exact encodings before implementation.
4. **Provider reconciliation.** A separate periodic client will fetch missing
   or corrected data and submit it through REST. M9 provides inspection,
   validation, revisioned imports, coverage and bounded derived rebuilds.
   The provider client and its schedule are outside M9.

## Consequences for repairs

Keep independent direct and derived series. Effective selects one whole
revision. Disabling an interval stops imports and preserves the last direct
snapshot. The local implementation marks interrupted open direct data
stale until refreshed, preserving the supplier state and revision. Resume
imports after re-enabling the interval. An external client can insert missing
snapshots or correct closed values with a higher revision and correction_reason.

Freeze interrupted derived windows as closed/partial with reason=disabled.
Recompute the current window on reactivation. For historical gaps the client
can supply missing trades within retention, verify coverage against the current
input revision and request replay. OHLCV alone cannot prove trade coverage.
Conflicting trades under an existing ID still fail. If safe replay is impossible,
preserve the earlier result and expose needs_backfill or a gap.

Keep the storage owner responsible for atomic in-memory visibility, timed
closure, late trades and crash reconciliation. Persist input provenance
before publication and guard dependent trade retention. Buffered writes
retain the loss model of ADR 0003. CURRENT and reader pins follow ADR 0006.
