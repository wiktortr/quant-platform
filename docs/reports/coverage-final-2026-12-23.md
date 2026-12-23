# Final M1–M8 coverage — 2026-12-23

Measured on Darwin arm64, Rust 1.99.1, cargo-llvm-cov 0.9.4 and llvm-tools-preview.
Snapshot: final verification working tree, baseline 91504a6 (Completed M8).
The [final verification report](final-verification-2026-12-23.md) records fixes,
acceptance evidence and additional Linux/Docker checks. Historical reports remain
snapshots of their milestone source, not overwritten with these new counters.

## Aggregate results

| Scope | Library units only | Complete suite |
| --- | --- | --- |
| workspace | 6784/7392 (91.77%) | 6953/7505 (92.64%) |
| market-storage | 4586/4917 (93.27%) | 4640/4917 (94.37%) |
| market-types | 78/78 (100.00%) | 78/78 (100.00%) |
| market-client | 342/382 (89.53%) | 364/382 (95.29%) |
| market-protocol | 86/89 (96.63%) | 86/89 (96.63%) |
| market-data-server | 1094/1309 (83.58%) | 1187/1369 (86.71%) |
| market-bench | 598/617 (96.92%) | 598/670 (89.25%) |

## Method and actual tests

```sh
python3 scripts/coverage.py --tool /private/tmp/mdse-m8-coverage-tools/bin/cargo-llvm-cov
```

The tool location is local; use the installed cargo-llvm-cov elsewhere. The script
explicitly cleans workspace LLVM profiles before each independent unit-only and
complete run, then executes --workspace --all-features with --lib for units only.
Both scopes passed, as did the separate normal suite: **195 tests, 0 failed,
0 ignored**. There are **143 library units**: 104 storage, nine benchmark, 16
server, seven client, four protocol and three market-types. Six property functions
retain 4 × 96, 32 and 16 configured cases.

Four additional inline functions remain in the changed source files:

- engine.rs: unknown-instrument seal returns UnknownInstrument without disabling
  registered writes/seal/shutdown; exact rows survive reopen. A genuine known-
  instrument sealing failure still latches failure and prevents later writes.
- client http.rs: wrong registration/fetched identities/scales, invalid listed
  metadata and oversized pages produce Protocol errors. Successful write acks
  with missing/excess accepted rows, rejected rows or incorrect durability are
  rejected, without retries. Ten malformed HTTP 200 cases use scripted local peers;
  existing units and real-client integration preserve successful interoperability.

The unknown-seal and two malformed-response functions failed against their prior
implementations before the fixes; the final normal and both coverage scopes pass.
The extra genuine-seal-failure test guards continued fail-closed storage behavior.
No format/public wire shape, scale, CURRENT, committed_rows or durability change.

LLVM LCOV DA counters are deduplicated by source line. Inline trailing unit modules,
test files and examples are excluded from production denominators while their tests
execute. CLI-only production lines appear only in the full denominator. No function,
region or branch coverage is claimed. Source denominators differ from M8 because
SDK response validation adds production lines. Line percentage is not a substitute
for the before/after regressions or the acceptance checks.

[JSON snapshot](coverage-final-2026-12-23.json) preserves exact counters. Generated
HTML is local at target/coverage/unit/html/index.html and
target/coverage/full/html/index.html; raw/filtered LCOV, source HTML and exact missed
lines remain under target/coverage/. OpenAPI/schema CLI, Docker/Compose, examples,
Linux-container checks and release benchmarks run separately; they do not inflate
these host LLVM counters. This is not a Linux coverage report or native dependency /
Python / Docker / filesystem / power-loss coverage measurement.

## Per-file production lines

| File | Library units only | Complete suite |
| --- | --- | --- |
| crates/market-client/src/http.rs | 329/369 (89.16%) | 351/369 (95.12%) |
| crates/market-client/src/lib.rs | 13/13 (100.00%) | 13/13 (100.00%) |
| crates/market-protocol/src/lib.rs | 12/12 (100.00%) | 12/12 (100.00%) |
| crates/market-protocol/src/wire.rs | 74/77 (96.10%) | 74/77 (96.10%) |
| crates/market-storage/src/active.rs | 218/227 (96.04%) | 218/227 (96.04%) |
| crates/market-storage/src/buffer.rs | 141/145 (97.24%) | 141/145 (97.24%) |
| crates/market-storage/src/catalog.rs | 217/220 (98.64%) | 217/220 (98.64%) |
| crates/market-storage/src/column/reader.rs | 151/159 (94.97%) | 157/159 (98.74%) |
| crates/market-storage/src/column/writer.rs | 18/18 (100.00%) | 18/18 (100.00%) |
| crates/market-storage/src/compression.rs | 475/504 (94.25%) | 475/504 (94.25%) |
| crates/market-storage/src/config.rs | 38/38 (100.00%) | 38/38 (100.00%) |
| crates/market-storage/src/engine.rs | 1140/1256 (90.76%) | 1160/1256 (92.36%) |
| crates/market-storage/src/filesystem.rs | 85/90 (94.44%) | 85/90 (94.44%) |
| crates/market-storage/src/index.rs | 97/98 (98.98%) | 97/98 (98.98%) |
| crates/market-storage/src/inspection.rs | 33/40 (82.50%) | 33/40 (82.50%) |
| crates/market-storage/src/maintenance.rs | 149/159 (93.71%) | 149/159 (93.71%) |
| crates/market-storage/src/mapped.rs | 29/30 (96.67%) | 29/30 (96.67%) |
| crates/market-storage/src/memory.rs | 68/68 (100.00%) | 68/68 (100.00%) |
| crates/market-storage/src/metadata/registry.rs | 137/144 (95.14%) | 140/144 (97.22%) |
| crates/market-storage/src/partition.rs | 55/55 (100.00%) | 55/55 (100.00%) |
| crates/market-storage/src/query.rs | 572/624 (91.67%) | 590/624 (94.55%) |
| crates/market-storage/src/recovery.rs | 330/380 (86.84%) | 337/380 (88.68%) |
| crates/market-storage/src/resources.rs | 123/126 (97.62%) | 123/126 (97.62%) |
| crates/market-storage/src/retention.rs | 53/57 (92.98%) | 53/57 (92.98%) |
| crates/market-storage/src/sealing.rs | 280/292 (95.89%) | 280/292 (95.89%) |
| crates/market-storage/src/segment.rs | 177/187 (94.65%) | 177/187 (94.65%) |
| crates/market-types/src/lib.rs | 78/78 (100.00%) | 78/78 (100.00%) |
| services/market-data-server/src/http.rs | 776/913 (84.99%) | 795/913 (87.08%) |
| services/market-data-server/src/inspect.rs | 116/119 (97.48%) | 116/119 (97.48%) |
| services/market-data-server/src/lib.rs | 169/221 (76.47%) | 218/221 (98.64%) |
| services/market-data-server/src/main.rs | not in scope | 25/60 (41.67%) |
| services/market-data-server/src/runtime.rs | 33/56 (58.93%) | 33/56 (58.93%) |
| tools/market-bench/src/generator.rs | 57/58 (98.28%) | 57/58 (98.28%) |
| tools/market-bench/src/latency.rs | 34/34 (100.00%) | 34/34 (100.00%) |
| tools/market-bench/src/lib.rs | 67/67 (100.00%) | 67/67 (100.00%) |
| tools/market-bench/src/main.rs | not in scope | 0/53 (0.00%) |
| tools/market-bench/src/workload.rs | 440/458 (96.07%) | 440/458 (96.07%) |

Two additional Python unit functions are colocated in scripts/m8_smoke.py and
pass independently, covering report publication only after cleanup and propagated
verification/cleanup failures. Actual before/after Compose fault runs additionally
verify the saved status. CI includes those units. They are not Rust source-line
coverage, so the unchanged Rust counters above do not claim Python coverage.

## Remaining gaps

Rare allocation/OS/channel errors, alternate platform/signal paths, CLI errors and
historical recovery/maintenance fault branches remain. Line execution does not
establish exhaustive correctness, RSS bounds, physical power-loss safety, real
cold-device throughput or performance guarantees. Existing snapshot/cursor and
selected-column integrity behavior is unchanged. Generated missing-line reports
identify exact gaps. Hosted GitHub execution remains separate from local gates.
