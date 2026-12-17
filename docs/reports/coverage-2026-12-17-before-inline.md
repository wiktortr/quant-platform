> Historical measurement with unit tests in separate files. See [current inline report](coverage-2026-12-17.md).

# M2 — unit tests and coverage report

Measured on 2026-12-17, Darwin arm64, Rust 1.99.1 (58cf8f9c3),
cargo-llvm-cov 0.9.4 and llvm-tools-preview from the pinned toolchain.
Baseline repository commit: e7114d1; measurements include the M2 working tree.
M3 implementation remains out of scope.

## Changes and executed tests

Added 41 unit tests to the M2 storage modules: 40 execute on macOS and one
additional test targets Linux filenames containing invalid UTF-8 bytes.
The latter cannot be exercised on the local filesystem, which rejects such
names during creation. Linux CI has not been run in this session.

| Unit module | New tests executed locally | Main behavior checked |
|---|---:|---|
| buffer | 6 | Alignment, UTF-8 byte offsets, row/payload bounds, no mutation on rejection, checked overflow/allocation failure |
| column/reader | 6 | Independent golden bytes, little-endian decoder, short reads, complete offset validation, random access, no row skipping on errors |
| column/writer | 3 | Exact raw bytes, preserving files at all seven creation boundaries, invalid targets |
| filesystem | 8 | Atomic replacement, temporary evidence, failed rename/serialization, metadata size limit, malformed data, symlinks |
| metadata/registry | 6 | Minimal metadata conversion, identity/scales/version validation, invalid layout/lock inputs, error handling |
| partition | 5 | Subsecond boundaries, negative time, epoch-anchored weeks, leap days, overflow and canonical names |
| segment | 6 | Empty prefix descriptors, visibility invariants, invalid fields, round-trip and refusal to overwrite |
| **Total** | **40** | One additional registry test is Linux-only |

Existing M1 test bodies were moved unchanged to separate tests.rs files so
that coverage can exclude test source code. The CLI integration helper now
preserves only LLVM_PROFILE_FILE after clearing the application environment,
allowing instrumented child processes to contribute to the same report.
The existing CLI test also exercises --help and an explicit valid --config.
A stray backtick at the beginning of segment.rs was removed to restore parsing.
No runtime behavior, architecture, public contract or storage format changed.

Executed successfully:

- cargo fmt --all -- --check
- cargo clippy --workspace --all-targets --all-features -- -D warnings
- cargo test --workspace --all-features: **73 passed, 0 failed** on macOS.
- cargo build --workspace --release
- Separate instrumented unit-only and complete-suite coverage runs.

The 73 tests comprise 46 library unit tests (41 in market-storage),
23 integration-test functions, including the subprocess probe, and four
property tests with 96 cases each. The initial local run exposed the filesystem
restriction on invalid UTF-8 names; that test is now correctly Linux-only.
All final runs passed. No benchmarks or durability tests were performed.

## Measurement method

Two independent profile sets were collected. The first uses --workspace --lib
and measures library unit tests only; the second uses --workspace and includes
unit, integration and property tests, including instrumented CLI subprocesses.
Old profiles are cleaned before each run; the full run does not inherit unit
run counters. Both runs use --all-features --locked and the stable debug profile.

Source paths matching `/(tests|examples)(/|\.rs$)` are excluded. This removes
unit-test files, integration/property tests and example programs from the
numerator and denominator; test bodies are not counted as production coverage.
The tool's normal exclusion of external dependencies is retained. No production
source file is excluded. Pure declarations/module files and generated code for
which LLVM emits no coverage mapping do not appear in the per-file table.

Line coverage means executed LLVM-instrumented source lines, not all textual
lines. Function coverage counts LLVM-reported functions; region coverage counts
LLVM source regions. **Region coverage is not branch coverage.** Branch/MC/DC
coverage was not measured because it requires unstable instrumentation. Doctests
were not instrumented; there are currently no executable doctests.

## Results

| Scope | Covered lines | Line coverage | Function coverage | Region coverage |
|---|---:|---:|---:|---:|
| market-storage, unit tests only | 545 / 612 | **89.05%** | 53 / 55 — 96.36% | 81.97% |
| market-storage, complete suite | 597 / 612 | **97.55%** | 55 / 55 — 100.00% | 90.76% |
| Workspace libraries, unit tests only | 648 / 945 | **68.57%** | 69 / 96 — 71.88% | 65.03% |
| Workspace including server binary, complete suite | 945 / 968 | **97.62%** | 95 / 98 — 96.94% | 91.92% |

The workspace unit-only result is lower because the server configuration library
is currently tested through its integration target, which --lib does not run.
The server binary is also outside the unit-only --lib scope. The registry's
successful persisted registration/staging flow is covered by integration tests;
unit tests concentrate on its private metadata conversion and error boundaries.
These are complementary measurements, not interchangeable coverage claims.

### market-storage per file

| Source under crates/market-storage/src | Unit-only lines | Complete-suite lines |
|---|---:|---:|
| buffer.rs | 116 / 121 — 95.87% | 116 / 121 — 95.87% |
| column/reader.rs | 118 / 124 — 95.16% | 124 / 124 — 100.00% |
| column/writer.rs | 18 / 18 — 100.00% | 18 / 18 — 100.00% |
| config.rs | 35 / 35 — 100.00% | 35 / 35 — 100.00% |
| filesystem.rs | 53 / 55 — 96.36% | 53 / 55 — 96.36% |
| metadata/registry.rs | 90 / 143 — 62.94% | 136 / 143 — 95.10% |
| partition.rs | 55 / 55 — 100.00% | 55 / 55 — 100.00% |
| segment.rs | 60 / 61 — 98.36% | 60 / 61 — 98.36% |

Other complete-suite results: market-types, market-protocol and market-client
are at 100% line coverage; server configuration is at 222/230 (96.52%) and
server CLI at 23/23 (100%). All per-file line/function/region counts are in
[the normalized JSON snapshot](coverage-2026-12-17-before-inline.json).

Before enabling the new unit modules, the existing M2 suite covered 588/612
storage lines (96.08%) and 53/55 functions (96.36%). The complete suite now
covers nine additional lines and both previously unexecuted functions:
**+1.47 percentage points in lines**, reaching 100% function coverage.
The baseline uses the same production-only denominator after relocating existing
test bodies; see [baseline data](m2-coverage-baseline-2026-12-17.json).

## Remaining gaps and limits

The complete storage suite leaves 15 LLVM-counted lines uncovered. Main gaps:

- buffer.rs: allocator capacity unexpectedly exceeding the requested ceiling;
  some error propagation/mapping around conversion of already-validated rows.
- filesystem.rs: the second metadata-size check, protecting against a file
  growing after the initial stat. No timing-dependent file-growth race was forced.
- metadata/registry.rs: unexpected OS lock/stat errors and some error-propagation
  mappings. The Linux-only non-UTF-8 filename scenario is not locally validated.
- segment.rs: the oversized serialized-metadata guard. The valid M2 empty-prefix
  schema has fixed descriptor counts and cannot normally reach this size.

The broader workspace also has gaps around oversized file loading, non-UTF-8
environment names and binary-frame size rejection in server configuration.
OOM, fsync failures and every possible OS/filesystem failure are not simulated.
No code was removed or coverage disabled merely to raise the percentage.
Coverage does not prove correctness, concurrency safety or power-loss durability.
The HTML reports show individual executed and missed regions; the generated
missing-lines.txt lists LLVM's source-line mappings.

## Reproduction and artifacts

From the repository root:

```sh
rustup component add llvm-tools-preview
cargo install cargo-llvm-cov --version 0.9.4 --locked
python3 scripts/coverage.py
```

If the executable is installed outside PATH, pass `--tool /path/to/cargo-llvm-cov`.
The local measurement used `/private/tmp/mdse-coverage-tools/bin/cargo-llvm-cov`.
The script does not change repository source or update this historical report.

Generated artifacts, under ignored target/coverage/:

- unit/html/index.html — browsable unit-only report.
- full/html/index.html — browsable complete-suite report.
- unit-summary.json and full-summary.json — original LLVM file summaries.
- summary.json — portable combined results with repository-relative paths.
- full.lcov — machine-readable complete-suite coverage for external tooling.
- missing-lines.txt — uncovered-line report.

The normalized JSON snapshot and this report are retained in docs/reports/;
HTML/profile/build artifacts remain outside version control. No coverage
threshold or mandatory CI gate was introduced. Next work remains M3, after
reviewing these tests and the documented limitations.
