# Test and Quality Requirements

## 1. Unit tests

- UUID v7 parsing, version and canonical path validation.
- Instrument metadata serialization.
- Idempotent registration and scale conflicts.
- Fixed-point bounds and timestamp parsing.
- Partition calculations, UTC and boundary conditions.
- Negative timestamps and arithmetic overflow.
- Column buffer alignment.
- Fixed-width data encoding.
- Variable-width trade-ID offsets and UTF-8 validation.
- Sparse time index filtering.
- Integrity checksums.
- Compression index offset arithmetic.
- Configuration precedence and validation.
- Segment lifecycle transitions.
- Retention cutoff behavior.

## 2. Integration tests

- Register instrument, write trades, read trades.
- Reject writes to unknown instruments.
- Write and read multiple instruments independently.
- Write a batch spanning several partitions.
- Late and out-of-order records.
- Equal timestamps and deterministic ordering.
- Read accepted records from active buffers.
- Read immediately before and after flush.
- Seal a segment and establish sorted order.
- Verify identical row alignment after stable sorting.
- Read historical raw segments with mmap.
- Read compressed columns.
- Query selected columns.
- Reconstruct catalog after restart.
- Query with overlapping segments.
- List partitions and segments through REST.
- Inspect compression and column statistics.
- Cursor validation and stale cursor handling.
- Verify retention never deletes non-expired data.
- Verify retention rejects expired writes.
- Environment variable overrides.
- Graceful shutdown.
- Second writer process cannot acquire the same directory.

## 3. Crash and fault injection tests

Inject a failure at every significant write boundary:

- After one column append.
- After every column append but before index publication.
- After time.idx append.
- After integrity.idx append.
- Before segment.meta replacement.
- After segment.meta replacement.
- During RAM-to-disk visibility handoff.
- During segment sealing.
- During compressed generation creation.
- Before CURRENT update.
- After CURRENT replacement.
- Before catalog update.
- During retired generation cleanup.
- During retention retirement.

After restart:
- Previously valid sealed generations remain readable.
- Uncommitted tails are not returned.
- Malformed committed prefixes are reported explicitly.
- Exactly one CURRENT generation is visible.
- Unpublished generations are not mixed into reads.
- Retired directories are not resurrected.

Simulate disk full, short/truncated files and failed filesystem calls.

A process-kill test is not a real power-loss test.
Document the difference.

## 4. Concurrency tests

- Concurrent read and write.
- Read while flushing.
- Read while sealing.
- Read while publishing compressed generation.
- Read while retention retires a segment.
- Slow reader pins an old generation.
- Multiple compression scheduling attempts for one segment.
- Retention and compression race.
- Memory pressure with pending flush.
- Queue backpressure.
- Shutdown while writes and maintenance are active.
- Inspection endpoint consistency under mutations.

Assert that storage representation changes do not introduce
duplicate or missing rows in a single snapshot.

## 5. Property-based tests

Recommended: proptest.

Generate randomized trades, partition widths, block boundaries,
variable-length IDs and query ranges.

Validate:
- Raw encode/decode round-trip.
- Compression/decompression round-trip.
- Indexed query equals naive reference filtering.
- Stable sorting preserves all row fields.
- Column projection equals projection of full result.
- Partition boundaries assign each row exactly once.
- Variable-width offsets never reference outside files.
- Reader rejects malformed offsets and metadata.
- Parser never panics on arbitrary malformed input.

For equal timestamps compare using the documented tie-breaking rule.

## 6. REST API tests

- Valid and invalid registrations.
- Batch limits and body limits.
- Fixed-point and timestamp strings preserve exact i64 values.
- Unknown instrument and segment errors.
- Partial write error shape.
- Rejected expired trades.
- Query column selection.
- Bounded responses and cursors.
- Segment filtering and statistics.
- Authentication.
- Health and readiness transitions.
- Corrupted-segment error propagation.

## 7. Resource tests

- Managed allocations remain bounded under sustained load.
- File descriptor and mmap counts stay within configured limits.
- Compression does not consume all writer progress resources.
- Query execution cannot exhaust memory with one oversized range.
- Malformed frame metadata cannot trigger unbounded allocation.
- Repeated creation of sparse instruments does not create
  uncontrolled active buffers or maintenance tasks.

## 8. Continuous integration

Required checks:

    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets --all-features -- -D warnings
    cargo test --workspace --all-features
    cargo build --workspace --release

Build the Docker image in CI.

Run small benchmark smoke tests where practical.
Do not run full stress workloads on every commit.

Preferred libraries:
- tempfile
- proptest
- criterion
- reqwest for HTTP integration tests

## 9. Test environment

Use temporary data directories and a controllable clock for
retention and scheduling tests.

Do not rely on fixed historical timestamps remaining in retention.

Tests must not require external exchanges or network account access.

Record which tests passed, failed or could not be executed.
