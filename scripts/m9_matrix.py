"""Validate the M9 matrix and report throughput change against the matching off case."""
import itertools
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[1]/'benchmarks/results/m9'


def main():
    records = {}
    observed = 0
    for file in ('library-1.jsonl', 'library-100.jsonl', 'rest.jsonl'):
        for row in map(json.loads, (ROOT/file).read_text().splitlines()):
            key = tuple(row[k] for k in ('interface', 'instruments', 'batch', 'late', 'intervals'))
            assert key not in records, key
            assert row['samples'] * row['batch'] == row['trades']
            assert 0 < row['p50_us'] <= row['p95_us'] <= row['p99_us']
            if row['interface'] == 'REST':
                assert row['messages'] == row['trades']*(1+row['intervals'])
                observed += row['messages']
            records[key] = row
    assert len(records) == 96
    print('# M9 throughput by workload\n')
    print('Each cell gives trades/s and the percentage change from off within the row. '
          'Positive values can reflect measurement noise. See the [method and limits](report.md).\n')
    print('| Path | UUIDs | Batch | Late | Off | 1m | 1m, 1h, 4h | All nine |')
    print('|---|---:|---:|---:|---:|---:|---:|---:|')
    for key in itertools.product(('library', 'REST'), (1, 100), (1, 1000, 8192), (False, True)):
        rates = [records[key+(k,)]['trades_s'] for k in (0, 1, 3, 9)]
        cells = [f'{v:,.0f} ({100*(v/rates[0]-1):+.1f}%)' for v in rates[1:]]
        print(f'| {key[0]} | {key[1]} | {key[2]} | {int(key[3])}% | {rates[0]:,.0f} | '
              + ' | '.join(cells) + ' |')
    print(f'\nThe REST reader counted {observed:,} output lines across 48 cases.')


if __name__ == '__main__':
    main()
