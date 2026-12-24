"""Repeat the ordered REST workload with the final release binaries."""
import pathlib
import tempfile

from m9_bench import case


if __name__ == '__main__':
    for order in [(0, 1, 3, 9), (9, 3, 1, 0), (3, 0, 9, 1)]:
        for intervals in order:
            with tempfile.TemporaryDirectory() as tmp:
                case(pathlib.Path(tmp), 1, 1000, False, intervals)
