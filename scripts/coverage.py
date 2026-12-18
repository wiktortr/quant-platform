#!/usr/bin/env python3
"""Measure production-line coverage with unit tests kept inline in Rust sources."""
import argparse
import datetime
import html
import json
from pathlib import Path
import re
import shutil
import subprocess

ROOT = Path(__file__).resolve().parent.parent
IGNORE = r"/(tests|examples)(/|\.rs$)"
TEST_MODULE = re.compile(r"^#\[cfg\(test\)\]\nmod tests \{", re.MULTILINE)


def run(tool, *arguments):
    subprocess.run([tool, "llvm-cov", *map(str, arguments)], cwd=ROOT, check=True)


def metric(count, covered):
    return {"count": count, "covered": covered,
            "percent": 100 * covered / count if count else None}


def aggregate(files):
    return {"lines": metric(sum(f["summary"]["lines"]["count"] for f in files),
                            sum(f["summary"]["lines"]["covered"] for f in files))}


def production_lines(raw_lcov, output_lcov, html_directory, missing_path):
    """Use unique LCOV DA source lines, excluding trailing inline unit modules.

    Project convention: #[cfg(test)] mod tests is the final item in a source file.
    Test source is excluded only from reporting, never from compilation/execution.
    """
    files, records, missing = [], [], []
    html_directory.mkdir(parents=True, exist_ok=True)
    style = ("<style>body{font-family:system-ui;margin:2rem}table{border-collapse:collapse}"
             "td,th{padding:.15rem .65rem;text-align:left}pre{margin:0}"
             ".hit{background:#e5f5e5}.miss{background:#ffe5e5}.skip{color:#777}</style>")
    rows = []
    for record in raw_lcov.read_text().split("end_of_record"):
        fields = record.strip().splitlines()
        if not fields:
            continue
        source = Path(next(field[3:] for field in fields if field.startswith("SF:")))
        relative = source.relative_to(ROOT)
        text = source.read_text()
        module = TEST_MODULE.search(text)
        if module:
            # rustfmt leaves the module's closing brace at column zero. Refuse
            # to hide subsequent production items instead of guessing their scope.
            closing = re.search(r"^}", text[module.end():], re.MULTILINE)
            if closing is None or text[module.end() + closing.end():].strip():
                raise ValueError(f"inline test module must be the final item: {relative}")
        cutoff = text[:module.start()].count("\n") + 1 if module else len(text.splitlines()) + 1
        counts = {}
        for field in fields:
            if field.startswith("DA:"):
                line, hits = map(int, field[3:].split(",")[:2])
                if line < cutoff:
                    counts[line] = max(counts.get(line, 0), hits)
        measured = metric(len(counts), sum(hits > 0 for hits in counts.values()))
        files.append({"file": str(relative), "summary": {"lines": measured}})
        records.extend([f"SF:{source}", *[f"DA:{line},{hits}" for line, hits in sorted(counts.items())],
                        f"LF:{measured['count']}", f"LH:{measured['covered']}", "end_of_record"])
        missed = [str(line) for line, hits in sorted(counts.items()) if not hits]
        if missed:
            missing.append(f"{relative}: {', '.join(missed)}")
        page = str(relative).replace("/", "_") + ".html"
        percent = f"{measured['percent']:.2f}%" if measured['percent'] is not None else "N/A"
        rows.append(f'<tr><td><a href="{html.escape(page)}">{html.escape(str(relative))}</a></td>'
                    f'<td>{measured["covered"]}/{measured["count"]}</td><td>{percent}</td></tr>')
        code = []
        for line, content in enumerate(text.splitlines(), 1):
            hits = counts.get(line)
            status = "skip" if hits is None else "hit" if hits else "miss"
            code.append(f'<tr class="{status}"><td>{line}</td><td>{hits if hits is not None else "—"}</td>'
                        f'<td><pre>{html.escape(content)}</pre></td></tr>')
        (html_directory / page).write_text('<!doctype html><meta charset="utf-8">' + style +
            f'<h1>{html.escape(str(relative))}</h1><p>Green: executed; red: missed; grey: excluded or not instrumented. '
            'Inline unit modules are excluded from totals.</p><table>' + ''.join(code) + '</table>')
    total = aggregate(files)["lines"]
    (html_directory / "index.html").write_text('<!doctype html><meta charset="utf-8">' + style +
        f'<h1>Production line coverage</h1><p>{total["covered"]}/{total["count"]} — {total["percent"]:.2f}%</p>'
        '<p>Unique LLVM LCOV source lines; test files, inline unit modules and examples excluded.</p>'
        '<table><tr><th>File</th><th>Covered lines</th><th>Coverage</th></tr>' + ''.join(rows) + '</table>')
    output_lcov.write_text("\n".join(records) + "\n")
    missing_path.write_text("\n".join(missing) + "\n")
    storage = [file for file in files if file["file"].startswith("crates/market-storage/src/")]
    return {"workspace": aggregate(files), "market-storage": aggregate(storage), "files": files}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tool", default="cargo-llvm-cov", help="cargo-llvm-cov executable")
    parser.add_argument("--output", type=Path, default=ROOT / "target/coverage")
    args = parser.parse_args()
    tool = shutil.which(args.tool)
    if not tool:
        parser.error("cargo-llvm-cov is missing; install cargo-llvm-cov 0.9.4 and llvm-tools-preview")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    scopes = {}
    for label, selection in [("unit", ["--lib"]), ("full", [])]:
        # --no-report retains prior artifacts. Explicitly clear workspace binaries
        # and profiles so the unit-only run cannot inherit integration/CLI counters.
        run(tool, "clean", "--workspace")
        run(tool, "--workspace", "--all-features", "--locked", *selection, "--no-report")
        raw = output / f"{label}-raw.lcov"
        run(tool, "report", "--ignore-filename-regex", IGNORE, "--lcov", "--output-path", raw)
        scopes[label] = production_lines(raw, output / f"{label}.lcov",
                                        output / label / "html", output / f"{label}-missing-lines.txt")
        (output / f"{label}-summary.json").write_text(json.dumps(scopes[label], indent=2) + "\n")
    result = {
        "generated_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "rustc": subprocess.check_output(["rustc", "--version"], cwd=ROOT, text=True).strip(),
        "tool": subprocess.check_output([tool, "llvm-cov", "--version"], text=True).strip(),
        "method": "unique LCOV DA production lines; not LLVM function/region summary counts",
        "excluded_paths_regex": IGNORE,
        "excluded_inline_module": "trailing #[cfg(test)] mod tests { ... }",
        "branch_coverage": "not measured (stable toolchain)",
        "unit_only": scopes["unit"], "complete_suite": scopes["full"],
    }
    (output / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    print(f"Production coverage summaries, HTML and LCOV saved in {output}")


if __name__ == "__main__":
    main()
