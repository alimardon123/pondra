#!/usr/bin/env python3
r"""Hand-written catalog scans, counted (step 5 piece 2; `records::Of`, the one way to a kind's records).

A kind's records are read through `records::Of<T>` (`TABLES.all(cat)`, `TABLES.get(cat, name)`), which names the
prefix, the type and the scan's end. Until each call site moves onto it, `lake.cat.scan::<T>("t/", "t0")` is written by
hand, with its own end. This counts those in every crate's folder (layers.py's SOURCES) by file (outside `#[cfg(test)] mod`s, comments and
strings, as scope_check's `code` cuts them). records.rs is not counted: it is the one way. A file's count may only fall.

Counted: `cat.scan(` and `.scan::<` (a turbofish scan): `\bcat\s*\.\s*scan\s*\(|\.scan\s*::\s*<`.
Not counted: DataFusion's `TableProvider::scan`, `Iterator::scan`, the kv layer's `scan(range, …)`, served.rs's
`objects.scan`, and the catalog's own `scan_raw`, `scan_page`, `scan_first`, `scan_raw_at` (no typed way for raw reads yet).

With --baseline, a count above tools/scans-baseline.txt's, or a file the baseline doesn't name, fails.

  python3 tools/scans_check.py                  # report: the total, then every file's count
  python3 tools/scans_check.py --baseline       # CI: fail on a count that rose
  python3 tools/scans_check.py --write-baseline # after a change lowers one, record what is left
"""
import os, re, sys
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from scope_check import code, load, rose, rust_files, write_baseline  # noqa: E402
from layers import CATALOG_SRC  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASELINE = os.path.join(ROOT, "tools", "scans-baseline.txt")
SCAN = re.compile(r"\bcat\s*\.\s*scan\s*\(|\.scan\s*::\s*<")
OWN = os.path.join(CATALOG_SRC, "records.rs")  # (the one way: its own scans are its own)


def counts():
    out = Counter()
    for rel, path in rust_files():
        if path == OWN:
            continue
        n = len(SCAN.findall(code(path)))
        if n:
            out[rel] += n
    return out


def main():
    now = counts()
    if "--write-baseline" in sys.argv:
        write_baseline(BASELINE, "scans", now, "# tools/scans_check.py's counts on main: each may only fall (`--write-baseline` after one does).")
        print(f"wrote {len(now)} files ({sum(now.values())} scans) to {os.path.relpath(BASELINE, ROOT)}")
        return
    print(f"scans {sum(now.values())}, in {len(now)} files")
    if "--baseline" not in sys.argv:
        for rel, n in sorted(now.items()):
            print(f"  scans {rel} {n}")
        return
    up, fell = rose(now, BASELINE, "scans")
    for rel, n, was in up:
        had = "no baseline line" if was is None else f"the baseline has {was}"
        print(f"{rel}: {n} hand-written catalog scans, {had}: a scan moves onto records::Of, and none is added (tools/scans_check.py)")
    if fell:
        print(f"({fell} files fell below the baseline: --write-baseline records them)")
    sys.exit(1 if up else 0)


if __name__ == "__main__":
    main()
