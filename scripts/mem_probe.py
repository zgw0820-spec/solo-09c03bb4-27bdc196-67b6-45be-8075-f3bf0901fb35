#!/usr/bin/env python3
"""Measure incremental RSS of importing a large .pb.gz into a fresh session.

Usage: python3 -I scripts/mem_probe.py <package.pb.gz>

Prints one JSON line with RSS before/after import and peak RSS.
The acceptance budget is an RSS *growth* under 24 MiB for a ~32 MiB
decompressed package (the streaming + aggregate-at-import design keeps
retention proportional to unique stacks/tables, not sample count).
"""

from __future__ import annotations

import json
import os
import resource
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

from app import engine  # noqa: E402


def rss_kb() -> int:
    try:
        with open("/proc/self/status", "r", encoding="ascii") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except OSError:
        pass
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: mem_probe.py <package.pb.gz>", file=sys.stderr)
        return 2
    path = sys.argv[1]
    size = os.path.getsize(path)

    rss_before = rss_kb()
    session = engine.STORE.create()
    pkg = engine.import_package(session, Path(path).name, path, size)
    rss_after = rss_kb()
    max_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

    result = {
        "file": path,
        "compressed_bytes": size,
        "rss_before_kb": rss_before,
        "rss_after_kb": rss_after,
        "delta_kb": rss_after - rss_before,
        "delta_mib": round((rss_after - rss_before) / 1024, 2),
        "maxrss_kb": max_rss,
        "maxrss_mib": round(max_rss / 1024, 2),
        "samples": pkg.counts["samples"],
        "functions": pkg.counts["functions"],
        "locations": pkg.counts["locations"],
        "unique_stacks": sum(len(d) for d in pkg.fold_cols),
        "budget_mib": 24,
        "pass": (rss_after - rss_before) < 24 * 1024,
    }
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
