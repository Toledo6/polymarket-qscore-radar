"""Bounded-memory streaming over the full snapshot file for /sim.

The 14d file reaches ~240MB (60 pools x 288 runs/day x ~1KB); loading it whole
blows the 256M MemoryMax. Two streaming passes instead:
1. latest_rows(path): single pass keeping only max-ts rows (one snapshot).
2. rows_for_pools(path, cids): single pass keeping rows of selected condition_ids.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Set


def _iter_rows(path: Path):
    with Path(path).open(encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def latest_rows(path: Path) -> List[Dict[str, Any]]:
    """Single pass keeping only the rows of the newest ts."""
    best = ""
    keep: List[Dict[str, Any]] = []
    for r in _iter_rows(path):
        ts = str(r.get("ts", ""))
        if ts > best:
            best, keep = ts, [r]
        elif ts == best:
            keep.append(r)
    return keep


def rows_for_pools(path: Path, cids: Set[str]) -> List[Dict[str, Any]]:
    """Single pass keeping rows whose condition_id is in cids (sorted by ts)."""
    out = [r for r in _iter_rows(path) if r.get("condition_id") in cids]
    out.sort(key=lambda r: str(r.get("ts", "")))
    return out