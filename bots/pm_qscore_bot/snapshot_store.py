"""Tail-read snapshot store: latest-snapshot rows with an mtime/size cache.

Replaces report.load_rows (full-file parse, ~240MB at 14d). Reads only the last
`tail_bytes` of the JSONL (one cron run is ~60 rows / ~60KB, so 256KB covers
several runs), keeps rows of the newest ts, and caches by (mtime_ns, size) so
repeated /top calls cost nothing between cron writes.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Tuple


def _tail_rows(path: Path, tail_bytes: int) -> List[Dict[str, Any]]:
    size = path.stat().st_size
    with path.open("rb") as f:
        if size > tail_bytes:
            f.seek(size - tail_bytes)
            f.readline()  # discard possibly-partial first line
            data = f.read()
        else:
            data = f.read()
    rows: List[Dict[str, Any]] = []
    for line in data.decode("utf-8", "replace").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows


def _latest_by_ts(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    best = ""
    latest: List[Dict[str, Any]] = []
    for r in rows:
        ts = str(r.get("ts", ""))
        if ts > best:
            best, latest = ts, [r]
        elif ts == best:
            latest.append(r)
    return latest


class SnapshotStore:
    def __init__(self, path: Path, tail_bytes: int = 256 * 1024):
        self.path = Path(path)
        self.tail_bytes = tail_bytes
        self._cache_key: Tuple[int, int, bool] | None = None
        self._cache_rows: List[Dict[str, Any]] = []

    def _stat_key(self) -> Tuple[int, int]:
        st = self.path.stat()
        return st.st_mtime_ns, st.st_size

    def latest_rows(self) -> List[Dict[str, Any]]:
        """Rows of the newest snapshot. Prefers the atomic latest_snapshot.json
        sidecar (full batch, no tail truncation, no read tearing); falls back to
        JSONL tail-read when the sidecar is absent. Cached by (mtime_ns, size)."""
        sidecar = self.path.with_name("latest_snapshot.json")
        if sidecar.exists():
            st = sidecar.stat()
            key = (st.st_mtime_ns, st.st_size, True)
            if key == self._cache_key:
                return self._cache_rows
            try:
                doc = json.loads(sidecar.read_text(encoding="utf-8"))
                self._cache_rows = _latest_by_ts(doc.get("rows") or [])
            except (json.JSONDecodeError, OSError):
                self._cache_rows = []
            self._cache_key = key
            return self._cache_rows
        if not self.path.exists():
            return []
        key = self._stat_key() + (False,)
        if key == self._cache_key:
            return self._cache_rows
        self._cache_rows = _latest_by_ts(_tail_rows(self.path, self.tail_bytes))
        self._cache_key = key
        return self._cache_rows