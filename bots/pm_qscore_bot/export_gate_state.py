#!/usr/bin/env python3
"""Read-only non-sensitive gate state exporter for pm-qscore-bot.

Intended to run via hu8156733 crontab (every 30 min):
  */30 * * * * /var/lib/alpha-lab/track3_dev/qscore_bot/.venv/bin/python /var/lib/alpha-lab/track3_dev/qscore_bot/export_gate_state.py

Reads ONLY non-sensitive tables/keys from state.db (NEVER reads `secrets` or env
files) plus `systemctl show pm-qscore-bot` metrics, and writes world-readable
JSON atomically via temp file + chmod 0644 + os.replace so unprivileged readers
(e.g. tf-agent) can monitor orders_audit, auto_mm_live, and RSS/restarts.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

DEFAULT_DB = Path("/var/lib/alpha-lab/track3_dev/qscore_bot/state.db")
DEFAULT_OUT = Path("/var/lib/alpha-lab/track3_dev/gate_export.json")
DEFAULT_SERVICE = "pm-qscore-bot"

# Explicit allowlist of non-sensitive `state` keys (never touch `secrets`).
SAFE_STATE_KEYS = (
    "deposit_wallet",
    "master_address",
    "session_valid_until",
    "auto_mm_live",
    "auto_mm_dwell",
)

SYSTEMCTL_PROPS = (
    "ActiveState",
    "SubState",
    "MainPID",
    "MemoryCurrent",
    "NRestarts",
    "ExecMainStartTimestamp",
)


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone()
    return row is not None


def read_db_snapshot(db_path: Path, audit_limit: int = 200) -> Dict[str, Any]:
    if not db_path.exists():
        return {"error": f"db_not_found: {db_path}"}

    uri = f"file:{db_path}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    try:
        out: Dict[str, Any] = {"db_path": str(db_path)}

        # 1. Safe state keys only
        state_out: Dict[str, Any] = {}
        if _table_exists(conn, "state"):
            placeholders = ",".join("?" for _ in SAFE_STATE_KEYS)
            rows = conn.execute(
                f"SELECT k, v FROM state WHERE k IN ({placeholders})",
                SAFE_STATE_KEYS,
            ).fetchall()
            for row in rows:
                k, v = row["k"], row["v"]
                if k in ("auto_mm_live", "auto_mm_dwell"):
                    try:
                        state_out[k] = json.loads(v) if v else {}
                    except json.JSONDecodeError:
                        state_out[k] = {"_raw": v}
                else:
                    state_out[k] = v
        out["state"] = state_out
        out["auto_mm_live"] = state_out.get("auto_mm_live", {})
        out["auto_mm_dwell"] = state_out.get("auto_mm_dwell", {})

        # 2. orders_audit (recent + status counts)
        if _table_exists(conn, "orders_audit"):
            audit_rows = conn.execute(
                "SELECT id, ts, tg_user_id, order_id, token_id, side, price, size, status, code, message "
                "FROM orders_audit ORDER BY id DESC LIMIT ?",
                (audit_limit,),
            ).fetchall()
            out["orders_audit"] = [dict(r) for r in audit_rows]
            status_rows = conn.execute(
                "SELECT COALESCE(status, 'NULL') AS status, COUNT(*) AS cnt "
                "FROM orders_audit GROUP BY COALESCE(status, 'NULL')"
            ).fetchall()
            out["orders_audit_summary"] = {
                "total": sum(r["cnt"] for r in status_rows),
                "by_status": {r["status"]: r["cnt"] for r in status_rows},
            }
        else:
            out["orders_audit"] = []
            out["orders_audit_summary"] = {"total": 0, "by_status": {}}

        # 3. builder_trades aggregate (non-sensitive)
        if _table_exists(conn, "builder_trades"):
            row = conn.execute(
                "SELECT COUNT(*) AS cnt, COALESCE(SUM(CAST(size_usdc AS REAL)), 0) AS vol, "
                "MAX(recorded_at) AS last_recorded FROM builder_trades"
            ).fetchone()
            out["builder_trades_summary"] = {
                "count": int(row["cnt"] or 0),
                "size_usdc": round(float(row["vol"] or 0.0), 4),
                "last_recorded": row["last_recorded"],
            }

        # 4. pool_comp_history summary (if hysteresis table exists)
        if _table_exists(conn, "pool_comp_history"):
            row = conn.execute(
                "SELECT COUNT(*) AS cnt, COUNT(DISTINCT condition_id) AS pools, MAX(ts) AS last_ts "
                "FROM pool_comp_history"
            ).fetchone()
            out["pool_comp_history_summary"] = {
                "rows": int(row["cnt"] or 0),
                "pools": int(row["pools"] or 0),
                "last_ts": row["last_ts"],
            }

        return out
    finally:
        conn.close()


def read_systemd_status(service: str) -> Dict[str, Any]:
    cmd = ["systemctl", "show", service, "--no-pager"]
    for prop in SYSTEMCTL_PROPS:
        cmd.extend(["-p", prop])
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=5, check=False)
    except Exception as exc:
        return {"service": service, "error": f"{type(exc).__name__}: {exc}"}

    parsed: Dict[str, Any] = {"service": service, "returncode": proc.returncode}
    for line in proc.stdout.splitlines():
        if "=" in line:
            k, _, v = line.partition("=")
            parsed[k.strip()] = v.strip()
    for int_key in ("MemoryCurrent", "NRestarts", "MainPID"):
        raw = parsed.get(int_key)
        if isinstance(raw, str) and raw.isdigit():
            parsed[int_key] = int(raw)
    if isinstance(parsed.get("MemoryCurrent"), int):
        parsed["MemoryCurrentMiB"] = round(parsed["MemoryCurrent"] / (1024 * 1024), 2)
    return parsed


def atomic_write_json(out_path: Path, payload: Dict[str, Any], mode: int = 0o644) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{out_path.name}.", suffix=".tmp", dir=str(out_path.parent)
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp_path, mode)
        os.replace(tmp_path, out_path)
    except Exception:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def build_export(
    db_path: Path = DEFAULT_DB,
    service: str = DEFAULT_SERVICE,
    audit_limit: int = 200,
) -> Dict[str, Any]:
    return {
        "exported_at": datetime.now(timezone.utc).isoformat(),
        "schema_version": 1,
        "systemd": read_systemd_status(service),
        "db": read_db_snapshot(db_path, audit_limit=audit_limit),
    }


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Export non-sensitive pm-qscore-bot gate state.")
    ap.add_argument("--db", type=Path, default=DEFAULT_DB)
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT)
    ap.add_argument("--service", default=DEFAULT_SERVICE)
    ap.add_argument("--audit-limit", type=int, default=200)
    return ap.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    payload = build_export(db_path=args.db, service=args.service, audit_limit=args.audit_limit)
    atomic_write_json(args.out, payload, mode=0o644)
    mem_mib = payload["systemd"].get("MemoryCurrentMiB")
    restarts = payload["systemd"].get("NRestarts")
    audit_n = (payload["db"].get("orders_audit_summary") or {}).get("total", 0)
    print(
        f"exported -> {args.out} (mode=0644, audit_total={audit_n}, "
        f"rss_mib={mem_mib}, restarts={restarts})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
