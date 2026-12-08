"""SQLite + AES-256-GCM vault for execution secrets and audit trail (Task C §3.3).

- secrets: name -> AESGCM(nonce, ciphertext); per-secret key = HKDF-SHA256(master, salt=name)
- state: plaintext operational key/values (wallet addresses, session expiry, builder ids)
- orders_audit: every order response (accepted/rejected + code/message) for the audit trail
- builder_trades: /builder/trades reconciliation rows (Phase 2 acceptance: a non-builder
  test fill must appear here via GET /builder/trades?builder_code=...)

MASTER_ENCRYPTION_KEY: 32-byte urlsafe-base64 in /etc/alpha-lab/pm-qscore-bot.env (chmod 600).
"""

from __future__ import annotations

import base64
import json
import os
import sqlite3
from pathlib import Path
from typing import Any, Dict, List, Optional

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

_SCHEMA = """
CREATE TABLE IF NOT EXISTS secrets (
    name TEXT PRIMARY KEY,
    nonce BLOB NOT NULL,
    ciphertext BLOB NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS state (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS orders_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    tg_user_id INTEGER,
    order_id TEXT,
    token_id TEXT,
    side TEXT,
    price TEXT,
    size TEXT,
    status TEXT,
    code TEXT,
    message TEXT
);
CREATE TABLE IF NOT EXISTS builder_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    recorded_at TEXT NOT NULL,
    trade_id TEXT,
    condition_id TEXT,
    asset_id TEXT,
    side TEXT,
    price TEXT,
    size TEXT,
    size_usdc TEXT,
    fee_usdc TEXT,
    status TEXT,
    outcome TEXT,
    matched_at TEXT,
    UNIQUE(trade_id)
);
"""


class Vault:
    def __init__(self, path: Path, master_key_b64: str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        master = base64.urlsafe_b64decode(master_key_b64)
        if len(master) != 32:
            raise ValueError("MASTER_ENCRYPTION_KEY must decode to 32 bytes")
        self._master = master
        self.db = sqlite3.connect(str(self.path))
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(_SCHEMA)
        self.db.commit()
        os.chmod(self.path, 0o600)

    def _aes(self, name: str) -> AESGCM:
        key = HKDF(
            algorithm=hashes.SHA256(), length=32, salt=name.encode(), info=None
        ).derive(self._master)
        return AESGCM(key)

    # -- secrets ----------------------------------------------------------
    def put_secret(self, name: str, plaintext: str) -> None:
        nonce = os.urandom(12)
        ct = self._aes(name).encrypt(nonce, plaintext.encode(), None)
        self.db.execute(
            "INSERT OR REPLACE INTO secrets(name, nonce, ciphertext, created_at) VALUES(?,?,?,datetime('now'))",
            (name, nonce, ct),
        )
        self.db.commit()

    def get_secret(self, name: str) -> Optional[str]:
        row = self.db.execute(
            "SELECT nonce, ciphertext FROM secrets WHERE name=?", (name,)
        ).fetchone()
        if row is None:
            return None
        return self._aes(name).decrypt(row[0], row[1], None).decode()

    def has_secret(self, name: str) -> bool:
        return self.get_secret(name) is not None

    # -- state ------------------------------------------------------------
    def set_state(self, k: str, v: str) -> None:
        self.db.execute("INSERT OR REPLACE INTO state(k, v) VALUES(?,?)", (k, v))
        self.db.commit()

    def get_state(self, k: str) -> Optional[str]:
        row = self.db.execute("SELECT v FROM state WHERE k=?", (k,)).fetchone()
        return row[0] if row else None

    # -- audit ------------------------------------------------------------
    def audit_order(
        self,
        ts: str,
        *,
        tg_user_id: Optional[int] = None,
        order_id: Optional[str] = None,
        token_id: Optional[str] = None,
        side: Optional[str] = None,
        price: Optional[str] = None,
        size: Optional[str] = None,
        status: Optional[str] = None,
        code: Optional[str] = None,
        message: Optional[str] = None,
    ) -> None:
        self.db.execute(
            "INSERT INTO orders_audit(ts, tg_user_id, order_id, token_id, side, price, size, status, code, message)"
            " VALUES(?,?,?,?,?,?,?,?,?,?)",
            (ts, tg_user_id, order_id, token_id, side, price, size, status, code, message),
        )
        self.db.commit()

    def recent_orders(self, limit: int = 20) -> List[Dict[str, Any]]:
        rows = self.db.execute(
            "SELECT ts, order_id, token_id, side, price, size, status, code, message"
            " FROM orders_audit ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
        keys = ("ts", "order_id", "token_id", "side", "price", "size", "status", "code", "message")
        return [dict(zip(keys, r)) for r in rows]

    def record_builder_trades(self, recorded_at: str, trades: List[Dict[str, Any]]) -> int:
        """Upsert builder trade rows; returns count of NEW rows."""
        n_new = 0
        for t in trades:
            cur = self.db.execute(
                "INSERT OR IGNORE INTO builder_trades"
                "(recorded_at, trade_id, condition_id, asset_id, side, price, size, size_usdc, fee_usdc, status, outcome, matched_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    recorded_at, t.get("id"), t.get("condition_id"), t.get("asset_id"),
                    t.get("side"), str(t.get("price", "")), str(t.get("size", "")),
                    str(t.get("size_usdc", "")), str(t.get("fee_usdc", "")),
                    t.get("status"), t.get("outcome"), str(t.get("matched_at", "")),
                ),
            )
            n_new += cur.rowcount
        self.db.commit()
        return n_new

    def builder_trades_summary(self) -> Dict[str, Any]:
        row = self.db.execute(
            "SELECT COUNT(*), COALESCE(SUM(CAST(size_usdc AS REAL)), 0), MAX(recorded_at)"
            " FROM builder_trades"
        ).fetchone()
        return {"count": row[0] or 0, "size_usdc": round(float(row[1] or 0), 4), "last_recorded": row[2]}

    def close(self) -> None:
        self.db.close()


def vault_from_config(cfg) -> Vault:
    """Convenience: vault from BotConfig (state db path + master key)."""
    return Vault(cfg.state_db_path, cfg.master_encryption_key)