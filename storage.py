"""
Lightweight snapshot storage. Every collector run writes one row of JSON-encoded
metrics per metric type, timestamped. The dashboard reads these back to draw
trend lines (replication lag over time, shard balance over time, etc).
"""
import json
import sqlite3
import time
from contextlib import contextmanager

from config import SQLITE_PATH, MAX_SNAPSHOTS

_SCHEMA = """
CREATE TABLE IF NOT EXISTS snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    metric_type TEXT NOT NULL,
    ts REAL NOT NULL,
    payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_snapshots_type_ts ON snapshots(metric_type, ts);
"""


@contextmanager
def _connect():
    conn = sqlite3.connect(SQLITE_PATH)
    try:
        yield conn
    finally:
        conn.close()


def init_db():
    with _connect() as conn:
        conn.executescript(_SCHEMA)
        conn.commit()


def save_snapshot(metric_type: str, payload: dict):
    """Store one snapshot and prune old rows for that metric type beyond MAX_SNAPSHOTS."""
    with _connect() as conn:
        conn.execute(
            "INSERT INTO snapshots (metric_type, ts, payload) VALUES (?, ?, ?)",
            (metric_type, time.time(), json.dumps(payload)),
        )
        conn.execute(
            """
            DELETE FROM snapshots
            WHERE metric_type = ?
              AND id NOT IN (
                  SELECT id FROM snapshots WHERE metric_type = ?
                  ORDER BY ts DESC LIMIT ?
              )
            """,
            (metric_type, metric_type, MAX_SNAPSHOTS),
        )
        conn.commit()


def get_latest_snapshot(metric_type: str):
    with _connect() as conn:
        row = conn.execute(
            "SELECT ts, payload FROM snapshots WHERE metric_type = ? ORDER BY ts DESC LIMIT 1",
            (metric_type,),
        ).fetchone()
        if not row:
            return None
        return {"ts": row[0], "payload": json.loads(row[1])}


def get_history(metric_type: str, limit: int = 100):
    with _connect() as conn:
        rows = conn.execute(
            "SELECT ts, payload FROM snapshots WHERE metric_type = ? ORDER BY ts ASC LIMIT ?",
            (metric_type, limit),
        ).fetchall()
        return [{"ts": r[0], "payload": json.loads(r[1])} for r in rows]
