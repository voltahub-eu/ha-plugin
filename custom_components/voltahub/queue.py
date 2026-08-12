"""Local SQLite queue for readings — a port of mtd-agent/core/database.py's
readings table + synced-flag pattern. HA integrations reload/restart more often
than a Pi-hosted systemd service (core updates, integration reloads,
config changes); without durable buffering, any such event would cause
not-yet-sent readings to be lost — unacceptable for meter data that can also
be used for billing. All methods are blocking (stdlib
sqlite3) and must be called by the caller via hass.async_add_executor_job —
never directly on the event loop."""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path


SCHEMA = """
CREATE TABLE IF NOT EXISTS readings (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id TEXT,
    metric    TEXT,
    value     REAL,
    unit      TEXT,
    direction TEXT,
    source    TEXT,
    timestamp TEXT,
    synced    INTEGER DEFAULT 0
);
"""


class ReadingQueue:
    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript(SCHEMA)
            # Best-effort migration for existing databases from before
            # device_class/friendly_name (ha_entity source_mode) — same
            # pattern as mtd-agent/core/database.py for label/slug.
            for column in ("device_class", "friendly_name"):
                try:
                    conn.execute(f"ALTER TABLE readings ADD COLUMN {column} TEXT")
                except sqlite3.OperationalError:
                    pass  # column already exists
            conn.commit()

    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self._db_path)
        conn.row_factory = sqlite3.Row
        # WAL keeps readers and writers from blocking each other, and the
        # busy_timeout makes a writer that does collide with another writer
        # wait briefly instead of immediately raising "database is locked"
        # (observed happening during backfill combined with the flush loop).
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        try:
            yield conn
        finally:
            conn.close()

    def store_reading(self, device_id: str, metric: str, value: float, unit: str,
                       direction: str, source: str, timestamp: str,
                       device_class: str | None = None, friendly_name: str | None = None) -> None:
        with self._connect() as conn:
            conn.execute(
                """INSERT INTO readings (device_id, metric, value, unit, direction, source, timestamp,
                                         device_class, friendly_name)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (device_id, metric, value, unit, direction, source, timestamp, device_class, friendly_name),
            )
            conn.commit()

    def store_readings(self, readings: list[tuple]) -> None:
        """Bulk variant of store_reading() for backfill: all readings in
        a single transaction instead of one commit per row, so that a backfill of
        thousands of readings doesn't occupy the database for minutes while
        the flush loop also needs access to it (see history_sync.py)."""
        if not readings:
            return
        with self._connect() as conn:
            conn.executemany(
                """INSERT INTO readings (device_id, metric, value, unit, direction, source, timestamp,
                                         device_class, friendly_name)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                readings,
            )
            conn.commit()

    def unsynced_readings(self, limit: int = 500) -> list[sqlite3.Row]:
        with self._connect() as conn:
            return conn.execute(
                "SELECT * FROM readings WHERE synced = 0 ORDER BY id LIMIT ?", (limit,)
            ).fetchall()

    def count_unsynced(self) -> int:
        """For the "Queue" status sensor (sensor.py) — only the count,
        not the rows themselves, so no limit is needed like in unsynced_readings()."""
        with self._connect() as conn:
            row = conn.execute("SELECT COUNT(*) AS n FROM readings WHERE synced = 0").fetchone()
            return row["n"] if row else 0

    def count_unsynced_by_source(self, source: str) -> int:
        """Same as count_unsynced(), but for the per-instance queue
        sensor (sensor.py) — `source` is the integration_id (e.g. "enphase"),
        not the customer_integration_id, because that's what store_reading()
        already stores (see discovery.py/coordinator.py, which always pass
        the real integration name as source, not the instance id)."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS n FROM readings WHERE synced = 0 AND source = ?", (source,)
            ).fetchone()
            return row["n"] if row else 0

    def mark_synced(self, ids: list[int]) -> None:
        if not ids:
            return
        with self._connect() as conn:
            placeholders = ",".join("?" for _ in ids)
            conn.execute(f"UPDATE readings SET synced = 1 WHERE id IN ({placeholders})", ids)
            conn.commit()

    def purge_synced(self, keep_last: int = 5000) -> None:
        """Prevents unbounded growth of the sqlite file: deletes
        synced rows older than the last `keep_last`, called
        periodically alongside the flush cycle (mtd-agent doesn't need this because
        that database is never managed by the user themselves, but the
        HA config directory is more visible/administrator-sensitive)."""
        with self._connect() as conn:
            conn.execute(
                """DELETE FROM readings WHERE synced = 1 AND id NOT IN (
                       SELECT id FROM readings WHERE synced = 1 ORDER BY id DESC LIMIT ?
                   )""",
                (keep_last,),
            )
            conn.commit()
