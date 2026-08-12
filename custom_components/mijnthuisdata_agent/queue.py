"""Lokale SQLite-queue voor readings — poort van mtd-agent/core/database.py's
readings-tabel + synced-vlag-patroon. HA-integraties herladen/herstarten vaker
dan een Pi-hosted systemd-service (core-updates, integratie-reloads,
configwijzigingen); zonder durable buffering zou elke zo'n gebeurtenis nog
niet verzonden metingen laten verdwijnen — onacceptabel voor meterdata die ook
voor afrekening kan worden gebruikt. Alle methodes zijn blocking (stdlib
sqlite3) en moeten door de caller via hass.async_add_executor_job aangeroepen
worden — nooit direct op de event loop."""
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
            # Best-effort migratie voor bestaande databases van vóór
            # device_class/friendly_name (ha_entity source_mode) — zelfde
            # patroon als mtd-agent/core/database.py voor label/slug.
            for column in ("device_class", "friendly_name"):
                try:
                    conn.execute(f"ALTER TABLE readings ADD COLUMN {column} TEXT")
                except sqlite3.OperationalError:
                    pass  # kolom bestaat al
            conn.commit()

    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self._db_path)
        conn.row_factory = sqlite3.Row
        # WAL laat lezers en schrijvers elkaar niet blokkeren, en de
        # busy_timeout laat een schrijver die toch op een andere schrijver
        # botst even wachten in plaats van meteen "database is locked" te
        # gooien (zag gebeuren tijdens backfill i.c.m. de flush-loop).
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
        """Bulk-variant van store_reading() voor backfill: alle readings in
        één transactie i.p.v. één commit per rij, zodat een backfill van
        duizenden readings de database niet minutenlang bezet houdt terwijl
        de flush-loop er ook bij moet kunnen (zie history_sync.py)."""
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
        """Voor de "Wachtrij"-statussensor (sensor.py) — alleen het aantal,
        niet de rijen zelf, dus geen limit nodig zoals bij unsynced_readings()."""
        with self._connect() as conn:
            row = conn.execute("SELECT COUNT(*) AS n FROM readings WHERE synced = 0").fetchone()
            return row["n"] if row else 0

    def count_unsynced_by_source(self, source: str) -> int:
        """Zelfde als count_unsynced(), maar voor de per-instantie wachtrij-
        sensor (sensor.py) — `source` is de integration_id (bv. "enphase"),
        niet de customer_integration_id, want dat is wat store_reading() al
        opslaat (zie discovery.py/coordinator.py, die source altijd de échte
        integratie-naam meegeven, niet de instantie-id)."""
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
        """Voorkomt onbegrensde groei van het sqlite-bestand: verwijdert
        gesynchroniseerde rijen ouder dan de laatste `keep_last`, aangeroepen
        periodiek naast de flush-cyclus (mtd-agent heeft dit niet nodig omdat
        die database nooit door de gebruiker zelf beheerd wordt, maar de
        HA-configdirectory is zichtbaarder/beheerder-gevoeliger)."""
        with self._connect() as conn:
            conn.execute(
                """DELETE FROM readings WHERE synced = 1 AND id NOT IN (
                       SELECT id FROM readings WHERE synced = 1 ORDER BY id DESC LIMIT ?
                   )""",
                (keep_last,),
            )
            conn.commit()
