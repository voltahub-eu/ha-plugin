"""ReadingQueue is pure sqlite and needs no HA runtime — directly testable
without a hass fixture."""
from custom_components.voltahub.queue import ReadingQueue


def _make_queue(tmp_path):
    return ReadingQueue(str(tmp_path / "readings.db"))


def test_store_and_count_unsynced(tmp_path):
    q = _make_queue(tmp_path)
    assert q.count_unsynced() == 0

    q.store_reading("dev1", "power", 1.5, "kWh", "consumption", "homewizard_p1", "2026-01-01T00:00:00Z")
    q.store_reading("dev1", "power", 2.0, "kWh", "consumption", "homewizard_p1", "2026-01-01T00:01:00Z")

    assert q.count_unsynced() == 2
    assert q.count_unsynced_by_source("homewizard_p1") == 2
    assert q.count_unsynced_by_source("enphase") == 0


def test_mark_synced_removes_from_unsynced_count(tmp_path):
    q = _make_queue(tmp_path)
    q.store_reading("dev1", "power", 1.5, "kWh", "consumption", "homewizard_p1", "2026-01-01T00:00:00Z")
    rows = q.unsynced_readings()
    assert len(rows) == 1

    q.mark_synced([rows[0]["id"]])
    assert q.count_unsynced() == 0


def test_mark_synced_with_empty_list_is_noop(tmp_path):
    q = _make_queue(tmp_path)
    q.store_reading("dev1", "power", 1.5, "kWh", "consumption", "homewizard_p1", "2026-01-01T00:00:00Z")
    q.mark_synced([])
    assert q.count_unsynced() == 1


def test_store_readings_bulk(tmp_path):
    q = _make_queue(tmp_path)
    rows = [
        ("dev1", "power", 1.0, "kWh", "consumption", "homewizard_p1", "2026-01-01T00:00:00Z", None, None),
        ("dev1", "power", 2.0, "kWh", "consumption", "homewizard_p1", "2026-01-01T00:01:00Z", None, None),
    ]
    q.store_readings(rows)
    assert q.count_unsynced() == 2


def test_store_readings_bulk_empty_list_is_noop(tmp_path):
    q = _make_queue(tmp_path)
    q.store_readings([])
    assert q.count_unsynced() == 0


def test_unsynced_readings_respects_limit(tmp_path):
    q = _make_queue(tmp_path)
    for i in range(5):
        q.store_reading("dev1", "power", float(i), "kWh", "consumption", "homewizard_p1", f"2026-01-01T00:0{i}:00Z")
    assert len(q.unsynced_readings(limit=3)) == 3
    assert len(q.unsynced_readings(limit=10)) == 5


def test_purge_synced_keeps_last_n(tmp_path):
    q = _make_queue(tmp_path)
    ids = []
    for i in range(10):
        q.store_reading("dev1", "power", float(i), "kWh", "consumption", "homewizard_p1", f"2026-01-01T00:{i:02d}:00Z")
    ids = [r["id"] for r in q.unsynced_readings(limit=10)]
    q.mark_synced(ids)

    q.purge_synced(keep_last=3)

    with q._connect() as conn:
        remaining = conn.execute("SELECT COUNT(*) AS n FROM readings").fetchone()["n"]
    assert remaining == 3
