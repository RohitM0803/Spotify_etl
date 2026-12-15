from datetime import datetime, timezone
from uuid import uuid4

import psycopg
import pytest

from spotify_pipeline import warehouse
from spotify_pipeline.warehouse import WarehouseError, load_silver


class FakeCursor:
    def __init__(self, database):
        self.database = database
        self.rowcount = 0
        self._one = None

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def execute(self, statement, params=None):
        sql = " ".join(statement.split())
        self.database.statements.append(sql)
        if sql.startswith("INSERT INTO silver.plays"):
            key = (params[0], params[1])
            if key in self.database.plays:
                self.rowcount = 0
            else:
                self.database.plays[key] = params[-1]
                self.rowcount = 1
        elif sql.startswith("SELECT COUNT(*) FROM silver.plays WHERE source_run_id"):
            self._one = (sum(1 for run_id in self.database.plays.values() if str(run_id) == str(params[0])),)
        elif sql.startswith("INSERT INTO silver.ingestion_audit"):
            self.database.audit[str(params[0])] = params
            self.rowcount = 1
        elif sql.startswith("SELECT source_count, valid_count"):
            self._one = self.database.audit.get(str(params[0]))
        elif sql.startswith("UPDATE silver.ingestion_audit"):
            self.rowcount = 1
        else:
            self.rowcount = 0
        return self

    def fetchone(self):
        return self._one


class FakeConnection:
    def __init__(self, database):
        self.database = database
        self.committed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, _exc, _tb):
        self.committed = exc_type is None
        self.database.transactions.append(self.committed)
        return False

    def cursor(self):
        return FakeCursor(self.database)


class FakeDatabase:
    def __init__(self):
        self.plays = {}
        self.audit = {}
        self.statements = []
        self.transactions = []


def _record(played_at="2026-12-15T10:00:00+00:00", track_id="track-1"):
    return {
        "played_at": played_at,
        "track_id": track_id,
        "track_name": "Synthetic Song",
        "album_id": "album-1",
        "album_name": "Synthetic Album",
        "duration_ms": 123000,
        "artist_ids": ["artist-1"],
        "artist_names": ["Synthetic Artist"],
        "context_type": None,
        "context_uri": None,
    }


def _install_fake_connection(monkeypatch, database):
    monkeypatch.setattr(warehouse.psycopg, "connect", lambda *_args, **_kwargs: FakeConnection(database))


def test_load_is_idempotent_across_runs(monkeypatch):
    database = FakeDatabase()
    _install_fake_connection(monkeypatch, database)
    watermark = datetime(2026, 12, 15, 9, tzinfo=timezone.utc)

    first = load_silver(
        dsn="postgresql://test", run_id=str(uuid4()), watermark=watermark,
        valid_records=[_record()], rejected_count=0, source_count=1,
    )
    second = load_silver(
        dsn="postgresql://test", run_id=str(uuid4()), watermark=watermark,
        valid_records=[_record()], rejected_count=0, source_count=1,
    )

    assert first.inserted_count == 1
    assert second.inserted_count == 0
    assert len(database.plays) == 1
    assert "ON CONFLICT (played_at, track_id) DO NOTHING" in " ".join(database.statements)
    assert database.transactions == [True, True]


def test_count_mismatch_fails_before_opening_transaction(monkeypatch):
    database = FakeDatabase()
    _install_fake_connection(monkeypatch, database)
    with pytest.raises(ValueError, match="source_count"):
        load_silver(
            dsn="postgresql://test", run_id=str(uuid4()),
            watermark=datetime(2026, 1, 1, tzinfo=timezone.utc),
            valid_records=[_record()], rejected_count=1, source_count=5,
        )
    assert database.transactions == []


def test_connection_failure_is_reported_without_swallowing(monkeypatch):
    def fail_connect(*_args, **_kwargs):
        raise psycopg.OperationalError("offline")

    monkeypatch.setattr(warehouse.psycopg, "connect", fail_connect)
    with pytest.raises(WarehouseError, match="rolled back"):
        load_silver(
            dsn="postgresql://test", run_id=str(uuid4()),
            watermark=datetime(2026, 1, 1, tzinfo=timezone.utc),
            valid_records=[_record()], rejected_count=0, source_count=1,
        )
