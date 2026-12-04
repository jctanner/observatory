import asyncio
from datetime import datetime, timezone

import pytest

from backend.collector.base import CollectionError
from backend.database import get_db
from backend.collector.scheduler import _collection_since, run_collector_cycle
from backend.collector.crud import (
    get_collector_state,
    get_collector_states,
    upsert_collector_state,
)


class _StubCollector:
    """Stub platform collector for scheduler-level tests."""

    def __init__(self, runs=None, error=None):
        self._runs = runs or []
        self._error = error
        self.calls: list[dict] = []

    async def collect_runs(self, db, pipeline, *, since=None, full_scan=False):
        self.calls.append({"since": since, "full_scan": full_scan})
        if self._error is not None:
            raise self._error
        return self._runs


def _stub_collector_factory(monkeypatch, collector):
    """Patch scheduler.get_collector to always return ``collector``."""
    monkeypatch.setattr("backend.collector.scheduler.get_collector", lambda platform: collector)



SAMPLE_PIPELINE = {
    "slug": "test-pipeline",
    "name": "Test Pipeline",
    "description": "A pipeline for collector tests",
    "owner": "qa",
    "repo_url": "https://gitlab.example.com/org/repo",
    "platform": "gitlab",
}


async def _seed_pipeline(client):
    """Create a pipeline via the API and return its id."""
    resp = await client.post("/api/pipelines", json=SAMPLE_PIPELINE)
    assert resp.status_code == 201
    return resp.json()["id"]


@pytest.mark.asyncio
async def test_run_collector_cycle_with_stubs(client, monkeypatch):
    """A successful cycle with a stubbed collector records a healthy state."""
    await _seed_pipeline(client)
    db = await get_db()
    stub = _StubCollector(runs=[
        {
            "external_id": "run-1",
            "job": "build",
            "status": "success",
            "queued_at": "2026-10-01T10:00:00Z",
            "started_at": "2026-10-01T10:00:00Z",
            "finished_at": "2026-10-01T10:30:00Z",
            "duration_seconds": 1800,
            "ref": "main",
            "web_url": "https://gitlab.example.com/org/repo/-/pipelines/1",
        },
    ])
    _stub_collector_factory(monkeypatch, stub)

    await run_collector_cycle(db)

    states = await get_collector_states(db)
    assert len(states) == 1
    assert states[0]["pipeline_slug"] == "test-pipeline"
    assert states[0]["consecutive_failures"] == 0
    assert states[0]["last_error"] is None
    assert states[0]["last_collected_at"] is not None

    cursor = await db.execute("SELECT COUNT(*) FROM pipeline_runs")
    assert (await cursor.fetchone())[0] == 1


@pytest.mark.asyncio
async def test_run_collector_cycle_empty_db(client):
    """run_collector_cycle should handle an empty pipelines table gracefully."""
    db = await get_db()
    await run_collector_cycle(db)
    # No pipelines means no collector_state rows
    states = await get_collector_states(db)
    assert states == []


def test_collection_since_uses_overlap_window():
    result = _collection_since({"last_collected_at": "2026-06-01T12:34:00Z"})

    assert result == datetime(2026, 6, 1, 12, 29, tzinfo=timezone.utc)


@pytest.mark.asyncio
async def test_collector_status_endpoint(client):
    """GET /api/collector/status should return a list."""
    resp = await client.get("/api/collector/status")
    assert resp.status_code == 200
    assert isinstance(resp.json(), list)


@pytest.mark.asyncio
async def test_collector_status_with_pipeline(client):
    """GET /api/collector/status returns state after a cycle."""
    await _seed_pipeline(client)
    db = await get_db()
    await run_collector_cycle(db)

    resp = await client.get("/api/collector/status")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data) == 1
    assert data[0]["pipeline_slug"] == "test-pipeline"


@pytest.mark.asyncio
async def test_collector_run_endpoint(client):
    """POST /api/collector/run should return 202."""
    resp = await client.post("/api/collector/run")
    assert resp.status_code == 202
    body = resp.json()
    assert "detail" in body


@pytest.mark.asyncio
async def test_full_collector_run_endpoint(client, monkeypatch):
    """POST /api/collector/run/full should return 202."""
    full_scan_values = []

    async def run_full_scan(db, *, full_scan=False):
        full_scan_values.append(full_scan)

    monkeypatch.setattr("backend.routers.collector.run_collector_cycle", run_full_scan)
    resp = await client.post("/api/collector/run/full")
    await asyncio.sleep(0)

    assert resp.status_code == 202
    assert resp.json()["detail"] == "Full collector scan triggered"
    assert full_scan_values == [True]


@pytest.mark.asyncio
async def test_upsert_collector_state_create(client):
    """upsert_collector_state should create a new row when none exists."""
    pid = await _seed_pipeline(client)
    db = await get_db()

    await upsert_collector_state(
        db,
        pid,
        last_collected_at="2025-01-01T00:00:00Z",
        consecutive_failures=0,
    )

    state = await get_collector_state(db, pid)
    assert state is not None
    assert state["pipeline_id"] == pid
    assert state["last_collected_at"] == "2025-01-01T00:00:00Z"
    assert state["consecutive_failures"] == 0


@pytest.mark.asyncio
async def test_upsert_collector_state_update(client):
    """upsert_collector_state should update an existing row."""
    pid = await _seed_pipeline(client)
    db = await get_db()

    # Create initial state
    await upsert_collector_state(
        db,
        pid,
        last_collected_at="2025-01-01T00:00:00Z",
        consecutive_failures=0,
    )

    # Update it
    await upsert_collector_state(
        db,
        pid,
        last_collected_at="2025-06-15T12:00:00Z",
        last_error="something went wrong",
        consecutive_failures=3,
    )

    state = await get_collector_state(db, pid)
    assert state is not None
    assert state["last_collected_at"] == "2025-06-15T12:00:00Z"
    assert state["last_error"] == "something went wrong"
    assert state["consecutive_failures"] == 3


# ---------------------------------------------------------------------------
# Failure semantics — silent-failure / checkpoint-advance regression
# (docs/bugs/open/collector-silent-failures-advance-checkpoint.md)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_full_scan_forwards_since_none_and_full_scan_flag(client, monkeypatch):
    """full_scan=True cycles must fetch with since=None and full_scan=True."""
    await _seed_pipeline(client)
    db = await get_db()
    stub = _StubCollector(runs=[])
    _stub_collector_factory(monkeypatch, stub)

    await run_collector_cycle(db, full_scan=True)

    assert stub.calls == [{"since": None, "full_scan": True}]


@pytest.mark.asyncio
async def test_failed_cycle_records_error_and_freezes_checkpoint(client, monkeypatch):
    """A failed cycle records last_error, increments consecutive_failures,
    and does NOT advance last_collected_at."""
    pid = await _seed_pipeline(client)
    db = await get_db()

    # A prior successful cycle established the checkpoint
    checkpoint = "2026-10-01T12:00:00+00:00"
    await upsert_collector_state(
        db, pid, last_collected_at=checkpoint, consecutive_failures=0,
    )

    stub = _StubCollector(error=CollectionError("GitLab API returned 401 — token expired"))
    _stub_collector_factory(monkeypatch, stub)

    await run_collector_cycle(db)

    state = await get_collector_state(db, pid)
    assert state["last_collected_at"] == checkpoint
    assert state["consecutive_failures"] == 1
    assert state["last_error"] is not None
    assert "401" in state["last_error"]


@pytest.mark.asyncio
async def test_consecutive_failures_increment_across_cycles(client, monkeypatch):
    """Repeated failures keep incrementing consecutive_failures."""
    pid = await _seed_pipeline(client)
    db = await get_db()
    stub = _StubCollector(error=CollectionError("boom"))
    _stub_collector_factory(monkeypatch, stub)

    await run_collector_cycle(db)
    await run_collector_cycle(db)
    await run_collector_cycle(db)

    state = await get_collector_state(db, pid)
    assert state["consecutive_failures"] == 3
    assert state["last_collected_at"] is None


@pytest.mark.asyncio
async def test_expired_token_recovery_backfills_gap(client, monkeypatch):
    """Expired-token → recovery → gap backfill.

    After failed cycles the checkpoint must not advance, so the first
    healthy cycle re-fetches from the pre-failure window and the
    previously-missed runs are collected.
    """
    pid = await _seed_pipeline(client)
    db = await get_db()

    checkpoint = "2026-10-20T00:00:00+00:00"
    await upsert_collector_state(
        db, pid, last_collected_at=checkpoint, consecutive_failures=0,
    )

    missed_run = {
        "external_id": "missed-run-1",
        "job": "build",
        "status": "success",
        "queued_at": "2026-10-25T10:00:00Z",
        "started_at": "2026-10-25T10:00:00Z",
        "finished_at": "2026-10-25T10:30:00Z",
        "duration_seconds": 1800,
        "ref": "main",
        "web_url": "https://gitlab.example.com/org/repo/-/pipelines/missed",
    }

    # Simulate an expired token: two failing cycles while the checkpoint
    # stays frozen on the pre-outage value
    failing = _StubCollector(error=CollectionError("HTTP 401 — token expired"))
    _stub_collector_factory(monkeypatch, failing)
    await run_collector_cycle(db)
    await run_collector_cycle(db)

    state = await get_collector_state(db, pid)
    assert state["consecutive_failures"] == 2
    assert state["last_collected_at"] == checkpoint

    # Token fixed: the first healthy cycle must fetch from the frozen
    # checkpoint window (not from "now"), picking up the missed run
    healthy = _StubCollector(runs=[missed_run])
    _stub_collector_factory(monkeypatch, healthy)
    await run_collector_cycle(db)

    assert healthy.calls[0]["since"] == _collection_since(
        {"last_collected_at": checkpoint},
    )

    cursor = await db.execute(
        "SELECT COUNT(*) FROM pipeline_runs WHERE external_id = 'missed-run-1'",
    )
    assert (await cursor.fetchone())[0] == 1

    state = await get_collector_state(db, pid)
    assert state["consecutive_failures"] == 0
    assert state["last_error"] is None
    assert state["last_collected_at"] != checkpoint


@pytest.mark.asyncio
async def test_first_failed_cycle_creates_state_without_checkpoint(client, monkeypatch):
    """A pipeline failing on its very first cycle gets a state row with no
    checkpoint, so recovery does a full-history fetch."""
    pid = await _seed_pipeline(client)
    db = await get_db()
    stub = _StubCollector(error=CollectionError("GitLab token is not configured"))
    _stub_collector_factory(monkeypatch, stub)

    await run_collector_cycle(db)

    state = await get_collector_state(db, pid)
    assert state is not None
    assert state["last_collected_at"] is None
    assert state["consecutive_failures"] == 1

    # Recovery: no checkpoint means since=None (full window)
    healthy = _StubCollector(runs=[])
    _stub_collector_factory(monkeypatch, healthy)
    await run_collector_cycle(db)
    assert healthy.calls[0]["since"] is None
