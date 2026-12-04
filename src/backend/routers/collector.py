"""API endpoints for collector status and manual trigger."""

import asyncio
import logging

import aiosqlite
from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse

from backend.database import get_db
from backend.collector.crud import get_collector_states
from backend.collector.scheduler import run_collector_cycle

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/collector", tags=["collector"])

# Strong references keep background cycles from being GC'd mid-run.
_background_cycles: set[asyncio.Task] = set()


async def _run_cycle_logged(full_scan: bool) -> None:
    """Run a collector cycle, surfacing otherwise-swallowed task exceptions."""
    try:
        db = await get_db()
        await run_collector_cycle(db, full_scan=full_scan)
    except Exception:
        logger.exception(
            "Background collector cycle failed (full_scan=%s)", full_scan,
        )


def _spawn_cycle(full_scan: bool) -> None:
    task = asyncio.create_task(_run_cycle_logged(full_scan))
    _background_cycles.add(task)
    task.add_done_callback(_background_cycles.discard)


@router.get("/status")
async def collector_status(db: aiosqlite.Connection = Depends(get_db)):
    """Return collector states for all pipelines."""
    states = await get_collector_states(db)
    return states


@router.post("/run")
async def trigger_collector_run():
    """Trigger a one-off collector cycle in the background. Returns 202 immediately."""
    _spawn_cycle(full_scan=False)
    return JSONResponse(
        status_code=202,
        content={"detail": "Collector cycle triggered"},
    )


@router.post("/run/full")
async def trigger_full_collector_run():
    """Trigger a one-off collector cycle that scans available run history."""
    _spawn_cycle(full_scan=True)
    return JSONResponse(
        status_code=202,
        content={"detail": "Full collector scan triggered"},
    )
