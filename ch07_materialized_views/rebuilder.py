"""Projection rebuilding — replay ALL events to reconstruct a view from scratch.

This is the killer feature of event-sourced systems with materialized views:
you can create an entirely new read model at any time by replaying historical
events. No schema migration, no backfill script, no ETL pipeline. Just write
a new projection class and point it at the event store.
"""

from __future__ import annotations

import time

from .projections import EventStore, Projection, StoredEvent


async def rebuild_projection(
    projection: Projection,
    event_store: EventStore,
) -> dict:
    """Replay ALL events from the store into a projection.

    Steps:
      1. Reset the projection (drop + re-create tables)
      2. Load all events from global position 0
      3. Feed each event through the projection's process_event()
      4. Measure wall-clock time

    Returns:
        A dict with rebuild stats: events_replayed, rebuild_time_ms
    """
    await projection.reset()

    t0 = time.monotonic()
    all_events = await event_store.load_all(from_position=0)

    for event in all_events:
        await projection.process_event(event)

    elapsed_ms = (time.monotonic() - t0) * 1000

    return {
        "projection": projection.name,
        "events_replayed": len(all_events),
        "events_processed": projection.events_processed,
        "rebuild_time_ms": round(elapsed_ms, 2),
    }


async def rebuild_all(
    projections: list[Projection],
    event_store: EventStore,
) -> list[dict]:
    """Rebuild multiple projections from the same event store."""
    results = []
    for proj in projections:
        result = await rebuild_projection(proj, event_store)
        results.append(result)
    return results
