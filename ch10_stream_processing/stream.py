"""EventStream abstraction — composable async iterator over DomainEvents.

Provides functional stream operations (map, filter, merge) that mirror what
Kafka Streams and Flink offer, implemented as async generators in pure Python.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Awaitable
from typing import TypeVar

from fooddash.domain import DomainEvent

T = TypeVar("T")


class EventStream:
    """Wraps an async generator of DomainEvent with composable operators.

    Usage::

        stream = EventStream(my_async_generator())
        filtered = stream.filter(lambda e: e.event_type == EventType.ORDER_PLACED)
        mapped = filtered.map(lambda e: enrich(e))

        async for event in mapped:
            process(event)
    """

    def __init__(self, source: AsyncIterator[DomainEvent]) -> None:
        self._source = source

    def __aiter__(self) -> AsyncIterator[DomainEvent]:
        return self._source.__aiter__()

    async def __anext__(self) -> DomainEvent:
        return await self._source.__anext__()

    def map(self, fn: Callable[[DomainEvent], DomainEvent]) -> EventStream:
        """Transform each event through fn."""

        async def _mapped() -> AsyncIterator[DomainEvent]:
            async for event in self._source:
                yield fn(event)

        return EventStream(_mapped())

    def filter(self, predicate: Callable[[DomainEvent], bool]) -> EventStream:
        """Keep only events where predicate returns True."""

        async def _filtered() -> AsyncIterator[DomainEvent]:
            async for event in self._source:
                if predicate(event):
                    yield event

        return EventStream(_filtered())

    def merge(self, other: EventStream) -> EventStream:
        """Merge two streams into one, interleaving events as they arrive.

        Uses an asyncio.Queue so both sources can push concurrently.
        The merged stream ends when both sources are exhausted.
        """

        async def _merged() -> AsyncIterator[DomainEvent]:
            queue: asyncio.Queue[DomainEvent | None] = asyncio.Queue()
            done_count = 0
            sentinel = object()

            async def _drain(src: AsyncIterator[DomainEvent]) -> None:
                async for event in src:
                    await queue.put(event)
                await queue.put(None)  # signal this source is done

            task_a = asyncio.create_task(_drain(self._source))
            task_b = asyncio.create_task(_drain(other._source))

            finished = 0
            while finished < 2:
                item = await queue.get()
                if item is None:
                    finished += 1
                else:
                    yield item

            # Ensure tasks are cleaned up
            await task_a
            await task_b

        return EventStream(_merged())

    async def collect(self) -> list[DomainEvent]:
        """Drain the stream into a list (useful for testing)."""
        results: list[DomainEvent] = []
        async for event in self._source:
            results.append(event)
        return results


async def events_from_list(events: list[DomainEvent]) -> AsyncIterator[DomainEvent]:
    """Create an async iterator from a plain list of events."""
    for event in events:
        yield event


async def events_with_delay(
    events: list[DomainEvent], delay: float = 0.0
) -> AsyncIterator[DomainEvent]:
    """Yield events with an optional delay between each (simulates real-time arrival)."""
    for event in events:
        if delay > 0:
            await asyncio.sleep(delay)
        yield event
