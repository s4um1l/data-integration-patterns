"""Event upcasters — transform old events to the current schema on read.

Upcasters are pure functions: given a payload at version N they return a
new payload at version N+1. An UpcasterChain composes them so that a v1
event can be transparently read as v3.

The event store itself is never mutated. Evolution happens at read time.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from ch05_event_sourcing.event_store import EventStore, StoredEvent


# ── Base upcaster ───────────────────────────────────────────────────


@dataclass
class EventUpcaster:
    """Transform an event from one version to the next."""

    from_version: int
    to_version: int

    def upcast(self, payload: dict) -> dict:
        """Return a new payload dict transformed to the next version."""
        raise NotImplementedError


# ── Concrete upcasters ──────────────────────────────────────────────


class OrderPlacedV1ToV2(EventUpcaster):
    """Add delivery_fee_cents and currency fields."""

    def __init__(self) -> None:
        super().__init__(from_version=1, to_version=2)

    def upcast(self, payload: dict) -> dict:
        out = dict(payload)
        out["delivery_fee_cents"] = 0
        out["currency"] = "USD"
        out["schema_version"] = 2
        return out


class OrderPlacedV2ToV3(EventUpcaster):
    """Rename total_cents -> subtotal_cents, add total_with_fee_cents."""

    def __init__(self) -> None:
        super().__init__(from_version=2, to_version=3)

    def upcast(self, payload: dict) -> dict:
        out = dict(payload)
        subtotal = out.pop("total_cents", 0)
        out["subtotal_cents"] = subtotal
        out["total_with_fee_cents"] = subtotal + out.get("delivery_fee_cents", 0)
        out["schema_version"] = 3
        return out


# ── Upcaster chain ──────────────────────────────────────────────────


class UpcasterChain:
    """Chains multiple upcasters to bring any version to the latest."""

    def __init__(self, upcasters: list[EventUpcaster]) -> None:
        # Sort by from_version so chain is always in order
        self._upcasters = sorted(upcasters, key=lambda u: u.from_version)
        self._by_from: dict[int, EventUpcaster] = {
            u.from_version: u for u in self._upcasters
        }
        if self._upcasters:
            self._latest = max(u.to_version for u in self._upcasters)
        else:
            self._latest = 1

    @property
    def latest_version(self) -> int:
        return self._latest

    def upcast_to_latest(self, payload: dict, from_version: int) -> dict:
        """Chain through upcasters from from_version to latest.

        Returns the payload unchanged if already at latest version.
        Raises ValueError for unknown versions.
        """
        if from_version == self._latest:
            return payload

        if from_version > self._latest:
            raise ValueError(
                f"Event version {from_version} is newer than latest "
                f"known version {self._latest}"
            )

        if from_version < 1:
            raise ValueError(f"Invalid version: {from_version}")

        current = dict(payload)
        version = from_version

        while version < self._latest:
            upcaster = self._by_from.get(version)
            if upcaster is None:
                raise ValueError(
                    f"No upcaster registered for version {version} -> {version + 1}"
                )
            current = upcaster.upcast(current)
            version = upcaster.to_version

        return current


# ── Upcasting event store wrapper ───────────────────────────────────


class UpcastingEventStore:
    """Wraps an EventStore and upcasts events to the latest schema on read."""

    def __init__(self, store: EventStore, chain: UpcasterChain) -> None:
        self._store = store
        self._chain = chain
        self.events_upcasted_count = 0
        self.upcasting_chain_hops_total = 0

    async def append(
        self,
        stream_id: str,
        expected_version: int,
        events: list[dict],
    ) -> int:
        """Delegate to underlying store."""
        return await self._store.append(stream_id, expected_version, events)

    async def load_stream(self, stream_id: str) -> list[StoredEvent]:
        """Load and upcast all events in a stream."""
        events = await self._store.load_stream(stream_id)
        return [self._upcast_event(e) for e in events]

    async def load_all(self, from_position: int = 0) -> list[StoredEvent]:
        """Load and upcast all events across streams."""
        events = await self._store.load_all(from_position)
        return [self._upcast_event(e) for e in events]

    def _upcast_event(self, event: StoredEvent) -> StoredEvent:
        """Upcast a single event's payload if needed."""
        payload = event.payload
        from_version = payload.get("schema_version", 1)
        latest = self._chain.latest_version

        if from_version < latest:
            hops = latest - from_version
            payload = self._chain.upcast_to_latest(payload, from_version)
            self.events_upcasted_count += 1
            self.upcasting_chain_hops_total += hops

        return StoredEvent(
            global_position=event.global_position,
            stream_id=event.stream_id,
            version=event.version,
            event_type=event.event_type,
            payload=payload,
            timestamp=event.timestamp,
        )

    async def stream_version(self, stream_id: str) -> int:
        return await self._store.stream_version(stream_id)

    async def event_count(self) -> int:
        return await self._store.event_count()

    async def close(self) -> None:
        await self._store.close()


def build_default_chain() -> UpcasterChain:
    """Build the default OrderPlaced upcaster chain (v1 -> v2 -> v3)."""
    return UpcasterChain([
        OrderPlacedV1ToV2(),
        OrderPlacedV2ToV3(),
    ])
