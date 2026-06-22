"""Per-scope event log with waiter support."""

from __future__ import annotations

import asyncio
from typing import Any

from .events import Event, now_timestamp, validate_emit_fields, validate_scope
from ..config import SCHEMA_VERSION
from ..storage.base import StorageBackend


class Waiter:
    """Represents a blocked wait request."""

    def __init__(
        self,
        after: int,
        types: list[str] | None,
        source: str | None,
        dest: str | None,
        future: asyncio.Future[Event],
        in_reply_to: int | list[int] | None = None,
    ) -> None:
        self.after = after
        self.types = types
        self.source = source
        self.dest = dest
        self.in_reply_to = in_reply_to
        self.future = future

    def matches(self, event: Event) -> bool:
        """Check if the event satisfies this waiter's filters."""
        if event.seq <= self.after:
            return False
        # Interrupts bypass type/source/dest filters but still respect cursor
        if event.interrupt:
            return True
        return event.matches_filter(
            types=self.types,
            source=self.source,
            dest=self.dest,
            in_reply_to=self.in_reply_to,
        )


class EventLog:
    """Per-scope event log with in-memory state and waiter notification."""

    def __init__(self, scope: str, storage: StorageBackend) -> None:
        validate_scope(scope)
        self._scope = scope
        self._storage = storage
        self._events: list[Event] = []
        self._seq: int = 0
        self._waiters: list[Waiter] = []
        self._subscribers: list[asyncio.Queue[Event]] = []
        self._idempotency_index: dict[str, Event] = {}
        self._lock = asyncio.Lock()

    @property
    def scope(self) -> str:
        return self._scope

    @property
    def event_count(self) -> int:
        return len(self._events)

    @property
    def last_seq(self) -> int:
        return self._seq

    async def load(self) -> None:
        """Load events from storage."""
        events = await asyncio.get_event_loop().run_in_executor(
            None, self._storage.load_scope, self._scope
        )
        self._events = events
        if events:
            self._seq = max(e.seq for e in events)
        # Rebuild the idempotency index so dedup survives restarts.
        self._idempotency_index = {
            e.idempotency_key: e for e in events if e.idempotency_key is not None
        }

    async def emit(
        self,
        *,
        type: str,
        source: str,
        dest: str | None = None,
        body: str | None = None,
        interrupt: bool = False,
        metadata: dict[str, Any] | None = None,
        in_reply_to: int | None = None,
        idempotency_key: str | None = None,
    ) -> Event:
        """Create and persist a new event, then wake matching waiters.

        If idempotency_key is set and an event with that key already exists in
        this scope, the original event is returned and nothing new is stored.
        """
        validate_emit_fields(type, source, dest, body, metadata, in_reply_to, idempotency_key)

        async with self._lock:
            if idempotency_key is not None:
                existing = self._idempotency_index.get(idempotency_key)
                if existing is not None:
                    return existing
            if in_reply_to is not None and in_reply_to > self._seq:
                from ..errors import ValidationError

                raise ValidationError(
                    f"in_reply_to references seq {in_reply_to} which does not exist "
                    f"in scope '{self._scope}'.",
                    details={
                        "field": "in_reply_to",
                        "value": in_reply_to,
                        "scope": self._scope,
                        "last_seq": self._seq,
                    },
                )
            self._seq += 1
            event = Event(
                schema_version=SCHEMA_VERSION,
                scope=self._scope,
                seq=self._seq,
                timestamp=now_timestamp(),
                type=type,
                source=source,
                dest=dest,
                body=body,
                interrupt=interrupt,
                metadata=metadata,
                in_reply_to=in_reply_to,
                idempotency_key=idempotency_key,
            )
            # Persist before acknowledging
            await asyncio.get_event_loop().run_in_executor(
                None, self._storage.append, self._scope, event
            )
            self._events.append(event)
            if idempotency_key is not None:
                self._idempotency_index[idempotency_key] = event
            # Push to live tail subscribers (in seq order, under the lock so the
            # backlog snapshot taken in subscribe() never overlaps or gaps).
            for queue in self._subscribers:
                queue.put_nowait(event)

        # Wake matching waiters outside the lock
        self._notify_waiters(event)
        return event

    def read(
        self,
        *,
        after: int = 0,
        types: list[str] | None = None,
        source: str | None = None,
        dest: str | None = None,
        in_reply_to: int | list[int] | None = None,
    ) -> list[Event]:
        """Return events matching filters (non-blocking).

        Includes interrupt events that pass the cursor check, regardless of
        type/source/dest filters (same behavior as wait).
        """
        results = []
        for e in self._events:
            if e.seq <= after:
                continue
            # Interrupts always included (matching wait semantics)
            if e.interrupt:
                results.append(e)
            elif e.matches_filter(
                types=types, source=source, dest=dest, in_reply_to=in_reply_to
            ):
                results.append(e)
        return results

    async def wait(
        self,
        *,
        after: int = 0,
        types: list[str] | None = None,
        source: str | None = None,
        dest: str | None = None,
        in_reply_to: int | list[int] | None = None,
        timeout: float | None = None,
    ) -> Event | None:
        """Block until a matching event arrives or timeout expires.

        Returns immediately if a matching event already exists after the cursor.
        Returns None on timeout.
        """
        # Check existing events first
        for e in self._events:
            if e.seq <= after:
                continue
            if e.interrupt or e.matches_filter(
                types=types, source=source, dest=dest, in_reply_to=in_reply_to
            ):
                return e

        # Register a waiter
        loop = asyncio.get_event_loop()
        future: asyncio.Future[Event] = loop.create_future()
        waiter = Waiter(
            after=after,
            types=types,
            source=source,
            dest=dest,
            future=future,
            in_reply_to=in_reply_to,
        )
        self._waiters.append(waiter)

        try:
            if timeout is not None:
                result = await asyncio.wait_for(future, timeout=timeout)
            else:
                result = await future
            return result
        except asyncio.TimeoutError:
            return None
        except asyncio.CancelledError:
            return None
        finally:
            if waiter in self._waiters:
                self._waiters.remove(waiter)

    def _notify_waiters(self, event: Event) -> None:
        """Wake all waiters that match the new event."""
        to_remove = []
        for waiter in self._waiters:
            if waiter.future.done():
                to_remove.append(waiter)
                continue
            if waiter.matches(event):
                waiter.future.set_result(event)
                to_remove.append(waiter)
        for w in to_remove:
            if w in self._waiters:
                self._waiters.remove(w)

    async def subscribe(
        self, after: int | None = None
    ) -> tuple[int, list[Event], asyncio.Queue[Event]]:
        """Register a live subscriber for streaming (tail).

        Returns ``(effective_after, backlog, queue)`` where ``backlog`` is every
        event already stored with ``seq > effective_after`` and ``queue`` receives
        each event emitted after this call, in seq order. When ``after`` is None,
        ``effective_after`` is the current log head, so only new events stream.

        Registration and the backlog snapshot happen atomically under the log
        lock, so no event is missed or duplicated relative to the backlog.
        """
        queue: asyncio.Queue[Event] = asyncio.Queue()
        async with self._lock:
            effective_after = self._seq if after is None else after
            backlog = [e for e in self._events if e.seq > effective_after]
            self._subscribers.append(queue)
        return effective_after, backlog, queue

    def unsubscribe(self, queue: asyncio.Queue[Event]) -> None:
        """Remove a previously registered live subscriber."""
        if queue in self._subscribers:
            self._subscribers.remove(queue)
