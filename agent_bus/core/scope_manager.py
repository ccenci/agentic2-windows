"""Scope manager — manages all scopes and their event logs."""

from __future__ import annotations

import asyncio

from .event_log import EventLog
from .events import validate_scope
from ..storage.base import StorageBackend


class ScopeManager:
    """Manages scope lifecycle and provides access to event logs."""

    def __init__(self, storage: StorageBackend) -> None:
        self._storage = storage
        self._logs: dict[str, EventLog] = {}
        self._lock = asyncio.Lock()

    async def initialize(self) -> None:
        """Load all known scopes from storage on startup."""
        scopes = await asyncio.get_event_loop().run_in_executor(
            None, self._storage.list_scopes
        )
        for scope_name in scopes:
            log = EventLog(scope_name, self._storage)
            await log.load()
            self._logs[scope_name] = log

    async def get_or_create(self, scope: str) -> EventLog:
        """Get existing scope log or create a new one."""
        validate_scope(scope)
        if scope in self._logs:
            return self._logs[scope]

        async with self._lock:
            # Double-check after acquiring lock
            if scope in self._logs:
                return self._logs[scope]
            log = EventLog(scope, self._storage)
            self._logs[scope] = log
            return log

    def list_scopes(self) -> list[dict[str, object]]:
        """Return scope info for all known scopes."""
        return [
            {
                "name": name,
                "event_count": log.event_count,
                "last_seq": log.last_seq,
            }
            for name, log in sorted(self._logs.items())
        ]

    @property
    def scope_names(self) -> list[str]:
        return sorted(self._logs.keys())
