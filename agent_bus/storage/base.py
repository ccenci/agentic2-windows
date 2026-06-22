"""Abstract storage backend interface."""

from __future__ import annotations

from abc import ABC, abstractmethod

from ..core.events import Event


class StorageBackend(ABC):
    """Abstract interface for event persistence."""

    @abstractmethod
    def append(self, scope: str, event: Event) -> None:
        """Persist one event. Must be written and flushed before returning."""

    @abstractmethod
    def load_scope(self, scope: str) -> list[Event]:
        """Load all events for a scope in seq order. Raises StorageError on corrupt data."""

    @abstractmethod
    def list_scopes(self) -> list[str]:
        """Return all scope names that have persisted data."""

    @abstractmethod
    def scope_exists(self, scope: str) -> bool:
        """Check if a scope has persisted data."""

    @abstractmethod
    def get_max_seq(self, scope: str) -> int:
        """Return the highest seq in a scope, or 0 if empty."""

    @abstractmethod
    def close(self) -> None:
        """Release any resources."""
