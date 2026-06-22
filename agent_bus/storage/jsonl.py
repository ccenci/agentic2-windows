"""JSONL storage backend implementation."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

from ..core.events import Event
from ..errors import StorageCorruptionError, StorageError
from .base import StorageBackend

logger = logging.getLogger("agent-bus.storage")


class JsonlStorage(StorageBackend):
    """Append-only JSONL file storage.

    Each scope maps to one .jsonl file under the storage directory.
    """

    def __init__(self, storage_dir: Path, *, fsync: bool = False) -> None:
        self._dir = storage_dir
        self._fsync = fsync
        self._dir.mkdir(parents=True, exist_ok=True)
        # Set restrictive permissions
        try:
            os.chmod(self._dir, 0o700)
        except OSError:
            pass

    def _scope_path(self, scope: str) -> Path:
        return self._dir / f"{scope}.jsonl"

    def append(self, scope: str, event: Event) -> None:
        """Persist one event via atomic O_APPEND write."""
        path = self._scope_path(scope)
        line = event.to_json_line() + "\n"
        try:
            fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            try:
                os.write(fd, line.encode("utf-8"))
                if self._fsync:
                    os.fsync(fd)
                else:
                    # Flush to OS buffers at minimum
                    pass  # O_APPEND + write is sufficient for process-crash safety
            finally:
                os.close(fd)
        except OSError as exc:
            raise StorageError(
                f"Failed to write event to {path}: {exc}",
                details={"scope": scope, "path": str(path)},
            ) from exc

    def load_scope(self, scope: str) -> list[Event]:
        """Load all events from a scope's JSONL file."""
        path = self._scope_path(scope)
        if not path.exists():
            return []

        events: list[Event] = []
        try:
            with open(path, "r", encoding="utf-8") as fh:
                content = fh.read()
        except OSError as exc:
            raise StorageError(
                f"Failed to read {path}: {exc}",
                details={"scope": scope, "path": str(path)},
            ) from exc

        lines = content.split("\n")

        # Handle partial write: if last line doesn't end with newline
        if content and not content.endswith("\n"):
            partial_line = lines[-1]
            logger.warning(
                "Partial write detected in %s: truncating incomplete final line: %s",
                path,
                partial_line[:200],
            )
            # Truncate the file to remove incomplete line
            valid_content = "\n".join(lines[:-1])
            if valid_content:
                valid_content += "\n"
            try:
                with open(path, "w", encoding="utf-8") as fh:
                    fh.write(valid_content)
            except OSError as exc:
                raise StorageError(
                    f"Failed to repair partial write in {path}: {exc}",
                    details={"scope": scope},
                ) from exc
            lines = lines[:-1]

        for line_num, line in enumerate(lines, start=1):
            if not line.strip():
                continue
            try:
                data = json.loads(line)
            except json.JSONDecodeError as exc:
                raise StorageCorruptionError(
                    f"Invalid JSON at {path} line {line_num}: {exc}",
                    details={
                        "scope": scope,
                        "path": str(path),
                        "line_number": line_num,
                        "content": line[:200],
                    },
                ) from exc

            # Validate required fields
            required = {"schema_version", "scope", "seq", "timestamp", "type", "source", "interrupt"}
            missing = required - set(data.keys())
            if missing:
                raise StorageCorruptionError(
                    f"Missing required fields at {path} line {line_num}: {missing}",
                    details={
                        "scope": scope,
                        "path": str(path),
                        "line_number": line_num,
                        "missing_fields": sorted(missing),
                    },
                )

            try:
                event = Event.model_validate(data)
            except Exception as exc:
                raise StorageCorruptionError(
                    f"Invalid event data at {path} line {line_num}: {exc}",
                    details={"scope": scope, "path": str(path), "line_number": line_num},
                ) from exc

            events.append(event)

        return events

    def list_scopes(self) -> list[str]:
        """Return all scope names from .jsonl files in the storage directory."""
        scopes = []
        if not self._dir.exists():
            return scopes
        for path in sorted(self._dir.glob("*.jsonl")):
            scopes.append(path.stem)
        return scopes

    def scope_exists(self, scope: str) -> bool:
        """Check if a scope file exists."""
        return self._scope_path(scope).exists()

    def get_max_seq(self, scope: str) -> int:
        """Return highest seq in a scope, or 0 if empty/non-existent."""
        events = self.load_scope(scope)
        if not events:
            return 0
        return max(e.seq for e in events)

    def close(self) -> None:
        """No persistent resources to release for JSONL storage."""
        pass
