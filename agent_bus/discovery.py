"""Socket path discovery for AgentBus clients."""

from __future__ import annotations

from pathlib import Path

from .config import STATE_DIR_NAME, SOCKET_NAME
from .errors import ServerUnavailableError


def discover_socket(start: Path | None = None) -> Path:
    """Walk up from *start* (default: cwd) to find the bus socket.

    Raises ServerUnavailableError if no socket is found.
    """
    current = (start or Path.cwd()).resolve()
    for directory in [current, *current.parents]:
        candidate = directory / STATE_DIR_NAME / SOCKET_NAME
        if candidate.exists():
            return candidate
    raise ServerUnavailableError(
        f"No agent-bus socket found searching from {current}. "
        "Is the bus server running?",
        details={"search_start": str(current)},
    )
