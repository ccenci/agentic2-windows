"""Configuration and defaults for AgentBus."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROTOCOL_VERSION = 1
SCHEMA_VERSION = 1

# Size limits
MAX_REQUEST_LINE = 1_179_648  # ~1.125 MB
MAX_EVENT_BODY = 1_048_576  # 1 MB
MAX_METADATA_JSON = 65_536  # 64 KB
MAX_SCOPE_NAME = 249
MAX_IDENTITY_LENGTH = 256
MAX_TYPE_LENGTH = 128
MAX_IDEMPOTENCY_KEY = 128

# State directory name
STATE_DIR_NAME = ".agent-bus"
SOCKET_NAME = "bus.sock"
LOCK_NAME = "bus.lock"
SCOPES_DIR_NAME = "scopes"


@dataclass
class Config:
    """Runtime configuration for the AgentBus server."""

    workspace: Path = field(default_factory=Path.cwd)
    socket_path: Path | None = None
    storage_path: Path | None = None
    log_level: str = "info"
    fsync: bool = False

    @property
    def state_dir(self) -> Path:
        return self.workspace / STATE_DIR_NAME

    @property
    def effective_socket_path(self) -> Path:
        if self.socket_path:
            return self.socket_path
        return self.state_dir / SOCKET_NAME

    @property
    def effective_storage_path(self) -> Path:
        if self.storage_path:
            return self.storage_path
        return self.state_dir / SCOPES_DIR_NAME

    @property
    def lock_path(self) -> Path:
        return self.state_dir / LOCK_NAME

    @classmethod
    def from_env_and_args(
        cls,
        workspace: Path | None = None,
        socket_path: Path | None = None,
        storage_path: Path | None = None,
        log_level: str | None = None,
        fsync: bool = False,
    ) -> Config:
        """Create config with precedence: args > env > defaults."""
        effective_workspace = (
            workspace
            or _env_path("AGENTBUS_WORKSPACE")
            or Path.cwd()
        ).resolve()

        effective_socket = (
            socket_path
            or _env_path("AGENTBUS_SOCKET")
        )

        effective_storage = (
            storage_path
            or _env_path("AGENTBUS_STORAGE")
        )

        effective_log_level = (
            log_level
            or os.environ.get("AGENTBUS_LOG_LEVEL")
            or "info"
        )

        return cls(
            workspace=effective_workspace,
            socket_path=effective_socket,
            storage_path=effective_storage,
            log_level=effective_log_level,
            fsync=fsync,
        )


def _env_path(var: str) -> Path | None:
    val = os.environ.get(var)
    return Path(val) if val else None
