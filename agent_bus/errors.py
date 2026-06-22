"""Structured error definitions for AgentBus."""

from __future__ import annotations

from typing import Any


class AgentBusError(Exception):
    """Base exception for all AgentBus errors."""

    code: str = "SERVER_ERROR"
    cli_exit_code: int = 5

    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.details:
            result["details"] = self.details
        return result


class ValidationError(AgentBusError):
    """Field value invalid."""

    code = "VALIDATION_ERROR"
    cli_exit_code = 2


class InvalidRequestError(AgentBusError):
    """Malformed JSON or missing required fields."""

    code = "INVALID_REQUEST"
    cli_exit_code = 2


class UnknownCommandError(AgentBusError):
    """Unrecognized command string."""

    code = "UNKNOWN_COMMAND"
    cli_exit_code = 2


class PayloadTooLargeError(AgentBusError):
    """Request exceeds size limits."""

    code = "PAYLOAD_TOO_LARGE"
    cli_exit_code = 2


class VersionMismatchError(AgentBusError):
    """Incompatible protocol version."""

    code = "VERSION_MISMATCH"
    cli_exit_code = 5


class ServerUnavailableError(AgentBusError):
    """Cannot connect to socket."""

    code = "SERVER_UNAVAILABLE"
    cli_exit_code = 3


class StorageError(AgentBusError):
    """Persistence read or write failure."""

    code = "STORAGE_ERROR"
    cli_exit_code = 4


class StorageCorruptionError(StorageError):
    """Corrupt data detected in storage."""

    code = "STORAGE_ERROR"
    cli_exit_code = 4


class TimeoutError(AgentBusError):
    """Wait timed out with no matching event."""

    code = "TIMEOUT"
    cli_exit_code = 1


class ServerAlreadyRunningError(AgentBusError):
    """Another server is already running for this workspace."""

    code = "SERVER_ALREADY_RUNNING"
    cli_exit_code = 3
