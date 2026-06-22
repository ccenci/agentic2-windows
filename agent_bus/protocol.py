"""Protocol layer — request parsing, validation, and response framing."""

from __future__ import annotations

import json
import logging
from typing import Any

from .config import MAX_REQUEST_LINE, PROTOCOL_VERSION
from .core.events import validate_scope
from .core.scope_manager import ScopeManager
from .errors import (
    AgentBusError,
    InvalidRequestError,
    PayloadTooLargeError,
    UnknownCommandError,
    VersionMismatchError,
)
from .errors import TimeoutError as BusTimeoutError

logger = logging.getLogger("agent-bus.protocol")


def success_response(data: dict[str, Any] | None = None) -> dict[str, Any]:
    """Build a success response envelope."""
    resp: dict[str, Any] = {"ok": True, "version": PROTOCOL_VERSION}
    if data:
        resp.update(data)
    return resp


def error_response(error: AgentBusError) -> dict[str, Any]:
    """Build an error response envelope."""
    return {
        "ok": False,
        "version": PROTOCOL_VERSION,
        "error": error.to_dict(),
    }


def parse_request(raw: bytes) -> dict[str, Any]:
    """Parse and validate a raw request line.

    Raises InvalidRequestError or PayloadTooLargeError.
    """
    if len(raw) > MAX_REQUEST_LINE:
        raise PayloadTooLargeError(
            f"Request exceeds maximum size of {MAX_REQUEST_LINE} bytes.",
            details={"max_bytes": MAX_REQUEST_LINE, "actual_bytes": len(raw)},
        )

    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise InvalidRequestError(f"Invalid JSON: {exc}") from exc

    if not isinstance(data, dict):
        raise InvalidRequestError("Request must be a JSON object.")

    return data


async def dispatch(request: dict[str, Any], scope_manager: ScopeManager) -> dict[str, Any]:
    """Route a parsed request to the appropriate handler."""
    try:
        # Version check
        version = request.get("version")
        if version is None:
            raise InvalidRequestError("Missing required field: version.")
        if version != PROTOCOL_VERSION:
            raise VersionMismatchError(
                f"Unsupported protocol version: {version}. Expected {PROTOCOL_VERSION}.",
                details={"expected": PROTOCOL_VERSION, "received": version},
            )

        command = request.get("command")
        if command is None:
            raise InvalidRequestError("Missing required field: command.")

        handlers = {
            "emit": _handle_emit,
            "wait": _handle_wait,
            "log": _handle_log,
            "status": _handle_status,
            "list_scopes": _handle_list_scopes,
        }

        handler = handlers.get(command)
        if handler is None:
            raise UnknownCommandError(f"Unknown command: {command}.")

        return await handler(request, scope_manager)

    except AgentBusError as exc:
        return error_response(exc)
    except Exception as exc:
        logger.exception("Unexpected error handling request")
        from .errors import AgentBusError as BaseError

        err = BaseError(f"Internal server error: {type(exc).__name__}")
        return error_response(err)


async def _handle_emit(request: dict[str, Any], scope_manager: ScopeManager) -> dict[str, Any]:
    """Handle an emit request."""
    scope = _require_string(request, "scope")
    validate_scope(scope)
    type_str = _require_string(request, "type")
    source = _require_string(request, "source")
    dest = request.get("dest")
    body = request.get("body")
    interrupt = bool(request.get("interrupt", False))
    metadata = request.get("metadata")
    in_reply_to = request.get("in_reply_to")
    idempotency_key = request.get("idempotency_key")

    if metadata is not None and not isinstance(metadata, dict):
        raise InvalidRequestError("metadata must be a JSON object or null.")
    if in_reply_to is not None and (
        not isinstance(in_reply_to, int) or isinstance(in_reply_to, bool)
    ):
        raise InvalidRequestError("in_reply_to must be an integer or null.")
    if idempotency_key is not None and not isinstance(idempotency_key, str):
        raise InvalidRequestError("idempotency_key must be a string or null.")

    log = await scope_manager.get_or_create(scope)
    event = await log.emit(
        type=type_str,
        source=source,
        dest=dest,
        body=body,
        interrupt=interrupt,
        metadata=metadata,
        in_reply_to=in_reply_to,
        idempotency_key=idempotency_key,
    )

    return success_response({"event": json.loads(event.to_json_line())})


async def _handle_wait(request: dict[str, Any], scope_manager: ScopeManager) -> dict[str, Any]:
    """Handle a wait request."""
    scope = _require_string(request, "scope")
    validate_scope(scope)
    after = int(request.get("after", 0))
    types = request.get("types")
    source = request.get("source")
    dest = request.get("dest")
    in_reply_to = request.get("in_reply_to")
    timeout = request.get("timeout")

    if types is not None and not isinstance(types, list):
        raise InvalidRequestError("types must be a list or null.")
    _validate_in_reply_to_filter(in_reply_to)
    if timeout is not None:
        timeout = float(timeout)
        if timeout < 0:
            raise InvalidRequestError("timeout must be non-negative.", details={"field": "timeout"})

    log = await scope_manager.get_or_create(scope)
    event = await log.wait(
        after=after,
        types=types,
        source=source,
        dest=dest,
        in_reply_to=in_reply_to,
        timeout=timeout,
    )

    if event is None:
        timeout_msg = f"No matching event within {timeout} seconds." if timeout else "No matching event."
        return error_response(BusTimeoutError(timeout_msg))

    return success_response({"event": json.loads(event.to_json_line())})


async def _handle_log(request: dict[str, Any], scope_manager: ScopeManager) -> dict[str, Any]:
    """Handle a log (read) request."""
    scope = _require_string(request, "scope")
    validate_scope(scope)
    after = int(request.get("after", 0))
    types = request.get("types")
    source = request.get("source")
    dest = request.get("dest")
    in_reply_to = request.get("in_reply_to")

    if types is not None and not isinstance(types, list):
        raise InvalidRequestError("types must be a list or null.")
    _validate_in_reply_to_filter(in_reply_to)

    log = await scope_manager.get_or_create(scope)
    events = log.read(after=after, types=types, source=source, dest=dest, in_reply_to=in_reply_to)

    return success_response({"events": [json.loads(e.to_json_line()) for e in events]})


async def _handle_status(request: dict[str, Any], scope_manager: ScopeManager) -> dict[str, Any]:
    """Handle a status request."""
    from . import __version__
    from .config import Config

    # Get config from the request context (passed through scope_manager)
    # For now, return what we know from the scope manager
    return success_response({
        "server": {
            "version": __version__,
            "scopes": scope_manager.scope_names,
            "scope_count": len(scope_manager.scope_names),
        }
    })


async def _handle_list_scopes(request: dict[str, Any], scope_manager: ScopeManager) -> dict[str, Any]:
    """Handle a list_scopes request."""
    return success_response({"scopes": scope_manager.list_scopes()})


def _require_string(data: dict[str, Any], field: str) -> str:
    """Extract a required string field from the request."""
    value = data.get(field)
    if value is None:
        raise InvalidRequestError(f"Missing required field: {field}.")
    if not isinstance(value, str):
        raise InvalidRequestError(f"Field '{field}' must be a string.")
    return value


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_in_reply_to_filter(value: Any) -> None:
    """Validate the in_reply_to filter, which may be an int, a list of ints, or null."""
    if value is None:
        return
    if isinstance(value, list):
        if not all(_is_int(item) for item in value):
            raise InvalidRequestError("in_reply_to list must contain only integers.")
        return
    if not _is_int(value):
        raise InvalidRequestError(
            "in_reply_to must be an integer, a list of integers, or null."
        )
