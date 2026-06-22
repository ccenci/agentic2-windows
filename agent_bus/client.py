"""Synchronous socket client for the AgentBus server."""

from __future__ import annotations

import json
import socket
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from .config import PROTOCOL_VERSION
from .discovery import discover_socket
from .errors import ServerUnavailableError


class BusClient:
    """Synchronous, blocking client for the AgentBus server.

    Each method opens a fresh connection, sends one request, reads one response,
    and closes. This keeps the client stateless.
    """

    def __init__(self, socket_path: Path | None = None) -> None:
        self._socket_path = socket_path

    @property
    def socket_path(self) -> Path:
        if self._socket_path is None:
            self._socket_path = discover_socket()
        return self._socket_path

    def _request(self, payload: dict[str, Any], timeout: float | None = None) -> dict[str, Any]:
        """Send a single request and return the parsed response.
        
        Args:
            payload: The request payload dict.
            timeout: Socket timeout in seconds. None means block indefinitely.
        """
        payload["version"] = PROTOCOL_VERSION
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        if timeout is not None:
            # Add buffer to account for server processing
            sock.settimeout(timeout + 5.0)
        try:
            sock.connect(str(self.socket_path))
            sock.sendall((json.dumps(payload) + "\n").encode())
            # Read until newline
            buf = b""
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                buf += chunk
                if b"\n" in buf:
                    break
            if not buf:
                raise ServerUnavailableError("Server closed connection without response.")
            line = buf.split(b"\n", 1)[0]
            return json.loads(line)
        except socket.timeout as exc:
            raise ServerUnavailableError(
                "Server did not respond within timeout.",
                details={"socket": str(self.socket_path)},
            ) from exc
        except (ConnectionRefusedError, FileNotFoundError, ConnectionResetError) as exc:
            raise ServerUnavailableError(
                f"Cannot connect to agent-bus server: {exc}",
                details={"socket": str(self.socket_path)},
            ) from exc
        finally:
            sock.close()

    def emit(
        self,
        scope: str,
        type: str,
        source: str,
        *,
        dest: str | None = None,
        body: str | None = None,
        interrupt: bool = False,
        metadata: dict[str, Any] | None = None,
        in_reply_to: int | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Emit an event. Returns the full response dict."""
        req: dict[str, Any] = {
            "command": "emit",
            "scope": scope,
            "type": type,
            "source": source,
        }
        if dest is not None:
            req["dest"] = dest
        if body is not None:
            req["body"] = body
        if interrupt:
            req["interrupt"] = True
        if metadata is not None:
            req["metadata"] = metadata
        if in_reply_to is not None:
            req["in_reply_to"] = in_reply_to
        if idempotency_key is not None:
            req["idempotency_key"] = idempotency_key
        return self._request(req)

    def wait(
        self,
        scope: str,
        *,
        types: list[str] | None = None,
        source: str | None = None,
        dest: str | None = None,
        after: int = 0,
        in_reply_to: int | list[int] | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Blocking wait. Returns the full response dict."""
        req: dict[str, Any] = {
            "command": "wait",
            "scope": scope,
            "after": after,
        }
        if types is not None:
            req["types"] = types
        if source is not None:
            req["source"] = source
        if dest is not None:
            req["dest"] = dest
        if in_reply_to is not None:
            req["in_reply_to"] = in_reply_to
        if timeout is not None:
            req["timeout"] = timeout
        return self._request(req, timeout=timeout)

    def log(
        self,
        scope: str,
        *,
        after: int = 0,
        types: list[str] | None = None,
        source: str | None = None,
        dest: str | None = None,
        in_reply_to: int | list[int] | None = None,
    ) -> dict[str, Any]:
        """Read event log. Returns the full response dict."""
        req: dict[str, Any] = {
            "command": "log",
            "scope": scope,
            "after": after,
        }
        if types is not None:
            req["types"] = types
        if source is not None:
            req["source"] = source
        if dest is not None:
            req["dest"] = dest
        if in_reply_to is not None:
            req["in_reply_to"] = in_reply_to
        return self._request(req)

    def status(self) -> dict[str, Any]:
        """Get server status. Returns the full response dict."""
        return self._request({"command": "status"})

    def list_scopes(self) -> dict[str, Any]:
        """List known scopes. Returns the full response dict."""
        return self._request({"command": "list_scopes"})

    def tail(
        self,
        scope: str,
        *,
        types: list[str] | None = None,
        source: str | None = None,
        dest: str | None = None,
        after: int | None = None,
        in_reply_to: int | list[int] | None = None,
    ) -> "Iterator[dict[str, Any]]":
        """Stream matching events as they are emitted.

        Yields one event dict per line until the server closes the connection
        (terminal event in the scope) or the iterator is closed. When ``after``
        is None, only events emitted after the current log head are streamed.
        """
        req: dict[str, Any] = {
            "command": "tail",
            "version": PROTOCOL_VERSION,
            "scope": scope,
        }
        if types is not None:
            req["types"] = types
        if source is not None:
            req["source"] = source
        if dest is not None:
            req["dest"] = dest
        if after is not None:
            req["after"] = after
        if in_reply_to is not None:
            req["in_reply_to"] = in_reply_to

        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.connect(str(self.socket_path))
        except (ConnectionRefusedError, FileNotFoundError, ConnectionResetError) as exc:
            sock.close()
            raise ServerUnavailableError(
                f"Cannot connect to agent-bus server: {exc}",
                details={"socket": str(self.socket_path)},
            ) from exc

        try:
            sock.sendall((json.dumps(req) + "\n").encode())
            buf = b""
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                buf += chunk
                while b"\n" in buf:
                    line, buf = buf.split(b"\n", 1)
                    line = line.strip()
                    if not line:
                        continue
                    obj = json.loads(line)
                    if isinstance(obj, dict) and obj.get("ok") is False:
                        error = obj.get("error", {})
                        message = error.get("message", "Tail failed.") if isinstance(error, dict) else str(error)
                        raise ServerUnavailableError(message)
                    yield obj
        except (ConnectionResetError, BrokenPipeError) as exc:
            raise ServerUnavailableError(
                f"Tail stream interrupted: {exc}",
                details={"socket": str(self.socket_path)},
            ) from exc
        finally:
            sock.close()

