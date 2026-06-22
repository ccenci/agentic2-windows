"""Transport layer — async Unix domain socket server."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
from pathlib import Path

from .config import Config, PROTOCOL_VERSION
from .core.events import validate_scope
from .core.scope_manager import ScopeManager
from .errors import (
    AgentBusError,
    InvalidRequestError,
    ServerAlreadyRunningError,
    StorageError,
    VersionMismatchError,
)
from .protocol import dispatch, error_response, parse_request, success_response
from .storage.jsonl import JsonlStorage

logger = logging.getLogger("agent-bus")

TERMINAL_TAIL_TYPES = frozenset({"WORKFLOW_COMPLETE", "WORKFLOW_ABORT"})


class BusServer:
    """AgentBus server — Unix domain socket server with protocol dispatch."""

    def __init__(self, config: Config) -> None:
        self._config = config
        self._server: asyncio.Server | None = None
        self._start_time: float = 0
        self._scope_manager: ScopeManager | None = None

    async def start(self) -> None:
        """Initialize storage, acquire lock, and start listening."""
        config = self._config
        state_dir = config.state_dir
        socket_path = config.effective_socket_path
        storage_path = config.effective_storage_path

        # Create directories
        try:
            state_dir.mkdir(parents=True, exist_ok=True)
            os.chmod(state_dir, 0o700)
        except OSError as exc:
            raise StorageError(
                f"Cannot create state directory {state_dir}: {exc}",
                details={"path": str(state_dir)},
            ) from exc

        storage_path.mkdir(parents=True, exist_ok=True)

        # Acquire PID lock
        self._acquire_lock(config.lock_path)

        # Initialize storage and scope manager
        storage = JsonlStorage(storage_path, fsync=config.fsync)
        self._scope_manager = ScopeManager(storage)

        try:
            await self._scope_manager.initialize()
        except StorageError:
            self._release_lock(config.lock_path)
            raise

        # Remove stale socket file
        if socket_path.exists():
            socket_path.unlink()

        # Check socket path length (macOS limit is 104 bytes)
        socket_str = str(socket_path)
        if len(socket_str.encode()) > 104:
            logger.warning(
                "Socket path is %d bytes, which may exceed macOS 104-byte limit: %s",
                len(socket_str.encode()),
                socket_str,
            )

        # Create and start server (2MB limit to accommodate MAX_REQUEST_LINE)
        self._server = await asyncio.start_unix_server(
            self._handle_client, path=socket_str, limit=2 * 1024 * 1024
        )

        # Set socket permissions
        try:
            os.chmod(socket_path, 0o600)
        except OSError:
            pass

        self._start_time = time.time()
        logger.info(
            "agent-bus v%s listening on %s (storage: %s)",
            "0.1.0",
            socket_path,
            storage_path,
        )

    async def stop(self) -> None:
        """Cleanly shut down the server."""
        config = self._config
        socket_path = config.effective_socket_path
        lock_path = config.lock_path

        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

        # Clean up socket file
        if socket_path.exists():
            try:
                socket_path.unlink()
            except OSError:
                pass

        # Release lock
        self._release_lock(lock_path)

        if self._scope_manager and self._scope_manager._storage:
            self._scope_manager._storage.close()

        logger.info("agent-bus stopped")

    async def serve_forever(self) -> None:
        """Start and run until signaled to stop."""
        await self.start()
        if self._server is None:
            raise RuntimeError("Server failed to start")

        loop = asyncio.get_running_loop()
        stop_event = asyncio.Event()

        def _signal_handler() -> None:
            stop_event.set()

        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, _signal_handler)

        try:
            await stop_event.wait()
        finally:
            await self.stop()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Handle a single client connection (one request-response, then close)."""
        try:
            try:
                data = await reader.readline()
            except asyncio.LimitOverrunError:
                from .errors import PayloadTooLargeError
                resp = error_response(PayloadTooLargeError(
                    "Request exceeds maximum size.",
                    details={"max_bytes": 2 * 1024 * 1024},
                ))
                writer.write((json.dumps(resp) + "\n").encode())
                await writer.drain()
                return

            if not data:
                return

            try:
                request = parse_request(data.rstrip(b"\n"))
            except Exception as exc:
                from .errors import AgentBusError
                if isinstance(exc, AgentBusError):
                    resp = error_response(exc)
                else:
                    from .errors import InvalidRequestError
                    resp = error_response(InvalidRequestError(str(exc)))
                writer.write((json.dumps(resp) + "\n").encode())
                await writer.drain()
                return

            # Streaming tail keeps the connection open and pushes NDJSON.
            if request.get("command") == "tail":
                await self._handle_tail(request, writer)
                return

            # Inject server runtime info into status responses
            resp = await dispatch(request, self._scope_manager)

            # Augment status response with runtime info
            if request.get("command") == "status" and resp.get("ok"):
                server_info = resp.get("server", {})
                server_info["socket"] = str(self._config.effective_socket_path)
                server_info["storage"] = str(self._config.effective_storage_path)
                server_info["uptime_seconds"] = round(time.time() - self._start_time, 1)
                resp["server"] = server_info

            writer.write((json.dumps(resp) + "\n").encode())
            await writer.drain()
        except ConnectionResetError:
            pass
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.exception("Error handling client connection")
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _handle_tail(
        self, request: dict, writer: asyncio.StreamWriter
    ) -> None:
        """Stream new matching events to a client as NDJSON until terminated.

        The connection stays open. Existing events after the cursor are written
        first (backlog), then each newly emitted matching event is pushed in seq
        order. The stream ends when the scope emits a terminal event
        (WORKFLOW_COMPLETE / WORKFLOW_ABORT) or the client disconnects.
        """
        try:
            if request.get("version") != PROTOCOL_VERSION:
                raise VersionMismatchError(
                    f"Unsupported protocol version: {request.get('version')}. "
                    f"Expected {PROTOCOL_VERSION}.",
                )
            scope = request.get("scope")
            if not isinstance(scope, str) or not scope:
                raise InvalidRequestError("Missing or invalid field: scope.")
            validate_scope(scope)
            after = request.get("after")
            if after is not None and (not isinstance(after, int) or isinstance(after, bool)):
                raise InvalidRequestError("after must be an integer or null.")
            types = request.get("types")
            if types is not None and not isinstance(types, list):
                raise InvalidRequestError("types must be a list or null.")
            source = request.get("source")
            dest = request.get("dest")
            in_reply_to = request.get("in_reply_to")
        except AgentBusError as exc:
            writer.write((json.dumps(error_response(exc)) + "\n").encode())
            await writer.drain()
            return

        log = await self._scope_manager.get_or_create(scope)
        effective_after, backlog, queue = await log.subscribe(after)
        try:
            for event in backlog:
                await self._tail_write(writer, event, types, source, dest, in_reply_to)
                if event.type in TERMINAL_TAIL_TYPES:
                    return
            while True:
                event = await queue.get()
                if event.seq <= effective_after:
                    continue
                await self._tail_write(writer, event, types, source, dest, in_reply_to)
                if event.type in TERMINAL_TAIL_TYPES:
                    return
        except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
            return
        finally:
            log.unsubscribe(queue)

    async def _tail_write(
        self,
        writer: asyncio.StreamWriter,
        event,
        types,
        source,
        dest,
        in_reply_to,
    ) -> None:
        """Write one event to the tail stream if it passes the filters."""
        if event.matches_filter(
            types=types, source=source, dest=dest, in_reply_to=in_reply_to
        ):
            writer.write((event.to_json_line() + "\n").encode())
            await writer.drain()

    def _acquire_lock(self, lock_path: Path) -> None:
        """Acquire PID lock file."""
        if lock_path.exists():
            try:
                pid_str = lock_path.read_text().strip()
                pid = int(pid_str)
                # Check if process is alive
                os.kill(pid, 0)
                # Process is alive — check if it's an agent-bus process
                raise ServerAlreadyRunningError(
                    f"Another agent-bus server is running (PID {pid}).",
                    details={"pid": pid, "lock_path": str(lock_path)},
                )
            except (ValueError, ProcessLookupError, PermissionError):
                # Stale lock — remove it
                logger.warning("Removing stale lock file (PID not running): %s", lock_path)
                lock_path.unlink(missing_ok=True)
            except ServerAlreadyRunningError:
                raise

        # Write our PID
        lock_path.write_text(f"{os.getpid()}\n")
        try:
            os.chmod(lock_path, 0o600)
        except OSError:
            pass

    def _release_lock(self, lock_path: Path) -> None:
        """Release PID lock file."""
        try:
            lock_path.unlink(missing_ok=True)
        except OSError:
            pass


def run_server(config: Config) -> None:
    """Entry point: run the bus server until terminated."""
    server = BusServer(config)
    try:
        asyncio.run(server.serve_forever())
    except (ServerAlreadyRunningError, StorageError) as exc:
        import sys
        print(f"Error: {exc.message}", file=sys.stderr)
        sys.exit(exc.cli_exit_code)
