"""Typer CLI for AgentBus."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Annotated

import typer

from . import __version__
from .errors import AgentBusError, ServerUnavailableError

app = typer.Typer(
    name="agent-bus",
    help="Standalone local communication service for autonomous software agents.",
    no_args_is_help=True,
)


def _get_client(socket: Path | None) -> "BusClient":
    """Create a BusClient with the given socket path."""
    from .client import BusClient
    return BusClient(socket_path=socket)


def _handle_error(exc: Exception) -> None:
    """Print error to stderr and exit with appropriate code."""
    if isinstance(exc, AgentBusError):
        typer.echo(f"Error: {exc.message}", err=True)
        raise typer.Exit(code=exc.cli_exit_code)
    typer.echo(f"Error: {exc}", err=True)
    raise typer.Exit(code=5)


def _check_response(resp: dict) -> None:
    """Check a response dict and raise on error."""
    if not resp.get("ok"):
        error = resp.get("error", {})
        code = error.get("code", "SERVER_ERROR") if isinstance(error, dict) else "SERVER_ERROR"
        message = error.get("message", str(error)) if isinstance(error, dict) else str(error)

        exit_code_map = {
            "TIMEOUT": 1,
            "INVALID_REQUEST": 2,
            "VALIDATION_ERROR": 2,
            "UNKNOWN_COMMAND": 2,
            "PAYLOAD_TOO_LARGE": 2,
            "SERVER_UNAVAILABLE": 3,
            "STORAGE_ERROR": 4,
            "VERSION_MISMATCH": 5,
            "SERVER_ERROR": 5,
        }
        exit_code = exit_code_map.get(code, 5)
        typer.echo(f"Error: {message}", err=True)
        raise typer.Exit(code=exit_code)


@app.command()
def serve(
    workspace: Annotated[
        Path | None,
        typer.Option("--workspace", "-w", help="Workspace root directory."),
    ] = None,
    socket: Annotated[
        Path | None,
        typer.Option("--socket", "-s", help="Override Unix socket path."),
    ] = None,
    storage: Annotated[
        Path | None,
        typer.Option("--storage", help="Override storage directory."),
    ] = None,
    log_level: Annotated[
        str,
        typer.Option("--log-level", help="Server log verbosity: debug, info, warning, error."),
    ] = "info",
    fsync: Annotated[
        bool,
        typer.Option("--fsync", help="Enable fsync after every event write."),
    ] = False,
) -> None:
    """Start the agent-bus server (runs until terminated)."""
    import logging

    from .config import Config
    from .server import run_server

    logging.basicConfig(
        level=getattr(logging, log_level.upper(), logging.INFO),
        format="%(asctime)s [%(name)s] %(levelname)s %(message)s",
    )

    config = Config.from_env_and_args(
        workspace=workspace,
        socket_path=socket,
        storage_path=storage,
        log_level=log_level,
        fsync=fsync,
    )
    run_server(config)


@app.command()
def emit(
    scope: Annotated[str, typer.Argument(help="Scope name.")],
    event_type: Annotated[str, typer.Argument(help="Event type string.")],
    source: Annotated[str, typer.Option("--source", help="Sender identity.")] = "",
    dest: Annotated[
        str | None,
        typer.Option("--dest", help="Recipient identity (omit for broadcast)."),
    ] = None,
    body: Annotated[
        str | None,
        typer.Option("--body", help="Text payload."),
    ] = None,
    interrupt: Annotated[
        bool,
        typer.Option("--interrupt", help="Flag as interrupt event."),
    ] = False,
    in_reply_to: Annotated[
        int | None,
        typer.Option("--in-reply-to", help="Seq of the event this replies to (same scope)."),
    ] = None,
    idempotency_key: Annotated[
        str | None,
        typer.Option("--idempotency-key", help="Opaque key for scoped duplicate suppression (max 128 chars)."),
    ] = None,
    metadata: Annotated[
        str | None,
        typer.Option("--metadata", help="JSON string for metadata object."),
    ] = None,
    output_json: Annotated[
        bool,
        typer.Option("--json", help="Machine contract: print exactly one JSON object (the event) on stdout."),
    ] = False,
    socket: Annotated[
        Path | None,
        typer.Option("--socket", "-s", help="Override socket path."),
    ] = None,
) -> None:
    """Emit an event to a scope."""
    if not source:
        typer.echo("Error: --source is required.", err=True)
        raise typer.Exit(code=2)

    # Parse metadata if provided
    meta_obj = None
    if metadata:
        try:
            meta_obj = json.loads(metadata)
            if not isinstance(meta_obj, dict):
                typer.echo("Error: --metadata must be a JSON object.", err=True)
                raise typer.Exit(code=2)
        except json.JSONDecodeError as exc:
            typer.echo(f"Error: Invalid JSON in --metadata: {exc}", err=True)
            raise typer.Exit(code=2) from None

    try:
        client = _get_client(socket)
        resp = client.emit(
            scope, event_type, source,
            dest=dest, body=body, interrupt=interrupt, metadata=meta_obj,
            in_reply_to=in_reply_to,
            idempotency_key=idempotency_key,
        )
    except AgentBusError as exc:
        _handle_error(exc)
        return
    _check_response(resp)
    event = resp["event"]
    # Machine contract: stdout is exactly one compact JSON object (the emitted
    # event) and nothing else, whether or not --json is passed. Diagnostics and
    # errors go to stderr. The flag is the explicit, documented opt-in.
    _ = output_json
    typer.echo(json.dumps(event, separators=(",", ":")))


@app.command(name="wait")
def wait_cmd(
    scope: Annotated[str, typer.Argument(help="Scope name.")],
    type_filter: Annotated[
        list[str] | None,
        typer.Option("--type", "-t", help="Event type filter (repeatable)."),
    ] = None,
    source: Annotated[
        str | None,
        typer.Option("--source", help="Source identity filter."),
    ] = None,
    dest: Annotated[
        str | None,
        typer.Option("--dest", help="Destination filter."),
    ] = None,
    in_reply_to: Annotated[
        list[int] | None,
        typer.Option("--in-reply-to", help="Only events replying to this seq (repeatable; OR-combined)."),
    ] = None,
    after: Annotated[int, typer.Option("--after", help="Only events with seq > N.")] = 0,
    timeout: Annotated[
        float | None,
        typer.Option("--timeout", help="Seconds to wait (omit for indefinite)."),
    ] = None,
    output_json: Annotated[
        bool,
        typer.Option("--json", help="Machine contract: print the matched event JSON object on stdout, or nothing on timeout."),
    ] = False,
    socket: Annotated[
        Path | None,
        typer.Option("--socket", "-s", help="Override socket path."),
    ] = None,
) -> None:
    """Block until a matching event arrives or timeout expires."""
    try:
        client = _get_client(socket)
        resp = client.wait(
            scope,
            types=type_filter,
            source=source,
            dest=dest,
            after=after,
            in_reply_to=in_reply_to,
            timeout=timeout,
        )
    except AgentBusError as exc:
        _handle_error(exc)
        return

    # Check for timeout (special handling — exit code 1)
    if not resp.get("ok"):
        error = resp.get("error", {})
        code = error.get("code", "") if isinstance(error, dict) else ""
        message = error.get("message", str(error)) if isinstance(error, dict) else str(error)
        if code == "TIMEOUT":
            # Machine contract: nothing on stdout, message on stderr, exit 1.
            typer.echo(f"Timeout: {message}", err=True)
            raise typer.Exit(code=1)
        _check_response(resp)
        return

    event = resp["event"]
    # Machine contract: stdout is exactly one compact JSON object (the matched
    # event) and nothing else. Diagnostics and errors go to stderr.
    _ = output_json
    typer.echo(json.dumps(event, separators=(",", ":")))


@app.command(name="log")
def log_cmd(
    scope: Annotated[str, typer.Argument(help="Scope name.")],
    type_filter: Annotated[
        list[str] | None,
        typer.Option("--type", "-t", help="Event type filter (repeatable)."),
    ] = None,
    source: Annotated[
        str | None,
        typer.Option("--source", help="Source identity filter."),
    ] = None,
    dest: Annotated[
        str | None,
        typer.Option("--dest", help="Destination filter."),
    ] = None,
    in_reply_to: Annotated[
        list[int] | None,
        typer.Option("--in-reply-to", help="Only events replying to this seq (repeatable; OR-combined)."),
    ] = None,
    after: Annotated[int, typer.Option("--after", help="Only events with seq > N.")] = 0,
    output_json: Annotated[
        bool,
        typer.Option("--json", help="Machine contract: print one JSON array of events on stdout (possibly empty)."),
    ] = False,
    socket: Annotated[
        Path | None,
        typer.Option("--socket", "-s", help="Override socket path."),
    ] = None,
) -> None:
    """Read matching event history without blocking."""
    try:
        client = _get_client(socket)
        resp = client.log(
            scope,
            after=after,
            types=type_filter,
            source=source,
            dest=dest,
            in_reply_to=in_reply_to,
        )
    except AgentBusError as exc:
        _handle_error(exc)
        return

    _check_response(resp)
    events = resp.get("events", [])
    if output_json:
        # Machine contract: stdout is exactly one JSON array (possibly empty)
        # and nothing else; exit 0 even when no events match.
        typer.echo(json.dumps(events, separators=(",", ":")))
    else:
        for event in events:
            typer.echo(json.dumps(event, separators=(",", ":")))


@app.command(name="tail")
def tail_cmd(
    scope: Annotated[str, typer.Argument(help="Scope name.")],
    type_filter: Annotated[
        list[str] | None,
        typer.Option("--type", "-t", help="Event type filter (repeatable)."),
    ] = None,
    source: Annotated[
        str | None,
        typer.Option("--source", help="Source identity filter."),
    ] = None,
    dest: Annotated[
        str | None,
        typer.Option("--dest", help="Destination filter."),
    ] = None,
    in_reply_to: Annotated[
        list[int] | None,
        typer.Option("--in-reply-to", help="Only events replying to this seq (repeatable; OR-combined)."),
    ] = None,
    after: Annotated[
        int | None,
        typer.Option("--after", help="Replay events with seq > N first (omit for live-only)."),
    ] = None,
    socket: Annotated[
        Path | None,
        typer.Option("--socket", "-s", help="Override socket path."),
    ] = None,
) -> None:
    """Stream matching events as JSONL until interrupted or the scope completes."""
    client = _get_client(socket)
    try:
        for event in client.tail(
            scope,
            types=type_filter,
            source=source,
            dest=dest,
            after=after,
            in_reply_to=in_reply_to,
        ):
            # JSONL: one compact JSON object per line, flushed immediately.
            sys.stdout.write(json.dumps(event, separators=(",", ":")) + "\n")
            sys.stdout.flush()
    except AgentBusError as exc:
        _handle_error(exc)
        return
    except KeyboardInterrupt:
        raise typer.Exit(code=0) from None


@app.command()
def status(
    socket: Annotated[
        Path | None,
        typer.Option("--socket", "-s", help="Override socket path."),
    ] = None,
) -> None:
    """Inspect server health and state."""
    try:
        client = _get_client(socket)
        resp = client.status()
    except AgentBusError as exc:
        _handle_error(exc)
        return

    _check_response(resp)
    typer.echo(json.dumps(resp, indent=2))


@app.command()
def version() -> None:
    """Print version information."""
    typer.echo(f"agent-bus {__version__}")


@app.command(name="list-scopes")
def list_scopes_cmd(
    socket: Annotated[
        Path | None,
        typer.Option("--socket", "-s", help="Override socket path."),
    ] = None,
) -> None:
    """List known scopes with event counts."""
    try:
        client = _get_client(socket)
        resp = client.list_scopes()
    except AgentBusError as exc:
        _handle_error(exc)
        return

    _check_response(resp)
    scopes = resp.get("scopes", [])
    if not scopes:
        typer.echo("No scopes found.")
        return
    for s in scopes:
        scope_name = s.get("name", s.get("scope"))
        typer.echo(f"{scope_name}  events={s['event_count']}  waiters={s.get('waiter_count', 0)}")


@app.command()
def mcp(
    socket: Annotated[
        Path | None,
        typer.Option("--socket", "-s", help="Bus socket path to connect to."),
    ] = None,
) -> None:
    """Start the MCP adapter server (connects to running bus)."""
    from .mcp.server import run_mcp_server
    run_mcp_server(socket_path=socket)


if __name__ == "__main__":
    app()
