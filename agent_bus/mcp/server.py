"""MCP server adapter for AgentBus.

Translates MCP tool calls into bus protocol requests via the BusClient.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.shared.exceptions import McpError
from mcp.types import TextContent, Tool

from ..client import BusClient
from ..errors import AgentBusError


def _mcp_error(resp: dict) -> McpError:
    """Convert a bus error response to an McpError."""
    error = resp.get("error", {})
    if isinstance(error, dict):
        message = error.get("message", "Unknown error")
        code = error.get("code", "")
        return McpError(f"[{code}] {message}" if code else message)
    return McpError(str(error))


def _create_server(socket_path: Path | None = None) -> Server:
    """Create and configure the MCP server with AgentBus tools."""
    server = Server("agentbus")
    client = BusClient(socket_path=socket_path)

    @server.list_tools()
    async def list_tools() -> list[Tool]:
        return [
            Tool(
                name="agentbus_emit",
                description="Emit an event to an AgentBus scope.",
                inputSchema={
                    "type": "object",
                    "properties": {
                        "scope": {"type": "string", "description": "Collaboration scope."},
                        "type": {"type": "string", "description": "Event type string."},
                        "source": {"type": "string", "description": "Sender identity."},
                        "dest": {
                            "type": ["string", "null"],
                            "description": "Recipient identity. Null for broadcast.",
                            "default": None,
                        },
                        "body": {
                            "type": ["string", "null"],
                            "description": "Text payload.",
                            "default": None,
                        },
                        "interrupt": {
                            "type": "boolean",
                            "description": "Whether to bypass wait filters.",
                            "default": False,
                        },
                        "in_reply_to": {
                            "type": ["integer", "null"],
                            "description": "Seq of the event this replies to (same scope).",
                            "default": None,
                        },
                        "idempotency_key": {
                            "type": ["string", "null"],
                            "description": "Opaque key for scoped duplicate suppression (max 128 chars).",
                            "default": None,
                        },
                        "metadata": {
                            "type": ["object", "null"],
                            "description": "Arbitrary metadata object.",
                            "default": None,
                        },
                    },
                    "required": ["scope", "type", "source"],
                },
            ),
            Tool(
                name="agentbus_wait",
                description="Block for the next matching event on an AgentBus scope.",
                inputSchema={
                    "type": "object",
                    "properties": {
                        "scope": {"type": "string", "description": "Collaboration scope."},
                        "types": {
                            "type": ["array", "null"],
                            "items": {"type": "string"},
                            "description": "Event type filters.",
                            "default": None,
                        },
                        "source": {
                            "type": ["string", "null"],
                            "description": "Source identity filter.",
                            "default": None,
                        },
                        "dest": {
                            "type": ["string", "null"],
                            "description": "Destination filter (matches broadcasts + directed).",
                            "default": None,
                        },
                        "in_reply_to": {
                            "type": ["integer", "array", "null"],
                            "items": {"type": "integer"},
                            "description": "Only events replying to this seq. Accepts a list (OR-combined).",
                            "default": None,
                        },
                        "after": {
                            "type": "integer",
                            "description": "Only events with seq > after.",
                            "default": 0,
                        },
                        "timeout": {
                            "type": ["number", "null"],
                            "description": "Seconds to wait. Null for indefinite.",
                            "default": None,
                        },
                    },
                    "required": ["scope"],
                },
            ),
            Tool(
                name="agentbus_log",
                description="Read matching event history from an AgentBus scope.",
                inputSchema={
                    "type": "object",
                    "properties": {
                        "scope": {"type": "string", "description": "Collaboration scope."},
                        "types": {
                            "type": ["array", "null"],
                            "items": {"type": "string"},
                            "description": "Event type filters.",
                            "default": None,
                        },
                        "source": {
                            "type": ["string", "null"],
                            "description": "Source identity filter.",
                            "default": None,
                        },
                        "dest": {
                            "type": ["string", "null"],
                            "description": "Destination filter.",
                            "default": None,
                        },
                        "in_reply_to": {
                            "type": ["integer", "array", "null"],
                            "items": {"type": "integer"},
                            "description": "Only events replying to this seq. Accepts a list (OR-combined).",
                            "default": None,
                        },
                        "after": {
                            "type": "integer",
                            "description": "Only events with seq > after.",
                            "default": 0,
                        },
                    },
                    "required": ["scope"],
                },
            ),
            Tool(
                name="agentbus_status",
                description="Return AgentBus server health and state.",
                inputSchema={
                    "type": "object",
                    "properties": {},
                    "required": [],
                },
            ),
            Tool(
                name="agentbus_list_scopes",
                description="List known AgentBus scopes with statistics.",
                inputSchema={
                    "type": "object",
                    "properties": {},
                    "required": [],
                },
            ),
        ]

    @server.call_tool()
    async def call_tool(name: str, arguments: dict[str, Any]) -> list[TextContent]:
        try:
            if name == "agentbus_emit":
                resp = client.emit(
                    scope=arguments["scope"],
                    type=arguments["type"],
                    source=arguments["source"],
                    dest=arguments.get("dest"),
                    body=arguments.get("body"),
                    interrupt=arguments.get("interrupt", False),
                    metadata=arguments.get("metadata"),
                    in_reply_to=arguments.get("in_reply_to"),
                    idempotency_key=arguments.get("idempotency_key"),
                )
                if resp.get("ok"):
                    return [TextContent(type="text", text=json.dumps(resp["event"], indent=2))]
                else:
                    raise _mcp_error(resp)

            elif name == "agentbus_wait":
                resp = client.wait(
                    scope=arguments["scope"],
                    types=arguments.get("types"),
                    source=arguments.get("source"),
                    dest=arguments.get("dest"),
                    after=arguments.get("after", 0),
                    in_reply_to=arguments.get("in_reply_to"),
                    timeout=arguments.get("timeout"),
                )
                if resp.get("ok"):
                    return [TextContent(type="text", text=json.dumps(resp["event"], indent=2))]
                else:
                    error = resp.get("error", {})
                    code = error.get("code", "") if isinstance(error, dict) else ""
                    if code == "TIMEOUT":
                        # Timeout is not a hard error — return as result with timeout indicator
                        timeout_result = {
                            "timeout": True,
                            "message": error.get("message", "Timeout."),
                        }
                        return [TextContent(type="text", text=json.dumps(timeout_result, indent=2))]
                    raise _mcp_error(resp)

            elif name == "agentbus_log":
                resp = client.log(
                    scope=arguments["scope"],
                    types=arguments.get("types"),
                    source=arguments.get("source"),
                    dest=arguments.get("dest"),
                    after=arguments.get("after", 0),
                    in_reply_to=arguments.get("in_reply_to"),
                )
                if resp.get("ok"):
                    return [TextContent(type="text", text=json.dumps(resp["events"], indent=2))]
                else:
                    raise _mcp_error(resp)

            elif name == "agentbus_status":
                resp = client.status()
                if resp.get("ok"):
                    return [TextContent(type="text", text=json.dumps(resp, indent=2))]
                else:
                    raise _mcp_error(resp)

            elif name == "agentbus_list_scopes":
                resp = client.list_scopes()
                if resp.get("ok"):
                    return [TextContent(type="text", text=json.dumps(resp["scopes"], indent=2))]
                else:
                    raise _mcp_error(resp)

            else:
                raise McpError(f"Unknown tool: {name}")

        except AgentBusError as exc:
            raise McpError(exc.message)
        except McpError:
            raise
        except Exception as exc:
            raise McpError(str(exc))

    return server


def run_mcp_server(socket_path: Path | None = None) -> None:
    """Run the MCP adapter server over stdio."""
    import asyncio

    server = _create_server(socket_path)

    async def _run() -> None:
        async with stdio_server() as (read_stream, write_stream):
            await server.run(read_stream, write_stream, server.create_initialization_options())

    asyncio.run(_run())
