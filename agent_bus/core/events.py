"""Event model and schema for AgentBus."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field

from ..config import (
    MAX_EVENT_BODY,
    MAX_IDEMPOTENCY_KEY,
    MAX_IDENTITY_LENGTH,
    MAX_METADATA_JSON,
    MAX_SCOPE_NAME,
    MAX_TYPE_LENGTH,
    SCHEMA_VERSION,
)
from ..errors import ValidationError

# Scope name pattern: starts with alphanumeric, then alphanumeric/hyphen/underscore/dot
SCOPE_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,248}$")


class Event(BaseModel):
    """A single immutable event on the message bus."""

    schema_version: int = Field(default=SCHEMA_VERSION, description="Event schema version")
    scope: str = Field(description="Collaboration scope")
    seq: int = Field(description="Server-assigned per-scope sequence number (1-based)")
    timestamp: str = Field(description="Server-assigned UTC ISO 8601 timestamp")
    type: str = Field(description="Event type string")
    source: str = Field(description="Sender identity")
    dest: str | None = Field(default=None, description="Recipient identity (null=broadcast)")
    in_reply_to: int | None = Field(
        default=None, description="Seq of the event this event replies to (same scope)"
    )
    body: str | None = Field(default=None, description="Text payload")
    interrupt: bool = Field(default=False, description="Whether event bypasses wait filters")
    metadata: dict[str, Any] | None = Field(default=None, description="Arbitrary metadata object")
    idempotency_key: str | None = Field(
        default=None, description="Caller-supplied key for scoped duplicate suppression"
    )

    def to_json_line(self) -> str:
        """Serialize to a single JSON line (no trailing newline)."""
        return self.model_dump_json()

    def matches_filter(
        self,
        *,
        types: list[str] | None = None,
        source: str | None = None,
        dest: str | None = None,
        in_reply_to: int | list[int] | None = None,
    ) -> bool:
        """Check whether this event passes the given filters.

        Interrupt events bypass type, source, dest, and in_reply_to filters.
        The in_reply_to filter accepts a single seq or a list of seqs; a list is
        OR-combined (the event matches if its in_reply_to is any of them).
        """
        if self.interrupt:
            return True
        if types and self.type not in types:
            return False
        if source and self.source != source:
            return False
        if dest:
            # Broadcast events (dest=None) are always visible
            if self.dest is not None and self.dest != dest:
                return False
        if in_reply_to is not None:
            targets = in_reply_to if isinstance(in_reply_to, (list, tuple)) else [in_reply_to]
            if targets and self.in_reply_to not in targets:
                return False
        return True


def now_timestamp() -> str:
    """Return current UTC timestamp in ISO 8601 format with microsecond precision and Z suffix."""
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def validate_scope(scope: str) -> None:
    """Validate scope name. Raises ValidationError if invalid."""
    if not scope:
        raise ValidationError("Scope name cannot be empty.", details={"field": "scope"})
    if len(scope) > MAX_SCOPE_NAME:
        raise ValidationError(
            f"Scope name exceeds maximum length of {MAX_SCOPE_NAME}.",
            details={"field": "scope", "max_length": MAX_SCOPE_NAME, "actual_length": len(scope)},
        )
    if not SCOPE_PATTERN.match(scope):
        raise ValidationError(
            "Scope name must start with alphanumeric and contain only letters, digits, "
            "hyphens, underscores, and dots.",
            details={"field": "scope", "value": scope[:50]},
        )


def validate_emit_fields(
    type_str: str,
    source: str,
    dest: str | None,
    body: str | None,
    metadata: dict[str, Any] | None,
    in_reply_to: int | None = None,
    idempotency_key: str | None = None,
) -> None:
    """Validate emit request fields. Raises ValidationError on invalid input."""
    if not type_str:
        raise ValidationError("Event type cannot be empty.", details={"field": "type"})
    if len(type_str) > MAX_TYPE_LENGTH:
        raise ValidationError(
            f"Event type exceeds maximum length of {MAX_TYPE_LENGTH}.",
            details={"field": "type", "max_length": MAX_TYPE_LENGTH},
        )
    if not source:
        raise ValidationError("Source cannot be empty.", details={"field": "source"})
    if len(source) > MAX_IDENTITY_LENGTH:
        raise ValidationError(
            f"Source exceeds maximum length of {MAX_IDENTITY_LENGTH}.",
            details={"field": "source", "max_length": MAX_IDENTITY_LENGTH},
        )
    if dest is not None:
        if not dest:
            raise ValidationError("Destination cannot be an empty string.", details={"field": "dest"})
        if len(dest) > MAX_IDENTITY_LENGTH:
            raise ValidationError(
                f"Destination exceeds maximum length of {MAX_IDENTITY_LENGTH}.",
                details={"field": "dest", "max_length": MAX_IDENTITY_LENGTH},
            )
    if body is not None and len(body.encode("utf-8")) > MAX_EVENT_BODY:
        raise ValidationError(
            "Event body exceeds maximum size.",
            details={"field": "body", "max_bytes": MAX_EVENT_BODY},
        )
    if metadata is not None:
        import json

        meta_bytes = len(json.dumps(metadata).encode("utf-8"))
        if meta_bytes > MAX_METADATA_JSON:
            raise ValidationError(
                "Metadata exceeds maximum size.",
                details={"field": "metadata", "max_bytes": MAX_METADATA_JSON, "actual_bytes": meta_bytes},
            )
    if in_reply_to is not None:
        if not isinstance(in_reply_to, int) or isinstance(in_reply_to, bool):
            raise ValidationError(
                "in_reply_to must be an integer.", details={"field": "in_reply_to"}
            )
        if in_reply_to < 1:
            raise ValidationError(
                "in_reply_to must be a positive sequence number.",
                details={"field": "in_reply_to", "value": in_reply_to},
            )
    if idempotency_key is not None:
        if not isinstance(idempotency_key, str):
            raise ValidationError(
                "idempotency_key must be a string.", details={"field": "idempotency_key"}
            )
        if not idempotency_key:
            raise ValidationError(
                "idempotency_key cannot be an empty string.",
                details={"field": "idempotency_key"},
            )
        if len(idempotency_key) > MAX_IDEMPOTENCY_KEY:
            raise ValidationError(
                f"idempotency_key exceeds maximum length of {MAX_IDEMPOTENCY_KEY}.",
                details={"field": "idempotency_key", "max_length": MAX_IDEMPOTENCY_KEY},
            )
