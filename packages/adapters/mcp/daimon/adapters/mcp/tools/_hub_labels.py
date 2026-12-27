"""Annotations for tools offered to people signed in through the hub."""

from collections.abc import Mapping
from typing import Final

from mcp.types import ToolAnnotations

_READ = ToolAnnotations(
    readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
)
_AWAIT = ToolAnnotations(
    readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False
)
_SEND = ToolAnnotations(
    readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=True
)
_CHANGE = ToolAnnotations(
    readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=True
)

_CONFIRM = ToolAnnotations(
    readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=True
)

HUB_LABELS: Final[Mapping[str, ToolAnnotations]] = {
    "list_daimons": _READ,
    "describe_daimon": _READ,
    "get_session": _READ,
    "list_events": _READ,
    "list_my_sessions": _READ,
    "artifact_list": _READ,
    "artifact_source": _READ,
    "artifact_db_query": _READ,
    "check_change": _READ,
    "await_turn": _AWAIT,
    "stop_document_edits": _AWAIT,
    "ask": _SEND,
    "start_turn": _SEND,
    "continue_turn": _SEND,
    "add_connection": _SEND,
    "artifact_upload_url": _SEND,
    "artifact_publish": _CHANGE,
    "artifact_db_write": _CHANGE,
    "artifact_delete": _CHANGE,
    "artifact_transfer": _CHANGE,
    "confirm_change": _CONFIRM,
    "confirm_sensitive_change": _CONFIRM,
    "allow_document_edits": _CONFIRM,
    "use_my_connections": _CONFIRM,
}
