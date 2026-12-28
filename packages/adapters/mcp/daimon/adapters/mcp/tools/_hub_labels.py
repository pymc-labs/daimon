"""Annotations for tools offered to people signed in through the hub."""

from collections.abc import Mapping
from typing import Final

from mcp.types import ToolAnnotations

_READ = ToolAnnotations(
    read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
)
_AWAIT = ToolAnnotations(
    read_only_hint=False, destructive_hint=False, idempotent_hint=True, open_world_hint=False
)
_SEND = ToolAnnotations(
    read_only_hint=False, destructive_hint=False, idempotent_hint=False, open_world_hint=True
)
_CHANGE = ToolAnnotations(
    read_only_hint=False, destructive_hint=True, idempotent_hint=False, open_world_hint=True
)

_CONFIRM = ToolAnnotations(
    read_only_hint=False, destructive_hint=True, idempotent_hint=True, open_world_hint=True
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
