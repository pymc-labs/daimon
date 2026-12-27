"""What an edit must pass before the person is asked about its file."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.core.door_arguments import MAX_EDIT_BYTES
from daimon.core.stores.file_grants import Conversation, Permission
from daimon.core.tool_safety import ToolCall
from daimon.core.turn.file_edits import decide_file_edit

WHERE = Conversation(
    uuid.UUID(int=1), uuid.UUID(int=2), "9", "dm:77", uuid.UUID(int=3), "tools", "chat"
)


@pytest.mark.parametrize("over", [False, True])
async def test_only_the_edits_own_bytes_count_toward_its_size(over: bool) -> None:
    """The relay counts compact JSON, so spaces between the parts must not refuse an edit."""
    edit: dict[str, Any] = {"file": "1AbC", "cells": [[1, 2]] * 21_000, "text": ""}
    left = MAX_EDIT_BYTES - len(json.dumps(edit, separators=(",", ":")))
    assert left > 0 and len(json.dumps(edit)) > MAX_EDIT_BYTES
    edit["text"] = "x" * (left + over)
    ask = AsyncMock(return_value=Permission(uuid.UUID(int=4), datetime.now(UTC), "Q4 plan"))
    answer = await decide_file_edit(
        ToolCall(tool_use_id="1", server_name="tools", tool_name="sheet_edit", input=edit),
        cards=MagicMock(process="bot-1", ask=ask),
        where=WHERE,
        workspace_id="19",
        channel_id="77",
        message_id="730000000000000001",
        stopped=asyncio.Event(),
        wait_s=60,
    )
    assert answer.allow is not over and ask.await_count == (not over)
    if over:
        assert answer.deny_message == "This edit is too large. Split it into smaller edits."
