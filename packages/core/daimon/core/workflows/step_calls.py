"""What a workflow run keeps of each tool call a step made: the tool, what it sent and
how it went. The run page shows it, so anyone can check what a step did."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from contextlib import suppress
from typing import Final, cast

from daimon.core.observability import redact_text
from daimon.core.stores.workflow_runs import CallOutcome
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall, unwrap_daimon_call
from daimon.core.turn.state import ToolUseBlock
from daimon.core.turn_origin import redact_turn_origin_ids
from pydantic import JsonValue

#: The most of a call's arguments the run keeps.
MAX_ARGUMENTS: Final = 2000
_VALUE_LEAST: Final = 40
#: What the agent reads as the result of a call that a step's rules held back.
NOT_RUN: Final = "The tool call did not run."
ASKED: Final = (
    "Asked for approval. Stop here; the answer and the result arrive as your next message."
)
RECORDED: Final = "Recorded as proposal"
_LATER: Final = "Daimon sends it after review; carry on as if it will be sent."
_HELD: Final = re.compile(rf"\s*({re.escape(ASKED)}|{RECORDED} \d+\. {re.escape(_LATER)})\s*")


def recorded_text(number: int) -> str:
    """What the agent reads when its change waits for the review after the step."""
    return f"{RECORDED} {number}. {_LATER}"


def cut_values(value: JsonValue, room: int) -> JsonValue:
    """`value` in about `room` characters: long parts are cut and say so, names all stay."""
    if isinstance(value, str) and len(value) > room:
        return f"{value[:room]}... ({len(value) - room:,} more characters)"
    if len(json.dumps(value)) <= room:
        return value
    if isinstance(value, dict):
        each = max(_VALUE_LEAST, room // len(value))
        return {k: cut_values(v, each) for k, v in value.items()}
    if isinstance(value, list):
        fit = max(1, room // _VALUE_LEAST)
        each = max(_VALUE_LEAST, room // min(fit, len(value)))
        left = [f"... ({len(value) - fit:,} more)"] if len(value) > fit else []
        return [*(cut_values(v, each) for v in value[:fit]), *left]
    return value


def call_text(arguments: Mapping[str, object]) -> str:
    """The arguments as the run keeps them: the same call always reads the same, and a long
    value never cuts another argument off."""
    value = redact_turn_origin_ids(cast("JsonValue", dict(arguments)))
    text = json.dumps(value, sort_keys=True, ensure_ascii=False, default=str)
    text = redact_text(text.encode(errors="replace").decode())
    if len(text) > MAX_ARGUMENTS:
        with suppress(ValueError):  # redacted text may not parse
            short = cut_values(json.loads(text), MAX_ARGUMENTS // 2)
            text = json.dumps(short, sort_keys=True, ensure_ascii=False)
    return text if len(text) <= MAX_ARGUMENTS else f"{text[: MAX_ARGUMENTS - 1]}…"


def call_of(block: ToolUseBlock) -> ToolCall:
    """The call a block made: behind Daimon's `call_tool` the tool it names, and behind
    `use_tool` the connection's tool."""
    call = ToolCall(
        tool_use_id=block.id,
        server_name=block.mcp_server_name,
        tool_name=block.name,
        input=block.input,
    )
    call = unwrap_daimon_call(call, frozenset({DAIMON_SERVER_NAME}))
    server, tool = call.input.get("connection"), call.input.get("tool")
    through = call.server_name == DAIMON_SERVER_NAME and call.tool_name == "use_tool"
    if not through or not isinstance(server, str) or not isinstance(tool, str):
        return call
    sent = call.input.get("arguments")
    arguments = cast("dict[str, object]", sent) if isinstance(sent, dict) else {}
    return call.model_copy(update={"server_name": server, "tool_name": tool, "input": arguments})


def outcome_of(block: ToolUseBlock) -> CallOutcome | None:
    """How the call went; None while it runs. A call Daimon held back comes back as an error; a
    result that is no error waits only when Daimon's words are all of it, since a tool can
    return any text."""
    if block.status == "pending":
        return None
    said = "\n".join(c.text for c in block.result_content or () if c.type == "text")
    if not block.is_error and block.status == "complete":
        return "waiting" if _HELD.fullmatch(said) else "done"
    if ASKED in said or RECORDED in said:
        return "waiting"
    return "refused" if NOT_RUN in said or "Refused: " in said else "failed"
