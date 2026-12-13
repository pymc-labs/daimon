"""The one contract every built-in integration's tool runs through.

A tool's first step is `begin`, with its own name. It decides, in this order, and nothing
of the vendor's runs before all of it passes:

1. The workspace's `builtin_integrations` switch is On (`switch_on`). The capability gate
   refuses the call first; this holds for any path that reaches the tool another way.
2. A write (its integration's row in `daimon.core.integration_registry` says so, and
   every write there asks) runs only on its proof: the person's press on the card for this
   call (`session_card_gap`), or, in a routine's run nobody watches, the routine's approval
   at the revision its fire began under (`routine_approval.approval_for`). Anything else
   (an agent key, a person's own client, a watch, a workflow step) is refused.
3. Where the call is and for whom (`call_place`), and the saved key the key home gives for
   that place (`key_home.saved_key`). An unknown place reaches no key. Which Spaces a place
   reaches, and so which integrations and keys, is the key home's answer.

Results are the vendor's rows, marked as other people's text (`Answer`). A tool that leaves
something out because others read the place says so in `held_back` (`held_back`), which
also offers the person a private answer (`private_answer.record_withheld`). Errors are a
`ToolError` with one sentence on what happened and one on what the person can do, in their
words; a write's error says whether anything changed. Anything only the agent needs, such
as the tool to call next, is a separate sentence for it alone (`refusal`).
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import card_satisfied
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._call_place import call_place
from daimon.adapters.mcp.tools._channel_policy import get_session_turn_origin
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._session_gate import session_card_gap
from daimon.adapters.mcp.tools._untrusted import UntrustedResult
from daimon.core import key_home
from daimon.core.call_place import CallPlace
from daimon.core.confirmation import CardRefusal, integration_card
from daimon.core.features.staged import switch_on
from daimon.core.integration_registry import BY_KEY, INTEGRATION_OF
from daimon.core.key_home import NoKey, SavedKey
from daimon.core.private_answer import record_withheld
from daimon.core.routine_approval import approval_for
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall
from fastmcp import Context
from fastmcp.exceptions import ToolError
from pydantic import JsonValue

from mcp.types import ToolAnnotations


@dataclass(frozen=True)
class Family:
    """One integration as its tools name it: the key of its registry row and the name a
    person says."""

    key: str
    name: str


@dataclass(frozen=True)
class Use:
    """What a call may use once `begin` passed: its place and the key saved for it."""

    place: CallPlace
    key: SavedKey


class Answer(UntrustedResult):
    """What every integration tool returns: the vendor's rows are other people's text."""

    held_back: str | None = None
    """Set when the tool left something out because others read this place: say so, and
    never guess what was left out."""


class Table(Answer):
    """Rows of the vendor's records, each a list in the order of `columns`."""

    title: str
    columns: list[str]
    rows: list[list[JsonValue]]
    total: int | None = None
    """How many there are in all, when the vendor says."""
    next_offset: int | None = None
    """Call again with this offset for more; None when this was the last of them."""
    note: str | None = None


FOR_AGENT: Final = "For you, not to pass on:"
"""Starts the part of a refusal or a tool's description meant for the agent alone."""
ROUTINE_WRITE: Final = (
    "in a conversation it waits for a person's press on its card; a routine a person "
    "approved with this write in it may run it unattended."
)
"""When a write runs (`begin`): every write's description says it, to the agent alone."""
HELD_BACK: Final = (
    "Some results were left out because other people can read this conversation. Say that "
    "some were left out, without guessing what they say. The person can ask Daimon in a "
    "private chat to see them."
)
NEEDS_CARD: Final = (
    "Nothing was changed: this change needs the person's Approve on a card, and this "
    "conversation can't show one. Ask them to make the request in a chat with Daimon. "
    "Do not retry in this reply."
)
ROUTINE_UNAPPROVED: Final = (
    "Nothing was changed: this routine has no admin approval for this change. An admin can "
    "approve it for the routine. Do not retry in this run."
)
# The no-key wording is core's, one set for every path (`key_home.no_key_text`).
UNPLACED: Final = key_home.UNPLACED
NOT_CONNECTED: Final = key_home.NOT_CONNECTED
KEPT_APART: Final = key_home.KEPT_APART
OFF: Final = (
    "Built-in integrations are turned off here, so {name} can't be used. Nothing was done. "
    "Ask an admin to turn them on."
)


def write_description(person: str, agent: str) -> str:
    """A write tool's description: `person` for anyone, then, for the agent alone, when the
    write runs (`ROUTINE_WRITE`) and `agent`."""
    return f"{person} {FOR_AGENT} {ROUTINE_WRITE} {agent}"


def refusal(person: str, *, agent: str | None = None) -> str:
    """A refusal's text. `person` is what happened and the person's next step, in their
    words, for the agent to pass on; `agent` is a separate sentence for the agent alone,
    which may name the tool to call next."""
    return person if agent is None else f"{person} {FOR_AGENT} {agent}"


def tool_annotations(tool: str) -> ToolAnnotations:
    """What the tool's registry row says it is: a read, or a write that asks, and whether
    that write can be undone."""
    row = BY_KEY[INTEGRATION_OF[tool]]
    write, gone = tool in row.writes, tool in row.destructive
    return ToolAnnotations(readOnlyHint=not write, destructiveHint=gone, openWorldHint=True)


async def begin(
    runtime: McpRuntime,
    ctx: Context,
    family: Family,
    tool: str,
    arguments: Mapping[str, object],
) -> Use:
    """Every check before the vendor, in the module's order; the key and place to use."""
    if INTEGRATION_OF.get(tool) != family.key:
        raise RuntimeError(f"{tool} is not in the {family.key} row of integration_registry")
    auth = await _auth(ctx)
    async with runtime.session_factory() as session:
        if not await switch_on(session, auth.tenant_id, "builtin_integrations"):
            raise ToolError(OFF.format(name=family.name))
    if tool in BY_KEY[family.key].writes:
        _shown_as_sent(tool, arguments)
        await _require_proof(runtime, auth, tool, arguments)
    place = await call_place(runtime, auth)
    async with runtime.session_factory() as session:
        found = await key_home.saved_key(session, place, family.key)
    if isinstance(found, NoKey):
        raise ToolError(no_key(family, place, found))
    return Use(place, found)


def _shown_as_sent(tool: str, arguments: Mapping[str, object]) -> None:
    """A write sends only what its card shows exactly as sent, whether or not a card was
    drawn for this call (a routine's write runs on its approval): the same refusal as the
    card's (`confirmation.integration_card`)."""
    try:
        integration_card(tool, arguments)
    except CardRefusal as refused:
        raise ToolError(str(refused)) from None


def no_key(family: Family, place: CallPlace, found: NoKey) -> str:
    """Why there is no key, as the person can act on it."""
    return key_home.no_key_text(family.name, place, found)


async def _require_proof(
    runtime: McpRuntime, auth: AuthIdentity, tool: str, arguments: Mapping[str, object]
) -> None:
    """Return only when this write's call was approved: by the routine's approval in its
    run, else by the person's press on the card for this call. A workflow step has
    neither."""
    if auth.workflow_run_id is not None:
        raise ToolError(NEEDS_CARD)
    if auth.routine_id is not None or auth.execution_id is not None:
        if auth.routine_id is None or auth.execution_id is None:
            raise ToolError(ROUTINE_UNAPPROVED)
        call = ToolCall(
            tool_use_id=f"integration-{uuid.uuid4()}",
            server_name=DAIMON_SERVER_NAME,
            tool_name=tool,
            input=dict(arguments),
        )
        ask = approval_for(
            runtime.session_factory,
            tenant_id=auth.tenant_id,
            routine_id=auth.routine_id,
            execution_id=auth.execution_id,
        )
        if not await ask(call):
            raise ToolError(ROUTINE_UNAPPROVED)
        return
    if auth.no_confirmation_surface and not card_satisfied(auth):
        raise ToolError(NEEDS_CARD)
    origin = await get_session_turn_origin(runtime, auth)
    if await session_card_gap(runtime, auth, origin, tool_name=tool) is not None:
        raise ToolError(NEEDS_CARD)


async def held_back(runtime: McpRuntime, place: CallPlace) -> str:
    """The tool left content out at `place` for its asker: noted for the private answer
    offer, and the sentence for `Answer.held_back`."""
    async with runtime.session_factory() as session, session.begin():
        await record_withheld(session, place)
    return HELD_BACK


__all__ = [
    "FOR_AGENT",
    "ROUTINE_WRITE",
    "Answer",
    "Family",
    "Table",
    "Use",
    "begin",
    "held_back",
    "no_key",
    "refusal",
    "tool_annotations",
    "write_description",
]
