"""How a turn's hold travels on its own Daimon MCP credential.

A held turn (`daimon.core.turn_hold.TurnHold`) mounts a chat credential whose
signed claim names the channel it is held to. The MCP server trusts the claim
only when it matches the registry row, so the three helpers here serve both
sides: the minter writes the claim, the vault and the session snapshot name the
credential by its key, and the verifier reads the claim back. Pure: no I/O.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Collection, Mapping
from types import MappingProxyType
from typing import Final, cast

from daimon.core.capability_tools import WORKFLOW_STEP_TOOLS
from daimon.core.turn_hold import TurnHold

#: Signed JWT claim that carries a held turn's hold: `{platform, channel_id, client}`.
HOLD_CLAIM: Final = "daimon_hold"

#: The search transform's two proxies. They carry no data of their own: a
#: proxied call re-enters the identity middleware under the inner tool's name,
#: where `held_tool_refusal` judges it.
HELD_PROXY_TOOLS: Final = frozenset({"search_tools", "call_tool"})

HELD_TOOL_ALLOWLIST: Final[Mapping[str, str]] = MappingProxyType(
    {
        # Channel tools: they authorize against the channel policy, which applies
        # the hold, so a held turn reads and posts only inside its channel.
        "list_channels": "channel listing, filtered by the channel policy",
        "read_channel": "reads channel messages through the channel policy",
        # Host memory: a held credential resolves only its channel's store.
        "memory_view": "touches only the held channel's memory",
        "memory_create": "touches only the held channel's memory",
        "memory_str_replace": "touches only the held channel's memory",
        "memory_delete": "touches only the held channel's memory",
        "read_thread": "reads a thread through the channel policy",
        "get_message": "reads one message through the channel policy",
        "list_threads": "lists a channel's threads through the channel policy",
        "search_messages": "searches messages through the channel policy",
        "parse_link": "pure link parsing; reads nothing",
        "send_message": "posts to a channel through the channel policy",
        "create_thread": "opens a thread under a channel through the channel policy",
        "rename_thread": "renames a thread the channel policy lets the caller post in",
        "edit_message": "edits only a message the agent itself posted",
        "approve_reach": "asks the requester on a card; posts nothing itself",
        "set_never_tag": "sets only the caller's own never-tag choice; touches nothing else",
        "delete_message": "deletes only a message the agent itself posted",
        "delete_reply": "deletes only messages the agent itself posted, one at a time",
        "archive_thread": "archives only a thread the agent opened",
        "delete_thread": "removes only the agent's own messages from a thread it opened",
        # The reshaped posting tools run the same internals, so the same policy applies.
        "post": "posts to a channel or opens a thread through the channel policy",
        # The reshaped tidy tools run the tidy tools above, each part under its rules.
        "fix_post": "edits, renames or archives only what the agent posted or opened",
        "delete_post": "deletes only the agent's own posts, on the requester's card",
        # The conversation itself.
        "where_am_i": "describes the current place; applies the hold to what it lists",
        # Timers resume the same thread, as the person who asked.
        "create_timer": "resumes this same thread once, as the requester",
        "list_timers": "lists the caller's own timers",
        "cancel_timer": "cancels one of the caller's own timers",
        # The reshaped timer tools: in a held turn each reaches only reminders, and
        # refuses a routine or a watch itself.
        "schedule": "sets a reminder in this same thread; a routine is refused",
        "schedules": "lists, shows and removes the caller's own reminders; nothing else",
        # The caller's own sessions and transcripts, read through the channel policy.
        "list_sessions": "lists the caller's own conversations",
        "get_session": "reads one of the caller's own conversations",
        "list_session_events": "reads the caller's own transcript through the read policy",
        # Publishing the conversation's own sandbox output waits for the requester's
        # approval card. These two only mint an upload URL for it: they create no
        # agent and no token. `publish_report` is not here: it publishes an agent's
        # reader, which copies the agent's prompt and skills and mints an agent token.
        "create_notebook_upload_url": "scratch notebook upload, only after the requester approves",
        "create_attachment_upload_url": "attachment upload, only after the requester approves",
        # A report is refused inside `publish`, as `publish_report` is held out above.
        "publish": "a scratch notebook or attachment upload, after the requester approves",
        # Dynamic skills: only this session's recorded skills, the text On attaches.
        "list_loadable_skills": "lists only this conversation's own recorded skills",
        "load_skill": "reads only this conversation's own recorded skills, as On attaches them",
        # Connections: only what an admin allowed in front of people from outside
        # (`connections.agent_use`). The other tools that manage connections stay out.
        "change_connection": "only opens or closes a connection in the held channel, on an "
        "admin's press, whose standing is read anew; all else it does is refused",
        "what_can_i_use": "lists only the connections an admin allowed in such a room",
        "find_tools": "searches only the tools of the connections above",
        "use_tool": "runs only a tool with full access, on the connections above",
        "make_change": "the same tools as use_tool; one that asks first is refused",
        "read_skill": "reads only an approved skill of the connections above",
        "read_knowledge": "reads only the knowledge of the connections above",
        # Pure utilities.
        "now": "wall-clock time; reads nothing",
        "convert": "time-zone conversion; reads nothing",
        # A workflow step's own tools (`step_tools.grant`): each acts only on a running
        # attempt of a run that runs as the caller. `ask_human` stays out: its card can
        # reach someone outside the channel, so a step that can ask is refused at a held
        # place (`workflows.place.admit_step`).
        "complete_step": "records the caller's own running step's result; reaches nothing else",
        "fail_step": "ends the caller's own running step; reaches nothing else",
        "finish_early": "ends the caller's own running run early; reaches nothing else",
        "step_context": "reads the caller's own running step's brief facts; nothing else",
    }
)


def held_tool_refusal(tool_name: str) -> str | None:
    """Why a held turn may not call `tool_name`, or None when it may: the words the MCP server
    refuses the call with, and a card that could only end there is refused with first."""
    if tool_name in HELD_TOOL_ALLOWLIST or tool_name in HELD_PROXY_TOOLS:
        return None
    return (
        "This conversation is limited to its own channel, so that tool isn't "
        "available here. Tell the person it can't be done from this conversation."
    )


#: The workflow step tools a held step keeps (all but `ask_human`).
HELD_STEP_TOOLS: Final = WORKFLOW_STEP_TOOLS & HELD_TOOL_ALLOWLIST.keys()


def step_tools_for(hold: TurnHold | None) -> frozenset[str]:
    """The step tools a workflow step's credential lists by name, held or not."""
    return WORKFLOW_STEP_TOOLS if hold is None else HELD_STEP_TOOLS


def held_catalogue(tools: Collection[str]) -> frozenset[str]:
    """The part of a captured Daimon MCP catalogue a held credential lists."""
    return frozenset(tools) & {*HELD_TOOL_ALLOWLIST, *HELD_PROXY_TOOLS}


#: Relayed connectors a held turn may use, by server key. A connector is the
#: agent's own, never vetted against the hold, so none is: it fails closed.
HELD_CONNECTOR_ALLOWLIST: Final[frozenset[str]] = frozenset()


def held_connectors(keys: Collection[str]) -> frozenset[str]:
    """The relayed connectors a held credential reaches (`daimon.core.connector_relay`)."""
    return frozenset(keys) & HELD_CONNECTOR_ALLOWLIST


_CLAIM_KEYS: Final = frozenset({"platform", "channel_id", "client"})
_RELAY_CLAIM_KEYS: Final = _CLAIM_KEYS | {"relay"}


def hold_claim(hold: TurnHold) -> dict[str, str | bool]:
    """The value signed under `HOLD_CLAIM`."""
    claim: dict[str, str | bool] = {
        "platform": hold.platform,
        "channel_id": hold.channel_id,
        "client": hold.client,
    }
    if hold.relay:
        claim["relay"] = True
    return claim


def parse_hold_claim(raw: object) -> TurnHold:
    """The hold a claim value names. Raises `ValueError` for anything but the exact shape."""
    if not isinstance(raw, Mapping):
        raise ValueError("hold claim is not an object")
    claim = cast("Mapping[str, object]", raw)
    platform, channel_id, client = (claim.get(key) for key in ("platform", "channel_id", "client"))
    relay = "relay" in claim
    if (
        frozenset(claim) not in (_CLAIM_KEYS, _RELAY_CLAIM_KEYS)
        or ("relay" in claim and claim["relay"] is not True)
        or not isinstance(platform, str)
        or not isinstance(channel_id, str)
        or not isinstance(client, bool)
        or not platform
        or not channel_id
    ):
        raise ValueError("hold claim has the wrong shape")
    return TurnHold(platform=platform, channel_id=channel_id, client=client, relay=relay)


def hold_metadata_value(hold: TurnHold) -> str:
    """The hold as credential metadata, which holds strings only."""
    return json.dumps(hold_claim(hold), sort_keys=True, separators=(",", ":"))


def hold_from_metadata(value: str | None) -> TurnHold | None:
    """The hold recorded in credential metadata, or None for an unheld credential.

    Raises `ValueError` for a recorded hold that cannot be read: a caller must
    never read that as "unheld" and mint an unrestricted credential in its place.
    """
    if value is None:
        return None
    return parse_hold_claim(json.loads(value))


def hold_key(hold: TurnHold | None) -> str | None:
    """A stable name for one hold, recorded in credential metadata and the session snapshot."""
    if hold is None:
        return None
    return (
        f"{hold.platform}:{hold.channel_id}:{'client' if hold.client else 'member'}"
        f"{':relay' if hold.relay else ''}"
    )


#: The pattern of what `hold_vault_suffix` returns.
HOLD_VAULT_SUFFIX: Final = r":hold:[a-z]+:[0-9a-f]{20}:(?:client|member)(?::relay)?"


def hold_vault_suffix(hold: TurnHold) -> str:
    """The part of a held vault's display name that tells holds apart.

    The channel id is hashed so a long Teams conversation id never makes the
    name unbounded; the name only has to be unique per hold, and the credential
    metadata keeps the exact hold.
    """
    digest = hashlib.sha256(hold.channel_id.encode()).hexdigest()[:20]
    return (
        f":hold:{hold.platform}:{digest}:{'client' if hold.client else 'member'}"
        f"{':relay' if hold.relay else ''}"
    )
