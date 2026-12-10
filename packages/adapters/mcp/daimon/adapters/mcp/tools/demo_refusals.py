"""Every reason server history's tools answer with no copied content, or with less than the
asker may read, in one table, and the words the agent reads for each.

Each reason is classed by what helps (`Klass`): it passes by itself, so the answer may say to
try again, never "shortly"; it needs a person, so the answer says who and what and never to
try again; the asker can fix it by asking in a direct message; the agent can fix it by
changing the call, so the answer says what to change; or it is never fixable, by design, so
the answer says so and never to try again. A test finds the reasons from the code (the
fence's causes, a stale read, the copy's states, every refusal the tools can reach, the
switch's refusals) and fails on one this table does not class
(`packages/adapters/mcp/tests/test_demo_refusals.py`).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final, Literal

from daimon.adapters.mcp.tools.receipted import NOT_RECORDED
from daimon.data.read_tool import COPYING, NOT_COPIED_YET, CopyState
from daimon.data.store import UNUSABLE_LIMIT, Cause

type Klass = Literal["passes", "needs_person", "asker_can_fix", "agent_can_fix", "never"]
"""Passes by itself; needs a person to act; the asker can fix it by asking in a direct
message; the agent can fix it by changing the call; never, by design."""

type Reason = (
    Cause
    | CopyState
    | Literal[
        "lasting",
        "stale",
        "copying",
        "nothing",
        "more_alone",
        "no_caller",
        "app",
        "too_wide",
        "not_a_period",
        "failed",
        "not_recorded",
        "policy_unreadable",
        "held_unclear",
        "switch_unreadable",
        "switch_off",
        "elsewhere",
        "not_set_up",
    ]
)
"""Why a call answered with no copied content.

The fence's causes (`daimon.data.store.Cause`), ``lasting`` for any of them once main's facts
have been unusable past `UNUSABLE_LIMIT`, and ``stale`` for the directory, the content or a
member's account erased (the workspace's erasure generation) moving under every build. The
copy's states (`daimon.data.read_tool.CopyState`; ``kept`` reads).
``copying``: nothing was found while part of what the asker may read is still being copied,
search or not. ``nothing``: the copy is kept and nothing the asker may read here is in it, or
matches. ``more_alone``: the asker holds a
room the conversation's audience may not read (`AudienceContext.reads_more_alone`), said
whatever the read found. ``no_caller``: no live turn, one in
another server, a private thread or a place the directory does not know. ``app``: the asker
is an app. ``too_wide``: past the read's deadline. ``not_a_period``: the agent's dates were
wrong. ``failed``: an error the tool did not expect (`_copied_content.FAILED`).
``not_recorded``: the call's receipt could not be written, so nothing was let out
(`receipted.NOT_RECORDED`).
``policy_unreadable``: the stored access settings do not parse, which stays so until they are
saved again. ``held_unclear``: the agent answers in more than one channel kept to it at once,
so the call's channel cannot be told. The switch's
refusals, from the capability gate: it could not be read, Server history is off, it is not
offered on this platform at all (``elsewhere``), or the deployment lacks the data store."""

NOTHING: Final = "Nothing in server history is readable for the person asking, here."
NO_MATCH: Final = "Nothing in server history that the person asking may read here matches that."
MOVING: Final = "Server history was changing while I read it, so nothing was read. Ask again."
REFRESHING: Final = (
    "Room permissions are changing, so I can't safely search this history yet; please try "
    "again after the changes finish."
)
"""The answer while main's room facts do not let a read in, for a cause that passes by
itself, once the call's wait for them is over."""
NO_ROLES: Final = (
    "Copied history can't be read on this server until a server admin names its internal "
    "roles: /agent-setup, then Who answers where, then Permissions, then Name your internal "
    "roles. Waiting will not change this."
)
LASTING: Final = (
    "Room permissions have not been available for more than "
    f"{int(UNUSABLE_LIMIT.total_seconds() // 60)} minutes, so copied history can't be read. "
    "Ask whoever runs Daimon to look into it."
)
SETTING_UP: Final = (
    "Copied history for this server is still being set up, so none of it can be read yet. "
    "Ask whoever runs Daimon when it will be ready."
)
NOT_KEPT: Final = (
    "Copied history for this server is no longer kept, so none of it can be read. "
    "Ask whoever runs Daimon about it."
)
ALONE: Final = (
    "Answers here show only what everyone in this room may read. The person asking may read "
    "more in a direct message."
)
"""A fact for the agent, added exactly when the asker holds a room this conversation's
audience may not read, never by what matched: the agent mentions it only when little or
nothing was found, or when the person asks for more."""
APP: Final = "Copied history is read only for people, not for apps or bots."
POLICY_UNREADABLE: Final = (
    "The access settings for this server can't be read, so copied history can't be read. Ask "
    "whoever runs Daimon to look into it."
)
SEARCH_TOO_WIDE: Final = (
    "That search took too long, so nothing was returned. Ask again for a shorter period, "
    "for example one month."
)
NOT_A_PERIOD: Final = (
    "since or until was not a date like 2026-03-01, or since came after until. Correct the "
    "argument and call again. If the person's period is unclear (for example 'last spring'), "
    "ask them which days they mean, in their own words."
)
"""The answer to a period the agent wrote wrong: the agent repairs it, and asks the person
only when the period they named is unclear."""

#: An add-on read's own words for the same reasons: they speak of the add-on's shared results,
#: never of copied history, and keep the class of their copied-history twin (`Built`).
ADDON_APP: Final = "Shared add-on results are read only for people, not for apps or bots."
ADDON_POLICY_UNREADABLE: Final = (
    "The access settings for this server can't be read, so shared add-on results can't be "
    "read. Ask whoever runs Daimon to look into it."
)
ADDON_NO_ROLES: Final = (
    "Shared add-on results can't be read on this server until a server admin names its "
    "internal roles: /agent-setup, then Who answers where, then Permissions, then Name your "
    "internal roles. Waiting will not change this."
)
ADDON_LASTING: Final = (
    "Room permissions have not been available for more than "
    f"{int(UNUSABLE_LIMIT.total_seconds() // 60)} minutes, so shared add-on results can't be "
    "read. Ask whoever runs Daimon to look into it."
)
ADDON_REFRESHING: Final = (
    "Room permissions are changing, so I can't safely share add-on results yet; please try "
    "again after the changes finish."
)

CLASSES: Final[Mapping[Reason, Klass]] = {
    "moved": "passes",
    "withdrawn": "passes",
    "lapsed": "passes",
    "no_state": "passes",
    "no_mark": "passes",
    "no_roles": "needs_person",
    "lasting": "needs_person",
    "stale": "passes",
    "kept": "passes",
    "setting_up": "needs_person",
    "not_kept": "needs_person",
    "copying": "passes",
    "nothing": "never",
    "more_alone": "asker_can_fix",
    "no_caller": "never",
    "app": "never",
    "too_wide": "agent_can_fix",
    "not_a_period": "agent_can_fix",
    "failed": "passes",
    "not_recorded": "passes",
    "policy_unreadable": "needs_person",
    "held_unclear": "passes",
    "switch_unreadable": "passes",
    "switch_off": "needs_person",
    "elsewhere": "never",
    "not_set_up": "needs_person",
}
"""Each reason's class."""

WORDS: Final[Mapping[Reason, tuple[str, ...]]] = {
    "moved": (REFRESHING, ADDON_REFRESHING),
    "withdrawn": (REFRESHING, ADDON_REFRESHING),
    "lapsed": (REFRESHING, ADDON_REFRESHING),
    "no_state": (REFRESHING, ADDON_REFRESHING),
    "no_mark": (REFRESHING, ADDON_REFRESHING),
    "no_roles": (NO_ROLES, ADDON_NO_ROLES),
    "lasting": (LASTING, ADDON_LASTING),
    "stale": (MOVING,),
    "setting_up": (SETTING_UP,),
    "not_kept": (NOT_KEPT,),
    "copying": (COPYING, NOT_COPIED_YET),
    "nothing": (NOTHING, NO_MATCH),
    "more_alone": (ALONE,),
    "no_caller": (NOTHING,),
    "app": (APP, ADDON_APP),
    "policy_unreadable": (POLICY_UNREADABLE, ADDON_POLICY_UNREADABLE),
    "too_wide": (SEARCH_TOO_WIDE,),
    "not_a_period": (NOT_A_PERIOD,),
    "not_recorded": (NOT_RECORDED,),
}
"""The words for each reason, the copy's own notices for ``copying`` (`daimon.data.read_tool`).
Copied history's words come first; an add-on read's own follow where it has them (`Built`).
``kept`` reads; a rename or an undo whose builds ran out says the change runner's not-found
words; ``failed``, ``held_unclear`` and the switch's refusals are worded where they are
decided (`_copied_content`, `_channel_policy`, the capability gate)."""


def refused(cause: Cause, *, lasting: bool) -> Reason:
    """The reason for a refusal of main's facts: ``no_roles`` as it is, ``lasting`` for any
    other cause once main's facts have been unusable past `UNUSABLE_LIMIT`."""
    return "lasting" if lasting and cause != "no_roles" else cause
