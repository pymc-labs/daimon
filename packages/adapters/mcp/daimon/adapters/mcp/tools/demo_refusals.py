"""Every reason server history's tools answer with no copied content, or with less than the
asker may read, in one table, and the words the agent reads for each.

Each reason has one entry (`REFUSALS`), classed by what helps (`Klass`): it passes by
itself, so the answer may say to try again, never "shortly"; it needs a person, so the answer
says who and what and never to try again; the asker can fix it by asking in a direct message;
the agent can fix it by changing the call, so the answer says what to change; or it is never
fixable, by design, so the answer says so and never to try again
(`packages/adapters/mcp/tests/test_demo_refusals.py`).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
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

type Reader = Literal["history", "addon"]
"""Whose words a call answers with: Server history's, or an add-on read's, which speak of the
add-on's shared results, never of copied history."""


@dataclass(frozen=True, slots=True)
class Refusal:
    """A reason's class; Server history's words for it, the first the one a call that cannot
    build answers with (``copying`` and ``nothing`` also have a search's); and an add-on
    read's own words, where they differ. A reason with no words is worded where it is
    decided: ``failed`` and ``held_unclear`` in `_copied_content` and `_channel_policy`, the
    switch's refusals in the capability gate; ``kept`` reads."""

    klass: Klass
    words: tuple[str, ...] = ()
    addon: str | None = None

    def said(self, reader: Reader) -> str:
        """The words a call of ``reader`` answers with for this reason."""
        return self.addon if reader == "addon" and self.addon is not None else self.words[0]


_CHANGING: Final = Refusal(
    "passes",
    (REFRESHING,),
    "Room permissions are changing, so I can't safely share add-on results yet; please try "
    "again after the changes finish.",
)

REFUSALS: Final[Mapping[Reason, Refusal]] = {
    "moved": _CHANGING,
    "withdrawn": _CHANGING,
    "lapsed": _CHANGING,
    "no_state": _CHANGING,
    "no_mark": _CHANGING,
    "no_roles": Refusal(
        "needs_person",
        (NO_ROLES,),
        "Shared add-on results can't be read on this server until a server admin names its "
        "internal roles: /agent-setup, then Who answers where, then Permissions, then Name your "
        "internal roles. Waiting will not change this.",
    ),
    "lasting": Refusal(
        "needs_person",
        (LASTING,),
        "Room permissions have not been available for more than "
        f"{int(UNUSABLE_LIMIT.total_seconds() // 60)} minutes, so shared add-on results can't "
        "be read. Ask whoever runs Daimon to look into it.",
    ),
    "stale": Refusal("passes", (MOVING,)),
    "kept": Refusal("passes"),
    "setting_up": Refusal("needs_person", (SETTING_UP,)),
    "not_kept": Refusal("needs_person", (NOT_KEPT,)),
    "copying": Refusal("passes", (COPYING, NOT_COPIED_YET)),
    "nothing": Refusal("never", (NOTHING, NO_MATCH)),
    "more_alone": Refusal("asker_can_fix", (ALONE,)),
    "no_caller": Refusal("never", (NOTHING,)),
    "app": Refusal(
        "never", (APP,), "Shared add-on results are read only for people, not for apps or bots."
    ),
    "too_wide": Refusal("agent_can_fix", (SEARCH_TOO_WIDE,)),
    "not_a_period": Refusal("agent_can_fix", (NOT_A_PERIOD,)),
    "failed": Refusal("passes"),
    "not_recorded": Refusal("passes", (NOT_RECORDED,)),
    "policy_unreadable": Refusal(
        "needs_person",
        (POLICY_UNREADABLE,),
        "The access settings for this server can't be read, so shared add-on results can't be "
        "read. Ask whoever runs Daimon to look into it.",
    ),
    "held_unclear": Refusal("passes"),
    "switch_unreadable": Refusal("passes"),
    "switch_off": Refusal("needs_person"),
    "elsewhere": Refusal("never"),
    "not_set_up": Refusal("needs_person"),
}
"""Each reason's class and words: adding a reason is one entry here."""


def refused(cause: Cause, *, lasting: bool) -> Reason:
    """The reason for a refusal of main's facts: ``no_roles`` as it is, ``lasting`` for any
    other cause once main's facts have been unusable past `UNUSABLE_LIMIT`."""
    return "lasting" if lasting and cause != "no_roles" else cause
