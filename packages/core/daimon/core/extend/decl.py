"""What a tool says about itself: the facts about one call that decide whether it may act.

A tool is described once, by a `ToolDecl`. The change runner (`daimon.core.changes`) reads
the facts below. It decides a call from what kind of act it is (`OpEffect`), who reads what
it writes (`OpDestination`) and whether it opens access (`OpDecl.opens_access`). It journals
the change with its tool's name, its operation's code and how it is undone (`UndoDecl`).

Whether a call reaches people outside the workspace is read from its destination, never
from its effect or its name: a send or a publish whose result only the readers of the thing
written can read stays inside the workspace.

A declaration that breaks a rule of its type is refused when it is made, with
`DeclarationRefused`, so a wrong one fails where it is written and never when a call runs.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

from daimon.core.errors import DaimonError

OpEffect = Literal["read", "write", "send", "publish", "configure"]
"""What kind of act one call is.

- `read`: changes nothing.
- `write`: any change that is none of the three below, such as a stored record given a
  new title.
- `send`: posts a message or delivers something to people.
- `publish`: puts something behind a link, such as a report or a notebook. Who may open
  the link is the destination, not the effect.
- `configure`: changes how Daimon is set up: a setting, an agent (its prompt included), a
  rule or a connection.

Every effect but `read` is a change (`OpDecl.changes`). Who reads the result is
`OpDestination`, never the effect.
"""

OpDestination = Literal["none", "target", "recipients", "anyone"]
"""Who reads what the call writes.

- `none`: nobody; the call writes nothing anyone can read. Only a read has it.
- `target`: the people who may already read the thing written, and no one else. A tool
  that can reach only the workspace's own members and rooms is `target`: a post in one of
  its rooms, a direct message to a member, a stored record.
- `recipients`: people the call names, who may be outside the workspace, such as an email
  address or an invitee's sign-in link. Mail to a colleague through a mail tool is still
  `recipients`.
- `anyone`: anyone who holds its link can open it, with no check of who they are.

`recipients` and `anyone` can reach people outside the workspace; `none` and `target`
cannot.
"""

UndoHow = Literal["restore", "none", "take_down"]
"""How a change is undone.

- `restore`: put back the values the change replaced, captured before it acted, and only
  while the thing is still at the version the change left, so an undo never overwrites a
  later change.
- `none`: it cannot be undone; the change still acts and says that it cannot be undone.
- `take_down`: what the change put outside Daimon (a published notebook) is taken down, only
  while it is still the version the change made; nothing earlier is brought back.
"""

_CODE = re.compile(r"[a-z][a-z0-9_]*")


class DeclarationRefused(DaimonError, ValueError):
    """A declaration that breaks a rule of its type; `code` names the rule."""

    def __init__(
        self,
        code: Literal["code_malformed", "change_without_undo", "change_without_destination"],
        detail: str,
    ) -> None:
        super().__init__(detail)
        self.code = code


@dataclass(frozen=True, slots=True)
class UndoDecl:
    """How a change is undone."""

    how: UndoHow


NOT_UNDOABLE = UndoDecl("none")
"""The undo of a change that cannot be undone. A declaration names it on purpose; it is
never a default."""


@dataclass(frozen=True, slots=True)
class OpDecl:
    """What one call of a tool does.

    Refused when it is made (`DeclarationRefused`): a `code` of any other form
    (`code_malformed`), and a change with no undo (`change_without_undo`) or with the
    destination `none` (`change_without_destination`).
    """

    effect: OpEffect
    """What kind of act the call is."""
    code: str
    """The operation's stable code, such as `rename` or `edit_note`: lowercase letters,
    digits and underscores, starting with a letter. It is stored and used as a key, and no
    person reads it."""
    undo: UndoDecl | None = None
    """How the change is undone. A read needs none. Every change declares one, and
    `NOT_UNDOABLE` when it cannot be undone."""
    destination: OpDestination = "none"
    """Who reads what the call writes. Every change names one other than `none`."""
    opens_access: bool = False
    """True when, after the call, a person, an agent or an outside party can read or do
    something they could not just before. Room to spend is not access: a budget, a limit or a
    credit that only bounds spending opens none. A tool with no parts says true when any call
    of it can open access."""

    def __post_init__(self) -> None:
        if not _CODE.fullmatch(self.code):
            raise DeclarationRefused("code_malformed", f"{self.code!r} is not a lowercase code")
        if self.changes and self.undo is None:
            raise DeclarationRefused(
                "change_without_undo",
                f"{self.code!r} changes something: declare its undo, NOT_UNDOABLE if it has none",
            )
        if self.changes and self.destination == "none":
            raise DeclarationRefused(
                "change_without_destination",
                f"{self.code!r} changes something: declare who reads what it writes",
            )

    @property
    def changes(self) -> bool:
        """True for every effect but `read`."""
        return self.effect != "read"


@dataclass(frozen=True, slots=True)
class ToolDecl:
    """One tool, described once."""

    name: str
    """The tool's name as the agent calls it."""
    summary: str
    """One plain sentence a person may read, in a person's words, saying what the tool does.
    It names no tool and no argument."""
    op: OpDecl
    """What one call of the tool does."""
