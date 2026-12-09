"""The scripted model and the operator: a conversation's tool calls and the operator's commands
written down, standing where a language model and an admin stand, with no API key.

A script is JSON (`Script`): steps, run in order. A `Turn` is a person of the test world asking
in a place of one of the demo's workspaces, with the tools the server offers them (`offered`) and
the calls the model makes for them. A call names one of the server's tools and its arguments
(the server checks them), the words its answer must hold (`has`) and must not hold (`lacks`),
whether the server refuses it (`refused`), and as a tool it does not offer (`not_offered`) or
as one whose feature is Off here (`turned_off`),
what to keep from the answer (`save`: a name and a pattern whose first group is kept), and a
name for the read receipt it leaves (`receipt`). An `Operator` step runs one `daimon` command
and checks its words and exit status; `{first}` and `{second}` in it stand for a seeded
workspace as two arguments, its platform and its id. A `ReceiptCheck` reads back the receipt a
named call left; no receipt may hold the script's `in_no_receipt` words. A later step's
arguments and checks may use `${name}`. Nothing is decided here: each call goes to the real
server, and each command is the real `daimon`.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path
from typing import Literal, Self

from daimon.core.features.registry import FEATURES
from pydantic import BaseModel, ConfigDict, Field, model_validator

__all__ = [
    "DEFAULT_SCRIPT",
    "OWN_DM",
    "Call",
    "Offered",
    "Operator",
    "ReceiptCheck",
    "ReceiptItemCheck",
    "Script",
    "Server",
    "Turn",
    "WorkspaceName",
]

DEFAULT_SCRIPT = Path(__file__).with_name("script.json")
OWN_DM = "dm"
"""The place of a turn in the person's own direct chat with Daimon; any other place is a room
of the turn's workspace, by name."""

type Argument = str | int
type WorkspaceName = Literal["first", "second"]
"""One of the demo's two seeded workspaces."""
type Server = Literal["on", "off"]
"""The demo's server with Demo chat on, or the second server, from the same image, with it off."""

_SAVED = re.compile(r"\$\{(\w+)\}")


def _fill(text: str, saved: Mapping[str, str]) -> str:
    """``text`` with each ``${name}`` replaced by what an earlier step saved as ``name``."""
    return _SAVED.sub(lambda found: saved[found[1]], text)


class _Shape(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class Call(_Shape):
    tool: str
    args: Mapping[str, Argument] = Field(default_factory=dict[str, Argument])
    has: tuple[str, ...] = ()
    lacks: tuple[str, ...] = ()
    save: Mapping[str, str] = Field(default_factory=dict[str, str])
    refused: bool = False
    """The server refuses the call: no tool runs, so it leaves no receipt."""
    not_offered: bool = False
    """It is refused as not offered: its whole answer is the one the server gives, in the same
    turn, for a tool name it does not have."""
    turned_off: str | None = None
    """It is refused because this feature (by its key) is Off here: its whole answer is the
    capability gate's own for this tool and that feature."""
    receipt: str | None = None
    """A name for the receipt the call leaves, which a later `ReceiptCheck` reads."""

    @model_validator(mode="after")
    def _refused_one_way(self) -> Self:
        if (self.not_offered or self.turned_off is not None) and not self.refused:
            raise ValueError(f"{self.tool}: a call not offered or turned off is refused")
        if self.not_offered and self.turned_off is not None:
            raise ValueError(f"{self.tool}: a call is refused as not offered or turned off")
        if self.turned_off is not None and self.turned_off not in FEATURES:
            raise ValueError(f"{self.tool}: no feature {self.turned_off!r}")
        return self

    def filled(self, saved: Mapping[str, str]) -> Call:
        """This call with each ``${name}`` in its arguments and checks filled in."""
        return self.model_copy(
            update={
                "args": {
                    k: _fill(v, saved) if isinstance(v, str) else v for k, v in self.args.items()
                },
                "has": tuple(_fill(words, saved) for words in self.has),
                "lacks": tuple(_fill(words, saved) for words in self.lacks),
            }
        )


class Offered(_Shape):
    """The tools the server must and must not offer a turn's credential: a tool is offered when
    `tools/list` lists it or the server's tool search finds it by its name."""

    has: tuple[str, ...] = ()
    lacks: tuple[str, ...] = ()


class Turn(_Shape):
    person: str
    place: str
    workspace: WorkspaceName = "first"
    server: Server = "on"
    offered: Offered | None = None
    calls: tuple[Call, ...] = ()


class Operator(_Shape):
    """One `daimon` command, run as the operator runs it, in the script's folder."""

    run: tuple[str, ...]
    """The command's arguments after `daimon`."""
    has: tuple[str, ...] = ()
    lacks: tuple[str, ...] = ()
    exit: int = 0
    save: Mapping[str, str] = Field(default_factory=dict[str, str])

    def filled(
        self, saved: Mapping[str, str], workspaces: Mapping[WorkspaceName, tuple[str, str]]
    ) -> Operator:
        """This step with ``${name}`` filled in, and each ``{first}`` or ``{second}`` argument
        replaced by that workspace's platform and id, as two arguments."""
        run: list[str] = []
        for arg in self.run:
            match arg:
                case "{first}":
                    run += workspaces["first"]
                case "{second}":
                    run += workspaces["second"]
                case _:
                    run.append(_fill(arg, saved))
        return self.model_copy(
            update={
                "run": tuple(run),
                "has": tuple(_fill(words, saved) for words in self.has),
                "lacks": tuple(_fill(words, saved) for words in self.lacks),
            }
        )


class ReceiptItemCheck(_Shape):
    """One item a receipt released: a person's own (``owner``, by login, recorded as their
    account here), a shared one (``label``), or neither, a record of the store."""

    owner: str | None = None
    label: str | None = None

    @model_validator(mode="after")
    def _one_reason(self) -> Self:
        if self.owner is not None and self.label is not None:
            raise ValueError("an item is released as its owner's or by its label, not both")
        return self


class ReceiptCheck(_Shape):
    """The receipt the call named ``after`` left: its outcome, exactly its items in order, and,
    when given, the file revision and the place (a turn's place, in that call's workspace)."""

    after: str
    outcome: Literal["released", "nothing", "refused"]
    items: tuple[ReceiptItemCheck, ...] = ()
    revision: int | None = None
    place: str | None = None


class Script(_Shape):
    in_no_receipt: tuple[str, ...] = ()
    """Words no receipt any call leaves may hold: what the notes say. A receipt records what was
    decided, never what was read."""
    steps: tuple[Turn | Operator | ReceiptCheck, ...]

    @model_validator(mode="after")
    def _receipts_named_before(self) -> Self:
        named: set[str] = set()
        for step in self.steps:
            match step:
                case Turn():
                    for call in step.calls:
                        if call.receipt is None:
                            continue
                        if call.refused or call.receipt in named:
                            raise ValueError(f"receipt {call.receipt!r} names no one receipt")
                        named.add(call.receipt)
                case ReceiptCheck() if step.after not in named:
                    raise ValueError(f"no call before it leaves receipt {step.after!r}")
                case _:
                    pass
        return self

    @classmethod
    def load(cls, path: Path = DEFAULT_SCRIPT) -> Script:
        return cls.model_validate_json(path.read_text(encoding="utf-8"))
