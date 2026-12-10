"""The scripted model: a conversation's tool calls written down, standing where a language model
stands, with no API key, and the steps an operator and Discord take between them.

A script is JSON (`Script`): steps, in order. A `Turn` is a person of the test world asking in a
place of a workspace, with the calls the model makes for them. A call names one of the server's
tools and its arguments (the server checks them), the words its answer must hold (`has`) and
must not hold (`lacks`), how often a text is in it exactly (`times`), the whole answer
(`equals`), the words the server
refuses it with (`refused`: the whole answer), and what to keep from the answer (`save`: a name
and a pattern whose first group is kept), and a `note` for whoever reads the script, which the
run ignores. A later step's arguments and checks may use `${name}`. Nothing is decided here:
each call goes to the real server.

The other steps stand for the rest of the stack, so one script proves a copy from start to
read: an operator's command (`Operator`), a change to the stand-in Discord server (`Standin`),
the copy worker killed, started or waited for (`CopyRun`), what the store holds of a server
(`Stored`), main's read of the server and the copy's directory (`Directory`), a gateway event
for the chat process's mark writer (`Gateway`), and a word nobody but its readers may find
(`Absent`, which stands for the turns it expands to).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue

__all__ = [
    "DEFAULT_SCRIPT",
    "OWN_DM",
    "PROOF_SCRIPT",
    "Absent",
    "Call",
    "CopyRun",
    "Directory",
    "Gateway",
    "Operator",
    "Script",
    "Standin",
    "Step",
    "Stored",
    "Turn",
    "Where",
    "Workspace",
    "fill",
]

DEFAULT_SCRIPT = Path(__file__).with_name("script.json")
PROOF_SCRIPT = Path(__file__).with_name("proof.json")
"""The copy's proof: a Discord server copied through the worker and read, against the stand-in."""
OWN_DM = "dm"
"""The place of a turn in the person's own direct chat with Daimon; any other place is a room
of the test world, by name."""

type Argument = str | int
type Workspace = Literal["first", "second", "copy"]
"""A seeded workspace: the demo's own (`first`), a second one with Demo chat off (`second`),
and the one whose Discord server the proof copies from the stand-in (`copy`)."""

_SAVED = re.compile(r"\$\{(\w+)\}")


def fill(text: str, saved: Mapping[str, str]) -> str:
    """``text`` with each ``${name}`` replaced by what an earlier step saved as ``name``."""
    return _SAVED.sub(lambda found: saved[found[1]], text)


def _filled(value: JsonValue, saved: Mapping[str, str]) -> JsonValue:
    if isinstance(value, str):
        return fill(value, saved)
    if isinstance(value, list):
        return [_filled(item, saved) for item in value]
    if isinstance(value, dict):
        return {key: _filled(item, saved) for key, item in value.items()}
    return value


class _Shape(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class Call(_Shape):
    tool: str
    args: Mapping[str, Argument] = Field(default_factory=dict[str, Argument])
    has: tuple[str, ...] = ()
    lacks: tuple[str, ...] = ()
    times: Mapping[str, int] = Field(default_factory=dict[str, int])
    equals: str | None = None
    refused: str | None = None
    save: Mapping[str, str] = Field(default_factory=dict[str, str])
    note: str = ""

    def filled(self, saved: Mapping[str, str]) -> Call:
        """This call with each ``${name}`` in its arguments and checks replaced."""
        return self.model_copy(
            update={
                "args": {
                    k: fill(v, saved) if isinstance(v, str) else v for k, v in self.args.items()
                },
                "has": tuple(fill(words, saved) for words in self.has),
                "lacks": tuple(fill(words, saved) for words in self.lacks),
                "equals": None if self.equals is None else fill(self.equals, saved),
            }
        )


class Where(_Shape):
    """A place a person asks from: a room by name or their own direct chat, and a thread of
    that room by its Discord id, public (reading as its room) or private (its own place)."""

    place: str
    thread: str | None = None
    public_thread: bool = False


class Turn(Where):
    person: str
    workspace: Workspace = "first"
    calls: tuple[Call, ...]


class Operator(_Shape):
    """A command an operator runs: ``daimon ...`` (the stack's own CLI) or ``python ...``,
    with the stack's settings and nothing else of the environment. ``{store}`` and
    ``{standin}`` in an argument are the store's address and the stand-in's, as the driver
    reaches them. Its output is checked as a call's answer is, and its exit status too."""

    run: tuple[str, ...]
    has: tuple[str, ...] = ()
    lacks: tuple[str, ...] = ()
    exit: int = 0
    save: Mapping[str, str] = Field(default_factory=dict[str, str])
    note: str = ""


class Standin(_Shape):
    """A change to the stand-in Discord server: ``control`` is POSTed to its ``/control``
    (`daimon.testing.discord_standin.app.Control`); with ``wait_for``, its ``/control`` is
    then looked at until a held request of that channel waits there. The last answer, as
    JSON, is checked as a call's answer is, and by what it holds (`ControlOut`): its request
    log's answers of each status (``answered``) and requests whose route starts with each
    text (``asked``), exactly; the server ids every request named (``servers``)."""

    control: Mapping[str, JsonValue] = Field(default_factory=dict[str, JsonValue])
    wait_for: str | None = None
    has: tuple[str, ...] = ()
    lacks: tuple[str, ...] = ()
    answered: Mapping[int, int] = Field(default_factory=dict[int, int])
    asked: Mapping[str, int] = Field(default_factory=dict[str, int])
    servers: tuple[str, ...] | None = None
    save: Mapping[str, str] = Field(default_factory=dict[str, str])
    note: str = ""

    def body(self, saved: Mapping[str, str]) -> JsonValue:
        return _filled(dict(self.control), saved)


class CopyRun(_Shape):
    """The copy worker: ``kill`` it, ``start`` it, ``wait_idle`` until it has nothing left
    to do, or let fifteen minutes pass for the copy's deadlines (``due``): its next pass for
    new messages, and, with ``continuing``, a run held back after a refusal, each checked to
    be due within that time first. With ``matches``, the store then holds exactly what the
    stand-in shows the bot."""

    action: Literal["kill", "start", "wait_idle", "due"]
    continuing: bool = False
    matches: bool = False
    note: str = ""


class Stored(_Shape):
    """What the store holds of the copy of ``stored`` (a server id), read as the store's
    login: ``days``, how many days it holds of each channel or thread, by its id;
    ``copied``, whether each one's own copy has ended; ``keep``, a footprint of every row of
    the server's workspace (its sources and their work, positions, marks and records), kept
    under that name; ``same_as``, the footprint kept under that name, unchanged. With
    ``rooms`` (ids), the footprint is of those channels' and threads' stored days only: each
    day's body and its chunks."""

    stored: str
    days: Mapping[str, int] = Field(default_factory=dict[str, int])
    copied: Mapping[str, bool] = Field(default_factory=dict[str, bool])
    keep: str | None = None
    same_as: str | None = None
    rooms: tuple[str, ...] = ()
    note: str = ""


class Directory(_Shape):
    """Main's read of the copied server and the copy's directory, in the driver's process.
    ``reconcile``: main reads the server and the directory is written from that read.
    ``change``: the gateway reports ``member`` as the stand-in now has them, and main folds it
    in place. With ``held`` the directory's writes wait from this step until a later
    `Directory` step that does not hold them."""

    action: Literal["reconcile", "change"]
    member: str | None = None
    held: bool = False
    note: str = ""


class Gateway(_Shape):
    """A gateway event of the copied server, delivered to the chat process's mark writer in
    the driver's process; the step ends once its marks are written. ``limit`` bounds the
    writer's day keys for this step (`MarksConfig.limit`)."""

    event: Literal["MESSAGE_UPDATE", "MESSAGE_DELETE", "THREAD_DELETE", "CHANNEL_DELETE"]
    data: tuple[Mapping[str, JsonValue], ...]
    limit: int | None = None
    note: str = ""

    def payloads(self, saved: Mapping[str, str]) -> list[dict[str, JsonValue]]:
        return [{key: _filled(item, saved) for key, item in one.items()} for one in self.data]


class Absent(_Shape):
    """``word`` is in no answer, newest read or search, of each person ``asked_by`` in each
    place ``where``."""

    word: str
    asked_by: tuple[str, ...]
    where: tuple[Where, ...]
    workspace: Workspace = "first"

    def turns(self) -> tuple[Turn, ...]:
        calls = (
            Call(tool="read_demo_records", args={"limit": 20}, lacks=(self.word,)),
            Call(tool="read_demo_records", args={"query": self.word}, lacks=(self.word,)),
        )
        return tuple(
            Turn(
                person=person,
                workspace=self.workspace,
                place=at.place,
                thread=at.thread,
                public_thread=at.public_thread,
                calls=calls,
            )
            for person in self.asked_by
            for at in self.where
        )


type Step = Turn | Operator | Standin | CopyRun | Stored | Directory | Gateway | Absent


class Script(_Shape):
    steps: tuple[Step, ...]

    @property
    def turns(self) -> tuple[Turn, ...]:
        """Every turn the script runs, those an `Absent` stands for included."""
        out: list[Turn] = []
        for step in self.steps:
            if isinstance(step, Turn):
                out.append(step)
            elif isinstance(step, Absent):
                out.extend(step.turns())
        return tuple(out)

    @classmethod
    def load(cls, path: Path = DEFAULT_SCRIPT) -> Script:
        return cls.model_validate_json(path.read_text(encoding="utf-8"))
