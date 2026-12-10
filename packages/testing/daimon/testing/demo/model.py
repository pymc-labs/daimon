"""The scripted model: a conversation's tool calls written down, standing where a language model
stands, with no API key.

A script is JSON (`Script`): turns, each a person of the test world asking in a place, and the
calls the model makes for them. A call names one of the server's tools and its arguments (the
server checks them), the words its answer must hold (`has`) and must not hold (`lacks`), and
what to keep from the answer (`save`: a name and a pattern whose first group is kept), and a
`note` for whoever reads the script, which the run ignores. A later call's arguments and checks
may use `${name}`. Nothing is decided here: each call goes to the
real server.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

__all__ = ["DEFAULT_SCRIPT", "OWN_DM", "Call", "Script", "Turn"]

DEFAULT_SCRIPT = Path(__file__).with_name("script.json")
OWN_DM = "dm"
"""The place of a turn in the person's own direct chat with Daimon; any other place is a room
of the test world, by name."""

type Argument = str | int
_SAVED = re.compile(r"\$\{(\w+)\}")


class _Shape(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class Call(_Shape):
    tool: str
    args: Mapping[str, Argument] = Field(default_factory=dict[str, Argument])
    has: tuple[str, ...] = ()
    lacks: tuple[str, ...] = ()
    save: Mapping[str, str] = Field(default_factory=dict[str, str])
    note: str = ""

    def filled(self, saved: Mapping[str, str]) -> Call:
        """This call with each ``${name}`` in its arguments and checks replaced by what an
        earlier answer saved as ``name``."""

        def fill(text: str) -> str:
            return _SAVED.sub(lambda found: saved[found[1]], text)

        return Call(
            tool=self.tool,
            args={k: fill(v) if isinstance(v, str) else v for k, v in self.args.items()},
            has=tuple(fill(words) for words in self.has),
            lacks=tuple(fill(words) for words in self.lacks),
            save=self.save,
            note=self.note,
        )


class Turn(_Shape):
    person: str
    place: str
    calls: tuple[Call, ...]


class Script(_Shape):
    turns: tuple[Turn, ...]

    @classmethod
    def load(cls, path: Path = DEFAULT_SCRIPT) -> Script:
        return cls.model_validate_json(path.read_text(encoding="utf-8"))
