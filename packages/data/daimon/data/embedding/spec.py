"""What one embedding specification is, its id, and the embedders a deployment may run.

A specification fixes what a vector is: the model, its revision, its width and five settings.
Its id is the hash of its canonical text, so a change of any field is another id, and
everything that names a specification (the pin, each vector) holds the id alone.

The registry keeps every specification that may be active somewhere, each with how to build
its embedder, which runs on the deployment's own machine: no text leaves it and nothing is
charged. An entry leaves the code only after a release in which no deployment's pin names it.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final

from daimon.data.demo.embedder import WIDTH, MadeUpEmbedder
from daimon.data.embed import Embedder

__all__ = ["REGISTRY", "SETTINGS", "EmbeddingSpec", "Registered", "Setting", "embedder_for"]

type Setting = str | int | float | bool

#: The settings every specification names, and no other: how the model's outputs are pooled,
#: whether the vector is scaled to length 1, the most tokens of a text it reads, the text put
#: before each chunk, and the runtime that runs it.
SETTINGS: Final = ("pooling", "normalize", "max_tokens", "prefix", "runtime")


@dataclass(frozen=True)
class EmbeddingSpec:
    """One specification. ``settings`` holds exactly the keys of ``SETTINGS``."""

    model: str
    revision: str
    width: int
    settings: Mapping[str, Setting]

    def __post_init__(self) -> None:
        if sorted(self.settings) != sorted(SETTINGS):
            raise ValueError(
                "an embedding specification's settings are exactly pooling, normalize, "
                f"max_tokens, prefix and runtime, not {', '.join(sorted(self.settings))}"
            )
        object.__setattr__(self, "settings", MappingProxyType(dict(self.settings)))

    def canonical(self) -> str:
        """The specification as JSON: keys sorted, no spaces, ASCII only."""
        fields = {
            "model": self.model,
            "revision": self.revision,
            "width": self.width,
            "settings": dict(self.settings),
        }
        return json.dumps(fields, sort_keys=True, separators=(",", ":"), ensure_ascii=True)

    @property
    def id(self) -> str:
        """``e1-`` and the first 16 hex digits of the SHA-256 of ``canonical()``."""
        return "e1-" + hashlib.sha256(self.canonical().encode()).hexdigest()[:16]


@dataclass(frozen=True)
class Registered:
    """A registered specification and how to build its embedder."""

    spec: EmbeddingSpec
    build: Callable[[], Embedder]


#: The made-up embedder: a hash of each text, for the demo and the tests.
MADE_UP: Final = EmbeddingSpec(
    model="made-up",
    revision="1",
    width=WIDTH,
    settings={
        "pooling": "mean",
        "normalize": True,
        "max_tokens": 256,
        "prefix": "",
        "runtime": "made-up",
    },
)

#: Every specification a deployment may run, by id.
REGISTRY: Final[Mapping[str, Registered]] = MappingProxyType(
    {r.spec.id: r for r in (Registered(MADE_UP, MadeUpEmbedder),)}
)


def embedder_for(spec_id: str) -> Embedder | None:
    """A new embedder of the specification ``spec_id``, or None where it is not registered."""
    registered = REGISTRY.get(spec_id)
    return None if registered is None else registered.build()
