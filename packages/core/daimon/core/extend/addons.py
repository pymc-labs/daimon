"""The add-on interface: what a package installed beside Daimon declares to add a read-only
tool family.

An add-on names one `FamilyDecl` under the entry-point group `GROUP`. The declaration carries
its adapter factory (`make_adapter`), so a family with no adapter cannot be declared. The
product, never the add-on, picks the `Binding` for the verified workspace: the connection and
namespace from the workspace's file, the settings from the operator's binding for that
workspace and connection. The adapter reads with it and never chooses a workspace, a
connection or an endpoint.

An adapter says whose each `Item` is: one account at the outside tool (`owner`, named by the
outside record, never by who asked) or a shared result under a declared label (`shared`).
It never names an organisation's groups; the product turns labels into readers.

The limits are part of the interface. The product checks each item's shape, keeps those the
asker may read, and only then applies `MAX_ITEMS` and `MAX_RESULT_BYTES` to what it shows, so
items a person may not read never push out the ones they may. A result of more than
`MAX_FETCHED_ITEMS` is refused whole: nothing from it is shown.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Final, Protocol

from daimon.core.ids import TenantId
from pydantic import BaseModel

API_VERSION: Final[tuple[int, int]] = (1, 0)
"""The interface's version, (major, minor). An add-on declares the version it was built
against: one of another major, or of a newer minor than this, is refused."""
GROUP: Final = "daimon.addons"
"""The entry-point group an add-on names its `FamilyDecl` under."""

MAX_ITEMS: Final = 50
"""Items one call shows, of those the asker may read."""
MAX_FETCHED_ITEMS: Final = 500
"""Items one call may return. A larger result is refused whole, never cut short."""
MAX_REF: Final = 200
"""Characters in an item's reference."""
MAX_TITLE: Final = 200
"""Characters in an item's title."""
MAX_TEXT: Final = 4_000
"""Characters in an item's text."""
MAX_RESULT_BYTES: Final = 65_536
"""UTF-8 bytes of the items one call shows, their reference, title, text, owner and label
added up."""
CALL_SECONDS: Final = 10.0
"""Seconds one call may take, building the adapter and reading included."""


@dataclass(frozen=True, slots=True)
class Binding:
    """Which connection a family reads through in one workspace. The product chooses it."""

    tenant_id: TenantId
    """The workspace the call is for. Opaque to the add-on."""
    connection: str
    """The connection the workspace's file names for the family."""
    provider: str
    """The family's provider: whose accounts an item's owner names."""
    namespace: str = ""
    """Where the provider's accounts live, such as one site of the outside tool."""
    settings: BaseModel | None = None
    """The operator's settings for this workspace and connection, validated with the family's
    `settings` model; None when the family declares none. Never a secret."""


@dataclass(frozen=True, slots=True)
class ReadTool:
    """One read-only tool of a family."""

    name: str
    """The tool's name as the agent calls it: 3 to 64 lowercase letters, digits and
    underscores, starting with a letter."""
    summary: str
    """One plain sentence, in a person's words, saying what the tool finds."""
    args: type[BaseModel]
    """The tool's arguments. The product validates a call's arguments with it before the
    adapter is built, and the tool's schema comes from it."""


@dataclass(frozen=True, slots=True)
class ReadCall:
    """One call of a read tool, as the adapter sees it."""

    args: BaseModel
    """The call's arguments, validated with the tool's `args` model."""
    subject: str | None
    """The asker's own account at the outside tool, or None when they have none linked. It
    names who asks; it never decides whose an item is."""
    in_dm: bool
    """True when the person asks in a direct message with Daimon."""


@dataclass(frozen=True, slots=True)
class Item:
    """One result. Exactly one of `owner` and `shared` is set."""

    ref: str
    """The outside tool's own reference for the record."""
    title: str
    text: str
    owner: str | None = None
    """The account at the binding's provider and namespace that the outside record names as
    its owner."""
    shared: str | None = None
    """A label the family declares, for a result shared beyond one account."""


class Adapter(Protocol):
    """What a family's `make_adapter` builds, once per call."""

    async def read(self, tool: str, call: ReadCall) -> Sequence[Item]:
        """The items the named tool finds for the call."""
        ...


@dataclass(frozen=True, slots=True)
class FamilyDecl:
    """One add-on's tool family, described once."""

    key: str
    """The family's key, which a workspace's file names to turn it on: lowercase letters,
    digits and underscores, starting with a letter."""
    title: str
    """The person's word for the outside tool, such as "notes"."""
    provider: str
    """Whose accounts an item's owner names: lowercase letters."""
    api_version: tuple[int, int]
    """The `API_VERSION` the add-on was built against."""
    tools: tuple[ReadTool, ...]
    labels: frozenset[str]
    """The labels a shared item may carry."""
    make_adapter: Callable[[Binding], Adapter]
    """Builds the adapter for one call, from the binding the product chose."""
    settings: type[BaseModel] | None = None
    """What an operator gives one binding, such as an endpoint or a project; never a
    secret. None when the family needs nothing."""


@dataclass(frozen=True, slots=True)
class Refusal:
    """An add-on that was not loaded, and why."""

    source: str
    """`<distribution>:<entry point>`."""
    why: str


@dataclass(frozen=True, slots=True)
class Loaded:
    """The families to offer, and every refusal with its reason."""

    families: tuple[FamilyDecl, ...] = ()
    refusals: tuple[Refusal, ...] = ()
    owners: Mapping[str, str] = field(default_factory=dict[str, str])
    """Each loaded tool's name, to the key of the family that owns it; read-only."""

    def __post_init__(self) -> None:
        # A frozen dataclass stops reassignment, not a change inside a dict it was given.
        object.__setattr__(self, "owners", MappingProxyType(dict(self.owners)))
