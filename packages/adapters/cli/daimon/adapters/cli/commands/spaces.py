"""`daimon spaces check | apply | export-yaml`: a workspace's Spaces, from a Spaces file.

A Spaces file is YAML as `daimon.core.spaces.load_yaml_spaces_doc` reads it: each Space's
roles, pinned rooms and what it holds, the rooms whose chat is never read
(`excluded_rooms`), `resolved_repo_ids`, `why` and `approved_by`. Everything particular to a
deployment (its Spaces, rooms, roles and repositories) comes from the file. A repository
may be named `owner/name` when the workspace has connected it. A Space's old settings
(`meetings`, `drive`, `integrations`) open nothing: a file may keep each as stored or remove
it, never add or change one, and what it keeps is saved as stored.

- `check FILE [--full]` changes nothing. Totals and refusals come first, then a few
  examples of each list (`--full` shows them all): what `apply` would change; which rooms
  and people would reach more or less once Spaces are On, by Space, shared thing and chat
  (from Daimon's Discord facts, when fresh, and the audience hold's room facts); rooms,
  roles and repositories the file names that do not exist; pins that drifted from the
  stored Spaces; and the `apply` command, bound to the settings revision it read and to
  the policy it showed. It exits 3 when that command would be refused, 0 otherwise, and 1
  when it cannot check. Which keys and sign-ins a person uses is not evaluated.
- `apply FILE --base REV:DIGEST:PROPOSAL` writes the policy with `set_access_policy(base=...)`
  as a numbered revision, with the named Spaces' rows and pinned rooms, in one transaction.
  A change to the stored settings, the file or its repositories since `check` is refused.
  While the workspace's spaces switch is not On it needs `--stage-only`, which stores the
  Spaces without changing what any place reaches (`daimon.core.space_access.load_spaces`)
  and warns of rooms and roles it cannot find; while it is On, `--stage-only` is refused,
  and so is a room or role that cannot be found.
- `export-yaml` writes the stored Spaces as a Spaces file that `check` reads back unchanged.

Hidden: it runs whatever the switch says, because an operator checks and stages Spaces
before switching them on. Output names rooms, roles and repositories, never a key's value
or a token.
"""

from __future__ import annotations

import dataclasses
import json
import os
import sys
import tempfile
import uuid
from collections.abc import Hashable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic
from typing import Annotated, Any, Final, Literal, NamedTuple, Never, cast

import typer
import yaml
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import GUILD_OPTION, TENANT_OPTION
from daimon.adapters.cli.output import write_all
from daimon.adapters.cli.runtime import build_runtime
from daimon.adapters.cli.tenant import TenantSelector, discover_tenant, resolve_tenant_override
from daimon.core.access_policy import TenantAccessPolicy, agent_invoker_roles
from daimon.core.agent_names import (
    AgentNameResolutionError,
    catalog_agent_spelling,
    same_configured_agent,
)
from daimon.core.agent_ownership import agent_records_in_transaction, lock_agent_names
from daimon.core.audience_facts import AudienceChannel, AudienceMember, compute_room_facts
from daimon.core.channel_visibility import DiscordOverwrite
from daimon.core.config import Settings, load_settings
from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import is_database_io_failure
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.observability import redact_text
from daimon.core.place_decision import room_facts_for
from daimon.core.signed_contents import SIGNED_ROOM_TYPES
from daimon.core.spaces import (
    CARRIED_KEYS,
    HELD_PATH,
    STALE,
    WORKSPACE,
    Audience,
    Call,
    SpacesDocument,
    SpaceSpec,
    SpacesSnapshot,
    _same,  # pyright: ignore[reportPrivateUsage]
    canonical_policy_sha256,
    carried_added_or_changed,
    load_yaml_spaces_doc,
    spaces_of,
    with_stored_carried,
)
from daimon.core.spaces_convert import convert_space
from daimon.core.stores import spaces as space_store
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    PolicyBase,
    audience_mode,
    load_access_policy_and_revision,
    lock_policy_writes_exclusive_retrying,
    set_access_policy,
    spaces_on,
)
from daimon.core.stores.agent_files import list_agent_files
from daimon.core.stores.audience_facts import read_status
from daimon.core.stores.discord_raw_facts import StoredRawFacts, read_raw_facts
from daimon.core.stores.github_connected_repos import agent_repo_summary
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.runtime_manifest import ProviderRuntimeConfigurationError
from daimon_door import JsonValue
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

spaces_app = typer.Typer(
    help="See, check and apply a workspace's Spaces.", hidden=True, no_args_is_help=True
)

_FILE = typer.Argument(help="The Spaces file (YAML).", dir_okay=False)
_BASE = typer.Option(
    "--base",
    help="What `daimon spaces check` printed (REV:DIGEST:PROPOSAL). Apply refuses when the "
    "access settings, the file or its repositories changed since.",
)
_STAGE_ONLY = typer.Option(
    "--stage-only",
    help="Store the Spaces without changing what any room or person reaches. Needed while "
    "the spaces switch is Off; refused while it is On.",
)
_WHY = typer.Option("--why", help="Why the change is made; replaces the file's `why`.")
_APPROVED_BY = typer.Option(
    "--approved-by", help="Who approved the change; replaces the file's `approved_by`."
)
_FULL = typer.Option(
    "--full", help="List every change, room and person, not only the first few of each."
)
_OUTPUT = typer.Option("--output", "-o", help="Write the file here instead of printing it.")
_CONVERSION_FILE = typer.Argument(metavar="PATH", help="The Spaces file (YAML).")
_CONVERSION_OUTPUT = typer.Option(
    "--output", "-o", metavar="PATH", help="Write the file here instead of printing it."
)
_SERVER = typer.Option(
    "--server", metavar="NAME", help="The signed receiver that will hold the old settings."
)

_SPACES_KEY: Final = "spaces"
"""The Spaces file's key that names the Spaces."""
_DM_PATH: Final = ("turn", "discord", "dm")
_NOT_ROOMS: Final = frozenset({4, 10, 11, 12})
"""Discord channel types that are not rooms of their own: a category and the threads."""
_EXAMPLES: Final = 5
"""How many Discord ids a line of the report shows."""
_ITEMS: Final = 10
"""How many things a line of the report names before it says how many more."""
_SHOWN: Final = 10
"""How many lines a list in the check's report shows without --full."""
_LABELS: Final[Mapping[str, tuple[str, str]]] = {
    "rooms": ("pinned room", "pinned rooms"),
    "member_roles": ("member role", "member roles"),
    "guest_roles": ("guest role", "guest roles"),
    "mcp_servers": ("tool server", "tool servers"),
    "repos_read": ("repository to read", "repositories to read"),
    "repos_write": ("repository to write", "repositories to write"),
    "carried_settings": ("old setting", "old settings"),
}
_HOLDS: Final = ("mcp_servers", "repos_read", "repos_write", "carried_settings")
_CONVERSION_INSTRUCTION: Final = (
    "Old settings open nothing. Keep them unchanged, remove them, or place them on a signed "
    "receiver with `daimon spaces convert --server NAME`."
)


class SpacesRefused(DaimonError):
    """A Spaces file or an apply that cannot go ahead; nothing was changed."""


class SpacesVerificationFailed(DaimonError):
    """The write committed but its result was not verified."""


@spaces_app.callback()
def spaces_callback(
    ctx: typer.Context,
    tenant: Annotated[str | None, TENANT_OPTION] = None,
    guild: Annotated[str | None, GUILD_OPTION] = None,
) -> None:
    ctx.obj = TenantSelector(tenant_id=tenant, guild_id=guild)


def _selector(ctx: typer.Context, tenant: str | None, guild: str | None) -> TenantSelector | None:
    return TenantSelector(tenant_id=tenant, guild_id=guild) if tenant or guild else ctx.obj


async def _tenant(
    sessions: async_sessionmaker[AsyncSession], selector: TenantSelector | None
) -> uuid.UUID:
    async with sessions() as session:
        override = await resolve_tenant_override(session, selector)
        return await discover_tenant(session, override=override)


# ---- Reading the file ------------------------------------------------------------------------

_YAML_MERGE: Final = "tag:yaml.org,2002:merge"
_YAML_VALUE: Final = "tag:yaml.org,2002:value"


class _Repeated(yaml.YAMLError):
    """A key named twice in one YAML mapping."""

    def __init__(self, key: object, line: int) -> None:
        super().__init__(f"{key!r} is named twice in one mapping (line {line})")
        self.key, self.line = key, line


class _EachKeyOnce(yaml.SafeLoader):
    """Refuse repeated keys within a mapping while preserving YAML merge precedence."""

    def __init__(self, stream: str | bytes) -> None:
        super().__init__(stream)
        self._checked_mappings: set[yaml.MappingNode] = set()

    def flatten_mapping(self, node: yaml.MappingNode) -> None:
        # PyYAML recurses into each merge source here and mutates nodes shared by aliases.
        has_merge = False
        if node not in self._checked_mappings:
            has_merge = self._check_mapping_keys(node, merged=False)
            self._checked_mappings.add(node)
        super().flatten_mapping(node)  # pyright: ignore[reportUnknownMemberType]
        if has_merge:
            self._check_mapping_keys(node, merged=True)

    def _check_mapping_keys(self, node: yaml.MappingNode, *, merged: bool) -> bool:
        seen: dict[Hashable, type[object]] = {}
        has_merge = False
        for key_node, _ in node.value:
            if key_node.tag == _YAML_MERGE:
                has_merge = True
                continue
            # The flattener treats the YAML value indicator (`=`) as a string key.
            if key_node.tag == _YAML_VALUE:
                key = cast("object", key_node.value)
            else:
                key = cast("object", self.construct_object(key_node, deep=True))  # pyright: ignore[reportUnknownMemberType]
            if not isinstance(key, Hashable):
                continue  # PyYAML refuses unhashable keys when constructing the mapping.
            # Same-type keys can override across merge sources. Python also equates
            # different YAML keys, such as true and 1, which cannot override each other.
            previous_type = seen.get(key)
            if previous_type is not None and (not merged or previous_type is not type(key)):
                raise _Repeated(key, key_node.start_mark.line + 1)
            seen[key] = type(key)
        return has_merge


def _read(path: Path, *, encoding: str | None = None) -> Mapping[str, object]:
    try:
        doc: object = yaml.load(path.read_text(encoding=encoding), Loader=_EachKeyOnce)
    except OSError as err:
        raise SpacesRefused(f"Cannot read {path}: {err.strerror}. Nothing was changed.") from err
    except _Repeated as err:
        raise SpacesRefused(
            f"{path} names {err.key!r} twice in one place (line {err.line}). Keep one and "
            "merge what the other said. Nothing was changed."
        ) from err
    except yaml.YAMLError as err:
        raise SpacesRefused(f"{path} is not valid YAML. Nothing was changed.") from err
    if not isinstance(doc, Mapping):
        raise SpacesRefused(f"{path} must be a YAML mapping. Nothing was changed.")
    return cast("Mapping[str, object]", doc)


# ---- What apply would change -----------------------------------------------------------------


@dataclass(frozen=True)
class _Names:
    """How the report names rooms and repositories: by name with the id, when known."""

    rooms: Mapping[str, str] = field(default_factory=dict[str, str])
    repos: Mapping[str, str] = field(default_factory=dict[str, str])

    def room(self, room: str) -> str:
        name = self.rooms.get(room)
        return f"#{name} ({room})" if name else f"room {room}"

    def repo(self, repo: str) -> str:
        name = self.repos.get(repo)
        return f"{name} ({repo})" if name else f"repository {repo}"

    def show(self, key: str, value: str) -> str:
        if key == "rooms":
            return self.room(value)
        return self.repo(value) if key.startswith("repos_") else value


def _many(count: int, key: str) -> str:
    one, many = _LABELS[key]
    return f"no {one}" if count == 0 else f"{count} {one if count == 1 else many}"


def _describe(sp: SpaceSpec) -> str:
    parts = [_many(len(sp.member_roles), "member_roles"), _many(len(sp.guest_roles), "guest_roles")]
    parts.append(
        _many(len(sp.rooms), "rooms")
        if sp.rooms
        else "no pinned room, so it holds each other room whose viewers all hold its roles"
    )
    parts += [_many(len(getattr(sp, key)), key) for key in _HOLDS if getattr(sp, key)]
    return ", ".join(parts)


def _space_changes(
    before: Mapping[str, SpaceSpec], after: Mapping[str, SpaceSpec], names: _Names
) -> list[str]:
    lines: list[str] = []
    settings: list[str] = []
    for name, sp in after.items():
        old = before.get(name)
        settings += _settings_changes(
            name, {} if old is None else old.server_settings, sp.server_settings
        )
        if old is None:
            lines.append(f'Adds the Space "{name}": {_describe(sp)}.')
            continue
        for item in dataclasses.fields(SpaceSpec):
            if item.name == "server_settings":
                continue
            was, now = getattr(old, item.name), getattr(sp, item.name)
            if item.name == "carried_settings":
                # Compared by type as well as value, which `==` is not (`True == 1`).
                lines += _carried_changes(name, old.carried_settings, sp.carried_settings)
                continue
            if item.name == "name" or was == now:
                continue
            if item.name == "agent":
                lines.append(
                    f'The Space "{name}": its agent {was or "none"} becomes {now or "none"}.'
                )
            else:
                added = [names.show(item.name, x) for x in now if x not in was]
                gone = [names.show(item.name, x) for x in was if x not in now]
                if (
                    item.name == "mcp_servers"
                    and not (added or gone)
                    and (any(old.server_settings.values()) or any(sp.server_settings.values()))
                ):
                    continue
                said = [f"adds {', '.join(added)}"] if added else []
                said += [f"removes {', '.join(gone)}"] if gone else []
                lines.append(
                    f'The Space "{name}", {_LABELS[item.name][1]}: '
                    f"{'; '.join(said) or 'changes their order'}."
                )
    for name, old in before.items():
        if name not in after:
            lines.append(
                f'Stops naming the Space "{name}": its rooms are no longer pinned and it '
                "opens nothing. The keys and grants kept in it stay there."
            )
            settings += _settings_changes(name, old.server_settings, {})
    kept = [n for n in after if n in before]
    if kept != [n for n in before if n in after]:
        lines.append(
            f"Changes the order of the Spaces to {', '.join(kept)}: where two hold a key for "
            "one tool server, the first one's is used."
        )
    return lines + settings


def _carried_changes(
    name: str, stored: Mapping[str, object], filed: Mapping[str, object]
) -> list[str]:
    """The old settings a Space adds, changes or removes; one it keeps is no change."""
    differ = carried_added_or_changed(stored, filed)
    said = [f"adds {k}" for k in differ if k not in stored]
    said += [f"changes {k}" for k in differ if k in stored]
    said += [f"removes {k}" for k in stored if k not in filed]
    return [f'The Space "{name}", old settings: {"; ".join(said)}.'] if said else []


def _settings_changes(
    name: str,
    before: Mapping[str, Mapping[str, JsonValue]],
    after: Mapping[str, Mapping[str, JsonValue]],
) -> list[str]:
    lines: list[str] = []
    for server in dict.fromkeys((*after, *before)):
        was, now = before.get(server, {}), after.get(server, {})
        changed_keys = [
            key
            for key in sorted(was.keys() | now.keys())
            if key not in was or key not in now or not _same(was[key], now[key])
        ]
        if changed_keys:
            shown_keys: list[str] = []
            for key in changed_keys:
                printable = key.isprintable()
                if (
                    not key
                    or not printable
                    or key != key.strip()
                    or any(c in key for c in ',()"\\')
                ):
                    key = json.dumps(key, ensure_ascii=not printable)
                shown_keys.append(key)
            lines.append(
                f'Space "{name}" changes the settings for "{server}" ('
                f"{', '.join(shown_keys)}). The server decides what these settings open."
            )
    return lines


def _carried_problems(before: Mapping[str, SpaceSpec], after: Mapping[str, SpaceSpec]) -> list[str]:
    """Old settings a file adds or changes, which apply refuses. A file may keep or remove
    a stored Space's old settings: each was accepted by the release that stored it, which
    must still read the Spaces after a rollback. A Space renamed with old settings adds
    them under its new name."""
    out: list[str] = []
    for name, sp in after.items():
        held = before.get(name)
        stored: Mapping[str, object] = {} if held is None else held.carried_settings
        for key in carried_added_or_changed(stored, sp.carried_settings):
            verb = "changes" if key in stored else "adds"
            out.append(
                f'The Space "{name}" {verb} the old setting {key}. Old settings open nothing: '
                "a Spaces file may keep the stored value unchanged or remove it, never add or "
                "change one."
            )
    return out


def _carried_note(
    after: Mapping[str, SpaceSpec], before: Mapping[str, SpaceSpec], *, refused: bool
) -> str | None:
    """One line on old settings, where the stored Spaces or the file hold any: those the
    file keeps as stored, by Space."""
    kept: list[str] = []
    for name, sp in after.items():
        held = before.get(name)
        stored: Mapping[str, object] = {} if held is None else held.carried_settings
        unkept = carried_added_or_changed(stored, sp.carried_settings)
        if same := [key for key in sp.carried_settings if key not in unkept]:
            kept.append(f'"{name}" ({", ".join(same)})')
    if not any(sp.carried_settings for sp in (*after.values(), *before.values())):
        return None
    held = f"Kept as stored: {', '.join(kept)}." if kept else None
    if refused:
        return held
    return f"{_CONVERSION_INSTRUCTION} {held}" if held else _CONVERSION_INSTRUCTION


def _excluded_changes(was: tuple[str, ...], now: tuple[str, ...], names: _Names) -> list[str]:
    lines = [f"Never reads chat from {names.room(r)}." for r in now if r not in was]
    return lines + [f"Reads chat from {names.room(r)} again." for r in was if r not in now]


def _repo_problems(
    doc: Mapping[str, object], after: Mapping[str, SpaceSpec], repos: Mapping[str, int]
) -> list[str]:
    """Repositories the file names that the workspace has not connected. The connections
    are Daimon's own record, so this is never unknown."""
    connected = {str(r) for r in repos.values()}
    given = cast("Mapping[str, object]", doc.get("resolved_repo_ids") or {})
    problems = [
        f"resolved_repo_ids gives {name} the number {str(raw).strip()}, which is not a "
        "repository this workspace has connected. Connect it first, or take it out."
        for name, raw in given.items()
        if str(int(str(raw).strip())) not in connected
    ]
    for sp in after.values():
        for key in ("repos_read", "repos_write"):
            problems += [
                f'The Space "{sp.name}" names repository {r} in {key}, which this workspace '
                "has not connected. Connect it first, or take it out of the Space."
                for r in cast("tuple[str, ...]", getattr(sp, key))
                if r not in connected
            ]
    return problems


def _kept_for_agent(names: _Names, room: str, agent: str, space: str) -> str:
    return (
        f'{names.room(room)} is kept for the agent "{agent}". Unpin the agent, '
        f'apply, then pin it again: it will answer there with what the Space "{space}" gives.'
    )


def _everyone_problems(after: Mapping[str, SpaceSpec], guild: str | None) -> list[str]:
    """The server's own id is its everyone role. The Spaces decision leaves that role out
    of every person's roles, so a Space that names it gives nobody anything by it."""
    return [
        f'The Space "{sp.name}" names the server\'s everyone role ({guild}) in {key}. '
        "Everyone holds it, so the Spaces decision ignores it and it lets nobody in. Name "
        "the roles of the people this Space is for."
        for sp in after.values()
        for key in ("member_roles", "guest_roles")
        if guild is not None and guild in cast("tuple[str, ...]", getattr(sp, key))
    ]


def _not_found(
    after: Mapping[str, SpaceSpec],
    excluded: tuple[str, ...],
    raw: StoredRawFacts | None,
    now: datetime,
    names: _Names,
) -> tuple[list[str], bool]:
    """Rooms and roles the file names that the Discord facts lack, and whether the facts
    could be checked at all (they are missing or stale when not)."""
    if raw is None or not raw.usable(now):
        return [], False
    rooms = {c.id: c.type for c in raw.facts.channels}
    roles = set(raw.facts.roles)
    out: list[str] = []
    for sp in after.values():
        for room in sp.rooms:
            if room not in rooms:
                out.append(f'The Space "{sp.name}" pins room {room}, which the server lacks.')
            elif rooms[room] in _NOT_ROOMS:
                out.append(
                    f'The Space "{sp.name}" pins {names.room(room)}, a category or a thread. '
                    "Pin the room it belongs to."
                )
        for key in ("member_roles", "guest_roles"):
            out += [
                f'The Space "{sp.name}" names role {role} in {key}, which the server lacks.'
                for role in cast("tuple[str, ...]", getattr(sp, key))
                if role not in roles
            ]
    out += [
        f"excluded_rooms names room {room}, which the server lacks."
        for room in excluded
        if room not in rooms
    ]
    return out, True


def _pin_drift(
    before: Mapping[str, SpaceSpec],
    after: Mapping[str, SpaceSpec],
    pins: Mapping[str, space_store.Pin],
    names: _Names,
) -> list[str]:
    """Rooms whose stored pin differs from the file in a way the file's own change does
    not explain. A change to an agent's pinned rooms can drop or replace a named Space's
    pin without a new settings revision; apply puts the file's pins back."""
    want = {room: sp.name for sp in after.values() for room in sp.rooms}
    staged = {room: sp.name for sp in before.values() for room in sp.rooms}
    lines: list[str] = []
    for room in sorted({*want, *(r for r, p in pins.items() if p.kind == "space")}):
        pin = pins.get(room)
        if pin is not None and pin.kind == "room_set":
            continue  # a room kept for an agent: a refusal when the file pins it
        held = None if pin is None else pin.label
        if held in (want.get(room), staged.get(room)):
            continue
        if room not in want:
            lines.append(
                f'{names.room(room)} is pinned to the Space "{held}", which the file does not '
                "pin it to. Apply takes that pin away."
            )
        elif held is None:
            lines.append(
                f"{names.room(room)} is not pinned, but the stored Spaces pin it to "
                f'"{want[room]}". Apply pins it again.'
            )
        else:
            lines.append(
                f'{names.room(room)} is pinned to "{held}", but the file pins it to '
                f'"{want[room]}". Apply pins it to "{want[room]}".'
            )
    return lines


@dataclass(frozen=True)
class _Plan:
    """What `apply` would write for one Spaces file, read in one moment."""

    tenant_id: uuid.UUID
    base: PolicyBase
    current: TenantAccessPolicy
    policy: TenantAccessPolicy
    part: dict[str, Any]
    """The policy's Spaces part the file compiles to."""
    why: str | None
    approved_by: str | None
    on: bool
    changes: list[str]
    problems: list[str]
    """What apply refuses in any mode."""
    missing: list[str]
    """Rooms and roles the file names that the server lacks: live apply refuses them."""
    checked: bool
    """Whether the Discord facts were fresh enough to check the rooms and roles."""
    drift: list[str]
    agent_notices: list[str]
    stale: str | None
    """Why the workspace must be prepared again before Spaces can go On, when it must."""
    rooms: dict[str, tuple[str, ...]]
    """Each named Space's pinned rooms."""
    names: _Names
    carried_note: str | None
    """The line on old settings, where the stored Spaces or the file hold any."""

    @property
    def proposal(self) -> str:
        """The digest of the whole policy apply would write. It holds the Spaces' order
        (`space_order`): where two hold a key for one tool server, the first one's is used.
        A 64-bit prefix of it binds apply: a check against accidental change, not against
        someone forging a file."""
        return canonical_policy_sha256(self.policy.model_dump(mode="json"))

    @property
    def token(self) -> str:
        """What check prints for --base: the stored revision it read and what it showed."""
        return f"{self.base.rev}:{self.base.digest[:16]}:{self.proposal[:16]}"

    @property
    def warnings(self) -> list[str]:
        """What live apply refuses and `--stage-only` stores anyway."""
        if self.checked:
            return self.missing
        return [
            "The rooms and roles the file names could not be checked: Daimon holds no fresh "
            "Discord facts for this workspace.",
        ]

    def today(self) -> TenantAccessPolicy:
        """What decides a place today: the stored policy, without its Spaces while the
        switch is not On."""
        if self.on:
            return self.current
        rest = {k: v for k, v in self.current.model_dump(mode="json").items() if k not in self.part}
        return TenantAccessPolicy.model_validate(rest)


def _stored_part(policy: TenantAccessPolicy, keys: Mapping[str, object]) -> dict[str, Any]:
    return policy.model_dump(mode="json", include=set(keys))


def filed_policy(
    doc: Mapping[str, object], current: TenantAccessPolicy, repos: Mapping[str, int]
) -> tuple[SpacesDocument, dict[str, Any], TenantAccessPolicy]:
    """What a Spaces file makes of the stored policy `current`: the checked file, the part
    of the policy it sets, and the whole policy. Each old setting the file keeps is written
    as `current` holds it. Raises `SpacesRefused` on a file with a problem."""
    try:
        checked = load_yaml_spaces_doc(doc, repo_ids={n: str(r) for n, r in repos.items()})
    except ValueError as err:
        raise SpacesRefused(f"The Spaces file has a problem: {err}. Nothing was changed.") from err
    filed = {**checked.policy, "space_order": list(checked.policy[_SPACES_KEY])}
    kept = with_stored_carried(spaces_of(filed), spaces_of(_stored_part(current, filed)))
    part = {**filed, _SPACES_KEY: {name: sp.to_json() for name, sp in kept.items()}}
    rest = {k: v for k, v in current.model_dump(mode="json").items() if k not in part}
    return checked, part, TenantAccessPolicy.model_validate({**rest, **part})


def _agent_effects(
    before: Mapping[str, SpaceSpec],
    after: Mapping[str, SpaceSpec],
    policy: TenantAccessPolicy,
) -> list[str]:
    """The new outside-role answers and the agent rules that can refuse them."""
    lines: list[str] = []
    for space in after.values():
        if space.agent is None:
            continue
        old = before.get(space.name)
        roles = tuple(dict.fromkeys((*space.member_roles, *space.guest_roles)))
        old_roles: frozenset[str] = (
            frozenset((*old.member_roles, *old.guest_roles))
            if old is not None and same_configured_agent(old.agent, space.agent)
            else frozenset()
        )
        gained = [role for role in roles if role not in old_roles]
        if gained:
            lines.append(
                f'The Space "{space.name}" will let agent "{space.agent}" answer outside '
                f"people with roles {', '.join(gained)} in rooms and DMs, when access allows."
            )
        # Authorization indexes agent rules by the catalog's exact spelling.
        restrictions = agent_invoker_roles(policy, (space.agent,))
        refused = [role for role in roles if any(role not in allowed for allowed in restrictions)]
        if refused:
            lines.append(
                f'Agent "{space.agent}" does not admit a person with only '
                f"roles {', '.join(refused)}."
            )
        rule = policy.agent_rules.get(space.agent)
        if rule is not None and rule.runs_in is not None:
            rooms = ", ".join(rule.runs_in) if rule.runs_in else "no rooms"
            lines.append(f'Agent "{space.agent}" answers these people only in {rooms} and in a DM.')
    return lines


async def _agent_holdings(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    spaces: Mapping[str, SpaceSpec],
    agents: list[BetaManagedAgentsAgent],
) -> list[str]:
    """Names only: the resources a newly answering agent makes reachable."""
    wanted = {space.agent for space in spaces.values() if space.agent is not None}
    repos = await agent_repo_summary(session, tenant_id=tenant_id)
    lines: list[str] = []
    for agent in agents:
        name = agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name
        if not any(same_configured_agent(name, configured) for configured in wanted):
            continue
        agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
        keys = await list_agent_files(session, tenant_id=tenant_id, agent_id=agent_id)
        servers = sorted(server.name for server in agent.mcp_servers)
        lines.append(
            f'Agent "{name}" holds tool servers: {", ".join(servers) or "none"}; '
            f"key names: {', '.join(row.key for row in keys) or 'none'}; "
            f"repositories: {len(repos.by_agent.get(agent_id, ()))}."
        )
    return lines


async def _plan(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    doc: Mapping[str, object],
    raw: StoredRawFacts | None,
    now: datetime,
    agent_names: frozenset[str] | None = None,
    agents: list[BetaManagedAgentsAgent] | None = None,
) -> _Plan:
    repos = await space_store.connected_repo_ids(session, tenant_id=tenant_id)
    current, base = await load_access_policy_and_revision(session, tenant_id=tenant_id)
    checked, part, policy = filed_policy(doc, current, repos)
    if agents is not None:
        catalog = tuple(agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name for agent in agents)
        entries = cast("dict[str, dict[str, Any]]", part[_SPACES_KEY])
        canonical: dict[str, dict[str, Any]] = {}
        for space_name, entry in entries.items():
            configured = entry.get("agent")
            if not isinstance(configured, str):
                canonical[space_name] = entry
                continue
            try:
                spelling = catalog_agent_spelling(configured, catalog)
            except AgentNameResolutionError as err:
                if err.reason != "not found":
                    raise SpacesRefused(str(err)) from err
                spelling = configured
            canonical[space_name] = {**entry, "agent": spelling}
        part = {**part, _SPACES_KEY: canonical}
        policy = TenantAccessPolicy.model_validate(
            {**policy.model_dump(mode="json"), _SPACES_KEY: canonical}
        )
    stored = _stored_part(current, part)
    before, after = spaces_of(stored), spaces_of(part)
    names = _Names(_room_names(raw), {str(r): n for n, r in repos.items()})
    changes = _space_changes(before, after, names) + _excluded_changes(
        current.excluded_room_ids, policy.excluded_room_ids, names
    )
    pins = await space_store.room_pins(session, tenant_id=tenant_id)
    problems = [
        _kept_for_agent(names, room, pin.label, sp.name)
        for sp in after.values()
        for room in sp.rooms
        if (pin := pins.get(room)) is not None and pin.kind == "room_set"
    ] + _repo_problems(doc, after, repos)
    tenant = await get_tenant(session, tenant_id)
    guild = raw.facts.guild_id if raw is not None else tenant.external_id if tenant else None
    carried_problems = _carried_problems(before, after)
    if carried_problems:
        carried_problems[-1] += f" {_CONVERSION_INSTRUCTION}"
    problems += _everyone_problems(after, guild) + carried_problems
    if agent_names is not None:
        problems += [
            f'The Space "{space.name}" names an agent "{space.agent}" that does not exist.'
            for space in after.values()
            if space.agent is not None
            and not any(same_configured_agent(space.agent, known) for known in agent_names)
        ]
    missing, facts_checked = _not_found(after, policy.excluded_room_ids, raw, now, names)
    status = await space_store.status_of(session, tenant_id=tenant_id)
    on = await spaces_on(session, tenant_id)
    return _Plan(
        tenant_id,
        base,
        current,
        policy,
        part,
        checked.why,
        checked.approved_by,
        on,
        changes,
        problems,
        missing,
        facts_checked,
        _pin_drift(before, after, pins, names),
        (
            _agent_effects(before, after, policy)
            + (
                await _agent_holdings(session, tenant_id, after, agents)
                if agents is not None
                else []
            )
            if on
            else []
        ),
        None if status is None else status.stale_reason,
        {name: sp.rooms for name, sp in after.items()},
        names,
        _carried_note(after, before, refused=bool(carried_problems)),
    )


# ---- Who would reach more or less ------------------------------------------------------------


class _Item(NamedTuple):
    """One thing a person reaches at a place, as the Spaces decision says."""

    what: str
    which: str


_Have = frozenset[_Item] | None
"""What a person reaches at a place; None when Daimon cannot decide it."""

NOT_COMPARED: Final = (
    "Not compared here: which tool keys and sign-ins a person uses. "
    "Those depend on where preparing the workspace puts each key and "
    "on each person's own sign-ins, which this check does not evaluate."
)


def _have(found: Audience, chat: bool) -> _Have:
    """What a decision opens: its Spaces, what they share there (repositories), and, when
    `chat` can be compared, the rooms whose chat shows."""
    if found.place == "unknown" or found.reason == STALE:
        return None
    items = {_Item("space", s) for s in found.spaces}
    items |= {_Item(s.kind, s.id) for s in found.shares}
    if chat:
        items |= {_Item("chat", key.rpartition(":")[2]) for key in found.chat_rooms}
    return frozenset(items)


_Kind = Literal["same", "less", "more", "other", "unknown"]
_ORDER: Final = ("space", "repository", "repository:write", "chat")


def _sorted(items: frozenset[_Item]) -> list[_Item]:
    return sorted(items, key=lambda i: (_ORDER.index(i.what), i.which))


def _kind(gained: bool, lost: bool) -> _Kind:
    if gained and lost:
        return "other"
    return "more" if gained else "less" if lost else "same"


@dataclass(frozen=True)
class _Change:
    """What one person, or a set of people Discord treats alike, reaches at a place today
    and once Spaces are On."""

    today: _Have
    then: _Have
    chat: bool = True
    """Whether chat from other rooms was compared: not while the audience hold is On and
    its room facts are missing or stale."""

    @property
    def gained(self) -> list[_Item]:
        return [] if self.today is None or self.then is None else _sorted(self.then - self.today)

    @property
    def lost(self) -> list[_Item]:
        return [] if self.today is None or self.then is None else _sorted(self.today - self.then)

    @property
    def kind(self) -> _Kind:
        if self.today is None or self.then is None:
            return "unknown"
        found = _kind(bool(self.gained), bool(self.lost))
        return "unknown" if found == "same" and not self.chat else found


def _say(item: _Item, names: _Names) -> str:
    match item.what:
        case "space":
            return "the whole workspace" if item.which == WORKSPACE else f'the Space "{item.which}"'
        case "repository":
            return f"{names.repo(item.which)} to read"
        case "repository:write":
            return f"{names.repo(item.which)} to write"
        case _:
            return f"chat from {names.room(item.which)}"


def _listed(items: list[_Item], names: _Names) -> str:
    said = [_say(i, names) for i in items[:_ITEMS]]
    more = len(items) - _ITEMS
    return ", ".join(said) + (f" and {more} more" if more > 0 else "")


def _what_changes(change: _Change, names: _Names) -> str:
    if change.today is None or change.then is None:
        return "Daimon cannot decide what they reach"
    said = [f"gains {_listed(change.gained, names)}"] if change.gained else []
    said += [f"loses {_listed(change.lost, names)}"] if change.lost else []
    if not change.chat:
        said.append("chat from other rooms not compared")
    return "; ".join(said)


def _askers(raw: StoredRawFacts, now: datetime) -> dict[str, str]:
    """Each person, by Discord id, to the one asked for in their stead. Discord gives people
    with the same roles and time-out the same answer, unless they own the server or a room's
    permissions name them, so each of those is asked for alone."""
    named = {o.target_id for c in raw.facts.channels for o in c.overwrites if o.target_type == 1}
    first: dict[object, str] = {}
    out: dict[str, str] = {}
    for m in sorted(raw.facts.members, key=lambda m: m.id):
        if m.is_bot:
            continue
        timed_out = m.timed_out_until is not None and m.timed_out_until > now
        alone = m.id in named or m.id == raw.facts.owner_id
        out[m.id] = first.setdefault(m.id if alone else (frozenset(m.role_ids), timed_out), m.id)
    return out


@dataclass(frozen=True)
class _Room:
    room: str
    viewers: int
    data_server: str
    changes: list[tuple[int, _Change]]
    """Each distinct change, with how many of the room's viewers it is for."""

    @property
    def kind(self) -> _Kind:
        kinds = {c.kind for _, c in self.changes}
        if "unknown" in kinds:
            return "unknown"
        return _kind(bool(kinds & {"more", "other"}), bool(kinds & {"less", "other"}))


@dataclass(frozen=True)
class _Reaches:
    rooms: list[_Room]
    private: dict[str, _Change]
    """Each person's own place: a direct message, the web app, their own AI app."""
    people: dict[str, _Kind]
    """Each person, across the rooms they view and their own place."""


@dataclass(frozen=True)
class _AudienceFacts:
    """What the automatic room rule reads while the audience hold is On, read as the turn
    path reads it: each room's `narrow` and each public thread's parent, from the stored
    room facts while they are usable."""

    hold: str
    room_facts: dict[str, bool]
    public_threads: dict[str, str]
    usable: bool
    """False while the hold is On and the room facts are missing or stale: then a room
    with no facts reads as narrow, so chat between rooms cannot be compared."""


async def _audience_facts(
    session: AsyncSession, tenant_id: uuid.UUID, now: datetime
) -> _AudienceFacts:
    hold = await audience_mode(session, tenant_id)
    usable = True
    if hold == "on":
        status = await read_status(session, tenant_id=tenant_id, now=now)
        usable = status is not None and status.usable
    room_facts, public_threads = await room_facts_for(session, tenant_id, hold, now)
    return _AudienceFacts(hold, room_facts, public_threads, usable)


def _reaches(raw: StoredRawFacts, now: datetime, plan: _Plan, audience: _AudienceFacts) -> _Reaches:
    """What each person reaches today and once Spaces are On, in each room they view and in
    their own place, compared item by item."""
    next_progress = monotonic() + 10

    def progress(message: str) -> None:
        nonlocal next_progress
        now = monotonic()
        if now >= next_progress:
            typer.echo(message, err=True)
            next_progress = now + 10

    snapshot = SpacesSnapshot(
        {
            **raw.snapshot(now),
            "audience_hold": audience.hold,
            "room_facts": audience.room_facts,
            "public_threads": audience.public_threads,
        }
    )
    proposed = plan.policy.model_dump(mode="json")
    today = snapshot.with_policy(plan.today().model_dump(mode="json"))
    then = snapshot.with_policy(proposed)
    specs = spaces_of(proposed)
    facts = raw.facts
    room_facts = compute_room_facts(
        guild_id=facts.guild_id,
        members=(
            AudienceMember(
                m.id,
                frozenset(m.role_ids),
                m.is_bot,
                m.id == facts.owner_id,
                m.timed_out_until is not None and m.timed_out_until > now,
            )
            for m in facts.members
        ),
        role_permissions=facts.roles,
        channels=[
            AudienceChannel(
                c.id,
                c.type,
                c.name,
                c.parent_id,
                tuple(
                    DiscordOverwrite(o.target_id, o.target_type, o.allow, o.deny)
                    for o in c.overwrites
                ),
            )
            for c in facts.channels
        ],
        internal_role_ids=plan.policy.internal_role_ids,
        team_role_ids=plan.policy.team_role_ids,
        team_room_ids=plan.policy.team_room_ids,
    )

    def change(call: Call, found: Audience) -> _Change:
        return _Change(
            _have(today(call), audience.usable),
            _have(found, audience.usable),
            audience.usable,
        )

    askers = _askers(raw, now)
    kinds: dict[str, list[_Kind]] = {person: [] for person in askers}
    rooms: list[_Room] = []
    channels = [c for c in raw.facts.channels if c.type not in _NOT_ROOMS]
    for i, c in enumerate(channels, 1):
        message = f"Checking room {i} of {len(channels)}."
        readers = today(Call(HELD_PATH, None, channel=c.id)).readers
        by: dict[str | None, list[str]] = {}
        for reader in readers:
            by.setdefault(askers.get(reader, reader), []).append(reader)
        counts: dict[_Change, int] = {}
        placements: list[Audience] = []
        for asker, group in (by or {None: []}).items():
            progress(message)
            call = Call(HELD_PATH, asker, channel=c.id)
            placement = then(call)
            placements.append(placement)
            found = change(call, placement)
            counts[found] = counts.get(found, 0) + len(group)
            for person in group:
                kinds.setdefault(person, []).append(found.kind)
        fit = _data_server_fit(
            placements,
            specs,
            signed_room=c.type in SIGNED_ROOM_TYPES,
            excluded=c.id in plan.policy.excluded_room_ids,
            contained=room_facts[c.id].contained if c.id in room_facts else True,
        )
        rooms.append(_Room(c.id, len(readers), fit, [(n, ch) for ch, n in counts.items()]))
    asked: dict[str, _Change] = {}
    private: dict[str, _Change] = {}
    for i, (person, asker) in enumerate(askers.items(), 1):
        progress(f"Checking personal access for person {i} of {len(askers)}.")
        if asker not in asked:
            call = Call(_DM_PATH, asker)
            asked[asker] = change(call, then(call))
        private[person] = asked[asker]
        kinds[person].append(private[person].kind)
    people: dict[str, _Kind] = {
        person: "unknown"
        if "unknown" in mine
        else _kind(bool({"more", "other"} & set(mine)), bool({"less", "other"} & set(mine)))
        for person, mine in kinds.items()
    }
    return _Reaches(rooms, private, people)


def _data_server_fit(
    placements: list[Audience],
    specs: Mapping[str, SpaceSpec],
    *,
    signed_room: bool,
    excluded: bool,
    contained: bool,
) -> str:
    """Summarize fit after applying the draft to the current Discord facts."""
    if not specs:
        return "no named Space is configured"
    if not signed_room:
        return "unsupported room type"
    if excluded:
        return "excluded room"
    if not placements[0].readers:
        return "no human viewers"
    if contained:
        return "contained room"
    opened = {name for found in placements for name in found.spaces if name in specs}
    if not opened:
        return placements[0].reason
    attached = {name for name in opened if specs[name].mcp_servers}
    if not attached:
        return "no data server is attached"
    if any(found.fits and attached.intersection(found.spaces) for found in placements):
        return "fits"
    if any(not specs[name].pinned for name in attached):
        return "every viewer must be a staff member of a Space without pinned rooms"
    return "a staff member of the Space must ask"


_KIND_WORDS: Final[Mapping[_Kind, str]] = {
    "less": "would reach less",
    "more": "would reach more",
    "other": "would reach more and less",
    "unknown": "cannot be decided",
}


def _tally(kinds: list[_Kind]) -> str:
    said = [f"{kinds.count(k)} {_KIND_WORDS[k]}" for k in _KIND_WORDS if kinds.count(k)]
    return ", ".join([*said, f"{kinds.count('same')} the same as today"])


def _no_facts(tenant_id: uuid.UUID) -> list[str]:
    return [
        "Daimon holds no fresh Discord facts for this workspace, so this check cannot say "
        "which rooms or people would reach more or less, or whether the rooms and roles the "
        "file names exist.",
        "Daimon records these facts only while the spaces switch is at "
        "Report only or On for this workspace. To get them:",
        f"1. daimon features set spaces shadow --tenant {tenant_id}",
        "2. Wait for the next Discord facts refresh (Daimon must be in the Discord server).",
        "3. Run this check again.",
    ]


def _capped(lines: list[str], full: bool) -> list[str]:
    """The lines as a list, the first `_SHOWN` of them unless `full`."""
    if full or len(lines) <= _SHOWN:
        return [f"- {line}" for line in lines]
    return [f"- {line}" for line in lines[:_SHOWN]] + [
        f"- And {len(lines) - _SHOWN} more. Run the check with --full to see them all."
    ]


def _reach_lines(found: _Reaches, plan: _Plan, audience: _AudienceFacts, full: bool) -> list[str]:
    names = plan.names
    lines = [
        "Once Spaces are On here, compared with today (Spaces, what they share, and chat "
        "from other rooms):"
    ]
    if not audience.usable:
        lines.append(
            "Chat from other rooms is not compared: the audience hold is On here and Daimon "
            "holds no fresh room facts, so every room would read as kept to itself."
        )
    for kind in ("less", "more", "other", "unknown"):
        mine = [r for r in found.rooms if r.kind == kind]
        if not mine:
            continue
        lines.append(f"Rooms where someone {_KIND_WORDS[kind]}: {len(mine)}")
        said = [
            f"{names.room(r.room)}, "
            + (f"for {count} of its {r.viewers} viewers" if r.viewers else "with no viewers")
            + f": {_what_changes(change, names)}."
            for r in mine
            for count, change in r.changes
            if change.kind != "same"
        ]
        lines += _capped(said, full)
    lines.append("Data server fit after applying this file:")
    lines += _capped(
        [f"{names.room(r.room)} | data server: {r.data_server}" for r in found.rooms], full
    )
    groups: dict[_Change, list[str]] = {}
    for person, change in found.private.items():
        if change.kind != "same":
            groups.setdefault(change, []).append(person)
    if groups:
        lines.append("People in a private place (a direct message, the web app, their own AI app):")
        told: list[str] = []
        for change, who in groups.items():
            shown = ", ".join(who[:_EXAMPLES]) + (
                f" and {len(who) - _EXAMPLES} more" if len(who) > _EXAMPLES else ""
            )
            told.append(
                f"{len(who)} {_KIND_WORDS[change.kind]}: {_what_changes(change, names)}. "
                f"Discord ids: {shown}."
            )
        lines += _capped(told, full)
    return lines


# ---- check -----------------------------------------------------------------------------------

REFUSES: Final = 3
"""`daimon spaces check`'s exit code when the apply command it would print would be refused.
It exits 0 for a plan apply takes (with or without changes), and 1 when it cannot check."""


def _room_names(raw: StoredRawFacts | None) -> dict[str, str]:
    """Room names from Daimon's Discord facts, fresh or not: they only label ids."""
    return {c.id: c.name for c in raw.facts.channels if c.name} if raw else {}


def _command(plan: _Plan, path: Path) -> str:
    stage = " --stage-only" if not plan.on else ""
    return f"daimon spaces apply {path} --base {plan.token}{stage} --tenant {plan.tenant_id}"


def _references(plan: _Plan) -> str:
    if not plan.checked:
        return "not checked, as Daimon holds no fresh Discord facts for this workspace"
    if not plan.missing:
        return "all found in the Discord server"
    return f"{len(plan.missing)} not found (listed above)"


def _summary(plan: _Plan, found: _Reaches | None) -> list[str]:
    if plan.problems:
        verdict = f"Apply would refuse, for the {len(plan.problems)} reasons below."
    elif plan.on and plan.warnings:
        verdict = (
            f"Apply would refuse while the spaces switch is On, for the {len(plan.warnings)} "
            "reasons below."
        )
    elif plan.warnings:
        verdict = (
            f"Apply --stage-only would store these Spaces with {len(plan.warnings)} warnings, "
            "below. Apply refuses them once the spaces switch is On."
        )
    elif plan.on:
        verdict = "Apply would go ahead, and take effect at once: the spaces switch is On here."
    else:
        verdict = (
            "Apply --stage-only would store these Spaces. Nothing changes for any room or "
            "person until the spaces switch is On here."
        )
    lines = [
        f"- {verdict}",
        f"- Changes to the Spaces: {len(plan.changes)}."
        if plan.changes
        else "- Changes to the Spaces: none, they are as stored.",
        f"- The rooms and roles the file names: {_references(plan)}.",
    ]
    if found is None:
        lines.append("- Who would reach more or less: not known (see below).")
    else:
        lines.append(f"- Rooms: {_tally([r.kind for r in found.rooms])}.")
        fitting = sum(room.data_server == "fits" for room in found.rooms)
        lines.append(f"- Data server fit: {fitting} fit, {len(found.rooms) - fitting} do not fit.")
        lines.append(
            "- People, across the rooms they view and their private place: "
            f"{_tally(list(found.people.values()))}."
        )
    return lines


async def spaces_check(
    *,
    sessions: async_sessionmaker[AsyncSession],
    console: Console,
    selector: TenantSelector | None,
    path: Path,
    full: bool = False,
    anthropic: AsyncAnthropic | None = None,
) -> int:
    """Print what `apply` would change for the file at `path`; change nothing. Totals and
    refusals first, then a few examples of each list (all of them with `full`). The exit
    code: `REFUSES` when the apply command it prints would be refused, else 0."""
    doc = _read(path)
    tenant_id = await _tenant(sessions, selector)
    known_agents = (
        await list_agents_by_tenant(anthropic, tenant_id=tenant_id, records=sessions)
        if anthropic is not None
        else None
    )
    agent_names = (
        frozenset(agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name for agent in known_agents)
        if known_agents is not None
        else None
    )
    raw = await read_raw_facts(sessions, tenant_id=tenant_id)
    now = datetime.now(UTC)
    async with sessions() as session:
        plan = await _plan(session, tenant_id, doc, raw, now, agent_names, known_agents)
        agent_pins = await space_store.agent_pins(session, tenant_id=tenant_id)
        audience = await _audience_facts(session, tenant_id, now)
    found = _reaches(raw, now, plan, audience) if raw is not None and raw.usable(now) else None
    refuses = bool(plan.problems) or (plan.on and bool(plan.warnings))
    lines = [
        f"Workspace: {tenant_id}",
        f"Access settings revision: {plan.base.rev}",
        f"Proposed access settings digest: {plan.proposal}",
        "",
        "Summary:",
        *_summary(plan, found),
        "",
    ]
    if plan.problems:
        lines += ["Apply would refuse:", *[f"- {p}" for p in plan.problems], ""]
    if plan.warnings:
        lines += [
            "Apply would refuse while the spaces switch is On:"
            if plan.on
            else "Warnings (apply refuses these once the spaces switch is On):",
            *[f"- {w}" for w in plan.warnings],
            "",
        ]
    if plan.agent_notices:
        lines += [*plan.agent_notices, ""]
    if plan.stale and not plan.on:
        lines += [f"Prepare this workspace again before you turn Spaces On: {plan.stale}.", ""]
    lines += [
        "What apply would change:",
        *(_capped(plan.changes, full) or ["- Nothing: the Spaces are as stored."]),
        "",
    ]
    if plan.carried_note:
        lines += [plan.carried_note, ""]
    if plan.drift:
        lines += [
            "Pinned rooms that differ from the stored Spaces:",
            *_capped(plan.drift, full),
            "",
        ]
    answering_agents = [
        f'{plan.names.room(room)} is pinned to the Space "{name}"; '
        f'the agent "{agent}" answers there.'
        for name, rooms in plan.rooms.items()
        for room in rooms
        if (agent := agent_pins.get(room)) is not None
    ]
    if answering_agents:
        lines += [*answering_agents, ""]
    if found is None:
        lines += [*_no_facts(plan.tenant_id), ""]
    else:
        lines += [*_reach_lines(found, plan, audience, full), ""]
    lines += [NOT_COMPARED, ""]
    if refuses:
        lines.append("Resolve the reasons above and run the check again.")
    elif plan.on:
        lines += ["To apply:", _command(plan, path)]
    else:
        lines += ["To store these Spaces now:", _command(plan, path)]
    console.file.write("\n".join(lines) + "\n")
    return REFUSES if refuses else 0


# ---- apply -----------------------------------------------------------------------------------


def _refusal(
    plan: _Plan, *, base: str, stage_only: bool, why: str | None, approved_by: str | None
) -> str | None:
    stored, _, proposal = base.rpartition(":")
    if stored != plan.token.rpartition(":")[0]:
        return (
            f"The access settings changed since you checked (now revision {plan.base.rev}). "
            "Run `daimon spaces check` again and use the --base it prints."
        )
    if proposal != plan.proposal[:16]:
        return (
            "What this file would store differs from what the check showed: the file, or the "
            "repositories it names, changed since. Run `daimon spaces check` on this file "
            "again and use the --base it prints."
        )
    if plan.problems:
        return " ".join(plan.problems)
    if not plan.on and not stage_only:
        return (
            "The spaces switch is Off here, so these Spaces cannot take effect yet. Add "
            "--stage-only to store them without changing what any room or person reaches; "
            "they take effect when the switch is turned On."
        )
    if plan.on and stage_only:
        return (
            "The spaces switch is On here, so a stored change takes effect at once and "
            "cannot be staged. Run apply without --stage-only to apply it."
        )
    if not stage_only and plan.warnings:
        return " ".join(plan.warnings) + " Resolve these and run the check again."
    if not why or not approved_by:
        return (
            "Say why and who approved this: put `why:` and `approved_by:` in the file, or "
            "pass --why and --approved-by."
        )
    return None


async def _verify_applied(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    revision: int,
    proposal: str,
    rooms: Mapping[str, tuple[str, ...]],
) -> None:
    try:
        async with read_only_snapshot(sessions) as session:
            policy, base = await load_access_policy_and_revision(session, tenant_id=tenant_id)
            ids = await space_store.space_ids(session, tenant_id=tenant_id)
            pins = await space_store.room_pins(session, tenant_id=tenant_id)
    except Exception as err:
        if not isinstance(err, AccessPolicyUnreadable) and not is_database_io_failure(err):
            raise
        raise SpacesVerificationFailed(
            f"Stored access settings revision {revision}, but verification could not finish. "
            "Check the database and run daimon spaces check again before applying anything else."
        ) from err
    actual_digest = canonical_policy_sha256(policy.model_dump(mode="json"))
    expected_ids = {name: space_store.named_space_id(tenant_id, name) for name in rooms}
    expected_pins = {room: name for name, assigned in rooms.items() for room in assigned}
    actual_pins = {room: pin.label for room, pin in pins.items() if pin.kind == "space"}
    if base.rev != revision:
        raise SpacesVerificationFailed(
            f"Stored access settings revision {revision}, but the settings changed before "
            "verification. Run daimon spaces check again before continuing."
        )
    if actual_digest != proposal:
        raise SpacesVerificationFailed(
            f"Stored access settings revision {revision}, but the saved settings differ from "
            "the checked file. Stop and run daimon spaces check again."
        )
    if not all(ids.named.get(name) == value for name, value in expected_ids.items()) or (
        actual_pins != expected_pins
    ):
        raise SpacesVerificationFailed(
            f"Stored access settings revision {revision}, but the room assignments do not match. "
            "Stop and run daimon spaces check again."
        )


async def spaces_apply(
    *,
    sessions: async_sessionmaker[AsyncSession],
    console: Console,
    selector: TenantSelector | None,
    path: Path,
    base: str,
    stage_only: bool,
    why: str | None,
    approved_by: str | None,
    os_user: str,
    anthropic: AsyncAnthropic | None = None,
) -> int:
    """Write the Spaces of the file at `path` as the next settings revision; that number."""
    doc = _read(path)
    tenant_id = await _tenant(sessions, selector)
    try:
        lock_names = tuple(
            space.agent
            for space in spaces_of(load_yaml_spaces_doc(doc, strict_repo_ids=False).policy).values()
            if space.agent is not None
        )
    except ValueError as err:
        raise SpacesRefused(f"The Spaces file has a problem: {err}. Nothing was changed.") from err
    raw = await read_raw_facts(sessions, tenant_id=tenant_id)
    async with sessions.begin() as session:
        # Archive takes these locks before the policy lock. Read the catalog
        # only after acquiring them, so an archive cannot invalidate the plan.
        await lock_agent_names(session, tenant_id=tenant_id, names=lock_names)
        await lock_policy_writes_exclusive_retrying(session, tenant_id=tenant_id)
        known_agents = (
            await list_agents_by_tenant(
                anthropic,
                tenant_id=tenant_id,
                records=await agent_records_in_transaction(session),
            )
            if anthropic is not None
            else None
        )
        agent_names = (
            frozenset(
                agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name for agent in known_agents
            )
            if known_agents is not None
            else None
        )
        plan = await _plan(
            session, tenant_id, doc, raw, datetime.now(UTC), agent_names, known_agents
        )
        if plan.agent_notices:
            console.file.write("\n".join(plan.agent_notices) + "\n")
        why, approved_by = why or plan.why, approved_by or plan.approved_by
        refusal = _refusal(plan, base=base, stage_only=stage_only, why=why, approved_by=approved_by)
        if refusal is not None:
            raise SpacesRefused(f"{refusal} Nothing was changed.")
        principal = await get_or_create_cli_principal(session, tenant_id=tenant_id, os_user=os_user)
        rev = await set_access_policy(
            session,
            tenant_id=tenant_id,
            policy=plan.policy,
            base=plan.base,
            written_by=principal.account_id,
            why=why,
            approved_by=approved_by,
        )
        try:
            await space_store.put_named_spaces(session, tenant_id=tenant_id, rooms=plan.rooms)
        except space_store.RoomKeptForAgent as err:
            space = next(n for n, kept in plan.rooms.items() if err.room in kept)
            raise SpacesRefused(
                f"{_kept_for_agent(plan.names, err.room, err.agent, space)} It was pinned to the "
                "agent after the check. Nothing was changed."
            ) from err
    await _verify_applied(
        sessions,
        tenant_id=tenant_id,
        revision=rev,
        proposal=plan.proposal,
        rooms=plan.rooms,
    )
    lines = [f"- {line}" for line in plan.changes] or ["- Nothing changed in the Spaces."]
    if plan.carried_note is not None:
        lines.append(plan.carried_note)
    lines += [f"- Pinned rooms put back as the file says: {line}" for line in plan.drift]
    if plan.warnings:
        lines += ["Stored with these warnings; apply refuses them once the switch is On:"]
        lines += [f"- {w}" for w in plan.warnings]
    lines.append(f"Stored as access settings revision {rev}.")
    lines.append("Verified the stored access settings and room assignments.")
    lines.append(
        "Nothing changes for any room or person until the spaces switch is On here."
        if stage_only
        else "Rooms and people reach these Spaces from their next message."
    )
    console.file.write("\n".join(lines) + "\n")
    return rev


# ---- export-yaml -----------------------------------------------------------------------------


def _space_doc(sp: SpaceSpec, repo_name: Mapping[str, str]) -> dict[str, Any]:
    entry: dict[str, Any] = {}
    for key, value in sp.to_json().items():
        if key.startswith("repos_"):
            value = [repo_name.get(r, r) for r in cast("list[str]", value)]
        if value or key in CARRIED_KEYS:  # an old setting is kept by naming it, even empty
            entry[key] = value
    return entry


def export_doc(policy: TenantAccessPolicy, repos: Mapping[str, int]) -> dict[str, Any]:
    """The stored Spaces as a Spaces file. A connected repository is named `owner/name`, with
    its number under `resolved_repo_ids`, so reading the file back gives the same policy."""
    repo_name = {str(r): n for n, r in sorted(repos.items())}
    specs = spaces_of(policy.model_dump(mode="json"))
    doc: dict[str, Any] = {}
    if policy.excluded_room_ids:
        doc["excluded_rooms"] = list(policy.excluded_room_ids)
    doc[_SPACES_KEY] = {name: _space_doc(sp, repo_name) for name, sp in specs.items()}
    used = {
        repo_name[r]: int(r)
        for sp in specs.values()
        for r in (*sp.repos_read, *sp.repos_write)
        if r in repo_name
    }
    if used:
        doc["resolved_repo_ids"] = dict(sorted(used.items()))
    return doc


async def spaces_export(
    *, sessions: async_sessionmaker[AsyncSession], selector: TenantSelector | None
) -> str:
    """The workspace's stored Spaces as the text of a Spaces file."""
    tenant_id = await _tenant(sessions, selector)
    async with sessions() as session:
        policy, base = await load_access_policy_and_revision(session, tenant_id=tenant_id)
        repos = await space_store.connected_repo_ids(session, tenant_id=tenant_id)
    doc = export_doc(policy, repos)
    head = (
        f"# The Spaces of workspace {tenant_id}, at access settings revision {base.rev}.\n"
        "# Add why: and approved_by: before you apply a change.\n"
    )
    return head + yaml.safe_dump(doc, sort_keys=False, allow_unicode=False)


# ---- The commands ----------------------------------------------------------------------------


def _conversion_error(message: str, code: int) -> Never:
    typer.echo(redact_text(message), err=True)
    raise typer.Exit(code=code)


def _conversion_server(settings: Settings, server: str) -> None:
    door = next((door for door in settings.mcp_identity.doors if door.name == server), None)
    if door is None:
        if any(entry.name == server for entry in settings.mcp_identity.ordinary_servers):
            _conversion_error(
                f'"{server}" is an ordinary server. Choose a new signed receiver. '
                "Nothing was written.",
                3,
            )
        _conversion_error(f'There is no signed receiver named "{server}". Nothing was written.', 3)
    registration = DoorRegistration.from_declaration(door, settings.mcp.public_url)
    if registration is None:
        _conversion_error(
            f'The signed receiver "{server}" is unavailable for Space conversion. '
            "Check its registration. Nothing was written.",
            3,
        )
    if registration not in eligible_door_registrations(settings):
        _conversion_error(
            f'The registered address for "{server}" conflicts with another connection. '
            "Nothing was written.",
            3,
        )


def _convert_document(
    doc: Mapping[str, object], server: str
) -> tuple[dict[str, object], int, int, int]:
    try:
        checked = load_yaml_spaces_doc(doc, strict_repo_ids=False)
        specs = spaces_of(checked.policy)
    except ValueError as err:
        _conversion_error(f"The Spaces file has a problem: {err}. Nothing was written.", 3)

    result = dict(doc)
    old_count = moved_count = added_count = 0
    if doc.get(_SPACES_KEY) is not None:
        # The compiler has checked the mapping and retained its traversal order.
        original = cast("Mapping[object, Mapping[str, object]]", doc[_SPACES_KEY])
        converted_spaces: dict[object, dict[str, object]] = {}
        for (key, raw_space), spec in zip(original.items(), specs.values(), strict=True):
            try:
                converted_spaces[key] = convert_space(
                    spec.name, raw_space, server=server, blocks=spec.server_settings
                )
            except ValueError as err:
                _conversion_error(str(err), 3)
            old = spec.carried_settings
            if old:
                old_count += 1
            if carried_added_or_changed(
                {"meetings": [], "drive": {}, "integrations": []},
                {key: value for key, value in old.items() if value is not None},
            ):
                moved_count += 1
                if server not in spec.mcp_servers:
                    added_count += 1
        result[_SPACES_KEY] = converted_spaces

    try:
        load_yaml_spaces_doc(result, strict_repo_ids=False)
    except ValueError as err:
        _conversion_error(f"The Spaces file has a problem: {err}. Nothing was written.", 3)
    return result, old_count, moved_count, added_count


def _publish_conversion(output: Path, data: bytes) -> None:
    fd, temporary = tempfile.mkstemp(dir=output.parent)
    published = False
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
        try:
            os.link(temporary, output)
        except FileExistsError:
            _conversion_error(
                f"{output} already exists. Choose another output file. Nothing was written.", 3
            )
        published = True
    finally:
        try:
            os.unlink(temporary)
        except OSError:
            if published:
                _conversion_error(
                    f"Wrote {output}. Could not remove the temporary file {temporary}. "
                    "No policy was changed.",
                    1,
                )
            # Keep the original refusal or I/O error when publication also failed.


@spaces_app.command("convert")
def spaces_convert_command(
    ctx: typer.Context,
    path: Annotated[str, _CONVERSION_FILE],
    server: Annotated[list[str], _SERVER],
    output: Annotated[str | None, _CONVERSION_OUTPUT] = None,
) -> None:
    """Move old Space settings to one signed receiver. Changes no policy."""
    if len(server) != 1 or not server[0].strip():
        raise typer.BadParameter(
            "Give --server exactly once with the signed receiver's name.", param_hint="--server"
        )
    selector = cast("TenantSelector", ctx.obj)
    if selector.tenant_id is not None or selector.guild_id is not None:
        ctx.fail("Conversion reads a file. Leave out --tenant and --guild.")
    name = server[0]
    try:
        settings = load_settings()
    except (OSError, ValueError, ProviderRuntimeConfigurationError):
        _conversion_error(
            "Cannot load the server settings. Check the configuration. Nothing was written.", 1
        )
    _conversion_server(settings, name)
    source = Path(path)
    try:
        doc = _read(source, encoding="utf-8")
    except SpacesRefused as err:
        _conversion_error(str(err), 1 if isinstance(err.__cause__, OSError) else 3)
    except UnicodeDecodeError:
        _conversion_error(
            f"Cannot read {source}: the file is not valid UTF-8. Nothing was changed.", 1
        )
    converted, old_count, moved_count, added_count = _convert_document(doc, name)
    try:
        data = yaml.safe_dump(converted, sort_keys=False, allow_unicode=False).encode("utf-8")
    except (yaml.YAMLError, UnicodeError):
        _conversion_error("Cannot write the converted Spaces file. Nothing was written.", 1)
    try:
        yaml.load(data, Loader=_EachKeyOnce)
    except yaml.YAMLError:
        _conversion_error(
            "The Spaces file has a problem: the converted YAML could not be read back. "
            "Nothing was written.",
            3,
        )

    destination = None if output is None else Path(output)
    if destination is None:
        try:
            write_all(sys.stdout.buffer, data)
        except OSError:
            _conversion_error("Cannot write the converted Spaces file to stdout.", 1)
    else:
        try:
            _publish_conversion(destination, data)
        except OSError as err:
            _conversion_error(
                f"Cannot write {destination}: {err.strerror}. Nothing was written.", 1
            )

    if moved_count:
        spaces = "Space" if moved_count == 1 else "Spaces"
        status = (
            f'Moved old settings into "{name}" in {moved_count} {spaces}. No policy was changed.'
        )
    elif old_count:
        status = "Removed empty old settings. No server was added. No policy was changed."
    else:
        status = "No old settings were found. No policy was changed."
    if destination is not None:
        status = f"Wrote {destination}. {status}"
    typer.echo(status, err=destination is None)
    if added_count:
        spaces = "Space" if added_count == 1 else "Spaces"
        check_path = "FILE" if destination is None else str(destination)
        typer.echo(
            f'Added "{name}" to {added_count} {spaces}. '
            f"Review these attachments with `daimon spaces check {check_path}`.",
            err=destination is None,
        )


@spaces_app.command("check")
def spaces_check_command(
    ctx: typer.Context,
    path: Annotated[Path, _FILE],
    full: Annotated[bool, _FULL] = False,
    tenant: Annotated[str | None, TENANT_OPTION] = None,
    guild: Annotated[str | None, GUILD_OPTION] = None,
) -> None:
    """Say what apply would change, and who would reach more or less. Changes nothing.
    Exits 3 when apply would refuse."""
    console = Console(emoji=False, highlight=False, soft_wrap=True)
    code = 0

    async def run() -> None:
        nonlocal code
        async with build_runtime(load_settings(), role="migrate") as rt:
            code = await spaces_check(
                sessions=rt.sessionmaker,
                console=console,
                selector=_selector(ctx, tenant, guild),
                path=path,
                full=full,
                anthropic=rt.anthropic,
            )

    run_cli(run(), console=console)
    if code:
        raise typer.Exit(code=code)


@spaces_app.command("apply")
def spaces_apply_command(
    ctx: typer.Context,
    path: Annotated[Path, _FILE],
    base: Annotated[str, _BASE],
    stage_only: Annotated[bool, _STAGE_ONLY] = False,
    why: Annotated[str | None, _WHY] = None,
    approved_by: Annotated[str | None, _APPROVED_BY] = None,
    tenant: Annotated[str | None, TENANT_OPTION] = None,
    guild: Annotated[str | None, GUILD_OPTION] = None,
) -> None:
    """Store the file's Spaces as the next access settings revision."""
    console = Console(emoji=False, highlight=False, soft_wrap=True)

    async def run() -> None:
        settings = load_settings()
        async with build_runtime(settings, role="migrate") as rt:
            await spaces_apply(
                sessions=rt.sessionmaker,
                console=console,
                selector=_selector(ctx, tenant, guild),
                path=path,
                base=base,
                stage_only=stage_only,
                why=why,
                approved_by=approved_by,
                os_user=settings.cli.local_user,
                anthropic=rt.anthropic,
            )

    run_cli(run(), console=console)


@spaces_app.command("export-yaml")
def spaces_export_command(
    ctx: typer.Context,
    output: Annotated[Path | None, _OUTPUT] = None,
    tenant: Annotated[str | None, TENANT_OPTION] = None,
    guild: Annotated[str | None, GUILD_OPTION] = None,
) -> None:
    """Write the stored Spaces as a Spaces file that check and apply read."""
    console = Console(emoji=False, highlight=False, soft_wrap=True)

    async def run() -> None:
        async with build_runtime(load_settings(), role="migrate") as rt:
            text = await spaces_export(
                sessions=rt.sessionmaker, selector=_selector(ctx, tenant, guild)
            )
        if output is None:
            sys.stdout.write(text)
        else:
            output.write_text(text)
            sys.stdout.write(f"Wrote {output}.\n")

    run_cli(run(), console=console)
