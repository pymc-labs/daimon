"""Channel skills: extra skills a channel's turns run with, on top of the agent's own.

A shared agent can carry a skill one team needs without every channel
getting it. Only a server admin or an operator token adds or removes one
(`authorize`'s SET_CHANNEL_SKILLS); a channel's own admins can't, since a
skill changes what a shared agent does.

A channel may add a workspace library skill (`{t8}-{name}`), or one uploaded
to an agent (`{t8}-{agent}/{name}`) only while that agent answers there and
belongs to no other isolated channel. Each row pins the version added, and
a turn's skills are decided once at admission (`turn_channel_skills`), so a
session's creation and its drift check build the same list
(`daimon.core.session_snapshot.session_skills`). A later upload of the skill
reaches the channel when it is added again.

A `defaults/` agent's skill limited to some platforms (`SkillRef.platforms`)
rides the same path: it stays off the agent at the provider, and admission
adds it ahead of the channel's on those platforms (`turn_platform_skills`).
"""

from __future__ import annotations

import datetime as dt
import re
import uuid
from collections.abc import AsyncIterator, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Final, Literal, NoReturn, Protocol, cast

import anthropic
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsAnthropicSkill,
    BetaManagedAgentsCustomSkill,
)
from anthropic.types.beta.skill_list_response import SkillListResponse
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_pins import agent_pin_names
from daimon.core.authz import Action, Decision, Place, Subject, authorize
from daimon.core.channel_backend import (
    backend_refusal_causes,
    channel_ref,
    current_backend,
    revision_selection,
)
from daimon.core.constants import AGENT_SKILL_CAP, LOADABLE_SKILL_CAP
from daimon.core.defaults.ma_index import (
    find_agent_by_daimon_tag,
    list_skills_lenient,
    list_skills_strict,
    match_skills_by_display_title,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    skill_owner_candidates,
    strip_tenant_prefix,
    tenant_scoped_display_title,
)
from daimon.core.errors import SkillsListTruncatedError, StoreError
from daimon.core.features.model_input import agent_toolset
from daimon.core.features.registry import DYNAMIC, WORKSPACE_SKILLS
from daimon.core.features.session_identity import IDENTITY_RESOLVE_KEYS, SessionIdentity
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import ResolverCache, list_skills_lenient_cached
from daimon.core.permissions import agent_permissions, ruled_agents
from daimon.core.scope import DeploymentDefault, ScopeContext
from daimon.core.session_snapshot import MaSkill, session_skills
from daimon.core.skill_loading import SkillTurn, agent_reaches_loader, place_reaches_loader
from daimon.core.skills.ingest import SkillIngestError
from daimon.core.skills.selfhosted import is_selfhosted_agent, refuse_oversize
from daimon.core.specs import SkillRef
from daimon.core.stores import agent_backends, mux_state
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.channel_changes import record_change
from daimon.core.stores.channel_skills import add_channel_skill, list_channel_skills
from daimon.core.stores.domain import ChangeSurface, ChannelSkillRow
from daimon.core.stores.neutral_catalog import (
    LIBRARY_AGENT_NAME,
    PostgresNeutralCatalog,
    TenantSkill,
    list_tenant_skills,
)
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.user_skills import list_user_skills_for_tenant
from mux.contracts.config import ConfigRevision
from mux.contracts.ids import Provider, Scope
from mux.errors import ScopeViolation
from mux.profiles import MANAGED_AGENTS, neutral_catalog_profile_for
from mux.profiles.selfhosted import LOOP
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.config import Settings
    from daimon.core.features.snapshot import FeatureSnapshot, Sessions

_log = structlog.get_logger(__name__)

# Warnings already logged, keyed by event and what they name: every turn in the
# same place repeats them, so each is logged once per process until it changes.
_LOGGED: set[tuple[str, ...]] = set()
_LOGGED_MAX = 4096

_TRUNCATED = re.compile(r"~[0-9a-f]{4}$")

ChannelSkillRefusal = Literal[
    "not_found",
    "not_usable",
    "no_version",
    "too_many",
    "too_many_loadable",
    "too_large",
    "mount_clash",
]

REFUSALS: Final[dict[ChannelSkillRefusal, str]] = {
    "not_found": "No skill here has that name or id. Nothing changed.",
    "not_usable": (
        "That skill was uploaded to an agent that doesn't answer in this channel, so the "
        "channel can't add it. Nothing changed."
    ),
    "no_version": "That skill has no version to add yet. Nothing changed.",
    "too_many": (
        f"The channel's agent would run with more than {AGENT_SKILL_CAP} skills, the most "
        "one conversation can have. Remove one first. Nothing changed."
    ),
    "too_many_loadable": (
        f"This channel would have more than {LOADABLE_SKILL_CAP} skills waiting to be loaded, "
        "the most one conversation can have. Remove one first. Nothing changed."
    ),
    "too_large": (
        "The channel's agent would run with more skill content than one conversation can "
        "load. Remove one first. Nothing changed."
    ),
    "mount_clash": (
        "That skill loads under the same name as one the channel's agent or this channel "
        "already has. Nothing changed."
    ),
}


def may_set_channel_skills(
    policy: TenantAccessPolicy, subject: Subject, channel_id: str
) -> Decision:
    """Whether `subject` may add or remove `channel_id`'s skills: server admins only, and a
    private channel's only from inside it (`sealed_outside`). Pure."""
    return authorize(
        policy,
        subject=subject,
        action=Action.SET_CHANNEL_SKILLS,
        place=Place(channel_id=channel_id),
    )


@dataclass(frozen=True)
class ChannelSkillChoice:
    """A skill a channel may add, looked up once: what to store."""

    skill_id: str
    version: str
    name: str
    owner_agent_name: str | None


@dataclass(frozen=True)
class NativeSkillDeleteGuard:
    """Authorized native operator edge, absent from the Anthropic default path.

    This grants attached-delete inspection/refusal, not provider deletion.
    An unlocked reference check cannot authorize a later destructive request.
    """

    scope: Scope
    provider: Provider
    account_scope_id: str
    operator_enabled: bool = False
    expected_agent_revisions: tuple[tuple[str, int], ...] = ()

    def require_enabled(self) -> None:
        if self.operator_enabled is not True:
            raise NativeSkillDeleteUnavailable("guard_disabled")
        if (
            neutral_catalog_profile_for(self.provider) is None
            or not self.account_scope_id.strip()
            or self.scope.is_platform
            or self.scope.is_legacy_host_authorized
            or not self.scope.principal_id.strip()
            or not self.scope.authorization_id.strip()
        ):
            raise ScopeViolation(
                "skill-delete", "explicit native tenant/account authorization required"
            )
        try:
            uuid.UUID(self.scope.tenant_id)
            uuid.UUID(self.scope.account_id)
        except ValueError:
            raise ScopeViolation("skill-delete", "tenant/account UUIDs required") from None


class NativeSkillDeleteUnavailable(StoreError):
    """No successful deletion is implied by an unsupported or stale host edge."""

    def __init__(
        self, reason: Literal["guard_disabled", "catalog_changed", "unattached_delete_unbound"]
    ) -> None:
        self.reason = reason
        super().__init__(
            "Native skill deletion is not enabled. Nothing was deleted."
            if reason == "guard_disabled"
            else "The skill catalog or channel references changed. Nothing was deleted; retry."
            if reason == "catalog_changed"
            else "Unattached native skill deletion has no fenced host edge. Nothing was deleted."
        )


class NativeSkillStillAttached(StoreError):
    def __init__(
        self,
        skill_id: str,
        *,
        agents: tuple[tuple[str, int], ...],
        channels: tuple[str, ...],
    ) -> None:
        self.skill_id, self.agents, self.channels = skill_id, agents, channels
        super().__init__("Skill is still attached to an agent or channel. Nothing was deleted.")


async def refuse_native_skill_delete(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    guard: NativeSkillDeleteGuard,
    skill: str,
) -> NoReturn:
    """Read real scoped references and fail closed; never send a provider DELETE.

    Retained older agent revisions may still answer existing sessions. Inspect
    those too. Revision/channel changes invalidate this observation. Even a
    stable unattached observation cannot fence a subsequent attachment, so that
    deletion stays unavailable until a shared catalog mutation fence exists.
    """
    guard.require_enabled()
    tenant_id = uuid.UUID(guard.scope.tenant_id)
    catalog = PostgresNeutralCatalog(
        sessionmaker, provider=guard.provider, account_scope_id=guard.account_scope_id
    )
    versions = await catalog.list_skills(guard.scope)
    matches = {
        row.skill_id
        for row in versions
        if skill
        in (row.skill_id, row.bundle.preview.name, f"{row.agent_name}/{row.bundle.preview.name}")
        or row.display_title == tenant_scoped_display_title(tenant_id=tenant_id, name=skill)
    }
    if len(matches) != 1:
        raise StoreError(
            "No unique skill with that name or id exists in the authorized catalog. "
            "Nothing was deleted."
        )
    skill_id = next(iter(matches))
    before = await catalog.list_agents(guard.scope)
    revisions = {row.catalog_id: row.local_revision for row in before}
    if any(revisions.get(id_) != revision for id_, revision in guard.expected_agent_revisions):
        raise NativeSkillDeleteUnavailable("catalog_changed")
    held: list[tuple[str, int]] = []
    for latest in before:
        for revision in range(1, latest.local_revision + 1):
            row = await catalog.get_agent(guard.scope, latest.catalog_id, local_revision=revision)
            if row is None:
                raise NativeSkillDeleteUnavailable("catalog_changed")
            if any(pin.id == skill_id for pin in row.agent.spec.skills or ()):
                held.append((row.catalog_id, revision))
    async with sessionmaker() as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None:
            raise ScopeViolation("skill-delete", "tenant no longer exists")
        channels = await list_channel_skills(session, tenant_id=tenant_id, platform=tenant.platform)
    after = await catalog.list_agents(guard.scope)
    fresh_versions = await catalog.list_skills(guard.scope)
    async with sessionmaker() as session:
        fresh_channels = await list_channel_skills(
            session, tenant_id=tenant_id, platform=tenant.platform
        )
    if before != after or versions != fresh_versions or channels != fresh_channels:
        raise NativeSkillDeleteUnavailable("catalog_changed")
    attached_channels = tuple(row.channel_id for row in channels if row.skill_id == skill_id)
    if held or attached_channels:
        raise NativeSkillStillAttached(skill_id, agents=tuple(held), channels=attached_channels)
    raise NativeSkillDeleteUnavailable("unattached_delete_unbound")


def _tenant_bodies(rows: Iterable[SkillListResponse], tenant_id: uuid.UUID) -> dict[str, str]:
    bodies: dict[str, str] = {}
    for row in rows:
        if row.source != "custom":
            continue
        body = strip_tenant_prefix(tenant_id=tenant_id, display_title=row.display_title or "")
        if body is not None:
            bodies[row.id] = body
    return bodies


def _lists_held_skills(rows: Iterable[SkillListResponse], agent: BetaManagedAgentsAgent) -> bool:
    listed = {row.id for row in rows}
    return all(skill.skill_id in listed for skill in agent.skills if skill.type == "custom")


def _find(
    rows: Sequence[SkillListResponse], *, tenant_id: uuid.UUID, skill: str
) -> SkillListResponse | None:
    by_id = [row for row in rows if row.id == skill]
    if by_id:
        return by_id[0]
    agent_name, _, name = skill.rpartition("/")
    title = tenant_scoped_display_title(
        tenant_id=tenant_id, name=name, agent_name=agent_name or None
    )
    matches = [row for row in rows if row.source == "custom" and row.display_title == title]
    return max(matches, key=lambda row: row.created_at) if matches else None


_STORED_AT = dt.datetime(2000, 1, 1, tzinfo=dt.UTC)


def _stored_rows(versions: Iterable[TenantSkill]) -> list[SkillListResponse]:
    """The library of a self-hosted workspace: its stored skills, each at its newest version."""
    latest: dict[str, TenantSkill] = {}
    for item in versions:
        held = latest.get(item.skill_id)
        if held is None or _version_number(item.version) > _version_number(held.version):
            latest[item.skill_id] = item
    return [
        SkillListResponse(
            id=item.skill_id,
            created_at=_STORED_AT.isoformat(),
            display_title=item.display_title,
            latest_version=item.version,
            source="custom",
            type="skill",
            updated_at=_STORED_AT.isoformat(),
        )
        for item in latest.values()
    ]


def _version_number(version: str) -> int:
    return int(version) if version.isdigit() else 0


async def choose_channel_skill(
    session: AsyncSession,
    client: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    channel_id: str,
    skill: str,
    agent: BetaManagedAgentsAgent | None,
    current: Sequence[ChannelSkillRow],
    platform: str,
    platform_skills: Mapping[str, Sequence[SkillRef]],
    settings: Settings | None,
) -> ChannelSkillChoice | ChannelSkillRefusal:
    """The skill `skill` (an id, a library name or `agent/name`) names, if the channel may add it.

    `agent` is the agent the channel resolves to now, None when none does;
    `current` is the channel's skills. The skills `platform_skills` adds to
    `agent` on `platform` count toward the cap and the mount check like its
    own (`turn_platform_skills`); the cap is `skill_refusal`'s, read with the
    features at the channel (`settings` is the deployment's). Raises
    SkillsListTruncatedError when the workspace's skills can't all be read.
    """
    stored = agent is not None and is_selfhosted_agent(agent.id)
    if stored:
        versions = await list_tenant_skills(session, tenant_id=tenant_id, provider="selfhosted")
        rows = _stored_rows(versions)
        # A library skill has no owning agent, as on Anthropic.
        owners_of = {
            item.skill_id: item.agent_name
            for item in versions
            if item.agent_name != LIBRARY_AGENT_NAME
        }
    else:
        versions = ()
        rows = await list_skills_strict(client)
        uploads = await list_user_skills_for_tenant(session, tenant_id=tenant_id)
        owners_of = {u.anthropic_id: u.agent_name for u in uploads}
    found = _find(rows, tenant_id=tenant_id, skill=skill.strip())
    bodies = _tenant_bodies(rows, tenant_id)
    if found is None or found.id not in bodies:
        return "not_found"
    body = bodies[found.id]
    policy = await load_access_policy(session, tenant_id=tenant_id)
    stored_owner = owners_of.get(found.id)
    names = {n for n in (agent_pin_names(agent.name, agent.metadata) if agent else ()) if n}
    owners = skill_owner_candidates(
        body, stored_owner=stored_owner, agent_names={*names, *ruled_agents(policy)}
    )
    if not owners and "/" not in body and _TRUNCATED.search(body):
        return "not_usable"  # a cut title may have lost its agent part
    if owners and (
        not owners <= names or agent_permissions(policy, owners).home not in (None, channel_id)
    ):
        return "not_usable"
    owner = min(owners) if owners else None
    name = body.rsplit("/", 1)[-1]
    if not found.latest_version:
        return "no_version"
    others = [row for row in current if row.skill_id != found.id]
    own: list[MaSkill] = list(agent.skills) if agent is not None else []
    from_platform: list[MaSkill] = []
    if agent is not None:
        for ref in platform_skill_refs(agent, platform, platform_skills):
            built_in = _built_in(ref)
            if built_in is not None:
                from_platform.append(built_in)
                continue
            title = tenant_scoped_display_title(tenant_id=tenant_id, name=ref.skill_id)
            from_platform.extend(
                BetaManagedAgentsCustomSkill(type="custom", skill_id=match.id, version="latest")
                for match in match_skills_by_display_title(rows, title)[:1]
            )
    running = [*own, *from_platform]
    held = {s.skill_id for s in running}
    extra = [row for row in others if row.skill_id not in held]
    if found.id not in held:
        refusal = skill_refusal(
            (
                *((s, "agent_skills") for s in own),
                *((s, "platform_skills") for s in from_platform),
                *((_row_skill(row), "channel_skills") for row in extra),
            ),
            BetaManagedAgentsCustomSkill(
                type="custom", skill_id=found.id, version=found.latest_version
            ),
            await channel_skill_leaves(
                session,
                settings,
                tenant_id=tenant_id,
                platform=platform,
                channel_id=channel_id,
                agent=agent,
            ),
        )
        if refusal is not None:
            return refusal
    extra_ids = [row.skill_id for row in extra]
    mounts = _built_in_names(running) | {
        bodies[sid].rsplit("/", 1)[-1] for sid in (*held, *extra_ids) if sid in bodies
    }
    if found.id not in held and name in mounts:
        return "mount_clash"
    if stored:
        sizes = {(item.skill_id, item.version): item.size for item in versions}
        newest = {row.id: row.latest_version for row in rows}
        pins = [
            *((s.skill_id, getattr(s, "version", "latest")) for s in running if s.type == "custom"),
            *((row.skill_id, row.version) for row in others),
            (found.id, found.latest_version),
        ]
        try:
            refuse_oversize(
                sizes.get((sid, ver), sizes.get((sid, newest.get(sid) or ""), 0))
                for sid, ver in dict.fromkeys(pins)
            )
        except SkillIngestError:
            return "too_large"
    return ChannelSkillChoice(
        skill_id=found.id, version=found.latest_version, name=name, owner_agent_name=owner
    )


async def add_skill_to_channel(
    session: AsyncSession,
    client: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    skill: str,
    default: DeploymentDefault,
    actor_account_id: uuid.UUID | None,
    platform_skills: Mapping[str, Sequence[SkillRef]],
    surface: ChangeSurface,
    settings: Settings | None,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> ChannelSkillRow | ChannelSkillRefusal:
    """Add `skill` to `channel_id` for whatever agent answers there now, or say why not.

    The caller has already checked the actor may (`may_set_channel_skills`).
    `platform_skills` is `load_platform_skills`' map, whose skills on
    `platform` count like the agent's own. Raises SkillsListTruncatedError
    like `choose_channel_skill`.
    """
    resolved = await resolve(
        session, context=ScopeContext(tenant_id=tenant_id, channel_id=channel_id), default=default
    )
    agent = (
        await find_agent_by_daimon_tag(
            client, tenant_id=tenant_id, name=resolved.agent_name, records=records
        )
        if resolved.agent_name
        else None
    )
    current = await list_channel_skills(
        session, tenant_id=tenant_id, platform=platform, channel_id=channel_id
    )
    choice = await choose_channel_skill(
        session,
        client,
        tenant_id=tenant_id,
        channel_id=channel_id,
        skill=skill,
        agent=agent,
        current=current,
        platform=platform,
        platform_skills=platform_skills,
        settings=settings,
    )
    if isinstance(choice, str):
        return choice
    row = await add_channel_skill(
        session,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=channel_id,
        skill_id=choice.skill_id,
        version=choice.version,
        name=choice.name,
        owner_agent_name=choice.owner_agent_name,
        actor_account_id=actor_account_id,
    )
    before: list[JsonValue] = [r.name for r in current]
    await record_change(
        session,
        tenant_id=tenant_id,
        platform=platform,
        channel_id=channel_id,
        setting="skills",
        before=list(before),
        after=before if row.name in before else [*before, row.name],
        actor_account_id=actor_account_id,
        surface=surface,
    )
    return row


def _log_once(event: str, key: tuple[str, ...], **fields: object) -> None:
    if (event, *key) in _LOGGED:
        return
    if len(_LOGGED) >= _LOGGED_MAX:
        _LOGGED.clear()
    _LOGGED.add((event, *key))
    _log.warning(event, **fields)


class SkillHolder(Protocol):
    """The skill-selection helpers need only a resolved list, never a provider client."""

    @property
    def skills(self) -> Sequence[MaSkill]: ...


def skill_room(agent: SkillHolder, platform_skills: Sequence[MaSkill] = ()) -> int:
    """How many channel skills a session of `agent` may add under `AGENT_SKILL_CAP`. Pure.

    Every skill the session holds before them counts: the agent's own and the
    platform's (`turn_platform_skills`), Anthropic's built-in ones too, since
    the provider's limit counts the whole `skills` list.
    """
    held = {skill.skill_id for skill in (*agent.skills, *platform_skills)}
    return max(0, AGENT_SKILL_CAP - len(held))


SkillLeaves = Callable[[MaSkill, str], bool]
"""Whether a skill that a skill feature (by key) adds goes to the loader instead of an
attached slot (`SessionIdentity.leaves`)."""


@dataclass(frozen=True)
class FitSkills:
    kept: tuple[MaSkill, ...]
    over: tuple[MaSkill, ...] = ()
    """Past `AGENT_SKILL_CAP`: left out of the conversation."""
    over_loadable: tuple[MaSkill, ...] = ()
    """Past `LOADABLE_SKILL_CAP`."""


def fit_skills(
    held: Iterable[tuple[MaSkill, str]],
    wanted: Sequence[MaSkill],
    key: str,
    leaves: SkillLeaves | None = None,
) -> FitSkills:
    """`wanted`, which `key` adds after the `(skill, key)` pairs `held`, that fit, in order:
    attached ones under `AGENT_SKILL_CAP`, ones `leaves` sends to the loader under
    `LOADABLE_SKILL_CAP`. Every held skill counts where it goes, built-ins too, since the
    provider's limit counts the whole `skills` list. Pure."""
    counted = {skill.skill_id: leaves is not None and leaves(skill, k) for skill, k in held}
    room = {False: AGENT_SKILL_CAP, True: LOADABLE_SKILL_CAP}
    for loads in counted.values():
        room[loads] -= 1
    kept: list[MaSkill] = []
    over: dict[bool, list[MaSkill]] = {False: [], True: []}
    for skill in wanted:
        loads = leaves is not None and leaves(skill, key)
        if room[loads] > 0:
            room[loads] -= 1
            kept.append(skill)
        else:
            over[loads].append(skill)
    return FitSkills(tuple(kept), tuple(over[False]), tuple(over[True]))


def _row_skill(row: ChannelSkillRow) -> MaSkill:
    return BetaManagedAgentsCustomSkill(type="custom", skill_id=row.skill_id, version=row.version)


def _leaves_all(_skill: MaSkill, _key: str) -> bool:
    return True


async def channel_skill_leaves(
    session: AsyncSession,
    settings: Settings | None,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    agent: BetaManagedAgentsAgent | None,
) -> SkillLeaves | None:
    """Which skills a conversation in `channel_id` would leave to the loader, None when none:
    something in its identity is Dynamic there, on the backend the agent runs on, and a
    conversation there reaches the loader (`place_reaches_loader`; off Claude also
    `template_reaches_loader`, as the turn's split reads it). An add cannot know who will
    talk there, so it assumes a person's own conversation on the agent's own choice of
    backend: a person no runtime row names by account, no conversation's own model choice,
    and, on OpenAI, the hosted environment a first turn sets up. A shared thread, a routine
    or a workflow step attaches them as On, and `fit_attached` and its notice cover that.
    A self-hosted agent opens every skill only when it needs it, so it leaves them all."""
    if agent is None:
        return None
    if is_selfhosted_agent(agent.id):
        return _leaves_all

    @asynccontextmanager
    async def same() -> AsyncIterator[AsyncSession]:
        yield session

    place = channel_ref(tenant_id, platform, channel_id)
    pinned = await current_backend(session, place)
    # A cleared pin configures nothing, as admission reads it.
    if pinned is not None and await mux_state.config_origin(session, place, pinned.local) == (
        "channel_clear"
    ):
        pinned = None
    # Imported here: `daimon.core.turn` imports this module.
    from daimon.core.turn.runtime_manifest import RuntimePlace, template_reaches_loader

    if pinned is None:
        # The agent's own choice as a turn selects it (`resolve_turn_backend`): its setting
        # read by id. A name never selects one (`agent_native_provider` only refuses by it).
        setting = await agent_backends.current(
            session, tenant_id, derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
        )
        selection = revision_selection(setting)
        revision = None if selection is None else ConfigRevision.create(place, 1, selection)
        runtime = RuntimePlace.agent_own(tenant_id, agent)
    else:
        revision, runtime = pinned, RuntimePlace(str(tenant_id), None, None)
    backend = (
        None
        if revision is None or revision.backend == MANAGED_AGENTS.provider
        else revision.backend
    )
    if backend == LOOP.provider:
        return _leaves_all
    if not agent_reaches_loader(agent):
        return None
    if revision is not None and backend is not None:
        project = settings.channel_openai_project if settings is not None else None
        # This process may lack the provider's key the turn's host has: a host without it
        # runs no conversation on that provider at all, so the add assumes it (`key_checked`).
        if not template_reaches_loader(revision, runtime, project, key_checked=False):
            return None
    features = await resolve_features(
        cast("Sessions", same),
        settings,
        FeaturePlace.of(tenant_id, platform, channel_id, agent_id=agent.id, backend=backend),
        keys=IDENTITY_RESOLVE_KEYS,
    )
    identity = replace(SessionIdentity.of(features), loads_skills=True)
    if DYNAMIC not in identity.values.values() or settings is None:
        return None
    # Imported here: `daimon.core.turn` imports this module.
    from daimon.core.turn.approvals import daimon_rule_tools_for

    rule_tools = await daimon_rule_tools_for(
        cast("async_sessionmaker[AsyncSession]", same),
        settings.tool_safety,
        tenant_id=tenant_id,
        agent_id=agent.id,
    )
    reaches = place_reaches_loader(
        agent,
        settings.mcp,
        daimon_tools=agent_toolset(features, agent).daimon_tools,
        rule_tools=rule_tools,
    )
    return identity.leaves if reaches else None


def skill_refusal(
    held: Iterable[tuple[MaSkill, str]], new: MaSkill, leaves: SkillLeaves | None
) -> ChannelSkillRefusal | None:
    """Why a channel whose conversation holds `held` (`(skill, feature key)` pairs: the agent's
    own, the platform's, the channel's) may not add `new`, None when it may: the rule a
    conversation is built with (`fit_skills`), so a skill left to the loader takes no attached
    slot. Without `leaves` every skill attaches, under `AGENT_SKILL_CAP`. Pure."""
    fit = fit_skills(held, [new], "channel_skills", leaves)
    if fit.over:
        return "too_many"
    return "too_many_loadable" if fit.over_loadable else None


def fit_attached(identity: SessionIdentity, admission: SkillTurn) -> FitSkills:
    """`admission.channel_skills` with what `identity` attaches beside the agent's own under
    `AGENT_SKILL_CAP`, and in `over` all a new conversation goes without past it: admission's
    (`Admission.skills_left_out`), then these. Admission fit them so already, unless it left
    some to the loader for a session that, built, attaches them (a shared thread, a rule,
    recorded On values)."""
    skills = admission.channel_skills
    own = session_skills(admission.agent, (), identity=identity)
    attached = identity.extra_skills(skills, admission.platform_skill_ids)
    fit = fit_skills(((s, "agent_skills") for s in own), attached, "channel_skills")
    dropped = [s.skill_id for s in fit.over]
    if dropped:
        _log.warning("channel_skills.attached_over_cap", dropped=dropped, cap=AGENT_SKILL_CAP)
    # A conversation without the platform's and capabilities' skills misses none of them.
    left = tuple(
        s
        for s in admission.skills_left_out
        if identity.carries_platform or s.skill_id not in admission.platform_skill_ids
    )
    return FitSkills(tuple(s for s in skills if s.skill_id not in dropped), (*left, *fit.over))


@dataclass(frozen=True)
class SessionSkills:
    """A turn's skills as one session has them."""

    attached: list[MaSkill]
    """The agent's own that attach, then `extra`."""
    extra: tuple[MaSkill, ...]
    loadable: tuple[MaSkill, ...]
    """Left to the loader, under its own limit."""
    left_out: tuple[MaSkill, ...]
    """Past the attached limit (`fit_attached`)."""


def new_session_skills(identity: SessionIdentity, admission: SkillTurn) -> SessionSkills:
    """What a session of `admission` built with `identity` attaches, loads and goes without."""
    fit, ids = fit_attached(identity, admission), admission.platform_skill_ids
    extra = identity.extra_skills(fit.kept, ids)
    return SessionSkills(
        session_skills(admission.agent, extra, identity=identity),
        extra,
        identity.loadable_skills(admission.agent.skills, fit.kept, ids),
        fit.over,
    )


def _log_over_cap(event: str, key: tuple[str, ...], fit: FitSkills, **fields: object) -> None:
    """The existing trim's warning, once per cap a turn went past."""
    for dropped, cap in ((fit.over, AGENT_SKILL_CAP), (fit.over_loadable, LOADABLE_SKILL_CAP)):
        if ids := [s.skill_id for s in dropped]:
            _log_once(event, (*key, *ids), **fields, dropped=ids, cap=cap)


def remove_label(shown: int, total: int) -> str:
    """The label of a remove list that can tick only `shown` of a channel's `total` skills."""
    if total <= shown:
        return "Remove"
    return f"Remove (first {shown} shown; remove some to reach the rest)"


def platform_skill_refs(
    agent: BetaManagedAgentsAgent,
    platform: str,
    platform_skills: Mapping[str, Sequence[SkillRef]],
) -> tuple[SkillRef, ...]:
    """The skills `defaults/` limits to `platform` for `agent`, by its seeded name. Pure.

    `platform_skills` maps each default agent's name to its platform-limited
    refs (`load_platform_skills`). Only the agent the defaults pipeline manages
    gets them, never a fork or another agent that took its name.
    """
    metadata = agent.metadata or {}
    if metadata.get(MA_METADATA_KEY_MANAGED) != "true":
        return ()
    refs = platform_skills.get(metadata.get(MA_METADATA_KEY_NAME, ""), ())
    return tuple(ref for ref in refs if ref.platforms is not None and platform in ref.platforms)


def feature_skill_refs(features: FeatureSnapshot | None) -> tuple[SkillRef, ...]:
    """The seeded skills of the capabilities `features` has On or Dynamic at a session's
    place (`WORKSPACE_SKILLS`), for any agent. Never on the agent, so a place with the
    capability Off, or not resolved, never sees one. Pure."""
    if features is None:
        return ()
    return tuple(
        SkillRef(type="custom", skill_id=name)
        for name, key in WORKSPACE_SKILLS.items()
        if key in features.features and features.get(key).on
    )


# Ceiling on what `PlatformSkillMemory` keeps; past it, it starts over.
_MEMORY_MAX = 4096
# How long a platform skill the provider refused stays out of new sessions.
PLATFORM_SKILL_RETRY_AFTER: Final = dt.timedelta(hours=1)


@dataclass
class PlatformSkillMemory:
    """What this process remembers about platform-limited skills, per tenant.

    `found` keeps each custom skill's id from the last skills list that showed
    it, so a failed read leaves a session's skills as they were rather than
    dropping the skill and replacing the session. `refused` keeps a skill the
    provider refused at session create out of new sessions until a deadline
    (`refuse`), so the drift check doesn't replace a session on every turn.
    """

    found: dict[tuple[uuid.UUID, str], str] = field(
        default_factory=dict[tuple[uuid.UUID, str], str]
    )
    refused: dict[tuple[uuid.UUID, str], dt.datetime] = field(
        default_factory=dict[tuple[uuid.UUID, str], dt.datetime]
    )

    def refuse(self, tenant_id: uuid.UUID, skill_id: str, *, now: dt.datetime) -> bool:
        """Leave `skill_id` out of the tenant's sessions for a while; False if it already was."""
        self.refused = {key: until for key, until in self.refused.items() if until > now}
        if (tenant_id, skill_id) in self.refused:
            return False
        if len(self.refused) >= _MEMORY_MAX:
            self.refused.clear()
        self.refused[(tenant_id, skill_id)] = now + PLATFORM_SKILL_RETRY_AFTER
        return True

    def is_refused(self, tenant_id: uuid.UUID, skill_id: str, *, now: dt.datetime) -> bool:
        until = self.refused.get((tenant_id, skill_id))
        return until is not None and until > now

    def remember(self, tenant_id: uuid.UUID, name: str, skill_id: str | None) -> None:
        """Record what a complete skills list showed for `name`: its id, or None for gone."""
        if skill_id is None:
            self.found.pop((tenant_id, name), None)
            return
        if len(self.found) >= _MEMORY_MAX:
            self.found.clear()
        self.found[(tenant_id, name)] = skill_id


def _built_in(ref: SkillRef) -> BetaManagedAgentsAnthropicSkill | None:
    """The provider built-in `ref` names, at its latest version; None for a custom skill."""
    if ref.type == "custom":
        return None
    return BetaManagedAgentsAnthropicSkill(type=ref.type, skill_id=ref.skill_id, version="latest")


def _built_in_names(skills: Iterable[MaSkill]) -> set[str]:
    """The mount names of `skills`' provider built-ins, which load under their ids."""
    return {
        skill.skill_id for skill in skills if isinstance(skill, BetaManagedAgentsAnthropicSkill)
    }


def picked_platform_skills(
    refs: Iterable[SkillRef], agent: SkillHolder, id_of: Callable[[str], str | None]
) -> tuple[list[MaSkill], list[str]]:
    """`refs` as the skills they are at latest, those `agent` holds itself and repeats left
    out, and the names of the custom ones `id_of` has no id for. Pure."""
    held = {skill.skill_id for skill in agent.skills}
    picked: list[MaSkill] = []
    missing: list[str] = []
    for ref in refs:
        skill: MaSkill | None = _built_in(ref)
        if skill is None:
            if (skill_id := id_of(ref.skill_id)) is None:
                missing.append(ref.skill_id)
                continue
            skill = BetaManagedAgentsCustomSkill(type="custom", skill_id=skill_id, version="latest")
        if skill.skill_id in held:
            continue
        held.add(skill.skill_id)
        picked.append(skill)
    return picked, missing


async def remember_seeded_skills(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    names: Sequence[str],
    memory: PlatformSkillMemory,
    cache: ResolverCache | None = None,
) -> None:
    """Find each seeded skill in `names` by its seeded title in the skills list (shared
    through `cache`) and keep its id in `memory`. A failed or incomplete read keeps the id
    `memory` last saw; no names, no read. Without a `client` the ids are those `memory` has."""
    if client is None or not names:
        return
    listed: list[SkillListResponse] = []
    complete = False
    try:
        listed, truncated = await (
            list_skills_lenient(client)
            if cache is None
            else list_skills_lenient_cached(client, cache)
        )
        complete = not truncated
    except (anthropic.APIError, SkillsListTruncatedError) as error:
        _log.warning(
            "channel_skills.list_failed",
            tenant_id=str(tenant_id),
            causes=backend_refusal_causes(error),
        )
    for name in names:
        title = tenant_scoped_display_title(tenant_id=tenant_id, name=name)
        matches = match_skills_by_display_title(listed, title)
        if matches or complete:
            memory.remember(tenant_id, name, matches[0].id if matches else None)


async def turn_platform_skills(
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    agent: BetaManagedAgentsAgent,
    platform_skills: Mapping[str, Sequence[SkillRef]],
    now: dt.datetime,
    memory: PlatformSkillMemory | None = None,
    cache: ResolverCache | None = None,
    extra: Sequence[SkillRef] = (),
    leaves: SkillLeaves | None = None,
) -> FitSkills:
    """The skills `defaults/` adds to a session of `agent` on `platform`, at latest, then
    `extra`, the skills of the capabilities On here (`feature_skill_refs`).

    A built-in needs no read. A custom skill is found by its seeded title in
    the skills list (shared through `cache`). A failed or incomplete read
    keeps the id `memory` last saw; one never seen, or gone from a complete
    list, is left out and the turn runs without it, with a warning logged once
    per process until what is missing changes. A skill the provider refused
    (`PlatformSkillMemory.refuse`) stays out until its deadline, and one the
    agent already holds is not added twice. Only the room the agent's own
    skills leave is filled, the first refs first (`fit_skills`, with `leaves`); the
    rest are its `over`.
    """
    refs = (*platform_skill_refs(agent, platform, platform_skills), *extra)
    if not refs:
        return FitSkills(())
    memory = memory if memory is not None else PlatformSkillMemory()
    custom = [ref.skill_id for ref in refs if _built_in(ref) is None]
    await remember_seeded_skills(
        client, tenant_id=tenant_id, names=custom, memory=memory, cache=cache
    )
    known, missing = picked_platform_skills(
        refs, agent, lambda name: memory.found.get((tenant_id, name))
    )
    picked = [s for s in known if not memory.is_refused(tenant_id, s.skill_id, now=now)]
    if missing:
        _log_once(
            "channel_skills.platform_skills_unavailable",
            (str(tenant_id), platform, *missing),
            tenant_id=str(tenant_id),
            platform=platform,
            missing=missing,
        )
    fit = fit_skills(((s, "agent_skills") for s in agent.skills), picked, "platform_skills", leaves)
    # An agent near the cap would otherwise fail every session on this platform.
    _log_over_cap(
        "channel_skills.platform_skills_over_cap",
        (str(tenant_id), platform, agent.id),
        fit,
        tenant_id=str(tenant_id),
        platform=platform,
        agent_id=agent.id,
    )
    return fit


def applicable_skills(
    rows: Sequence[ChannelSkillRow],
    *,
    agent: SkillHolder,
    agent_names: tuple[str | None, ...],
    bodies: dict[str, str] | None,
    platform_skills: Sequence[MaSkill] = (),
) -> tuple[BetaManagedAgentsCustomSkill, ...]:
    """The rows a session of `agent` may add, in order, before the cap (`skill_room`). Pure.

    Left out: another agent's upload, a skill the session holds already (the
    agent's or the platform's), and one whose mount name clashes with an
    earlier skill: a built-in's id, or a custom skill's name in `bodies`.
    `bodies` None (unreadable) checks the built-ins only.
    """
    held = {skill.skill_id for skill in (*agent.skills, *platform_skills)}
    mounts = _built_in_names((*agent.skills, *platform_skills))
    if bodies is not None:
        mounts |= {bodies[sid].rsplit("/", 1)[-1] for sid in held if sid in bodies}
    picked: list[BetaManagedAgentsCustomSkill] = []
    for row in rows:
        if not channel_pin_applies(row, agent_names=agent_names):
            continue
        if row.skill_id in held or row.name in mounts:
            continue
        mounts.add(row.name)
        held.add(row.skill_id)
        picked.append(
            BetaManagedAgentsCustomSkill(type="custom", skill_id=row.skill_id, version=row.version)
        )
    return tuple(picked)


def channel_pin_applies(row: ChannelSkillRow, *, agent_names: tuple[str | None, ...]) -> bool:
    """The owner filter used by live channel skill preparation and contained reads."""
    return row.owner_agent_name is None or row.owner_agent_name in agent_names


async def _mount_names(
    client: AsyncAnthropic,
    tenant_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
    cache: ResolverCache | None,
) -> dict[str, str] | None:
    """Each listed skill's name by its id, None when the list can't be read whole."""
    try:
        listed, truncated = await (
            list_skills_lenient(client)
            if cache is None
            else list_skills_lenient_cached(client, cache)
        )
        if cache is not None and not truncated and not _lists_held_skills(listed, agent):
            # The shared listing predates a skill the agent now holds, whose
            # mount would escape the clash check: read it fresh.
            listed, truncated = await list_skills_lenient(client)
        return None if truncated else _tenant_bodies(listed, tenant_id)
    except (anthropic.APIError, SkillsListTruncatedError) as error:
        _log.warning(
            "channel_skills.list_failed",
            tenant_id=str(tenant_id),
            causes=backend_refusal_causes(error),
        )
        return None


async def turn_channel_skills(
    sessionmaker: async_sessionmaker[AsyncSession],
    client: AsyncAnthropic | None,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    agent: BetaManagedAgentsAgent,
    agent_names: tuple[str | None, ...],
    rows: Sequence[ChannelSkillRow] | None = None,
    cache: ResolverCache | None = None,
    platform_skills: Sequence[MaSkill] = (),
    leaves: SkillLeaves | None = None,
) -> FitSkills:
    """The extra skills a turn in `channel_id` runs with, after `platform_skills`.

    One DB read; the skills list is read only when the channel adds something,
    to keep a clashing mount (which would fail the session) out, and not without
    a `client`. With `cache` that list is shared across turns for a few seconds. Skills past the cap
    (`fit_skills`, with `leaves`) are left out into `over`, the most recently added ones
    (rows come oldest first), with a warning naming them, logged once per channel and
    process until the dropped set changes.
    """
    if rows is None:
        async with sessionmaker() as session:
            rows = await list_channel_skills(
                session, tenant_id=tenant_id, platform=platform, channel_id=channel_id
            )
    if not rows:
        return FitSkills(())
    bodies = None if client is None else await _mount_names(client, tenant_id, agent, cache)
    wanted = applicable_skills(
        rows, agent=agent, agent_names=agent_names, bodies=bodies, platform_skills=platform_skills
    )
    held = (
        *((s, "agent_skills") for s in agent.skills),
        *((s, "platform_skills") for s in platform_skills),
    )
    fit = fit_skills(held, wanted, "channel_skills", leaves)
    _log_over_cap(
        "channel_skills.over_cap",
        (str(tenant_id), platform, channel_id),
        fit,
        tenant_id=str(tenant_id),
        channel_id=channel_id,
    )
    return fit


__all__ = [
    "PLATFORM_SKILL_RETRY_AFTER",
    "REFUSALS",
    "ChannelSkillChoice",
    "ChannelSkillRefusal",
    "FitSkills",
    "PlatformSkillMemory",
    "SessionSkills",
    "add_skill_to_channel",
    "applicable_skills",
    "choose_channel_skill",
    "feature_skill_refs",
    "fit_attached",
    "fit_skills",
    "may_set_channel_skills",
    "new_session_skills",
    "platform_skill_refs",
    "remove_label",
    "skill_room",
    "turn_channel_skills",
    "turn_platform_skills",
]
