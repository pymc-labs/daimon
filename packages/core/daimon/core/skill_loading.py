"""Dynamic skills: the custom skills a chat session loads when it needs them.

A skill feature set to Dynamic (`registry.DYNAMIC`) leaves its custom skills off a session
that can reach the loader (`loader_reaches`) and records them as the session's
`loadable_skills`; the agent is told their names (`loadable_skills_notice`) and reads
them through Daimon's loader tools (`SKILL_LOADER_TOOLS`). Built-in skills always attach.
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import re
import tarfile
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from contextlib import aclosing
from dataclasses import Field, dataclass, replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Final, Protocol

import anthropic
import jwt
import structlog
from daimon.core.capability_tools import SKILL_LOADER_TOOLS as SKILL_LOADER_TOOLS
from daimon.core.execution_grant import WorkflowExecution, current_execution
from daimon.core.features.registry import DYNAMIC, SKILL_FEATURES
from daimon.core.features.session_identity import SessionIdentity
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import download_skill_version, list_skill_versions
from daimon.core.session_snapshot import skill_versions
from daimon.core.skills.ingest import SkillIngestError, retained_archive_files
from daimon.core.stores.agent_daimon_tools import enabled_daimon_tools
from daimon.core.stores.mux_state import get_binding
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from mux.contracts.ids import ChannelRef, Scope, SkillRef, ThreadRef
from mux.drivers.anthropic import names_skill_version
from mux.errors import MuxError
from mux.state.lease import Slot

if TYPE_CHECKING:
    import uuid

    from anthropic import AsyncAnthropic
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.core.config import McpSettings
    from daimon.core.features.model_input import SessionToolset
    from daimon.core.features.snapshot import FeatureSnapshot
    from daimon.core.session_snapshot import MaSkill
    from daimon.core.stores.domain import TurnOriginRow
    from mux.contracts.config import ConfigRevision
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

READ_LANES: Final = 4  # skill reads in flight at once
SKILL_FILES_TTL: Final = timedelta(minutes=15)
NOTICE_WAIT_S: Final = 3.0
"""How long a new conversation's first reply waits to describe its skills; past it the
notice gives their count (`loadable_skills_notice`)."""
_UNREADABLE = (anthropic.APIError, MuxError, SkillIngestError)


class SkillUnreadable(Exception):
    """The provider would not give this skill's files."""


@dataclass(frozen=True)
class LoadableSkill:
    skill_id: str
    version: str
    """The concrete version served: the pinned one, or the newest for `latest`."""
    name: str
    description: str


def agent_reaches_loader(agent: BetaManagedAgentsAgent) -> bool:
    """The agent's part of `loader_reaches`: it mounts Daimon's tools and does not pick them
    one by one (`enabled_daimon_tools`)."""
    return (
        any(server.name == DAIMON_SERVER_NAME for server in agent.mcp_servers)
        and enabled_daimon_tools([tool.model_dump(mode="json") for tool in agent.tools]) is None
    )


def loader_reaches(
    agent: BetaManagedAgentsAgent,
    mcp: McpSettings | None,
    *,
    account_id: uuid.UUID | None,
    toolset: SessionToolset,
    rule_tools: frozenset[str] = frozenset(),
) -> bool:
    """Whether a session created now can call the loader: it mounts Daimon's tools under the
    caller's own credential, which names the session (`chat_session_id`), and its agent neither
    picks those tools one by one (`enabled_daimon_tools`) nor has a rule that asks or denies on
    one (`rule_tools`, `daimon_rule_tools_for`), either of which could keep the loader out.
    Each input is the agent's, the place's or the session's own account, so it holds across
    a session's turns; a change to one replaces the session, as any skill change does."""
    return account_id is not None and place_reaches_loader(
        agent, mcp, daimon_tools=toolset.daimon_tools, rule_tools=rule_tools
    )


def place_reaches_loader(
    agent: BetaManagedAgentsAgent,
    mcp: McpSettings | None,
    *,
    daimon_tools: bool,
    rule_tools: frozenset[str],
) -> bool:
    """`loader_reaches` but the account: the deployment serves Daimon's tools with a signed
    credential, the place gives the agent them (`SessionToolset.daimon_tools`), and no rule
    or one-by-one pick could keep the loader out."""
    return (
        not rule_tools
        and mcp is not None
        and mcp.public_url is not None
        and mcp.jwt_secret is not None
        and daimon_tools
        and agent_reaches_loader(agent)
    )


class SkillTurn(Protocol):
    """What a session's skills are selected and split on. An `Admission` is one."""

    __dataclass_fields__: ClassVar[dict[str, Field[Any]]]

    @property
    def account_id(self) -> uuid.UUID: ...
    @property
    def agent(self) -> BetaManagedAgentsAgent: ...
    @property
    def features(self) -> FeatureSnapshot | None: ...
    @property
    def backend_revision(self) -> ConfigRevision | None: ...
    @property
    def shared_owner(self) -> uuid.UUID | None: ...
    @property
    def daimon_rule_tools(self) -> frozenset[str]: ...
    @property
    def channel_skills(self) -> tuple[MaSkill, ...]: ...
    @property
    def platform_skill_ids(self) -> frozenset[str]: ...
    @property
    def dynamic_skill_ids(self) -> frozenset[str]: ...
    @property
    def skills_left_out(self) -> tuple[MaSkill, ...]: ...
    @property
    def toolset(self) -> SessionToolset: ...
    @property
    def identity(self) -> SessionIdentity: ...


def session_identity(
    admission: SkillTurn, mcp: McpSettings | None, recorded: SessionIdentity | None = None
) -> SessionIdentity:
    """What a chat session for `admission` is built with, the loader included: created now,
    or live with what it `recorded` (`identity_features`, `recorded_identity`). With nothing
    Dynamic in those the loader is not looked for: `loader_reaches` reads every tool."""
    identity = admission.identity
    if recorded is not None:
        identity = replace(
            identity, values=recorded.values, carries_platform=recorded.carries_platform
        )
    if not identity.dynamic_skills and DYNAMIC not in identity.values.values():
        return identity
    return replace(identity, loads_skills=admission_reaches_loader(admission, mcp))


def admission_reaches_loader(admission: SkillTurn, mcp: McpSettings | None) -> bool:
    """`loader_reaches` for a chat session of `admission`: a shared thread has no account. A
    workflow step's calls are its step's to decide (`capability_gate.step_refusal`)."""
    return not isinstance(current_execution.get(), WorkflowExecution) and loader_reaches(
        admission.agent,
        mcp,
        account_id=None if admission.shared_owner is not None else admission.account_id,
        toolset=admission.toolset,
        rule_tools=admission.daimon_rule_tools,
    )


IDENTITY_REF: Final = "identity_features"
LOADABLE_REF: Final = "loadable_skills"
SKILL_FILES_REF: Final = "skill_files"
CARRIES_REF: Final = "platform_skills"
"""What a provider conversation records in its binding's `native_refs`: its identity values,
its loadable skills, "1" where its sandbox can fetch their files, and "1" where it carries
the platform's and capabilities' skills (`SessionIdentity.carries_platform`)."""


def loader_refs(
    identity: SessionIdentity, loadable: Sequence[MaSkill], *, downloads: bool
) -> dict[str, str]:
    """A provider conversation's `native_refs` for its skills: the skill features' values
    when one is off its default or it has skills to load, so one that records none started
    with each at its default (`recorded_identity`)."""
    stored = [pair for pair in identity.stored() if pair[0] in SKILL_FEATURES]
    refs = {IDENTITY_REF: json.dumps(stored)} if stored or loadable else {}
    if identity.carries_platform:
        refs[CARRIES_REF] = "1"
    if not loadable:
        return refs
    return {
        **refs,
        LOADABLE_REF: json.dumps(skill_versions(loadable)),
        **({SKILL_FILES_REF: "1"} if downloads else {}),
    }


def recorded_identity(native_refs: Mapping[str, str]) -> SessionIdentity:
    """What a provider conversation recorded (`loader_refs`). One that recorded no values, as
    every one made before them, started with each at its default (On); one without
    `CARRIES_REF` started without the platform's and capabilities' skills and keeps going
    without them, so this change never replaces it."""
    raw = native_refs.get(IDENTITY_REF)
    stored = () if raw is None else json.loads(raw)
    return replace(SessionIdentity.frozen(stored), carries_platform=CARRIES_REF in native_refs)


def loadable_digest(loadable: Sequence[MaSkill]) -> str:
    """A provider conversation's loadable set as a binding fact: "" for none, so a
    conversation with nothing to load keeps the facts it had."""
    if not loadable:
        return ""
    return hashlib.sha256(json.dumps(sorted(skill_versions(loadable))).encode()).hexdigest()


@dataclass(frozen=True)
class CallerSkills:
    """The skills a caller's conversation loads, and whether it may fetch their files."""

    skills: tuple[tuple[str, str], ...] = ()
    downloads: bool = False


async def caller_loadable_skills(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    chat_session_id: str,
    origin: TurnOriginRow,
) -> CallerSkills | None:
    """What the conversation of the caller's running turn `origin` loads: a Claude thread
    session whose grant is `chat_session_id`, or else the provider conversation bound at the
    turn's own slot (`loader_refs`). None when neither has skills to load."""
    thread = origin.session_thread_id
    async with sessionmaker() as session:
        live = await get_live_thread_session(
            session,
            tenant_id=tenant_id,
            platform=origin.platform,
            thread_id=thread,
            account_id=account_id,
        )
        config = None if live is None else live.effective_config
        if config is not None and config.chat_session_id == chat_session_id:
            return CallerSkills(config.loadable_skills, downloads=True)
        channel = ChannelRef(
            tenant_id=str(tenant_id), platform=origin.platform, channel_id=origin.parent_channel_id
        )
        slot = Slot(thread=ThreadRef(channel=channel, thread_id=thread), account_id=str(account_id))
        binding = await get_binding(session, slot)
    raw = None if binding is None else binding.native_refs.get(LOADABLE_REF)
    if binding is None or raw is None:
        return None
    skills = tuple((i, v) for i, v in json.loads(raw))
    return CallerSkills(skills, downloads=binding.native_refs.get(SKILL_FILES_REF) == "1")


_DESCRIBED: OrderedDict[tuple[Scope, str, str], LoadableSkill] = OrderedDict()
"""Each skill version's name and description, as its caller's scope read them. A version
never changes, so an entry never goes stale; the oldest goes past `_DESCRIBED_MAX`."""
_DESCRIBED_MAX: Final = 4096


async def fetch_loadable_skill(
    client: AsyncAnthropic, scope: Scope, skill_id: str, version: str
) -> LoadableSkill:
    """Name, description and concrete version of one skill; raises `SkillUnreadable`.

    `latest` is the skill's current version (`latest_version`, remembered for a while);
    a version once described is kept (`_DESCRIBED`), so a warm process asks nothing."""
    from daimon.core.turn.session_skills import latest_version  # it imports the turn

    try:
        if version == "latest":
            ref = SkillRef(id=skill_id, source="custom", version="latest")
            version = await latest_version(client, scope, ref)
        key = (scope, skill_id, version)
        if (found := _DESCRIBED.get(key)) is not None:
            return found
        rows = list_skill_versions(client, skill_id, scope=scope)
        async with aclosing(rows):
            named = (row async for row in rows if names_skill_version(version, row.version, row.id))
            row = await anext(named, None)
    except (*_UNREADABLE, ValueError) as exc:
        raise SkillUnreadable(skill_id) from exc
    if row is None:
        raise SkillUnreadable(skill_id)
    found = LoadableSkill(skill_id, row.version, row.name, row.description)
    _DESCRIBED[key] = found
    if len(_DESCRIBED) > _DESCRIBED_MAX:
        _DESCRIBED.popitem(last=False)
    return found


async def fetch_loadable_skills(
    client: AsyncAnthropic, scope: Scope, skills: Sequence[tuple[str, str]]
) -> tuple[LoadableSkill, ...]:
    """`fetch_loadable_skill` for each; one that cannot be read keeps its id as its name."""

    lanes = asyncio.Semaphore(READ_LANES)

    async def one(skill_id: str, version: str) -> LoadableSkill:
        try:
            async with lanes:
                return await fetch_loadable_skill(client, scope, skill_id, version)
        except SkillUnreadable:
            log.warning("skill_loading.describe_failed", skill_id=skill_id)
            return LoadableSkill(skill_id, version, skill_id, "")

    return tuple(await asyncio.gather(*(one(*skill) for skill in skills)))


async def fetch_loadable_skills_within(
    client: AsyncAnthropic,
    scope: Scope,
    skills: Sequence[tuple[str, str]],
    wait_s: float = NOTICE_WAIT_S,
) -> tuple[LoadableSkill, ...] | None:
    """`fetch_loadable_skills`, or None past `wait_s`: a new conversation's first reply
    never waits longer than that to name its skills."""
    try:
        return await asyncio.wait_for(fetch_loadable_skills(client, scope, skills), wait_s)
    except TimeoutError:
        log.warning("skill_loading.describe_timed_out", skills=len(skills), wait_s=wait_s)
        return None


def search_loadable_skills(
    skills: Sequence[LoadableSkill], query: str
) -> tuple[LoadableSkill, ...]:
    """The skills with a word in their name or description that starts with a word of
    `query` (two letters or more), most first (the name counts twice), else in order. Pure."""
    words = {word for word in re.findall(r"\w+", query.lower()) if len(word) > 1}

    def has(text: str, word: str) -> bool:
        return any(found.startswith(word) for found in re.findall(r"\w+", text.lower()))

    def score(skill: LoadableSkill) -> int:
        return sum(2 * has(skill.name, w) + has(skill.description, w) for w in words)

    scored = [(score(skill), skill) for skill in skills]
    ranked = sorted(scored, key=lambda pair: -pair[0])
    return tuple(skill for points, skill in ranked if points)


async def fetch_skill_files(
    client: AsyncAnthropic, scope: Scope, skill: LoadableSkill
) -> dict[str, bytes]:
    """Every file of `skill` at its concrete version; raises `SkillUnreadable`."""
    try:
        data = await download_skill_version(client, skill.skill_id, skill.version, scope=scope)
        return retained_archive_files(data)
    except _UNREADABLE as exc:
        raise SkillUnreadable(skill.skill_id) from exc


def servable_text(body: bytes) -> str | None:
    """A file's text when it is UTF-8 and within `MAX_EDIT_BYTES`; None otherwise."""
    from daimon.core.agent_skill_files import MAX_EDIT_BYTES

    if len(body) > MAX_EDIT_BYTES:
        return None
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError:
        return None


_FILES_AUDIENCE: Final = "daimon:skill-files"


def _files_key(secret: str) -> bytes:
    """A key of its own, so a link is never a credential for Daimon's tools or the reverse."""
    return hashlib.sha256(b"daimon.skill-files\0" + secret.encode()).digest()


@dataclass(frozen=True)
class SkillFilesGrant:
    """What a download link opens: one skill version, as one caller's scope reads it."""

    scope: Scope
    skill_id: str
    version: str


def mint_skill_files_token(
    secret: str, scope: Scope, skill: LoadableSkill, *, now: datetime
) -> str:
    """A signed link token for `skill`'s concrete version, good for `SKILL_FILES_TTL`.
    Mint it only for a skill the caller was shown to own: nothing here checks that."""
    claims = {
        "aud": _FILES_AUDIENCE,
        "exp": now + SKILL_FILES_TTL,
        "tid": scope.tenant_id,
        "aid": scope.account_id,
        "sid": skill.skill_id,
        "ver": skill.version,
    }
    return jwt.encode(claims, _files_key(secret), algorithm="HS256")


def verify_skill_files_token(secret: str, token: str, *, now: datetime) -> SkillFilesGrant | None:
    """The grant a token carries, or None for any token that is forged, expired or malformed."""
    try:
        claims = jwt.decode(
            token,
            _files_key(secret),
            algorithms=["HS256"],
            audience=_FILES_AUDIENCE,
            options={"require": ["exp", "tid", "aid", "sid", "ver"], "verify_exp": False},
        )
    except jwt.PyJWTError:
        return None
    exp, tid, aid, sid, ver = (claims[k] for k in ("exp", "tid", "aid", "sid", "ver"))
    if not (isinstance(exp, int) and all(isinstance(v, str) for v in (tid, aid, sid, ver))):
        return None
    if exp <= int(now.timestamp()):
        return None
    return SkillFilesGrant(resource_scope(tenant_id=tid, account_id=aid), sid, ver)


def pack_skill_files(files: Mapping[str, bytes]) -> bytes:
    """`files` as one `.tar.gz`, each at its path, a script (`#!`) executable. Pure."""
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz", format=tarfile.PAX_FORMAT) as tar:
        for path in sorted(files):
            info = tarfile.TarInfo(path)
            info.size = len(files[path])
            info.mode = 0o755 if files[path].startswith(b"#!") else 0o644
            tar.addfile(info, io.BytesIO(files[path]))
    return out.getvalue()


async def fetch_skill_archive(client: AsyncAnthropic, grant: SkillFilesGrant) -> bytes:
    """The `.tar.gz` of a granted skill version's files, read with the grant's own scope;
    raises `SkillUnreadable`. Bounded by the skill size limits of `retained_archive_files`."""
    skill = LoadableSkill(grant.skill_id, grant.version, "", "")
    files = await fetch_skill_files(client, grant.scope, skill)
    return await asyncio.to_thread(pack_skill_files, files)
