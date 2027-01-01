"""Custom and channel skills a template carries to a provider that installs them per session.

Capture measures each source skill once per version (`skill_sizes`); a skill past
the profile's inline and upload limits (`skill_spend`) is a named `skill:<id>`
loss, never a silent one. The turn uploads each remaining skill once per version
(`skill_copies`) and attaches the copies to its session; Gemini reads a large
copy's files back at session start (`SessionSkillFiles`). A skill left out at the
turn (a channel's, or one whose upload failed) is told to the agent
(`missing_skills_notice`).
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import re
import uuid
import zipfile
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import PurePosixPath
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import structlog
from anthropic import AnthropicError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsCustomSkill
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.defaults.loader import parse_skill_markdown
from daimon.core.defaults.ma_index import download_skill_version
from daimon.core.errors import DaimonError, TurnError
from daimon.core.skill_zip import MAX_UNCOMPRESSED_BYTES
from daimon.core.skills.ingest import SkillIngestError, retained_archive_files
from daimon.core.skills.latest_versions import LATEST_VERSIONS
from daimon.core.stores.agent_notices import record_agent_notices
from daimon.core.stores.domain import SkillCopyRow, SkillSizeRow
from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog
from daimon.core.stores.skill_copies import (
    get_skill_copy,
    get_skill_sizes,
    put_skill_copy,
    put_skill_size,
)
from daimon.core.turn.agent_notices import connections_over_limit_notice, missing_skills_notice
from mux.contracts.ids import ResourceRef, Scope, SkillRef
from mux.contracts.ports import Skills
from mux.contracts.profile import Profile
from mux.contracts.resources import (
    SESSION_CREATED,
    Agent,
    AgentSpec,
    EnvironmentSpec,
    SkillUpload,
    SkillUploadFile,
)
from mux.errors import MuxError, ProviderError
from mux.profiles import INLINE_REUSE, PERSISTENT_WORKSPACE, network_effect
from pydantic import JsonValue
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.contained_run import ContainedGrant, ContainedRun
    from daimon.core.features.session_identity import SessionIdentity
    from daimon.core.session_snapshot import MaSkill
    from daimon.core.turn.prepare import ProviderPreparationRequest

log = structlog.get_logger(__name__)
_DROP_NAME = re.compile(r"[A-Za-z0-9_.-]+")
_MANIFEST_BYTES = 1024 * 1024


def read_blip(error: BaseException) -> TurnError | None:
    """The busy error a skill read's blip (a timeout, a 5xx or 429) becomes, else None.

    A blip proves no loss, so it propagates and the caller retries, as a turn does.
    """
    from daimon.core.channel_backend import transient_failure

    busy = TurnError(kind="upstream", cause=error)
    busy.__cause__ = error
    return busy if transient_failure(busy) else None


def attaches_session_skills(profile: Profile) -> bool:
    """Whether the profile installs a template's custom and channel skills per session."""
    supported = profile.support_for("skills_bundle") != "unsupported"
    return profile.skill_limits is not None and supported


def carried_skills(spec: AgentSpec) -> tuple[SkillRef, ...]:
    """Skills with bytes to carry: custom and channel ones, not a provider's built-ins."""
    return tuple(s for s in spec.skills or () if s.source in (None, "custom"))


#: Anthropic's built-in skills, each with the open one under `defaults/skills/` a
#: provider without them gets instead (own text, open libraries).
OPEN_SKILLS: Mapping[str, str] = {
    "docx": "open-docx",
    "pptx": "open-pptx",
    "xlsx": "open-xlsx",
    "pdf": "open-pdf",
}


async def open_skills(
    sessionmaker: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    built_in_ids: Iterable[str],
) -> tuple[tuple[SkillRef, ...], tuple[str, ...]]:
    """The tenant's open copies of these built-in skills, and the `skill:` loss of each left out.

    A built-in has no copy when it has no open equivalent, or the tenant has not been
    seeded with it yet (a deploy seeds `defaults/skills`; a keyless install never does).
    """
    from daimon.core.stores.seeded_skills import load_seeded_skill

    ids = tuple(dict.fromkeys(built_in_ids))
    async with sessionmaker() as session:
        rows = {
            i: await load_seeded_skill(session, tenant_id=tenant_id, name=OPEN_SKILLS[i])
            for i in ids
            if i in OPEN_SKILLS
        }
    copies = tuple(
        SkillRef(id=r.anthropic_id, version="latest", source="custom") for r in rows.values() if r
    )
    return copies, tuple(f"skill:{i}" for i in ids if rows.get(i) is None)


def skill_names(sizes: Mapping[tuple[str, str], SkillSizeRow]) -> dict[str, str]:
    """Each measured skill's own name by id, for people; a drop keys it by id."""
    return {row.skill_id: row.name for row in sizes.values() if _DROP_NAME.fullmatch(row.name)}


def fitting_skills(
    profile: Profile,
    pins: Sequence[SkillRef],
    sizes: Mapping[tuple[str, str], SkillSizeRow],
    *,
    reserved: int = 0,
) -> tuple[SkillRef, ...]:
    """The measured pins the profile installs, in order, together within `combined_bytes`.

    `reserved` is what the environment's own inline files (Gemini's package hook)
    already spend of that budget; the skills get the rest (`skill_spend`).
    """
    limits = profile.skill_limits
    combined = (
        limits.combined_bytes - reserved
        if limits is not None and limits.combined_bytes is not None
        else None
    )
    kept: list[SkillRef] = []
    used = 0
    for pin in pins:
        row = sizes.get((pin.id, str(pin.version)))
        spend = skill_spend(profile, row) if row is not None else None
        if spend is None or (combined is not None and used + spend > combined):
            continue
        used += spend
        kept.append(pin)
    return tuple(kept)


def environment_inline_bytes(profile: Profile, environment: EnvironmentSpec | None) -> int:
    """What `environment`'s own inline files spend of the budget skills share with them.

    Only Gemini mounts both inline into one environment (`validate_targets`).
    """
    from mux.drivers.gemini import compile_environment, inline_bytes
    from mux.profiles import INLINE_REUSE

    if environment is None or profile.profile_id != INLINE_REUSE.profile_id:
        return 0
    return inline_bytes(compile_environment(environment))


def skill_losses(pins: Sequence[SkillRef], kept: Sequence[SkillRef]) -> tuple[str, ...]:
    """A `skill:` loss for each pin left out, by id: measured or not, the same loss."""
    return tuple(sorted({f"skill:{p.id}" for p in pins if p not in kept}))


def skill_fits(profile: Profile, row: SkillSizeRow) -> bool:
    limits = profile.skill_limits
    return limits is not None and limits.fits(
        total_bytes=row.total_bytes,
        largest_file_bytes=row.largest_file_bytes,
        files=row.file_count,
        text=row.text_only,
    )


def skill_spend(profile: Profile, row: SkillSizeRow) -> int | None:
    """What an installed skill takes of the shared inline budget; None: it can't install.

    A skill within the inline limits spends its bytes. One past them that fits the
    upload tier (Gemini) uploads at session start and spends only its SKILL.md, the
    one file mounted inline (mux `validate_targets` counts it).
    """
    if skill_fits(profile, row):
        return row.total_bytes
    inline, upload = profile.skill_limits, profile.skill_upload_limits
    if (
        inline is None
        or upload is None
        or row.manifest_bytes is None
        or row.manifest_bytes < 0
        or row.manifest_bytes > inline.file_bytes
        or not upload.fits(
            total_bytes=row.total_bytes,
            largest_file_bytes=row.largest_file_bytes,
            files=row.file_count,
            text=row.text_only,
        )
    ):
        return None
    return row.manifest_bytes


#: `manifest_bytes` of a skill whose SKILL.md was read and is not text.
NOT_TEXT = -1


def measure_archive(tenant_id: uuid.UUID, skill_id: str, version: str, data: bytes) -> SkillSizeRow:
    """Size one source archive; one Daimon can't read counts as over every limit."""
    try:
        files = retained_archive_files(data)
    except SkillIngestError:
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                infos = [info for info in archive.infolist() if not info.is_dir()]
                manifest = next(
                    (
                        info
                        for info in infos
                        if PurePosixPath(info.filename).name == "SKILL.md"
                        and len(PurePosixPath(info.filename).parts) <= 2
                        and info.file_size <= _MANIFEST_BYTES
                    ),
                    None,
                )
                head = archive.read(manifest) if manifest is not None else b""
        except zipfile.BadZipFile:
            raise ValueError("source skill archive is unreadable") from None
        sizes = [info.file_size for info in infos]
        # No manifest_bytes: an unreadable archive fits no tier.
        return SkillSizeRow(
            tenant_id=tenant_id,
            skill_id=skill_id,
            version=version,
            name=_manifest_name(head, skill_id),
            total_bytes=max(sum(sizes), MAX_UNCOMPRESSED_BYTES + 1),
            largest_file_bytes=max(sizes, default=0),
            file_count=len(sizes),
            text_only=False,
        )
    return SkillSizeRow(
        tenant_id=tenant_id,
        skill_id=skill_id,
        version=version,
        name=_manifest_name(files["SKILL.md"], skill_id),
        total_bytes=sum(len(body) for body in files.values()),
        largest_file_bytes=max(len(body) for body in files.values()),
        file_count=len(files),
        text_only=all(_is_text(body) for body in files.values()),
        # mux mounts an uploaded skill's SKILL.md inline, so it must be text; a marker
        # records that it was checked, so the row is never read again for it.
        manifest_bytes=len(files["SKILL.md"]) if _is_text(files["SKILL.md"]) else NOT_TEXT,
    )


def _manifest_name(manifest: bytes, skill_id: str) -> str:
    try:
        return parse_skill_markdown(manifest.decode(), source="SKILL.md")[0].name
    except (UnicodeDecodeError, DaimonError):
        return skill_id


def _is_text(body: bytes) -> bool:
    try:
        body.decode()
    except UnicodeDecodeError:
        return False
    return True


async def source_skill_archive(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    *,
    scope: Scope,
    record: Agent | None,
    skill_id: str,
    version: str,
) -> bytes:
    """A source skill version's archive: a record's own catalog copy, else Managed Agents.

    A converted record keeps its skills after the Managed Agents original is gone.
    """
    if record is not None and record.ref.provider == "selfhosted":
        catalog = PostgresNeutralCatalog(
            sessionmaker, provider="selfhosted", account_scope_id=scope.tenant_id
        )
        pins = (p for p in record.spec.skills or () if (p.id, p.version) == (skill_id, version))
        pin = next(pins, SkillRef(id=skill_id, version=version, source="custom"))
        try:
            stored = await catalog.get_agent_skill(scope, record, pin)
        except (MuxError, SQLAlchemyError) as error:
            log.warning(
                "session_skills.catalog_unread",
                skill_id=skill_id,
                causes=backend_refusal_causes(error),
            )
            stored = None
        if stored is not None:
            return stored.bundle.zip_bytes
    return await download_skill_version(anthropic, skill_id=skill_id, version=version, scope=scope)


async def measure_skills(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    *,
    scope: Scope,
    tenant_id: uuid.UUID,
    pins: Iterable[tuple[str, str]],
    record: Agent | None = None,
    manifests: bool = True,
) -> dict[tuple[str, str], SkillSizeRow]:
    """Each `(skill_id, version)`'s size, downloading only versions never measured.

    A version that can't be read is absent from the result, never cached: it costs
    only its own skill, and the next capture tries it again. A blip propagates
    instead (`read_blip`): it proves no loss. Each size is stored as
    soon as it is measured, by a task the caller's timeout or cancel never stops,
    so a retry downloads only what a timed-out try left unmeasured. `manifests`
    is false for a profile with no upload tier, which never reads `manifest_bytes`.
    """
    wanted = tuple(dict.fromkeys(pins))
    # Taken before the read: one that finishes meanwhile is still joined, not redone.
    owner = record.ref if record is not None else None
    running = {
        pin: task
        for pin in wanted
        if (task := _running((tenant_id, scope, owner, *pin))) is not None
    }
    async with sessionmaker() as db:
        stored = await get_skill_sizes(db, tenant_id=tenant_id, pins=wanted)
    # A readable row measured before manifest_bytes is measured again, once; until
    # then (or if that read fails) its stored size still counts.
    known = {
        pin: row
        for pin, row in stored.items()
        if not manifests
        or row.manifest_bytes is not None
        or row.total_bytes > MAX_UNCOMPRESSED_BYTES
    }
    todo = [pin for pin in wanted if pin not in known]
    tasks = [
        running.get(pin)
        or _measuring(
            sessionmaker, anthropic, scope=scope, tenant_id=tenant_id, record=record, pin=pin
        )
        for pin in todo
    ]
    measured = await asyncio.gather(
        *(asyncio.shield(task) for task in tasks), return_exceptions=True
    )
    fresh: dict[tuple[str, str], SkillSizeRow] = {}
    for pin, row in zip(todo, measured, strict=True):
        if isinstance(row, BaseException):
            if pin not in stored:
                raise row
            log.warning("skill_size.remeasure_failed", skill_id=pin[0], error=type(row).__name__)
        elif row is not None:
            fresh[pin] = row
    return {**stored, **fresh}


#: A measurement's caller and source: the scope and record it reads with, by skill and version.
_MeasureKey = tuple[uuid.UUID, Scope, ResourceRef | None, str, str]
#: Measurements in flight: a strong reference keeps an abandoned one running, and a
#: second caller reading the same way joins it instead of downloading again.
_IN_FLIGHT: dict[_MeasureKey, asyncio.Task[SkillSizeRow | None]] = {}


def cancel_pending_measures() -> None:
    """Cancel every unfinished measurement; for test isolation only."""
    for task in list(_IN_FLIGHT.values()):
        task.cancel()
    _IN_FLIGHT.clear()


def _running(key: _MeasureKey) -> asyncio.Task[SkillSizeRow | None] | None:
    task = _IN_FLIGHT.get(key)
    return task if task is not None and task.get_loop() is asyncio.get_running_loop() else None


def _measuring(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    *,
    scope: Scope,
    tenant_id: uuid.UUID,
    record: Agent | None,
    pin: tuple[str, str],
) -> asyncio.Task[SkillSizeRow | None]:
    key = (tenant_id, scope, record.ref if record is not None else None, *pin)
    running = _running(key)
    if running is not None:
        return running
    task = asyncio.create_task(
        _measure_one(
            sessionmaker,
            anthropic,
            scope=scope,
            tenant_id=tenant_id,
            record=record,
            skill_id=pin[0],
            version=pin[1],
        )
    )
    _IN_FLIGHT[key] = task

    def settle(done: asyncio.Task[SkillSizeRow | None]) -> None:
        if _IN_FLIGHT.get(key) is done:
            del _IN_FLIGHT[key]
        if not done.cancelled() and (error := done.exception()) is not None:
            log.warning(
                "skill_size.measure_failed", skill_id=pin[0], causes=backend_refusal_causes(error)
            )

    task.add_done_callback(settle)
    return task


async def _measure_one(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    *,
    scope: Scope,
    tenant_id: uuid.UUID,
    record: Agent | None,
    skill_id: str,
    version: str,
) -> SkillSizeRow | None:
    try:
        data = await source_skill_archive(
            sessionmaker, anthropic, scope=scope, record=record, skill_id=skill_id, version=version
        )
    except (AnthropicError, DaimonError, MuxError) as error:
        if (busy := read_blip(error)) is not None:
            raise busy from error
        log.warning(
            "skill_size.measure_failed", skill_id=skill_id, causes=backend_refusal_causes(error)
        )
        return None
    row = measure_archive(tenant_id, skill_id, version, data)
    async with sessionmaker.begin() as db:
        await put_skill_size(db, row)
    return row


async def copy_skills(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    skills: Skills,
    *,
    scope: Scope,
    tenant_id: uuid.UUID,
    profile: Profile,
    account_scope_id: str,
    pins: tuple[SkillRef, ...],
    record: Agent | None = None,
    sources: dict[tuple[str, str], SkillRef] | None = None,
) -> tuple[tuple[SkillRef, ...], tuple[str, ...]]:
    """The provider's copy of each source skill version, uploading a version only once.

    Also returns a named `skill:<id>` loss for each pin that could not be copied:
    one bad archive or refused upload costs that skill alone, never the reply. A
    retryable provider error propagates so the reply is retried. `sources` gets
    each copy's source pin, by copy id and version.
    """

    async def copy(pin: SkillRef) -> SkillRef:
        if pin.version in (None, "latest"):
            raise ValueError("a carried skill needs a concrete version")
        assert pin.version is not None
        version = "+".join(filter(None, (pin.version, profile.skill_copy_format)))
        async with sessionmaker() as db:
            row = await get_skill_copy(
                db,
                tenant_id=tenant_id,
                provider=profile.provider,
                account_scope_id=account_scope_id,
                skill_id=pin.id,
                version=version,
            )
        if row is None:
            files = retained_archive_files(
                await source_skill_archive(
                    sessionmaker,
                    anthropic,
                    scope=scope,
                    record=record,
                    skill_id=pin.id,
                    version=pin.version,
                )
            )
            upload = SkillUpload(
                files=tuple(
                    SkillUploadFile(path=path, content=body) for path, body in sorted(files.items())
                )
            )
            # One key per source version and project: a retried upload is the same one.
            seed = f"{tenant_id}:{account_scope_id}:{pin.id}:{version}"
            created = await skills.create(
                scope, upload, key="skill-copy-" + hashlib.sha256(seed.encode()).hexdigest()[:32]
            )
            if created.latest_version is None or created.latest_version.version is None:
                raise ValueError("copied skill has no version")
            async with sessionmaker.begin() as db:
                row = await put_skill_copy(
                    db,
                    SkillCopyRow(
                        tenant_id=tenant_id,
                        provider=profile.provider,
                        account_scope_id=account_scope_id,
                        skill_id=pin.id,
                        version=version,
                        copy_id=created.id,
                        copy_version=created.latest_version.version,
                    ),
                )
        return SkillRef(id=row.copy_id, version=row.copy_version)

    # A native upload waits until it reads back (~4s), so up to 4 run at once. An
    # emulated catalogue's records share one host transaction (a single writer).
    gate = asyncio.Semaphore(4 if profile.support_for("skills_bundle") == "native" else 1)

    handled = (AnthropicError, DaimonError, MuxError, ValueError)

    async def attempt(pin: SkillRef) -> SkillRef | Exception:
        async with gate:
            try:
                return await copy(pin)
            except handled as error:
                return error

    # Every copy settles first, so none is left running when one raises.
    outcomes = await asyncio.gather(*(attempt(pin) for pin in pins), return_exceptions=True)
    # A transient failure retries with the reply; only a permanent one is a loss,
    # because the session is created once with whatever copied.
    for outcome in outcomes:
        if isinstance(outcome, BaseException) and not isinstance(outcome, handled):
            raise outcome
        if isinstance(outcome, ProviderError) and outcome.retryable:
            raise outcome
    copies: list[SkillRef] = []
    losses: list[str] = []
    for pin, made in zip(pins, outcomes, strict=True):
        if isinstance(made, BaseException):
            log.warning(
                "session_skills.copy_failed", skill_id=pin.id, causes=backend_refusal_causes(made)
            )
            losses.append(f"skill:{pin.id}")
            continue
        copies.append(made)
        if sources is not None:
            sources[(made.id, str(made.version))] = pin
    return tuple(copies), tuple(losses)


class SessionSkillFiles:
    """The source bytes of the skills a Gemini session uploads at start (mux `SkillFiles`).

    `turn_session_skills` fills it before the session is created; mux reads it
    then. What the session went without is told after (`tell_left_out`).
    """

    def __init__(
        self, sessionmaker: async_sessionmaker[AsyncSession], anthropic: AsyncAnthropic
    ) -> None:
        self._sessionmaker, self._anthropic = sessionmaker, anthropic
        self.sources: dict[tuple[str, str], SkillRef] = {}
        self.record: Agent | None = None
        self.losses: tuple[str, ...] = ()
        self.names: dict[str, str] = {}

    async def __call__(self, scope: Scope, skill: SkillRef) -> SkillUpload:
        pin = self.sources.get((skill.id, str(skill.version)))
        if pin is None or pin.version is None:
            raise ProviderError("not_found", retryable=False)
        try:
            files = retained_archive_files(
                await source_skill_archive(
                    self._sessionmaker,
                    self._anthropic,
                    scope=scope,
                    record=self.record,
                    skill_id=pin.id,
                    version=pin.version,
                )
            )
        except ProviderError:
            raise
        except (AnthropicError, DaimonError, MuxError) as error:
            busy = read_blip(error) is not None
            raise ProviderError(
                "upstream" if busy else "invalid_request", retryable=busy
            ) from error
        return SkillUpload(
            files=tuple(
                SkillUploadFile(path=path, content=body) for path, body in sorted(files.items())
            )
        )


async def latest_version(anthropic: AsyncAnthropic, scope: Scope, attached: SkillRef) -> str:
    """The concrete current version of a skill attached at `latest`.

    Remembered for `LATEST_VERSION_TTL_S`: an agent with many skills at `latest`
    otherwise spends one paced Skills API request per skill on every read.
    """
    from daimon.core.mux_backend import managed_agents
    from daimon.core.mux_compat import legacy_call

    # Keyed by source: a hit is only for a ref whose source a lookup already matched.
    cached = LATEST_VERSIONS.get(scope.tenant_id, attached.id, attached.source)
    if cached is not None:
        return cached
    generation = LATEST_VERSIONS.generation()
    # Grant reads only for this id: a scoped catalogue walk hides custom skills.
    backend = managed_agents(anthropic, scope=scope, resources=frozenset({("skill", attached.id)}))
    record = await legacy_call(backend.skills.retrieve(scope, attached.id))
    pin = record.latest_version
    if (
        record.id != attached.id
        or record.source != attached.source
        or pin is None
        or pin.id != attached.id
        or pin.version in (None, "latest")
    ):
        raise ValueError("source skill has no concrete current version")
    assert pin.version is not None
    LATEST_VERSIONS.put(
        scope.tenant_id, attached.id, pin.version, generation=generation, source=attached.source
    )
    return pin.version


async def pinned_skills(
    anthropic: AsyncAnthropic, scope: Scope, carried: Iterable[SkillRef]
) -> tuple[SkillRef, ...]:
    """Each skill at a concrete version; one whose latest can't be read keeps `latest`, which
    the caller takes for a loss of that skill alone. A blip propagates (`read_blip`)."""

    async def pinned(attached: SkillRef) -> SkillRef:
        if attached.version not in (None, "latest"):
            return SkillRef(id=attached.id, version=attached.version)
        try:
            version = await latest_version(anthropic, scope, attached)
        except (AnthropicError, DaimonError, MuxError, ValueError) as error:
            if (busy := read_blip(error)) is not None:
                raise busy from error
            log.warning(
                "source_capture.skill_unresolved",
                skill_id=attached.id,
                causes=backend_refusal_causes(error),
            )
            return SkillRef(id=attached.id, version=attached.version)
        return SkillRef(id=attached.id, version=version)

    return tuple(await asyncio.gather(*(pinned(s) for s in carried)))


async def measure_carried_skills(
    sessionmaker: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    *,
    scope: Scope,
    tenant_id: uuid.UUID,
    carried: Sequence[SkillRef],
    record: Agent | None,
    manifests: bool = True,
) -> tuple[tuple[SkillRef, ...], dict[tuple[str, str], SkillSizeRow]]:
    """A capture's carried skills pinned to concrete versions, and each one's size.

    A skill whose latest version can't be read keeps `latest` and goes unmeasured:
    a named loss of that skill alone. A blip propagates instead (`read_blip`).
    """

    pins = await pinned_skills(anthropic, scope, carried)
    sizes = await measure_skills(
        sessionmaker,
        anthropic,
        scope=scope,
        tenant_id=tenant_id,
        pins=((p.id, str(p.version)) for p in pins if p.version not in (None, "latest")),
        record=record,
        manifests=manifests,
    )
    return pins, sizes


@dataclass(frozen=True)
class ChannelSkills:
    """How a template's conversation takes the turn's channel skills: by the same rule as a
    Claude session (`SessionIdentity`), attached, left to the loader, or Off."""

    identity: SessionIdentity
    attached: tuple[MaSkill, ...]
    loadable: tuple[MaSkill, ...]
    left_out: tuple[MaSkill, ...] = ()
    """Past the attached limit (`fit_attached`), named to a new conversation's agent."""
    unread: tuple[str, ...] = ()
    """What a contained run goes without for another reason (`contained_skills`), by id."""


def session_channel_skills(request: ProviderPreparationRequest) -> ChannelSkills:
    """The split for `request`'s conversation. A live one keeps what it recorded
    (`Admission.recorded_identity`); a new one (a fresh start, a hand-over) takes the place's.
    Only an agent's own template copy reaches the loader (`template_reaches_loader`) and
    carries the agent's and the platform's skills per conversation; elsewhere the agent's
    are the provider agent's, On, and the platform's and capabilities' stay off."""
    from daimon.core.channel_skills import new_session_skills
    from daimon.core.skill_loading import session_identity
    from daimon.core.turn.runtime_manifest import RuntimePlace, template_reaches_loader

    admission = request.admission
    keeps = request.reuse_existing and request.transfer is None
    identity = session_identity(
        admission, request.deps.mcp, admission.recorded_identity if keeps else None
    )
    revision = admission.backend_revision
    template = revision is not None and template_reaches_loader(
        revision, RuntimePlace.of(request), request.deps.openai_project
    )
    identity = replace(
        identity,
        loads_skills=identity.loads_skills and template,
        carries_platform=identity.carries_platform and template,
    )
    if not template:
        identity = replace(identity, values={**identity.values, "agent_skills": "on"})
    split = new_session_skills(identity, admission)
    return ChannelSkills(identity, split.extra, split.loadable, split.left_out)


def contained_skills(
    split: ChannelSkills, run: ContainedRun, grant: ContainedGrant
) -> ChannelSkills:
    """`split` for a contained run: nothing attached, and the loader serves what it was granted.
    What it is told it goes without is, once, all that was selected and is not served: past the
    attached limit as its session would be, or not readable (`ContainedRun.skills_left_out`)."""
    held = tuple(
        BetaManagedAgentsCustomSkill(type="custom", skill_id=skill_id, version=version)
        for skill_id, version in grant.skills
    )
    served = {skill.skill_id for skill in held}
    over = tuple(skill for skill in split.left_out if skill.skill_id not in served)
    told = served | {skill.skill_id for skill in over}
    missing = dict.fromkeys((*run.skills_left_out, *(skill_id for skill_id, _ in run.skills)))
    unread = tuple(skill_id for skill_id in missing if skill_id not in told)
    return replace(split, attached=(), loadable=held, left_out=over, unread=unread)


async def channel_session_skills(
    request: ProviderPreparationRequest, profile: Profile, scope: Scope
) -> tuple[tuple[SkillRef, ...], tuple[str, ...], dict[str, str]]:
    """The channel's custom skills a channel-origin template installs, those left out, names.

    It has no capture, so they are measured here; one over the profile's limits,
    or unreadable, is a named `skill:` loss.
    """
    deps, skills = request.deps, session_channel_skills(request).attached
    if not attaches_session_skills(profile):
        return (), (), {}
    # The built-ins (a Teams turn's docx, pptx, xlsx) go as their open copies.
    copies, missing = await open_skills(
        deps.sessionmaker, request.tenant_id, (s.skill_id for s in skills if s.type != "custom")
    )
    custom = (
        *((s.skill_id, s.version) for s in skills if s.type == "custom"),
        *((c.id, c.version) for c in copies),
    )
    if not custom:
        return (), missing, {}

    async def pin(skill: tuple[str, str | None]) -> SkillRef | None:
        skill_id, current = skill
        attached = SkillRef(id=skill_id, version=current, source="custom")
        try:
            version = (
                await latest_version(deps.anthropic, scope, attached)
                if current in (None, "latest")
                else current
            )
        except (AnthropicError, DaimonError, MuxError, ValueError) as error:
            if (busy := read_blip(error)) is not None:
                raise busy from error
            log.warning(
                "session_skills.unresolved",
                skill_id=skill_id,
                causes=backend_refusal_causes(error),
            )
            return None
        return SkillRef(id=skill_id, version=version)

    resolved = await asyncio.gather(*(pin(s) for s in custom))
    pins = tuple(p for p in resolved if p is not None)
    unresolved = tuple(f"skill:{s[0]}" for s, p in zip(custom, resolved, strict=True) if p is None)
    sizes = await measure_skills(
        deps.sessionmaker,
        deps.anthropic,
        scope=scope,
        tenant_id=request.tenant_id,
        pins=((p.id, str(p.version)) for p in pins),
        manifests=profile.skill_upload_limits is not None,
    )
    kept = fitting_skills(profile, pins, sizes)
    return kept, (*unresolved, *missing, *skill_losses(pins, kept)), skill_names(sizes)


async def turn_session_skills(
    request: ProviderPreparationRequest,
    skills: Callable[[], Skills],
    *,
    profile: Profile,
    scope: Scope,
    account_scope_id: str,
    files: SessionSkillFiles | None = None,
) -> tuple[SkillRef, ...]:
    """The provider's copies of the custom and channel skills a template's session carries.

    An agent-origin template carries what its confirmed capture measured; a
    channel-origin one, the channel's own skills measured now. `skills` is
    called only when there is something to copy: no credential is read before.
    With `files`, it is filled for the session's uploads, and the skills left out
    are told once the session exists (`tell_left_out`).
    """
    from daimon.core.turn.runtime_manifest import represented_source

    if request.admission.backend_revision_origin == "agent":
        source = request.source
        represented = (
            represented_source(source, request.target_spec) if source is not None else None
        )
        pins = represented.session_skills if represented is not None else ()
        record = source.source if source is not None else None
        left: tuple[str, ...] = ()
        names = dict(represented.skill_names) if represented is not None else {}
    else:
        pins, left, names = await channel_session_skills(request, profile, scope)
        record = None
    copies: tuple[SkillRef, ...] = ()
    if files is not None:
        files.record, files.names = record, names
    if pins:
        copies, failed = await copy_skills(
            request.deps.sessionmaker,
            request.deps.anthropic,
            skills(),
            scope=scope,
            tenant_id=request.tenant_id,
            profile=profile,
            account_scope_id=account_scope_id,
            pins=pins,
            record=record,
            sources=files.sources if files is not None else None,
        )
        left = (*left, *failed)
    if files is not None:
        files.losses = left
    elif left:
        await _tell_missing_skills(request, left, names)
    return copies


async def tell_left_out(
    request: ProviderPreparationRequest, files: SessionSkillFiles, native: JsonValue
) -> None:
    """Tell the agent the skills its new session goes without: copy losses, failed uploads.

    mux names a failed upload by its copy id (`Session.native["skills_left_out"]`).
    A replayed create returns the session without mux's created mark: the agent was
    told when it was made, so it is not told again.
    """
    if not (isinstance(native, dict) and native.get(SESSION_CREATED)):
        return
    left = native.get("skills_left_out")
    by_copy = {copy_id: pin.id for (copy_id, _), pin in files.sources.items()}
    failed = (
        [f"skill:{by_copy.get(i, i)}" for i in left if isinstance(i, str)]
        if isinstance(left, list)
        else []
    )
    if losses := (*files.losses, *failed):
        await _tell_missing_skills(request, losses, files.names)


async def tell_skill_notices(
    request: ProviderPreparationRequest, split: ChannelSkills, native: JsonValue
) -> None:
    """Tell a new conversation, once, the skills it loads (`loadable_notice`) and those it
    goes without: past the attached limit (`left_out_notice`), and those a contained run
    cannot read. Only on mux's created mark, as `tell_left_out`."""
    from daimon.core.turn.prepare import left_out_notice, loadable_notice

    if not (split.loadable or split.left_out or split.unread) or not _created(native):
        return
    deps, admission, tenant_id = request.deps, request.admission, request.tenant_id
    texts = [
        text
        for text in (
            await loadable_notice(deps, admission, tenant_id, split.loadable),
            await left_out_notice(deps, admission, tenant_id, split.left_out),
            missing_skills_notice(split.unread) if split.unread else None,
        )
        if text is not None
    ]
    await _record_notices(request, texts)


async def tell_connections_over_limit(
    request: ProviderPreparationRequest, native: JsonValue
) -> None:
    """Tell a new conversation, once, which connections the provider had no room for."""
    from daimon.core.turn.runtime_manifest import represented_source

    represented = (
        represented_source(request.source, request.target_spec) if request.source else None
    )
    if represented is None or not represented.over_limit_connectors or not _created(native):
        return
    await _record_notices(
        request, [connections_over_limit_notice(represented.over_limit_connectors)]
    )


def _created(native: JsonValue) -> bool:
    return isinstance(native, dict) and bool(native.get(SESSION_CREATED))


async def _record_notices(request: ProviderPreparationRequest, texts: Sequence[str]) -> None:
    try:
        async with request.deps.sessionmaker.begin() as db:
            await record_agent_notices(
                db,
                tenant_id=request.tenant_id,
                platform=request.platform,
                thread_id=request.thread_id,
                agent_id=request.admission.agent.id,
                texts=texts,
            )
    except SQLAlchemyError as error:  # the notice is advisory; never block the reply
        log.warning("session_skills.notice_failed", causes=backend_refusal_causes(error))


def fetches_skill_files(request: ProviderPreparationRequest, profile: Profile) -> bool:
    """Whether the conversation can run the loader's download command (`files_download`):
    a profile whose sandbox runs a shell (OpenAI's persistent workspace, Gemini's code
    execution), set up as the source's environment with egress that reaches Daimon's app
    host. A sandbox set up otherwise, as an operator's own OpenAI environment, is not
    Daimon's to know, so it gets no command."""
    from daimon.core.turn.runtime_manifest import represented_source

    root, source = request.deps.mcp.app_root_url, request.source
    shells = (PERSISTENT_WORKSPACE.profile_id, INLINE_REUSE.profile_id)
    if profile.profile_id not in shells or root is None or source is None:
        return False
    if profile.profile_id == PERSISTENT_WORKSPACE.profile_id and not request.openai_environment_id:
        # Only the tenant's environment Daimon sets up (`prepare_tenant_environment`).
        return False
    represented = represented_source(source, request.target_spec)
    kept = None if represented is None else represented.environment
    if represented is None or not represented.provider_execution or kept is None:
        return False
    network = network_effect(kept.network)
    host = urlsplit(root).hostname
    return network.mode == "unrestricted" or (
        network.mode == "limited" and host in network.allowed_hosts
    )


async def _tell_missing_skills(
    request: ProviderPreparationRequest, losses: Sequence[str], names: Mapping[str, str]
) -> None:
    """Queue the agent a notice naming the skills its session goes without."""
    ids = sorted({loss.removeprefix("skill:") for loss in losses})
    log.warning("session_skills.left_out", tenant_id=str(request.tenant_id), skills=ids)
    try:
        async with request.deps.sessionmaker.begin() as db:
            await record_agent_notices(
                db,
                tenant_id=request.tenant_id,
                platform=request.platform,
                thread_id=request.thread_id,
                agent_id=request.admission.agent.id,
                texts=[missing_skills_notice(sorted({names.get(i, i) for i in ids}))],
            )
    except SQLAlchemyError as error:  # the notice is advisory; never block the reply
        log.warning("session_skills.notice_failed", causes=backend_refusal_causes(error))
