"""Read and write the files of an agent's own skills, for the web editor.

A skill is attached by a pinned version, and a version never changes. Editing a file
therefore publishes a new version of the skill (through the same checks and ledger as
adding one) and returns it for the caller's draft to pin; the agent itself is written only
when the draft is applied.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Final

import anthropic
import structlog
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core import agent_editing
from daimon.core.agent_editing import AgentActor, AgentEditDeps, AgentEditError
from daimon.core.agent_view import AgentConfigDoc, SkillDoc
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.mux_compat import download_skill_version, list_skill_versions
from daimon.core.skill_listing import reads_catalog
from daimon.core.skills.add import SkillAddResult, add_agent_skill
from daimon.core.skills.ingest import (
    SkillBundle,
    SkillIngestError,
    bundle_from_files,
    retained_archive_files,
)
from daimon.core.skills.selfhosted import (
    SelfHostedSkillHost,
    stored_version,
)
from daimon.core.stores import agent_drafts as drafts_store
from daimon.core.stores.neutral_catalog import CatalogConflict
from mux.contracts.errors import ScopeViolation
from mux.errors import ProviderError
from pydantic import BaseModel, ConfigDict

__all__ = [
    "with_skill",
    "MAX_EDIT_BYTES",
    "SkillFileDoc",
    "SaveTarget",
    "SkillFilesDoc",
    "concrete_version",
    "download_files",
    "files_doc",
    "read_skill_files",
    "save_skill_files",
    "save_target",
]

log = structlog.get_logger()

#: Over this a file is listed but not opened for editing.
MAX_EDIT_BYTES: Final = 200_000


class SkillFileDoc(BaseModel):
    model_config = ConfigDict(frozen=True)

    path: str
    size: int
    """None content means a binary or oversized file: listed, kept as is, not editable."""
    content: str | None


class SkillFilesDoc(BaseModel):
    model_config = ConfigDict(frozen=True)

    skill_id: str
    version: str
    files: list[SkillFileDoc]


def _refused(exc: Exception) -> AgentEditError:
    return AgentEditError(str(exc), kind="invalid")


def _unreadable(exc: Exception, *, skill_id: str, step: str) -> AgentEditError:
    """Log why a skill's files can't be read, then the refusal people see."""
    log.warning(
        "agent_skill_files.read_failed",
        skill_id=skill_id,
        step=step,
        error=type(exc).__name__,
        status=exc.status_code if isinstance(exc, anthropic.APIStatusError) else None,
    )
    return AgentEditError("This skill's files can't be read.", kind="not_found")


async def _attached_skill(
    deps: AgentEditDeps, *, actor: AgentActor, agent: BetaManagedAgentsAgent, skill_id: str
) -> str:
    """The version of ``skill_id`` the actor's draft pins, else the one the agent pins.

    The draft wins because the editor works on it: a save pins its new version there, and the
    live agent keeps the older pin until the draft is applied.
    """
    async with deps.session_factory() as session:
        row = await drafts_store.get_draft(
            session, tenant_id=actor.tenant_id, agent_id=agent.id, account_id=actor.account_id
        )
    if row is not None:
        for drafted in AgentConfigDoc.model_validate(row.config).skills:
            if drafted.skill_id == skill_id:
                return drafted.version
    for skill in agent.skills:
        if skill.skill_id == skill_id:
            return skill.version or ""
    raise AgentEditError("This skill is not on the agent.", kind="not_found")


async def _base_files(
    deps: AgentEditDeps,
    *,
    actor: AgentActor,
    agent: BetaManagedAgentsAgent,
    skill_id: str,
    version: str | None,
) -> dict[str, bytes]:
    """The files of the version an edit starts from: the one named, else the one pinned."""
    pinned = await _attached_skill(deps, actor=actor, agent=agent, skill_id=skill_id)
    base = await concrete_version(deps, actor=actor, skill_id=skill_id, version=version or pinned)
    return await download_files(deps, actor=actor, skill_id=skill_id, version=base)


def version_order(version: str) -> tuple[int, str]:
    """Versions are increasing numbers in a string; anything else sorts before them."""
    return (int(version), version) if version.isdigit() else (-1, version)


async def concrete_version(
    deps: AgentEditDeps, *, actor: AgentActor, skill_id: str, version: str
) -> str:
    """``version`` itself, or the newest published one when an agent pins ``latest``.

    The editor's base version has to be a real one: it is what a save keeps files from and
    what the next save is compared against, and ``latest`` moves under it.
    """
    if version != "latest":
        return version
    if reads_catalog(deps.client, skill_id):
        host = SelfHostedSkillHost(deps.session_factory, scope=actor.scope(), operation_key="read")
        try:
            return await host.latest_version(skill_id)
        except CatalogConflict as exc:
            raise AgentEditError("This skill has no version to read.", kind="invalid") from exc
    try:
        listed = [
            row.version
            async for row in list_skill_versions(
                deps.client, skill_id, limit=100, scope=actor.scope()
            )
        ]
    except (anthropic.APIStatusError, ProviderError, ScopeViolation) as exc:
        raise _unreadable(exc, skill_id=skill_id, step="versions") from exc
    if not listed:
        raise AgentEditError("This skill has no version to read.", kind="invalid")
    return max(listed, key=version_order)


async def download_files(
    deps: AgentEditDeps, *, actor: AgentActor, skill_id: str, version: str
) -> dict[str, bytes]:
    """The files of one version of ``skill_id``; a version of another skill is not found."""
    if not version or version == "latest":
        raise AgentEditError("This skill has no version to read.", kind="invalid")
    if reads_catalog(deps.client, skill_id):
        host = SelfHostedSkillHost(deps.session_factory, scope=actor.scope(), operation_key="read")
        stored = await stored_version(host.catalog, host.scope, skill_id, version)
        if stored is None:
            raise AgentEditError("This skill's files can't be read.", kind="not_found")
        return retained_archive_files(stored.bundle.zip_bytes)
    try:
        data = await download_skill_version(deps.client, skill_id, version, scope=actor.scope())
        return retained_archive_files(data)
    except (anthropic.APIStatusError, ProviderError, ScopeViolation, SkillIngestError) as exc:
        raise _unreadable(exc, skill_id=skill_id, step="download") from exc


def files_doc(skill_id: str, version: str, files: dict[str, bytes]) -> SkillFilesDoc:
    """The editor's view of a version's files: SKILL.md first, text opened, the rest listed."""
    out: list[SkillFileDoc] = []
    for path in sorted(files, key=lambda p: (p != "SKILL.md", p)):
        body = files[path]
        text: str | None = None
        if len(body) <= MAX_EDIT_BYTES:
            try:
                text = body.decode("utf-8")
            except UnicodeDecodeError:
                text = None
        out.append(SkillFileDoc(path=path, size=len(body), content=text))
    return SkillFilesDoc(skill_id=skill_id, version=version, files=out)


async def read_skill_files(
    deps: AgentEditDeps,
    *,
    actor: AgentActor,
    ma_agent_id: str,
    skill_id: str,
    version: str | None = None,
) -> SkillFilesDoc:
    """The files of a custom skill the agent (or the actor's draft of it) holds."""
    agent = await agent_editing.load_editable_agent(deps, actor=actor, ma_agent_id=ma_agent_id)
    pinned = await _attached_skill(deps, actor=actor, agent=agent, skill_id=skill_id)
    held = await concrete_version(deps, actor=actor, skill_id=skill_id, version=version or pinned)
    files = await download_files(deps, actor=actor, skill_id=skill_id, version=held)
    return files_doc(skill_id, held, files)


class SaveTarget(BaseModel):
    """What a save of skill files would change, by name, as the person approves it."""

    model_config = ConfigDict(frozen=True)

    agent_name: str
    skill_name: str
    """The skill the files write: the name SKILL.md gives it, under the agent's name."""
    replaces: bool
    """True when the agent already has that skill; False when the save adds it."""
    base_version: str | None
    """The concrete version kept files come from; None when no file is kept."""
    kept_from: str | None = None
    """The name of the skill kept files come from; None when no file is kept."""
    head_version: str | None = None
    """The newest published version when the plan was read; None for a new skill."""


async def save_target(
    deps: AgentEditDeps,
    *,
    actor: AgentActor,
    ma_agent_id: str,
    skill_id: str | None,
    version: str | None,
    files: dict[str, str | None],
) -> SaveTarget:
    """Who may save, which skill the files really write, and the version kept files come from.

    Refused unless the actor may edit the agent, as `save_skill_files` refuses. The skill is
    the one SKILL.md names; a `skill_id` that is another skill only gives the kept files.
    """
    from daimon.core.skill_library import library_skill  # it imports this module

    agent = await agent_editing.load_editable_agent(deps, actor=actor, ma_agent_id=ma_agent_id)
    keeps_files = any(body is None for body in files.values())
    bundle = await _edited_bundle(
        deps, actor=actor, agent=agent, skill_id=skill_id, version=version, files=files
    )
    name = agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name
    # The write's own rules, run without writing: they pick the skill and refuse what it refuses.
    planned = await _add(deps, actor, agent, name, bundle, dry=True)
    base: str | None = None
    kept_from: str | None = None
    if skill_id is not None:
        _row, kept_from = await library_skill(deps, actor, skill_id)  # no such skill: refused
        if keeps_files:
            pinned = await _attached_skill(deps, actor=actor, agent=agent, skill_id=skill_id)
            base = await concrete_version(
                deps, actor=actor, skill_id=skill_id, version=version or pinned
            )
    head = (
        await concrete_version(deps, actor=actor, skill_id=planned.skill_id, version="latest")
        if planned.action != "created"
        else None
    )
    return SaveTarget(
        agent_name=name,
        skill_name=f"{name}/{bundle.preview.name}",
        replaces=planned.action != "created",
        base_version=base,
        kept_from=kept_from if keeps_files else None,
        head_version=head,
    )


async def _add(
    deps: AgentEditDeps,
    actor: AgentActor,
    agent: BetaManagedAgentsAgent,
    name: str,
    bundle: SkillBundle,
    *,
    dry: bool,
    prewrite: Callable[[], Awaitable[None]] | None = None,
) -> SkillAddResult:
    """Add the bundle as the agent's own skill, not pinned, or with `dry` only check it."""

    async def recheck(fresh: BetaManagedAgentsAgent) -> None:
        await agent_editing.check_may_edit(deps, actor=actor, agent=fresh)

    try:
        return await add_agent_skill(
            deps.client,
            deps.session_factory,
            tenant_id=actor.tenant_id,
            agent=agent,
            agent_name=name,
            bundle=bundle,
            origin="web",
            added_by_account_id=actor.account_id,
            recheck=recheck,
            attach=False,
            dry=dry,
            prewrite=prewrite,
        )
    except SkillIngestError as exc:
        raise _refused(exc) from exc


async def _edited_bundle(
    deps: AgentEditDeps,
    *,
    actor: AgentActor,
    agent: BetaManagedAgentsAgent,
    skill_id: str | None,
    version: str | None,
    files: dict[str, str | None],
) -> SkillBundle:
    """The skill an edit would upload: kept files filled in from their version, then checked."""
    kept = {path for path, body in files.items() if body is None}
    bodies: dict[str, bytes] = {
        path: body.encode("utf-8") for path, body in files.items() if body is not None
    }
    too_big = sorted(path for path, body in bodies.items() if len(body) > MAX_EDIT_BYTES)
    if too_big:
        raise AgentEditError(
            f"{too_big[0]} is over {MAX_EDIT_BYTES} bytes, the most the editor saves.",
            kind="invalid",
        )
    original: dict[str, bytes] | None = None
    if kept:
        if skill_id is None:
            raise AgentEditError("A new skill has no files to keep.", kind="invalid")
        original = await _base_files(
            deps, actor=actor, agent=agent, skill_id=skill_id, version=version
        )
        if not kept <= original.keys():
            raise AgentEditError("A kept file is not in the skill.", kind="invalid")
        bodies |= {path: original[path] for path in kept}
    try:
        bundle = bundle_from_files(bodies)
    except SkillIngestError as exc:
        # A skill already named so keeps its name; only a new name follows the rule.
        if skill_id is None:
            raise _refused(exc) from exc
        try:
            edited = bundle_from_files(bodies, stored=True)
            old = bundle_from_files(
                original
                or await _base_files(
                    deps, actor=actor, agent=agent, skill_id=skill_id, version=version
                ),
                stored=True,
            )
        except SkillIngestError:
            raise _refused(exc) from exc
        if edited.preview.name != old.preview.name:
            raise _refused(exc) from exc
        bundle = edited
    return bundle


async def save_skill_files(
    deps: AgentEditDeps,
    *,
    actor: AgentActor,
    ma_agent_id: str,
    skill_id: str | None,
    files: dict[str, str | None],
    version: str | None = None,
    expected_head_version: str | None = None,
    check_head: bool = False,
) -> SkillDoc:
    """Publish ``files`` as a new version of the agent's skill, or as a new skill.

    A file with None content keeps its bytes from ``version``, the one the editor loaded
    (else the version the actor's draft pins), so a second save never rebuilds a file from an
    older version than the first save wrote. The agent is not written; the caller pins the
    returned version in its draft. A SKILL.md that names another skill creates that one instead.
    """
    agent = await agent_editing.load_editable_agent(deps, actor=actor, ma_agent_id=ma_agent_id)
    bundle = await _edited_bundle(
        deps, actor=actor, agent=agent, skill_id=skill_id, version=version, files=files
    )
    name = agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name

    async def prewrite() -> None:
        # This runs under add_agent_skill's per-skill write lock, before any upload.
        fresh = await save_target(
            deps,
            actor=actor,
            ma_agent_id=ma_agent_id,
            skill_id=skill_id,
            version=version,
            files=files,
        )
        if fresh.head_version != expected_head_version:
            raise AgentEditError(
                "This changed since it was shown, so nothing was changed. Call "
                "save_agent_skill_files without content_hash to see it again.",
                kind="stale",
            )

    added = await _add(
        deps,
        actor,
        agent,
        name,
        bundle,
        dry=False,
        prewrite=prewrite if check_head else None,
    )
    return SkillDoc(
        type="custom",
        skill_id=added.skill_id,
        title=added.name,
        description=bundle.preview.description,
        version=added.version or "",
    )


def with_skill(config: AgentConfigDoc, skill: SkillDoc) -> AgentConfigDoc:
    """`config` with `skill` pinned: it replaces the entry of the same skill, else is added."""
    held = [s.skill_id for s in config.skills]
    skills = (
        [skill if s.skill_id == skill.skill_id else s for s in config.skills]
        if skill.skill_id in held
        else [*config.skills, skill]
    )
    return config.model_copy(update={"skills": skills})
