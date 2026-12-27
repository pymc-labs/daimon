"""Add one checked skill to one agent: fetch it, upload it agent-scoped, attach it.

The shell half of `daimon.core.skills.ingest`. An added skill is always titled
`{t8}-{agent}/{name}`, so it can never push a version onto a seeded or shared
library skill (`{t8}-{name}`); a name that would mount beside one of those is
refused. Its `user_skills` row is `source="upload"` under the agent's derived
identity, so a later skill-repo sync never replaces or re-attaches it.

A fork uploads the source's own skills again under its own name
(`copy_agent`), but one attached by id, or kept by an older fork, may still be
held by another agent, so a skill id another agent also holds is never given a
new version: that would change the other agent too. The exception is the
agent's own reader variant (`refuse_shared_skill`), which is made to carry its skills.

Who may add a skill is the caller's decision (`operation_policy`'s
`skill_add` and the pin rule); the caller passes it as `recheck`, which runs
again on the freshly read agent right before the upload and the attach. This
module only refuses what no caller may do. Its refusals never name another
agent, which the caller's isolation may hide.
"""

from __future__ import annotations

import asyncio
import email.message
import io
import re
import shutil
import tarfile
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import nullcontext
from pathlib import Path, PurePosixPath
from typing import Literal

import httpx
import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsSkillParams
from daimon.core.agent_record_facts import agent_facts
from daimon.core.constants import AGENT_SKILL_CAP
from daimon.core.defaults.builtin_agent import builtin_lookup_names
from daimon.core.defaults.ma_index import (
    find_attach_mount_collision,
    find_conflicting_skill_mount,
    find_skill_by_display_title,
    list_agents_by_tenant,
    list_skills_strict,
)
from daimon.core.defaults.metadata import strip_tenant_prefix, tenant_scoped_display_title
from daimon.core.defaults.spec_merge import merge_skills_with_ma
from daimon.core.ma import update_agent_with_version_retry
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import create_skill, publish_skill_version, retrieve_agent, update_agent
from daimon.core.neutral_resources import AgentGate, NeutralResourceHost
from daimon.core.reader_agent import daimon_made_readers
from daimon.core.skill_zip import MAX_FILES, MAX_UNCOMPRESSED_BYTES
from daimon.core.skills.fetch import fetch_repo
from daimon.core.skills.ingest import (
    SkillBundle,
    SkillIngestError,
    bundle_from_files,
    bundle_from_upload,
    require_upload_suffix,
)
from daimon.core.skills.selfhosted import add_selfhosted_skill, is_selfhosted_agent
from daimon.core.skills.service import (
    AddedSkill,
    SkillHolder,
    StoredSkillUpload,
    UploadedSkill,
    add_skill,
    refuse_shared_skill,
)
from daimon.core.skills.write_lock import skill_write_lock
from daimon.core.specs import merge_default_agent_toolset
from daimon.core.stores.connection_consents import end_for_change
from daimon.core.stores.user_skills import load_user_skill, upsert_user_skill
from daimon.core.teams_graph import is_graph_url, is_sharepoint_host
from mux.contracts.resources import Agent
from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = [
    "AgentRecheck",
    "SkillAddResult",
    "add_agent_skill",
    "add_host_agent_skill",
    "fetch_attachment",
    "fetch_repo_skill",
    "fetch_teams_attachment",
    "is_teams_download_url",
    "read_local_skill",
    "repo_origin",
]

_log = structlog.get_logger(__name__)

AgentRecheck = Callable[[BetaManagedAgentsAgent], Awaitable[None]]
"""The caller's own gate, run on a freshly read agent; it raises to refuse."""


class SkillAddResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    skill_id: str
    version: str | None
    action: Literal["created", "updated", "unchanged"]
    newly_attached: bool


async def fetch_attachment(http_client: httpx.AsyncClient, url: str) -> bytes:
    """Download a chat attachment the caller already allowlisted, capped, no redirects."""
    async with http_client.stream("GET", url, follow_redirects=False) as response:
        response.raise_for_status()
        return await _read_capped(response)


async def _read_capped(response: httpx.Response) -> bytes:
    body = io.BytesIO()
    async for chunk in response.aiter_bytes():
        if body.tell() + len(chunk) > MAX_UNCOMPRESSED_BYTES:
            raise SkillIngestError(f"A skill may hold at most {MAX_UNCOMPRESSED_BYTES} bytes.")
        body.write(chunk)
    return body.getvalue()


_MAX_TEAMS_REDIRECTS = 3


def is_teams_download_url(url: httpx.URL) -> bool:
    """https on Graph or a SharePoint/OneDrive host: where a Teams file downloads from."""
    return is_graph_url(url) or is_sharepoint_host(url)


def _download_name(url: httpx.URL, disposition: str | None) -> str:
    """The response's Content-Disposition filename, else the URL path's last segment."""
    if disposition:
        header = email.message.Message()
        header["content-disposition"] = disposition
        if name := header.get_filename():
            return PurePosixPath(name.replace("\\", "/")).name
    return PurePosixPath(url.path).name


async def fetch_teams_attachment(http_client: httpx.AsyncClient, url: str) -> tuple[bytes, str]:
    """Bytes and filename of a file shared in Teams, from its pre-authorised download URL.

    No credential is sent: the link authorises itself. Every hop, redirects
    included, must pass `is_teams_download_url`; the filename's kind is
    checked from the response headers before the capped body is read.
    """
    try:
        target = httpx.URL(url)
    except httpx.InvalidURL as exc:
        raise SkillIngestError("That is not a valid download link.") from exc
    for _ in range(_MAX_TEAMS_REDIRECTS + 1):
        if not is_teams_download_url(target):
            raise SkillIngestError(
                f"{target.host or 'That host'} is not a Teams file host (SharePoint or Graph)."
            )
        async with http_client.stream("GET", target, follow_redirects=False) as response:
            if response.next_request is not None:
                target = response.next_request.url
                continue
            response.raise_for_status()
            filename = _download_name(target, response.headers.get("content-disposition"))
            require_upload_suffix(filename)
            return await _read_capped(response), filename
    raise SkillIngestError("The download link redirected too many times.")


async def fetch_repo_skill(
    http_client: httpx.AsyncClient,
    *,
    url: str,
    branch: str,
    path: str,
    token: str | None,
    max_tarball_bytes: int,
    max_tarball_decompressed_bytes: int,
) -> SkillBundle:
    """One skill from a GitHub repo: the folder at `path`, or the repo's only skill."""
    if "\x00" in path:
        raise SkillIngestError("The path may not contain a NUL character.")
    try:
        fetched = await fetch_repo(
            http_client,
            url,
            branch=branch,
            token=token,
            max_tarball_bytes=max_tarball_bytes,
            max_tarball_decompressed_bytes=max_tarball_decompressed_bytes,
        )
    except tarfile.TarError as exc:
        raise SkillIngestError("GitHub sent an archive that can't be read.") from exc
    except httpx.HTTPError as exc:
        raise SkillIngestError(f"Could not reach GitHub: {type(exc).__name__}.") from exc
    try:
        files = await asyncio.to_thread(_read_repo_skill, fetched.path, path)
    finally:
        shutil.rmtree(fetched.cleanup_dir, ignore_errors=True)
    return await asyncio.to_thread(bundle_from_files, files)


async def read_local_skill(path: Path) -> SkillBundle:
    """One skill from disk: a folder (or the only skill under it), a SKILL.md or a .zip."""
    if path.is_dir():
        files = await asyncio.to_thread(_read_repo_skill, path, "")
        return await asyncio.to_thread(bundle_from_files, files)
    if not path.is_file():
        raise SkillIngestError(f"{path} is not a file or folder.")
    data = await asyncio.to_thread(path.read_bytes)
    return await asyncio.to_thread(bundle_from_upload, data, filename=path.name)


def repo_origin(url: str, *, path: str, branch: str) -> str:
    """`owner/repo/path@branch` for the ledger: no scheme, credentials, query or fragment."""
    tail = url.split("github.com/", 1)[-1]
    owner_repo = "/".join(re.split(r"[/?#]", tail)[:2]).removesuffix(".git")
    return f"{'/'.join(part for part in (owner_repo, path.strip('/')) if part)}@{branch}"


def _read_repo_skill(repo_root: Path, path: str) -> dict[str, bytes]:
    root = (repo_root / path).resolve() if path else repo_root.resolve()
    if not root.is_relative_to(repo_root.resolve()) or not root.is_dir():
        raise SkillIngestError(f"{path!r} is not a folder in that repository.")
    if not (root / "SKILL.md").is_file():
        found = sorted(p.parent for p in root.rglob("SKILL.md") if not p.is_symlink())
        if len(found) != 1:
            listed = ", ".join(p.relative_to(root).as_posix() for p in found[:5])
            raise SkillIngestError(
                f"No SKILL.md under {path or 'the repository root'}."
                if not found
                else f"That holds {len(found)} skills ({listed}); pass the path of one."
            )
        root = found[0]
    files: dict[str, bytes] = {}
    total = 0
    for file in sorted(root.rglob("*")):
        rel = file.relative_to(root).as_posix()
        if file.is_symlink():
            raise SkillIngestError(f"{rel} is a symlink; skills may not hold links.")
        if not file.is_file():
            continue
        total += file.stat().st_size
        if len(files) >= MAX_FILES or total > MAX_UNCOMPRESSED_BYTES:
            raise SkillIngestError(
                f"A skill may hold at most {MAX_FILES} files and {MAX_UNCOMPRESSED_BYTES} bytes."
            )
        files[rel] = file.read_bytes()
    return files


async def add_agent_skill(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
    agent_name: str,
    bundle: SkillBundle,
    origin: str,
    added_by_account_id: uuid.UUID | None,
    recheck: AgentRecheck,
    attach: bool = True,
    dry: bool = False,
    prewrite: Callable[[], Awaitable[None]] | None = None,
) -> SkillAddResult:
    """Upload `bundle` as `agent`'s own skill and attach it. Re-adding updates it.

    With ``dry`` every refusal runs, and the result says whether this adds or updates a skill
    and which one; nothing is written.

    With ``attach=False`` the upload and its ledger row are written but the agent is left
    alone: the caller pins the returned version itself.

    Everything that can refuse runs before the upload, so a refusal changes
    nothing. `recheck` runs on the agent as it is right before the upload and
    again inside the attach, so a pin or a share added since the caller's
    check still refuses. An attach that still fails afterwards leaves the
    upload recorded; adding the same skill again attaches it without
    uploading twice.
    """
    # Agent-scoped uploads share this gate with web, CLI and saved confirmations.
    # The caller's final version check runs while the gate is held through publication.
    lock = (
        nullcontext()
        if dry
        else skill_write_lock(
            sessionmaker,
            tenant_id=tenant_id,
            skill_id=f"agent:{agent_name}/{bundle.preview.name}",
        )
    )
    async with lock:
        if prewrite is not None:
            await prewrite()
        return await _add_agent_skill_unlocked(
            client,
            sessionmaker,
            tenant_id=tenant_id,
            agent=agent,
            agent_name=agent_name,
            bundle=bundle,
            origin=origin,
            added_by_account_id=added_by_account_id,
            recheck=recheck,
            attach=attach,
            dry=dry,
        )


async def _add_agent_skill_unlocked(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
    agent_name: str,
    bundle: SkillBundle,
    origin: str,
    added_by_account_id: uuid.UUID | None,
    recheck: AgentRecheck,
    attach: bool,
    dry: bool,
) -> SkillAddResult:
    if not dry:
        async with sessionmaker.begin() as session:
            await end_for_change(
                session, tenant_id=tenant_id, agent_id=agent.id, by=added_by_account_id
            )
    if is_selfhosted_agent(agent.id):
        stored = await _add_selfhosted(
            sessionmaker,
            tenant_id=tenant_id,
            agent=agent,
            bundle=bundle,
            account_id=added_by_account_id,
            recheck=recheck,
            attach=attach,
            dry=dry,
        )
        return SkillAddResult(
            name=stored.name,
            skill_id=stored.skill_id,
            version=stored.version,
            action=stored.action,
            newly_attached=stored.newly_attached,
        )
    result = await add_skill(
        _AnthropicSkillAddHost(
            client,
            sessionmaker,
            tenant_id=tenant_id,
            agent_id=agent.id,
            agent_name=agent_name,
            origin=origin,
            added_by_account_id=added_by_account_id,
            recheck=recheck,
            attach=attach,
        ),
        agent=agent,
        agent_name=agent_name,
        bundle=bundle,
        dry=dry,
    )
    if not dry:
        _log.info(
            "skill_upload.added",
            tenant_id=str(tenant_id),
            agent_name=agent_name,
            name=result.name,
            action=result.action,
            newly_attached=result.newly_attached,
        )
    return SkillAddResult(
        name=result.name,
        skill_id=result.skill_id,
        version=result.version,
        action=result.action,
        newly_attached=result.newly_attached,
    )


async def _add_selfhosted(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
    bundle: SkillBundle,
    account_id: uuid.UUID | None,
    recheck: AgentRecheck,
    attach: bool,
    dry: bool = False,
) -> AddedSkill:
    """A self-hosted agent's skill goes to Daimon's own catalog; no provider is called."""

    async def gate(fresh: Agent) -> None:
        await recheck(agent_facts(fresh, tenant_id=str(tenant_id)))

    return await add_selfhosted_skill(
        sessionmaker,
        tenant_id=tenant_id,
        agent_id=agent.id,
        account_id=account_id,
        bundle=bundle,
        recheck=gate,
        attach=attach,
        dry=dry,
    )


async def add_host_agent_skill(
    host: NeutralResourceHost,
    *,
    catalog_id: str,
    bundle: SkillBundle,
    recheck: AgentGate,
) -> SkillAddResult:
    """Add a confirmed bundle through the scoped neutral host resource edge.

    The caller supplies its existing fresh policy/pin gate. It cannot omit it
    or replace the actual catalog identity with an SDK id from another backend.
    """
    result = await host.add(catalog_id, bundle, recheck=recheck)
    return SkillAddResult(
        name=result.name,
        skill_id=result.skill_id,
        version=result.version,
        action=result.action,
        newly_attached=result.newly_attached,
    )


class _AnthropicSkillAddHost:
    """Legacy storage/native adaptation; the service never reads Anthropic columns."""

    def __init__(
        self,
        client: AsyncAnthropic,
        sessionmaker: async_sessionmaker[AsyncSession],
        *,
        tenant_id: uuid.UUID,
        agent_id: str,
        agent_name: str,
        origin: str,
        added_by_account_id: uuid.UUID | None,
        recheck: AgentRecheck,
        attach: bool = True,
    ) -> None:
        self._attach_on_add = attach
        self.client = client
        self.sessionmaker = sessionmaker
        self.tenant_id = tenant_id
        self.agent_id = agent_id
        self.agent_name = agent_name
        self.origin = origin
        self.added_by_account_id = added_by_account_id
        self._recheck = recheck
        self.ledger_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent_id)
        self.scope = resource_scope(tenant_id=str(tenant_id))

    def attached_ids(self, agent: BetaManagedAgentsAgent) -> frozenset[str]:
        return frozenset(skill.skill_id for skill in agent.skills)

    def skill_count(self, agent: BetaManagedAgentsAgent) -> int:
        return len(agent.skills)

    async def load_upload(self, name: str) -> StoredSkillUpload | None:
        async with self.sessionmaker() as session:
            row = await load_user_skill(
                session,
                tenant_id=self.tenant_id,
                principal_id=self.ledger_id,
                agent_name=self.agent_name,
                name=name,
            )
        if row is None:
            return None
        return StoredSkillUpload(
            row.anthropic_id,
            row.anthropic_latest_version,
            row.content_hash,
            row.source,
            row.source_repo_url,
        )

    async def find_own_skill(self, name: str) -> str | None:
        return await _find_own_skill(
            self.client, tenant_id=self.tenant_id, agent_name=self.agent_name, name=name
        )

    async def refuse_mount_clash(
        self, agent: BetaManagedAgentsAgent, name: str, own_id: str | None
    ) -> None:
        await _refuse_mount_clash(
            self.client,
            tenant_id=self.tenant_id,
            agent=agent,
            agent_name=self.agent_name,
            name=name,
            own_skill_id=own_id,
        )

    async def retrieve_agent(self) -> BetaManagedAgentsAgent:
        return await retrieve_agent(self.client, self.agent_id, scope=self.scope)

    async def recheck(self, agent: BetaManagedAgentsAgent) -> None:
        await self._recheck(agent)

    async def refuse_shared(self, agent: BetaManagedAgentsAgent, name: str, skill_id: str) -> None:
        await _refuse_shared(
            self.client,
            self.sessionmaker,
            tenant_id=self.tenant_id,
            agent=agent,
            agent_name=self.agent_name,
            name=name,
            skill_id=skill_id,
        )

    async def create_skill(self, bundle: SkillBundle) -> UploadedSkill:
        created = await create_skill(
            self.client,
            display_title=tenant_scoped_display_title(
                tenant_id=self.tenant_id, name=bundle.preview.name, agent_name=self.agent_name
            ),
            data=bundle.zip_bytes,
            filename="SKILL.zip",
            media_type="application/zip",
            scope=self.scope,
        )
        return UploadedSkill(created.id, created.latest_version)

    async def publish_skill(self, skill_id: str, bundle: SkillBundle) -> UploadedSkill:
        pushed = await publish_skill_version(
            self.client,
            skill_id,
            data=bundle.zip_bytes,
            filename="SKILL.zip",
            media_type="application/zip",
            scope=self.scope,
        )
        return UploadedSkill(skill_id, pushed.version)

    async def save_upload(self, bundle: SkillBundle, uploaded: UploadedSkill) -> None:
        async with self.sessionmaker.begin() as session:
            await upsert_user_skill(
                session,
                tenant_id=self.tenant_id,
                principal_id=self.ledger_id,
                agent_name=self.agent_name,
                name=bundle.preview.name,
                source_repo_url="",
                source_repo_branch="",
                source_path="",
                content_hash=bundle.preview.content_hash,
                anthropic_id=uploaded.id,
                anthropic_latest_version=uploaded.version,
                source="upload",
                origin=self.origin,
                added_by_account_id=self.added_by_account_id,
            )

    async def attach(self, skill_id: str) -> bool:
        if not self._attach_on_add:
            return False
        return await _attach(
            self.client,
            tenant_id=self.tenant_id,
            agent_id=self.agent_id,
            skill_id=skill_id,
            recheck=self._recheck,
        )


async def _find_own_skill(
    client: AsyncAnthropic, *, tenant_id: uuid.UUID, agent_name: str, name: str
) -> str | None:
    """This agent's existing skill of that name, after refusing a shared-name clash.

    A shared or seeded skill with the same name would mount at the same path
    and break the agent's sessions. An agent-scoped skill of the same title is
    this agent's own (an earlier upload whose row was removed), so it is
    versioned rather than duplicated, once `_refuse_shared` finds no other
    agent holding it.
    """
    conflict = await find_conflicting_skill_mount(
        client, tenant_id=tenant_id, name=name, agent_name=agent_name
    )
    if conflict is not None:
        raise SkillIngestError(
            f"'{name}' is already a shared or built-in skill here, and the two would "
            f"clash on the agent. Rename this one (e.g. {name}-2)."
        )
    # The built-in agent's skills keep the title they got under its old name.
    for owner in builtin_lookup_names(agent_name) or (agent_name,):
        title = tenant_scoped_display_title(tenant_id=tenant_id, name=name, agent_name=owner)
        own = await find_skill_by_display_title(client, title, on_truncation="raise")
        if own is not None:
            return own.id
    return None


async def _refuse_shared(
    client: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
    agent_name: str,
    name: str,
    skill_id: str,
) -> None:
    """Refuse a new version of `skill_id` while another agent in the tenant has it.

    `refuse_shared_skill` decides, so the agent's own reader variant does not refuse.
    """

    async def readers(agents: Sequence[tuple[str, Mapping[str, str]]]) -> frozenset[str]:
        return await daimon_made_readers(client, sessionmaker, tenant_id=tenant_id, agents=agents)

    await refuse_shared_skill(
        agent=SkillHolder(agent.id, agent.name, agent.metadata),
        agent_name=agent_name,
        name=name,
        others=[
            SkillHolder(other.id, other.name, other.metadata)
            for other in await list_agents_by_tenant(client, tenant_id=tenant_id)
            if other.id != agent.id and any(skill.skill_id == skill_id for skill in other.skills)
        ],
        readers=readers,
    )


async def _refuse_mount_clash(
    client: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    agent: BetaManagedAgentsAgent,
    agent_name: str,
    name: str,
    own_skill_id: str | None,
) -> None:
    """Refuse before uploading when a skill already on the agent mounts at `name`.

    A fork gets its own copy of the source's skills (`copy_agent`), but one
    attached by id, or kept by an older fork, as `{other}/name` would sit beside this agent's
    `{agent}/name` and break its sessions.
    """
    bodies: dict[str, str] = {}
    for row in await list_skills_strict(client):
        body = strip_tenant_prefix(tenant_id=tenant_id, display_title=row.display_title or "")
        if row.source == "custom" and body is not None:
            bodies[row.id] = body
    for skill in agent.skills:
        if skill.skill_id == own_skill_id:
            continue
        body = skill.skill_id if skill.type == "anthropic" else bodies.get(skill.skill_id)
        # Its title may carry another agent's name, so it is not repeated.
        if body is not None and body.rsplit("/", 1)[-1] == name:
            raise SkillIngestError(
                f"{agent_name} already has a skill that loads as '{name}'. "
                f"Rename this one (e.g. {name}-2)."
            )


async def _attach(
    client: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    skill_id: str,
    recheck: AgentRecheck,
) -> bool:
    attached = False

    async def _apply(fresh: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
        nonlocal attached
        await recheck(fresh)
        if any(skill.skill_id == skill_id for skill in fresh.skills):
            return fresh
        wanted: list[BetaManagedAgentsSkillParams] = [{"type": "custom", "skill_id": skill_id}]
        merged = merge_skills_with_ma(wanted, fresh)
        if len(merged) > AGENT_SKILL_CAP:
            raise SkillIngestError(
                f"Uploaded, but not attached: the agent would have {len(merged)} skills and "
                f"the limit is {AGENT_SKILL_CAP}. Remove one, then add this again."
            )
        collision = await find_attach_mount_collision(client, tenant_id=tenant_id, skills=merged)
        if collision is not None:
            raise SkillIngestError(f"Uploaded, but not attached: {collision}")
        attached = True
        if any(tool.type == "agent_toolset_20260401" for tool in fresh.tools):
            return await update_agent(
                client,
                fresh.id,
                version=fresh.version,
                payload={"skills": merged},
                scope=resource_scope(tenant_id=str(tenant_id)),
            )
        # A skill needs the base toolset's read tool, or sessions fail to start.
        tools = merge_default_agent_toolset(
            [tool.model_dump(mode="json", exclude_none=True) for tool in fresh.tools]  # type: ignore[arg-type]  # dumped dicts satisfy the Tool TypedDict shape
        )
        return await update_agent(
            client,
            fresh.id,
            version=fresh.version,
            payload={"skills": merged, "tools": tools},
            scope=resource_scope(tenant_id=str(tenant_id)),
        )

    await update_agent_with_version_retry(
        client, agent_id, _apply, scope=resource_scope(tenant_id=str(tenant_id))
    )
    return attached
