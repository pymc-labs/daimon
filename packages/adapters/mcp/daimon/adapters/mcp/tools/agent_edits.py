"""Chat tools for the agent page's remaining writes: revert to a recorded version, change
owners and save a skill's files. Each calls what the web app's route calls."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from functools import partial
from typing import Literal

import httpx
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._card import require_card
from daimon.adapters.mcp.tools._ctx import (
    _auth,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools._web_admin import audit_to, now
from daimon.adapters.mcp.tools._web_url import WebUrl, tenant_links
from daimon.adapters.mcp.tools.agents import (
    _capture_backend_source,  # pyright: ignore[reportPrivateUsage]
    _edit_actor,  # pyright: ignore[reportPrivateUsage]
    _edit_deps,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core import agent_admin, agent_changes, agent_github, agent_skill_files
from daimon.core.agent_changes import AgentChangeDeps
from daimon.core.agent_editing import AgentEditDeps, AgentEditError
from daimon.core.agent_github import SkillResyncDeps
from daimon.core.agent_view import AgentViewDeps, OwnMcpServer
from daimon.core.channel_backend import NO_CAPTURE, make_backend_service
from daimon.core.defaults.loader import load_skill_descriptions
from daimon.core.mcp_tool_listing import McpToolLister
from daimon.core.skill_library import SyncedSkill
from daimon.core.skill_sync.orchestrator import SourcePlan, SyncGate
from daimon.core.skills.plan import confirmation_hash
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError

_OWNERS_ACTION = "Changed agent owners"
_PINNED = "Saved a skill version"
_RESYNCED = "Resynced repo skills"


@dataclass(frozen=True)
class AgentReverted:
    agent_id: str
    reverted_to: int
    version: int
    web_url: WebUrl = None


@dataclass(frozen=True)
class AgentOwnersSet:
    agent_id: str
    changed: bool
    web_url: WebUrl = None


@dataclass(frozen=True)
class AgentSkillSaved:
    agent_id: str
    skill_id: str
    version: str
    applied: bool
    """False when the agent already pinned this version."""
    web_url: WebUrl = None
    status: Literal["preview", "saved"] = "saved"
    plan: str | None = None
    """For a preview: what saving would change, in plain words, to show the person."""
    content_hash: str | None = None
    """For a preview: pass it, with the same arguments, once the person agrees."""


@dataclass(frozen=True)
class AgentSkillsResynced:
    agent_id: str
    results: list[SyncedSkill]
    web_url: WebUrl = None
    status: Literal["preview", "resynced"] = "resynced"
    plan: str | None = None
    """For a preview: what each source would add, replace and remove, in plain words."""
    content_hash: str | None = None
    """For a preview: pass it, with the same arguments, once the person agrees."""


def _web_edit_deps(runtime: McpRuntime) -> AgentEditDeps:
    """The edit service's dependencies, as the web app builds them."""
    settings = runtime.settings
    public_url = settings.mcp.public_url
    return AgentEditDeps(
        client=runtime.client,
        session_factory=runtime.session_factory,
        public_url=str(public_url) if public_url is not None else None,
        settings=settings,
        denied_tools=settings.tool_safety.denied,
        resolver_cache=runtime.resolver_cache,
        deployment_default=runtime.deployment_default,
    )


def _change_deps(runtime: McpRuntime, auth: AuthIdentity | None = None) -> AgentChangeDeps:
    """The change service's dependencies, as the web app builds them.

    Only an `auth` can switch an agent's provider: its loss consent is read from the
    agent's source as that caller. Without one, a switch is refused.
    """
    settings = runtime.settings
    public_url = settings.mcp.public_url
    base = str(public_url) if public_url is not None else None
    secret = settings.mcp.jwt_secret
    own = (
        OwnMcpServer(
            url=base,
            secret=secret.get_secret_value().encode(),
            now=now,
            relay_names=frozenset(s.name for s in settings.mcp_identity.ordinary_servers),
        )
        if base is not None and secret is not None
        else None
    )
    return AgentChangeDeps(
        edit=_web_edit_deps(runtime),
        view=AgentViewDeps(
            client=runtime.client,
            session_factory=runtime.session_factory,
            markup=settings.billing.markup,
            deployment_default=runtime.deployment_default,
            skill_descriptions=load_skill_descriptions(settings.defaults_root / "skills"),
            mcp_tools=McpToolLister(),
            fernet=runtime.fernet,
            own_server=own,
        ),
        backends=make_backend_service(
            runtime.session_factory,
            settings.turn,
            capture_source=NO_CAPTURE
            if auth is None
            else partial(_capture_backend_source, runtime, auth, None),
            deployment=settings,
        ),
    )


async def _revert_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    agent_id: str,
    version: int,
    origin_context_id: str | None = None,
) -> AgentReverted:
    await require_card(runtime, auth, tool_name="revert_agent", origin_context_id=origin_context_id)
    try:
        written = await agent_changes.revert(
            _change_deps(runtime, auth),
            actor=_edit_actor(auth),
            ma_agent_id=agent_id,
            version=version,
        )
    except AgentEditError as err:
        raise ToolError(str(err)) from err
    links = await tenant_links(runtime, auth)
    return AgentReverted(
        agent_id=agent_id,
        reverted_to=version,
        version=written.version,
        web_url=links.agent(agent_id) if links else None,
    )


async def _owners_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    agent_id: str,
    owner: str | None,
    co_owners: list[str],
    origin_context_id: str | None = None,
) -> AgentOwnersSet:
    await require_card(
        runtime, auth, tool_name="set_agent_owners", origin_context_id=origin_context_id
    )
    try:
        changed = await agent_admin.set_owners_by_ref(
            _edit_deps(runtime),
            actor=_edit_actor(auth),
            ma_agent_id=agent_id,
            owner=owner,
            co_owners=co_owners,
            audited=audit_to(auth, _OWNERS_ACTION),
        )
    except AgentEditError as err:
        raise ToolError(str(err)) from err
    links = await tenant_links(runtime, auth)
    return AgentOwnersSet(
        agent_id=agent_id, changed=changed, web_url=links.agent(agent_id) if links else None
    )


async def _save_skill_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    agent_id: str,
    skill_id: str | None,
    version: str | None,
    files: dict[str, str | None],
    content_hash: str | None = None,
    preview: str | None = None,
) -> AgentSkillSaved:
    actor = _edit_actor(auth)
    bound = _save_hash(agent_id, skill_id, version, files)
    if content_hash is None:
        return AgentSkillSaved(
            agent_id=agent_id,
            skill_id=skill_id or "",
            version=version or "",
            applied=False,
            status="preview",
            plan=_save_plan(agent_id, skill_id, files),
            content_hash=bound,
        )
    if content_hash != bound or preview != _save_plan(agent_id, skill_id, files):
        raise ToolError(
            "The files differ from the preview, so nothing was saved. Call "
            "save_agent_skill_files without content_hash to preview them again."
        )
    try:
        saved = await agent_skill_files.save_skill_files(
            _edit_deps(runtime),
            actor=actor,
            ma_agent_id=agent_id,
            skill_id=skill_id,
            version=version,
            files=files,
        )
        try:
            await agent_changes.apply_change(
                _change_deps(runtime),
                actor=actor,
                ma_agent_id=agent_id,
                change=lambda config: agent_skill_files.with_skill(config, saved),
                note=_PINNED,
            )
            applied = True
        except AgentEditError as err:
            if err.kind != "conflict":
                raise
            applied = False
    except AgentEditError as err:
        raise ToolError(str(err)) from err
    links = await tenant_links(runtime, auth)
    return AgentSkillSaved(
        agent_id=agent_id,
        skill_id=saved.skill_id,
        version=saved.version,
        applied=applied,
        web_url=links.agent(agent_id, f"skill:{saved.skill_id}") if links else None,
    )


def _save_hash(
    agent_id: str, skill_id: str | None, version: str | None, files: dict[str, str | None]
) -> str:
    """A hash of the agent, skill, base version and every file's text, so a save is those."""
    body = hashlib.sha256()
    for path in sorted(files):
        text = files[path]
        body.update(path.encode())
        body.update(b"\0" if text is None else b"\1" + text.encode())
        body.update(b"\2")
    return confirmation_hash(agent_id, skill_id or "", version or "", body.hexdigest())


def _save_plan(agent_id: str, skill_id: str | None, files: dict[str, str | None]) -> str:
    written = sorted(path for path, text in files.items() if text is not None)
    kept = sorted(path for path, text in files.items() if text is None)
    target = f"skill {skill_id}" if skill_id else "a new skill"
    text = f"Saves {target} on agent {agent_id} with new text for: {', '.join(written) or 'none'}."
    return text + (f" Keeps as they are: {', '.join(kept)}." if kept else "")


def _plans_text(plans: list[SourcePlan]) -> str:
    lines: list[str] = []
    for plan in plans:
        parts = [
            f"{label} {', '.join(names)}"
            for label, names in (
                ("adds", plan.adds),
                ("replaces", plan.replaces),
                ("removes", plan.removes),
            )
            if names
        ]
        where = f"{plan.repo_url}, branch {plan.branch}, folder {plan.path or 'top of the repo'}"
        lines.append(f"{where}: {'; '.join(parts) or 'no change to the skill list'}.")
    return " ".join(lines) or "This agent has no repo skill sources."


def _plans_hash(agent_id: str, plans: list[SourcePlan]) -> str:
    return confirmation_hash(
        agent_id, *(f"{p.repo_url}|{p.branch}|{p.path}|{p.digest}" for p in plans)
    )


async def _collect_plans(
    runtime: McpRuntime, auth: AuthIdentity, agent_id: str
) -> tuple[list[SourcePlan], agent_github.ResyncResults]:
    """What each source would do, read without changing anything: the gate says no to all."""
    seen: list[SourcePlan] = []

    async def decline(plan: SourcePlan) -> bool:
        seen.append(plan)
        return False

    return seen, await _run_resync(runtime, auth, agent_id, gate=decline)


async def _run_resync(
    runtime: McpRuntime, auth: AuthIdentity, agent_id: str, *, gate: SyncGate | None
) -> agent_github.ResyncResults:
    settings = runtime.settings
    if runtime.fernet is None:
        raise ToolError(agent_github.NOT_CONFIGURED)
    try:
        async with httpx.AsyncClient() as http:
            return await agent_github.resync(
                _web_edit_deps(runtime),
                actor=_edit_actor(auth),
                ma_agent_id=agent_id,
                sync=SkillResyncDeps(
                    fernet=runtime.fernet,
                    http_client=http,
                    app_id=settings.github_app.app_id,
                    app_private_key=settings.github_app.private_key,
                    max_tarball_bytes=settings.github.max_tarball_bytes,
                    max_tarball_decompressed_bytes=settings.github.max_tarball_decompressed_bytes,
                ),
                audited=audit_to(auth, _RESYNCED),
                gate=gate,
            )
    except AgentEditError as err:
        raise ToolError(str(err)) from err


async def _resync_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    agent_id: str,
    content_hash: str | None = None,
    preview: str | None = None,
) -> AgentSkillsResynced:
    if content_hash is None:
        plans, _ = await _collect_plans(runtime, auth, agent_id)
        text = _plans_text(plans)
        return AgentSkillsResynced(
            agent_id=agent_id,
            results=[],
            status="preview",
            plan=text,
            content_hash=_plans_hash(agent_id, plans),
        )
    changed = (
        "The repositories changed since the preview, so nothing was synced. Call "
        "resync_agent_skills without content_hash to preview them again."
    )
    plans, _ = await _collect_plans(runtime, auth, agent_id)
    if _plans_hash(agent_id, plans) != content_hash or preview != _plans_text(plans):
        raise ToolError(changed)
    shown = {(p.repo_url, p.branch, p.path): p.digest for p in plans}

    moved: list[str] = []

    async def same_as_shown(plan: SourcePlan) -> bool:
        if shown.get((plan.repo_url, plan.branch, plan.path)) == plan.digest:
            return True
        moved.append(plan.repo_url)
        return False

    resynced = await _run_resync(runtime, auth, agent_id, gate=same_as_shown)
    if moved:
        raise ToolError(
            f"{', '.join(moved)} changed after the preview, so that source was not synced. "
            "Other sources may have synced as shown. Call resync_agent_skills without "
            "content_hash to preview again."
        )
    links = await tenant_links(runtime, auth)
    return AgentSkillsResynced(
        agent_id=agent_id,
        results=resynced.results,
        web_url=links.agent(agent_id) if links else None,
    )


def register_agent_edit_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool
    async def revert_agent(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, agent_id: str, version: int, origin_context_id: str
    ) -> AgentReverted:
        """Restore a recorded version of an agent's setup as its next version; name, avatar,
        places and sign-ins stay."""
        return await _revert_impl(runtime, await _auth(ctx), agent_id, version, origin_context_id)

    @mcp.tool(tags={"admin"})
    async def set_agent_owners(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_id: str,
        owner: str | None,
        co_owners: list[str] | None = None,
        *,
        origin_context_id: str,
    ) -> AgentOwnersSet:
        """Set an agent's owner and co-owners to exactly these person or account ids."""
        return await _owners_impl(
            runtime, await _auth(ctx), agent_id, owner, co_owners or [], origin_context_id
        )

    @mcp.tool
    async def save_agent_skill_files(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_id: str,
        files: dict[str, str | None],
        skill_id: str | None = None,
        version: str | None = None,
        content_hash: str | None = None,
        preview: str | None = None,
        origin_context_id: str | None = None,
    ) -> AgentSkillSaved:
        """Edit an agent's skill file: publish text files as a new version of one of its skills,
        or a new skill when ``skill_id`` is left out, and pin it. A null file keeps its bytes
        from ``version`` (the one you read).

        A call without ``content_hash`` saves nothing: it returns ``plan`` and a ``content_hash``.
        Show the plan to the person; once they agree, call again with the same arguments, that
        ``content_hash``, ``plan`` as ``preview`` and your ``origin_context_id``. They approve it
        on a card."""
        auth = await _auth(ctx)
        if content_hash is not None:
            await require_card(
                runtime,
                auth,
                tool_name="save_agent_skill_files",
                origin_context_id=origin_context_id,
            )
        return await _save_skill_impl(
            runtime, auth, agent_id, skill_id, version, files, content_hash, preview
        )

    @mcp.tool
    async def resync_agent_skills(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_id: str,
        content_hash: str | None = None,
        preview: str | None = None,
        origin_context_id: str | None = None,
    ) -> AgentSkillsResynced:
        """Sync an agent's repo skills now from their recorded repos; an unchanged skill is
        skipped. Only an owner of the agent or an admin.

        A call without ``content_hash`` syncs nothing: it returns ``plan``, what each repo
        would add, replace and remove, and a ``content_hash``. Show the plan to the person; once
        they agree, call again with that ``content_hash``, the ``plan`` as ``preview`` and your
        ``origin_context_id``. They approve it on a card. A repo that changed since the preview
        is not synced."""
        auth = await _auth(ctx)
        if content_hash is not None:
            await require_card(
                runtime, auth, tool_name="resync_agent_skills", origin_context_id=origin_context_id
            )
        return await _resync_impl(runtime, auth, agent_id, content_hash, preview)


__all__ = ["register_agent_edit_tools"]
