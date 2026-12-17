"""The skill loader: what a conversation whose skills are Dynamic reads them through.

Serves only the calling session's own `loadable_skills`, read off its live thread session
(`SessionSnapshot`): the credential must name that session (`chat_session_id`) and run its
agent. Everything else is refused, so with no feature at Dynamic every call refuses.
`CapabilityGateMiddleware` keeps the tools out of lists unless Dynamic is set at the caller's
place (`SKILL_LOADER_TOOLS`).
"""

from __future__ import annotations

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import get_verified_origin, list_running_origins
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.core.agent_skill_files import MAX_EDIT_BYTES
from daimon.core.mux_backend import resource_scope
from daimon.core.skill_loading import (
    LoadableSkill,
    SkillUnreadable,
    fetch_loadable_skill,
    fetch_loadable_skills,
    fetch_skill_files,
    servable_text,
)
from daimon.core.stores.thread_sessions import get_live_thread_session
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from mux.contracts.ids import Scope

_NONE = "This conversation has no skills to load: any skills it has are already attached."


async def _session_skills(
    runtime: McpRuntime, auth: AuthIdentity, origin_context_id: str | None
) -> tuple[tuple[str, str], ...]:
    """The calling session's loadable skills; empty when the call is not from one."""
    named = await get_verified_origin(runtime, auth, origin_context_id)
    origins = [named] if named is not None else await list_running_origins(runtime, auth)
    async with runtime.session_factory() as session:
        for origin in origins:
            live = await get_live_thread_session(
                session,
                tenant_id=auth.tenant_id,
                platform=origin.platform,
                thread_id=origin.session_thread_id,
                account_id=auth.account_id,
            )
            config = None if live is None else live.effective_config
            if (
                config is not None
                and config.chat_session_id == auth.chat_session_id
                and config.ma_agent_id == origin.responder_ma_agent_id
            ):
                return config.loadable_skills
    return ()


def _scope(auth: AuthIdentity) -> Scope:
    return resource_scope(tenant_id=str(auth.tenant_id), account_id=str(auth.account_id))


async def _skills(
    runtime: McpRuntime, auth: AuthIdentity, origin_context_id: str | None
) -> tuple[LoadableSkill, ...]:
    held = await _session_skills(runtime, auth, origin_context_id)
    if not held:
        raise ToolError(_NONE)
    return await fetch_loadable_skills(runtime.client, _scope(auth), held)


async def _find(
    runtime: McpRuntime, auth: AuthIdentity, name: str, origin_context_id: str | None
) -> LoadableSkill:
    held = await _session_skills(runtime, auth, origin_context_id)
    if not held:
        raise ToolError(_NONE)
    by_id = next((skill for skill in held if skill[0] == name), None)
    try:
        if by_id is not None:
            return await fetch_loadable_skill(runtime.client, _scope(auth), *by_id)
    except SkillUnreadable as exc:
        raise ToolError(f"The skill `{name}` could not be read. Try again later.") from exc
    found = await fetch_loadable_skills(runtime.client, _scope(auth), held)
    match = next((skill for skill in found if skill.name.lower() == name.lower()), None)
    if match is None:
        names = ", ".join(f"`{skill.name}`" for skill in found)
        raise ToolError(f"No loadable skill is named `{name}`. This conversation's: {names}.")
    return match


def register_skill_loading_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool
    async def list_loadable_skills(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, origin_context_id: str | None = None
    ) -> str:
        """List the skills this conversation loads only when needed, with what each is for.

        Load one with load_skill before a task it fits.
        """
        skills = await _skills(runtime, await _auth(ctx), origin_context_id)
        return "\n".join(
            f"- {skill.name}" + (f": {skill.description}" if skill.description else "")
            for skill in skills
        )

    @mcp.tool
    async def load_skill(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, name: str, path: str = "SKILL.md", origin_context_id: str | None = None
    ) -> str:
        """Load one of this conversation's skills (list_loadable_skills) by its name.

        Returns its SKILL.md, or the file at `path` inside the skill, and the list of its
        files. Follow what it says; load another of its files by `path` when it points to one.
        """
        auth = await _auth(ctx)
        skill = await _find(runtime, auth, name, origin_context_id)
        try:
            files = await fetch_skill_files(runtime.client, _scope(auth), skill)
        except SkillUnreadable as exc:
            raise ToolError(
                f"The skill `{skill.name}` could not be read. Try again later."
            ) from exc
        texts = {file: servable_text(body) for file, body in files.items()}
        listing = "\n".join(
            f"- {file} ({len(files[file])} bytes"
            + (")" if texts[file] is not None else ", binary or too large to load)")
            for file in sorted(files, key=lambda file: (file != "SKILL.md", file))
        )
        if path not in files:
            raise ToolError(f"The skill `{skill.name}` has no file `{path}`. Its files:\n{listing}")
        text = texts[path]
        if text is None:
            raise ToolError(
                f"`{path}` is binary or over {MAX_EDIT_BYTES} bytes, so it can't be loaded. "
                f"Its files:\n{listing}"
            )
        head = f"Skill `{skill.name}`, version {skill.version}. Its files:\n{listing}"
        return f"{head}\n\n{path}:\n{text}"
