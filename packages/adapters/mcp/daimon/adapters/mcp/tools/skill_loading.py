"""The skill loader: what a conversation whose skills are Dynamic reads them through.

Serves only the calling conversation's own loadable skills, read for the caller's running turn
whose signed grant (`chat_session_id`) it carries (`session_skills`): a Claude thread session's
`loadable_skills`, or what a Gemini or OpenAI conversation recorded on its binding.
Everything else is refused, so with no feature at Dynamic every call refuses, and
`CapabilityGateMiddleware` shows the tools only to a session that has such skills.
"""

from __future__ import annotations

import re
from dataclasses import replace
from datetime import UTC, datetime

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.contained_access import visible_skills_identity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import list_running_origins
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.core.agent_skill_files import MAX_EDIT_BYTES
from daimon.core.mux_backend import resource_scope
from daimon.core.skill_loading import (
    SKILL_FILES_TTL,
    CallerSkills,
    LoadableSkill,
    SkillUnreadable,
    caller_loadable_skills,
    fetch_loadable_skill,
    fetch_loadable_skills,
    fetch_skill_files,
    mint_skill_files_token,
    search_loadable_skills,
    servable_text,
)
from daimon.core.stores.domain import TurnOriginRow
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from mux.contracts.ids import Scope

_NONE = "This conversation has no skills to load: any skills it has are already attached."
_UNSERVABLE = f"can't be loaded: binary or over {MAX_EDIT_BYTES:,} bytes"
_NO_DOWNLOAD = (
    "The skill's other files can't be downloaded here. Load one you need by `path`, and save "
    f"it before you run it. Binary files and files over {MAX_EDIT_BYTES:,} bytes can't be loaded."
)


async def session_skills(runtime: McpRuntime, auth: AuthIdentity) -> CallerSkills:
    """The calling conversation's loadable skills; none when the call is not from one. Read by
    the indexed caller lookup of each running turn, the grant compared in core."""
    held, _ = await session_skills_with_origin(runtime, auth)
    return held


async def session_skills_with_origin(
    runtime: McpRuntime, auth: AuthIdentity
) -> tuple[CallerSkills, TurnOriginRow | None]:
    """The same live skill lookup, with the origin that established the place."""
    if (grant := auth.chat_session_id) is None:
        return CallerSkills(), None
    for origin in await list_running_origins(runtime, auth):
        found = await caller_loadable_skills(
            runtime.session_factory,
            tenant_id=auth.tenant_id,
            account_id=auth.account_id,
            chat_session_id=grant,
            origin=origin,
        )
        if found is not None:
            return found, origin
    return CallerSkills(), None


def _scope(auth: AuthIdentity) -> Scope:
    return resource_scope(tenant_id=str(auth.tenant_id), account_id=str(auth.account_id))


async def _skills(runtime: McpRuntime, auth: AuthIdentity) -> tuple[LoadableSkill, ...]:
    visible = await visible_skills_identity(runtime, auth)
    if visible is not None and not visible:
        raise ToolError(_NONE)
    held = (await session_skills(runtime, auth)).skills
    if visible is not None:
        held = tuple(pin for pin in held if pin in visible)
    if not held:
        raise ToolError(_NONE)
    return await fetch_loadable_skills(runtime.client, _scope(auth), held)


async def _find(
    runtime: McpRuntime, auth: AuthIdentity, name: str, held: tuple[tuple[str, str], ...]
) -> LoadableSkill:
    if not held:
        raise ToolError(_NONE)
    by_id = next((skill for skill in held if skill[0] == name), None)
    try:
        if by_id is not None:
            return await fetch_loadable_skill(runtime.client, _scope(auth), *by_id)
    except SkillUnreadable as exc:
        raise ToolError(f"The skill `{name}` could not be read. Try again later.") from exc
    found = await fetch_loadable_skills(runtime.client, _scope(auth), held)
    matches = [skill for skill in found if skill.name.lower() == name.lower()]
    if not matches:
        names = ", ".join(f"`{skill.name}`" for skill in found)
        raise ToolError(f"No loadable skill is named `{name}`. This conversation's: {names}.")
    if len(matches) > 1:
        ids = ", ".join(f"`{skill.skill_id}`" for skill in matches)
        raise ToolError(f"More than one skill is named `{name}`. Load one by its id: {ids}.")
    return matches[0]


def _slug(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "-", name).strip("-.") or "skill"


async def files_download(
    runtime: McpRuntime, auth: AuthIdentity, skill: LoadableSkill, held: CallerSkills
) -> str:
    """How the agent puts all of `skill`'s files on its disk: a 15-minute link its sandbox
    fetches from Daimon, and the one command that unpacks them, where its conversation can
    run it (`CallerSkills.downloads`). Mint it only after `_find` showed the skill is the
    caller's own. The app root, not `public_url`, as for uploads. The folder is the skill's
    name, with its id added when another of the caller's skills has the same folder name."""
    root, secret = runtime.settings.mcp.app_root_url, runtime.settings.mcp.jwt_secret
    if not held.downloads or root is None or secret is None:
        return _NO_DOWNLOAD
    token = mint_skill_files_token(
        secret.get_secret_value(), _scope(auth), skill, now=datetime.now(UTC)
    )
    folder = _slug(skill.name)
    siblings = await fetch_loadable_skills(runtime.client, _scope(auth), held.skills)
    if any(o.skill_id != skill.skill_id and _slug(o.name) == folder for o in siblings):
        folder = f"{folder}-{_slug(skill.skill_id)[-8:]}"
    folder = f"/tmp/skills/{folder}"
    minutes = int(SKILL_FILES_TTL.total_seconds() // 60)
    return (
        f"To run this skill's scripts or use its other files, save them all to `{folder}` with "
        "this command. Paths in the skill then mean files under that folder.\n"
        f'mkdir -p {folder} && curl -fsSL "{root}/skill-files/{token}" | tar -xz -C {folder}\n'
        f"The link works for {minutes} minutes; load the skill again for a new one. If the "
        "command fails, work from the text above and the files you can load by `path`."
    )


def register_skill_loading_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool
    async def list_loadable_skills(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, query: str = ""
    ) -> str:
        """List the skills this conversation loads only when needed, with what each is for.

        With `query`, only those whose name or description has one of its words, best
        match first. Load one with load_skill before a task it fits.
        """
        skills = await _skills(runtime, await _auth(ctx))
        if query.strip():
            skills = search_loadable_skills(skills, query)
            if not skills:
                return f"No skill to load matches `{query}`. Call this without a query to see all."
        return "\n".join(
            f"- {skill.name} (id `{skill.skill_id}`)"
            + (f": {skill.description}" if skill.description else "")
            for skill in skills
        )

    @mcp.tool
    async def load_skill(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, name: str, path: str = "SKILL.md"
    ) -> str:
        """Load one of this conversation's skills (list_loadable_skills) by its name or id.

        Returns its SKILL.md, or the file at `path` inside the skill, and the list of its
        files. Text files up to 200,000 bytes load; binary or larger files are listed but
        can't be loaded. A skill with other files also gets a command that saves them all to
        disk. Follow what it says; load another of its files by `path`.
        """
        auth = await _auth(ctx)
        visible = await visible_skills_identity(runtime, auth)
        if visible is not None and not visible:
            raise ToolError(_NONE)
        held = await session_skills(runtime, auth)
        pins = (
            held.skills if visible is None else tuple(pin for pin in held.skills if pin in visible)
        )
        skill = await _find(runtime, auth, name, pins)
        try:
            files = await fetch_skill_files(runtime.client, _scope(auth), skill)
        except SkillUnreadable as exc:
            raise ToolError(
                f"The skill `{skill.name}` could not be read. Try again later."
            ) from exc
        texts = {file: servable_text(body) for file, body in files.items()}
        listing = "\n".join(
            f"- {file} ({len(files[file])} bytes"
            + (")" if texts[file] is not None else f", {_UNSERVABLE})")
            for file in sorted(files, key=lambda file: (file != "SKILL.md", file))
        )
        if path not in files:
            raise ToolError(f"The skill `{skill.name}` has no file `{path}`. Its files:\n{listing}")
        text = texts[path]
        if text is None:
            raise ToolError(f"`{path}` {_UNSERVABLE}. Its files:\n{listing}")
        head = f"Skill `{skill.name}`, version {skill.version}. Its files:\n{listing}"
        if len(files) > 1:
            head += f"\n\n{await files_download(runtime, auth, skill, replace(held, skills=pins))}"
        return f"{head}\n\n{path}:\n{text}"
