"""Chat tools for the skill library's version writes: save a skill's files as its next
version and restore an older one. Admin-only, like the web app's skill pages."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Literal

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._card import require_card
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._skill_change import (
    Plan,
    changed_message,
    files_hash,
    files_text,
    is_confirmed_write,
    refuse_if_changed,
)
from daimon.adapters.mcp.tools._web_admin import audit_to
from daimon.adapters.mcp.tools._web_url import WebUrl, tenant_links
from daimon.adapters.mcp.tools.agents import (
    _edit_actor,  # pyright: ignore[reportPrivateUsage]
    _edit_deps,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core import skill_library_files
from daimon.core.agent_editing import AgentEditError
from daimon.core.skill_library import RESTORED_ACTION, SAVED_ACTION
from daimon.core.skill_library_files import SkillRef
from daimon.core.skills.plan import confirmation_hash
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError


@dataclass(frozen=True)
class LibrarySkillVersion:
    skill_id: str
    name: str
    version: str
    web_url: WebUrl = None
    status: Literal["preview", "saved"] = "saved"
    plan: str | None = None
    """For a preview: what saving would do, to show the person."""
    content_hash: str | None = None
    """For a preview: pass it, with the same arguments, once the person agrees."""
    note: str | None = None
    """For a preview a person cannot approve here: why, and where they do it instead."""


async def _shown(runtime: McpRuntime, auth: AuthIdentity, ref: SkillRef) -> LibrarySkillVersion:
    links = await tenant_links(runtime, auth)
    return LibrarySkillVersion(
        skill_id=ref.id,
        name=ref.name,
        version=ref.version,
        web_url=links.skill(ref.id) if links else None,
    )


async def _save_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    skill_id: str,
    files: dict[str, str | None],
    expected_version: str,
    content_hash: str | None = None,
    preview: str | None = None,
) -> LibrarySkillVersion:
    try:
        name, latest = await skill_library_files.library_save_target(
            _edit_deps(runtime), actor=_edit_actor(auth), skill_id=skill_id
        )
    except AgentEditError as err:
        raise ToolError(str(err)) from err
    text = (
        f'Publishes a new version of the library skill "{name}", used by every agent that '
        f"has it. {files_text(files)} It starts from version {expected_version}."
    )
    plan = Plan(
        text, confirmation_hash(skill_id, expected_version, latest, files_hash(files), text)
    )
    if content_hash is None:
        return LibrarySkillVersion(
            skill_id=skill_id,
            name=name,
            version=expected_version,
            status="preview",
            plan=text,
            content_hash=plan.hash,
        )
    refuse_if_changed("save_library_skill_files", plan, content_hash=content_hash, preview=preview)
    try:
        ref = await skill_library_files.save_library_files(
            _edit_deps(runtime),
            actor=_edit_actor(auth),
            skill_id=skill_id,
            files=files,
            expected_version=expected_version,
            audited=audit_to(auth, SAVED_ACTION),
        )
    except AgentEditError as err:
        if err.kind == "stale":
            raise ToolError(changed_message("save_library_skill_files")) from err
        raise ToolError(str(err)) from err
    return await _shown(runtime, auth, ref)


async def _restore_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    skill_id: str,
    version: str,
    origin_context_id: str | None = None,
) -> LibrarySkillVersion:
    await require_card(
        runtime,
        auth,
        tool_name="restore_library_skill_version",
        origin_context_id=origin_context_id,
    )
    try:
        ref = await skill_library_files.restore_library_version(
            _edit_deps(runtime),
            actor=_edit_actor(auth),
            skill_id=skill_id,
            version=version,
            audited=audit_to(auth, RESTORED_ACTION),
        )
    except AgentEditError as err:
        raise ToolError(str(err)) from err
    return await _shown(runtime, auth, ref)


def register_skill_library_edit_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"admin"})
    async def save_library_skill_files(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        skill_id: str,
        files: dict[str, str | None],
        expected_version: str,
        content_hash: str | None = None,
        preview: str | None = None,
        origin_context_id: str | None = None,
    ) -> LibrarySkillVersion:
        """Publish text files as a library skill's next version. A file whose content is null
        keeps its bytes from ``expected_version``, the version you read; a later version
        is refused. Admin-only.

        A call without ``content_hash`` publishes nothing: it returns ``plan`` and a
        ``content_hash``. Show the plan to the person; once they agree, call again with the
        same arguments, that ``content_hash``, ``plan`` as ``preview`` and your
        ``origin_context_id``. They approve it on a card."""
        auth = await _auth(ctx)
        blocked = await is_confirmed_write(
            runtime,
            auth,
            tool="save_library_skill_files",
            content_hash=content_hash,
            origin_context_id=origin_context_id,
        )
        saved = await _save_impl(
            runtime, auth, skill_id, files, expected_version, content_hash, preview
        )
        return replace(saved, note=blocked) if blocked else saved

    @mcp.tool(tags={"admin"})
    async def restore_library_skill_version(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, skill_id: str, version: str, origin_context_id: str
    ) -> LibrarySkillVersion:
        """Republish an older library skill version as the next one."""
        return await _restore_impl(runtime, await _auth(ctx), skill_id, version, origin_context_id)


__all__ = ["register_skill_library_edit_tools"]
