"""Read the current answer for a person and place without changing settings."""

from __future__ import annotations

import uuid
from collections.abc import Collection
from contextlib import nullcontext
from dataclasses import replace
from datetime import UTC, datetime
from typing import Annotated, Literal

import typer
from anthropic import AsyncAnthropic
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import GUILD_OPTION, TENANT_OPTION
from daimon.adapters.cli.runtime import build_runtime
from daimon.adapters.cli.tenant import TenantSelector, discover_tenant, resolve_tenant_override
from daimon.core.authz import (
    Action,
    Surface,
    authorize,
    build_agent_ref,
    build_subject,
    build_turn_place,
)
from daimon.core.channel_audience import audience_mode, person_standing, requester_standing
from daimon.core.config import Settings, load_settings
from daimon.core.db import read_only_snapshot
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.dm_access import decide_dm, list_dm_agents, permits_dm, source_is_sealed
from daimon.core.dm_routing import DmChoose, DmRefused, DmStart, DmUnchecked
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.membership import MembershipResolver
from daimon.core.membership_subject import membership_refusal, resolve_subject_authority
from daimon.core.permissions import any_writers_none
from daimon.core.scope import (
    ChannelConfigRow,
    ChannelScopeRef,
    TenantConfigRow,
    TenantScopeRef,
)
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.answering import answering, resolve_asking_person
from daimon.core.stores.direct_messages import latest_conversation_for_user
from daimon.core.stores.discord_raw_facts import raw_facts_in, read_raw_facts
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.scoped_config_read import get_scope
from daimon.core.stores.thread_agent_bindings import get_binding
from daimon.core.stores.web_workspace_settings import get_settings
from daimon.core.stores.workspace_members import member_role_ids
from daimon.core.turn.admission import (
    requester_is_client,
    require_known_answer,
    require_turn_start,
    turn_start_hold,
)
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.who_answers import Answers, Place, describe_no_answer
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def all_role_cases(role_ids: Collection[str], *, everyone_id: str) -> list[tuple[str]]:
    """The server's everyone pseudo-role is never a member's preview role."""
    return [(role_id,) for role_id in sorted(role_ids) if role_id != everyone_id]


async def inspect_answer(
    *,
    tenant_id: uuid.UUID,
    sessions: async_sessionmaker[AsyncSession],
    anthropic: AsyncAnthropic,
    settings: Settings,
    deployment_agent: str | None,
    kind: Literal["room", "dm", "web", "mcp"],
    room: str | None,
    user: str | None,
    roles: tuple[str, ...],
    snapshot: AsyncSession | None = None,
    membership_resolver: MembershipResolver | None = None,
) -> str:
    """One read-only lookup through the same answering and access decisions as a turn."""
    agents = await list_agents_by_tenant(anthropic, tenant_id=tenant_id, records=sessions)
    by_name = {agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name: agent for agent in agents}
    by_id = {agent.id: name for name, agent in by_name.items()}
    async with (
        read_only_snapshot(sessions) if snapshot is None else nullcontext(snapshot)
    ) as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
        tenant = await get_scope(session, scope=TenantScopeRef(tenant_id=tenant_id))
        channel_row = (
            await get_scope(session, scope=ChannelScopeRef(tenant_id=tenant_id, channel_id=room))
            if room is not None
            else None
        )
        channel = channel_row if isinstance(channel_row, ChannelConfigRow) else None
        tenant = tenant if isinstance(tenant, TenantConfigRow) else None
        mode = await audience_mode(session, FeaturePlace(tenant_id, "discord", room))
        principal = (
            await find_platform_principal(
                session, tenant_id=tenant_id, platform="discord", external_id=user
            )
            if user is not None
            else None
        )
        foreign = principal is not None and principal.foreign_home_id is not None
        mirrored_roles = (
            await member_role_ids(session, tenant_id=tenant_id, user_id=user)
            if user is not None
            else None
        )
        standing_roles: list[tuple[str, ...]] = []
        standing_person = (
            "not_internal"
            if foreign and mode != "off"
            else await person_standing(
                session,
                tenant_id=tenant_id,
                user_id=user,
                resolver=membership_resolver,
                roles_read=standing_roles,
            )
            if user is not None and mode != "off"
            else None
        )
        requester_org = await requester_standing(
            session,
            tenant_id=tenant_id,
            user_id=user or "role-preview",
            channel_id=room,
            is_dm=kind == "dm",
            event_role_ids=roles if user is None and roles else None,
            resolver=membership_resolver,
            known=standing_person if not foreign else None,
            roles_read=standing_roles,
            mode=mode,
        )
        answer_roles = (
            roles if user is None and roles else standing_roles[0] if standing_roles else None
        )
        evidence_read = (
            await resolve_asking_person(
                session,
                tenant_id=tenant_id,
                platform="discord",
                channel_id=room,
                user_id=user or "role-preview",
                event_role_ids=answer_roles,
                mode=mode,
            )
            if user is not None or roles
            else None
        )
        person = evidence_read.person if evidence_read is not None else None
        evidence = ""
        if user is None and roles:
            evidence = "For a member with these roles. "
        elif user is not None and evidence_read is not None:
            if kind == "dm":
                evidence = "A real DM asks Discord at that moment; this is the stored record. "
            elif mirrored_roles is not None:
                evidence = "From the stored member record. "
            elif standing_roles:
                evidence = "From a live membership check. "
            else:
                evidence = "No stored record for this person: membership is not known. "
        stored_dm_preview = kind == "dm" and user is not None and membership_resolver is None
        preview_role_ids = roles if user is None else ()
        if stored_dm_preview:
            preview_role_ids = mirrored_roles or ()
        verified_membership = (
            True
            if (user is None and roles) or (stored_dm_preview and mirrored_roles is not None)
            else None
        )
        client = requester_is_client(requester_org, foreign=foreign)
        subject = build_subject(
            is_admin=False,
            client=client,
            # A role preview is a hypothetical member, never a live identity.
            platform_user_id=user or ("role-preview" if roles else None),
            role_ids=preview_role_ids,
            verified_membership=verified_membership,
        )
        if user is not None and (
            membership_resolver is not None or (kind != "dm" and policy.invoker_role_ids)
        ):
            subject, platform_admin = await resolve_subject_authority(
                sessions,
                membership_resolver,
                tenant_id=tenant_id,
                user_id=user,
                require_fresh=kind == "dm",
                session=session,
            )
            subject = replace(subject, is_admin=platform_admin and not client, client=client)
        category_id = None
        category_unresolved = kind == "room" and any_writers_none(policy, categories_only=True)
        if kind == "room" and room is not None:
            raw = await raw_facts_in(session, tenant_id)
            if raw is not None and raw.usable(datetime.now(UTC)):
                channels = {row.id: row for row in raw.facts.channels}
                room_row = channels.get(room)
                if room_row is not None and room_row.parent_id is None:
                    category_unresolved = False
                elif room_row is not None and room_row.parent_id is not None:
                    parent = channels.get(room_row.parent_id)
                    category_id = parent.id if parent is not None and parent.type == 4 else None
                    category_unresolved = parent is None or parent.type != 4
        turn_place = build_turn_place(
            channel_id=room or "",
            thread_id=None,
            category_id=category_id,
            category_unresolved=category_unresolved,
        )
        try:
            hold = turn_start_hold(
                platform="discord",
                channel_id=room or "",
                client=client,
                shared=False,
                is_dm=kind == "dm",
            )
            if (
                user is not None
                and (kind == "dm" or policy.invoker_role_ids or membership_resolver is not None)
                and subject.verified_membership is not True
            ):
                raise AdmissionDenied(reason=membership_refusal(subject))
            require_turn_start(policy, subject, turn_place, hold)
        except AdmissionDenied as exc:
            live_check = (
                " A live check decides at send time." if kind == "dm" and user is not None else ""
            )
            return f"{evidence}Turn refused: {exc.reason}.{live_check}"
        web_settings = await get_settings(session, tenant_id=tenant_id) if kind == "web" else None
        if (
            web_settings is not None
            and web_settings.default_agent is not None
            and web_settings.default_agent not in by_id
        ):
            return f"{evidence}The configured web agent is not available."
        if kind == "dm":
            agents = await list_dm_agents(
                session, tenant_id=tenant_id, anthropic=anthropic, records=sessions
            )
            decision = await decide_dm(
                session,
                settings,
                policy,
                tenant_id=tenant_id,
                platform="discord",
                agents=agents,
                subject=subject,
                account_id=None if principal is None else principal.account_id,
            )
            route = decision.route
            if isinstance(route, DmStart):
                new_dm = f'New DM: agent "{route.agent}" answers.'
            elif isinstance(route, DmChoose):
                new_dm = "New DM: choose an agent."
            elif isinstance(route, DmUnchecked):
                new_dm = "New DM: a live check decides."
            else:
                assert isinstance(route, DmRefused)
                new_dm = f"New DM refused: {route.reason}."
            if user is None:
                return f"{evidence}{new_dm} No saved choice was used."
            conversation = await latest_conversation_for_user(
                session, tenant_id=tenant_id, platform="discord", external_user_id=user
            )
            if conversation is None:
                return f"{evidence}{new_dm}"
            binding = await get_binding(
                session,
                tenant_id=tenant_id,
                platform="discord",
                parent_channel_id=conversation.channel_id,
                thread_id=conversation.scope_id,
            )
            if binding is None or binding.deleted:
                existing_dm = "Existing DM: its bound agent is unavailable."
            else:
                bound = next(
                    (
                        agent
                        for agent in agents
                        if agent.ma_agent_id == binding.responder_ma_agent_id
                    ),
                    None,
                )
                if bound is None:
                    existing_dm = "Existing DM: its bound agent is unavailable."
                else:
                    sealed = source_is_sealed(policy, conversation)
                    allowed = await permits_dm(
                        session,
                        settings,
                        policy,
                        tenant_id=tenant_id,
                        platform="discord",
                        agent=bound,
                        subject=subject,
                        groups=frozenset(subject.role_ids)
                        if subject.verified_membership is True
                        else None,
                        admin_exempt=not conversation.is_cold,
                    )
                    if sealed or not allowed:
                        existing_dm = "Existing DM: access refused."
                    else:
                        existing_dm = f'Existing DM: agent "{bound.name}" answers.'
            live_check = " A live check decides at send time." if stored_dm_preview else ""
            return f"{evidence}{new_dm} {existing_dm}{live_check}"
        answer = await answering(
            session,
            tenant_id=tenant_id,
            place=Place(kind, "discord" if kind in {"room", "dm"} else kind, room),
            person=person,
            channel=channel,
            workspace=tenant,
            dm_agent=None,
            web_agent=(
                by_id.get(web_settings.default_agent)
                if web_settings and web_settings.default_agent
                else None
            ),
            deployment_agent=deployment_agent,
        )
        if not isinstance(answer, Answers):
            try:
                require_known_answer(answer.reason)
            except AdmissionDenied as exc:
                return f"{evidence}Turn refused: {exc.reason}."
            return f"{evidence}{describe_no_answer(answer)}"
        chosen = by_name.get(answer.agent_name)
        if chosen is None:
            return f'{evidence}Row {answer.row}: agent "{answer.agent_name}" is not available.'
        surface = {
            "room": Surface.CHANNEL,
            "web": Surface.WEB,
            "mcp": Surface.HUB,
        }[kind]
        place = turn_place if room else None
        decision = authorize(
            policy,
            subject=subject,
            action=Action.RUN_AGENT,
            surface=surface,
            agent=build_agent_ref(answer.agent_name, chosen.metadata),
            place=place,
            answers_here=True,
        )
        if not decision:
            return (
                f'{evidence}Row {answer.row}: agent "{answer.agent_name}" answers; '
                f"refused: {decision.reason}."
            )
        return f'{evidence}Row {answer.row}: agent "{answer.agent_name}" answers.'


def who_answers_command(
    ctx: typer.Context,
    room: Annotated[str | None, typer.Option("--room", help="Room id to check.")] = None,
    dm: Annotated[bool, typer.Option("--dm", help="Check a Discord DM.")] = False,
    web: Annotated[bool, typer.Option("--web", help="Check web chat.")] = False,
    mcp: Annotated[bool, typer.Option("--mcp", help="Check an MCP connection.")] = False,
    user: Annotated[str | None, typer.Option("--user", help="Discord user id to check.")] = None,
    role: Annotated[
        list[str] | None, typer.Option("--role", help="Role id to check; repeat for more roles.")
    ] = None,
    all_roles: Annotated[
        bool, typer.Option("--all-roles", help="Check each recorded server role.")
    ] = False,
    tenant: Annotated[str | None, TENANT_OPTION] = None,
    guild: Annotated[str | None, GUILD_OPTION] = None,
) -> None:
    """Show which agent answers here and whether this person can call it."""
    if sum((room is not None, dm, web, mcp)) != 1:
        raise typer.BadParameter("Choose one of --room, --dm, --web or --mcp.")
    if all_roles and (user is not None or role):
        raise typer.BadParameter("--all-roles cannot be combined with --user or --role.")
    if user is not None and role:
        raise typer.BadParameter("--user cannot be combined with --role.")
    if not all_roles and user is None and not role:
        raise typer.BadParameter("Choose --user, --role or --all-roles.")
    console = Console(emoji=False, highlight=False, soft_wrap=True)

    async def run() -> None:
        settings = load_settings()
        async with build_runtime(settings, role="migrate") as rt:
            async with rt.sessionmaker() as session:
                selector = (
                    TenantSelector(tenant_id=tenant, guild_id=guild) if tenant or guild else ctx.obj
                )
                tenant_id = await discover_tenant(
                    session, override=await resolve_tenant_override(session, selector)
                )
            kind = "room" if room is not None else "dm" if dm else "web" if web else "mcp"
            role_cases = [tuple(role or ())]
            if all_roles:
                raw = await read_raw_facts(rt.sessionmaker, tenant_id=tenant_id)
                if raw is None or not raw.usable(datetime.now(UTC)):
                    raise typer.BadParameter(
                        "Current server roles are unavailable for this workspace."
                    )
                role_cases = all_role_cases(raw.facts.roles, everyone_id=raw.facts.guild_id)
            async with read_only_snapshot(rt.sessionmaker) as snapshot:
                for case in role_cases:
                    result = await inspect_answer(
                        tenant_id=tenant_id,
                        sessions=rt.sessionmaker,
                        anthropic=rt.anthropic,
                        settings=settings,
                        deployment_agent=rt.deployment_default.agent_name,
                        kind=kind,
                        room=room,
                        user=user,
                        roles=case,
                        snapshot=snapshot,
                    )
                    label = f"Role {case[0]}: " if all_roles else ""
                    console.print(label + result)

    run_cli(run(), console=console)
