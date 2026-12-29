"""daimon agents … sub-app."""

from __future__ import annotations

import json
import uuid
from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import Annotated, Final, Literal, cast, get_args

import click
import typer
from daimon.adapters.cli.commands.channels import agent_rule_app
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import (
    GUILD_OPTION,
    JSON_OPTION,
    TENANT_OPTION,
    YES_OPTION,
    move_tenant,
)
from daimon.adapters.cli.output import emit_rows
from daimon.adapters.cli.prompt import confirm_or_abort
from daimon.adapters.cli.runtime import (
    CLI_AUTHORIZATION_ID,
    FACE_WAIT_S,
    CliRuntime,
    build_runtime,
    cli_principal_id,
    request_resource_host,
)
from daimon.adapters.cli.tenant import (
    TenantSelector,
    discover_tenant,
    resolve_tenant_display,
    resolve_tenant_override,
)
from daimon.core import channel_backend
from daimon.core.agent_convert import (
    convert_agent_to_anthropic,
    convert_agent_to_daimon,
    move_receipt,
)
from daimon.core.agent_fork import copy_agent
from daimon.core.agent_identity import ensure_agent_face
from daimon.core.agent_lifecycle import (
    AgentDiscardFailedError,
    agent_creation,
    archive_agent_and_cleanup,
)
from daimon.core.agent_rename import AgentRenamePlan, rename_user_agent
from daimon.core.agent_servers import server_url
from daimon.core.authz import Subject
from daimon.core.backend_check import (
    CheckContext,
    CheckItem,
    accepted_items,
    check_backend,
    check_blocks,
    signed_pack_facts,
)
from daimon.core.channel_settings import connection_urls, rule_counts
from daimon.core.config import SignedIdentityServer, load_settings, load_turn_settings
from daimon.core.defaults.ma_index import (
    find_agent_by_daimon_tag,
    find_agents_by_daimon_tag,
    list_agents_by_tenant,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_NAME,
)
from daimon.core.defaults.owned import AgentNameTaken, owned_scope
from daimon.core.defaults.provisioning import derive_guild_account_uuid
from daimon.core.defaults.reconcile_agents import reconcile_agent
from daimon.core.defaults.report import Action
from daimon.core.errors import SpecError, StoreError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.model_presets import resolve_model
from daimon.core.models_catalog import is_priced_claude_model, priced_claude_ids
from daimon.core.mux_backend import resource_scope
from daimon.core.reader_agent import refuse_reader_name_in_tenant
from daimon.core.specs import (
    IGNORED_ALWAYS_ASK_NOTICE,
    AgentSpec,
    ignored_always_ask,
    load_agent_spec,
)
from daimon.core.stores import agent_tool_rules as tool_rules_store
from daimon.core.stores.agent_google_binding import upsert_agent_google_binding
from daimon.core.stores.domain import BackendAgent, CompatibilityPreview, HostRule
from daimon.core.stores.identity import find_cli_principal, get_or_create_cli_principal
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.notices import conversations_follow_line
from mux.contracts.config import DEFAULT_BACKEND
from mux.contracts.ids import ModelRef, Provider
from mux.contracts.resources import AgentSpec as NativeAgentSpec
from mux.profiles import DAIMON_RECORD_PROVIDERS, offered_models, open_models
from mux.profiles.selfhosted import LOOP
from pydantic import BaseModel, TypeAdapter, ValidationError
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession
from typer.core import TyperGroup


class AgentCommands(TyperGroup):
    """Discover optional commands only when the agent group is used."""

    def _prune_disabled(self) -> None:
        if not channel_backend.backend_selection_enabled(load_turn_settings()):
            self.commands.pop("backend", None)

    def list_commands(self, ctx: click.Context) -> list[str]:
        self._prune_disabled()
        return super().list_commands(ctx)

    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        """`--tenant`/`--guild` after the subcommand too, as the group's own option."""
        return super().parse_args(ctx, move_tenant(args, front=True))

    def resolve_command(
        self, ctx: click.Context, args: list[str]
    ) -> tuple[str | None, click.Command | None, list[str]]:
        self._prune_disabled()
        return super().resolve_command(ctx, args)


agents_app = typer.Typer(
    help="Agents: create, list, get, update, archive, fork, rule.", cls=AgentCommands
)
agents_app.add_typer(agent_rule_app, name="rule")
backend_app = typer.Typer(help="Set or clear an agent's model backend.")
agents_app.add_typer(backend_app, name="backend")
owner_app = typer.Typer(help="Show, set or clear an agent's owner.")
agents_app.add_typer(owner_app, name="owner")
tool_rules_app = typer.Typer(help="List, set or clear an agent's MCP tool rules.")
agents_app.add_typer(tool_rules_app, name="tool-rules")


async def _tool_rule_target(
    rt: CliRuntime, selector: TenantSelector | None, name: str, tool_key: str | None = None
):  # type: ignore[no-untyped-def]
    async with rt.sessionmaker() as session, session.begin():
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        principal = await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
    agent = await find_agent_by_daimon_tag(
        rt.anthropic, tenant_id=tenant_id, name=name, records=rt.sessionmaker
    )
    if agent is None:
        raise StoreError(f"no agent named {name!r} in this workspace")
    url = None
    if tool_key is not None:
        server, sep, tool = tool_key.partition("/")
        if not sep or not server or not tool or "/" in tool:
            raise StoreError("tool_key must be exactly server/tool")
        async with rt.sessionmaker() as session:
            url = await server_url(session, tenant_id=tenant_id, agent=agent, name=server)
        if url is None:
            raise StoreError(f"no connection here is named {server!r}")
    return tenant_id, agent, url, str(principal.id)


def _rules_on(rt: CliRuntime) -> bool:
    return rt.settings.tool_safety.enabled and rt.settings.tool_safety.agent_rules


@tool_rules_app.command("list")
def tool_rules_list_command(
    ctx: typer.Context,
    agent_name: str,
    as_json: Annotated[bool, JSON_OPTION] = False,
    channel: Annotated[str | None, typer.Option("--channel", help="Parent channel id.")] = None,
) -> None:
    """List one agent's MCP tool rules."""
    console = Console(highlight=False)

    async def _run() -> None:
        async with build_runtime(load_settings()) as rt:
            tenant_id, agent, _, _ = await _tool_rule_target(rt, ctx.obj, agent_name)
            async with rt.sessionmaker() as session:
                rows = await tool_rules_store.list_rules(
                    session, tenant_id=tenant_id, agent_id=agent.id, channel_id=channel
                )
                urls = await connection_urls(session, tenant_id=tenant_id)
            idle = [
                row
                for row in rows
                if not rule_counts(urls, row.server_url, tool_safety=_rules_on(rt))
            ]
            emit_rows(
                console,
                rows,
                columns=("tool_key", "channel_id", "rule", "scope", "server_url", "revision"),
                as_json=as_json,
            )
            if idle:
                console.print(
                    "Agent tool rules are inactive until "
                    "DAIMON_TOOL_SAFETY__AGENT_RULES is enabled."
                )

    run_cli(_run(), console=console)


@tool_rules_app.command("set")
def tool_rules_set_command(
    ctx: typer.Context,
    agent_name: str,
    tool_key: str,
    rule: tool_rules_store.Rule,
    scope: tool_rules_store.Scope = "chat",
    channel: Annotated[str | None, typer.Option("--channel", help="Parent channel id.")] = None,
) -> None:
    """Set one agent's rule for exactly server/tool."""
    console = Console(highlight=False)

    async def _run() -> None:
        async with build_runtime(load_settings()) as rt:
            tenant_id, agent, url, actor = await _tool_rule_target(
                rt, ctx.obj, agent_name, tool_key
            )
            assert url is not None
            async with rt.sessionmaker.begin() as session:
                row = await tool_rules_store.set_rule(
                    session,
                    tenant_id=tenant_id,
                    agent_id=agent.id,
                    agent_name=agent.name,
                    tool_key=tool_key,
                    channel_id=channel,
                    server_url=url,
                    rule=rule,
                    scope=scope,
                    set_by=actor,
                    actor=Subject(is_admin=True, operator=True),
                )
                counts = rule_counts(
                    await connection_urls(session, tenant_id=tenant_id),
                    url,
                    tool_safety=_rules_on(rt),
                )
            console.print(
                f"{agent_name} {tool_key} channel={channel or 'all'}: "
                f"{row.rule} ({row.scope}), revision {row.revision}"
            )
            if not counts:
                console.print("Inactive until DAIMON_TOOL_SAFETY__AGENT_RULES is enabled.")

    run_cli(_run(), console=console)


@tool_rules_app.command("clear")
def tool_rules_clear_command(
    ctx: typer.Context,
    agent_name: str,
    tool_key: str,
    channel: Annotated[str | None, typer.Option("--channel", help="Parent channel id.")] = None,
) -> None:
    """Clear one agent's rule while preserving its revision history."""
    console = Console(highlight=False)

    async def _run() -> None:
        async with build_runtime(load_settings()) as rt:
            tenant_id, agent, url, actor = await _tool_rule_target(rt, ctx.obj, agent_name)
            async with rt.sessionmaker.begin() as session:
                existing = await tool_rules_store.get_rule(
                    session,
                    tenant_id=tenant_id,
                    agent_id=agent.id,
                    tool_key=tool_key,
                    channel_id=channel,
                )
                if existing is not None:
                    url = existing.server_url
                else:
                    server, sep, tool = tool_key.partition("/")
                    if not sep or not server or not tool or "/" in tool:
                        raise StoreError("tool_key must be exactly server/tool")
                    url = next((s.url for s in agent.mcp_servers if s.name == server), None)
                if url is None:
                    raise StoreError("no stored rule or attached MCP server for that tool")
                row = await tool_rules_store.clear_rule(
                    session,
                    tenant_id=tenant_id,
                    agent_id=agent.id,
                    agent_name=agent.name,
                    tool_key=tool_key,
                    channel_id=channel,
                    server_url=url,
                    set_by=actor,
                    actor=Subject(is_admin=True, operator=True),
                )
            console.print(
                f"{agent_name} {tool_key} channel={channel or 'all'}: cleared, "
                f"revision {row.revision}"
            )

    run_cli(_run(), console=console)


@agents_app.callback()
def agents_callback(
    ctx: typer.Context,
    tenant: Annotated[str | None, TENANT_OPTION] = None,
    guild: Annotated[str | None, GUILD_OPTION] = None,
) -> None:
    ctx.obj = TenantSelector(tenant_id=tenant, guild_id=guild)


_CREATE_FIELDS: Final = frozenset(
    {
        "name",
        "model",
        "description",
        "system",
        "tools",
        "mcp_servers",
        "skills",
        "metadata",
    }
)


@agents_app.command("list")
def agents_list_command(
    ctx: typer.Context,
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)
    selector = ctx.obj

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await agents_list(rt=rt, console=console, as_json=as_json, selector=selector)

    run_cli(_with_defaults(), console=console)


async def agents_list(
    *, rt: CliRuntime, console: Console, as_json: bool, selector: TenantSelector | None = None
) -> None:
    async with rt.sessionmaker() as session, session.begin():
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
    # Session closed. MA calls below.
    rows = await list_agents_by_tenant(rt.anthropic, tenant_id=tenant_id, records=rt.sessionmaker)
    emit_rows(
        console,
        rows,
        columns=("name", "id", "description", "created_at"),
        as_json=as_json,
    )


@agents_app.command("get")
def agents_get_command(
    ctx: typer.Context,
    name: str,
    as_json: Annotated[bool, JSON_OPTION] = False,
    include_archived: Annotated[
        bool,
        typer.Option(
            "--include-archived",
            help="Include archived agents when looking up by name.",
        ),
    ] = False,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)
    selector = ctx.obj

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await agents_get(
                rt=rt,
                console=console,
                name=name,
                as_json=as_json,
                include_archived=include_archived,
                selector=selector,
            )

    run_cli(_with_defaults(), console=console)


async def agents_get(
    *,
    rt: CliRuntime,
    console: Console,
    name: str,
    as_json: bool,
    include_archived: bool = False,
    selector: TenantSelector | None = None,
) -> None:
    async with rt.sessionmaker() as session, session.begin():
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
    # Session closed. MA calls below.
    hosted = await _hosted_agent(rt, tenant_id=tenant_id, name=name)
    if hosted is not None:
        emit_rows(
            console, [hosted], columns=("name", "id", "description", "created_at"), as_json=as_json
        )
        return
    agent = await find_agent_by_daimon_tag(
        rt.anthropic,
        tenant_id=tenant_id,
        name=name,
        include_archived=include_archived,
        records=rt.sessionmaker,
    )
    if agent is None:
        raise StoreError(f"no agent named {name!r} in your account or system defaults.")
    emit_rows(
        console,
        [agent],
        columns=("name", "id", "description", "created_at"),
        as_json=as_json,
    )


class _HostedAgentRow(BaseModel):
    """An OpenAI agent read back from its provider, as `agents get` reports it."""

    name: str
    id: str
    description: str | None
    created_at: datetime
    model: str
    skills: tuple[str, ...]


async def _hosted_agent(
    rt: CliRuntime, *, tenant_id: uuid.UUID, name: str
) -> _HostedAgentRow | None:
    """The named agent from the OpenAI catalog, read back from the provider, or None.

    Only with the operator capability (`rt.resource_hosts`), and only for a
    tenant the operator's deployment manifest authorizes in the factory's
    workspace: any other tenant keeps the existing path without the catalog
    being opened. Under each authorized account the neutral catalog is read
    fresh, and a host is requested only when an active agent has that name.
    The readback retrieves the provider's agent and refuses one that differs
    from the catalog row.
    """
    from mux.profiles import INLINE_REUSE, PERSISTENT_WORKSPACE

    if rt.gemini_resource_hosts is not None:
        from daimon.adapters.cli.runtime import ResourceHostMismatch, request_gemini_resource_host
        from daimon.core.channel_backend import channel_ref, current_backend

        selected_grants = [g for g in rt.gemini_resource_grants if g.tenant_id == tenant_id]
        for grant in selected_grants:
            async with rt.sessionmaker() as session:
                selected = await current_backend(
                    session, channel_ref(tenant_id, grant.platform, grant.channel_id)
                )
            if selected is None or selected.profile != INLINE_REUSE.profile_id:
                continue
            if selected.digest != grant.config_digest:
                raise ResourceHostMismatch("Gemini resource grant is stale")
            host = request_gemini_resource_host(rt, grant)
            view = await host.find(name)
            if view is None:
                continue
            fresh = await host.read(view.revision.catalog_id)
            spec = fresh.agent.spec
            return _HostedAgentRow(
                name=name,
                id=fresh.agent.ref.id,
                description=spec.description,
                created_at=fresh.agent.created_at,
                model=spec.model.id,
                skills=tuple(skill.id for skill in spec.skills or ()),
            )
    factory = rt.resource_hosts
    if factory is None:
        return None
    from daimon.core.turn.runtimes import authorized_channel_deployments

    accounts = sorted(
        {
            deployment.account_id
            for deployment in authorized_channel_deployments(
                PERSISTENT_WORKSPACE.profile_id, str(tenant_id)
            )
            if deployment.project == factory.account_scope_id
        }
    )
    if not accounts:
        return None
    from daimon.core.stores.neutral_catalog import PostgresNeutralCatalog
    from mux.contracts.ids import Scope

    catalog = PostgresNeutralCatalog(
        rt.sessionmaker,
        provider=PERSISTENT_WORKSPACE.provider,
        account_scope_id=factory.account_scope_id,
    )
    for account in accounts:
        scope = Scope(
            tenant_id=str(tenant_id),
            account_id=account,
            principal_id=cli_principal_id(rt),
            authorization_id=CLI_AUTHORIZATION_ID,
        )
        named = [
            row
            for row in await catalog.list_agents(scope)
            if row.agent.lifecycle == "active"
            and (row.agent.spec.metadata or {}).get(MA_METADATA_KEY_NAME, row.agent.spec.name)
            == name
        ]
        if not named:
            continue
        # Refuses, rather than falls back, if the host is for any other scope.
        host = request_resource_host(
            rt,
            tenant_id=tenant_id,
            account_id=uuid.UUID(account),
            workspace=factory.account_scope_id,
            operation_key=f"cli-agent-get:{uuid.uuid4()}",
        )
        view = await host.find(name)
        if view is None:
            return None
        fresh = await host.read(view.revision.catalog_id)
        spec = fresh.agent.spec
        return _HostedAgentRow(
            name=name,
            id=fresh.agent.ref.id,
            description=spec.description,
            created_at=fresh.agent.created_at,
            model=spec.model.id,
            skills=tuple(skill.id for skill in spec.skills or ()),
        )
    return None


class _GoogleBindingRow(BaseModel):
    """Report row for bind-google output."""

    agent_name: str
    email: str
    scopes: tuple[str, ...]


@agents_app.command("bind-google")
def agents_bind_google_command(
    ctx: typer.Context,
    name: str,
    email: str,
    scopes: Annotated[
        list[str],
        typer.Option("--scopes", help="Google OAuth scope. Repeat for multiple scopes."),
    ],
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)
    selector = ctx.obj

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await agents_bind_google(
                rt=rt,
                console=console,
                name=name,
                email=email,
                scopes=scopes,
                as_json=as_json,
                selector=selector,
            )

    run_cli(_with_defaults(), console=console)


async def agents_bind_google(
    *,
    rt: CliRuntime,
    console: Console,
    name: str,
    email: str,
    scopes: list[str],
    as_json: bool,
    selector: TenantSelector | None = None,
) -> None:
    if len(scopes) == 0:
        raise StoreError("one or more --scopes is required to bind a Google identity.")

    async with rt.sessionmaker() as session, session.begin():
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
    # Session closed. MA calls below.
    agent = await find_agent_by_daimon_tag(
        rt.anthropic, tenant_id=tenant_id, name=name, records=rt.sessionmaker
    )
    if agent is None:
        raise StoreError(f"no agent named {name!r} in your account or system defaults.")

    # The agent_google_binding primary key is agent_id alone (no tenant_id
    # column), so the uuid must be derived tenant-scoped rather than taken
    # from the MA id directly — otherwise one tenant could bind a uuid that
    # belongs to another tenant's agent.
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(agent.id))

    async with rt.sessionmaker() as session, session.begin():
        binding = await upsert_agent_google_binding(
            session, agent_id=agent_id, email=email, scopes=scopes
        )

    emit_rows(
        console,
        [_GoogleBindingRow(agent_name=name, email=binding.email, scopes=binding.scopes)],
        columns=("agent_name", "email", "scopes"),
        as_json=as_json,
    )


MODEL_OPTION = typer.Option(
    "--model", help="provider:id, or a Claude id; overrides the file's model."
)
#: Older scripts pass it; a switch applies at once, so it is ignored.
IGNORED_ACCEPT_DROPS = typer.Option("--accept-drops", hidden=True)


def parse_model_flag(value: str) -> ModelRef:
    """`--model`: `provider:id`, or a bare Claude id."""
    provider, sep, model_id = value.strip().partition(":")
    try:
        ref = ModelRef.model_validate(
            {"provider": provider if sep else DEFAULT_BACKEND, "id": model_id if sep else provider}
        )
    except ValidationError as exc:
        raise typer.BadParameter("--model takes provider:id, like openai:gpt-6-luna.") from exc
    if ref.provider == DEFAULT_BACKEND and not is_priced_claude_model(ref.id):
        raise typer.BadParameter(f"--model must be one of: {', '.join(priced_claude_ids())}.")
    return ref


async def _apply_model_flag(
    *,
    rt: CliRuntime,
    console: Console,
    name: str,
    model: ModelRef | None,
    yes: bool,
    selector: TenantSelector | None,
) -> None:
    """Another provider's `--model` is its backend setting, after the record is written."""
    if model is None or model.provider == DEFAULT_BACKEND:
        return
    await agents_backend_change(
        rt=rt,
        console=console,
        name=name,
        backend=model.provider,
        yes=yes,
        as_json=False,
        selector=selector,
        model=model.id,
    )


@agents_app.command("create")
def agents_create_command(
    ctx: typer.Context,
    path: Path,
    model: Annotated[str | None, MODEL_OPTION] = None,
    yes: Annotated[bool, YES_OPTION] = False,
    _accept_drops: Annotated[str | None, IGNORED_ACCEPT_DROPS] = None,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)
    selector = ctx.obj
    picked = parse_model_flag(model) if model is not None else None

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await agents_create(
                rt=rt,
                console=console,
                path=path,
                selector=selector,
                model=picked,
                yes=yes,
            )

    run_cli(_with_defaults(), console=console)


def _tell_ignored_always_ask(console: Console, spec: AgentSpec) -> None:
    """Say so when the file asks for approval at a toolset: Daimon does not use that setting."""
    if toolsets := ignored_always_ask(spec):
        console.print(IGNORED_ALWAYS_ASK_NOTICE.format(toolsets=", ".join(toolsets)))


async def agents_create(
    *,
    rt: CliRuntime,
    console: Console,
    path: Path,
    selector: TenantSelector | None = None,
    model: ModelRef | None = None,
    yes: bool = False,
) -> None:
    spec = load_agent_spec(path)
    _tell_ignored_always_ask(console, spec)
    if model is not None and model.provider == DEFAULT_BACKEND:
        spec.model = resolve_model(model.id)
    async with rt.sessionmaker() as session, session.begin():
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
    taken_message = (
        f"agent {spec.name!r} already exists in this server — pick a different name, "
        "or use 'daimon agents update' to modify it."
    )
    account_id = derive_guild_account_uuid(tenant_id)
    async with agent_creation(
        rt.anthropic,
        rt.sessionmaker,
        tenant_id=tenant_id,
        name=spec.name,
        scope=owned_scope(tenant_id, account_id),
        discard_error=lambda: AgentDiscardFailedError(spec.name),
    ) as (creation, records):
        matches = await find_agents_by_daimon_tag(
            rt.anthropic, tenant_id=tenant_id, name=spec.name, records=records
        )
        if matches:
            raise StoreError(taken_message)
        await refuse_reader_name_in_tenant(
            rt.anthropic, tenant_id=tenant_id, name=spec.name, records=records
        )
        public_url = (
            str(rt.settings.mcp.public_url) if rt.settings.mcp.public_url is not None else None
        )
        # Route through reconcile_agent so the daimon-mcp server + its mcp_toolset are
        # merged into the payload, credential guidance is applied, and spec_hash is
        # stamped. managed=False keeps user-owned agents out of the defaults-apply sweep.
        # account_id: use the guild account so the panel can edit CLI-created agents.
        try:
            outcome = await reconcile_agent(
                rt.anthropic,
                spec,
                tenant_id=tenant_id,
                dry_run=False,
                account_id=account_id,
                public_url=public_url,
                settings=rt.settings,
                managed=False,
                sessions=records,
                create_only=True,
                on_provider_create=creation.remember,
            )
        except AgentNameTaken as exc:
            raise StoreError(taken_message) from exc
        if (
            outcome.action == Action.CREATED
            and outcome.anthropic_id is not None
            and creation.agent_id is None
        ):
            # Local writes roll back together. Remember the ID for a lost commit reply.
            creation.remember(outcome.anthropic_id)
    await ensure_agent_face(
        rt.sessionmaker,
        tenant_id=tenant_id,
        agent_name=spec.name,
        metadata=None,  # managed=False above: only the default name can make it built-in
        default_agent_name=rt.deployment_default.agent_name,
        timeout_s=FACE_WAIT_S,
    )
    console.print(f"[green]✓ created agent {spec.name!r}[/green]")
    try:
        await _apply_model_flag(
            rt=rt,
            console=console,
            name=spec.name,
            model=model,
            yes=yes,
            selector=selector,
        )
    except (typer.Abort, typer.Exit):
        raise  # Declining the separate backend switch leaves the agent as created.
    except Exception as exc:
        raise StoreError(
            f"Agent {spec.name!r} was created. Its model backend change failed. {exc}"
        ) from exc


@agents_app.command("update")
def agents_update_command(
    ctx: typer.Context,
    name: str,
    path: Path,
    model: Annotated[str | None, MODEL_OPTION] = None,
    yes: Annotated[bool, YES_OPTION] = False,
    _accept_drops: Annotated[str | None, IGNORED_ACCEPT_DROPS] = None,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)
    selector = ctx.obj
    picked = parse_model_flag(model) if model is not None else None

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await agents_update(
                rt=rt,
                console=console,
                name=name,
                path=path,
                selector=selector,
                model=picked,
                yes=yes,
            )

    run_cli(_with_defaults(), console=console)


async def agents_update(
    *,
    rt: CliRuntime,
    console: Console,
    name: str,
    path: Path,
    selector: TenantSelector | None = None,
    model: ModelRef | None = None,
    yes: bool = False,
) -> None:
    spec = load_agent_spec(path)
    _tell_ignored_always_ask(console, spec)
    if spec.name != name:
        raise SpecError(
            f"cannot rename {name!r} -> {spec.name!r} via update; agent names are identity. "
            "Use `daimon agents rename` to rename it, or fork under the new name."
        )
    if model is not None and model.provider == DEFAULT_BACKEND:
        spec.model = resolve_model(model.id)
    async with rt.sessionmaker() as session, session.begin():
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
    # Session closed. MA calls below.
    agent = await find_agent_by_daimon_tag(
        rt.anthropic, tenant_id=tenant_id, name=name, records=rt.sessionmaker
    )
    if agent is None:
        raise StoreError(f"no agent named {name!r} in your account.")
    found_name = agent.metadata.get(MA_METADATA_KEY_NAME)
    if found_name != name:
        # The lookup can answer `daimon` with the seeded agent renamed to `default`;
        # reconciling under the old name would create a second agent beside it.
        raise StoreError(f"agent {name!r} is now named {found_name!r}; update it under that name.")
    public_url = str(rt.settings.mcp.public_url) if rt.settings.mcp.public_url is not None else None
    # Route through reconcile_agent so the daimon-mcp server + its mcp_toolset are
    # re-merged into the payload. MA's update is a per-field partial merge: a raw
    # `tools` array would drop the inherited mcp_toolset while preserving the
    # mcp_servers entry, leaving a server with no toolset referencing it -> 400.
    # managed=False keeps user-owned agents out of the defaults-apply sweep.
    # account_id: reconcile rebuilds the full metadata dict on every update, so
    # the guild account must be re-stamped here — passing the personal CLI
    # principal would silently flip guild-owned agents to personal ownership.
    await reconcile_agent(
        rt.anthropic,
        spec,
        tenant_id=tenant_id,
        dry_run=False,
        account_id=derive_guild_account_uuid(tenant_id),
        public_url=public_url,
        settings=rt.settings,
        managed=False,
        references=rt.sessionmaker,
        sessions=rt.sessionmaker,
    )
    console.print(f"[green]✓ updated agent {spec.name!r}[/green]")
    await _apply_model_flag(
        rt=rt,
        console=console,
        name=name,
        model=model,
        yes=yes,
        selector=selector,
    )


@agents_app.command("rename")
def agents_rename_command(
    ctx: typer.Context,
    old: str,
    new: str,
    tenant: Annotated[str | None, TENANT_OPTION] = None,
    guild: Annotated[str | None, GUILD_OPTION] = None,
    replace_seeded: Annotated[
        bool,
        typer.Option(
            "--replace-seeded",
            help="Retire the built-in agent that holds NEW in this tenant, then take its name.",
        ),
    ] = False,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Show what would change; write nothing.")
    ] = False,
    yes: Annotated[bool, YES_OPTION] = False,
) -> None:
    """Rename a tenant's own agent OLD to NEW, keeping its id.

    The agent keeps its id, so its stored MCP credentials, memory and sessions
    stay. Every live name reference moves with it: channel and tenant defaults,
    rules, routines, bindings, avatars, access-policy rules, and the provider
    agent's name with its report readers. History and audit rows keep the old
    name. Refuses when OLD is missing or built-in, or when NEW is held by one
    of the tenant's own agents.

    `--replace-seeded` is for a tenant that wants its own agent under a built-in
    name, such as `default`: the seeded agent and its readers are renamed to
    `NEW-seeded-retired-<date>` and archived, only in this tenant, and later
    `defaults apply` runs leave the renamed agent alone. The scope rows that
    named the seeded agent now name the renamed one. Use `--dry-run` first.

    Select the tenant with `--tenant` or `--guild` (also accepted before `rename`).
    """
    settings = load_settings()
    console = Console(highlight=False)
    selector = TenantSelector(tenant_id=tenant, guild_id=guild) if tenant or guild else ctx.obj

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await agents_rename(
                rt=rt,
                console=console,
                old=old,
                new=new,
                selector=selector,
                replace_seeded=replace_seeded,
                dry_run=dry_run,
                yes=yes,
            )

    run_cli(_with_defaults(), console=console)


def _print_rename_plan(console: Console, plan: AgentRenamePlan, *, tenant_label: str) -> None:

    def out(line: str) -> None:
        console.print(line, markup=False)

    out(f"Tenant: {tenant_label}")
    out(f"Rename {plan.old!r} -> {plan.new!r}; agent id {plan.agent.id} stays.")
    for agent in plan.readers:
        out(f"  provider reader {agent.id} moves with it")
    if plan.retired_name is not None:
        out(f"Retire the built-in {plan.new!r} as {plan.retired_name!r}, then archive it:")
        for agent in plan.seeded:
            out(f"  provider agent {agent.id} ({agent.name})")
        for agent in plan.seeded_readers:
            out(f"  its reader {agent.id} ({agent.name}) is renamed and kept, not archived")
    moved = {label: n for label, n in plan.references.items() if n}
    out(f"Database rows to move: {sum(moved.values())}")
    for label, count in moved.items():
        out(f"  {label}: {count}")
    if plan.policy_keys:
        out(f"Access policy keys to move: {', '.join(plan.policy_keys)}")
    if plan.relay_servers_configured == 0:
        out(
            "No signed-identity server is configured in this process, so no server agent list "
            "was checked. Run this where DAIMON_MCP_IDENTITY__SERVERS is set."
        )
    else:
        out(
            f"Checked the agent lists of {plan.relay_lists_checked} of "
            f"{plan.relay_servers_configured} configured servers (the others list no agents or "
            "serve other workspaces)."
        )


async def agents_rename(
    *,
    rt: CliRuntime,
    console: Console,
    old: str,
    new: str,
    selector: TenantSelector | None = None,
    replace_seeded: bool = False,
    dry_run: bool = False,
    yes: bool = False,
) -> None:
    """Plan and run `daimon.core.agent_rename.rename_user_agent` for the selected tenant."""
    async with rt.sessionmaker() as session, session.begin():
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        tenant_label = await resolve_tenant_display(session, tenant_id)
    preview = await rename_user_agent(
        rt.anthropic,
        rt.sessionmaker,
        tenant_id=tenant_id,
        old=old,
        new=new,
        replace_seeded=replace_seeded,
        relay_servers=rt.settings.mcp_identity.ordinary_servers,
        dry_run=True,
    )
    _print_rename_plan(console, preview.plan, tenant_label=tenant_label)
    if dry_run:
        console.print("Dry run: nothing was written.", markup=False)
        return
    confirm_or_abort(console, f"rename {old!r} -> {new!r} in {tenant_label}?", yes=yes)
    result = await rename_user_agent(
        rt.anthropic,
        rt.sessionmaker,
        tenant_id=tenant_id,
        old=old,
        new=new,
        replace_seeded=replace_seeded,
        relay_servers=rt.settings.mcp_identity.ordinary_servers,
    )
    console.print(f"[green]✓ renamed agent {old!r} -> {new!r}[/green]")
    if result.unarchived:
        console.print(
            "Could not archive the retired built-in agent(s) "
            f"{', '.join(result.unarchived)}; the next `daimon defaults apply` archives them.",
            markup=False,
        )


@backend_app.command("set")
def agents_backend_set_command(
    ctx: typer.Context,
    name: str,
    backend: str,
    yes: Annotated[bool, YES_OPTION] = False,
    as_json: Annotated[bool, JSON_OPTION] = False,
    _accept_drops: Annotated[str | None, IGNORED_ACCEPT_DROPS] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run")] = False,
    model: Annotated[
        str | None,
        typer.Option("--model", help="One of the backend's selectable models; default if unset."),
    ] = None,
    host: Annotated[
        list[str] | None,
        typer.Option(
            "--host",
            help="Only this host may run a self-hosted model. Repeat for more; 'any' lifts it.",
        ),
    ] = None,
    hosts_keep_no_data: Annotated[
        bool | None,
        typer.Option(
            "--hosts-keep-no-data/--hosts-may-keep-data",
            help="Only hosts the gateway says keep no data. The agent's own choice if unset.",
        ),
    ] = None,
) -> None:
    """Preview and set an enabled backend for new threads using this agent."""
    settings = load_settings()
    console = Console(highlight=False)

    async def work() -> None:
        async with build_runtime(settings) as runtime:
            await agents_backend_change(
                rt=runtime,
                console=console,
                name=name,
                backend=backend,
                yes=yes,
                as_json=as_json,
                selector=ctx.obj,
                dry_run=dry_run,
                model=model,
                hosts=host,
                hosts_keep_no_data=hosts_keep_no_data,
            )

    run_cli(work(), console=console)


def preview_check_items(
    agent: BackendAgent, preview: CompatibilityPreview, target: Provider
) -> list[CheckItem]:
    """Show preview losses without predicting a live turn's outcome."""
    names = {**channel_backend.loss_names(agent), **preview.skill_names}
    missing = set(preview.unsupported_skills)
    items: list[CheckItem] = []
    listed: set[str] = set()
    for skill in agent.skills:
        display = names.get(skill.name, skill.name)
        listed.add(display)
        dropped = display in missing
        items.append(
            CheckItem(
                "skill",
                display,
                "unknown",
                f"1 skill on agent {agent.name}; preview {'drops' if dropped else 'keeps'} it; "
                "rehearse on staging.",
            )
        )
    items.extend(
        CheckItem(
            "skill",
            name,
            "unknown",
            f"1 skill on agent {agent.name}; preview drops it; rehearse on staging.",
        )
        for name in sorted(missing - listed)
    )
    for kind, values in (
        ("pack", preview.unsupported_mcps),
        ("capability", preview.unsupported_capabilities),
    ):
        items.extend(
            CheckItem(
                kind,
                value,
                "unknown",
                f"1 {kind} on agent {agent.name}; preview drops it; rehearse on staging.",
            )
            for value in values
        )
    return items


def unreadable_signed_mounts(
    spec: NativeAgentSpec | None,
    *,
    public_url: str | None,
    servers: Sequence[SignedIdentityServer],
    agent_name: str,
) -> list[CheckItem]:
    """Keep unreadable and unconfigured mounts visible for rehearsal."""
    from daimon.core.connector_relay import connectors_of
    from daimon.core.signed_server_access import mounted_signed_server_names

    if spec is None:
        return [
            CheckItem(
                "signed_server_inventory",
                agent_name,
                "unknown",
                "1 agent; signed mounts cannot be read; rehearse on staging.",
            )
        ]
    if public_url is None:
        items = [
            CheckItem(
                "pack",
                server.name,
                "unknown",
                "1 signed server on this agent; relay address unreadable; rehearse on staging.",
            )
            for server in servers
        ]
        if connectors := connectors_of(spec):
            items.append(
                CheckItem(
                    "signed_server_inventory",
                    agent_name,
                    "unknown",
                    f"{len(connectors)} connectors; signed mounts cannot be identified; "
                    "rehearse on staging.",
                )
            )
        return items
    configured = {server.name for server in servers}
    return [
        CheckItem(
            "pack",
            missing,
            "unknown",
            "1 signed server on this agent; server is not configured; rehearse on staging.",
        )
        for missing in sorted(mounted_signed_server_names(spec, public_url) - configured)
    ]


@backend_app.command("check")
def agents_backend_check_command(
    ctx: typer.Context,
    name: str,
    to: Annotated[str, typer.Option("--to")],
    model: Annotated[str | None, typer.Option("--model")] = None,
    as_json: Annotated[bool, JSON_OPTION] = False,
    accept: Annotated[list[str] | None, typer.Option("--accept")] = None,
) -> None:
    """Check what carries, changes, breaks or remains unknown on a proposed backend."""
    from daimon.core.signed_server_access import mounted_signed_servers
    from daimon.core.turn.gemini_deployment import installed_gemini_mode
    from mux.contracts.config import BackendConfig

    try:
        target = BackendConfig.model_validate({"backend": to}).backend
    except ValidationError as exc:
        raise typer.BadParameter("Choose a backend supported by this deployment.") from exc
    if target is None:
        raise typer.BadParameter("--to needs a backend.")
    console = Console(highlight=False)

    async def work() -> None:
        settings = load_settings()
        async with build_runtime(settings) as rt:
            async with rt.sessionmaker() as session:
                override = await resolve_tenant_override(session, ctx.obj)
                tenant_id = await discover_tenant(session, override=override)
                tenant = await get_tenant(session, tenant_id)
                if tenant is None:
                    raise StoreError("Workspace not found.")
            agent = await channel_backend.load_backend_agent(
                rt.anthropic, rt.sessionmaker, tenant_id=tenant_id, agent_name=name
            )
            canonical_name = agent.source.spec.name if agent.source is not None else agent.name
            canonical_agent = agent.model_copy(update={"name": canonical_name})
            canonical_names = tuple(
                dict.fromkeys(
                    (
                        canonical_name,
                        (agent.source.spec.metadata or {}).get(MA_METADATA_KEY_NAME, canonical_name)
                        if agent.source is not None
                        else canonical_name,
                    )
                )
            )
            # The operator's own source read gives the same preview as `backend set --dry-run`.
            async with rt.sessionmaker() as session:
                principal = await find_cli_principal(
                    session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
                )
            service = _cli_backend_service(
                rt,
                tenant_id=tenant_id,
                account_id=principal.account_id if principal is not None else uuid.UUID(int=0),
                os_user=rt.settings.cli.local_user,
                name=canonical_name,
            )
            current = await service.current(canonical_agent)
            current_settings = (
                {
                    key: value
                    for key, value in current.model_dump(mode="json").items()
                    if key in {"profile", "requires", "thread_mode", "effort", "hosts"}
                }
                if current is not None
                else {}
            )
            from mux.profiles import INLINE_REUSE

            if principal is not None:
                preview, _, _ = await service.preview_with_source(canonical_agent, target, model)
            else:
                preview = None
            agent_id = agent.source.ref.id if agent.source is not None else None
            from daimon.core.agent_identity import is_builtin_agent

            public_url = str(settings.mcp.public_url) if settings.mcp.public_url else None
            mounted_servers = (
                mounted_signed_servers(agent.source.spec, public_url, settings.mcp_identity.servers)
                if agent.source is not None and public_url is not None
                else ()
            )
            packs = await signed_pack_facts(
                mounted_servers,
                workspace=f"{tenant.platform}:{tenant.external_id}",
                agent=canonical_name,
                agent_names=canonical_names,
                agent_id=agent.agent_id,
                relay_url=public_url,
                seeded=is_builtin_agent(
                    name=name,
                    metadata=agent.source.spec.metadata if agent.source is not None else None,
                    default_agent_name=rt.deployment_default.agent_name,
                ),
            )

            context = CheckContext(
                platform=tenant.platform,
                agent_names=frozenset(canonical_names),
                agent_id=agent_id,
                shared_mode=current.thread_mode == "shared" if current is not None else False,
                packs=packs,
                settings=settings,
            )
            async with rt.sessionmaker() as session:
                items = await check_backend(
                    session, context, tenant_id=tenant_id, agent=canonical_name, target=target
                )
                items.extend(
                    unreadable_signed_mounts(
                        agent.source.spec if agent.source is not None else None,
                        public_url=public_url,
                        servers=settings.mcp_identity.servers,
                        agent_name=canonical_name,
                    )
                )
                provider_mode = (
                    installed_gemini_mode(str(tenant_id))
                    if target == INLINE_REUSE.provider
                    else None
                )
                if target == INLINE_REUSE.provider and provider_mode is None:
                    items.append(
                        CheckItem(
                            "provider_mode",
                            canonical_name,
                            "unknown",
                            "1 provider mode on this install; setup could not be read; "
                            "rehearse on staging.",
                        )
                    )
            if preview is None:
                items.append(
                    CheckItem(
                        "preview",
                        name,
                        "unknown",
                        "1 provider preview for this agent; CLI identity unreadable; "
                        "rehearse on staging.",
                    )
                )
            else:
                items.extend(preview_check_items(canonical_agent, preview, target))
            chosen = set(accept or ())
            kinds = {item.kind for item in items if item.verdict == "breaks"}
            if unknown := chosen - kinds:
                raise typer.BadParameter(
                    "--accept must name a broken kind in this check: " + ", ".join(sorted(unknown))
                )
            items = accepted_items(items, chosen)
            claimed_items = [item for item in items if item.kind == "claimed_work"]
            pending_items = [
                item for item in items if item.kind in {"timer", "thread-timer", "pending_wake"}
            ]
            if as_json:
                console.print(
                    json.dumps(
                        {
                            "current_revision": current.model_dump(mode="json")
                            if current
                            else None,
                            "current_settings": current_settings,
                            "provider_mode": provider_mode,
                            "items": [item.__dict__ for item in items],
                            "claimed_work": [item.__dict__ for item in claimed_items],
                            "pending_timers_and_wakes": [item.__dict__ for item in pending_items],
                            "preview": preview.model_dump(mode="json") if preview else None,
                        },
                        indent=2,
                    ),
                    markup=False,
                    highlight=False,
                    soft_wrap=True,
                )
            else:
                console.print(
                    "Current backend revision: "
                    + (
                        json.dumps(current.model_dump(mode="json"), sort_keys=True)
                        if current
                        else "none"
                    ),
                    markup=False,
                )
                console.print(
                    "Current settings: " + json.dumps(current_settings, sort_keys=True),
                    markup=False,
                )
                if provider_mode is not None:
                    console.print(f"Provider mode: {provider_mode}", markup=False)
                for item in items:
                    if item.kind in {"claimed_work", "timer", "thread-timer", "pending_wake"}:
                        continue
                    console.print(
                        f"{item.verdict}: {item.kind} {item.ref}: {item.reason}", markup=False
                    )
                console.print("Claimed work (blocks):", markup=False)
                for item in claimed_items:
                    console.print(
                        f"{item.verdict}: {item.kind} {item.ref}: {item.reason}", markup=False
                    )
                console.print("Pending timers and wakes (unknown blocks):", markup=False)
                for item in pending_items:
                    console.print(
                        f"{item.verdict}: {item.kind} {item.ref}: {item.reason}", markup=False
                    )
                console.print(
                    f"Backend preview: {preview.model_dump_json() if preview else 'unknown'}",
                    markup=False,
                )
            if check_blocks(items):
                raise typer.Exit(1)

    run_cli(work(), console=console)


@backend_app.command("settings")
def agents_backend_settings_command(
    ctx: typer.Context,
    name: str,
    thread_mode: Annotated[
        str | None,
        typer.Option(
            "--thread-mode", help="per_caller or shared: the agent's own intent for new threads."
        ),
    ] = None,
    profile: Annotated[
        str | None, typer.Option("--profile", help="A profile of the agent's backend.")
    ] = None,
    require: Annotated[
        list[str] | None,
        typer.Option("--require", help="A capability the agent requires. Repeat for more."),
    ] = None,
    yes: Annotated[bool, YES_OPTION] = False,
    as_json: Annotated[bool, JSON_OPTION] = False,
    _accept_drops: Annotated[str | None, IGNORED_ACCEPT_DROPS] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run")] = False,
) -> None:
    """Preview and state the agent's thread mode, profile and required capabilities.

    Unset options return to the backend's default. A channel that pins a backend
    still overrides the thread mode, and refuses a turn it can't give a
    required capability.
    """
    from mux.contracts.config import CapabilityRequirement, ThreadMode
    from mux.contracts.profile import Capability

    try:
        if thread_mode not in (None, *get_args(ThreadMode)):
            raise ValueError(thread_mode)
        mode = cast(ThreadMode | None, thread_mode)
        needs = TypeAdapter(tuple[Capability, ...]).validate_python(tuple(require or ()))
    except (ValidationError, ValueError) as exc:
        raise typer.BadParameter(
            "--thread-mode is per_caller or shared; --require names a known capability."
        ) from exc
    agent_settings = channel_backend.AgentSettings(
        profile=profile,
        requires={cap: CapabilityRequirement(level="required") for cap in needs} or None,
        thread_mode=mode,
    )
    settings = load_settings()
    console = Console(highlight=False)

    async def work() -> None:
        async with build_runtime(settings) as runtime:
            await agents_backend_change(
                rt=runtime,
                console=console,
                name=name,
                backend=None,
                yes=yes,
                as_json=as_json,
                selector=ctx.obj,
                dry_run=dry_run,
                settings=agent_settings,
            )

    run_cli(work(), console=console)


@backend_app.command("clear")
def agents_backend_clear_command(
    ctx: typer.Context,
    name: str,
    yes: Annotated[bool, YES_OPTION] = False,
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    """Preview and clear this agent's setting; channel overrides still apply."""
    settings = load_settings()
    console = Console(highlight=False)

    async def work() -> None:
        async with build_runtime(settings) as runtime:
            await agents_backend_change(
                rt=runtime,
                console=console,
                name=name,
                backend=None,
                yes=yes,
                as_json=as_json,
                selector=ctx.obj,
            )

    run_cli(work(), console=console)


@backend_app.command("revert")
def agents_backend_revert_command(
    ctx: typer.Context,
    name: str,
    yes: Annotated[bool, YES_OPTION] = False,
    as_json: Annotated[bool, JSON_OPTION] = False,
    dry_run: Annotated[bool, typer.Option("--dry-run")] = False,
) -> None:
    """Preview and restore the preceding retained backend setting."""
    settings = load_settings()
    console = Console(highlight=False)

    async def work() -> None:
        if not channel_backend.backend_selection_enabled(settings.turn):
            raise StoreError("Model backend selection is disabled on this deployment.")
        async with build_runtime(settings) as runtime:
            await agents_backend_change(
                rt=runtime,
                console=console,
                name=name,
                backend=None,
                yes=yes,
                as_json=as_json,
                selector=ctx.obj,
                dry_run=dry_run,
                revert=True,
            )

    run_cli(work(), console=console)


def _cli_backend_service(
    rt: CliRuntime, *, tenant_id: uuid.UUID, account_id: uuid.UUID, os_user: str, name: str
) -> channel_backend.AgentBackendService:
    """Use the same source capture for previews and preflight checks."""
    from daimon.core.authz import Place
    from daimon.core.scope import ScopeContext
    from daimon.core.turn.admission import capture_backend_source
    from daimon.core.turn.deps import build_turn_deps

    deps = build_turn_deps(
        rt.settings,
        rt.anthropic,
        rt.sessionmaker,
        deployment_default=rt.deployment_default,
        resolver_cache=rt.resolver_cache,
        billing_config=None,
    )
    return channel_backend.make_backend_service(
        rt.sessionmaker,
        rt.settings.turn,
        capture_source=partial(
            capture_backend_source,
            deps,
            context=ScopeContext(tenant_id=tenant_id, account_id=account_id, platform="cli"),
            subject=Subject(is_admin=True, operator=True),
            place=Place(),
            is_dm=False,
            slack_turn_context_id=None,
            private_dm_id=None,
            external_user_id=os_user,
            explicit_target_name=name,
        ),
        deployment=rt.settings,
    )


async def agents_backend_change(
    *,
    rt: CliRuntime,
    console: Console,
    name: str,
    backend: str | None,
    yes: bool,
    as_json: bool,
    selector: TenantSelector | None = None,
    dry_run: bool = False,
    revert: bool = False,
    model: str | None = None,
    settings: channel_backend.AgentSettings | None = None,
    hosts: Sequence[str] | None = None,
    hosts_keep_no_data: bool | None = None,
) -> None:
    from daimon.core.model_hosts import hosts_words, named_rule
    from mux.contracts.config import BackendConfig

    if not channel_backend.backend_selection_enabled(rt.settings.turn):
        raise StoreError("Model backend selection is disabled on this deployment.")
    try:
        target = BackendConfig.model_validate({"backend": backend}).backend
    except ValidationError as exc:
        raise typer.BadParameter("Choose a backend supported by this deployment.") from exc
    if model is not None:
        if revert or target is None:
            raise typer.BadParameter(
                "--model applies to set with a backend; clear and revert take none."
            )
        # An open backend's models are the tenant's offer, which the service checks.
        if not open_models(target) and model not in offered_models(target):
            raise typer.BadParameter(
                f"--model must be one of: {', '.join(offered_models(target)) or 'none here'}."
            )
    if as_json and not yes and not dry_run:
        raise typer.BadParameter("Use --yes with --json after reviewing the backend preview.")
    async with rt.sessionmaker.begin() as session:
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        principal = await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
    actor = channel_backend.BackendActor(
        tenant_id=tenant_id,
        account_id=principal.account_id,
        subject=Subject(is_admin=True, operator=True),
    )
    service = _cli_backend_service(
        rt,
        tenant_id=tenant_id,
        account_id=principal.account_id,
        os_user=principal.os_user,
        name=name,
    )
    agent = await channel_backend.load_backend_agent(
        rt.anthropic, rt.sessionmaker, tenant_id=tenant_id, agent_name=name
    )
    current_revision = await service.current(agent)
    preview_settings: channel_backend.AgentSettings | None = None
    if settings is not None:
        # Settings keep the agent's provider and model.
        target = current_revision.backend if current_revision else None
        model = current_revision.model if current_revision else None
        preview_settings = settings
    known_hosts = await service.hosts(tenant_id, target or DEFAULT_BACKEND, model)
    try:
        rule = named_rule(
            hosts,
            hosts_keep_no_data,
            known_hosts,
            current_revision.hosts if current_revision else None,
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    if rule is not None:
        kept = channel_backend.AgentSettings.of(current_revision).for_backend(target)
        preview_settings = replace(kept, hosts=rule)
    if revert:
        if current_revision is None:
            raise channel_backend.AgentBackendRefused("no_previous_revision")
        target = None
        model = None
        if current_revision.previous_local is not None:
            previous = await service.revision(agent, current_revision.previous_local)
            if previous is None:
                raise channel_backend.AgentBackendRefused("no_previous_revision")
            # Revert restores the previous model and settings too; its preview must say so.
            target, model = previous.backend, previous.model
            preview_settings = channel_backend.AgentSettings.of(previous)
        else:
            preview_settings = channel_backend.AgentSettings()
    preview = await service.preview(agent, target, model, preview_settings)
    preview_json = TypeAdapter(type(preview)).dump_json(preview).decode()
    if not as_json:
        console.print(
            f"Model backend: {preview.target_backend}"
            + (f" ({preview.target_model})" if preview.target_model else ""),
            markup=False,
        )
        if preview.target_settings:
            console.print(
                "Agent settings: " + json.dumps(preview.target_settings, sort_keys=True),
                markup=False,
            )
            if held := preview.target_settings.get("hosts"):
                words = hosts_words(HostRule.model_validate(held), known_hosts)
                console.print(f"Who may run it: {words}", markup=False)
        for label, items in (
            ("Unsupported skills", preview.unsupported_skills),
            ("Unsupported MCPs", preview.unsupported_mcps),
            ("Unsupported capabilities", preview.unsupported_capabilities),
            ("Shared-thread limits", preview.shared_thread_limits),
        ):
            console.print(f"{label}: {', '.join(items) or 'None'}", markup=False)
        if preview.declared_drops:
            console.print(
                f"Won't be available on {preview.target_backend}: "
                + ", ".join(preview.declared_drops),
                markup=False,
            )
            console.print("Revert any time; nothing is deleted.", markup=False)
        console.print(preview.cost_line, markup=False)
        console.print(
            conversations_follow_line(name, preview.target_backend)
            + " Channel overrides still apply.",
            markup=False,
        )
    if dry_run:
        if as_json:
            console.print(preview_json, markup=False, highlight=False, soft_wrap=True)
        return
    confirm_or_abort(
        console,
        f"Change {name}'s {'settings' if settings is not None else 'model backend'}?",
        yes=yes,
    )
    current = await channel_backend.load_backend_agent(
        rt.anthropic, rt.sessionmaker, tenant_id=tenant_id, agent_name=name
    )
    if settings is not None:
        revision = await service.set_settings(
            current,
            settings,
            preview.setting_revision,
            actor,
        )
    elif revert:
        assert current_revision is not None
        revision = await service.revert(
            current,
            actor,
            expected_revision=current_revision.local,
        )
    elif target is None:
        revision = await service.clear_backend(current, preview.setting_revision, actor)
    else:
        revision = await service.set_backend(
            current,
            target,
            preview.setting_revision,
            actor,
            model=preview.target_model,
            settings=preview_settings,
        )
    if as_json:
        console.print(
            json.dumps(
                {
                    "agent": name,
                    "backend": revision.backend,
                    "model": revision.model,
                    "revision": revision.local,
                    "preview": json.loads(preview_json),
                }
            ),
            markup=False,
            highlight=False,
            soft_wrap=True,
        )
    else:
        console.print(f"Updated {name}'s model backend for new threads.", markup=False)


@agents_app.command("archive")
def agents_archive_command(
    ctx: typer.Context,
    name: str,
    yes: Annotated[bool, YES_OPTION] = False,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)
    selector = ctx.obj

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await agents_archive(rt=rt, console=console, name=name, yes=yes, selector=selector)

    run_cli(_with_defaults(), console=console)


async def agents_archive(
    *,
    rt: CliRuntime,
    console: Console,
    name: str,
    yes: bool,
    selector: TenantSelector | None = None,
) -> None:
    """Archive an agent and clear its unclaimed names under the name locks.

    Best-effort memory archival follows after the name locks are released.
    """
    async with rt.sessionmaker() as session, session.begin():
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        tenant_label = await resolve_tenant_display(session, tenant_id)
        # Confirmation fires AFTER the tenant resolves and BEFORE any write (the
        # principal bootstrap below), so an operator who mistyped --guild sees
        # the resolved tenant named here rather than archiving in the wrong one.
        confirm_or_abort(console, f"archive agent {name!r} in {tenant_label}?", yes=yes)
        await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
    # Session closed. MA calls below.
    agent = await find_agent_by_daimon_tag(
        rt.anthropic, tenant_id=tenant_id, name=name, records=rt.sessionmaker
    )
    if agent is None:
        raise StoreError(f"no agent named {name!r} in your account or system defaults.")
    await archive_agent_and_cleanup(
        rt.anthropic,
        rt.sessionmaker,
        tenant_id=tenant_id,
        name=name,
        agent=agent,
        scope=owned_scope(tenant_id, None),
    )

    console.print(f"[green]✓ archived agent {name!r}[/green]")


@agents_app.command(
    "convert",
    help="Move an agent between Claude and OpenAI, Gemini or a self-hosted model.",
)
def agents_convert_command(
    ctx: typer.Context,
    name: str,
    to: Annotated[
        str | None, typer.Option("--to", help="anthropic, openai, gemini or selfhosted.")
    ] = None,
    yes: Annotated[bool, YES_OPTION] = False,
) -> None:
    settings = load_settings()
    console = Console(highlight=False)
    selector = ctx.obj

    async def _run() -> None:
        async with build_runtime(settings) as rt:
            await agents_convert(
                rt=rt, console=console, name=name, to=to, yes=yes, selector=selector
            )

    run_cli(_run(), console=console)


async def agents_convert(
    *,
    rt: CliRuntime,
    console: Console,
    name: str,
    to: str | None,
    yes: bool,
    selector: TenantSelector | None = None,
) -> None:
    """Convert an agent between Managed Agents and a Daimon record (`agent_convert`)."""
    if to not in (None, DEFAULT_BACKEND, *DAIMON_RECORD_PROVIDERS, LOOP.provider):
        raise StoreError("--to takes anthropic, openai, gemini or selfhosted.")
    async with rt.sessionmaker() as session, session.begin():
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        tenant_label = await resolve_tenant_display(session, tenant_id)
        confirm_or_abort(console, f"convert agent {name!r} in {tenant_label}?", yes=yes)
    if to == DEFAULT_BACKEND:
        public_url = (
            str(rt.settings.mcp.public_url) if rt.settings.mcp.public_url is not None else None
        )
        converted = await convert_agent_to_anthropic(
            rt.anthropic,
            rt.sessionmaker,
            tenant_id=tenant_id,
            name=name,
            subject=Subject(is_admin=True, operator=True),
            public_url=public_url,
        )
    else:
        converted = await convert_agent_to_daimon(
            rt.anthropic,
            rt.sessionmaker,
            tenant_id=tenant_id,
            name=name,
            subject=Subject(is_admin=True, operator=True),
            provider=to,
        )
    console.print(f"[green]✓ converted agent {name!r} ({converted.agent.id})[/green]")
    # Run as the operator: copies go to the team library, and a move to Claude lists them.
    for line in move_receipt(converted):
        console.print(f"[yellow]{line}[/yellow]")


@agents_app.command(
    "fork",
    help=(
        "Copy an agent under a new name. The copy holds no MCP credentials; the source's "
        "own skills are uploaded again as the copy's, and the skills left off are named."
    ),
)
def agents_fork_command(
    ctx: typer.Context,
    src: str,
    dst: str | None = typer.Argument(default=None),
) -> None:
    settings = load_settings()
    console = Console(highlight=False)
    selector = ctx.obj

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await agents_fork(rt=rt, console=console, src=src, dst=dst, selector=selector)

    run_cli(_with_defaults(), console=console)


async def agents_fork(
    *,
    rt: CliRuntime,
    console: Console,
    src: str,
    dst: str | None,
    selector: TenantSelector | None = None,
) -> None:
    if dst is None:
        raise typer.BadParameter("destination name is required for fork")
    if dst == src:
        raise StoreError(
            f"fork target name {dst!r} conflicts with source; provide a different name."
        )
    async with rt.sessionmaker() as session, session.begin():
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
    async with agent_creation(
        rt.anthropic,
        rt.sessionmaker,
        tenant_id=tenant_id,
        name=dst,
        scope=resource_scope(tenant_id=str(tenant_id)),
        discard_error=lambda: AgentDiscardFailedError(dst),
    ) as (creation, records):
        assert records is not None
        # Tenant-scoped collision pre-check on the destination name.
        # ANY match in this tenant blocks the fork regardless of owner.
        dst_matches = await find_agents_by_daimon_tag(
            rt.anthropic, tenant_id=tenant_id, name=dst, records=records
        )
        if dst_matches:
            raise StoreError(
                f"agent {dst!r} already exists in this server — pick a different name."
            )
        source = await find_agent_by_daimon_tag(
            rt.anthropic, tenant_id=tenant_id, name=src, records=records
        )
        if source is None:
            raise StoreError(f"no agent named {src!r} in your account or system defaults.")
        copy = await copy_agent(
            rt.anthropic,
            records,
            tenant_id=tenant_id,
            source=source,
            new_name=dst,
            settings=rt.settings,
            # The CLI is the deployment operator.
            subject=Subject(is_admin=True, operator=True),
            default_agent_name=rt.deployment_default.agent_name,
            queue_face=False,
            on_provider_create=creation.remember,
        )
    await ensure_agent_face(
        rt.sessionmaker,
        tenant_id=tenant_id,
        agent_name=dst,
        metadata=copy.agent.metadata,
        default_agent_name=rt.deployment_default.agent_name,
        timeout_s=FACE_WAIT_S,
    )
    console.print(f"[green]✓ forked agent {src!r} → {dst!r}[/green]")
    if copy.copied_skills:
        console.print(f"Copied its own skills: {', '.join(copy.copied_skills)}")
    if copy.dropped_skills:
        left_off = ", ".join(copy.dropped_skills)
        console.print(f"[yellow]Left off the copy: {left_off}[/yellow]")


@owner_app.command("show")
def agents_owner_show_command(ctx: typer.Context, name: str) -> None:
    """Show the agent's primary owner and co-owners, if it has any."""
    settings = load_settings()
    console = Console(highlight=False)

    async def work() -> None:
        async with build_runtime(settings) as runtime:
            await agents_owner(rt=runtime, console=console, name=name, selector=ctx.obj)

    run_cli(work(), console=console)


@owner_app.command("set")
def agents_owner_set_command(
    ctx: typer.Context,
    name: str,
    account: Annotated[
        str | None, typer.Option("--account", help="The owner's account id.")
    ] = None,
    platform: Annotated[
        str | None, typer.Option("--platform", help="With --user: discord, slack or teams.")
    ] = None,
    user: Annotated[
        str | None, typer.Option("--user", help="The owner's platform user id.")
    ] = None,
    yes: Annotated[bool, YES_OPTION] = False,
) -> None:
    """Make one person the agent's primary owner: they may edit it without being an admin.

    The owner may change its prompt, model, provider, settings, skills, connections
    and its GitHub repos; never the provider allowlist, budgets or server-wide repos.
    Co-owners (`owner add`) are not affected.
    """
    settings = load_settings()
    console = Console(highlight=False)

    async def work() -> None:
        async with build_runtime(settings) as runtime:
            await agents_owner(
                rt=runtime,
                console=console,
                name=name,
                selector=ctx.obj,
                change="set",
                account=account,
                platform=platform,
                user=user,
                yes=yes,
            )

    run_cli(work(), console=console)


@owner_app.command("clear")
def agents_owner_clear_command(
    ctx: typer.Context, name: str, yes: Annotated[bool, YES_OPTION] = False
) -> None:
    """Clear the agent's primary owner. Co-owners (`owner add`) stay."""
    settings = load_settings()
    console = Console(highlight=False)

    async def work() -> None:
        async with build_runtime(settings) as runtime:
            await agents_owner(
                rt=runtime, console=console, name=name, selector=ctx.obj, change="clear", yes=yes
            )

    run_cli(work(), console=console)


@owner_app.command("add")
def agents_owner_add_command(
    ctx: typer.Context,
    name: str,
    account: Annotated[
        str | None, typer.Option("--account", help="The co-owner's account id.")
    ] = None,
    platform: Annotated[
        str | None, typer.Option("--platform", help="With --user: discord, slack or teams.")
    ] = None,
    user: Annotated[
        str | None, typer.Option("--user", help="The co-owner's platform user id.")
    ] = None,
    yes: Annotated[bool, YES_OPTION] = False,
) -> None:
    """Add a co-owner: owns the agent exactly as its primary owner does.

    A person from another organisation can never be an owner.
    """
    settings = load_settings()
    console = Console(highlight=False)

    async def work() -> None:
        async with build_runtime(settings) as runtime:
            await agents_owner(
                rt=runtime,
                console=console,
                name=name,
                selector=ctx.obj,
                change="add",
                account=account,
                platform=platform,
                user=user,
                yes=yes,
            )

    run_cli(work(), console=console)


@owner_app.command("remove")
def agents_owner_remove_command(
    ctx: typer.Context,
    name: str,
    account: Annotated[
        str | None, typer.Option("--account", help="The co-owner's account id.")
    ] = None,
    platform: Annotated[
        str | None, typer.Option("--platform", help="With --user: discord, slack or teams.")
    ] = None,
    user: Annotated[
        str | None, typer.Option("--user", help="The co-owner's platform user id.")
    ] = None,
    yes: Annotated[bool, YES_OPTION] = False,
) -> None:
    """Remove a co-owner. The primary owner is changed with `owner set` or `owner clear`."""
    settings = load_settings()
    console = Console(highlight=False)

    async def work() -> None:
        async with build_runtime(settings) as runtime:
            await agents_owner(
                rt=runtime,
                console=console,
                name=name,
                selector=ctx.obj,
                change="remove",
                account=account,
                platform=platform,
                user=user,
                yes=yes,
            )

    run_cli(work(), console=console)


async def _owner_account_argument(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account: str | None,
    platform: str | None,
    user: str | None,
) -> uuid.UUID:
    """The account named by `--account`, or by `--platform` with `--user`."""
    from daimon.core.stores.identity import find_platform_principal

    if (account is None) == (user is None) or (user is not None and platform is None):
        raise typer.BadParameter("Pass --account, or --platform with --user.")
    if account is not None:
        try:
            return uuid.UUID(account)
        except ValueError as exc:
            raise typer.BadParameter("--account is an account id.") from exc
    found = await find_platform_principal(
        session, tenant_id=tenant_id, platform=platform or "", external_id=user or ""
    )
    if found is None:
        raise StoreError("No account for that platform user in this tenant.")
    return found.account_id


async def agents_owner(
    *,
    rt: CliRuntime,
    console: Console,
    name: str,
    selector: TenantSelector | None = None,
    change: Literal["set", "clear", "add", "remove"] | None = None,
    account: str | None = None,
    platform: str | None = None,
    user: str | None = None,
    yes: bool = False,
) -> None:
    """The CLI is the operator's own: changing who owns an agent is an admin's act."""
    from daimon.core.agent_ownership import (
        ForeignOwnerError,
        add_agent_co_owner,
        agent_co_owners,
        agent_owner,
        assign_agent_owner,
        clear_agent_owner,
        owner_is_gone,
        remove_agent_co_owner,
    )

    async with rt.sessionmaker.begin() as session:
        override = await resolve_tenant_override(session, selector)
        tenant_id = await discover_tenant(session, override=override)
        principal = await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
        owner_id: uuid.UUID | None = None
        if change in ("set", "add", "remove"):
            owner_id = await _owner_account_argument(
                session, tenant_id=tenant_id, account=account, platform=platform, user=user
            )
    agent = await find_agent_by_daimon_tag(
        rt.anthropic, tenant_id=tenant_id, name=name, records=rt.sessionmaker
    )
    if agent is None:
        raise StoreError(f"no agent named {name!r} in your account.")
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
    if change is None:
        current = await agent_owner(rt.sessionmaker, tenant_id=tenant_id, agent_id=agent_id)
        co_owners = await agent_co_owners(rt.sessionmaker, tenant_id=tenant_id, agent_id=agent_id)
        console.print(
            f"{name}: owner {current}" if current else f"{name}: no primary owner",
            markup=False,
        )
        for co_owner in co_owners:
            console.print(f"{name}: co-owner {co_owner}", markup=False)
        if current is None and not co_owners:
            gone = await owner_is_gone(rt.sessionmaker, tenant_id=tenant_id, agent_id=agent_id)
            console.print(
                f"{name}: its owner's account is gone. Set a new owner."
                if gone
                else f"{name}: no owner (admins only)",
                markup=False,
            )
        return
    if change == "clear":
        confirm_or_abort(console, f"Clear {name}'s primary owner? Co-owners stay owners.", yes=yes)
        cleared = await clear_agent_owner(
            rt.sessionmaker,
            tenant_id=tenant_id,
            agent_id=agent_id,
            by_account_id=principal.account_id,
        )
        console.print(
            f"Cleared {name}'s owner." if cleared else f"{name} had no owner.", markup=False
        )
        return
    assert owner_id is not None
    if change == "add":
        confirm_or_abort(console, f"Make {owner_id} a co-owner of {name}?", yes=yes)
        try:
            added = await add_agent_co_owner(
                rt.sessionmaker,
                tenant_id=tenant_id,
                agent_id=agent_id,
                account_id=owner_id,
                by_account_id=principal.account_id,
            )
        except LookupError as exc:
            raise StoreError("That account is not in this tenant.") from exc
        except ForeignOwnerError as exc:
            raise StoreError("A person from another organisation cannot own an agent.") from exc
        console.print(
            f"{owner_id} now co-owns {name}." if added else f"{owner_id} already owns {name}.",
            markup=False,
        )
        return
    if change == "remove":
        confirm_or_abort(console, f"Remove {owner_id} as a co-owner of {name}?", yes=yes)
        removed = await remove_agent_co_owner(
            rt.sessionmaker,
            tenant_id=tenant_id,
            agent_id=agent_id,
            account_id=owner_id,
            by_account_id=principal.account_id,
        )
        console.print(
            f"{owner_id} no longer co-owns {name}."
            if removed
            else f"{owner_id} was not a co-owner of {name}.",
            markup=False,
        )
        return
    confirm_or_abort(console, f"Make {owner_id} the owner of {name}?", yes=yes)
    try:
        await assign_agent_owner(
            rt.sessionmaker,
            tenant_id=tenant_id,
            agent_id=agent_id,
            owner_account_id=owner_id,
            by_account_id=principal.account_id,
        )
    except LookupError as exc:
        raise StoreError("That account is not in this tenant.") from exc
    console.print(f"{owner_id} now owns {name}.", markup=False)
