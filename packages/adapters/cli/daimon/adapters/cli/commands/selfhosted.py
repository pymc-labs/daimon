"""Set up a team's self-hosted harness: its records, setup row and first model catalog."""

from __future__ import annotations

import asyncio
import io
import ipaddress
import os
import shlex
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Annotated
from uuid import UUID, uuid4

import httpx
import typer
from anthropic import APIError
from daimon.adapters.cli.commands.agents import agents_backend_change
from daimon.adapters.cli.logging import configure_admin_logging
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.adapters.cli.tenant import TenantSelector
from daimon.core.anthropic_guard import anthropic_key_configured
from daimon.core.channel_backend import record_born_backend
from daimon.core.config import DatabaseSettings, Settings, load_database_role_timeouts
from daimon.core.db import build_engine
from daimon.core.defaults.apply import apply_defaults
from daimon.core.defaults.loader import parse_deployment_default
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import BUILTIN_AGENT_NAME, BUILTIN_AGENT_NAMES
from daimon.core.defaults.owned import builtin_record_name
from daimon.core.defaults.provisioning import provision_tenant, reconcile_tenant_defaults
from daimon.core.errors import AgentNameReserved, DaimonError
from daimon.core.ma_identity import derive_agent_uuid, derive_tenant_uuid
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_NAME
from daimon.core.provider_keys import DEFAULT_KEY_ENV, provider_key_present
from daimon.core.reader_agent import refuse_reader_name_in_tenant
from daimon.core.selfhosted_models import (
    TOKEN_PREFIX,
    CatalogRefreshFailed,
    catalog_rows,
    harness_origin,
    read_health,
    read_models,
)
from daimon.core.stores import agent_backends, selfhosted_catalog
from daimon.core.stores.access_policy import load_backend_policy
from daimon.core.stores.domain import SelfHostedModelRow, SelfHostedSetupRow
from daimon.core.stores.selfhosted_resources import (
    SelfHostedAgents,
    SelfHostedEnvironments,
)
from daimon.core.stores.tenants import background_tenant_ids, get_tenant
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, Scope
from mux.contracts.resources import AgentPatch, AgentSpec, EnvironmentPatch, EnvironmentSpec
from mux.drivers.selfhosted import DirectTransport, HarnessConfig
from mux.errors import ProviderError
from mux.profiles.selfhosted import LOOP
from pydantic import ValidationError
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

selfhosted_app = typer.Typer(help="Connect a team to its self-hosted harness.")

_SCOPE = Scope(
    tenant_id="",
    account_id="operator",
    principal_id="cli",
    authorization_id="cli-deployment-operator",
)
_INFRASTRUCTURE_MAX = Decimal(10**6)
# What the record is called on a team that has agents, so it takes no agent's place.
SELF_HOSTED_NAME = "self-hosted"


def _http_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=30)


async def _get_or_create[R](
    resolve: Callable[[], Awaitable[R]], create: Callable[[], Awaitable[R]]
) -> R:
    """The named record, created when absent; a concurrent creator's record counts."""
    try:
        return await resolve()
    except ProviderError as error:
        if error.category != "not_found":
            raise
    try:
        return await create()
    except ProviderError as conflict:
        if conflict.category != "conflict":
            raise
    return await resolve()


async def initialize(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: UUID,
    name: str,
    model: str,
    system: str | None,
    environment_name: str,
    harness: HarnessConfig,
) -> tuple[str, str]:
    """The tenant's agent and environment record ids, created or updated to match.

    The built-in name reuses an install's `daimon` record, as requests for it do.
    """
    scope = _SCOPE.model_copy(update={"tenant_id": str(tenant_id)})
    agents = SelfHostedAgents(sessionmaker)
    name = await builtin_record_name(agents, scope, name)
    agent_spec = AgentSpec(
        name=name, model=ModelRef(provider=LOOP.provider, id=model), system=system
    )
    agent = await _get_or_create(
        lambda: agents.resolve(scope, name),
        lambda: agents.create(scope, agent_spec, key=f"selfhosted-init:agent:{name}:{uuid4()}"),
    )
    agent = await agents.retrieve(scope, agent.ref)
    if (agent.spec.model, agent.spec.system) != (agent_spec.model, agent_spec.system):
        agent = await agents.update(
            scope,
            agent.ref,
            AgentPatch(model=agent_spec.model, system=system),
            expected=agent.revision,
            key=f"selfhosted-init:agent-update:{uuid4()}",
        )
    environments = SelfHostedEnvironments(sessionmaker)
    config = ExtensionConfig(
        namespace="selfhosted.environment", version=1, value=harness.model_dump(mode="json")
    )
    environment_spec = EnvironmentSpec(
        name=environment_name, execution="self_hosted", native_config=config
    )
    environment = await _get_or_create(
        lambda: environments.resolve(scope, environment_name),
        lambda: environments.create(
            scope,
            environment_spec,
            key=f"selfhosted-init:environment:{environment_name}:{uuid4()}",
        ),
    )
    environment = await environments.retrieve(scope, environment.ref)
    current = environment.spec.native_config
    if current is None or HarnessConfig.model_validate(dict(current.value)) != harness:
        environment = await environments.update(
            scope,
            environment.ref,
            EnvironmentPatch(native_config=config),
            expected=environment.revision,
            key=f"selfhosted-init:environment-update:{uuid4()}",
        )
    return agent.ref.id, environment.ref.id


_LOCAL_TEAM = derive_tenant_uuid(platform="cli", workspace_id="local")


async def _only_tenant(session: AsyncSession) -> UUID:
    """The one team, or the CLI's own local team (made once the harness checks out) when an
    install with no chat workspace has none."""
    ids = sorted(await session.scalars(background_tenant_ids()), key=str)
    if not ids:
        return _LOCAL_TEAM
    if len(ids) != 1:
        raise typer.BadParameter(
            "Pass --tenant-id; several teams exist: " + ", ".join(map(str, ids)) + ".",
            param_hint="--tenant-id",
        )
    return ids[0]


async def _read_harness(
    harness: HarnessConfig, token: str, now: datetime
) -> dict[str, SelfHostedModelRow]:
    """The harness's usable models by id, after checking its protocol."""
    async with _http_client() as http:
        try:
            transport = DirectTransport(
                http,
                base_url=harness.harness_url,
                token=token,
                plain_http=harness.allow_insecure_http,
            )
            await read_health(transport)
            listed = await read_models(transport)
        except (ProviderError, CatalogRefreshFailed) as error:
            reason = error.category if isinstance(error, ProviderError) else error.reason
            raise typer.BadParameter(f"The harness refused or is unusable ({reason}).") from None
        except DaimonError as error:
            raise typer.BadParameter(f"The harness model list is unusable ({error}).") from None
        except (ValidationError, ValueError):
            raise typer.BadParameter("The harness is not a Daimon harness we can use.") from None
    # The tenant and environment are not known yet; the caller stamps them on.
    return catalog_rows(listed, tenant_id=UUID(int=0), environment_id="", now=now)


def _decimal(value: str, flag: str) -> Decimal:
    try:
        amount = Decimal(value)
    except InvalidOperation:
        raise typer.BadParameter("Enter a number.", param_hint=flag) from None
    if not amount.is_finite() or amount < 0 or amount >= _INFRASTRUCTURE_MAX:
        raise typer.BadParameter("Enter a number from 0 up.", param_hint=flag)
    return amount


def _member(model: str | None, rows: dict[str, SelfHostedModelRow], flag: str) -> None:
    if model is not None and model not in rows:
        raise typer.BadParameter(
            f"The harness does not offer this model ({len(rows)} offered); use <provider>/<model>.",
            param_hint=flag,
        )


def _settings(database_url: str) -> Settings:
    """The deployment settings, with the database this command was told to use."""
    try:
        return Settings(
            _env_file=".env",  # pyright: ignore[reportCallIssue]
            database=DatabaseSettings(url=database_url),  # pyright: ignore[reportArgumentType]
        )
    except ValidationError:
        # The error text could quote a secret setting.
        raise typer.BadParameter(
            "The deployment settings are invalid; check the DAIMON_* environment."
        ) from None


def _public_url_warning(settings: Settings) -> str | None:
    """A public URL no harness can use (plain http off loopback) or one a harness in Docker
    cannot reach (the host's own loopback)."""
    url = settings.mcp.public_url
    if url is None:
        return None
    host = (url.host or "").lower()
    try:
        loopback = ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        loopback = host == "localhost"
    if loopback:
        return (
            f"DAIMON_MCP__PUBLIC_URL is {url}, a loopback address: only a harness outside "
            "Docker on this host can reach it. Use an https address a harness in Docker can reach."
        )
    if url.scheme != "https":
        return (
            f"DAIMON_MCP__PUBLIC_URL is {url}: plain http is usable only on a loopback host, so "
            "every self-hosted turn fails. Use an https address the harness can reach."
        )
    return None


def _keyless(settings: Settings) -> bool:
    """No Anthropic key and no other provider key: nothing else can answer a message."""
    return not anthropic_key_configured(settings.anthropic.resolved_api_key()) and not any(
        provider_key_present(provider) for provider in DEFAULT_KEY_ENV
    )


async def _taken_names(
    sessions: async_sessionmaker[AsyncSession], tenant: UUID, rt: CliRuntime
) -> set[str]:
    """Names of the team's agents: those Daimon stores, and its Claude agents when this
    process holds a key to list them. A team that has agents also has the built-in names."""
    try:
        listed = await list_agents_by_tenant(rt.anthropic, tenant_id=tenant, records=sessions)
    except APIError:
        raise typer.BadParameter(
            "The team's agents could not be listed, so nothing was changed. Try again."
        ) from None
    return {agent.metadata.get(MA_METADATA_KEY_NAME, agent.name) for agent in listed} | set(
        BUILTIN_AGENT_NAMES
    )


async def _rename_record(
    sessions: async_sessionmaker[AsyncSession],
    tenant: UUID,
    existing: SelfHostedSetupRow | None,
    name: str,
    rt: CliRuntime,
) -> None:
    """The setup's own record under `name`, in place."""
    assert existing is not None
    await refuse_reader_name_in_tenant(rt.anthropic, tenant_id=tenant, name=name, records=sessions)
    scope = _SCOPE.model_copy(update={"tenant_id": str(tenant)})
    agents = SelfHostedAgents(sessions)
    agent = await agents.resolve(scope, existing.agent_id)
    await agents.update(
        scope,
        agent.ref,
        AgentPatch(name=name),
        expected=agent.revision,
        key=f"selfhosted-init:agent-rename:{uuid4()}",
    )


async def _record_name(
    sessions: async_sessionmaker[AsyncSession],
    tenant: UUID,
    existing: SelfHostedSetupRow | None,
    name: str | None,
    rt: CliRuntime,
) -> tuple[str, str | None]:
    """The name of the record `init` makes on a team that has agents, and the name it
    replaces when an earlier run left a record that took the team's own agent's place.

    A rerun keeps its record's name, and an explicit name that another agent holds is refused.
    """
    scope = _SCOPE.model_copy(update={"tenant_id": str(tenant)})
    agents = SelfHostedAgents(sessions)
    own = None
    if existing is not None:
        try:
            own = await agents.resolve(scope, existing.agent_id)
        except ProviderError as miss:
            if miss.category != "not_found":
                raise
    shadowing = False
    if own is not None and own.spec.name in BUILTIN_AGENT_NAMES:
        async with sessions() as session:
            shadowing = (
                await agent_backends.current(
                    session, tenant, derive_agent_uuid(tenant_id=tenant, ma_agent_id=own.ref.id)
                )
                is None
            )
    if own is not None and not shadowing and name in (None, own.spec.name):
        return own.spec.name, None
    chosen = name or SELF_HOSTED_NAME
    if chosen in await _taken_names(sessions, tenant, rt):
        raise typer.BadParameter(
            f"The team already has an agent named {chosen}; pass --name with another name.",
            param_hint="--name",
        )
    return chosen, own.spec.name if shadowing and own is not None else None


@dataclass
class _Outcome:
    tenant: UUID
    environment_id: str
    agent_id: str
    models: int
    default_model: str
    agent_name: str
    moved: list[str] = field(default_factory=list[str])
    repaired: str | None = None
    seeded: bool = False
    failed: bool = False
    warning: str | None = None
    todo: list[str] = field(default_factory=list[str])


async def _move_agents(
    rt: CliRuntime, tenant: UUID, names: list[str], model: str, outcome: _Outcome
) -> None:
    """Each named agent to self-hosted, through the switch an admin's change uses."""
    for agent in names:
        try:
            await agents_backend_change(
                rt=rt,
                console=Console(file=io.StringIO()),
                name=agent,
                backend=LOOP.provider,
                yes=True,
                as_json=False,
                selector=TenantSelector(tenant_id=str(tenant)),
                model=model,
            )
        except DaimonError as refused:
            outcome.failed = True
            outcome.todo.append(
                f"Move {agent} yourself: daimon agents backend set {shlex.quote(agent)} "
                f"{LOOP.provider} ({refused})."
            )
        else:
            outcome.moved.append(agent)


async def _seed_defaults(rt: CliRuntime, tenant: UUID, outcome: _Outcome) -> None:
    """The tenant's default agents, on the self-hosted model just stored."""
    public_url = str(rt.settings.mcp.public_url) if rt.settings.mcp.public_url else None
    door_names = rt.settings.mcp_identity.door_names
    try:
        if tenant == _LOCAL_TEAM:
            report = await apply_defaults(
                rt.sessionmaker,
                rt.anthropic,
                rt.settings.defaults_root,
                public_url=public_url,
                door_names=door_names,
            )
        else:
            report = await reconcile_tenant_defaults(
                rt.anthropic,
                rt.sessionmaker,
                rt.settings.defaults_root,
                tenant_id=tenant,
                public_url=public_url,
                door_names=door_names,
            )
    except DaimonError:
        outcome.todo.append("Seed the default agents: run daimon defaults apply.")
    else:
        outcome.seeded = not report.is_failure()
        if not outcome.seeded:
            outcome.todo.append("Seed the default agents: run daimon defaults apply.")


@selfhosted_app.command("init")
def selfhosted_init_command(
    harness_url: Annotated[str, typer.Option("--harness-url", help="Harness HTTP endpoint.")],
    database_url: Annotated[
        str,
        typer.Option(
            "--database-url",
            envvar=["DAIMON_DATABASE__URL", "DAIMON_DATABASE_URL"],
            show_envvar=True,
            help="Postgres connection URL.",
        ),
    ],
    tenant_id: Annotated[
        UUID | None,
        typer.Option("--tenant-id", help="Team UUID; the only team when there is one."),
    ] = None,
    default_model: Annotated[
        str | None,
        typer.Option(
            "--default-model",
            help="<provider>/<model> new selections get; optional with one model.",
        ),
    ] = None,
    side_call_model: Annotated[
        str | None,
        typer.Option("--side-call-model", help="Model for titles and other side calls."),
    ] = None,
    infrastructure_usd: Annotated[
        str | None,
        typer.Option("--infrastructure-usd", help="Audited cost per model request; 0 if none."),
    ] = None,
    reply_limit_usd: Annotated[
        str | None,
        typer.Option("--reply-limit-usd", help="Most one reply may spend; 0.50 the first time."),
    ] = None,
    agent: Annotated[
        list[str] | None,
        typer.Option("--agent", help="Agent to move to self-hosted models; repeatable."),
    ] = None,
    name: Annotated[
        str | None,
        typer.Option(
            "--name",
            help=f"Default {BUILTIN_AGENT_NAME}; {SELF_HOSTED_NAME} on a team that has agents.",
        ),
    ] = None,
    auth_ref: Annotated[
        str,
        typer.Option("--auth-ref", help="Name of the variable holding the harness token."),
    ] = f"{TOKEN_PREFIX}PRIMARY",
    packages_note: Annotated[str | None, typer.Option("--packages-note")] = None,
    allow_insecure_http: Annotated[
        bool,
        typer.Option("--allow-insecure-http", help="Permit direct HTTP inside a private cluster."),
    ] = False,
    system_file: Annotated[
        Path | None, typer.Option("--system-file", exists=True, dir_okay=False)
    ] = None,
) -> None:
    """Connect a team to its harness: records, setup row and the harness's model list.

    Run it again to update in place. The harness token is read from the variable named by
    `--auth-ref` and is never printed or stored. A team with no provider key also gets its
    default agents; `--agent` moves existing agents to the harness's default model.
    On a team that has agents, the harness's agent gets its own name and changes who answers
    for no one.
    """
    configure_admin_logging()
    try:
        harness = HarnessConfig.model_validate(
            {
                "harness_url": harness_url,
                "auth_ref": auth_ref,
                "packages_note": packages_note,
                "allow_insecure_http": allow_insecure_http,
            }
        )
    except ValidationError:
        raise typer.BadParameter(
            "Invalid harness configuration; use credential references only."
        ) from None
    if not auth_ref.startswith(TOKEN_PREFIX):
        raise typer.BadParameter(f"Use a variable named {TOKEN_PREFIX}*.", param_hint="--auth-ref")
    token = os.environ.get(auth_ref, "")
    if not token.strip():
        raise typer.BadParameter(f"{auth_ref} is not set.", param_hint="--auth-ref")
    infrastructure = (
        None if infrastructure_usd is None else _decimal(infrastructure_usd, "--infrastructure-usd")
    )
    reply_cents = None
    if reply_limit_usd is not None:
        cents = _decimal(reply_limit_usd, "--reply-limit-usd") * 100
        if cents <= 0 or cents != cents.to_integral_value() or cents > 2**31 - 1:
            raise typer.BadParameter(
                "Enter a positive whole number of cents.", param_hint="--reply-limit-usd"
            )
        reply_cents = int(cents)
    if infrastructure is not None and infrastructure != infrastructure.quantize(
        Decimal("0.000001")
    ):
        raise typer.BadParameter("Use at most six decimals.", param_hint="--infrastructure-usd")
    system = system_file.read_text(encoding="utf-8") if system_file else None
    agent_names = list(dict.fromkeys(agent or ()))

    async def run() -> _Outcome:
        try:
            apply_role_timeouts = load_database_role_timeouts()
        except ValidationError:
            raise typer.BadParameter(
                "DAIMON_DATABASE__APPLY_ROLE_TIMEOUTS must be a boolean.",
                param_hint="DAIMON_DATABASE__APPLY_ROLE_TIMEOUTS",
            ) from None
        try:
            engine = build_engine(
                database_url,
                role="app",
                apply_role_timeouts=apply_role_timeouts,
            )
        except Exception:
            # URL/dialect errors can contain isolated password fragments that
            # credential redactors cannot identify without the original DSN.
            raise typer.BadParameter(
                "database configuration invalid (scheme/host/port check)",
                param_hint="--database-url",
            ) from None
        try:
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            async with sessions() as session:
                tenant = tenant_id or await _only_tenant(session)
                if tenant != _LOCAL_TEAM and await get_tenant(session, tenant) is None:
                    raise typer.BadParameter(
                        f"The team {tenant} does not exist.", param_hint="--tenant-id"
                    )
                existing = await selfhosted_catalog.get_setup(session, tenant_id=tenant)
            # Everything the harness must prove comes before the first write.
            rows = await _read_harness(harness, token, datetime.now(UTC))
            if not rows:
                raise typer.BadParameter("The harness offers no usable model.")
            _member(default_model, rows, "--default-model")
            _member(side_call_model, rows, "--side-call-model")
            # A rerun keeps what an earlier run saved for each flag left out.
            saved = existing.default_model if existing is not None else None
            kept_side = existing.side_call_model if existing is not None else None
            side_model = side_call_model or (kept_side if kept_side in rows else None)
            chosen = (
                default_model
                or (saved if saved in rows else None)
                or (next(iter(rows)) if len(rows) == 1 else None)
            )
            if chosen is None:
                raise typer.BadParameter(
                    f"The harness offers {len(rows)} models; pass one as <provider>/<model>.",
                    param_hint="--default-model",
                )
            settings = _settings(database_url)
            async with sessions() as session:
                other_provider = await selfhosted_catalog.uses_other_provider(
                    session, tenant_id=tenant
                )
            # A key in this process or the team's own signs of another provider mean agents
            # that a record under their name would hide.
            keyless = _keyless(settings) and not other_provider
            if tenant == _LOCAL_TEAM:
                await provision_tenant(sessions, platform="cli", workspace_id="local")
            record_name = name or BUILTIN_AGENT_NAME
            replaces = None
            if not keyless:
                async with build_runtime(settings, engine=engine) as rt:
                    record_name, replaces = await _record_name(sessions, tenant, existing, name, rt)
                    if replaces is not None:
                        await _rename_record(sessions, tenant, existing, record_name, rt)
            # The environment turns resolve by name: the deployment default's.
            environment_name = (
                parse_deployment_default(settings.defaults_root).environment_name or "default"
            )
            agent_id, environment_id = await initialize(
                sessions,
                tenant_id=tenant,
                name=record_name,
                model=chosen,
                system=system,
                environment_name=environment_name,
                harness=harness,
            )
            kept = existing or SelfHostedSetupRow(
                tenant_id=tenant,
                environment_id=environment_id,
                agent_id=agent_id,
                harness_origin="",
                auth_ref=auth_ref,
                default_model=chosen,
            )
            setup = kept.model_copy(
                update={
                    "environment_id": environment_id,
                    "agent_id": agent_id,
                    "harness_origin": harness_origin(harness.harness_url),
                    "auth_ref": auth_ref,
                    "default_model": chosen,
                    "side_call_model": side_model,
                    "infrastructure_usd": kept.infrastructure_usd
                    if infrastructure is None
                    else infrastructure,
                    "reply_limit_cents": kept.reply_limit_cents
                    if reply_cents is None
                    else reply_cents,
                }
            )
            record = await SelfHostedAgents(sessions).resolve(
                _SCOPE.model_copy(update={"tenant_id": str(tenant)}), agent_id
            )
            async with sessions() as session, session.begin():
                # A record nothing says where to run is refused as one Claude can't run.
                backend = await record_born_backend(
                    session,
                    tenant_id=tenant,
                    record_id=agent_id,
                    agent_name=record.spec.name,
                    provider=LOOP.provider,
                    model=chosen,
                    follow=True,
                )
                await selfhosted_catalog.upsert_setup(session, setup)
                await selfhosted_catalog.replace_models(
                    session,
                    tenant_id=tenant,
                    environment_id=environment_id,
                    rows=[
                        row.model_copy(
                            update={"tenant_id": tenant, "environment_id": environment_id}
                        )
                        for row in rows.values()
                    ],
                )
                # A replaced environment's rows would linger unread.
                await selfhosted_catalog.drop_other_environments(
                    session, tenant_id=tenant, environment_id=environment_id
                )
                policy = await load_backend_policy(session, tenant_id=tenant)
            outcome = _Outcome(
                tenant,
                environment_id,
                agent_id,
                len(rows),
                chosen,
                record_name,
                warning=_public_url_warning(settings),
            )
            if replaces is not None:
                outcome.repaired = replaces
            if default_model and (backend.backend, backend.model) != (LOOP.provider, chosen):
                outcome.todo.append(
                    f"Agent {record_name} keeps the model somebody chose for it. To move it: "
                    f"daimon agents backend set {shlex.quote(record_name)} {LOOP.provider} "
                    f"--model {shlex.quote(chosen)}."
                )
            if policy.explicit and LOOP.provider not in policy.enabled_backends:
                outcome.todo.append(
                    "An admin must add selfhosted to this team's provider list "
                    "before anyone can pick these models."
                )
            if _keyless(settings) and not keyless:
                outcome.todo.append(
                    "The default agents were not seeded: this team has agents on another provider "
                    "but this process has no key. Run daimon defaults apply where the key is set."
                )
            if keyless or agent_names:
                async with build_runtime(settings, engine=engine) as rt:
                    if keyless:
                        await _seed_defaults(rt, tenant, outcome)
                    await _move_agents(rt, tenant, agent_names, chosen, outcome)
            if not outcome.moved and not keyless:
                outcome.todo.append(
                    f"Agent {record_name} runs on these models; the team's other agents are "
                    "unchanged. Rerun with --agent <name> to move one, or switch one in the app."
                )
            return outcome
        finally:
            await engine.dispose()

    try:
        outcome = asyncio.run(run())
    except typer.BadParameter:
        raise
    except AgentNameReserved as reserved:
        raise typer.BadParameter(str(reserved), param_hint="--name") from None
    except (ProviderError, ValueError):
        raise typer.BadParameter(
            "Initialization refused; check resource names and existing configuration."
        ) from None
    except Exception:
        raise typer.BadParameter(
            "Initialization failed; check database access, migrations and the system file."
        ) from None
    typer.echo(f"team: {outcome.tenant}")
    typer.echo(f"environment: {outcome.environment_id}")
    typer.echo(f"agent: {outcome.agent_id}")
    typer.echo(f"models: {outcome.models}")
    typer.echo(f"default model: {outcome.default_model}")
    if outcome.repaired:
        typer.echo(
            f"renamed agent: {outcome.repaired} to {outcome.agent_name}, "
            f"so the team's own {outcome.repaired} agent answers again"
        )
    if outcome.moved:
        typer.echo(f"moved to self-hosted: {', '.join(outcome.moved)}")
    if outcome.seeded:
        typer.echo("default agents: seeded")
    if outcome.warning:
        typer.echo(f"warning: {outcome.warning}")
    for line in outcome.todo:
        typer.echo(f"to do: {line}")
    if outcome.failed:
        raise typer.Exit(1)
