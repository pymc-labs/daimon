"""`daimon mcp …` — operator primitives for the MCP adapter.

Subcommands:
  * mint-token         — signs an expiring, revocable JWT for local debug / tests.
  * mint-agent-token   — mints a long-lived, revocable agent-scoped token.
  * mint-operator-token, list-tokens, revoke-token, set-token-scopes — see `mcp_tokens`.
  * url                — prints DAIMON_MCP__PUBLIC_URL.
  * janitor            — find and optionally archive orphan daimon-mcp:* vaults.
  * sweep-credentials  — delete+recreate stale is_admin creds (defense-in-depth).
  * identity-keygen, identity-public-key — the key for signed MCP caller identities.
  * identity-entry, identity-check-tools — prepare and check a signed receiver declaration.
  * signed-pairs       — which agents reach which signed server off Claude.
  * identity-erasure-pending, identity-erasure-acknowledge — review outstanding erasure requests.

No `serve` subcommand; deployment invokes uvicorn against
`daimon.adapters.mcp.server:create_mcp_app` directly.
"""

from __future__ import annotations

import datetime as dt
import json

import typer
from daimon.adapters.cli.commands.mcp_erasure import register_erasure_commands
from daimon.adapters.cli.commands.mcp_registration import (
    register_registration_commands,
)
from daimon.adapters.cli.commands.mcp_signed_pairs import register_signed_pairs_command
from daimon.adapters.cli.commands.mcp_tokens import audit_token_change, register_token_commands
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.adapters.cli.tenant import TenantSelector, discover_tenant, resolve_tenant_override
from daimon.core.agent_ownership import (
    account_owns_agent,
    agent_name_lock,
    agent_records_in_transaction,
)
from daimon.core.config import Settings, load_settings
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.errors import ConfigError, StoreError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import (
    ADMIN_CODING_KEY_TTL_DAYS,
    TEMPLATE_TURN_LABELS,
    mint_agent_mcp_token,
    mint_cli_mcp_token,
    token_jti,
)
from daimon.core.mcp_credential_sweep import sweep_stale_admin_credentials
from daimon.core.mcp_identity import (
    SigningKey,
    encode_seed,
    generate_signing_key,
    load_signing_key,
    public_jwk,
    public_pem,
)
from daimon.core.mcp_vault_janitor import archive_orphan_mcp_vaults
from daimon.core.stores.agent_owners import owner_of
from daimon.core.stores.identity import get_or_create_cli_principal
from rich.console import Console
from rich.table import Table

mcp_app = typer.Typer(help="Operator commands for the daimon-mcp adapter.")
register_token_commands(mcp_app)
register_erasure_commands(mcp_app)
register_registration_commands(mcp_app)
register_signed_pairs_command(mcp_app)


@mcp_app.command("url")
def mcp_url_command() -> None:
    settings = load_settings()
    console = Console(highlight=False)
    run_cli(mcp_url(settings=settings), console=console)


async def mcp_url(*, settings: Settings) -> None:
    if settings.mcp.public_url is None:
        raise ConfigError(
            "DAIMON_MCP__PUBLIC_URL is unset. Set it to the URL MA will dial, "
            "e.g. https://daimon-mcp.example.com/mcp"
        )
    typer.echo(str(settings.mcp.public_url))


@mcp_app.command("mint-token")
def mcp_mint_token_command(
    os_user: str | None = typer.Option(
        None,
        "--os-user",
        help="OS user to mint a token for. Defaults to settings.cli.local_user.",
    ),
    ttl_days: int = typer.Option(90, "--ttl-days", help="Days until the token expires."),
) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_defaults() -> None:
        async with build_runtime(settings) as rt:
            await mint_token(rt=rt, os_user=os_user, ttl_days=ttl_days)

    run_cli(_with_defaults(), console=console)


async def mint_token(*, rt: CliRuntime, os_user: str | None, ttl_days: int = 90) -> None:
    """Mint the CLI principal's token with a jti, an exp and a registry row.

    `daimon mcp revoke-token` revokes it. Tokens minted before rows existed
    carry no jti and must be re-minted for strict verifier admission.
    """
    if not 1 <= ttl_days <= 365:
        raise typer.BadParameter("--ttl-days must be 1 to 365")
    if rt.settings.mcp.jwt_secret is None:
        raise ConfigError(
            "DAIMON_MCP__JWT_SECRET is unset. Generate one with "
            "`python -c 'import secrets; print(secrets.token_hex(32))'`."
        )
    resolved_user = os_user or rt.settings.cli.local_user
    async with (
        rt.sessionmaker() as session,
        session.begin(),
    ):
        tenant_id = await discover_tenant(session)
        principal = await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=resolved_user
        )
        token = await mint_cli_mcp_token(
            session,
            account_id=principal.account_id,
            tenant_id=tenant_id,
            secret=rt.settings.mcp.jwt_secret.get_secret_value().encode(),
            now=dt.datetime.now(dt.UTC),
            ttl_days=ttl_days,
        )
    typer.echo(token)


@mcp_app.command(
    "mint-agent-token",
    help=(
        "Mint a long-lived, revocable agent-scoped MCP token. This is an "
        "operator and testing command — reports mint "
        "their own tokens when published, and a token minted here is "
        "revoked with the same revocation the publishing side uses."
    ),
)
def mcp_mint_agent_token_command(
    tenant: str = typer.Option(..., "--tenant", help="Tenant uuid the agent belongs to."),
    agent: str = typer.Option(..., "--agent", help="The agent's daimon name."),
    label: str | None = typer.Option(
        None, "--label", help="Human-readable label stored with the token row."
    ),
    ttl_days: int = typer.Option(
        90, "--ttl-days", help="Days until the token expires. Defaults to 90."
    ),
    for_owner: bool = typer.Option(
        False,
        "--for-owner",
        help=(
            "Make the key for the agent's recorded owner. It acts as them, not as you. "
            "It isn't tied to a channel."
        ),
    ),
) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings) as rt:
            await mint_agent_token(
                rt=rt,
                tenant=tenant,
                agent=agent,
                label=label,
                ttl_days=ttl_days,
                for_owner=for_owner,
            )

    run_cli(_with_runtime(), console=console)


async def mint_agent_token(
    *,
    rt: CliRuntime,
    tenant: str,
    agent: str,
    label: str | None,
    ttl_days: int,
    for_owner: bool = False,
) -> None:
    """Async body for `daimon mcp mint-agent-token`.

    This is an operator and testing command: reports
    mint their own agent-scoped token when they are published
    (`ensure_reader_variant` + `mint_agent_mcp_token`), and a token minted
    here is revoked with the same `revoke_mcp_token` the publishing side
    uses. This command exists so an operator debugging a report, or a test
    needing a real agent token, has somewhere to get one without going
    through a publish.

    ``for_owner`` makes the key the agent's recorded owner's, and nobody else's: no person
    is named, and the audit keeps which operator made it.
    """
    if rt.settings.mcp.jwt_secret is None:
        raise ConfigError(
            "DAIMON_MCP__JWT_SECRET is unset. Generate one with "
            "`python -c 'import secrets; print(secrets.token_hex(32))'`."
        )
    if label in TEMPLATE_TURN_LABELS:
        raise ConfigError(f"The label {label!r} is Daimon's own. Choose another.")
    if for_owner and not 1 <= ttl_days <= ADMIN_CODING_KEY_TTL_DAYS:
        raise typer.BadParameter(
            f"--ttl-days must be 1 to {ADMIN_CODING_KEY_TTL_DAYS} with --for-owner"
        )

    async with rt.sessionmaker() as session, session.begin():
        override = await resolve_tenant_override(session, TenantSelector(tenant_id=tenant))
        tenant_id = await discover_tenant(session, override=override)
        principal = await get_or_create_cli_principal(
            session, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
        operator_id = principal.account_id

    # An archive holds this lock while it revokes the agent's keys: looked up under it, an
    # agent that was archived meanwhile is not found, and none gets a key afterwards.
    async with agent_name_lock(rt.sessionmaker, tenant_id=tenant_id, name=agent) as session:
        ma_agent = await find_agent_by_daimon_tag(
            rt.anthropic,
            tenant_id=tenant_id,
            name=agent,
            records=await agent_records_in_transaction(session),
        )
        if ma_agent is None:
            raise ConfigError(f"no agent named {agent!r} in tenant {tenant_id}.")

        # mint_agent_mcp_token requires the DERIVED per-agent uuid, not MA's raw
        # `agent_...` id — the verifier re-derives via derive_agent_uuid too, so
        # passing the raw MA id here would mint a token no verifier accepts.
        agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=str(ma_agent.id))

        owner_id = await owner_of(session, tenant_id, agent_id, lock=True) if for_owner else None
        if for_owner and (
            owner_id is None
            # As the verifier asks on every request, so the key is one it takes.
            or not await account_owns_agent(
                session, tenant_id=tenant_id, agent_id=agent_id, account_id=owner_id
            )
        ):
            raise ConfigError(
                f"No key was made. Ask an admin to assign an eligible owner to {agent}."
            )
        token = await mint_agent_mcp_token(
            session,
            account_id=owner_id or operator_id,
            tenant_id=tenant_id,
            agent_id=agent_id,
            label=label,
            secret=rt.settings.mcp.jwt_secret.get_secret_value().encode(),
            now=dt.datetime.now(dt.UTC),
            ttl_days=ttl_days,
            purpose="coding",
        )
        if for_owner:
            await audit_token_change(
                session,
                command="mint-agent-token",
                reason="token_minted_for_owner",
                tenant_id=tenant_id,
                account_id=operator_id,
                kind="agent",
                jti=token_jti(token),
                agent_id=agent_id,
            )
    if for_owner:
        typer.echo(f"This key is for {agent}'s owner: it acts as them, not as you.", err=True)
    typer.echo(token)


@mcp_app.command(
    "janitor",
    help=(
        "Find (and optionally archive) orphan per-account daimon-mcp:* vaults — "
        "vaults whose account_id is not in the local accounts table."
    ),
)
def mcp_janitor_command(
    apply: bool = typer.Option(
        False,
        "--apply",
        help="Actually archive the orphans. Default is dry-run (read-only).",
    ),
) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings, role="migrate") as rt:
            await mcp_janitor(rt=rt, console=console, apply=apply)

    run_cli(_with_runtime(), console=console)


async def mcp_janitor(*, rt: CliRuntime, console: Console, apply: bool) -> None:
    report = await archive_orphan_mcp_vaults(
        rt.anthropic,
        session_factory=rt.sessionmaker,
        now=dt.datetime.now(dt.UTC),
        dry_run=not apply,
    )
    table = Table(show_header=True, header_style="bold")
    for col in ("vault_id", "status"):
        table.add_column(col)
    for vid in report.orphan_vault_ids:
        status = "archived" if vid in report.archived_vault_ids else "orphan (dry-run)"
        table.add_row(vid, status)
    for vid in report.unparseable_vault_ids:
        table.add_row(vid, "unparseable display_name (left alone)")
    console.print(table)
    summary = (
        f"{len(report.archived_vault_ids)} archived, "
        f"{len(report.orphan_vault_ids) - len(report.archived_vault_ids)} pending, "
        f"{len(report.unparseable_vault_ids)} unparseable"
    )
    if not apply and report.orphan_vault_ids:
        console.print(f"[yellow]{summary} — re-run with --apply to archive[/yellow]")
    else:
        console.print(summary)


@mcp_app.command(
    "sweep-credentials",
    help=(
        "Delete+recreate stale is_admin=True daimon-mcp static_bearer credentials "
        "(defense-in-depth / dormant-cred cleanup). "
        "Matches ONLY the static_bearer at the current public_url — never Copilot or "
        "user-added external creds. "
        "Default is dry-run (read-only); pass --apply to mutate. "
        "NOTE: this sweep is NOT the fix for the admin escalation — that is closed at "
        "the MCP admin gate. This sweep aligns the existing credential set with the "
        "no-is_admin invariant."
    ),
)
def mcp_sweep_credentials_command(
    apply: bool = typer.Option(
        False,
        "--apply",
        help="Actually delete+recreate the stale creds. Default is dry-run (read-only).",
    ),
) -> None:
    settings = load_settings()
    console = Console(highlight=False)

    async def _with_runtime() -> None:
        async with build_runtime(settings, role="migrate") as rt:
            await mcp_sweep_credentials(rt=rt, console=console, apply=apply)

    run_cli(_with_runtime(), console=console)


async def mcp_sweep_credentials(*, rt: CliRuntime, console: Console, apply: bool) -> None:
    """Async body for `daimon mcp sweep-credentials`.

    Reads jwt_secret + public_url from settings.mcp; raises ConfigError if
    either is unset. Calls sweep_stale_admin_credentials and renders a Rich
    table of (vault_id, cred status) + summary line.
    """
    if rt.settings.mcp.public_url is None:
        raise ConfigError(
            "DAIMON_MCP__PUBLIC_URL is unset. Set it to the current MCP endpoint URL, "
            "e.g. https://daimon-mcp.example.com/mcp"
        )
    if rt.settings.mcp.jwt_secret is None:
        raise ConfigError(
            "DAIMON_MCP__JWT_SECRET is unset. Generate one with "
            "`python -c 'import secrets; print(secrets.token_hex(32))'`."
        )

    public_url = str(rt.settings.mcp.public_url)
    jwt_secret = rt.settings.mcp.jwt_secret.get_secret_value().encode()

    report = await sweep_stale_admin_credentials(
        rt.anthropic,
        session_factory=rt.sessionmaker,
        jwt_secret=jwt_secret,
        public_url=public_url,
        now=dt.datetime.now(dt.UTC),
        dry_run=not apply,
    )

    table = Table(show_header=True, header_style="bold")
    for col in ("vault_id", "old_cred_id", "status"):
        table.add_column(col)
    for vault_id, old_cred_id in report.swept_pairs:
        status = "recreated (is_admin removed)" if apply else "planned (dry-run)"
        table.add_row(vault_id, old_cred_id, status)
    for vid in report.unparseable_vault_ids:
        table.add_row(vid, "—", "unparseable display_name (left alone)")
    for vid in report.archived_vault_ids:
        table.add_row(vid, "—", "archived retired account vault" if apply else "archive planned")
    for vid in report.in_use_vault_ids:
        table.add_row(vid, "—", "kept: mounted by a live session")
    for vid, error_type in report.failures:
        table.add_row(vid, "—", f"failed: {error_type} (other vaults continued)")
    console.print(table)

    swept = len(report.swept_pairs)
    unparseable = len(report.unparseable_vault_ids)
    summary = (
        f"{swept} swept, {unparseable} unparseable, "
        f"{len(report.archived_vault_ids)} retired, {len(report.failures)} failed"
    )
    if not apply and report.swept_pairs:
        console.print(f"[yellow]{summary} — re-run with --apply to delete+recreate[/yellow]")
    else:
        console.print(summary)
    if report.failures:
        raise StoreError(f"{len(report.failures)} vaults failed; see per-vault report and retry.")


@mcp_app.command("identity-keygen")
def mcp_identity_keygen_command() -> None:
    """Make an Ed25519 key for signed MCP caller identities and print both halves.

    Store the first line as a secret; register the public key with each server.
    """
    _print_identity_key(generate_signing_key(), with_private=True)


@mcp_app.command("identity-public-key")
def mcp_identity_public_key_command() -> None:
    """Print the public half of DAIMON_MCP_IDENTITY__SIGNING_KEY."""
    key = load_settings().mcp_identity.signing_key
    if key is None:
        typer.echo("DAIMON_MCP_IDENTITY__SIGNING_KEY is unset.", err=True)
        raise typer.Exit(code=1)
    _print_identity_key(load_signing_key(key.get_secret_value()), with_private=False)


def _print_identity_key(key: SigningKey, *, with_private: bool) -> None:
    if with_private:
        typer.echo(f"DAIMON_MCP_IDENTITY__SIGNING_KEY={encode_seed(key)}")
    typer.echo(f"Public key (JWK): {json.dumps(public_jwk(key))}")
    typer.echo(public_pem(key).rstrip())
