"""Deployment operator configuration for native tenant lead intake."""

from datetime import datetime
from pathlib import Path
from typing import Annotated
from uuid import UUID

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.runtime import build_runtime
from daimon.core.access_policy import is_discord_snowflake
from daimon.core.config import load_settings
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import HeldKind, IntakeConfig, IntakePolicy, IntakeRoute
from daimon.core.mcp_auth import read_private_credential_bytes
from daimon.core.stores.lead_intake import IntakeStore
from daimon.core.stores.lead_named_holds import issues as named_hold_issues
from pydantic import TypeAdapter
from rich.console import Console

leads_app = typer.Typer(help="Configure tenant lead intake and encrypted integration credentials.")


@leads_app.command("configure")
def configure(tenant_id: UUID, config_file: Path, credentials_file: Path) -> None:
    """Load tenant configuration and credentials from private operator-owned JSON files.

    Starts in capture unless the config explicitly names active or crm_paused.
    Reuse the revision for a mode-only cutover; increment it for destination or
    connection changes. Never paste integration credentials into chat.
    """
    settings = load_settings()
    console = Console(highlight=False)
    # Private-file validation precedes parsing; errors never print field values.
    try:
        config = IntakeConfig.model_validate_json(read_private_credential_bytes(config_file))
        raw = TypeAdapter(dict[str, str]).validate_json(
            read_private_credential_bytes(credentials_file), strict=True
        )
        if "hubspot_access_token" not in raw or not (
            "gmail_access_token" in raw or "gmail_refresh_token" in raw
        ):
            raise ValueError("missing credentials")
    except (ValueError, OSError):
        console.print("Invalid private intake configuration or credential file.")
        raise typer.Exit(2) from None

    async def run() -> None:
        async with build_runtime(settings) as runtime:
            fernet = build_multifernet(
                tuple(key.get_secret_value() for key in settings.crypto.keys)
            )
            store = IntakeStore(runtime.sessionmaker, fernet, tenant_id)
            await store.configure(config, raw)
        console.print(f"Lead intake configuration saved for {tenant_id}: {config.mode}.")

    run_cli(run(), console=console)


@leads_app.command("adopt-config")
def adopt_config(tenant_id: UUID, intake_id: UUID, revision: int) -> None:
    """Explicitly adopt an operator-reviewed configuration revision for unfinished work.

    This records the old/new revision in encrypted audit and performs no
    provider writes. Review the connections before invoking it. A revision with
    another sales channel or guild is refused: a lead keeps the readers of the
    channel it was captured for.
    """
    settings = load_settings()
    console = Console(highlight=False)

    async def run() -> None:
        async with build_runtime(settings) as runtime:
            fernet = build_multifernet(
                tuple(key.get_secret_value() for key in settings.crypto.keys)
            )
            store = IntakeStore(runtime.sessionmaker, fernet, tenant_id)
            await store.adopt(intake_id, revision)
        console.print(
            f"Intake {intake_id} adopted configuration revision {revision}; resume separately."
        )

    run_cli(run(), console=console)


@leads_app.command("policy")
def policy(
    tenant_id: UUID,
    inbox_sender: Annotated[
        list[str] | None,
        typer.Option(help="Keep this sender's mail unread in the inbox: an address or a domain."),
    ] = None,
    deals_from_posts: Annotated[
        bool | None,
        typer.Option(
            "--deals-from-posts/--own-deals",
            help="Another tool makes a deal for each post: attach to it, never make one.",
        ),
    ] = None,
    owner: Annotated[
        list[str] | None,
        typer.Option(help="A Discord user id lead intake tells; the routine's owner if none."),
    ] = None,
    held_owner: Annotated[
        list[str] | None,
        typer.Option(
            help="KIND=ID[,ID] sets who gets a private link. KIND= clears the recipients. "
            "Naming a kind replaces that kind's whole list."
        ),
    ] = None,
    route: Annotated[
        list[str] | None,
        typer.Option(
            help="NAME=CHANNEL_ID[:USER_ID,...]: post enquiries routed to NAME in that private "
            "channel, tagging those users. Replaces a route of the same name."
        ),
    ] = None,
    no_route: Annotated[
        list[str] | None,
        typer.Option(help="Remove the route of this name; its enquiries already taken keep it."),
    ] = None,
    clear: Annotated[bool, typer.Option(help="Reset the policy to its defaults.")] = False,
) -> None:
    """Show or change which senders stay in the inbox, who makes the deals, and who is told.

    With no option, prints the policy. `--inbox-sender` and `--owner` add to theirs; the
    others keep their values. Needs no new revision.
    """
    settings = load_settings()
    console = Console(highlight=False)
    changing = (
        bool(inbox_sender or owner or held_owner or route or no_route)
        or deals_from_posts is not None
    )
    try:
        routes = [_route(spec) for spec in route or ()]
    except ValueError:
        console.print("A route is NAME=CHANNEL_ID or NAME=CHANNEL_ID:USER_ID,USER_ID.")
        raise typer.Exit(2) from None
    held_changes: dict[str, tuple[str, ...]] = {}
    for spec in held_owner or ():
        kind, separator, people = spec.partition("=")
        if not separator or kind not in HeldKind:
            console.print("Use legal=ID[,ID] to set held mail recipients or legal= to clear them.")
            raise typer.Exit(2)
        recipients = tuple(person.strip() for person in people.split(",")) if people else ()
        if any(len(person) > 20 or not is_discord_snowflake(person) for person in recipients):
            console.print("Use valid Discord user IDs for held mail recipients.")
            raise typer.Exit(2)
        if kind in held_changes:
            console.print("Give each kind once: legal=ID,ID names several people.")
            raise typer.Exit(2)
        held_changes[kind] = recipients
    if clear and changing:
        console.print("Use --clear alone.")
        raise typer.Exit(2)

    async def run() -> None:
        async with build_runtime(settings) as runtime:
            fernet = build_multifernet(
                tuple(key.get_secret_value() for key in settings.crypto.keys)
            )
            store = IntakeStore(runtime.sessionmaker, fernet, tenant_id)

            def merged(current: IntakePolicy) -> IntakePolicy:
                if clear:
                    return IntakePolicy()
                return IntakePolicy(
                    inbox_senders=(*current.inbox_senders, *(inbox_sender or ())),
                    owner_user_ids=tuple(dict.fromkeys((*current.owner_user_ids, *(owner or ())))),
                    held_user_ids={**current.held_user_ids, **held_changes},
                    deals_from_posts=current.deals_from_posts
                    if deals_from_posts is None
                    else deals_from_posts,
                    routes=(
                        *(
                            r
                            for r in current.routes
                            if r.name not in {n.name for n in routes} | set(no_route or ())
                        ),
                        *routes,
                    ),
                )

            if clear or changing:
                try:
                    current = await store.update_policy(merged)
                except ValueError as exc:
                    if str(exc) != "route_is_sales_channel":
                        raise
                    console.print("A route needs its own private channel, not the sales channel.")
                    raise typer.Exit(2) from None
            else:
                current = await store.policy()
        console.print(f"Kept in the inbox: {', '.join(current.inbox_senders) or 'nobody'}")
        console.print(
            "Deals: "
            + ("made by another tool for each post" if current.deals_from_posts else "lead intake")
        )
        console.print(f"Told: {', '.join(current.owner_user_ids) or 'the routine owner'}")
        for kind in HeldKind:
            people = ", ".join(current.held_user_ids.get(kind.value, ()))
            console.print(f"Held {kind.value}: {people or 'the usual recipients'}")
        for each in current.routes:
            tagged = ", ".join(each.notifier_user_ids) or "nobody"
            console.print(f"Route {each.name}: channel {each.channel_id}, tags {tagged}")

    run_cli(run(), console=console)


@leads_app.command("held-issues")
def held_issues(tenant_id: UUID) -> None:
    """Show failed private deliveries to the operator who may run leads policy."""
    settings = load_settings()
    console = Console(highlight=False)

    async def run() -> None:
        async with build_runtime(settings) as runtime:
            rows = await named_hold_issues(runtime.sessionmaker, tenant_id)
        for kind, at, person, reason in rows:
            console.print(_held_issue_line(kind, at, person, reason))
        if not rows:
            console.print("No failed private deliveries.")

    run_cli(run(), console=console)


def _held_issue_line(kind: str, at: datetime, person: str, reason: str) -> str:
    return f"{kind} | {at.isoformat()} | {person} | {reason}"


def _route(spec: str) -> IntakeRoute:
    name, _, rest = spec.partition("=")
    channel, _, users = rest.partition(":")
    return IntakeRoute(
        name=name.strip(),
        channel_id=channel.strip(),
        notifier_user_ids=tuple(u.strip() for u in users.split(",") if u.strip()),
    )
