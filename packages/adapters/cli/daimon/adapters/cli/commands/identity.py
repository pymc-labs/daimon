"""daimon identity: who a person of a workspace is at an outside tool.

A link says that a person's account here is also an account at an outside tool, written
`<provider>:<namespace>:<subject>` (`notes::u-alice`). An operator makes it with `link`,
removes it with `unlink` and reads them with `list`; the rules are the store's
(`daimon.core.stores.account_identities`). Nothing reads a link until Demo chat is on for the
workspace and an add-on asks who a person is, so each command says so while it is off.

A person is named by their username or by `<platform>:<user id>`, resolved as the
workspace's file resolves them (`resolve_person`). The outside account must be one a record
can name as its holder (`valid_holder`): a provider of lowercase letters, a namespace with
no ':' and an id with no spaces. Both are checked here, before the database is touched.
"""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from typing import Annotated, Literal

import typer
from daimon.adapters.cli.errors import run_cli
from daimon.adapters.cli.flags import JSON_OPTION
from daimon.adapters.cli.output import emit_rows
from daimon.adapters.cli.runtime import CliRuntime, build_runtime
from daimon.core.audience import valid_holder
from daimon.core.config import load_settings
from daimon.core.errors import DaimonError
from daimon.core.features.registry import FEATURES
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.ids import AccountId, IdentityRef, InvalidId, Platform, TenantId
from daimon.core.stores import account_identities as links_store
from daimon.core.stores import identity as identity_store
from daimon.core.stores import platform_names
from daimon.core.stores.account_identities import Link, LinkRefused
from daimon.core.stores.platform_names import Unresolved, resolve_person
from daimon.core.stores.tenants import find_tenant
from pydantic import BaseModel
from rich.console import Console
from rich.markup import escape
from sqlalchemy.ext.asyncio import AsyncSession

identity_app = typer.Typer(
    help=(
        "Who a person is at an outside tool. A link says that a person's account here is "
        "also <provider>:<namespace>:<subject> at that tool, such as notes::u-alice. An "
        "outside account belongs to one person in a workspace, and a person has one account "
        "per provider and namespace. Add-ons read links only where Demo chat is on."
    )
)

_DEMO_CHAT = "demo_workspace"
_PLATFORM = Annotated[str, typer.Argument(help="The workspace's platform: discord, slack, ...")]
_WORKSPACE = Annotated[
    str, typer.Argument(help="The platform's own id for the workspace, such as a server's id.")
]
_PERSON = Annotated[str, typer.Argument(help="A username, or <platform>:<user id>.")]

type Workspace = tuple[Platform, str]
"""A workspace as an operator names it: its platform and the platform's own id for it."""


class IdentityRefused(DaimonError):
    """A command refused, in one sentence for the operator; nothing was changed."""

    def __init__(
        self,
        code: Literal["platform", "outside_account", "workspace", "person", "link"],
        sentence: str,
    ) -> None:
        super().__init__(sentence)
        self.code = code


class LinkRow(BaseModel):
    person: str
    outside_account: str
    proof: str
    made_by: str
    made_at: str


@dataclass(frozen=True, slots=True)
class _Found:
    tenant_id: TenantId
    platform: Platform
    written: str


def parse_platform(text: str) -> Platform:
    """The platform an operator wrote."""
    match text.strip().lower():
        case "discord" | "cli" | "slack" | "teams" | "web" as platform:
            return platform
        case _:
            raise IdentityRefused(
                "platform", f"{text!r} is not a platform: use discord, slack, teams, web or cli."
            )


def parse_outside_account(text: str) -> IdentityRef:
    """`<provider>:<namespace>:<subject>`, as a record can name it."""
    try:
        identity = IdentityRef.parse(text.strip())
    except InvalidId as exc:
        raise _not_an_account(text) from exc
    _check_provider(identity.provider)
    if not valid_holder(f"p:{identity.key()}"):
        raise _not_an_account(text)
    return identity


def parse_provider_namespace(text: str) -> tuple[str, str]:
    """`<provider>:<namespace>`: a provider of lowercase letters and a namespace with no ':'."""
    provider, colon, namespace = text.strip().partition(":")
    if not colon:
        raise IdentityRefused(
            "outside_account", f"{text!r} is not <provider>:<namespace>, such as notes:"
        )
    _check_provider(provider)
    if ":" in namespace:
        raise IdentityRefused(
            "outside_account", f"A namespace holds no ':', and {namespace!r} does."
        )
    return provider, namespace


def _not_an_account(text: str) -> IdentityRefused:
    return IdentityRefused(
        "outside_account",
        f"{text!r} is not an outside account: write <provider>:<namespace>:<subject> with no "
        "spaces, such as notes::u-alice.",
    )


def _check_provider(provider: str) -> None:
    # The provider part of a holder key (`p:<provider>:...`): lowercase letters only.
    if not (provider.isascii() and provider.isalpha() and provider.islower()):
        raise IdentityRefused(
            "outside_account",
            f"A provider is lowercase letters, such as notes; {provider!r} is not.",
        )


async def _workspace(session: AsyncSession, workspace: Workspace) -> _Found:
    platform, external_id = workspace[0], workspace[1].strip()
    written = f"{platform}:{external_id}"
    tenant = await find_tenant(session, platform, external_id)
    if tenant is None:
        raise IdentityRefused("workspace", f"No workspace is {written}: see daimon tenants list.")
    return _Found(TenantId(tenant.id), platform, written)


async def _person(session: AsyncSession, ws: _Found, name: str) -> AccountId:
    try:
        found = await resolve_person(session, ws.tenant_id, name.strip())
    except InvalidId as exc:
        raise IdentityRefused(
            "person", f"{name!r} is not a username or <platform>:<user id>."
        ) from exc
    if isinstance(found, Unresolved):
        raise IdentityRefused("person", _unresolved(found, ws))
    return found


def _unresolved(found: Unresolved, ws: _Found) -> str:
    match found.why:
        case "never_seen":
            return f"No one in {ws.written} has been seen with the username {found.name}."
        case "two_people":
            return (
                f"Two people in {ws.written} have the username {found.name}: "
                "name one by <platform>:<user id>."
            )
        case "no_account":
            return f"{found.name} has no account in {ws.written} yet."


async def _names(
    session: AsyncSession, ws: _Found, account_ids: Collection[AccountId]
) -> dict[AccountId, str]:
    """Each account as an operator reads it: `alice (discord:1001)`, its username and its
    platform id, or the platform id alone when no username is known."""
    principals = await identity_store.list_platform_principals_for_accounts(
        session, tenant_id=ws.tenant_id, account_ids=account_ids
    )
    names: dict[AccountId, str] = {}
    for p in sorted(principals, key=lambda p: (p.platform, p.external_id)):
        if AccountId(p.account_id) in names:
            continue
        known = await platform_names.get_user_names(
            session, tenant_id=ws.tenant_id, platform=p.platform, user_ids=[p.external_id]
        )
        name = known.get(p.external_id)
        label = (name.handle or name.label) if name else None
        key = f"{p.platform}:{p.external_id}"
        names[AccountId(p.account_id)] = f"{label} ({key})" if label else key
    return {a: names.get(a, f"account {a}") for a in account_ids}


async def _demo_chat_off(session: AsyncSession, rt: CliRuntime, ws: _Found) -> str | None:
    """The line saying that nothing reads links here yet, while Demo chat is off."""
    place = FeaturePlace(ws.tenant_id, ws.platform)
    if (await feature_in(session, rt.settings, place, _DEMO_CHAT)).on:
        return None
    return f"{FEATURES[_DEMO_CHAT].name} is off for {ws.written}, so nothing reads links yet."


def _refusal(refused: LinkRefused, identity: IdentityRef, holder: str) -> str:
    match refused.why:
        case "taken_here":
            return f"{identity.key()} is already linked to {holder}: unlink it there first."
        case "has_one_already":
            held = refused.existing.identity.key() if refused.existing else identity.provider
            return (
                f"{holder} is already linked to {held}: unlink that first, since a person has "
                "one account per provider and namespace."
            )
        case "other_workspace":
            return "That account is not of this workspace."


async def identity_link(
    rt: CliRuntime, console: Console, workspace: Workspace, person: str, account: str
) -> Link:
    """Link the person to the outside account; a refusal raises and writes nothing."""
    identity = parse_outside_account(account)
    async with rt.sessionmaker() as session, session.begin():
        ws = await _workspace(session, workspace)
        account_id = await _person(session, ws, person)
        made = await links_store.link_account(
            session, ws.tenant_id, account_id, identity, came_from=rt.settings.cli.local_user
        )
        in_way = made.existing if isinstance(made, LinkRefused) else None
        holder = in_way.account_id if in_way else None
        names = await _names(session, ws, [account_id, *([holder] if holder else [])])
        note = await _demo_chat_off(session, rt, ws)
    if isinstance(made, LinkRefused):
        sentence = _refusal(made, identity, names[holder or account_id])
        raise IdentityRefused("link", f"{sentence} Nothing was changed.")
    console.print(f"{escape(names[account_id])} is {escape(identity.key())}.")
    if note:
        console.print(note)
    return made


async def identity_unlink(
    rt: CliRuntime, console: Console, workspace: Workspace, person: str, account: str
) -> bool:
    """Remove the person's link for one provider and namespace; True when there was one."""
    provider, namespace = parse_provider_namespace(account)
    async with rt.sessionmaker() as session, session.begin():
        ws = await _workspace(session, workspace)
        account_id = await _person(session, ws, person)
        removed = await links_store.unlink_account(
            session, ws.tenant_id, account_id, provider, namespace
        )
        name = (await _names(session, ws, [account_id]))[account_id]
        note = await _demo_chat_off(session, rt, ws)
    at = f"{provider}:{namespace}"
    done = "is no longer linked at" if removed else "had no link at"
    console.print(f"{escape(name)} {done} {escape(at)}.")
    if note:
        console.print(note)
    return removed


async def identity_list(
    rt: CliRuntime,
    console: Console,
    workspace: Workspace,
    person: str | None = None,
    *,
    as_json: bool = False,
) -> list[Link]:
    """The workspace's links, or one person's."""
    async with rt.sessionmaker() as session, session.begin():
        ws = await _workspace(session, workspace)
        account_id = await _person(session, ws, person) if person is not None else None
        links = await links_store.list_links(session, ws.tenant_id, account_id)
        names = await _names(session, ws, {link.account_id for link in links})
        note = await _demo_chat_off(session, rt, ws)
    rows = [
        LinkRow(
            person=names[link.account_id],
            outside_account=link.identity.key(),
            proof=link.proof,
            made_by=link.came_from,
            made_at=link.created_at.isoformat(timespec="seconds"),
        )
        for link in links
    ]
    if rows or as_json:
        columns = ("person", "outside_account", "proof", "made_by", "made_at")
        emit_rows(console, rows, columns=columns, as_json=as_json)
    else:
        console.print(f"No links in {ws.written}.")
    if note and not as_json:
        console.print(note)
    return links


@identity_app.command("link")
def link_command(
    platform: _PLATFORM,
    external_id: _WORKSPACE,
    person: _PERSON,
    account: Annotated[
        str, typer.Argument(help="<provider>:<namespace>:<subject>, such as notes::u-alice.")
    ],
) -> None:
    """Link a person to their account at an outside tool."""
    console = Console(highlight=False)

    async def _go() -> None:
        workspace = (parse_platform(platform), external_id)
        async with build_runtime(load_settings()) as rt:
            await identity_link(rt, console, workspace, person, account)

    run_cli(_go(), console=console)


@identity_app.command("unlink")
def unlink_command(
    platform: _PLATFORM,
    external_id: _WORKSPACE,
    person: _PERSON,
    account: Annotated[str, typer.Argument(help="<provider>:<namespace>, such as notes:")],
) -> None:
    """Remove a person's link for one provider and namespace."""
    console = Console(highlight=False)

    async def _go() -> None:
        workspace = (parse_platform(platform), external_id)
        async with build_runtime(load_settings()) as rt:
            await identity_unlink(rt, console, workspace, person, account)

    run_cli(_go(), console=console)


@identity_app.command("list")
def list_command(
    platform: _PLATFORM,
    external_id: _WORKSPACE,
    person: Annotated[str | None, typer.Argument(help="Only this person's links.")] = None,
    as_json: Annotated[bool, JSON_OPTION] = False,
) -> None:
    """The workspace's links, or one person's."""
    console = Console(highlight=False)

    async def _go() -> None:
        workspace = (parse_platform(platform), external_id)
        async with build_runtime(load_settings()) as rt:
            await identity_list(rt, console, workspace, person, as_json=as_json)

    run_cli(_go(), console=console)
