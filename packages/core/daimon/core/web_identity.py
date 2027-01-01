"""Who a web person is: a verified Discord, Slack or Microsoft sign-in, the people (one per
workspace) it acts as, and the principal their turns, spend and memory run as.

A sign-in proves a chat account (`VerifiedIdentity`); this module maps it to person
rows, one per workspace the account is in and Daimon is installed in, each running as
the account's chat principal. Only the platform id ever links, never an email. The one
exception is a guest's Google sign-in, which has no chat account: Google's confirmed
address finds the guests invited by it (`resolve_google_visitors`).
"""

from __future__ import annotations

import uuid
from collections.abc import Collection
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Final, Literal, NoReturn

import structlog
from daimon.core.access_policy import Standing, standing_of
from daimon.core.authz import Subject
from daimon.core.channel_audience import audience_mode
from daimon.core.config import WebProvider
from daimon.core.errors import UserFacingError
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.hub_identity import resolve_hub_tenants
from daimon.core.permissions import WEB_PLACE_PREFIX
from daimon.core.spend_gate import SpendPerson, spend_person_of_account
from daimon.core.stores import external_ids, spend_allowances, usage_events, web_audit
from daimon.core.stores import tenants as tenants_store
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores import web_identities as identities_store
from daimon.core.stores import web_people as people_store
from daimon.core.stores import web_roles as roles_store
from daimon.core.stores.access_policy import AccessPolicyUnreadable, internal_role_ids
from daimon.core.stores.domain import ChatPlatform, ChatStandingRow, Role, WebPersonRow
from daimon.core.stores.identity import (
    create_platform_principal,
    find_platform_principal,
    list_platform_principals_for_accounts,
)
from daimon.core.stores.workspace_members import member_role_ids
from daimon.core.turn_hold import RequesterOrg
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class WebSignInRefused(UserFacingError):
    """The sign-in is valid but may not enter; the message is safe to show the person."""


def _refuse_no_workspace() -> NoReturn:
    raise WebSignInRefused("Daimon isn't in any of your workspaces yet. Ask an admin.")


@dataclass(frozen=True, slots=True)
class VerifiedIdentity:
    """What a sign-in proved about the person who just signed in."""

    provider: WebProvider
    subject: str
    display_name: str
    # (workspace id, workspace name) pairs the sign-in vouches for.
    workspaces: tuple[tuple[str, str], ...] = ()
    # The chat platform's own id for the person, when `subject` also names the workspace
    # (Slack and Teams ids are only unique within one).
    platform_user_id: str | None = None
    # Only a sign-in whose provider vouches for one (Microsoft, Google) carries an email.
    email: str | None = None
    # False when a workspace name is only a stand-in the sign-in could not look up: it
    # names a new person's row but never replaces a stored name.
    workspace_names_proven: bool = True

    @property
    def chat_user_id(self) -> str:
        """The id the person's chat principal carries."""
        return self.platform_user_id or self.subject


# The platform each sign-in proves an id on: Microsoft accounts are Teams people.
PLATFORM_OF: Final[dict[WebProvider, ChatPlatform]] = {
    "discord": "discord",
    "slack": "slack",
    "microsoft": "teams",
}


async def resolve_web_people(
    session_factory: async_sessionmaker[AsyncSession], *, identity: VerifiedIdentity
) -> list[WebPersonRow]:
    """A member row in every workspace the chat account is in and Daimon is installed in,
    created on first sign-in.

    The person runs as their platform principal there, the one the chat adapters use,
    so spend, memory and roles are the same on the web as in chat.
    """
    if identity.provider == "google":
        return await resolve_google_visitors(session_factory, identity=identity)
    tenants = await resolve_hub_tenants(
        session_factory,
        platform=PLATFORM_OF[identity.provider],
        platform_user_id=identity.chat_user_id,
        workspaces=identity.workspaces,
    )
    if not tenants:
        _refuse_no_workspace()
    people: list[WebPersonRow] = []
    async with session_factory() as session, session.begin():
        for tenant in tenants:
            person = await people_store.upsert_member(
                session,
                tenant_id=tenant.tenant_id,
                account_id=tenant.account_id,
                display_name=identity.display_name,
                workspace_name=tenant.workspace_name,
                email=identity.email,
                new_person_id=uuid.uuid4(),
                rename_workspace=identity.workspace_names_proven,
            )
            await identities_store.link_identity(
                session,
                tenant_id=tenant.tenant_id,
                person_id=person.id,
                provider=identity.provider,
                issuer="",
                subject=identity.subject,
                label=identity.display_name,
                groups=(),
            )
            people.append(person)
    return people


async def resolve_google_visitors(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    identity: VerifiedIdentity,
    org_workspaces: Collection[uuid.UUID] = (),
) -> list[WebPersonRow]:
    """The active guests a confirmed Google account signs in as, one per workspace.

    Where the account is already pinned (`web_identities`) that guest signs in. In every
    other workspace, the oldest active guest with the account's email and no Google
    sign-in yet is pinned to it, so a later sign-in never depends on the email again.
    In each of `org_workspaces` (an org domain's account) still without one, a new guest
    is made and pinned. Members never match, by email or otherwise: they sign in with
    their chat account.
    """
    email = identity.email
    assert email is not None, "a Google identity carries its confirmed email"
    async with session_factory() as session, session.begin():
        pins = await identities_store.find_identity(
            session, provider="google", issuer="", subject=identity.subject
        )
        pinned = await people_store.get_people(session, person_ids=[p.person_id for p in pins])
        reached = [p for p in pinned if p.kind == "visitor" and p.status == "active"]
        held = {p.tenant_id for p in pins}
        found = await people_store.list_visitors_without_sign_in(
            session, email=email, provider="google"
        )
        covered = held | {p.tenant_id for p in found}
        for tenant_id in org_workspaces:
            if tenant_id in covered or await tenants_store.get_tenant(session, tenant_id) is None:
                continue
            found.append(
                await people_store.create_guest(
                    session, tenant_id=tenant_id, email=email, invited_by=None
                )
            )
        for person in found:
            if person.tenant_id in held:
                continue
            held.add(person.tenant_id)
            await identities_store.link_identity(
                session,
                tenant_id=person.tenant_id,
                person_id=person.id,
                provider="google",
                issuer="",
                subject=identity.subject,
                label=identity.display_name,
                groups=(),
            )
            reached.append(person)
    if not reached:
        _refuse_no_workspace()
    return sorted(reached, key=lambda p: (p.created_at, p.id))


async def _has_history(session: AsyncSession, person: WebPersonRow, user_id: str) -> bool:
    """Whether anything is recorded under the person's own `web` id: chats, spend or limits."""
    if await chat_store.list_threads(session, person_id=person.id):
        return True
    if await usage_events.turn_count_for_user_in_tenant_since(
        session, tenant_id=person.tenant_id, platform_user_id=user_id, since=_EPOCH
    ):
        return True
    allowances = await spend_allowances.list_for_tenant(session, tenant_id=person.tenant_id)
    return any(a.subject_kind == "person" and a.subject_id == user_id for a in allowances)


async def link_web_identity(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    person: WebPersonRow,
    identity: VerifiedIdentity,
    now: datetime,
) -> WebPersonRow:
    """Link a chat account to a signed-in person, proven by signing in with it.

    Only the platform id links, never an email. A chat id Daimon has not seen yet joins
    the person's account. One it has seen has its own account; the person moves onto it
    only if nothing is recorded under their own `web` id, since merging two accounts'
    spend and memory is an admin's call.
    """
    user_id = identity.chat_user_id
    platform = PLATFORM_OF[identity.provider]
    async with session_factory() as session, session.begin():
        tenant = await tenants_store.get_tenant(session, person.tenant_id)
        workspace_ids = {workspace_id for workspace_id, _ in identity.workspaces}
        if tenant is None or tenant.platform != platform or tenant.external_id not in workspace_ids:
            raise WebSignInRefused("This account isn't in this workspace.")
        known = await identities_store.find_identity(
            session, provider=identity.provider, issuer="", subject=identity.subject
        )
        if any(row.tenant_id == tenant.id and row.person_id != person.id for row in known):
            raise WebSignInRefused("This account is linked to someone else. Ask an admin.")
        principal = await find_platform_principal(
            session, tenant_id=tenant.id, platform=platform, external_id=user_id
        )
        if principal is None:
            await create_platform_principal(
                session,
                tenant_id=tenant.id,
                platform=platform,
                external_id=user_id,
                account_id=person.account_id,
            )
        elif principal.account_id != person.account_id:
            if await _has_history(session, person, str(person.id)):
                raise WebSignInRefused("This account already has its own history. Ask an admin.")
            taken = await people_store.get_person_for_account(
                session, tenant_id=tenant.id, account_id=principal.account_id
            )
            if taken is not None:
                raise WebSignInRefused("This account is linked to someone else. Ask an admin.")
            carried = await _carry_role(session, tenant.id, person.account_id, principal.account_id)
            await people_store.update_person(
                session, person_id=person.id, account_id=principal.account_id
            )
            if carried is not None:
                await web_audit.record(
                    session,
                    tenant_id=tenant.id,
                    actor_account_id=principal.account_id,
                    action="Moved role to linked account",
                    target=web_audit.PERSON_LABEL,
                    target_person_id=person.id,
                    detail=carried.capitalize(),
                    at=now,
                )
            await web_audit.record(
                session,
                tenant_id=tenant.id,
                actor_account_id=principal.account_id,
                action="Switched account on link",
                target=web_audit.PERSON_LABEL,
                target_person_id=person.id,
                detail=identity.provider.capitalize(),
                at=now,
            )
        await identities_store.link_identity(
            session,
            tenant_id=tenant.id,
            person_id=person.id,
            provider=identity.provider,
            issuer="",
            subject=identity.subject,
            label=identity.display_name,
            groups=(),
        )
        linked = await people_store.get_person(session, tenant_id=tenant.id, person_id=person.id)
        assert linked is not None
        await external_ids.apply_pending(
            session,
            tenant_id=tenant.id,
            platform=platform,
            platform_user_id=user_id,
            account_id=linked.account_id,
            github_only=True,
        )
    assert linked is not None
    return linked


async def _carry_role(
    session: AsyncSession, tenant_id: uuid.UUID, old: uuid.UUID, new: uuid.UUID
) -> str | None:
    """Move a web role off the account the person leaves, unless the new one ranks higher.

    The role the new account holds afterwards, or None when the old one held none."""
    grant = await roles_store.get_workspace_role(session, tenant_id=tenant_id, account_id=old)
    if grant is None:
        return None
    current = await roles_store.get_workspace_role(session, tenant_id=tenant_id, account_id=new)
    role = "owner" if "owner" in (grant, current) else "admin"
    if current != "owner":
        await roles_store.set_workspace_role(
            session,
            tenant_id=tenant_id,
            account_id=new,
            role=role,
            granted_by_account_id=None,
        )
    await roles_store.delete_workspace_role(session, tenant_id=tenant_id, account_id=old)
    return role


WebRoleName = Literal["owner", "admin", "member", "visitor"]
"""A person's role in their workspace, highest first."""

TeamStanding = Literal["team", "outside", "unknown"]
"""Whether a person sets Daimon up with the team. `unknown`: nothing could say just now."""

#: Platforms whose principal a linked web person runs as, so spend and memory stay theirs.
_LINKABLE: Final = ("discord", "slack", "teams")


def thread_key(thread_id: uuid.UUID) -> str:
    """The thread id a web chat is recorded under, in turns, spend and bindings."""
    return f"{WEB_PLACE_PREFIX}{thread_id}"


def place_of(person_id: uuid.UUID) -> str:
    """The place a person's chats are in. One per person, so what a place records (a
    shared channel, a hold, memory) never crosses from one person to another. Surface
    checks use `Surface.WEB`, never this id."""
    return f"{WEB_PLACE_PREFIX}{person_id}"


def person_of(place: str) -> uuid.UUID | None:
    """The person whose chats are in `place` (`place_of`), or None for any other place."""
    try:
        return uuid.UUID(place.removeprefix(WEB_PLACE_PREFIX))
    except ValueError:
        return None


@dataclass(frozen=True)
class WebPrincipal:
    """Who a person's turns run as, and how admission sees them."""

    platform: str
    external_id: str
    role: Role
    org: RequesterOrg
    home_id: str | None
    groups: frozenset[str] = frozenset()
    # Who is spending, for allowances: every id, group and invite of the person's account.
    # None until `with_spend_person`, so listings never pay for it; the gate then resolves it.
    spend_person: SpendPerson | None = None
    # A linked Discord account's roles, from the member mirror; unknown (None) refuses
    # any role rule.
    role_ids: tuple[str, ...] = ()
    verified_membership: bool | None = None

    @property
    def subject(self) -> Subject:
        return Subject(
            is_admin=self.role is Role.ADMIN,
            platform_user_id=self.external_id,
            client=self.org is not RequesterOrg.HOST,
            role_ids=self.role_ids,
            verified_membership=self.verified_membership,
        )


async def linked_identity(session: AsyncSession, person: WebPersonRow) -> tuple[str, str]:
    """`(platform, user id)` a person's turns and spend are recorded under.

    A member who linked a chat account runs as it; a visitor never does, and anyone else
    runs as their own `web` id. The first link by platform order and age, so a second
    link never moves spend between ids.
    """
    if person.kind == "visitor":
        return "web", str(person.id)
    linked = await chat_identity(session, tenant_id=person.tenant_id, account_id=person.account_id)
    return linked or ("web", str(person.id))


async def chat_identity(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_id: uuid.UUID
) -> tuple[str, str] | None:
    """`(platform, user id)` of the account's first chat principal in the tenant, if any."""
    found = await chat_identities(session, tenant_id=tenant_id, account_ids=[account_id])
    return found.get(account_id)


async def chat_identities(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_ids: Collection[uuid.UUID]
) -> dict[uuid.UUID, tuple[str, str]]:
    """`chat_identity` of each account that has one, in one read."""
    linked = [
        p
        for p in await list_platform_principals_for_accounts(
            session, tenant_id=tenant_id, account_ids=account_ids
        )
        if p.platform in _LINKABLE
    ]
    # Later keys win, so each account keeps its first by platform order and age.
    ordered = sorted(linked, key=lambda p: (_LINKABLE.index(p.platform), p.created_at))
    return {p.account_id: (p.platform, p.external_id) for p in reversed(ordered)}


async def principal_of(
    session: AsyncSession,
    person: WebPersonRow,
    role: WebRoleName,
    *,
    groups: frozenset[str] = frozenset(),
) -> WebPrincipal:
    """A linked chat account, with a Discord one's roles, if the person has one, else their
    own `web` principal."""
    platform, external_id = await linked_identity(session, person)
    visitor = person.kind == "visitor"
    org = RequesterOrg.OTHER if visitor else RequesterOrg.HOST
    roles: tuple[str, ...] | None = None
    if not visitor and platform == "discord":
        roles = await member_role_ids(session, tenant_id=person.tenant_id, user_id=external_id)
        standing = await linked_standing(session, tenant_id=person.tenant_id, role_ids=roles)
        # One the list says nothing about is an outsider here, as in `requester_standing`.
        org = RequesterOrg.HOST if standing == "internal" else RequesterOrg.OUTSIDER
    return WebPrincipal(
        platform=platform,
        external_id=external_id,
        role=Role.ADMIN if role in ("owner", "admin") else Role.USER,
        org=org,
        home_id=f"invite:{person.invite_id}" if visitor else None,
        groups=groups,
        role_ids=roles or (),
        verified_membership=True if roles is not None else None,
    )


async def linked_standing(
    session: AsyncSession, *, tenant_id: uuid.UUID, role_ids: Collection[str] | None
) -> Standing:
    """Whether a member linked to a Discord account holds an internal role (`standing_of`);
    `internal` for everyone in a server whose `audience_hold` is not `on`. The web has no
    Discord client, so the member list is the only source: `role_ids` is what the caller read
    there, None when it says nothing."""
    if await audience_mode(session, FeaturePlace(tenant_id, "discord")) != "on":
        return "internal"
    return standing_of(role_ids, await internal_role_ids(session, tenant_id=tenant_id))


async def team_standing(
    session: AsyncSession, person: WebPersonRow, role: WebRoleName, chat: ChatStandingRow | None
) -> TeamStanding:
    """Whether `person`, whose chat account is `chat`, sets Daimon up with the team. An admin
    does whatever their chat roles. A visitor never does, nor a member Slack places in another
    workspace (`foreign_home_id`), nor one `linked_standing` finds no internal role for.
    Access settings that can't be read are `unknown`: nothing is set up, and the rest works."""
    if role in ("owner", "admin"):
        return "team"
    if person.kind == "visitor":
        return "outside"
    if chat is None:
        return "team"
    if chat.foreign_home_id is not None:
        return "outside"
    if chat.platform != "discord":
        return "team"
    try:
        standing = await linked_standing(
            session, tenant_id=person.tenant_id, role_ids=chat.role_ids
        )
    except AccessPolicyUnreadable:
        # The person must still get in, to chat or to move to another workspace.
        _log.warning("web.standing_unreadable", tenant_id=str(person.tenant_id))
        return "unknown"
    if standing == "unknown":
        return "unknown"
    return "team" if standing == "internal" else "outside"


async def with_spend_person(
    session: AsyncSession, person: WebPersonRow, principal: WebPrincipal
) -> WebPrincipal:
    """`principal` with who is spending resolved, for the paths that run a spend gate."""
    spend_person = await spend_person_of_account(
        session,
        tenant_id=person.tenant_id,
        account_id=person.account_id,
        platform_user_id=principal.external_id,
    )
    return replace(principal, spend_person=spend_person)
