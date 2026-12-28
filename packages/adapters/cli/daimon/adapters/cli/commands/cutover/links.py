"""The link import: who each of the source system's people is elsewhere, as Daimon's account
links (`stores.external_ids`): their company email, their GitHub account's number, and each
other account the source holds for them.

The export holds the source's people and the shared `identities` (`source`); the code knows
its shape, the file holds the content:

    {"people": [{"id": "<person id>", "kind": "user", "status": "active",
                 "email": "<company email or null>"}],
     "identities": [{"person": "<person id>", "provider": "github", "workspace": "",
                     "subject": "<the id at the provider>"}]}

A person is found in Daimon by their chat user id (an identity whose provider is the
workspace's chat app). Each of their other identities becomes a link of that kind
(`github` holds the account's number), and their email a link of kind `email`.

Every value is first put in its one spelling (`external_ids.normal_value`: an email trimmed
and lowercased, a GitHub number in plain decimal), so two spellings are one value. A GitHub
number the export did not write plainly goes to a person.

Before any workspace is chosen, the whole export is checked for claims it cannot settle: one
account elsewhere, or one chat user id, given to two people, or two values of one kind for
one person. Those go to a person, in every workspace. Then, for this workspace, each link is
written in its own transaction with `external_ids.add_if_free`: onto the person's account,
or held for their chat user id until their account exists (`external_ids.apply_pending`). A
link on an account is never replaced or removed: the same value is "already there" (an
imported one that names a chat id of theirs which is not the account's is corrected), another
value goes to a person, and a link someone makes at the same moment wins. A value another
account here already holds goes to a person too. Running it again adds nothing; a dry run
writes each link the same way and rolls it back.

A newer export settles what an earlier import still holds here. For each chat user the
export names, an imported held link is removed when this export refuses it or no longer gives
it, and none of the kind stays once the person's account has it. A held link for a chat user
it does not name stays and goes to a person: a chat id with no
workspace holds on every server, so the export cannot say which workspaces it covers, and
"not named" is not proof that the person is gone. Held links an import did not write
(`how` is not `IMPORTED`) stay.

What it prints: numeric chat user ids (else the identity's position, or for people the export
does not name a count and the query that lists them), people by their position (`people[3]`),
link kinds, counts and fixed reasons. Never an email, an account
value, a source person id or a token.
"""

from __future__ import annotations

import uuid
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable, Collection, Iterable
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Final, Literal

import structlog
from daimon.adapters.cli.commands.cutover import source
from daimon.adapters.cli.commands.cutover.source import ExportError, Identity
from daimon.core.errors import StoreError
from daimon.core.stores import external_ids
from daimon.core.stores.domain import CHAT_PLATFORMS, TenantRow
from daimon.core.stores.external_ids import (
    EMAIL,
    GITHUB,
    GITHUB_PAIRING,
    IMPORTED,
    ExternalId,
    normal_value,
)
from daimon.core.stores.github_person_identity import GitHubNumberHeld, require_available
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ["ExportError", "Export", "Person", "load_export", "parse_export", "run_import"]
_log = structlog.get_logger(__name__)

IMPORTABLE: Final = frozenset({"active", "invited"})
"""The source's person statuses whose links are carried."""


@dataclass(frozen=True)
class Person:
    id: str
    kind: str
    status: str
    email: str | None
    position: int = 0

    def shown(self) -> str:
        return f"people[{self.position}]"


@dataclass(frozen=True)
class Export:
    people: list[Person]
    identities: list[Identity]


def parse_export(doc: object) -> Export:
    """The export, checked strictly before anything is read or written."""
    people: list[Person] = []
    first: dict[str, int] = {}
    for i, row in enumerate(source.rows(doc, "people")):
        entry = f"people[{i}]"
        person_id = source.ident(entry, row, "id")
        if person_id in first:
            raise ExportError(f"{entry}: id: the same as people[{first[person_id]}].")
        first[person_id] = i
        email = row.get("email")
        if email is not None:
            try:
                email = normal_value(EMAIL, email) if isinstance(email, str) else None
            except ValueError:
                email = None
            if email is None:
                raise ExportError(f"{entry}: email: not an email address.")
        people.append(
            Person(
                person_id,
                source.kind(entry, row, "kind"),
                source.kind(entry, row, "status"),
                email,
                i,
            )
        )
    found = source.identities(doc)
    for identity in found:
        if identity.provider == GITHUB_PAIRING:
            raise ExportError(
                f"identities[{identity.position}]: provider: imported GitHub accounts use github."
            )
        if identity.person not in first:
            raise ExportError(f"identities[{identity.position}]: person: not in people.")
    return Export(people, found)


def load_export(path: Path) -> Export:
    try:
        return parse_export(source.read(path))
    except ExportError as exc:
        raise ExportError(f"{path}: {exc}") from exc


# ---- Planning, over the whole export -----------------------------------------------------------


@dataclass(frozen=True)
class _Link:
    """One link the export gives: its value in its one spelling (`normal_value`), and why a
    person decides when the export did not write it that way."""

    person: str
    kind: str
    value: str
    problem: str | None = None


def _link(identity: Identity) -> _Link:
    raw = identity.subject.strip()
    try:
        value = normal_value(identity.provider, raw)
    except ValueError:
        return _Link(identity.person, identity.provider, raw, f"not a {identity.provider} value")
    if identity.provider == GITHUB and value != raw:
        why = "the GitHub account's number is not written plainly"
        return _Link(identity.person, identity.provider, value, why)
    return _Link(identity.person, identity.provider, value)


def _links(export: Export) -> list[_Link]:
    """Every link the export gives, once each after normalising its value; a link one of
    whose spellings is not plain keeps that problem."""
    out: dict[tuple[str, str, str], _Link] = {}
    found = [_Link(p.id, EMAIL, p.email) for p in export.people if p.email]
    found += [_link(i) for i in export.identities if i.provider not in CHAT_PLATFORMS]
    for link in found:
        key = (link.person, link.kind, link.value.lower())
        if key not in out or (link.problem and not out[key].problem):
            out[key] = link
    return list(out.values())


def _unsettled(export: Export, links: Iterable[_Link]) -> dict[tuple[str, str], str]:
    """(person, kind) pairs the export cannot settle, over the whole export, with why."""
    links = list(links)
    holders: dict[tuple[str, str], set[str]] = defaultdict(set)
    values: dict[tuple[str, str], set[str]] = defaultdict(set)
    for link in links:
        holders[link.kind, link.value.lower()].add(link.person)
        values[link.person, link.kind].add(link.value.lower())
    chat: dict[tuple[str, str], set[str]] = defaultdict(set)
    for i in export.identities:
        if i.provider in CHAT_PLATFORMS:
            chat[i.provider, i.subject].add(i.person)
    shared_chat = {p for people in chat.values() if len(people) > 1 for p in people}
    out: dict[tuple[str, str], str] = {}
    for link in links:
        key = (link.person, link.kind)
        if link.person in shared_chat:
            out[key] = "the export gives their chat id to another person too"
        elif link.problem:
            out[key] = link.problem
        elif len(values[key]) > 1:
            out[key] = f"the export gives them more than one {link.kind}"
        elif len(holders[link.kind, link.value.lower()]) > 1:
            out[key] = f"the export gives this {link.kind} to more than one person"
    return out


def _skipped(person: Person) -> str | None:
    if person.kind != "user":
        return "not a person in the source (a service account)"
    if person.status not in IMPORTABLE:
        return "the source does not mark them active or invited"
    return None


# ---- Importing ---------------------------------------------------------------------------------

Outcome = Literal[
    "linked", "held", "already", "corrected", "person", "unnamed", "elsewhere", "dropped"
]
"""`corrected`: an import's link on the account named a chat id of theirs that is not the
account's. `unnamed`: a link held for a chat user the export does not name, whose id is not a number
and so is counted, not printed. It is for a person too."""


_REFUSED: Final = "this export's link is for a person"
_NOT_GIVEN: Final = "this export does not give it"
_TWO_PEOPLE: Final = "two people in the export are one account here"


def _two_accounts(accounts: Collection[uuid.UUID]) -> str:
    return f"their chat ids are {len(accounts)} accounts here"


@dataclass(frozen=True)
class Result:
    """What became of one link: whose, which kind, and why when a person must look or when
    a held one went."""

    who: str
    kind: str
    outcome: Outcome
    why: str = ""


@dataclass(frozen=True)
class _Target:
    """Where a person's links go here: their account, or their chat ids until it exists."""

    who: str
    account: uuid.UUID | None
    users: tuple[str, ...]


def _named(tenant: TenantRow, export: Export) -> dict[str, Identity]:
    """The chat users here that the export names, by chat user id."""
    return {
        i.subject: i
        for i in reversed(export.identities)
        if i.provider == tenant.platform and i.workspace in ("", tenant.external_id)
    }


async def _accounts(
    session: AsyncSession, tenant: TenantRow, users: Iterable[str]
) -> dict[str, uuid.UUID]:
    """The account each of these chat users has here, for those who have one."""
    found = {
        user: await find_platform_principal(
            session, tenant_id=tenant.id, platform=tenant.platform, external_id=user
        )
        for user in users
    }
    return {user: principal.account_id for user, principal in found.items() if principal}


async def _target(
    session: AsyncSession, tenant: TenantRow, export: Export, person: Person
) -> _Target | str | None:
    """None: no chat id here. A string: why a person decides."""
    here = [
        i
        for i in export.identities
        if i.person == person.id
        and i.provider == tenant.platform
        and i.workspace in ("", tenant.external_id)
    ]
    users = sorted({i.subject for i in here})
    if not users:
        return None
    who = f"{tenant.platform} user {here[0].shown()}" if len(users) == 1 else person.shown()
    accounts = set((await _accounts(session, tenant, users)).values())
    if len(accounts) > 1:
        return f"{who}: {_two_accounts(accounts)}"
    return _Target(who, accounts.pop() if accounts else None, tuple(users))


async def _write(
    session: AsyncSession,
    tenant: TenantRow,
    target: _Target,
    link: _Link,
    others: Collection[uuid.UUID],
) -> list[Result]:
    """Add one link, once the held ones it settles have gone. The person may have first written
    since `_target` looked, so their account is looked up again here. `others` are the accounts
    the export's people had then."""

    async def drop(*, keep: str | None = None) -> list[str]:
        return await external_ids.drop_held_by_import(
            session,
            tenant_id=tenant.id,
            platform=tenant.platform,
            platform_user_ids=target.users,
            kind=link.kind,
            keep=keep,
        )

    def dropped(gone: Collection[str], why: str) -> list[Result]:
        return [Result(target.who, link.kind, "dropped", why)] * len(gone)

    async def refuse(why: str) -> list[Result]:
        return [Result(target.who, link.kind, "person", why), *dropped(await drop(), _REFUSED)]

    own = await _accounts(session, tenant, target.users)
    accounts = set(own.values())
    if len(accounts) > 1:
        return await refuse(_two_accounts(accounts))
    account = next(iter(accounts), None)
    if target.account is None and account in others:
        return await refuse(_TWO_PEOPLE)
    if link.kind == GITHUB:
        if (
            account is not None
            and await external_ids.get(session, account_id=account, kind=GITHUB_PAIRING) is not None
        ):
            return await refuse("this person already has a GitHub pairing; kept")
        for user in target.users:
            held = await external_ids.held(
                session, tenant_id=tenant.id, platform=tenant.platform, platform_user_id=user
            )
            if any(tie.kind == GITHUB_PAIRING for tie in held):
                return await refuse("this person already has a GitHub pairing; kept")
        try:
            await require_available(
                session,
                tenant_id=tenant.id,
                github_user_id=int(link.value),
                account_id=account,
                platform=tenant.platform,
                platform_user_ids=target.users,
            )
        except GitHubNumberHeld:
            _log.warning("identity.import_github_held_elsewhere", tenant_id=str(tenant.id))
            return await refuse("another person here has this GitHub account; kept")
    holders = await external_ids.accounts_with(
        session, tenant_id=tenant.id, kind=link.kind, value=link.value
    )
    if any(a != account for a in holders):
        return await refuse("another account here has it; kept")
    not_given = dropped(await drop(keep=link.value), _NOT_GIVEN)
    # A link on an account names a chat id of that account: its reader refuses any other.
    users = target.users if account is None else tuple(own)[:1]
    added: set[str] = set()
    there: list[ExternalId] = []
    for user in users:
        tie = ExternalId(link.kind, link.value, IMPORTED, None, tenant.platform, user)
        found = await external_ids.add_if_free(
            session, tenant_id=tenant.id, account_id=account, tie=tie
        )
        if found is not None:
            there.append(found)
        elif account is None:
            added.add(user)
    if any(t.value.lower() != link.value.lower() for t in there):
        kept = Result(target.who, link.kind, "person", f"they have another {link.kind}; kept")
        gone = [user for user in await drop() if user not in added]
        return [kept, *not_given, *dropped(gone, _REFUSED)]
    if account is not None:
        # On the account now. Held for a second chat id of theirs, it could come back there
        # after it was removed from the account on purpose.
        await drop()
        stamp = there[0].platform_user_id if there else None
        if stamp in target.users and stamp not in own:
            corrected = await external_ids.correct_imported_chat_id(
                session,
                account_id=account,
                tie=ExternalId(link.kind, link.value, IMPORTED, None, tenant.platform, users[0]),
                wrong=stamp,
            )
            if corrected:
                return [Result(target.who, link.kind, "corrected"), *not_given]
    if len(there) == len(users):
        return [Result(target.who, link.kind, "already"), *not_given]
    return [Result(target.who, link.kind, "held" if account is None else "linked"), *not_given]


async def _settle_held(
    session: AsyncSession,
    tenant: TenantRow,
    named: dict[str, Identity],
    planned: set[tuple[str, str]],
    refused: set[tuple[str, str]],
) -> list[Result]:
    """Remove the imported held links of the chat users the export names that no planned link
    is for; the ones of chat users it does not name are for a person."""
    results: list[Result] = []
    for tie in await external_ids.held_by_import(
        session, tenant_id=tenant.id, platform=tenant.platform
    ):
        user = tie.platform_user_id
        if user is None or (user, tie.kind) in planned:
            continue
        identity = named.get(user)
        if identity is None:
            if source.numeric(user):
                who = f"{tenant.platform} user {user}"
                why = "held by an earlier import, and this export does not name them; kept"
                results.append(Result(who, tie.kind, "person", why))
            else:
                results.append(Result(tenant.platform, tie.kind, "unnamed"))
            continue
        gone = await external_ids.drop_held_by_import(
            session,
            tenant_id=tenant.id,
            platform=tenant.platform,
            platform_user_ids=[user],
            kind=tie.kind,
        )
        why = _REFUSED if (identity.person, tie.kind) in refused else _NOT_GIVEN
        who = f"{tenant.platform} user {identity.shown()}"
        results += [Result(who, tie.kind, "dropped", why)] * len(gone)
    return results


async def import_links(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    export: Export,
    *,
    dry_run: bool,
) -> list[Result]:
    """Settle the whole export, find where each person of this workspace goes, then write
    each link in its own transaction, then settle what an earlier import still holds (each
    rolled back with `dry_run`)."""
    links = _links(export)
    unsettled = _unsettled(export, links)
    people = {p.id: p for p in export.people}
    results: list[Result] = []
    planned: list[tuple[_Target, _Link]] = []
    async with sessions() as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None or tenant.archived_at is not None:
            raise StoreError("Select an active tenant.")
        targets: dict[str, _Target | str | None] = {}
        for person in dict.fromkeys(link.person for link in links):
            targets[person] = await _target(session, tenant, export, people[person])
    accounts = Counter(t.account for t in targets.values() if isinstance(t, _Target) and t.account)
    for link in links:
        target = targets[link.person]
        if target is None:
            results.append(Result(people[link.person].shown(), link.kind, "elsewhere"))
        elif isinstance(target, str):
            who, _, why = target.partition(": ")
            results.append(Result(who, link.kind, "person", why))
        elif why := _skipped(people[link.person]) or unsettled.get((link.person, link.kind)):
            results.append(Result(target.who, link.kind, "person", why))
        elif target.account is not None and accounts[target.account] > 1:
            results.append(Result(target.who, link.kind, "person", _TWO_PEOPLE))
        else:
            planned.append((target, link))
    named = _named(tenant, export)
    here = {(user, link.kind) for target, link in planned for user in target.users}
    refused = {(link.person, link.kind) for link in links} - {
        (link.person, link.kind) for _, link in planned
    }
    steps: list[Callable[[AsyncSession], Awaitable[list[Result]]]] = [
        partial(_write, tenant=tenant, target=target, link=link, others=set(accounts))
        for target, link in planned
    ]
    steps.append(partial(_settle_held, tenant=tenant, named=named, planned=here, refused=refused))
    for step in steps:
        async with sessions() as session:
            tx = await session.begin()
            try:
                results += await step(session)
            except BaseException:
                await tx.rollback()
                raise
            await (tx.rollback() if dry_run else tx.commit())
    return results


async def run_import(
    sessions: async_sessionmaker[AsyncSession],
    out: Callable[[str], None],
    *,
    tenant_id: uuid.UUID,
    export: Export,
    dry_run: bool,
) -> int:
    """Import and say what became of each link; 1 when one is left for a person."""
    results = await import_links(sessions, tenant_id, export, dry_run=dry_run)
    said = {
        "linked": "would be linked" if dry_run else "linked",
        "held": "would be held" if dry_run else "held until they first write",
        "already": "already there",
    }
    for r in results:
        if r.outcome in said:
            out(f"{r.who}: {r.kind}: {said[r.outcome]}")
        elif r.outcome == "person":
            out(f"{r.who}: {r.kind}: for a person: {r.why}")
        elif r.outcome == "corrected":
            now = "would be corrected" if dry_run else "corrected"
            out(f"{r.who}: {r.kind}: {now}: it named another chat id of theirs")
        elif r.outcome == "dropped":
            gone = "would be removed" if dry_run else "removed"
            out(f"{r.who}: {r.kind}: held link {gone}: {r.why}")
    unnamed = Counter((r.who, r.kind) for r in results if r.outcome == "unnamed")
    for (platform, kind), n in unnamed.items():
        out(
            f"{platform}: {kind}: for a person: {n} links held by an earlier import for chat "
            "users this export does not name; kept"
        )
    if unnamed:
        out(
            "Theirs are the ones not in the export among: "
            "SELECT platform_user_id, kind FROM pending_identity_links "
            f"WHERE tenant_id = '{tenant_id}' AND how = '{IMPORTED}'"
        )
    counted_as: dict[Outcome, Outcome] = {"unnamed": "person", "corrected": "already"}
    count = Counter(counted_as.get(r.outcome, r.outcome) for r in results)
    verb = "Would link" if dry_run else "Linked"
    out(
        f"{verb} {count['linked']} account links; {count['held']} held for people with no "
        f"account yet; {count['already']} already there; {count['person']} for a person; "
        f"{count['elsewhere']} for another workspace. "
        f"{count['dropped']} held links {'would be removed' if dry_run else 'removed'}."
        + (" Nothing was written." if dry_run else "")
    )
    return 1 if count["person"] else 0
