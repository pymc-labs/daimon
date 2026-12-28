"""Account-link import through the cutover CLI and the real store."""

from __future__ import annotations

import json
import re
import uuid
from pathlib import Path

import pytest
from daimon.adapters.cli.commands.cutover import cutover_app, links
from daimon.core.stores import external_ids, github_person_identity
from daimon.core.stores.external_ids import EMAIL, GITHUB, GITHUB_PAIRING, ExternalId
from daimon.core.stores.identity import (
    find_platform_principal,
    get_or_create_platform_principal,
)
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner

WORKSPACE = "900000000000000002"
CLI = CliRunner(env={"COLUMNS": "300"})
KEY = "sk-live-4eC39HqLyjWDarjtT1zdp7dc"
"""Shaped like a secret, and a plain identifier by the old rule: it must never be printed."""


class Lines(list[str]):
    def __call__(self, line: str) -> None:
        self.append(line)


def _counts(out: Lines) -> str:
    """The summary's numbers, the same words for a dry run and a real run."""
    return " ".join(re.findall(r"\d+", out[-1]))


def _identity(person: str, provider: str, subject: str, workspace: str = "") -> dict[str, str]:
    return {"person": person, "provider": provider, "workspace": workspace, "subject": subject}


def test_a_malformed_link_identifier_is_named_by_position_through_the_cli(tmp_path: Path) -> None:
    secret = "token sk-synthetic-secret"
    tenant = "00000000-0000-0000-0000-000000000001"
    path = tmp_path / "export.json"

    path.write_text(json.dumps({"people": [_person(secret)], "identities": []}))
    bad = CLI.invoke(cutover_app, ["links", "import", "--tenant", tenant, "--export", str(path)])
    assert bad.exit_code == 2 and "people[0]: id: not an identifier" in bad.output
    assert "sk-synthetic" not in bad.output


def _person(person: str, *, email: str | None = None, **over: object) -> dict[str, object]:
    return {"id": person, "kind": "user", "status": "active", "email": email, **over}


def _user(n: int) -> str:
    return f"7300000000000002{n:02d}"


async def test_account_links_import_once_and_never_replace_a_link(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db, workspace_id=WORKSPACE)
        accounts: dict[int, uuid.UUID] = {}
        for n in (0, 1, 3, 4, 5, 6, 8, 10, 11):
            account = await make_account(db, tenant=tenant)
            accounts[n] = account.id
            for user in (n, 12) if n == 11 else (n,):
                # Two chat ids of one account.
                await make_platform_principal(
                    db, platform="discord", external_id=_user(user), tenant=tenant, account=account
                )
        # One person's own email; another account's email.
        for n, value in ((1, "own@example.com"), (3, "taken@example.com")):
            await external_ids.link(
                db, tenant_id=tenant.id, account_id=accounts[n],
                tie=ExternalId(EMAIL, value, "google_sign_in"),
            )  # fmt: skip
    export = links.parse_export(
        {
            "people": [
                _person("p0", email=" A0@Example.com"),
                _person("p1", email="b1@example.com"),
                _person("p2", email="c2@example.com"),
                _person("p3"),
                _person("p4"),
                _person("p5", email="e5@example.com", status="suspended"),
                _person("p6", email="f6@example.com", kind="service"),
                _person(KEY),
                _person("p8", email="h8@example.com"),
                _person("p9"),
                _person("p10", email="Taken@Example.com"),
                _person("p11", email="k11@example.com"),
                _person("p12", email="l12@example.com"),
            ],
            "identities": [
                *(_identity(f"p{n}", "discord", _user(n)) for n in (0, 1, 2, 3, 4, 5, 6, 8, 10, 11, 12)),
                _identity(KEY, "discord", _user(7), workspace="1"),
                _identity("p9", "discord", _user(8)),
                _identity("p0", GITHUB, "101"),
                _identity(KEY, GITHUB, "101"),
                _identity("p0", EMAIL, "a0@EXAMPLE.com"),
                _identity("p1", GITHUB, "202"),
                _identity("p2", GITHUB, "303"),
                _identity("p3", GITHUB, "505"),
                _identity("p4", GITHUB, "0505"),
                _identity("p1", GITHUB, "202"),
            ],
        }
    )  # fmt: skip

    async def run(dry_run: bool) -> Lines:
        out = Lines()
        code = await links.run_import(
            sessions, out, tenant_id=tenant.id, export=export, dry_run=dry_run
        )
        assert code == 1
        assert not any("@" in line or KEY in line for line in out), "no email or key is printed"
        return out

    dry = await run(dry_run=True)
    async with sessions() as db:
        assert await external_ids.get(db, account_id=accounts[0], kind=EMAIL) is None
    out = await run(dry_run=False)
    assert _counts(out) == _counts(dry) == "2 2 0 10 1 0", "a dry run says what the run does"
    who = {n: f"discord user {_user(n)}" for n in range(13)}
    for line in (
        f"{who[0]}: email: linked",
        f"{who[1]}: github: linked",
        f"{who[2]}: email: held until they first write",
        f"{who[2]}: github: held until they first write",
        f"{who[0]}: github: for a person: the export gives this github to more than one person",
        f"{who[1]}: email: for a person: they have another email; kept",
        f"{who[3]}: github: for a person: the export gives this github to more than one person",
        f"{who[5]}: email: for a person: the source does not mark them active or invited",
        f"{who[4]}: github: for a person: the GitHub account's number is not written plainly",
        f"{who[6]}: email: for a person: not a person in the source (a service account)",
        f"{who[8]}: email: for a person: the export gives their chat id to another person too",
        f"{who[10]}: email: for a person: another account here has it; kept",
        f"{who[11]}: email: for a person: two people in the export are one account here",
    ):
        assert line in out, line
    async with sessions() as db:
        email = await external_ids.get(db, account_id=accounts[0], kind=EMAIL)
        assert email is not None and (email.value, email.how) == ("a0@example.com", "imported")
        own = await external_ids.get(db, account_id=accounts[1], kind=EMAIL)
        assert own is not None and own.value == "own@example.com", "a person's own link stays"
        held = await external_ids.held(
            db, tenant_id=tenant.id, platform="discord", platform_user_id=_user(2)
        )
        assert [(t.kind, t.value) for t in held] == [(EMAIL, "c2@example.com"), (GITHUB, "303")]

    again = await run(dry_run=False)
    assert _counts(again) == "0 0 4 10 1 0", "nothing twice"


async def test_a_first_message_gives_no_link_that_running_the_import_again_would_not(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db, workspace_id=WORKSPACE)
    export = links.parse_export(
        {
            "people": [
                _person("p0", email="a0@example.com"),
                _person("p1", email="b1@example.com"),
                _person("p2", email="c2@example.com"),
                _person("p3", email="d3@example.com", status="suspended"),
                _person("p4", email="same@example.com"),
                _person("p5", email="same@example.com"),
            ],
            "identities": [
                *(_identity(f"p{n}", "discord", _user(n)) for n in range(6)),
                # One person with two chat ids.
                _identity("p2", "discord", _user(12)),
                _identity("p0", GITHUB, "101"),
            ],
        }
    )

    async def run() -> Lines:
        out = Lines()
        await links.run_import(sessions, out, tenant_id=tenant.id, export=export, dry_run=False)
        return out

    async def emails(accounts: dict[int, uuid.UUID]) -> dict[int, str]:
        async with sessions() as db:
            found = {
                n: await external_ids.get(db, account_id=a, kind=EMAIL) for n, a in accounts.items()
            }
        return {n: tie.value for n, tie in found.items() if tie is not None}

    assert _counts(await run()) == "0 4 0 3 0 0"
    async with sessions.begin() as db:
        # Someone else took p1's email before p1 first wrote.
        taker = await make_account(db, tenant=tenant)
        own = ExternalId(EMAIL, "b1@example.com", "google_sign_in")
        await external_ids.link(db, tenant_id=tenant.id, account_id=taker.id, tie=own)
    accounts: dict[int, uuid.UUID] = {}
    for n in range(6):
        async with sessions.begin() as db:
            principal = await get_or_create_platform_principal(
                db, tenant_id=tenant.id, platform="discord", external_id=_user(n)
            )
        accounts[n] = principal.account_id
    first = await emails(accounts)
    assert first == {0: "a0@example.com"}

    out = await run()

    who = f"discord user {_user(0)}"
    assert f"{who}: email: already there" in out and f"{who}: github: already there" in out
    # The export knows that p2's two chat ids are one person; the held links do not.
    assert await emails(accounts) == {**first, 2: "c2@example.com"}


async def test_a_newer_export_settles_the_links_an_earlier_import_still_holds(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db, workspace_id=WORKSPACE)
        other = await make_tenant(db, workspace_id="900000000000000003")
        linked = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, platform="discord", external_id=_user(9), tenant=tenant, account=linked
        )

    def export(people: list[dict[str, object]], *more: dict[str, str]) -> links.Export:
        named = [_identity(str(p["id"]), "discord", _user(int(str(p["id"])[1:]))) for p in people]
        return links.parse_export({"people": people, "identities": [*named, *more]})

    async def run(tenant_id: uuid.UUID, found: links.Export, *, dry_run: bool = False) -> Lines:
        out = Lines()
        await links.run_import(sessions, out, tenant_id=tenant_id, export=found, dry_run=dry_run)
        return out

    async def held(tenant_id: uuid.UUID) -> dict[tuple[int, str], str]:
        async with sessions() as db:
            return {
                (n, tie.kind): tie.value
                for n in range(10)
                for tie in await external_ids.held(
                    db, tenant_id=tenant_id, platform="discord", platform_user_id=_user(n)
                )
            }

    old = export(
        [_person(f"p{n}", email=f"old{n}@example.com") for n in (*range(8), 9)],
        _identity("p0", GITHUB, "101"),
    )
    for tenant_id in (tenant.id, other.id):
        await run(tenant_id, old)
    async with sessions.begin() as db:
        # Held by an admin, not by an import; and an email someone else took since.
        await external_ids.hold(
            db, tenant_id=tenant.id, platform="discord", platform_user_id=_user(8),
            tie=ExternalId(EMAIL, "admin8@example.com", "admin"),
        )  # fmt: skip
        taker = await make_account(db, tenant=tenant)
        await external_ids.link(
            db, tenant_id=tenant.id, account_id=taker.id,
            tie=ExternalId(EMAIL, "old3@example.com", "google_sign_in"),
        )  # fmt: skip
    before = {tenant_id: await held(tenant_id) for tenant_id in (tenant.id, other.id)}

    new = export(
        [
            _person("p0", email="old0@example.com"),
            _person("p1", email="old1@example.com", status="suspended"),
            _person("p3", email="old3@example.com"),
            _person("p4", email="same@example.com"),
            _person("p5", email="same@example.com"),
            _person("p6", email="new6@example.com"),
            _person("p7"),
            _person("p8", email="old8@example.com", status="suspended"),
            _person("p9", email="old9@example.com", status="suspended"),
        ],
        # Named here only for another workspace, so this one's held link is not settled.
        _identity("p7", "discord", _user(2), workspace="1"),
    )
    dry = await run(tenant.id, new, dry_run=True)
    assert await held(tenant.id) == before[tenant.id], "a dry run removes nothing"
    out = await run(tenant.id, new)

    assert _counts(out) == _counts(dry) == "0 1 1 7 0 7"
    refused, not_given = "this export's link is for a person", "this export does not give it"
    for n, kind, why in (
        (0, GITHUB, not_given),
        (1, EMAIL, refused),
        (3, EMAIL, refused),
        (4, EMAIL, refused),
        (5, EMAIL, refused),
        (6, EMAIL, not_given),
        (7, EMAIL, not_given),
    ):
        who = f"discord user {_user(n)}"
        assert f"{who}: {kind}: held link removed: {why}" in out
        assert f"{who}: {kind}: held link would be removed: {why}" in dry
    assert (
        f"discord user {_user(2)}: email: for a person: held by an earlier import, "
        "and this export does not name them; kept"
    ) in out
    assert await held(tenant.id) == {
        (0, EMAIL): "old0@example.com",
        (2, EMAIL): "old2@example.com",
        (6, EMAIL): "new6@example.com",
        (8, EMAIL): "admin8@example.com",
    }
    assert await held(other.id) == before[other.id], "another workspace's held links stay"
    async with sessions() as db:
        email = await external_ids.get(db, account_id=linked.id, kind=EMAIL)
    assert email is not None and email.value == "old9@example.com", "an account's link stays"
    assert not any("@" in line for line in [*out, *dry]), "no email is printed"


async def test_a_removed_link_does_not_come_back_through_the_persons_second_chat_id(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db, workspace_id=WORKSPACE)

    async def run(*users: int) -> Lines:
        found = links.parse_export(
            {
                "people": [_person("p1", email="c@example.com")],
                "identities": [_identity("p1", "discord", _user(n)) for n in users],
            }
        )
        out = Lines()
        await links.run_import(sessions, out, tenant_id=tenant.id, export=found, dry_run=False)
        return out

    async def first_message(user: int) -> uuid.UUID:
        async with sessions.begin() as db:
            principal = await get_or_create_platform_principal(
                db, tenant_id=tenant.id, platform="discord", external_id=_user(user)
            )
        return principal.account_id

    await run(2)  # The first export knows one chat id of theirs; they write from the other.
    account = await first_message(1)
    out = await run(1, 2)
    assert _counts(out) == "1 0 0 0 0 0", "the held link is on the account now, not removed"

    async with sessions.begin() as db:
        assert await external_ids.held_by_import(db, tenant_id=tenant.id, platform="discord") == []
        assert await external_ids.unlink(db, account_id=account, kind=EMAIL) == "c@example.com"
    second = await first_message(2)
    async with sessions() as db:
        assert await external_ids.get(db, account_id=second, kind=EMAIL) is None


async def test_a_link_the_same_run_added_is_not_reported_as_removed(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db, workspace_id=WORKSPACE)
        await external_ids.hold(
            db, tenant_id=tenant.id, platform="discord", platform_user_id=_user(1),
            tie=ExternalId(EMAIL, "admin@example.com", "admin"),
        )  # fmt: skip
    export = links.parse_export(
        {
            "people": [_person("p1", email="new@example.com")],
            "identities": [_identity("p1", "discord", _user(n)) for n in (1, 2)],
        }
    )
    for dry_run in (True, False):
        out = Lines()
        await links.run_import(sessions, out, tenant_id=tenant.id, export=export, dry_run=dry_run)
        assert _counts(out) == "0 0 0 1 0 0"
        assert "people[0]: email: for a person: they have another email; kept" in out
    async with sessions() as db:
        assert await external_ids.held_by_import(db, tenant_id=tenant.id, platform="discord") == []


@pytest.mark.parametrize(
    ("during", "counts", "why"),
    [
        ("one chat id writes", "2 0 0 0 0 0", None),
        ("the second chat id writes", "2 0 0 0 0 0", None),
        ("the second chat id wrote before", "2 0 0 0 0 0", None),
        ("both chat ids write", "1 0 0 1 0 0", "their chat ids are 2 accounts here"),
        ("joins another account", "1 0 0 1 0 0", "two people in the export are one account here"),
    ],
)
async def test_an_account_made_during_the_import_is_seen_when_its_link_is_written(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    during: str,
    counts: str,
    why: str | None,
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db, workspace_id=WORKSPACE)
        other = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, platform="discord", external_id=_user(0), tenant=tenant, account=other
        )
    export = links.parse_export(
        {
            "people": [_person("p0"), _person("p1", email="a@example.com")],
            "identities": [
                _identity("p0", "discord", _user(0)),
                _identity("p0", GITHUB, "101"),
                *(_identity("p1", "discord", _user(n)) for n in (1, 2)),
            ],
        }
    )
    opened: list[AsyncSession] = []
    writers = {"both chat ids write": (1, 2), "one chat id writes": (1,)}.get(during, (2,))

    async def write_now() -> None:
        async with sessions.begin() as db:
            if during == "joins another account":
                await make_platform_principal(
                    db, platform="discord", external_id=_user(1), tenant=tenant, account=other
                )
                return
            for user in writers:
                await get_or_create_platform_principal(
                    db, tenant_id=tenant.id, platform="discord", external_id=_user(user)
                )

    class WrittenDuring(AsyncSession):
        async def __aenter__(self) -> WrittenDuring:
            opened.append(self)
            if (
                len(opened) == 2 and "before" not in during
            ):  # The import has looked everyone up, and now writes.
                await write_now()
            await super().__aenter__()
            return self

    if "before" in during:
        await write_now()
    importing = async_sessionmaker(
        bind=sessions.kw["bind"], class_=WrittenDuring, expire_on_commit=False
    )
    out = Lines()
    await links.run_import(importing, out, tenant_id=tenant.id, export=export, dry_run=False)

    assert _counts(out) == counts
    assert why is None or f"people[1]: email: for a person: {why}" in out
    async with sessions() as db:
        holders = await external_ids.accounts_with(
            db, tenant_id=tenant.id, kind=EMAIL, value="a@example.com"
        )
        if why is None:
            writer = await find_platform_principal(
                db, tenant_id=tenant.id, platform="discord", external_id=_user(writers[0])
            )
            assert writer is not None and holders == [writer.account_id]
            assert (
                await external_ids.personal_email(
                    db,
                    tenant_id=tenant.id,
                    account_id=writer.account_id,
                    platform_user_id=_user(writers[0]),
                )
                == "a@example.com"
            ), "readable for the chat id they write from"
        else:
            assert holders == []
        assert await external_ids.held_by_import(db, tenant_id=tenant.id, platform="discord") == []


@pytest.mark.parametrize(
    ("how", "stamped", "corrected"),
    [("imported", 1, True), ("imported", 2, False), ("imported", 3, False), ("admin", 1, False)],
)
async def test_the_next_import_corrects_a_link_it_stamped_with_the_persons_other_chat_id(
    schema_sessionmaker: async_sessionmaker[AsyncSession], how: str, stamped: int, corrected: bool
) -> None:
    """The account is chat id 2's. Chat id 3 is not in the export."""
    sessions = schema_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db, workspace_id=WORKSPACE)
        account = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, platform="discord", external_id=_user(2), tenant=tenant, account=account
        )
        tie = ExternalId(EMAIL, "a@example.com", how, None, "discord", _user(stamped))
        await external_ids.link(db, tenant_id=tenant.id, account_id=account.id, tie=tie)
    export = links.parse_export(
        {
            "people": [_person("p1", email="a@example.com")],
            "identities": [_identity("p1", "discord", _user(n)) for n in (1, 2)],
        }
    )

    async def run(*, dry_run: bool = False) -> tuple[Lines, str | None]:
        out = Lines()
        await links.run_import(sessions, out, tenant_id=tenant.id, export=export, dry_run=dry_run)
        async with sessions() as db:
            found = await external_ids.get(db, account_id=account.id, kind=EMAIL)
        assert found is not None and (found.value, found.how) == ("a@example.com", how)
        return out, found.platform_user_id

    already = "people[0]: email: already there"
    words = "people[0]: email: {}: it named another chat id of theirs"
    dry, unchanged = await run(dry_run=True)
    assert unchanged == _user(stamped)
    assert (words.format("would be corrected") if corrected else already) in dry
    out, now = await run()
    assert now == _user(2 if corrected else stamped)
    assert (words.format("corrected") if corrected else already) in out
    assert (already in out) is not corrected
    assert already in (await run())[0], "nothing twice"


async def test_held_links_of_unnamed_people_without_a_numeric_id_are_counted_with_a_query(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db, platform="slack", workspace_id="T0AAAAAA1")

    async def run(*people: int) -> Lines:
        found = links.parse_export(
            {
                "people": [_person(f"p{n}", email=f"a{n}@example.com") for n in people],
                "identities": [_identity(f"p{n}", "slack", f"U0AAAAAA{n}") for n in people],
            }
        )
        out = Lines()
        await links.run_import(sessions, out, tenant_id=tenant.id, export=found, dry_run=False)
        return out

    await run(1, 2, 3)
    out = await run(3)

    assert _counts(out) == "0 0 1 2 0 0"
    assert (
        "slack: email: for a person: 2 links held by an earlier import for chat users this "
        "export does not name; kept"
    ) in out
    (line,) = [line for line in out if "SELECT" in line]
    assert not any("U0AAAAAA" in each for each in out), "a chat id that is not a number stays out"
    query = line[line.index("SELECT") :]
    async with sessions() as db:
        rows = (await db.execute(text(query))).all()
    assert sorted(tuple(row) for row in rows) == [
        ("U0AAAAAA1", "email"),
        ("U0AAAAAA2", "email"),
        ("U0AAAAAA3", "email"),
    ]


def test_a_links_export_refuses_what_it_cannot_read_safely() -> None:
    def fails(doc: object, says: str) -> None:
        with pytest.raises(links.ExportError) as err:
            links.parse_export(doc)
        assert says in str(err.value)

    fails({"people": []}, "identities: give a JSON list")
    fails({"people": [_person("p", email="not an email")], "identities": []}, "people[0]: email")
    fails({"people": [_person("p"), _person("p")], "identities": []}, "people[1]: id: the same")
    fails(
        {"people": [_person("p")], "identities": [_identity("q", GITHUB, "1")]},
        "identities[0]: person: not in people",
    )
    fails(
        {"people": [_person("p")], "identities": [_identity("p", "Git-Hub", "1")]},
        "identities[0]: provider: not a provider name",
    )
    fails(
        {"people": [_person("p")], "identities": [_identity("p", GITHUB_PAIRING, "1")]},
        "provider: imported GitHub accounts use github",
    )


@pytest.mark.parametrize("attached", (False, True))
async def test_import_refuses_a_second_github_number_for_a_paired_person(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    attached: bool,
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        admin = await make_account(db, tenant=tenant)
        person = await make_account(db, tenant=tenant) if attached else None
        if person is not None:
            await make_platform_principal(
                db,
                platform="discord",
                external_id=_user(0),
                tenant=tenant,
                account=person,
            )
        await github_person_identity.pair(
            db,
            tenant_id=tenant.id,
            account_id=person.id if person else None,
            platform="discord",
            platform_user_id=_user(0),
            github_user_id=999,
            login="paired",
            made_by=admin.id,
        )
    export = links.parse_export(
        {
            "people": [_person("p0")],
            "identities": [
                _identity("p0", "discord", _user(0)),
                _identity("p0", GITHUB, "777"),
            ],
        }
    )
    out = Lines()
    await links.run_import(sessions, out, tenant_id=tenant.id, export=export, dry_run=False)
    assert any("this person already has a GitHub pairing" in line for line in out)
    async with sessions() as db:
        if person is not None:
            assert await external_ids.get(db, account_id=person.id, kind=GITHUB) is None
        else:
            held = await external_ids.held(
                db, tenant_id=tenant.id, platform="discord", platform_user_id=_user(0)
            )
            assert all(tie.kind != GITHUB for tie in held)


async def test_import_refuses_a_github_number_held_as_an_admin_pairing(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        holder = await make_account(db, tenant=tenant)
        await github_person_identity.pair(
            db,
            tenant_id=tenant.id,
            account_id=holder.id,
            platform="discord",
            platform_user_id=_user(1),
            github_user_id=777,
            login="holder",
            made_by=holder.id,
        )
    export = links.parse_export(
        {
            "people": [_person("p0")],
            "identities": [
                _identity("p0", "discord", _user(0)),
                _identity("p0", GITHUB, "777"),
            ],
        }
    )
    out = Lines()
    await links.run_import(sessions, out, tenant_id=tenant.id, export=export, dry_run=False)
    assert any("another person here has this GitHub account" in line for line in out)
    async with sessions() as db:
        assert not await external_ids.held(
            db, tenant_id=tenant.id, platform="discord", platform_user_id=_user(0)
        )
