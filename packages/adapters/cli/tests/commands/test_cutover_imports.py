"""`daimon cutover` imports: the source system's routine approvals and account links, matched
to this workspace, dry run and real run alike, run twice. Synthetic workspace and exports."""

from __future__ import annotations

import json
import re
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
from daimon.adapters.cli.commands.cutover import (
    approvals,
    cutover_app,
    links,
    run_install,
    run_undo,
)
from daimon.adapters.cli.commands.cutover.names import parse_table
from daimon.core.mcp_identity import routine_revision
from daimon.core.stores import external_ids, prompt_backups, routine_approvals
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.external_ids import EMAIL, GITHUB, ExternalId
from daimon.core.stores.routines import get_routine
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_routine,
    make_tenant,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner

WORKSPACE = "900000000000000002"
OWNER = "730000000000000011"
ADMIN = "730000000000000012"
NAMES: dict[str, object] = {
    "servers": {"old-tools": "the new tools"},
    "renames": {"acme_send": "acme_post", "acme_list": "acme_find"},
    "gone": {"acme_purge": "nothing: purge is not built in"},
    "after_server": [],
}
TABLE = parse_table(NAMES)
# Another names file: it would send `acme_send` elsewhere, and the import must not use it.
OTHER = parse_table({**NAMES, "renames": {"acme_send": "acme_wrong", "acme_list": "acme_find"}})
CLI = CliRunner(env={"COLUMNS": "300"})
KEY = "sk-live-4eC39HqLyjWDarjtT1zdp7dc"
"""Shaped like a secret, and a plain identifier by the old rule: it must never be printed."""


class Lines(list[str]):
    def __call__(self, line: str) -> None:
        self.append(line)


def _counts(out: Lines) -> str:
    """The summary's numbers, the same words for a dry run and a real run."""
    return " ".join(re.findall(r"\d+", out[-1]))


def _revision(row: RoutineRow) -> str:
    return routine_revision(row, workspace=f"discord:{WORKSPACE}")


# ---- Approvals ---------------------------------------------------------------------------------


async def _routines(sessions: async_sessionmaker[AsyncSession]) -> dict[str, RoutineRow]:
    async with sessions.begin() as db:
        tenant = await make_tenant(db, workspace_id=WORKSPACE)
        for user in (OWNER, ADMIN):
            account = await make_account(db, tenant=tenant)
            await make_platform_principal(
                db, platform="discord", external_id=user, tenant=tenant, account=account
            )
        return {
            name: await make_routine(
                db, tenant=tenant, created_by_user_id=OWNER, trigger_message=text
            )
            for name, text in (
                ("reworded", "Each Monday run acme_send with the totals."),
                ("same", "Post the numbers."),
                ("changed", "Post the other numbers."),
                ("twice", "Post the last numbers."),
            )
        }


def _approval(old_id: str, row: RoutineRow | None, tool: str, **over: str) -> dict[str, str]:
    return {
        "id": old_id,
        "workspace": f"discord:{WORKSPACE}",
        "routine": str(row.id) if row else "not-a-routine",
        "tool": tool,
        "revision": _revision(row) if row else "0" * 64,
        "approved_by": "person-admin",
        "approved_at": "2026-12-01T10:00:00+00:00",
        **over,
    }


def _identity(person: str, provider: str, subject: str, workspace: str = "") -> dict[str, str]:
    return {"person": person, "provider": provider, "workspace": workspace, "subject": subject}


async def _current(sessions: async_sessionmaker[AsyncSession], row: RoutineRow) -> RoutineRow:
    async with sessions() as db:
        found = await get_routine(db, row.id, tenant_id=row.tenant_id)
    assert found is not None
    return found


async def test_approvals_import_once_with_the_recorded_names_and_list_the_rest(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    made = await _routines(sessions)
    reworded, same, changed, twice = (made[k] for k in ("reworded", "same", "changed", "twice"))
    tenant_id = reworded.tenant_id
    export = approvals.parse_export(
        {
            "approvals": [
                _approval("old-1", reworded, "acme_send"),
                _approval("old-2", same, "acme_list"),
                _approval("old-3", changed, "acme_other", revision="a" * 64),
                _approval("old-4", same, "acme_purge"),
                _approval("old-5", same, "acme_more", approved_by="person-gone"),
                _approval(KEY, None, "acme_other"),
                _approval("old-7", same, "acme_other", workspace="discord:1"),
                _approval("old-8", twice, "acme_other"),
                _approval("old-9", twice, "acme_other"),
            ],
            "identities": [
                _identity("person-admin", "discord", ADMIN),
                _identity("person-gone", "discord", "1"),
            ],
        }
    )

    async def run(table: object, dry_run: bool) -> Lines:
        out = Lines()
        assert isinstance(table, type(TABLE))
        code = await approvals.run_import(
            sessions, out, tenant_id=tenant_id, export=export, table=table, dry_run=dry_run
        )
        assert code == 1, "some are left for a person"
        return out

    # Before any rewording run, nothing proves the names file for an unchanged routine.
    out = await run(TABLE, dry_run=True)
    assert f"routine {same.id}: acme_list: for a person: no rewording run is recorded to prove the tool's new name" in out  # fmt: skip

    assert await run_install(
        sessions, Lines(), tenant_id=tenant_id, table=TABLE, operator="ops", run_id=None,
        dry_run=False,
    ) == 0  # fmt: skip

    # Another names file today: the reworded routine still takes its name from the record;
    # an unchanged routine's tool goes to a person.
    out = await run(OTHER, dry_run=True)
    assert f"routine {reworded.id}: acme_post: would be imported" in out
    assert f"routine {same.id}: acme_list: for a person: the names file is not the one the rewording used" in out  # fmt: skip

    dry = await run(TABLE, dry_run=True)
    assert dry[-1].endswith("Nothing was written.")
    async with sessions() as db:
        assert not await routine_approvals.live_approval(
            db, tenant_id=tenant_id, routine_id=reworded.id, tool="acme_post",
            routine_revision=_revision(await _current(sessions, reworded)),
        )  # fmt: skip

    out = await run(TABLE, dry_run=False)
    assert _counts(out) == _counts(dry) == "2 0 6 1", "a dry run says what the run does"
    assert f"routine {reworded.id}: acme_post: imported" in out, "under the recorded new name"
    assert f"routine {same.id}: acme_find: imported" in out
    for line in (
        f"routine {changed.id}: acme_other: for a person: the routine changed since it was approved",
        f"routine {same.id}: acme_purge: for a person: the tool has no successor",
        f"routine {same.id}: acme_more: for a person: the approver has no account in this workspace",
        "approval approvals[5]: acme_other: for a person: no such routine here",
        f"routine {twice.id}: acme_other: for a person: the export has 2 approvals for this routine and tool",
    ):  # fmt: skip
        assert line in out
    assert not any("Each Monday" in line or "numbers" in line for line in out), "no text"
    assert not any(KEY in line or "purge is not built in" in line for line in out)
    async with sessions() as db:
        got = await routine_approvals.live_approval(
            db, tenant_id=tenant_id, routine_id=reworded.id, tool="acme_post",
            routine_revision=_revision(await _current(sessions, reworded)),
        )  # fmt: skip
    assert got is not None and got.imported_from == "old-1"
    assert got.approved_at == datetime(2026, 12, 1, 10, tzinfo=UTC)

    out = await run(TABLE, dry_run=False)
    assert _counts(out) == "0 2 6 1", "nothing twice"


async def test_an_unchanged_routine_takes_the_names_of_a_complete_applied_run_only(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = schema_sessionmaker
    made = await _routines(sessions)
    same, tenant_id = made["same"], made["same"].tenant_id
    export = approvals.parse_export(
        {
            "approvals": [_approval("old-1", same, "acme_list")],
            "identities": [_identity("person-admin", "discord", ADMIN)],
        }
    )

    async def said() -> str:
        out = Lines()
        await approvals.run_import(
            sessions, out, tenant_id=tenant_id, export=export, table=TABLE, dry_run=True
        )
        return out[0]

    assert await run_install(
        sessions, Lines(), tenant_id=tenant_id, table=TABLE, operator="ops", run_id=None,
        dry_run=False,
    ) == 0  # fmt: skip
    assert await said() == f"routine {same.id}: acme_find: would be imported"
    unfinished = f"routine {same.id}: acme_list: for a person: the latest rewording run is unfinished or undone"  # fmt: skip
    async with sessions.begin() as db:
        run = await prompt_backups.latest_run(db, tenant_id=tenant_id)
        assert run is not None
        place = (await prompt_backups.load_run(db, tenant_id=tenant_id, run_id=run))[0].place
        await prompt_backups.mark(
            db, tenant_id=tenant_id, run_id=run, place=place, status="planned"
        )
    assert await said() == unfinished
    async with sessions.begin() as db:
        await prompt_backups.mark(
            db, tenant_id=tenant_id, run_id=run, place=place, status="written"
        )
    assert await run_undo(
        sessions, Lines(), tenant_id=tenant_id, operator="ops", run_id=None, dry_run=False
    ) == 0  # fmt: skip
    assert await said() == unfinished, "an undone run proves nothing"


@pytest.mark.parametrize(
    ("doc", "says"),
    [
        ({"approvals": []}, "identities: give a JSON list"),
        ({"approvals": [{"id": "a"}], "identities": []}, "approvals[0]: revision: give a"),
        (
            {"approvals": [_approval("a", None, "t"), _approval("a", None, "t")], "identities": []},
            "approvals[1]: id: the same as approvals[0]",
        ),
        (
            {"approvals": [_approval("a", None, "t", approved_at="2026-12-01")], "identities": []},
            "approvals[0]: approved_at: give a time zone",
        ),
        (
            {"approvals": [_approval("a", None, "send it\nnow")], "identities": []},
            "approvals[0]: tool: not a tool name",
        ),
    ],
)
def test_a_bad_approvals_export_fails_naming_the_entry(
    tmp_path: Path, doc: object, says: str
) -> None:
    path = tmp_path / "approvals.json"
    path.write_text(json.dumps(doc))
    with pytest.raises(approvals.ExportError, match="approvals.json: ") as err:
        approvals.load_export(path)
    assert says in str(err.value)


def test_a_malformed_identifier_is_named_by_position_through_the_cli(tmp_path: Path) -> None:
    secret = "token sk-synthetic-secret"
    tenant = "00000000-0000-0000-0000-000000000001"
    names = tmp_path / "names.json"
    names.write_text(json.dumps(NAMES))
    path = tmp_path / "export.json"

    def approvals_import(*rows: dict[str, str]) -> str:
        path.write_text(json.dumps({"approvals": list(rows), "identities": []}))
        bad = CLI.invoke(
            cutover_app,
            ["approvals", "import", "--tenant", tenant, "--export", str(path), "--names", str(names)],
        )  # fmt: skip
        assert bad.exit_code == 2
        assert "sk-synthetic" not in bad.output and "4eC39H" not in bad.output
        return bad.output

    assert "approvals[0]: id: not an identifier" in approvals_import(_approval(secret, None, "t"))
    assert "approvals[0]: tool: not a tool name" in approvals_import(_approval("a", None, KEY))
    path.write_text(json.dumps({"people": [_person(secret)], "identities": []}))
    bad = CLI.invoke(cutover_app, ["links", "import", "--tenant", tenant, "--export", str(path)])
    assert bad.exit_code == 2 and "people[0]: id: not an identifier" in bad.output
    assert "sk-synthetic" not in bad.output


# ---- Account links -----------------------------------------------------------------------------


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
    assert _counts(out) == _counts(dry) == "2 2 0 10 1", "a dry run says what the run does"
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
    assert _counts(again) == "0 0 4 10 1", "nothing twice"


def test_a_links_export_refuses_what_it_cannot_read_safely() -> None:
    def fails(doc: object, says: str) -> None:
        with pytest.raises(links.ExportError) as err:
            links.parse_export(doc)
        assert says in str(err.value)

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
