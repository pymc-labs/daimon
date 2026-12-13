"""Who is linked to GitHub, in two homes: the old tables, written on every path until a later
release drops them, and the account's `github` tie, read where `github_user_access` is On.
A link's tokens stay in the old table alone.

The contract half is found from the code:

- Only the link stores name the old tables. A file names them when it uses the model
  `GitHubUserLink` or `AccountGitHubLink` (by name, as an attribute or in an import), or
  when a string literal holds SQL naming `github_user_links` or `account_github_links`
  after FROM, JOIN, INTO, UPDATE, TABLE or USING (with or without ONLY), in any case,
  double-quoted or not, with or without a schema (`public.`, `"public".`). Not enforced:
  a name built at run time (joined strings, f-string parts, a variable), a table after a
  comma in a FROM list, and SQLAlchemy's `table("...")` with a bare name.
- Every module that calls the link stores is listed with what it uses them for.
- Only `stores.github_links` writes a tie's identity, and nothing calls the token copy
  (`copy_github_links`) while Daimon runs.

The rest takes the paths a link lives through: made before the switch and read after it, a
shared sign-in changed from a workspace still Off, an imported link, every workspace Off
again after On, unlink, erasure and a retiring workspace. In real sessions: a read that
never writes, the access pass under contention, and a token refresh meeting an unlink or a
retiring workspace, at Off and at On, in both orders.
"""

from __future__ import annotations

import ast
import asyncio
import random
import re
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import cache
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import httpx
import pytest
import structlog
from cryptography.fernet import Fernet, MultiFernet
from daimon.core import github_user_access
from daimon.core._models import (
    AccountExternalId,
    AccountGitHubLink,
    FeatureValue,
    GitHubAccessQueue,
    GitHubAccountAccess,
    GitHubUserLink,
    PendingIdentityLink,
)
from daimon.core.config import Settings
from daimon.core.github_credentials import decrypt_token
from daimon.core.github_requester_access import PermissionCache, linked_permissions
from daimon.core.privacy import collect_purge_preview
from daimon.core.purge import purge_account
from daimon.core.stores import external_ids, github_links
from daimon.core.stores import github_user_access as github_user_access_store
from daimon.core.stores.external_ids import GITHUB, IMPORTED, ExternalId
from daimon.core.stores.tenant_retirement import begin_retirement
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.factories import make_platform_principal, make_tenant
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

ROOT = Path(__file__).parents[4]
NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)
FERNET = MultiFernet([Fernet(Fernet.generate_key())])

# ---- Found from the code ----------------------------------------------------------------------

OLD_MODELS = frozenset({"GitHubUserLink", "AccountGitHubLink"})
_OLD_SQL = re.compile(
    r"\b(?:from|join|into|update|table|using)\s+(?:only\s+)?"
    r'(?:"?\w+"?\s*\.\s*)?"?(?:github_user_links|account_github_links)"?(?!\w)',
    re.I,
)
STORES = frozenset({"github_links", "github_personal_links"})

#: The product files that read or write the old tables, and why. `github_personal_links`, the
#: other link store, may too; it keeps only the sign-in invitations.
OWNERS: dict[str, str] = {
    "core/daimon/core/stores/github_links.py": "the link store: both homes",
    "core/daimon/core/stores/external_ids.py": (
        "`sync_github_identities` (who is linked) and `copy_github_links` (the tokens, once,"
        " in the release that drops the old tables)"
    ),
}
MAY = frozenset({*OWNERS, "core/daimon/core/stores/github_personal_links.py"})

#: Every product module that calls the link stores, and what it uses them for.
CALLERS: dict[str, str] = {
    "adapters/discord/daimon/adapters/discord/agent_setup/github_home.py": "setup screen status",
    "adapters/discord/daimon/adapters/discord/agent_setup/github_requests.py": "sign-in link",
    "adapters/mcp/daimon/adapters/mcp/oauth_github_personal.py": "the personal sign-in route",
    "adapters/mcp/daimon/adapters/mcp/tools/github_requests.py": "request tools: status, link",
    "adapters/mcp/daimon/adapters/mcp/tools/repo_memory.py": "the asker's GitHub account",
    "adapters/slack/daimon/adapters/slack/agent_setup/actions.py": "setup screen status",
    "core/daimon/core/github_connect_flow.py": "the requester's GitHub account",
    "core/daimon/core/github_notice_visibility.py": "the person's sign-in for a notice",
    "core/daimon/core/github_request_decisions.py": "status and sign-in link",
    "core/daimon/core/github_requester_access.py": "the sign-in's tokens and refresh",
    "core/daimon/core/github_user_access.py": "the access pass brings link ties in line",
    "core/daimon/core/privacy.py": "the delete-my-data preview's count",
    "core/daimon/core/purge.py": "erasure's count and the orphaned tokens",
    "core/daimon/core/stores/github_request_actions.py": "status",
    "core/daimon/core/stores/tenant_retirement.py": "a retiring workspace's links",
    "core/daimon/core/stores/tenants.py": "a deleted workspace's orphaned tokens",
}


_WORDS = tuple(
    w.lower() for w in (*OLD_MODELS, "github_user_links", "account_github_links", *STORES)
)


def mentions(text: str) -> bool:
    """The cheap pass before the AST, in any case."""
    lowered = text.lower()
    return any(w in lowered for w in _WORDS)


@cache
def _sources() -> dict[str, str]:
    """Each product file that names an old table or a link store at all, by path: a cheap
    pass before the AST."""
    files = [
        *(ROOT / "packages/core").glob("daimon/**/*.py"),
        *(ROOT / "packages/adapters").glob("*/daimon/**/*.py"),
        *(ROOT / "packages/testing").glob("daimon/**/*.py"),
        *(ROOT / "apps").glob("*/src/**/*.py"),
    ]
    found = {
        str(f.relative_to(ROOT)).removeprefix("packages/"): f.read_text() for f in sorted(files)
    }
    return {path: text for path, text in found.items() if mentions(text)}


def old_home_uses(source: str) -> list[int]:
    """The lines of `source` that name an old table's model, or a SQL string that reads or
    writes an old table."""

    def touches(node: ast.AST) -> bool:
        match node:
            case ast.Name(id=name) | ast.Attribute(attr=name):
                return name in OLD_MODELS
            case ast.ImportFrom(names=names):
                return any(a.name in OLD_MODELS for a in names)
            case ast.Constant(value=str(value)):
                return bool(_OLD_SQL.search(value))
            case _:
                return False

    return [getattr(n, "lineno", 0) for n in ast.walk(ast.parse(source)) if touches(n)]


def calls_link_stores(source: str) -> bool:
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.ImportFrom) and node.module:
            if node.module.removeprefix("daimon.core.stores.") in STORES:
                return True
            if node.module == "daimon.core.stores" and any(a.name in STORES for a in node.names):
                return True
        if isinstance(node, ast.Import) and any(
            a.name.removeprefix("daimon.core.stores.") in STORES for a in node.names
        ):
            return True
    return False


def test_only_the_link_stores_read_or_write_the_old_tables() -> None:
    found = {path: uses for path, text in _sources().items() if (uses := old_home_uses(text))}
    stray = {path: lines for path, lines in found.items() if path not in MAY}
    assert not stray, f"read or write a GitHub link through stores.github_links: {stray}"
    assert set(OWNERS) <= set(found), "an owner no longer names the old tables"


def test_every_caller_of_the_link_stores_is_listed() -> None:
    found = {path for path, text in _sources().items() if calls_link_stores(text)} - MAY
    assert found == set(CALLERS), (
        f"new: {sorted(found - set(CALLERS))}, gone: {sorted(set(CALLERS) - found)}"
    )


@pytest.mark.parametrize(
    ("source", "flagged"),
    [
        ("select(AccountGitHubLink.github_user_id)", True),
        ("from daimon.core._models import GitHubUserLink", True),
        ("models.GitHubUserLink", True),
        ('text("SELECT 1 FROM github_user_links WHERE 1")', True),
        ('text("delete from account_github_links")', True),
        ('text("UPDATE github_user_links SET login = 1")', True),
        ('text("INSERT INTO account_github_links VALUES (1)")', True),
        ('text("SELECT 1 FROM public.github_user_links")', True),
        ("text('SELECT 1 FROM \"account_github_links\" AS l')", True),
        ('text(\'select * from "public" . "github_user_links" u\')', True),
        ('text("SELECT 1 FROM GITHUB_USER_LINKS")', True),
        ('text("Delete From Only account_github_links")', True),
        ('text("DELETE FROM accounts USING account_github_links l")', True),
        ('text("LOCK TABLE github_user_links IN EXCLUSIVE MODE")', True),
        ('text("SELECT 1 FROM account_github_links_archive")', False),
        ("result.db.github_user_links", False),
        ('{"github_user_links": 1}', False),
    ],
)
def test_the_check_finds_a_direct_read_or_write(source: str, flagged: bool) -> None:
    assert bool(old_home_uses(source)) is flagged
    assert mentions(source) or not flagged, "the cheap pass keeps every file the check flags"


def test_only_the_link_store_writes_who_is_linked_and_nothing_runs_the_token_copy() -> None:
    def callers(name: str) -> set[str]:
        return {
            path
            for path, text in _sources().items()
            if f"{name}(" in text and path != "core/daimon/core/stores/external_ids.py"
        }

    assert callers("sync_github_identities") == {"core/daimon/core/stores/github_links.py"}
    assert not callers("copy_github_links"), "the token copy runs once, at the old tables' drop"
    store = ast.parse((ROOT / "packages/core/daimon/core/stores/github_links.py").read_text())
    [rotation] = [
        f
        for f in store.body
        if isinstance(f, ast.AsyncFunctionDef) and f.name == "rotate_user_tokens"
    ]
    called = {
        getattr(n.func, "id", getattr(n.func, "attr", ""))
        for n in ast.walk(rotation)
        if isinstance(n, ast.Call)
    }
    assert called <= {"update", "where", "values", "execute", "cast"}, (
        f"a token rotation writes `github_user_links` alone: {called}"
    )


#: Who the account is on GitHub, for comparing identities: at On it may be an imported
#: number that is another account's sign-in, so it never reaches a token.
IDENTITY_READER = "linked_github_identity"
#: The account's own sign-in: the one number a caller takes to a token.
SIGN_IN_READER = "signed_in_github_user_id"
#: Calls that find a sign-in's tokens by a GitHub account's number.
TOKEN_PATHS = frozenset(
    {"linked_permissions", "get_user", "get_user_for_update", "rotate_user_tokens"}
)
#: Every product caller of the identity reader, and what it compares.
IDENTITY_CALLERS: dict[str, str] = {
    "core/daimon/core/github_connect_flow.py": "the done page: is the installer the asker",
}
#: Every product caller of `linked_permissions`, which uses and refreshes a sign-in's tokens.
TOKEN_CALLERS: dict[str, str] = {
    "adapters/mcp/daimon/adapters/mcp/tools/repo_memory.py": "reading another repository",
}


def _name(call: ast.Call) -> str:
    return getattr(call.func, "id", getattr(call.func, "attr", ""))


def _calls(node: ast.AST, name: str) -> bool:
    return any(isinstance(n, ast.Call) and _name(n) == name for n in ast.walk(node))


def _bound_from(fn: ast.AST, reader: str) -> set[str]:
    """The names a function binds from a call to `reader`."""
    names: set[str] = set()
    for node in ast.walk(fn):
        match node:
            case ast.Assign(targets=targets, value=value) if _calls(value, reader):
                names |= {t.id for t in targets if isinstance(t, ast.Name)}
            case ast.AnnAssign(target=ast.Name(id=name), value=value) if value is not None and (
                _calls(value, reader)
            ):
                names.add(name)
            case ast.NamedExpr(target=ast.Name(id=name), value=value) if _calls(value, reader):
                names.add(name)
            case _:
                pass
    return names


def test_the_identity_only_reader_never_reaches_a_token() -> None:
    """Found from the code: in every product function, nothing bound from the identity
    reader, nor the reader's call itself, is an argument of a call that finds tokens; and
    every `linked_permissions` call takes its `user_id` from the sign-in reader."""
    wrong: list[str] = []
    identity_callers: set[str] = set()
    token_callers: set[str] = set()
    for path, source in _product_sources().items():
        if path == "core/daimon/core/stores/github_links.py":
            continue
        tree = ast.parse(source)
        if _calls(tree, IDENTITY_READER):
            identity_callers.add(path)
        if _calls(tree, "linked_permissions") and path != (
            "core/daimon/core/github_requester_access.py"
        ):
            token_callers.add(path)
        for fn in ast.walk(tree):
            if not isinstance(fn, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            identity = _bound_from(fn, IDENTITY_READER)
            signed_in = _bound_from(fn, SIGN_IN_READER)
            for call in (n for n in ast.walk(fn) if isinstance(n, ast.Call)):
                if _name(call) not in TOKEN_PATHS:
                    continue
                for arg in (*call.args, *(k.value for k in call.keywords)):
                    if _calls(arg, IDENTITY_READER) or any(
                        isinstance(n, ast.Name) and n.id in identity for n in ast.walk(arg)
                    ):
                        wrong.append(f"{path}:{call.lineno} {fn.name}")
                if _name(call) == "linked_permissions":
                    user = next((k.value for k in call.keywords if k.arg == "user_id"), None)
                    if not (isinstance(user, ast.Name) and user.id in signed_in):
                        wrong.append(f"{path}:{call.lineno} {fn.name}: user_id not a sign-in")
    assert not wrong, f"an identity reaches a token: {wrong}"
    assert identity_callers == set(IDENTITY_CALLERS)
    assert token_callers == set(TOKEN_CALLERS)


@cache
def _product_sources() -> dict[str, str]:
    """Each product file that names the identity reader or `linked_permissions`."""
    files = [
        *(ROOT / "packages/core").glob("daimon/**/*.py"),
        *(ROOT / "packages/adapters").glob("*/daimon/**/*.py"),
        *(ROOT / "packages/testing").glob("daimon/**/*.py"),
        *(ROOT / "apps").glob("*/src/**/*.py"),
    ]
    found = {
        str(f.relative_to(ROOT)).removeprefix("packages/"): f.read_text() for f in sorted(files)
    }
    return {
        path: text
        for path, text in found.items()
        if IDENTITY_READER in text or "linked_permissions" in text
    }


# ---- Both homes, path by path -----------------------------------------------------------------


async def _switch(session: AsyncSession, tenant_id: uuid.UUID, value: str | None) -> None:
    await session.execute(
        delete(FeatureValue).where(
            FeatureValue.tenant_id == tenant_id, FeatureValue.key == "github_user_access"
        )
    )
    if value is not None:
        session.add(
            FeatureValue(
                tenant_id=tenant_id,
                tier="workspace",
                key="github_user_access",
                value=value,
                surface="cli",
            )
        )
    await session.flush()


async def _person(
    session: AsyncSession, chat_id: str, *workspaces: str
) -> tuple[list[uuid.UUID], list[uuid.UUID]]:
    """A Discord person with an account in each named workspace: (tenants, accounts)."""
    tenants: list[uuid.UUID] = []
    accounts: list[uuid.UUID] = []
    for workspace in workspaces:
        tenant = await make_tenant(session, workspace_id=workspace)
        principal = await make_platform_principal(
            session, platform="discord", external_id=chat_id, tenant=tenant
        )
        tenants.append(tenant.id)
        accounts.append(principal.account_id)
    return tenants, accounts


async def _sign_in(
    session: AsyncSession, account_id: uuid.UUID, chat_id: str, number: int, token: str = "a1"
) -> None:
    await github_links.save_verified_link(
        session,
        intent_account_id=account_id,
        platform="discord",
        platform_user_id=chat_id,
        github_user_id=number,
        login=f"gh{number}",
        access_token=token,
        refresh_token=f"r-{token}",
        expires_in=3600,
        refresh_expires_in=86400,
        fernet=FERNET,
    )


async def _tie(session: AsyncSession, account_id: uuid.UUID) -> AccountExternalId | None:
    return await session.scalar(
        select(AccountExternalId)
        .where(AccountExternalId.account_id == account_id, AccountExternalId.kind == GITHUB)
        .execution_options(populate_existing=True)
    )


def _identity(tie: AccountExternalId | None) -> tuple[object, ...] | None:
    """What a tie says of who is linked; and that it holds no token."""
    if tie is None:
        return None
    assert (tie.encrypted_access_token, tie.encrypted_refresh_token) == (None, None)
    return (tie.value, tie.label, tie.how, tie.status, tie.link_generation)


async def _reads(session: AsyncSession, account_id: uuid.UUID) -> tuple[object, ...]:
    """What every reader of who is linked sees."""
    link = await github_links.get_account_link(session, account_id=account_id)
    return (
        await github_links.account_link_status(session, account_id=account_id),
        await github_links.account_link_is_broken(session, account_id=account_id),
        await github_links.linked_github_identity(session, account_id=account_id),
        None if link is None else link.model_dump(),
    )


async def test_a_link_made_before_the_switch_reads_the_same_after_it_and_back(
    db_session: AsyncSession,
) -> None:
    [tenant], [ana] = await _person(db_session, "730000000000000101", "w-before")
    await _sign_in(db_session, ana, "730000000000000101", 5101)
    assert await _tie(db_session, ana) is None, "Off writes no tie"
    before = await _reads(db_session, ana)
    assert before[:3] == ("gh5101", False, 5101)

    await _switch(db_session, tenant, "shadow")
    assert await _reads(db_session, ana) == before
    assert await github_links.sync_workspace(db_session, tenant_id=tenant) == (0, 0)
    assert await _tie(db_session, ana) is None, "Report only reads and writes as Off"

    await _switch(db_session, tenant, "on")
    assert await _reads(db_session, ana) == before, "no tie yet: the old home"
    assert await _tie(db_session, ana) is None, "a read writes nothing"
    assert await github_links.sync_workspace(db_session, tenant_id=tenant) == (1, 0)
    assert _identity(await _tie(db_session, ana)) == (
        "5101",
        "gh5101",
        "discord_oauth",
        "active",
        1,
    )
    assert await _reads(db_session, ana) == before, "the tie: the same answers"
    assert await github_links.sync_workspace(db_session, tenant_id=tenant) == (0, 0)

    # Made at On, read the old way: both homes are written.
    [later], [ben] = await _person(db_session, "730000000000000102", "w-after")
    await _switch(db_session, later, "on")
    await _sign_in(db_session, ben, "730000000000000102", 5102)
    assert _identity(await _tie(db_session, ben)) == (
        "5102",
        "gh5102",
        "discord_oauth",
        "active",
        1,
    )
    on = await _reads(db_session, ben)
    await _switch(db_session, later, None)
    assert await _reads(db_session, ben) == on


async def test_a_shared_sign_in_changed_from_a_workspace_still_off(
    db_session: AsyncSession,
) -> None:
    chat = "730000000000000201"
    (on, _), (here, there) = await _person(db_session, chat, "w-on", "w-off")
    await _switch(db_session, on, "on")
    await _sign_in(db_session, there, chat, 5201)  # from the workspace that is Off
    assert await _tie(db_session, there) is None, "Off writes no tie"
    assert _identity(await _tie(db_session, here)) == (
        "5201",
        "gh5201",
        "auto_attach_discord",
        "active",
        1,
    )

    assert await github_links.rotate_user_tokens(
        db_session,
        github_user_id=5201,
        expected_generation=1,
        encrypted_access_token=b"rotated",
        encrypted_refresh_token=b"rotated-refresh",
        access_expires_at=NOW + timedelta(hours=8),
        refresh_expires_at=NOW + timedelta(days=180),
    )
    tie = await _tie(db_session, here)
    assert tie is not None and tie.token_generation == 1, "a rotation writes no tie"
    user = await github_links.get_user(db_session, github_user_id=5201)
    assert user is not None and user.encrypted_access_token == b"rotated"

    await github_links.bump_link_generation(db_session, github_user_id=5201, broken=True)
    assert _identity(await _tie(db_session, here)) == (
        "5201",
        "gh5201",
        "auto_attach_discord",
        "broken",
        2,
    )
    assert await github_links.account_link_is_broken(db_session, account_id=here)
    assert await github_links.account_link_status(db_session, account_id=here) is None
    assert await _tie(db_session, there) is None, "and still nothing where it is Off"

    # The earlier release, run again in a rollback, writes the old home alone: the tie no
    # longer agrees, and reads go back to the old home.
    await db_session.execute(
        update(GitHubUserLink)
        .where(GitHubUserLink.github_user_id == 5201)
        .values(status="active", login="renamed", link_generation=3)
    )
    assert await github_links.account_link_status(db_session, account_id=here) == "renamed"
    assert await github_links.sync_workspace(db_session, tenant_id=on) == (1, 0)
    assert _identity(await _tie(db_session, here)) == (
        "5201",
        "renamed",
        "auto_attach_discord",
        "active",
        3,
    )


async def test_a_failure_bringing_ties_in_line_costs_the_tie_alone(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every switch Off, and the switch's own read fails after a sign-in: the sign-in is
    saved, the failure is logged once, and the transaction goes on."""
    [_], [ana] = await _person(db_session, "730000000000000231", "w-failing-read")

    async def broken(*_: object) -> bool:
        raise RuntimeError("the switch could not be read")

    with monkeypatch.context() as patch, structlog.testing.capture_logs() as logs:
        patch.setattr(github_links, "switch_on", broken)
        await _sign_in(db_session, ana, "730000000000000231", 5231)
    assert [e["event"] for e in logs] == ["github_links.tie_sync_failed"]
    assert await db_session.get(AccountGitHubLink, ana) is not None
    assert await github_links.account_link_status(db_session, account_id=ana) == "gh5231"


async def test_an_imported_link_reads_as_linked_with_no_sign_in_at_on_only(
    db_session: AsyncSession,
) -> None:
    [tenant], [carl] = await _person(db_session, "730000000000000251", "w-imported-read")
    tie = ExternalId(GITHUB, "5251", IMPORTED, "gh5251", "discord", "730000000000000251")
    await external_ids.add_if_free(db_session, tenant_id=tenant, account_id=carl, tie=tie)
    assert await _reads(db_session, carl) == (None, False, None, None)
    await _switch(db_session, tenant, "on")
    assert await _reads(db_session, carl) == (None, False, 5251, None)
    assert await github_links.sync_workspace(db_session, tenant_id=tenant) == (0, 0), "kept"
    await _sign_in(db_session, carl, "730000000000000251", 5252)
    assert _identity(await _tie(db_session, carl)) == (
        "5252",
        "gh5252",
        "discord_oauth",
        "active",
        1,
    ), "the person's own sign-in replaces it"


async def test_an_unlink_clears_both_homes_the_held_tie_and_what_github_said(
    db_session: AsyncSession,
) -> None:
    chat = "730000000000000301"
    [tenant], [ana] = await _person(db_session, chat, "w-unlink")
    await _switch(db_session, tenant, "on")
    await _sign_in(db_session, ana, chat, 5301)
    for model in (GitHubAccountAccess, GitHubAccessQueue):
        row = {"tenant_id": tenant, "account_id": ana, "repo_id": 9}
        if model is GitHubAccountAccess:
            row |= {"github_user_id": 5301, "level": "read", "checked_at": NOW}
            row |= {"fresh_until": NOW + timedelta(hours=1)}
        db_session.add(model(**row))
    for who in (chat, "730000000000000399"):
        await external_ids.hold(
            db_session,
            tenant_id=tenant,
            platform="discord",
            platform_user_id=who,
            tie=ExternalId(GITHUB, "5399", IMPORTED),
        )
    await db_session.flush()

    assert (
        await github_links.unlink_verified_identity(
            db_session, tenant_id=tenant, platform="discord", platform_user_id=chat, account_id=ana
        )
        == 1
    )
    assert await db_session.get(AccountGitHubLink, ana) is None
    assert await _tie(db_session, ana) is None
    assert await db_session.get(GitHubUserLink, 5301) is None, "no token left anywhere"
    for model in (GitHubAccountAccess, GitHubAccessQueue):
        assert not await db_session.scalar(select(func.count()).select_from(model)), model
    held = await db_session.scalars(select(PendingIdentityLink.platform_user_id))
    assert list(held) == ["730000000000000399"], "another person's held tie stays"
    assert await _reads(db_session, ana) == (None, False, None, None)


async def test_erasure_names_an_imported_link_and_a_retiring_workspace_clears_both_homes(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    [tenant], [carl] = await _person(db_session, "730000000000000401", "w-imported")
    tie = ExternalId(GITHUB, "5401", IMPORTED, None, "discord", "730000000000000401")
    await external_ids.add_if_free(db_session, tenant_id=tenant, account_id=carl, tie=tie)
    await db_session.commit()
    preview = await collect_purge_preview(sm=db_session_factory, account_id=carl)
    assert preview.github_user_links.count == 1, "the imported link is named"
    assert (await purge_account(sm=db_session_factory, account_id=carl)).db.github_user_links == 1

    chat = "730000000000000402"
    [leaving], [dana] = await _person(db_session, chat, "w-leaving")
    await _switch(db_session, leaving, "on")
    await _sign_in(db_session, dana, chat, 5402)
    assert await _tie(db_session, dana) is not None
    assert await begin_retirement(db_session, tenant_id=leaving, force=True) is not None
    assert await db_session.get(AccountGitHubLink, dana) is None
    assert await _tie(db_session, dana) is None
    assert await db_session.get(GitHubUserLink, 5402) is None, "no other account links it"


async def test_with_every_workspace_off_again_reads_use_the_old_home_and_unlinks_still_clear(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    chat = "730000000000000501"
    (was_on, _), (here, there) = await _person(db_session, chat, "w-was-on", "w-never")
    await _switch(db_session, was_on, "on")
    await _sign_in(db_session, here, chat, 5501)
    await _switch(db_session, was_on, None)
    assert await _tie(db_session, there) is None, "a workspace never On gets nothing"

    await github_links.bump_link_generation(db_session, github_user_id=5501)
    assert _identity(await _tie(db_session, here)) == (
        "5501",
        "gh5501",
        "discord_oauth",
        "active",
        1,
    ), "Off writes no tie"
    await db_session.execute(
        update(GitHubUserLink).where(GitHubUserLink.github_user_id == 5501).values(login="renamed")
    )
    assert await github_links.account_link_status(db_session, account_id=here) == "renamed"
    await _switch(db_session, was_on, "on")
    assert await github_links.account_link_status(db_session, account_id=here) == "renamed", (
        "On again: the stale tie is not used"
    )
    await _switch(db_session, was_on, None)

    assert await github_links.unlink_account(db_session, account_id=here) == 5501
    assert await _tie(db_session, here) is None, "an unlink at Off clears the tie"

    chat = "730000000000000502"
    [gone], [erased] = await _person(db_session, chat, "w-erased")
    await _switch(db_session, gone, "on")
    await _sign_in(db_session, erased, chat, 5502)
    await _switch(db_session, gone, None)
    await db_session.commit()
    assert (await purge_account(sm=db_session_factory, account_id=erased)).db.github_user_links == 1
    assert await _tie(db_session, erased) is None, "erasure at Off clears the tie"
    assert await db_session.get(GitHubUserLink, 5502) is None, "and the tokens"


# ---- Real sessions ----------------------------------------------------------------------------


@dataclass
class _World:
    """A Discord person with an account in two workspaces, linked to one GitHub account
    whose access token has run out, all committed."""

    sessions: async_sessionmaker[AsyncSession]
    first: uuid.UUID
    second: uuid.UUID
    here: uuid.UUID
    there: uuid.UUID
    chat: str
    number: int

    async def close(self) -> None:
        async with self.sessions.begin() as db:
            for tenant in (self.first, self.second):
                await delete_tenant(db, tenant_id=tenant)
            await db.execute(
                delete(GitHubUserLink).where(GitHubUserLink.github_user_id == self.number)
            )


async def _world(engine: AsyncEngine, switch: str | None) -> _World:
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    number = random.randint(10**12, 10**13)
    chat = str(731000000000000000 + number % 10**9)
    async with sessions.begin() as db:
        (first, second), (here, there) = await _person(db, chat, f"w-a-{number}", f"w-b-{number}")
        for tenant in (first, second):
            await _switch(db, tenant, switch)
        await _sign_in(db, here, chat, number)
        await db.execute(
            update(GitHubUserLink)
            .where(GitHubUserLink.github_user_id == number)
            .values(access_expires_at=datetime.now(UTC) - timedelta(minutes=5))
        )
    return _World(sessions, first, second, here, there, chat, number)


async def test_a_read_at_on_writes_nothing_and_the_access_pass_brings_the_tie_in_line(
    db_committing_engine: AsyncEngine,
) -> None:
    world = await _world(db_committing_engine, None)
    try:
        async with world.sessions.begin() as db:
            await _switch(db, world.first, "on")
        async with world.sessions() as db:  # never committed, as the readers' sessions are
            seen = await _reads(db, world.here)
            assert seen[0] == f"gh{world.number}"
            assert await db.scalar(text("SELECT txid_current_if_assigned()")) is None, (
                "no write and no row lock: no transaction id"
            )
        async with world.sessions() as db:
            await db.execute(text("SET TRANSACTION READ ONLY"))
            assert await _reads(db, world.here) == seen
            assert await _tie(db, world.here) is None

        settings = cast(
            Settings, SimpleNamespace(github_app=SimpleNamespace(app_id=None, private_key=None))
        )
        async with world.sessions.begin() as db:
            await github_user_access.refresh_workspace(db, settings, world.first)
        async with world.sessions() as db:
            assert _identity(await _tie(db, world.here)) is not None
            assert await _reads(db, world.here) == seen
            assert await _tie(db, world.there) is None, "Off: no tie"
    finally:
        await world.close()


async def test_the_access_pass_skips_a_contended_account_and_gets_it_next_pass(
    db_committing_engine: AsyncEngine,
) -> None:
    """In a workspace that is On, one account's tie is stale and another transaction holds
    it; another account has none yet and an import is adding one, uncommitted. The pass
    skips both rather than wait more than `TIE_WAIT` on either, and writes the third. The
    next pass gets the two."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    number = random.randint(10**12, 10**13)
    chats = [str(732000000000000000 + number % 10**9 + i) for i in range(3)]
    async with sessions.begin() as db:
        workspace = await make_tenant(db, workspace_id=f"w-pass-{number}")
        tenant = workspace.id
        accounts = [
            (
                await make_platform_principal(
                    db, platform="discord", external_id=chat, tenant=workspace
                )
            ).account_id
            for chat in chats
        ]
        await _switch(db, tenant, "on")
        for i, (account, chat) in enumerate(zip(accounts, chats, strict=True)):
            await _sign_in(db, account, chat, number + i)
        # The earlier release changes the first link and writes no tie; the second and third
        # lose theirs, as links made before the switch have none.
        await db.execute(
            update(GitHubUserLink)
            .where(GitHubUserLink.github_user_id == number)
            .values(link_generation=GitHubUserLink.link_generation + 1)
        )
        await db.execute(
            delete(AccountExternalId).where(AccountExternalId.account_id.in_(accounts[1:]))
        )
    stale, adding, free = accounts
    holder, importer = AsyncSession(db_committing_engine), AsyncSession(db_committing_engine)
    try:
        async with asyncio.timeout(10):
            await holder.begin()
            await holder.execute(
                select(AccountExternalId)
                .where(AccountExternalId.account_id == stale)
                .with_for_update()
            )
            await importer.begin()
            assert (
                await external_ids.add_if_free(
                    importer,
                    tenant_id=tenant,
                    account_id=adding,
                    tie=ExternalId(GITHUB, "5", IMPORTED, None, "discord", chats[1]),
                )
                is None
            )
            started = time.monotonic()
            async with sessions.begin() as db:
                assert await github_links.sync_workspace(db, tenant_id=tenant) == (1, 2)
            took = time.monotonic() - started
            assert took < 1, f"the pass waited {took:.2f}s"
            await holder.rollback()
            await importer.rollback()
        async with sessions.begin() as db:
            assert await github_links.sync_workspace(db, tenant_id=tenant) == (2, 0)
        async with sessions() as db:
            for i, account in enumerate(accounts):
                tie = await _tie(db, account)
                assert tie is not None and tie.value == str(number + i), account
            assert (await _tie(db, free)) is not None
    finally:
        await holder.close()
        await importer.close()
        async with sessions.begin() as db:
            await delete_tenant(db, tenant_id=tenant)


async def _stale_workspace(
    engine: AsyncEngine, size: int
) -> tuple[async_sessionmaker[AsyncSession], uuid.UUID, list[uuid.UUID]]:
    """A committed workspace that is On with `size` signed-in accounts, each tie made stale
    by a write of the earlier release, which writes no tie: (sessions, tenant, accounts in
    the order the pass takes them)."""
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    number = random.randint(10**12, 10**13)
    async with sessions.begin() as db:
        workspace = await make_tenant(db, workspace_id=f"w-stale-{number}")
        await _switch(db, workspace.id, "on")
        accounts: list[uuid.UUID] = []
        for i in range(size):
            chat = str(733000000000000000 + number % 10**9 + i)
            principal = await make_platform_principal(
                db, platform="discord", external_id=chat, tenant=workspace
            )
            await _sign_in(db, principal.account_id, chat, number + i)
            accounts.append(principal.account_id)
        await db.execute(
            update(GitHubUserLink)
            .where(GitHubUserLink.github_user_id.between(number, number + size - 1))
            .values(link_generation=GitHubUserLink.link_generation + 1)
        )
    return sessions, workspace.id, sorted(accounts)


async def _hold_ties(holder: AsyncSession, accounts: list[uuid.UUID]) -> None:
    await holder.begin()
    await holder.execute(
        select(AccountExternalId)
        .where(AccountExternalId.account_id.in_(accounts))
        .with_for_update()
    )


async def test_the_pass_stops_within_its_budget_and_an_unlink_is_not_held_up_longer(
    db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The first account's tie is written, then twelve are held by another transaction. The
    pass skips `PASS_SKIPS` of them and leaves the rest, instead of 50 ms each, so an unlink
    of the first account, waiting on the tie the pass wrote, waits only that long."""
    sessions, tenant, accounts = await _stale_workspace(db_committing_engine, 13)
    free, held = accounts[0], accounts[1:]
    written = asyncio.Event()
    real = github_links.sync_github_identities

    async def sync(session: AsyncSession, *, account_ids: list[uuid.UUID]) -> int:
        done = await real(session, account_ids=account_ids)
        if list(account_ids) == [free]:
            written.set()
        return done

    monkeypatch.setattr(github_links, "sync_github_identities", sync)
    holder = AsyncSession(db_committing_engine)
    try:
        async with asyncio.timeout(10):
            await _hold_ties(holder, held)

            async def run_pass() -> tuple[tuple[int, int], float]:
                started = time.monotonic()
                async with sessions.begin() as db:
                    found = await github_links.sync_workspace(db, tenant_id=tenant)
                return found, time.monotonic() - started

            async def unlink() -> float:
                await written.wait()
                started = time.monotonic()
                async with sessions.begin() as db:
                    assert await github_links.unlink_account(db, account_id=free) is not None
                return time.monotonic() - started

            (found, took), waited = await asyncio.gather(run_pass(), unlink())
        assert found == (1, 12), "one written; three skipped and nine left for the next pass"
        # 50 ms for all at once and 50 ms for each of three skips, with room for a slow
        # machine; twelve skips would take 650 ms at least.
        assert took < 0.45, f"the pass took {took:.2f}s"
        assert waited < 0.45, f"the unlink waited {waited:.2f}s"
    finally:
        await holder.close()
        async with sessions.begin() as db:
            await delete_tenant(db, tenant_id=tenant)


async def test_a_tie_sync_leaves_the_callers_lock_timeout_and_transaction_as_they_were(
    db_committing_engine: AsyncEngine,
) -> None:
    sessions, tenant, accounts = await _stale_workspace(db_committing_engine, 2)
    holder = AsyncSession(db_committing_engine)
    try:
        async with asyncio.timeout(10):
            async with sessions.begin() as db:
                await db.execute(text("SET LOCAL lock_timeout = '7s'"))
                await _hold_ties(holder, accounts[1:])
                assert await github_links.sync_workspace(db, tenant_id=tenant) == (1, 1)
                assert await db.scalar(text("SHOW lock_timeout")) == "7s", "after a give-up"
                assert await db.scalar(text("SELECT 1")) == 1, "the transaction goes on"
                await holder.rollback()
                assert await github_links.sync_workspace(db, tenant_id=tenant) == (1, 0)
                assert await db.scalar(text("SHOW lock_timeout")) == "7s", "after a write"
        async with sessions() as db:
            assert all([await _tie(db, a) for a in accounts]), "and it committed"
    finally:
        await holder.close()
        async with sessions.begin() as db:
            await delete_tenant(db, tenant_id=tenant)


async def test_unlink_and_the_access_pass_forget_cached_answers_in_one_order(
    db_committing_engine: AsyncEngine,
) -> None:
    """A held answer and a queued one for an account with no tie: the pass forgets both
    (`forget_unlinked`) while the person unlinks. Another transaction holds the queued row
    so the pass waits holding the answer, and the unlink then waits on the pass: with one
    order there is no ring, and both finish."""
    sessions, tenant, [account] = await _stale_workspace(db_committing_engine, 1)
    async with sessions.begin() as db:
        await db.execute(delete(AccountExternalId).where(AccountExternalId.account_id == account))
        db.add(GitHubAccessQueue(tenant_id=tenant, account_id=account, repo_id=9))
        db.add(
            GitHubAccountAccess(
                tenant_id=tenant,
                account_id=account,
                repo_id=9,
                github_user_id=1,
                level="read",
                checked_at=NOW,
                fresh_until=NOW + timedelta(hours=1),
            )
        )
    holder = AsyncSession(db_committing_engine)
    tasks: list[asyncio.Task[object]] = []

    async def blocked(pid: list[int]) -> None:
        async with sessions() as probe:
            while not pid or not await probe.scalar(
                select(func.cardinality(func.pg_blocking_pids(pid[0])))
            ):
                await asyncio.sleep(0.005)

    async def in_turn(work: Callable[[AsyncSession], Awaitable[object]], pid: list[int]) -> object:
        async with sessions.begin() as db:
            pid.append(await db.scalar(select(func.pg_backend_pid())) or 0)
            return await work(db)

    try:
        async with asyncio.timeout(10):
            await holder.begin()
            await holder.execute(
                select(GitHubAccessQueue)
                .where(GitHubAccessQueue.account_id == account)
                .with_for_update()
            )
            forget: list[int] = []
            tasks.append(
                asyncio.create_task(
                    in_turn(
                        lambda db: github_user_access_store.forget_unlinked(db, tenant_id=tenant),
                        forget,
                    )
                )
            )
            await blocked(forget)
            unlink: list[int] = []
            tasks.append(
                asyncio.create_task(
                    in_turn(lambda db: github_links.unlink_account(db, account_id=account), unlink)
                )
            )
            await blocked(unlink)
            await holder.rollback()
            forgotten, unlinked = await asyncio.gather(*tasks)
            assert forgotten == 2 and unlinked is not None
    finally:
        for task in tasks:
            task.cancel()
        await holder.close()
        async with sessions.begin() as db:
            await delete_tenant(db, tenant_id=tenant)


async def test_a_sign_in_at_on_does_not_wait_on_a_retiring_workspaces_lock(
    db_committing_engine: AsyncEngine,
) -> None:
    """A retiring or deleted workspace locks its row first; a new tie's foreign key needs a
    share of that row. The sign-in gives up the tie after `TIE_WAIT` and saves the link in
    the old home; the access pass writes the tie later."""
    world = await _world(db_committing_engine, "on")
    holder = AsyncSession(db_committing_engine)
    try:
        async with world.sessions.begin() as db:
            await github_links.unlink_account(db, account_id=world.here)
        await holder.begin()
        await holder.execute(
            text("SELECT 1 FROM tenants WHERE id = :t FOR UPDATE"), {"t": world.first}
        )
        started = time.monotonic()
        async with asyncio.timeout(10), world.sessions.begin() as db:
            await _sign_in(db, world.here, world.chat, world.number, token="again")
        assert time.monotonic() - started < 1
        await holder.rollback()
        async with world.sessions() as db:
            assert await github_links.account_link_status(db, account_id=world.here) == (
                f"gh{world.number}"
            )
            assert await _tie(db, world.here) is None, "given up, not waited for"
        async with world.sessions.begin() as db:
            assert await github_links.sync_workspace(db, tenant_id=world.first) == (1, 0)
    finally:
        await holder.close()
        await world.close()


# ---- A token refresh meets an unlink or a retiring workspace ----------------------------------

#: The tables an unlink or a retiring workspace locked before this change that a refresh's
#: own writes (the new tokens in `github_user_links`) can wait on.
_MAIN_LOCKS = frozenset({"github_user_links"})


class _GitHub:
    """GitHub's token endpoint, held at the moment the refresh token is used up until the
    test lets it answer; and an empty repository list."""

    def __init__(self) -> None:
        self.asked, self.answer = asyncio.Event(), asyncio.Event()

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/login/oauth/access_token":
            self.asked.set()
            await self.answer.wait()
            return httpx.Response(
                200,
                json={
                    "access_token": "fresh",
                    "refresh_token": "fresh-refresh",
                    "expires_in": 28800,
                    "refresh_token_expires_in": 15897600,
                },
            )
        return httpx.Response(200, json={"repositories": []})


async def _refresh(world: _World, github: _GitHub) -> None:
    async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as client:
        await linked_permissions(
            world.sessions,
            client,
            user_id=world.number,
            installation_id=1,
            fernet=FERNET,
            client_id="client",
            client_secret="secret",
            cache=PermissionCache(),
        )


async def _waits(probe: AsyncSession, holder: int) -> set[str]:
    """The tables a transaction waiting on `holder` waits on, found from the row it queues
    for (its tuple lock); `transactionid` alone when none shows."""
    found = await probe.scalars(
        text(
            """
            SELECT DISTINCT coalesce(l.relation::regclass::text, l.locktype)
            FROM pg_locks l
            WHERE l.pid IN (
                SELECT w.pid FROM pg_locks w
                WHERE NOT w.granted AND :holder = ANY(pg_blocking_pids(w.pid))
            ) AND (l.locktype = 'tuple' OR NOT l.granted)
            """
        ),
        {"holder": holder},
    )
    return set(found)


async def _kept(world: _World, *, switch: str | None) -> None:
    """The refresh's new tokens are in `github_user_links`, and no tie holds a token."""
    async with world.sessions() as db:
        user = await github_links.get_user(db, github_user_id=world.number)
        assert user is not None and decrypt_token(FERNET, user.encrypted_access_token) == "fresh"
        tie = await _tie(db, world.there)
        assert (tie is not None) is (switch == "on")
        _identity(tie)


_OTHERS: dict[str, Callable[[_World], Callable[[AsyncSession], Awaitable[object]]]] = {
    "unlink": lambda w: lambda db: github_links.unlink_account(db, account_id=w.here),
    "retirement": lambda w: lambda db: begin_retirement(db, tenant_id=w.first, force=True),
}


@pytest.mark.parametrize("switch", [None, "on"])
@pytest.mark.parametrize("other", sorted(_OTHERS))
async def test_a_refresh_holds_no_row_while_github_answers(
    db_committing_engine: AsyncEngine, other: str, switch: str | None
) -> None:
    """While GitHub uses up the refresh token, an unlink or a retiring workspace runs to its
    end without waiting, at Off and at On; then the new tokens land."""
    world = await _world(db_committing_engine, switch)
    github = _GitHub()
    task = asyncio.create_task(_refresh(world, github))
    try:
        async with asyncio.timeout(10):
            await github.asked.wait()
            async with world.sessions.begin() as db:
                await _OTHERS[other](world)(db)
            github.answer.set()
            await task
        await _kept(world, switch=switch)
    finally:
        github.answer.set()
        if not task.done():
            task.cancel()
        await world.close()


@pytest.mark.parametrize("switch", [None, "on"])
@pytest.mark.parametrize("other", sorted(_OTHERS))
async def test_a_refresh_after_an_unlink_or_a_retirement_waits_only_on_what_it_always_did(
    db_committing_engine: AsyncEngine, other: str, switch: str | None
) -> None:
    """The unlink or the retiring workspace has written and not committed when the refresh
    writes its new tokens: the refresh waits, if at all, only on `github_user_links`, a
    lock it always met there, and its tokens land once the other commits."""
    world = await _world(db_committing_engine, switch)
    github = _GitHub()
    github.answer.set()
    task: asyncio.Task[None] | None = None
    try:
        async with asyncio.timeout(10):
            async with world.sessions.begin() as db:
                pid = await db.scalar(select(func.pg_backend_pid())) or 0
                await _OTHERS[other](world)(db)
                task = asyncio.create_task(_refresh(world, github))
                async with world.sessions() as probe:
                    waits: set[str] = set()
                    while not task.done() and not (waits := await _waits(probe, pid)):
                        await asyncio.sleep(0.005)
                    if not task.done():
                        assert waits - {"transactionid"} <= _MAIN_LOCKS, waits
            await task
        await _kept(world, switch=switch)
    finally:
        if task is not None and not task.done():
            task.cancel()
        await world.close()
