"""Daimon in Google as a workspace's person: only through the accounts and domains the
operator binds to that workspace, only for the company email the operator's import tied to
the person, with each use's constant scopes, and checked before a kept token is used; each
token handed out with Google's expiry, at least five minutes away. The behaviour tests show
that a denial sends nothing to Google. From the code: only `google_access` reaches the
signer, through two ways in of a fixed signature. Every value here is made up."""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import ast
import inspect
import json
import re
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Final, cast
from urllib.parse import parse_qs

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.core import google_access, google_iam_signer, history_copy
from daimon.core._models import AgentMcpCredential
from daimon.core.config import GoogleDelegation, Settings, load_settings
from daimon.core.google_access import NO_EMAIL, NOT_BOUND, OUTSIDE, NoToken, PersonToken
from daimon.core.google_iam_signer import METADATA_URL, SCOPES, TOKEN_URL, WRITES, Account
from daimon.core.stores import external_ids, space_keys
from daimon.core.stores.external_ids import EMAIL, IMPORTED, ExternalId
from daimon.testing.factories import make_account, make_tenant
from pydantic import ValidationError
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

READER = "people-reader@example-project.iam.gserviceaccount.com"
DELEGATE = "people-writer@example-project.iam.gserviceaccount.com"
OTHER_READER = "other-reader@example-project.iam.gserviceaccount.com"
TOKEN = "-".join(("made", "up", "person", "token"))
REPO = Path(__file__).resolve().parents[3]


class _Google:
    """The metadata server, IAM `signJwt` and the token exchange; records every request."""

    def __init__(self) -> None:
        self.calls: list[httpx.Request] = []
        self.exchange = httpx.Response(200, json={"access_token": TOKEN, "expires_in": 3599})
        self.transport = httpx.MockTransport(self)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        if str(request.url) == METADATA_URL:
            return httpx.Response(200, json={"access_token": "runtime"})
        if str(request.url).endswith(":signJwt"):
            return httpx.Response(200, json={"signedJwt": "signed"})
        assert str(request.url) == TOKEN_URL, f"unexpected {request.url}"
        assert parse_qs(request.content.decode())["assertion"] == ["signed"]
        return self.exchange

    def signed(self) -> list[tuple[str, dict[str, object]]]:
        """Each signing: the account in its address, and the claims it signed."""
        return [
            (str(c.url), json.loads(json.loads(c.content)["payload"]))
            for c in self.calls
            if str(c.url).endswith(":signJwt")
        ]


def _bind(**by: GoogleDelegation) -> google_access.Delegation:
    found = {uuid.UUID(k.removeprefix("t_")): v for k, v in by.items()}
    return lambda: found


async def _person(
    session: AsyncSession, email: str | None, *, how: str = IMPORTED, status: str = "active"
) -> tuple[uuid.UUID, uuid.UUID]:
    tenant = await make_tenant(session)
    account = (await make_account(session, tenant=tenant)).id
    if email is not None:
        tie = ExternalId(EMAIL, email, how, status=status)
        await external_ids.link(session, tenant_id=tenant.id, account_id=account, tie=tie)
    await session.flush()
    return tenant.id, account


def _ours(domains: tuple[str, ...] = ("example.com",)) -> GoogleDelegation:
    return GoogleDelegation(reader=READER, delegate=DELEGATE, domains=domains)


async def test_a_person_s_read_and_write_tokens_use_their_workspace_s_accounts_and_scopes(
    db_session: AsyncSession,
) -> None:
    google = _Google()
    tenant, ana = await _person(db_session, "Ana@Example.com")
    delegation = _bind(**{f"t_{tenant}": _ours()})

    async def ask(use: google_access.Use) -> object:
        return await google_access.person_token(
            db_session, tenant_id=tenant, account_id=ana, use=use, delegation=delegation,
            transport=google.transport,
        )  # fmt: skip

    read = await ask("read")
    assert isinstance(read, PersonToken)
    assert (read.token, read.email) == (TOKEN, "ana@example.com")
    write = await ask("write")
    assert isinstance(write, PersonToken)
    [(reader_url, reading), (delegate_url, writing)] = google.signed()
    assert READER in reader_url and DELEGATE in delegate_url
    assert (reading["iss"], reading["sub"]) == (READER, "ana@example.com")
    assert str(reading["scope"]).split() == list(SCOPES["drive"]), "read-only, constant"
    assert (writing["iss"], writing["sub"]) == (DELEGATE, "ana@example.com")
    assert str(writing["scope"]).split() == list(WRITES["files"])
    asked = len(google.calls)
    assert isinstance(await ask("read"), PersonToken)
    assert len(google.calls) == asked, "kept per account, person and use"


@pytest.mark.parametrize(
    ("email", "how", "status", "said"),
    [
        (None, IMPORTED, "active", NO_EMAIL),
        ("ana@example.com", "admin_typed", "active", NO_EMAIL),
        ("ana@example.com", IMPORTED, "broken", NO_EMAIL),
        ("ana@elsewhere.example.org", IMPORTED, "active", OUTSIDE),
        (READER, IMPORTED, "active", OUTSIDE),
        ("@example.com", IMPORTED, "active", OUTSIDE),
    ],
    ids=["no-tie", "not-imported", "broken", "other-domain", "the-reader", "no-name"],
)  # fmt: skip
async def test_only_a_company_email_the_import_tied_in_the_workspace_s_domains(
    db_session: AsyncSession, email: str | None, how: str, status: str, said: str
) -> None:
    google = _Google()
    tenant, person = await _person(db_session, email, how=how, status=status)
    domains = ("example.com", "example-project.iam.gserviceaccount.com")
    found = await google_access.person_token(
        db_session, tenant_id=tenant, account_id=person, use="read",
        delegation=_bind(**{f"t_{tenant}": _ours(domains)}), transport=google.transport,
    )  # fmt: skip
    assert found == said
    assert google.calls == [], "Google was never asked"


async def test_a_workspace_without_its_binding_gets_no_token_even_when_one_is_kept(
    db_session: AsyncSession,
) -> None:
    """Another workspace's binding, an unreadable one, a reader asked to write and a binding
    removed after a token was kept: each is refused before the kept token is used."""
    google = _Google()
    tenant, ana = await _person(db_session, "ana@example.com")
    other, ben = await _person(db_session, "ben@example.com")

    async def ask(
        delegation: google_access.Delegation,
        use: google_access.Use = "read",
        who: tuple[uuid.UUID, uuid.UUID] = (tenant, ana),
    ) -> object:
        return await google_access.person_token(
            db_session, tenant_id=who[0], account_id=who[1], use=use, delegation=delegation,
            transport=google.transport,
        )  # fmt: skip

    assert isinstance(await ask(_bind(**{f"t_{tenant}": _ours()})), PersonToken)
    asked = len(google.calls)
    assert await ask(_bind()) == NOT_BOUND, "the binding removed: the kept token isn't used"
    assert await ask(_bind(**{f"t_{tenant}": _ours()}), who=(other, ben)) == NOT_BOUND

    def unreadable() -> Mapping[uuid.UUID, GoogleDelegation]:
        raise RuntimeError("the binding can't be read")

    assert await ask(unreadable) == NOT_BOUND
    not_one = cast(google_access.Delegation, lambda: {tenant: {"reader": READER}})
    assert await ask(not_one) == NOT_BOUND, "not a delegation"
    read_only = GoogleDelegation(reader=READER, domains=("example.com",))
    assert await ask(_bind(**{f"t_{tenant}": read_only}), "write") == NOT_BOUND, "no delegate"
    with pytest.raises(NoToken):  # below the check, the reader never asks change scopes
        await google_access._ask(
            Account(READER), "ana@example.com", "files", transport=google.transport
        )
    assert len(google.calls) == asked


async def test_a_token_kept_for_one_workspace_is_never_handed_to_another(
    db_session: AsyncSession,
) -> None:
    """The kept tokens are shared by account, person and use, not by workspace: another
    workspace with the same person's address gets nothing from the kept token, whether it
    has no binding, lists the same reader for other domains, or lists another reader."""
    google = _Google()
    tenant, ana = await _person(db_session, "ana@example.com")
    other, ana_there = await _person(db_session, "ana@example.com")

    async def ask(delegation: google_access.Delegation, who: tuple[uuid.UUID, uuid.UUID]) -> object:
        return await google_access.person_token(
            db_session, tenant_id=who[0], account_id=who[1], use="read", delegation=delegation,
            transport=google.transport,
        )  # fmt: skip

    assert isinstance(await ask(_bind(**{f"t_{tenant}": _ours()}), (tenant, ana)), PersonToken)
    asked = len(google.calls)
    there = (other, ana_there)
    assert await ask(_bind(**{f"t_{tenant}": _ours()}), there) == NOT_BOUND
    same_reader = GoogleDelegation(reader=READER, domains=("example.org",))
    assert await ask(_bind(**{f"t_{other}": same_reader}), there) == OUTSIDE
    assert len(google.calls) == asked, "nothing asked and nothing handed out"
    # Settings refuse one domain in two workspaces; even so, another reader's binding
    # asks Google as that reader and never reuses the token kept for this one.
    another = GoogleDelegation(reader=OTHER_READER, domains=("example.com",))
    assert isinstance(await ask(_bind(**{f"t_{other}": another}), there), PersonToken)
    assert [url for url, _ in google.signed()][-1].endswith(f"{OTHER_READER}:signJwt")


async def test_google_s_refusal_and_silence_name_their_step_without_the_token(
    db_session: AsyncSession,
) -> None:
    google = _Google()
    tenant, ana = await _person(db_session, "ana@example.com")
    google.exchange = httpx.Response(400, json={"error": "invalid_grant", "token": TOKEN})
    with pytest.raises(NoToken) as caught:
        await google_access.person_token(
            db_session, tenant_id=tenant, account_id=ana, use="read",
            delegation=_bind(**{f"t_{tenant}": _ours()}), transport=google.transport,
        )  # fmt: skip
    assert (caught.value.code, caught.value.refused) == ("invalid_grant", True)
    assert TOKEN not in str(caught.value)

    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("no route")

    with pytest.raises(NoToken) as caught:
        await google_access.person_token(
            db_session, tenant_id=tenant, account_id=ana, use="read",
            delegation=_bind(**{f"t_{tenant}": _ours()}), transport=httpx.MockTransport(down),
        )  # fmt: skip
    assert (caught.value.code, caught.value.refused) == ("no answer: ConnectError", False)
    google.exchange = httpx.Response(503, text="down")
    with pytest.raises(NoToken) as caught:
        await google_access.person_token(
            db_session, tenant_id=tenant, account_id=ana, use="read",
            delegation=_bind(**{f"t_{tenant}": _ours()}), transport=google.transport,
        )  # fmt: skip
    assert (caught.value.code, caught.value.refused) == ("delegation refused: 503", False)


async def test_a_token_carries_google_s_expiry_and_too_little_life_is_refused(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The result's expiry is Google's own, fresh or kept: a 3599 s answer gives about 3599
    s, and a kept token says how much it has left, still at least five minutes; in its last
    five minutes Google is asked again. A fresh token Google gives under five minutes of life
    is refused and not kept, and so is an answer with no expiry, or one not ahead or past
    the signer's ceiling (two hours; one far past any datetime included): no lifetime is
    assumed, and nothing stays kept."""
    google, now = _Google(), [1000.0]
    keeper = google_access._Keeper(transport=google.transport, clock=lambda: now[0])
    monkeypatch.setattr(google_access, "_made", [(google.transport, keeper)])
    tenant, ana = await _person(db_session, "ana@example.com")

    async def life() -> float:
        found = await google_access.person_token(
            db_session, tenant_id=tenant, account_id=ana, use="read",
            delegation=_bind(**{f"t_{tenant}": _ours()}), transport=google.transport,
        )  # fmt: skip
        assert isinstance(found, PersonToken)
        return (found.expires_at - datetime.now(UTC)).total_seconds()

    assert 3590 < await life() <= 3599, "a fresh token: Google's expires_in"
    asked = len(google.calls)
    now[0] += 3290
    assert 300 <= await life() <= 309, "the kept token near its end says how little is left"
    assert len(google.calls) == asked
    now[0] += 10
    assert await life() > 3590 and len(google.calls) > asked, "its last five minutes: asked again"

    keeper.forget()
    google.exchange = httpx.Response(200, json={"access_token": TOKEN, "expires_in": 400})
    assert 390 < await life() <= 400
    keeper.forget()
    google.exchange = httpx.Response(200, json={"access_token": TOKEN, "expires_in": 200})
    for _ in range(2):
        asked = len(google.calls)
        with pytest.raises(NoToken) as caught:
            await life()
        assert (caught.value.code, caught.value.refused) == ("too little life left", False)
        assert len(google.calls) > asked, "not kept: Google is asked again"
    for expires in (None, 0, -60, google_iam_signer.MOST_S + 1, 10**400):
        body = {"access_token": TOKEN} | ({} if expires is None else {"expires_in": expires})
        google.exchange = httpx.Response(200, json=body)
        for _ in range(2):
            asked = len(google.calls)
            with pytest.raises(NoToken) as caught:
                await life()
            assert (caught.value.code, caught.value.refused) == ("unreadable answer", False)
            assert len(google.calls) > asked and keeper._tokens == {}, f"{expires}: not kept"
    assert google_access.VALID_FOR.total_seconds() <= google_iam_signer._EARLY_S, (
        "a kept token is handed out only with at least VALID_FOR left"
    )


async def test_the_delegate_never_acts_as_itself() -> None:
    """Below the workspace check, the signer refuses the delegate as its own subject before
    asking Google."""
    google = _Google()
    with pytest.raises(NoToken) as caught:
        await google_access._ask(
            Account(DELEGATE, writes=True), DELEGATE, "files", transport=google.transport
        )
    assert caught.value.refused and "only as a person" in caught.value.code
    assert google.calls == []


def test_the_operator_binding_loads_and_a_domain_belongs_to_one_workspace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    here, there = uuid.uuid4(), uuid.uuid4()
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    entry = {"reader": READER.upper(), "delegate": DELEGATE, "domains": ["Example.com"]}
    monkeypatch.setenv("DAIMON_GOOGLE_DELEGATION", json.dumps({str(here): entry}))
    assert load_settings(_env_file=None).google_delegation == {
        here: GoogleDelegation(reader=READER, delegate=DELEGATE, domains=("example.com",))
    }
    for bad in (
        {str(here): entry, str(there): {**entry, "domains": ["example.com"]}},
        {str(here): {**entry, "delegate": READER}},
        {str(here): {**entry, "domains": []}},
        {str(here): {**entry, "domains": ["not a domain"]}},
        {str(here): {**entry, "reader": "ana@example.com"}},
    ):
        monkeypatch.setenv("DAIMON_GOOGLE_DELEGATION", json.dumps(bad))
        with pytest.raises(ValidationError):
            load_settings(_env_file=None)


def _serving(monkeypatch: pytest.MonkeyPatch, google: _Google, **by: GoogleDelegation) -> None:
    """This process names `by` as the operator's binding, and Google is `google`."""
    keeper = google_access._Keeper(transport=google.transport)
    monkeypatch.setattr(google_access, "_made", [(None, keeper)])
    monkeypatch.setattr(google_access, "_operator", [_bind(**by)])


async def test_drive_opens_as_the_person_with_the_reader_s_read_only_token(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The live Drive check's way in (`history_copy.drive_person`): the person's own token
    from the workspace's reader, read-only, and their company email; the token in no repr."""
    google = _Google()
    tenant, ana = await _person(db_session, "ana@example.com")
    _serving(monkeypatch, google, **{f"t_{tenant}": _ours()})
    found = await history_copy.drive_person(db_session, tenant, ana)
    assert isinstance(found, history_copy.PersonDrive)
    assert (found.token, found.email) == (TOKEN, "ana@example.com")
    assert TOKEN not in repr(found)
    [(url, claims)] = google.signed()
    assert READER in url and claims["sub"] == "ana@example.com"
    assert str(claims["scope"]).split() == list(SCOPES["drive"])


async def _connected(
    session: AsyncSession, tenant: uuid.UUID, values: Mapping[str, object] | None
) -> None:
    """The workspace's Drive connection (`history_copy.DRIVE_KEY`), or none."""
    session.info["crypto_keys"] = (Fernet.generate_key().decode(),)
    if values is not None:
        await space_keys.save_copy_key(
            session, tenant_id=tenant, name=history_copy.DRIVE_KEY, values=values
        )


async def test_the_drive_copy_reads_as_the_named_company_user(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The Drive copy's reader (`history_copy.drive_access`): the company user the
    connection names, as the workspace's reader with the read-only scopes; the all-staff
    group from the connection; the domains from the operator. The token is in no repr."""
    google = _Google()
    tenant, ana = await _person(db_session, "ana@example.com")
    _serving(monkeypatch, google, **{f"t_{tenant}": _ours(("example.com", "example.org"))})
    await _connected(db_session, tenant, {"account": str(ana), "group": " Staff@Example.org "})
    found = await history_copy.drive_access(db_session, tenant)
    assert isinstance(found, history_copy.DriveAccess)
    assert (found.token, found.group, found.domains) == (
        TOKEN,
        "staff@example.org",
        ("example.com", "example.org"),
    )
    assert TOKEN not in repr(found)
    [(url, claims)] = google.signed()
    assert READER in url and claims["sub"] == "ana@example.com"
    assert str(claims["scope"]).split() == list(SCOPES["drive"])
    await _connected(db_session, tenant, {"account": str(ana)})
    no_group = await history_copy.drive_access(db_session, tenant)
    assert isinstance(no_group, history_copy.DriveAccess) and no_group.group == ""


@pytest.mark.parametrize(
    ("case", "said"),
    [
        ("no-binding", "no_access"),
        ("no-connection", "no_access"),
        ("group-elsewhere", "sign_in"),
        ("not-an-account", "sign_in"),
        ("account-elsewhere", "sign_in"),
        ("no-tie", "sign_in"),
        ("refused", "sign_in"),
        ("outage", None),
        ("unreadable", None),
        ("key-another-encryption-key", None),
        ("key-not-one-object", None),
        ("key-no-encryption-key", None),
    ],
)
async def test_the_drive_copy_without_a_usable_reader(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, case: str, said: str | None
) -> None:
    """No access, so the copy is removed, only without the operator's binding or the
    workspace's connection. Sign in, so the copy is kept, for a connection that can't be
    used: a group outside the workspace's domains, no account of this workspace, a user
    with no company email tie, or a grant Google refuses. Google not answering, the binding
    unreadable, or a saved connection that can't be opened (another encryption key, not one
    JSON object, no encryption key set) raises: the worker does nothing of Drive that pass.
    Google is asked only when the connection is usable."""
    google = _Google()
    tenant, ana = await _person(db_session, None if case == "no-tie" else "ana@example.com")
    _, ben = await _person(db_session, "ben@example.com")
    _serving(monkeypatch, google, **({} if case == "no-binding" else {f"t_{tenant}": _ours()}))
    values: dict[str, object] | None = {"account": str(ana), "group": "staff@example.com"}
    match case:
        case "no-connection":
            values = None
        case "group-elsewhere":
            values = {"account": str(ana), "group": "staff@elsewhere.example.org"}
        case "not-an-account":
            values = {"account": "ana@example.com"}
        case "account-elsewhere":
            values = {"account": str(ben)}
        case "refused":
            google.exchange = httpx.Response(400, json={"error": "invalid_grant"})
        case "outage":
            google.exchange = httpx.Response(503, text="down")
        case "unreadable":
            monkeypatch.setattr(google_access, "_operator", [])
        case _:
            pass
    await _connected(db_session, tenant, values)
    match case:
        case "key-another-encryption-key":
            db_session.info["crypto_keys"] = (Fernet.generate_key().decode(),)
        case "key-not-one-object":
            (key,) = db_session.info["crypto_keys"]
            await db_session.execute(
                update(AgentMcpCredential)
                .where(AgentMcpCredential.tenant_id == tenant)
                .values(encrypted_token=Fernet(key).encrypt(b'["a list"]'))
            )
        case "key-no-encryption-key":
            db_session.info["crypto_keys"] = ()
        case _:
            pass
    if said is None:
        failure = (
            space_keys.CopyKeyUnreadable if case.startswith("key-") else (NoToken, LookupError)
        )
        with pytest.raises(failure):
            await history_copy.drive_access(db_session, tenant)
    else:
        assert await history_copy.drive_access(db_session, tenant) == said
    assert bool(google.calls) is (case in {"refused", "outage"})


def test_the_setting_names_the_reader_s_scopes_as_asked() -> None:
    """The operator setting's text lists exactly the scopes the reader asks for, so the
    domain-wide delegation it describes is the one a read needs."""
    described = Settings.model_fields["google_delegation"].description or ""
    named = set(re.findall(r"\b[a-z]+(?:\.[a-z]+)*\.readonly\b", described))
    assert named == {s.rsplit("/", 1)[-1] for s in SCOPES[google_access.USES["read"]]}


@pytest.mark.parametrize(
    "case", ["no-binding", "no-operator", "no-tie", "other-domain", "refused", "outage"]
)
async def test_drive_is_not_opened_as_a_person_daimon_may_not_act_for(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """No access, with Google never asked, for a workspace without a binding (or a process
    that named none), a person without an email tie, or one outside the workspace's
    domains; no access when Google refuses the grant. Google failing raises, so the search
    shows no Drive file in that answer."""
    google = _Google()
    email = {"no-tie": None, "other-domain": "ana@elsewhere.example.org"}.get(
        case, "ana@example.com"
    )
    tenant, ana = await _person(db_session, email)
    _serving(monkeypatch, google, **({} if case == "no-binding" else {f"t_{tenant}": _ours()}))
    if case == "no-operator":
        monkeypatch.setattr(google_access, "_operator", [])
    if case == "refused":
        google.exchange = httpx.Response(400, json={"error": "invalid_grant"})
    if case == "outage":
        google.exchange = httpx.Response(503, text="down")
        with pytest.raises(NoToken) as caught:
            await history_copy.drive_person(db_session, tenant, ana)
        assert not caught.value.refused
        return
    assert await history_copy.drive_person(db_session, tenant, ana) == "no_access"
    assert bool(google.calls) is (case == "refused")


SIGNER: Final = "daimon.core.google_iam_signer"
WAYS_IN: dict[str, str] = {
    "person_token": "(session: 'AsyncSession', *, tenant_id: 'uuid.UUID', account_id:"
    " 'uuid.UUID', use: 'Use', delegation: 'Delegation', transport:"
    " 'httpx.AsyncBaseTransport | None' = None) -> 'PersonToken | NoAccess'",
    "own_token": "(account: 'str', *, tenant_id: 'uuid.UUID', binding:"
    " 'Callable[[], Mapping[uuid.UUID, Collection[str]]]', transport:"
    " 'httpx.AsyncBaseTransport | None' = None) -> 'str | None'",
}
"""`google_access`'s functions that reach the signer, by their exact signature: none takes
a person's address, an account to act as for a person, or a scope."""
OTHER_PUBLIC: set[str] = {"bound", "domains", "forget", "operator", "use_operator"}
"""`google_access`'s other public functions, which reach no token."""
PERSON_TOKEN_CALLERS: set[tuple[str, str]] = {
    ("history_copy.py", "drive_person"),
    ("history_copy.py", "drive_access"),
}
"""Who asks for a person's Google token, by file and function."""
OPERATOR_NAMED: set[str] = {
    "packages/adapters/mcp/daimon/adapters/mcp/tools/history/__init__.py",
    "packages/adapters/history_sync/daimon/adapters/history_sync/main.py",
}
"""Where a process names the operator's binding for the seams that take no settings: where
the history tools that open Drive as the person are added, and the copy worker's start."""


def _imports_signer(tree: ast.AST) -> list[int]:
    """The lines that import the signer, under any name: `import ... as`, `from ... import`,
    a relative import, its module path as an attribute, or its name in a call's text (an
    import by string)."""
    lines: list[int] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Import)
            and any(a.name == SIGNER or a.name.startswith(SIGNER + ".") for a in node.names)
            or isinstance(node, ast.ImportFrom)
            and (
                (node.module or "").split(".")[-1] == "google_iam_signer"
                or any(a.name == "google_iam_signer" for a in node.names)
            )
            or isinstance(node, ast.Attribute)
            and node.attr == "google_iam_signer"
            or isinstance(node, ast.Call)
            and any(
                isinstance(a, ast.Constant)
                and isinstance(a.value, str)
                and "google_iam_signer" in a.value
                for a in node.args
            )
        ):
            lines.append(node.lineno)
    return lines


def test_only_google_access_reaches_the_signer_through_two_fixed_ways_in() -> None:
    """Found from the code, outside tests: no module but `google_access` imports the signer,
    under any name, and none reaches `google_access`'s private parts (its keeper and its
    raw ask). `google_access`'s public functions are exactly its two ways in, with the
    signatures in `WAYS_IN`, and two that reach no token. This holds the boundary only; the
    behaviour tests above show that each way in sends nothing to Google when it denies."""
    leaks: list[str] = []
    for path in sorted(REPO.glob("packages/**/*.py")) + sorted(REPO.glob("apps/**/*.py")):
        if "/tests/" in str(path) or path.name in {"google_access.py", "google_iam_signer.py"}:
            continue
        text = path.read_text()
        if "google_iam_signer" not in text and "google_access" not in text:
            continue
        tree = ast.parse(text)
        leaks += [f"{path}:{line} imports the signer" for line in _imports_signer(tree)]
        for node in ast.walk(tree):
            private = (
                [node.attr] if isinstance(node, ast.Attribute)
                else [a.name for a in node.names]
                if isinstance(node, ast.ImportFrom) and (node.module or "").endswith("google_access")
                else []
            )  # fmt: skip
            leaks += [
                f"{path}:{getattr(node, 'lineno', 0)} names google_access.{name}"
                for name in private
                if name in {"_ask", "_keeper", "_Keeper", "_made"}
            ]
    assert leaks == []
    public = {
        name
        for name, value in vars(google_access).items()
        if inspect.isfunction(value)
        and value.__module__ == google_access.__name__
        and not name.startswith("_")
    }
    assert public == set(WAYS_IN) | OTHER_PUBLIC
    for name, signature in WAYS_IN.items():
        assert str(inspect.signature(getattr(google_access, name))) == signature, name


def _uses(name: str) -> list[tuple[Path, str, ast.AST, ast.Call | None]]:
    """Every mention of `name` outside tests and `google_access`: its file, the function it
    is in, the node, and the call it is the callee of (None for an import or any other use,
    which could hide a call under another name)."""
    found: list[tuple[Path, str, ast.AST, ast.Call | None]] = []
    for path in sorted(REPO.glob("packages/**/*.py")) + sorted(REPO.glob("apps/**/*.py")):
        if "/tests/" in str(path) or path.name == "google_access.py":
            continue
        text = path.read_text()
        if name not in text:
            continue
        tree = ast.parse(text)
        within: dict[int, str] = {}
        callee: dict[int, ast.Call] = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                for inner in ast.walk(node):
                    within.setdefault(id(inner), node.name)
            if isinstance(node, ast.Call):
                callee[id(node.func)] = node
        for node in ast.walk(tree):
            if (
                (isinstance(node, ast.Attribute) and node.attr == name)
                or (isinstance(node, ast.Name) and node.id == name)
                or (isinstance(node, ast.ImportFrom) and any(a.name == name for a in node.names))
            ):
                found.append((path, within.get(id(node), ""), node, callee.get(id(node))))
    return found


def test_a_person_s_token_is_asked_only_where_listed_with_constant_uses() -> None:
    """Found from the code, outside tests: `person_token` is never renamed on import or used
    other than called, so its calls are all of its uses. They are in
    `PERSON_TOKEN_CALLERS`, each with a constant use and the operator's binding as this
    process named it. The binding is named (`use_operator`) only in `OPERATOR_NAMED`, from
    the process's settings."""
    calls: set[tuple[str, str]] = set()
    for path, function, node, call in _uses("person_token"):
        if isinstance(node, ast.ImportFrom):
            assert all(a.asname is None for a in node.names), f"{path}: renamed"
            continue
        assert call is not None, f"{path}: person_token used, not called"
        given = {k.arg: k.value for k in call.keywords}
        assert set(given) >= {"tenant_id", "account_id", "use", "delegation"}, path
        assert isinstance(given["use"], ast.Constant), "the use is a constant in code"
        assert ast.unparse(given["delegation"]) == "google_access.operator", path
        calls.add((path.name, function))
    assert calls == PERSON_TOKEN_CALLERS
    named: set[str] = set()
    for path, _, node, call in _uses("use_operator"):
        if isinstance(node, ast.ImportFrom):
            continue
        assert call is not None, f"{path}: use_operator used, not called"
        assert ast.unparse(call.args[0]).endswith("settings.google_delegation"), path
        named.add(path.relative_to(REPO).as_posix())
    assert named == OPERATOR_NAMED
