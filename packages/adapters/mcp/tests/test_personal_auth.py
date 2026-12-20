"""Tests of the personal account entrance against issued and registered keys."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING

import asyncpg
import jwt as pyjwt
import pytest
from daimon.adapters.mcp import personal_auth
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.personal_auth import (
    PersonalCliFacts,
    confirm_account_credential,
    inspect_account_credential,
)
from daimon.core import mcp_auth
from daimon.core.config import Settings
from daimon.core.evals.eval_tenant import EVAL_TENANT_ID
from daimon.core.mcp_auth import (
    PersonalKeyFacts,
    mint_agent_mcp_token,
    mint_chat_mcp_token,
    mint_cli_mcp_token,
    mint_jwt,
    mint_operator_mcp_token,
    mint_panel_mcp_token,
    mint_personal_read_key,
)
from daimon.core.stores import mcp_tokens as store
from daimon.core.stores import workspace_members
from daimon.core.stores.accounts import set_role
from daimon.core.stores.agent_owners import set_owner
from daimon.core.stores.domain import PersonalKeyOwner, Role
from daimon.core.turn_hold import TurnHold
from daimon.testing.factories import (
    make_account,
    make_cli_principal,
    make_platform_principal,
    make_tenant,
    make_web_person,
    mark_principal_foreign,
)
from sqlalchemy import event, literal, text

if TYPE_CHECKING:
    from daimon.core.door_execution import Sessions


_SECRET = b"example-signing-material-at-least-32-bytes"


@dataclass(frozen=True)
class AccountKeys:
    sessions: Sessions
    settings: Settings
    verifier: DaimonJWTVerifier
    owner: PersonalKeyOwner
    now: datetime

    async def inspect(self, token: str):
        return await inspect_account_credential(
            self.sessions, settings=self.settings, verifier=self.verifier, token=token
        )

    async def mint_cli(self, *, now: datetime | None = None) -> str:
        async with self.sessions.begin() as session:
            return await mint_cli_mcp_token(
                session,
                account_id=self.owner.account_id,
                tenant_id=self.owner.tenant_id,
                secret=_SECRET,
                now=now if now is not None else self.now,
                ttl_days=1,
            )

    async def mint_personal(self):
        async with self.sessions.begin() as session:
            return await mint_personal_read_key(session, settings=self.settings, owner=self.owner)


@pytest.fixture
async def keys(pooled_sessionmaker: Sessions) -> AccountKeys:
    now = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=1)
    async with pooled_sessionmaker.begin() as session:
        tenant = await make_tenant(session, workspace_id="123")
        account = await make_account(session, tenant=tenant)
        person = await make_web_person(session, tenant=tenant, account=account)
        principal = await make_platform_principal(
            session, tenant=tenant, account=account, platform="discord", external_id="1001"
        )
        await workspace_members.replace_members(
            session, tenant_id=tenant.id, members={"1001": False}, workspace_name="Example", now=now
        )
    owner = PersonalKeyOwner(
        account_id=account.id,
        tenant_id=tenant.id,
        person_id=person.id,
        principal_id=principal.id,
        platform="discord",
        workspace_id="123",
        platform_user_id="1001",
    )
    settings = Settings(
        _env_file=None,
        database={"url": "postgresql+asyncpg://example.invalid/example"},
        mcp={"jwt_secret": _SECRET.decode(), "public_url": "https://app.example/prefix/mcp"},
    )
    verifier = DaimonJWTVerifier(
        secret=_SECRET,
        sessionmaker=pooled_sessionmaker,
        allow_legacy_tokens=True,
        legacy_token_cutoff=now + timedelta(hours=1),
    )
    return AccountKeys(pooled_sessionmaker, settings, verifier, owner, now)


def _claims(token: str):
    return pyjwt.decode(token, _SECRET, algorithms=["HS256"], options={"verify_aud": False})


async def test_account_entrance_accepts_only_its_two_registered_personal_credentials(
    keys: AccountKeys,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dedicated = await keys.mint_personal()
    cli = await keys.mint_cli()
    async with keys.sessions() as session:
        row = await store.get_mcp_token(session, jti=uuid.UUID(_claims(cli)["jti"]))
    assert row is not None, "the CLI issuer must register the bearer"
    dedicated_facts = await keys.inspect(dedicated.token)
    cli_facts = await keys.inspect(cli)
    assert dedicated_facts == dedicated.facts, "dedicated account facts"
    assert isinstance(cli_facts, PersonalCliFacts), "ordinary CLI account facts"
    assert cli_facts == PersonalCliFacts(row, keys.now + timedelta(days=1)), (
        "ordinary CLI facts should refer to the issued registration"
    )
    bearers_are_hidden = dedicated.token not in repr(dedicated_facts) and cli not in repr(cli_facts)
    assert bearers_are_hidden, "credential facts must omit both bearers"

    clock = SimpleNamespace(get_running_loop=lambda: SimpleNamespace(time=lambda: 100.0))
    monkeypatch.setattr(personal_auth, "asyncio", clock)
    monkeypatch.setattr(mcp_auth, "asyncio", clock)
    for token, facts, expires_at in (
        (dedicated.token, dedicated.facts, dedicated.facts.expires_at),
        (cli, cli_facts, cli_facts.signed_expiry),
    ):
        checked_at = expires_at - timedelta(seconds=1)
        monkeypatch.setattr(
            store.func, "clock_timestamp", lambda checked_at=checked_at: literal(checked_at)
        )
        async with keys.sessions.begin() as session:
            deadline = await confirm_account_credential(
                session, settings=keys.settings, token=token, expected=facts
            )
        assert deadline == 101.0, "a live key confirms with one second of authority"


@pytest.mark.parametrize("failure", ["subject", "audience", "row", "duplicate-kind"])
async def test_account_entrance_never_falls_back_after_a_personal_failure(
    keys: AccountKeys, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    issued = await keys.mint_personal()
    claims = _claims(issued.token)
    if failure == "subject":
        claims["sub"] = (
            f"urn:daimon:personal:{uuid.uuid4()}:{keys.owner.person_id}:{keys.owner.principal_id}:1001"
        )
    if failure == "audience":
        claims["aud"] = "https://app.example/prefix/personal/discord/mcp-identity/456"
    if failure == "row":
        async with keys.sessions.begin() as session:
            await session.execute(
                text("UPDATE mcp_tokens SET label = 'other' WHERE jti = :jti"),
                {"jti": issued.facts.jti},
            )
    if failure == "duplicate-kind":
        candidate = pyjwt.PyJWS().encode(
            b'{"kind":"personal_read","kind":"cli"}', _SECRET, algorithm="HS256"
        )
    else:
        candidate = pyjwt.encode(claims, _SECRET, algorithm="HS256")

    async def unexpected_verification(_token):
        pytest.fail("a rejected dedicated key reached the ordinary verifier")

    monkeypatch.setattr(keys.verifier, "verify_token", unexpected_verification)
    assert await keys.inspect(candidate) == "invalid", f"changed personal {failure} must fail"


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("owner", "coding"),
        ("operator-account", "coding"),
        ("revoked", "invalid"),
        ("forged", "invalid"),
        ("report", "invalid"),
        ("operator-token", "invalid"),
        ("provider-turn", "invalid"),
    ],
)
async def test_only_a_verified_coding_key_gets_the_agent_key_explanation(
    keys: AccountKeys, case: str, expected: str
) -> None:
    agent_id = uuid.uuid4()
    owner = keys.owner
    async with keys.sessions.begin() as session:
        await set_owner(
            session,
            tenant_id=owner.tenant_id,
            agent_id=agent_id,
            owner_account_id=owner.account_id,
            source="admin_assigned",
        )
        if case == "operator-account":
            principal = await make_cli_principal(session, os_user="operator")
            account_id, tenant_id = principal.account_id, principal.tenant_id
        else:
            account_id, tenant_id = owner.account_id, owner.tenant_id
        if case == "operator-token":
            await set_role(session, account_id=account_id, role=Role.ADMIN)
            token = await mint_operator_mcp_token(
                session,
                tenant_id=tenant_id,
                account_id=account_id,
                secret=_SECRET,
                now=keys.now,
                ttl_days=1,
                label="example",
                scopes=frozenset({"tenant:read"}),
            )
        else:
            token = await mint_agent_mcp_token(
                session,
                tenant_id=tenant_id,
                account_id=account_id,
                agent_id=agent_id,
                label="example",
                secret=_SECRET,
                now=keys.now,
                purpose="report" if case == "report" else None,
                surface="provider_turn" if case == "provider-turn" else None,
                chat_execution=case == "provider-turn",
                ttl_days=1 / 144 if case == "provider-turn" else 1,
            )
        if case == "revoked":
            await store.revoke_mcp_token(
                session, jti=uuid.UUID(_claims(token)["jti"]), now=keys.now
            )
    if case == "forged":
        token = pyjwt.encode({**_claims(token), "kind": "cli"}, b"b" * 32, algorithm="HS256")
    elif case != "revoked":
        assert await keys.verifier.verify_token(token) is not None, f"{case} must be a real key"
    assert await keys.inspect(token) == expected, f"account entrance result for {case}"


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("checkout", "invalid"),
        ("held", "invalid"),
        ("foreign", "membership"),
        ("evaluation-tenant", "membership"),
        ("evaluation-item", "invalid"),
        ("purpose", "invalid"),
        ("legacy", "invalid"),
        ("label", "accepted"),
        ("ambiguous", "link"),
        ("missing-link", "link"),
    ],
)
async def test_registered_cli_authority_excludes_panel_and_execution_rows(
    keys: AccountKeys, case: str, expected: str
) -> None:
    cli = await keys.mint_cli()
    owner = keys.owner
    async with keys.sessions.begin() as session:
        if case == "checkout":
            cli = await mint_panel_mcp_token(
                session, account_id=owner.account_id, secret=_SECRET, now=keys.now
            )
        elif case == "held":
            cli, _, _ = await mint_chat_mcp_token(
                session,
                account_id=owner.account_id,
                agent_id=uuid.uuid4(),
                now=keys.now,
                secret=_SECRET,
                hold=TurnHold("discord", "2001", True),
            )
        elif case == "foreign":
            await mark_principal_foreign(session, account_id=owner.account_id)
        elif case in {"evaluation-tenant", "missing-link"}:
            tenant = await make_tenant(
                session, platform="cli", id=EVAL_TENANT_ID if case == "evaluation-tenant" else None
            )
            account = await make_account(session, tenant=tenant)
            await make_cli_principal(session, tenant=tenant, account=account, os_user="user-1")
            cli = await mint_cli_mcp_token(
                session,
                account_id=account.id,
                tenant_id=tenant.id,
                now=keys.now,
                secret=_SECRET,
                ttl_days=1,
            )
        elif case == "evaluation-item":
            await session.execute(
                text("UPDATE mcp_tokens SET eval_item_id = :item WHERE jti = :jti"),
                {"jti": uuid.UUID(_claims(cli)["jti"]), "item": uuid.uuid4()},
            )
        elif case == "purpose":
            await session.execute(
                text("UPDATE mcp_tokens SET purpose = 'report' WHERE jti = :jti"),
                {"jti": uuid.UUID(_claims(cli)["jti"])},
            )
        elif case == "legacy":
            cli = mint_jwt(account_id=owner.account_id, secret=_SECRET, now=keys.now)
        elif case == "label":
            await session.execute(
                text("UPDATE mcp_tokens SET label = 'example' WHERE jti = :jti"),
                {"jti": uuid.UUID(_claims(cli)["jti"])},
            )
        elif case == "ambiguous":
            await session.execute(
                text("""
                    INSERT INTO platform_principals (id, account_id, tenant_id, platform, external_id)
                    VALUES (:id, :account, :tenant, 'discord', '1002')
                    """),
                {"id": uuid.uuid4(), "account": owner.account_id, "tenant": owner.tenant_id},
            )
    if case != "ambiguous":
        assert await keys.verifier.verify_token(cli) is not None, (
            f"{case} must reach personal rules"
        )
    facts = await keys.inspect(cli)
    if expected == "accepted":
        assert isinstance(facts, PersonalCliFacts), "descriptive labels retain personal eligibility"
        assert facts.row.label == "example", "the fresh labelled row supplies the facts"
    else:
        assert facts == expected, f"personal CLI result for {case}"


@pytest.mark.parametrize("offset_us", [-1, 0, 1])
async def test_personal_cli_expiry_uses_the_earlier_signed_second(
    keys: AccountKeys, monkeypatch: pytest.MonkeyPatch, offset_us: int
) -> None:
    token = await keys.mint_cli(now=keys.now + timedelta(microseconds=500_000))
    facts = await keys.inspect(token)
    assert isinstance(facts, PersonalCliFacts), "the genuine key starts live"
    signed_expiry = datetime.fromtimestamp(_claims(token)["exp"], UTC)
    assert facts.signed_expiry == signed_expiry, "preserve signed expiry at integer precision"
    assert facts.row.expires_at == signed_expiry + timedelta(microseconds=500_000), (
        "persisted expiry retains the fractional second"
    )
    checked_at = signed_expiry + timedelta(microseconds=offset_us)
    monkeypatch.setattr(store.func, "clock_timestamp", lambda: literal(checked_at))
    monkeypatch.setattr(
        personal_auth,
        "asyncio",
        SimpleNamespace(get_running_loop=lambda: SimpleNamespace(time=lambda: 100.0)),
    )

    async with keys.sessions.begin() as session:
        inspected = await keys.inspect(token)
        confirmed = await confirm_account_credential(
            session, settings=keys.settings, token=token, expected=facts
        )
    assert inspected == (facts if offset_us == -1 else "invalid"), "inspection uses signed expiry"
    assert confirmed == (100.000001 if offset_us == -1 else "invalid"), (
        "confirmation uses the half-open signed lifetime"
    )


@pytest.mark.parametrize(("returned_at", "expected"), [(100.4, 101.5), (101.5, "invalid")])
async def test_personal_cli_confirmation_counts_time_spent_waiting_for_the_lock(
    keys: AccountKeys, monkeypatch: pytest.MonkeyPatch, returned_at: float, expected: float | str
) -> None:
    token = await keys.mint_cli()
    facts = await keys.inspect(token)
    assert isinstance(facts, PersonalCliFacts), "the genuine key starts live"
    checked_at = facts.signed_expiry - timedelta(seconds=1.5)
    monkeypatch.setattr(store.func, "clock_timestamp", lambda: literal(checked_at))
    clock = 100.0
    monkeypatch.setattr(
        personal_auth,
        "asyncio",
        SimpleNamespace(get_running_loop=lambda: SimpleNamespace(time=lambda: clock)),
    )
    queried = asyncio.Event()
    release = asyncio.Event()

    async with keys.sessions.begin() as session:
        execute = session.execute

        async def hold_query_return(*args, **kwargs):
            reading = await execute(*args, **kwargs)
            queried.set()
            await release.wait()
            return reading

        monkeypatch.setattr(session, "execute", hold_query_return)
        async with asyncio.TaskGroup() as tasks:
            confirmation = tasks.create_task(
                confirm_account_credential(
                    session, settings=keys.settings, token=token, expected=facts
                )
            )
            confirmation.add_done_callback(lambda _: queried.set())
            await queried.wait()
            assert not confirmation.done(), "the confirmation must await the locked query"
            clock = returned_at
            release.set()
    assert confirmation.result() == expected, "time spent awaiting the lock consumes authority"


@pytest.mark.parametrize("family", ["dedicated", "ordinary"])
@pytest.mark.parametrize("change", ["revoked", "replaced", "deadline"])
async def test_account_confirmation_never_adopts_a_replaced_or_revoked_key(
    keys: AccountKeys, monkeypatch: pytest.MonkeyPatch, family: str, change: str
) -> None:
    token = (
        (await keys.mint_personal()).token
        if family == "dedicated"
        else (await keys.mint_cli(now=keys.now + timedelta(microseconds=500_000)))
    )
    facts = await keys.inspect(token)
    assert isinstance(facts, (PersonalKeyFacts, PersonalCliFacts)), "inspection must succeed first"
    jti = uuid.UUID(_claims(token)["jti"])
    async with keys.sessions.begin() as session:
        if change == "revoked":
            await store.revoke_mcp_token(session, jti=jti, now=keys.now)
        elif change == "replaced":
            statement = (
                "UPDATE mcp_tokens SET label = 'other' WHERE jti = :jti"
                if family == "dedicated"
                else "UPDATE mcp_tokens SET created_at = created_at + interval '1 microsecond' WHERE jti = :jti"
            )
            await session.execute(text(statement), {"jti": jti})
    if change == "deadline":
        expiry = facts.expires_at if isinstance(facts, PersonalKeyFacts) else facts.signed_expiry
        checked_at = expiry - timedelta(seconds=1)
        monkeypatch.setattr(store.func, "clock_timestamp", lambda: literal(checked_at))
        ticks = iter([100.0, 101.0])
        clock = SimpleNamespace(get_running_loop=lambda: SimpleNamespace(time=lambda: next(ticks)))
        monkeypatch.setattr(personal_auth, "asyncio", clock)
        monkeypatch.setattr(mcp_auth, "asyncio", clock)
    async with keys.sessions.begin() as session:
        assert (
            await confirm_account_credential(
                session, settings=keys.settings, token=token, expected=facts
            )
            == "invalid"
        ), f"{family} confirmation must refuse {change}"


async def test_account_authentication_distinguishes_registry_failure_from_invalid_token(
    keys: AccountKeys, monkeypatch: pytest.MonkeyPatch
) -> None:
    token = await keys.mint_cli()
    unknown = pyjwt.encode({**_claims(token), "jti": str(uuid.uuid4())}, _SECRET, algorithm="HS256")
    assert await keys.inspect(unknown) == "invalid", "unknown registration is an invalid credential"

    def fail_projection(_connection, _cursor, statement, *_args):
        if "WITH registered AS MATERIALIZED" in statement:
            raise asyncpg.InterfaceError("example registry failure")

    engine = keys.sessions.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", fail_projection)
    try:
        assert await keys.inspect(token) == "unavailable", "driver failure is an unavailable check"
    finally:
        event.remove(engine, "before_cursor_execute", fail_projection)

    entered = asyncio.Event()

    async def await_cancellation(*_args, **_kwargs):
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(personal_auth, "read_personal_cli_key", await_cancellation)
    inspection = asyncio.create_task(keys.inspect(token))
    inspection.add_done_callback(lambda _: entered.set())
    await entered.wait()
    assert not inspection.done(), "inspection must await the registry read"
    inspection.cancel()
    with pytest.raises(asyncio.CancelledError):
        await inspection
