"""Tests of the personal account entrance against issued and registered keys."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import asyncpg
import httpx
import jwt as pyjwt
import pytest
from anthropic import APITimeoutError
from daimon.adapters.mcp import personal_auth
from daimon.adapters.mcp.auth import verifier as verification
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.personal_auth import (
    PersonalAccountVerifier,
    PersonalCliFacts,
    confirm_account_credential,
    inspect_account_credential,
)
from daimon.core import mcp_auth
from daimon.core.config import Settings
from daimon.core.defaults.metadata import MA_METADATA_KEY_CONVERTED_FROM
from daimon.core.evals.eval_tenant import EVAL_TENANT_ID
from daimon.core.ma_identity import derive_agent_uuid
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
from daimon.core.stores import UnflushedReadState, identity, workspace_members
from daimon.core.stores import mcp_tokens as store
from daimon.core.stores.accounts import set_role
from daimon.core.stores.agent_owners import set_owner
from daimon.core.stores.domain import PersonalKeyOwner, Role, WorkspaceMoveMapRow
from daimon.core.stores.workspace_move import upsert_map_entry
from daimon.core.turn_hold import TurnHold
from daimon.testing.factories import (
    make_account,
    make_cli_principal,
    make_platform_principal,
    make_tenant,
    make_web_person,
    mark_principal_foreign,
)
from mux.contracts.errors import ProviderError, ScopeViolation
from pydantic import SecretStr, ValidationError
from sqlalchemy import event, literal, text
from sqlalchemy.exc import DisconnectionError, MultipleResultsFound, SQLAlchemyError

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
    verifier = PersonalAccountVerifier(
        secret=_SECRET,
        sessionmaker=pooled_sessionmaker,
        client=None,
        allow_legacy_tokens=True,
        legacy_token_cutoff=now + timedelta(hours=1),
    )
    return AccountKeys(pooled_sessionmaker, settings, verifier, owner, now)


def _claims(token: str):
    return pyjwt.decode(token, _SECRET, algorithms=["HS256"], options={"verify_aud": False})


async def _issued(keys, family):
    token = (await keys.mint_personal()).token if family == "dedicated" else await keys.mint_cli()
    facts = await keys.inspect(token)
    assert isinstance(facts, (PersonalKeyFacts, PersonalCliFacts))
    return token, facts


async def _confirm(keys, token, facts):
    async with keys.sessions() as session:
        return await confirm_account_credential(
            session, settings=keys.settings, token=token, expected=facts
        )


async def _converted_key(keys):
    owner = keys.owner
    old_source = "agent_01" + "A" * 22
    new_source = "agent_01" + "B" * 22
    old = derive_agent_uuid(tenant_id=owner.tenant_id, ma_agent_id=old_source)
    new = derive_agent_uuid(tenant_id=owner.tenant_id, ma_agent_id=new_source)
    async with keys.sessions.begin() as session:
        await set_owner(
            session,
            tenant_id=owner.tenant_id,
            agent_id=old,
            owner_account_id=owner.account_id,
            source="admin_assigned",
        )
        token = await mint_agent_mcp_token(
            session,
            tenant_id=owner.tenant_id,
            account_id=owner.account_id,
            agent_id=old,
            secret=_SECRET,
            now=keys.now,
            ttl_days=1,
            label="example",
            purpose="coding",
        )
    assert await keys.inspect(token) == "coding"
    jti = uuid.UUID(_claims(token)["jti"])
    async with keys.sessions.begin() as session:
        await set_owner(
            session,
            tenant_id=owner.tenant_id,
            agent_id=new,
            owner_account_id=owner.account_id,
            source="admin_assigned",
        )
        await session.execute(
            text("UPDATE mcp_tokens SET agent_id = :new WHERE jti = :jti"),
            {"new": str(new), "jti": jti},
        )
        row = await store.get_mcp_token(session, jti=jti)
    assert row is not None and row.agent_id == str(new)
    assert _claims(token)["agent_id"] == str(old)
    return token, old, new, old_source, new_source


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
    assert getattr(cli_facts, "platform_user_id", None) == keys.owner.platform_user_id
    expected = PersonalCliFacts(
        row,
        keys.now + timedelta(days=1),
        keys.owner.platform_user_id,
    )
    assert cli_facts == expected, "the CLI registration must retain the verified user"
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
        ("extra-claim", "invalid"),
        ("upper-sub", "invalid"),
        ("upper-jti", "invalid"),
        ("fractional-iat", "invalid"),
        ("fractional-exp", "invalid"),
        ("boolean-iat", "invalid"),
        ("boolean-exp", "invalid"),
        ("client", "invalid"),
        ("renewal", "invalid"),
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
        elif case in {"client", "renewal"}:
            if case == "client":
                statement = "UPDATE mcp_tokens SET client = 'example' WHERE jti = :jti"
            else:
                statement = "UPDATE mcp_tokens SET renewal_root = jti WHERE jti = :jti"
            await session.execute(text(statement), {"jti": uuid.UUID(_claims(cli)["jti"])})
        elif case in {
            "extra-claim",
            "upper-sub",
            "upper-jti",
            "fractional-iat",
            "fractional-exp",
            "boolean-iat",
            "boolean-exp",
        }:
            claims = _claims(cli)
            if case == "extra-claim":
                claims["extra"] = True
            elif case == "upper-sub":
                claims["sub"] = (
                    claims["sub"].upper()
                    if claims["sub"].upper() != claims["sub"]
                    else uuid.UUID(claims["sub"]).hex
                )
            elif case == "upper-jti":
                claims["jti"] = (
                    claims["jti"].upper()
                    if claims["jti"].upper() != claims["jti"]
                    else uuid.UUID(claims["jti"]).hex
                )
            else:
                field = case.split("-")[1]
                claims[field] = True if case.startswith("boolean") else float(claims[field])
            cli = pyjwt.encode(claims, _SECRET, algorithm="HS256")
    if case not in {"ambiguous", "boolean-exp"}:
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

    converted, old, new, old_source, new_source = await _converted_key(keys)

    assert await keys.inspect(converted) == "unavailable", (
        "a provider without credentials cannot establish conversion"
    )

    ordinary = DaimonJWTVerifier(
        secret=_SECRET,
        sessionmaker=keys.sessions,
        converted_from=verification.agent_converted_from(None, keys.sessions),
    )
    assert await replace(keys, verifier=ordinary).inspect(converted) == "setup"

    request = httpx.Request("GET", "https://records.example/agent")
    remote = AsyncMock(side_effect=APITimeoutError(request=request))
    client = SimpleNamespace(beta=SimpleNamespace(agents=SimpleNamespace(retrieve=remote)))
    checking = replace(
        keys,
        verifier=PersonalAccountVerifier(
            secret=_SECRET,
            sessionmaker=keys.sessions,
            client=client,
        ),
    )
    assert await checking.inspect(converted) == "unavailable", (
        "a provider timeout must survive the real conversion path"
    )
    remote.assert_awaited_once_with(str(new))

    ordinary = DaimonJWTVerifier(
        secret=_SECRET,
        sessionmaker=keys.sessions,
        converted_from=verification.agent_converted_from(client, keys.sessions),
    )
    assert await ordinary.verify_token(converted) is None
    assert remote.await_count == 2

    async def malformed(*_args):
        return httpx.Response(200, content=b"{").json()

    remote.side_effect = malformed
    assert await checking.inspect(converted) == "unavailable"
    remote.side_effect = None
    for result in (
        SimpleNamespace(id=str(new)),
        SimpleNamespace(id=str(new), metadata={}, tools=None),
    ):
        remote.return_value = result
        assert await checking.inspect(converted) == "unavailable"

    with monkeypatch.context() as patch:
        reading = AsyncMock()
        patch.setattr(personal_auth, "retrieve_agent", reading)
        for error in (
            ProviderError("transient_network", retryable=True),
            ProviderError("not_found", retryable=False),
            ProviderError("permission", retryable=False),
            ScopeViolation(str(new), "record unavailable"),
            httpx.ReadTimeout("record timeout", request=request),
            TimeoutError(),
            MultipleResultsFound(),
            asyncpg.InterfaceError("record read"),
            ValidationError.from_exception_data("Record", []),
        ):
            reading.side_effect = error
            assert await keys.inspect(converted) == "unavailable", type(error).__name__

        for fault in (
            ValueError,
            TypeError,
            AttributeError,
            LookupError,
            RuntimeError,
            OverflowError,
        ):
            reading.side_effect = fault("defect")
            with pytest.raises(fault, match="defect"):
                await keys.inspect(converted)
        reading.side_effect = None
        for result, expected in (
            (SimpleNamespace(metadata={}), "invalid"),
            (SimpleNamespace(metadata=None), "invalid"),
            (SimpleNamespace(metadata={MA_METADATA_KEY_CONVERTED_FROM: "other"}), "invalid"),
            (SimpleNamespace(metadata=[]), "unavailable"),
            (SimpleNamespace(metadata={MA_METADATA_KEY_CONVERTED_FROM: 1}), "unavailable"),
            (None, "unavailable"),
            (SimpleNamespace(metadata={MA_METADATA_KEY_CONVERTED_FROM: str(old)}), "coding"),
        ):
            reading.return_value = result
            assert await keys.inspect(converted) == expected

        args, kwargs = reading.await_args
        assert args == (None, str(new))
        assert kwargs["scope"].tenant_id == str(keys.owner.tenant_id)
        assert kwargs["records"] is keys.sessions

        reading.side_effect = asyncio.CancelledError()
        with pytest.raises(asyncio.CancelledError):
            await keys.inspect(converted)

        async with keys.sessions.begin() as session:
            await upsert_map_entry(
                session,
                WorkspaceMoveMapRow(
                    kind="agent",
                    old_id=old_source,
                    new_id=new_source,
                    source_version="1",
                ),
            )
            await session.execute(
                text(
                    "UPDATE workspace_move_map SET copied_at = :at "
                    "WHERE kind = 'agent' AND old_id = :old"
                ),
                {"at": keys.now + timedelta(seconds=1), "old": old_source},
            )
        reading.reset_mock()
        assert await keys.inspect(converted) == "coding"
        reading.assert_not_awaited()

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


@pytest.mark.parametrize("phase", ["inspect", "confirm"])
@pytest.mark.parametrize("family", ["dedicated", "ordinary"])
@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        "x" * 31,
        "\ud800",
        "ssh-rsa " + "x" * 40,
    ],
    ids=["missing", "empty", "short", "encoding", "wrong-material"],
)
async def test_account_signing_setup_is_distinct(keys, family, value, phase):
    token, facts = await _issued(keys, family)
    settings = keys.settings.model_copy(deep=True)
    settings.mcp.jwt_secret = None if value is None else SecretStr(value)
    changed = replace(keys, settings=settings)
    if phase == "inspect":
        assert await changed.inspect(token) == "setup"
    else:
        assert await _confirm(changed, token, facts) == "setup"


@pytest.mark.parametrize("phase", ["inspect", "confirm"])
@pytest.mark.parametrize(
    "value",
    [
        "-----BEGIN " + "x" * 32,
        "{" + "x" * 32 + "}",
    ],
    ids=["unimportable", "object-shaped"],
)
async def test_personal_cli_rejects_unusable_verification_material(keys, value, phase):
    token, facts = await _issued(keys, "ordinary")
    settings = keys.settings.model_copy(deep=True)
    settings.mcp.jwt_secret = SecretStr(value)
    verifier = PersonalAccountVerifier(
        secret=value.encode(), sessionmaker=keys.sessions, client=None
    )
    changed = replace(keys, settings=settings, verifier=verifier)
    if phase == "inspect":
        assert await changed.inspect(token) == "setup"
    else:
        assert await _confirm(changed, token, facts) == "setup"


async def test_account_signing_uses_encoded_bytes_and_the_configured_secret(keys):
    value = "é" * 16
    secret = value.encode("utf-8")
    assert len(secret) == 32
    settings = keys.settings.model_copy(deep=True)
    settings.mcp.jwt_secret = SecretStr(value)
    verifier = PersonalAccountVerifier(secret=secret, sessionmaker=keys.sessions, client=None)
    changed = replace(keys, settings=settings, verifier=verifier)
    async with keys.sessions.begin() as session:
        token = await mint_cli_mcp_token(
            session,
            account_id=keys.owner.account_id,
            tenant_id=keys.owner.tenant_id,
            secret=secret,
            now=keys.now,
            ttl_days=1,
        )
    facts = await changed.inspect(token)
    assert isinstance(facts, PersonalCliFacts)
    assert isinstance(await _confirm(changed, token, facts), float)
    assert await replace(changed, verifier=keys.verifier).inspect(token) == "setup"

    dedicated = await changed.mint_personal()
    assert await changed.inspect(dedicated.token) == dedicated.facts
    assert isinstance(await _confirm(changed, dedicated.token, dedicated.facts), float)

    settings.mcp.public_url = None
    assert await changed.inspect(dedicated.token) == "setup"
    assert await _confirm(changed, dedicated.token, dedicated.facts) == "setup"
    assert await changed.inspect(token) == facts
    assert isinstance(await _confirm(changed, token, facts), float)


@pytest.mark.parametrize("phase", ["inspect", "confirm"])
@pytest.mark.parametrize("family", ["dedicated", "ordinary"])
@pytest.mark.parametrize(
    "failure",
    [
        lambda: DisconnectionError("registry"),
        lambda: MultipleResultsFound(),
        lambda: asyncpg.InterfaceError("registry"),
        lambda: asyncpg.QueryCanceledError("registry"),
        lambda: asyncpg.ProtocolError("registry"),
        lambda: TimeoutError(),
        lambda: OSError("registry"),
        lambda: UnicodeDecodeError("utf-8", b"\xff", 0, 1, "registry"),
        lambda: UnflushedReadState("pending change"),
    ],
    ids=[
        "database",
        "cardinality",
        "interface",
        "statement-timeout",
        "protocol",
        "timeout",
        "transport",
        "decoding",
        "pending",
    ],
)
async def test_account_registry_failures_at_both_checks(keys, family, failure, phase):
    token, facts = await _issued(keys, family)
    queries = []

    def fail(_connection, _cursor, statement, *_args):
        if "WITH registered AS MATERIALIZED" in statement:
            queries.append("FOR SHARE" in statement)
            raise failure()

    engine = keys.sessions.kw["bind"].sync_engine
    event.listen(engine, "before_cursor_execute", fail)
    try:
        if phase == "inspect":
            assert await keys.inspect(token) == "unavailable"
        else:
            assert await _confirm(keys, token, facts) == "unavailable"
    finally:
        event.remove(engine, "before_cursor_execute", fail)
    assert queries == [phase == "confirm"]


@pytest.mark.parametrize("family", ["dedicated", "ordinary"])
async def test_account_confirmation_propagates_cancellation(keys, family, monkeypatch):
    token, facts = await _issued(keys, family)
    entered = asyncio.Event()

    async with keys.sessions() as session:
        execute = session.execute

        async def block(*args, **kwargs):
            result = await execute(*args, **kwargs)
            entered.set()
            await asyncio.Event().wait()
            return result

        monkeypatch.setattr(session, "execute", block)
        task = asyncio.create_task(
            confirm_account_credential(session, settings=keys.settings, token=token, expected=facts)
        )
        task.add_done_callback(lambda _: entered.set())
        await entered.wait()
        assert not task.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ("suspend", "suspended"),
        ("unlink", "link"),
        ("membership", "membership"),
        ("missing", "missing_tenant"),
    ],
)
async def test_dedicated_owner_refusals(keys, monkeypatch, change, expected):
    token, facts = await _issued(keys, "dedicated")
    owner = keys.owner
    if change == "missing":
        read = identity.read_personal_key_identity
        absent = uuid.uuid4()

        async def missing(session, *, tenant_id, account_id):
            assert tenant_id == owner.tenant_id
            return await read(session, tenant_id=absent, account_id=account_id)

        monkeypatch.setattr(identity, "read_personal_key_identity", missing)
    else:
        async with keys.sessions.begin() as session:
            if change == "suspend":
                await session.execute(
                    text("UPDATE web_people SET status = 'suspended' WHERE id = :id"),
                    {"id": owner.person_id},
                )
            elif change == "unlink":
                await session.execute(
                    text("DELETE FROM platform_principals WHERE id = :id"),
                    {"id": owner.principal_id},
                )
            else:
                await session.execute(
                    text("DELETE FROM workspace_member_syncs WHERE tenant_id = :id"),
                    {"id": owner.tenant_id},
                )
    assert await keys.inspect(token) == expected
    assert await _confirm(keys, token, facts) == "invalid"


async def test_personal_account_unreadable_role(keys):
    token = await keys.mint_cli()
    async with keys.sessions.begin() as session:
        await session.execute(
            text("UPDATE accounts SET role = 'unknown' WHERE id = :id"),
            {"id": keys.owner.account_id},
        )
    assert await keys.inspect(token) == "unavailable"


async def test_personal_coding_key_rechecks_identity(keys, monkeypatch):
    token, old, _, _, _ = await _converted_key(keys)
    monkeypatch.setattr(
        personal_auth,
        "retrieve_agent",
        AsyncMock(
            return_value=SimpleNamespace(metadata={MA_METADATA_KEY_CONVERTED_FROM: str(old)})
        ),
    )
    read = personal_auth.get_mcp_token

    async def add_principal(session, *, jti):
        row = await read(session, jti=jti)
        async with keys.sessions.begin() as writer:
            await writer.execute(
                text("""
                    INSERT INTO platform_principals
                        (id, account_id, tenant_id, platform, external_id)
                    VALUES (:id, :account, :tenant, :platform, '1002')
                """),
                {
                    "id": uuid.uuid4(),
                    "account": keys.owner.account_id,
                    "tenant": keys.owner.tenant_id,
                    "platform": keys.owner.platform,
                },
            )
        return row

    monkeypatch.setattr(personal_auth, "get_mcp_token", add_principal)
    assert await keys.inspect(token) == "link"


@pytest.mark.parametrize("family", ["dedicated", "ordinary"])
async def test_account_defects_escape(keys, monkeypatch, family):
    token, facts = await _issued(keys, family)
    module, name = (
        (store, "lock_personal_key")
        if family == "dedicated"
        else (personal_auth, "lock_personal_cli_key")
    )
    for fault in (ValueError, RuntimeError, OverflowError):
        with monkeypatch.context() as patch:
            failing = _fail_read(patch, module, name, fault("defect"))
            with pytest.raises(fault, match="defect"):
                await _confirm(keys, token, facts)
            failing.assert_awaited_once()
        if family == "ordinary":
            with monkeypatch.context() as patch:
                failing = _fail_read(patch, keys.verifier, "verify_token", fault("defect"))
                with pytest.raises(fault, match="defect"):
                    await keys.inspect(token)
                failing.assert_awaited_once()


@pytest.mark.parametrize("family", ["dedicated", "ordinary"])
@pytest.mark.parametrize(
    "failure",
    ["loop", "sample", "runtime", "value", "overflow", "return", "infinite", "nan"],
)
async def test_account_clock_failure_is_unavailable(keys, monkeypatch, family, failure):
    token, facts = await _issued(keys, family)
    samples = 0

    def now():
        nonlocal samples
        samples += 1
        if failure == "sample" and samples == 1:
            raise OSError("clock")
        if samples == 1 and failure in {"runtime", "value", "overflow"}:
            fault = {
                "runtime": RuntimeError,
                "value": ValueError,
                "overflow": OverflowError,
            }[failure]
            raise fault("clock")
        if failure == "return" and samples == 2:
            raise RuntimeError("clock")
        if failure == "infinite" and samples == 1:
            return float("inf")
        if failure == "nan" and samples == 2:
            return float("nan")
        return 100.0

    def get_loop():
        if failure == "loop":
            raise RuntimeError("clock")
        return SimpleNamespace(time=now)

    clock = SimpleNamespace(get_running_loop=get_loop)
    monkeypatch.setattr(personal_auth, "asyncio", clock)
    monkeypatch.setattr(mcp_auth, "asyncio", clock)
    assert await _confirm(keys, token, facts) == "unavailable"


@pytest.mark.parametrize("family", ["dedicated", "ordinary"])
async def test_account_confirmation_requires_the_original_signature(keys, family):
    token, facts = await _issued(keys, family)
    changed = pyjwt.encode(_claims(token), b"b" * 32, algorithm="HS256")
    assert await keys.inspect(changed) == "invalid"
    assert await _confirm(keys, changed, facts) == "invalid"


async def test_account_nonfinite_expiry_is_invalid(keys):
    import json

    token = await keys.mint_cli()
    claims = _claims(token)
    claims["exp"] = "numeric-placeholder"
    payload = json.dumps(claims).replace('"numeric-placeholder"', "1e999").encode()
    changed = pyjwt.PyJWS().encode(payload, _SECRET, algorithm="HS256")
    assert await keys.inspect(changed) == "invalid"


def _fail_read(patch, module, name, error):
    failing = AsyncMock(side_effect=error)
    patch.setattr(module, name, failing)
    return failing


async def test_verification_get_account_with_tenant(keys, monkeypatch):
    token = await keys.mint_cli()
    for error in (asyncpg.InterfaceError("identity"), TimeoutError()):
        with monkeypatch.context() as patch:
            failing = _fail_read(patch, verification, "get_account_with_tenant", error)
            assert await keys.inspect(token) == "unavailable"
            failing.assert_awaited_once()


async def test_verification_matches_workspace_move(keys, monkeypatch):
    token, _, _, _, _ = await _converted_key(keys)
    with monkeypatch.context() as patch:
        reading = AsyncMock()
        patch.setattr(personal_auth, "retrieve_agent", reading)
        failing = _fail_read(
            patch, verification, "matches_workspace_move", DisconnectionError("workspace move")
        )
        assert await keys.inspect(token) == "unavailable"
        failing.assert_awaited_once()
        reading.assert_not_awaited()


async def test_personal_auth_get_mcp_token(keys, monkeypatch):
    token, old, _, _, _ = await _converted_key(keys)
    async with keys.sessions.begin() as session:
        await session.execute(
            text("UPDATE mcp_tokens SET agent_id = :agent WHERE jti = :jti"),
            {"agent": str(old), "jti": uuid.UUID(_claims(token)["jti"])},
        )
    assert await keys.inspect(token) == "coding"
    with monkeypatch.context() as patch:
        failing = _fail_read(patch, personal_auth, "get_mcp_token", MultipleResultsFound())
        assert await keys.inspect(token) == "unavailable"
        failing.assert_awaited_once()


async def test_personal_auth_would_coding_key_pass(keys, monkeypatch):
    token, old, _, _, _ = await _converted_key(keys)
    async with keys.sessions.begin() as session:
        await session.execute(
            text("UPDATE mcp_tokens SET agent_id = :agent WHERE jti = :jti"),
            {"agent": str(old), "jti": uuid.UUID(_claims(token)["jti"])},
        )
    assert await keys.inspect(token) == "coding"
    with monkeypatch.context() as patch:
        failing = _fail_read(
            patch, personal_auth, "would_coding_key_pass", asyncpg.ProtocolError("standing")
        )
        assert await keys.inspect(token) == "unavailable"
        failing.assert_awaited_once()


async def test_identity_read_personal_key_identity_timeout(keys, monkeypatch):
    token, facts = await _issued(keys, "dedicated")
    with monkeypatch.context() as patch:
        failing = _fail_read(patch, identity, "read_personal_key_identity", TimeoutError())
        assert await keys.inspect(token) == "unavailable"
        failing.assert_awaited_once()
    with monkeypatch.context() as patch:
        failing = _fail_read(patch, identity, "read_personal_key_identity", TimeoutError())
        assert await _confirm(keys, token, facts) == "unavailable"
        failing.assert_awaited_once()


async def test_store_read_and_lock_personal_key(keys, monkeypatch):
    token, facts = await _issued(keys, "dedicated")
    with monkeypatch.context() as patch:
        error = ValidationError.from_exception_data("Credential", [])
        failing = _fail_read(patch, store, "read_personal_key", error)
        assert await keys.inspect(token) == "invalid"
        failing.assert_awaited_once()
    with monkeypatch.context() as patch:
        error = ValidationError.from_exception_data("Credential", [])
        failing = _fail_read(patch, store, "lock_personal_key", error)
        assert await _confirm(keys, token, facts) == "invalid"
        failing.assert_awaited_once()


async def test_personal_auth_read_and_lock_personal_cli_key(keys, monkeypatch):
    token, facts = await _issued(keys, "ordinary")
    with monkeypatch.context() as patch:
        error = ValidationError.from_exception_data("Credential", [])
        failing = _fail_read(patch, personal_auth, "read_personal_cli_key", error)
        assert await keys.inspect(token) == "unavailable"
        failing.assert_awaited_once()
    with monkeypatch.context() as patch:
        error = ValidationError.from_exception_data("Credential", [])
        failing = _fail_read(patch, personal_auth, "lock_personal_cli_key", error)
        assert await _confirm(keys, token, facts) == "unavailable"
        failing.assert_awaited_once()


async def test_verification_append_event(keys, monkeypatch):
    token, _, _, _, _ = await _converted_key(keys)
    async with keys.sessions.begin() as session:
        await store.revoke_mcp_token(session, jti=uuid.UUID(_claims(token)["jti"]), now=keys.now)
    with monkeypatch.context() as patch:
        failing = _fail_read(patch, verification, "append_event", SQLAlchemyError("audit"))
        assert await keys.inspect(token) == "invalid"
        failing.assert_awaited_once()


async def test_fresh_inspection_session_aexit(keys, monkeypatch):
    token, facts = await _issued(keys, "ordinary")
    selected = keys.sessions()
    session_class = type(selected)
    exit_session = session_class.__aexit__
    failures = []

    async def fail_after_cleanup(session, *args):
        await exit_session(session, *args)
        if session is selected:
            failures.append(args)
            assert args == (None, None, None)
            raise OSError("session cleanup")

    with monkeypatch.context() as patch:
        patch.setattr(session_class, "__aexit__", fail_after_cleanup)
        checking = replace(keys, sessions=lambda: selected)
        assert await checking.inspect(token) == "unavailable"
    assert failures == [(None, None, None)]
    assert await keys.inspect(token) == facts


async def test_identity_read_personal_key_identity_cancelled(keys, monkeypatch):
    token, _ = await _issued(keys, "dedicated")
    entered = asyncio.Event()

    async def await_cancellation(*_args, **_kwargs):
        entered.set()
        await asyncio.Event().wait()

    with monkeypatch.context() as patch:
        reading = AsyncMock(side_effect=await_cancellation)
        patch.setattr(identity, "read_personal_key_identity", reading)
        inspection = asyncio.create_task(keys.inspect(token))
        inspection.add_done_callback(lambda _: entered.set())
        await entered.wait()
        assert not inspection.done()
        inspection.cancel()
        with pytest.raises(asyncio.CancelledError):
            await inspection
        reading.assert_awaited_once()
