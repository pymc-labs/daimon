"""A session's own relay vault carries its session-bound credential to the identity relays."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import datetime as dt
import json
import uuid
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

import httpx
import jwt as pyjwt
import pytest
from anthropic import AsyncAnthropic
from daimon.core import mcp_vault
from daimon.core.lead_intake_execution import current_intake_execution
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import chat_token_label
from daimon.core.mcp_identity import (
    RELAY_CLAIM,
    RelayBinding,
    encode_seed,
    generate_signing_key,
    parse_relay_claim,
    relay_url,
)
from daimon.core.mcp_vault import (
    RELAY_METADATA_KEY,
    RELAY_READ_TTL,
    archive_relay_vaults,
    chat_mcp_credential,
    create_relay_vault,
    mint_relay_read_token,
    refresh_mounted_mcp_vaults,
    relay_read_token,
)
from daimon.core.stores import identity
from daimon.core.stores.domain import Role
from daimon.core.stores.mcp_tokens import get_mcp_token, revoke_mcp_token
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import bind_origin_session, create_origin
from daimon.core.turn_hold import TurnHold
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.wire import compare_wire
from mux.contracts.ids import Scope
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from packages.adapters.mcp.tests.test_identity_relay import (
    _post,
    _relay,
    _tool_call,
)
from packages.adapters.mcp.tests.test_identity_relay_callers import (
    _FIXED_NOW,
    _PINNED_KEY,
    _PinnedSigner,
    _WireUpstream,
    fixed_row_ids,
)

PUBLIC_URL = "https://daimon.example.com/mcp"
RELAY = relay_url(PUBLIC_URL, "tools")
OTHER = relay_url(PUBLIC_URL, "Other/")
SCOPE = Scope.legacy_host_authorized(call_site="test")
NOW = dt.datetime(2026, 10, 1, tzinfo=dt.UTC)
SECRET = b"s" * 32
RENEWED_WIRE = json.loads(Path(__file__).with_name("mcp_vault_renewed_wire.json").read_text())


class _Vault:
    """One vault's credentials, as the provider would hold them, tokens included."""

    def __init__(self, display_name: str, creds: list[dict[str, Any]] | None = None) -> None:
        self.display_name = display_name
        self.creds = creds or []
        self.writes: list[tuple[str, dict[str, Any]]] = []
        self.archived = False

    def by_url(self, url: str) -> dict[str, Any]:
        (cred,) = [c for c in self.creds if c["auth"]["mcp_server_url"] == url]
        return cred

    def vault(self) -> dict[str, Any]:
        return {
            "id": "vlt_1",
            "type": "vault",
            "display_name": self.display_name,
            "metadata": {},
            "archived_at": "2026-09-01T00:00:00Z" if self.archived else None,
            "created_at": "2026-09-01T00:00:00Z",
            "updated_at": "2026-09-01T00:00:00Z",
        }

    def handler(self) -> Callable[[httpx.Request], httpx.Response]:
        def handle(req: httpx.Request) -> httpx.Response:
            path = req.url.path
            if path == "/v1/vaults" and req.method == "POST":
                self.display_name = json.loads(req.content)["display_name"]
                return httpx.Response(200, json=self.vault())
            if path == "/v1/vaults/vlt_1/archive" and req.method == "POST":
                self.archived = True
                return httpx.Response(200, json=self.vault())
            if path == "/v1/vaults" and req.method == "GET":
                vault: dict[str, Any] = {
                    "id": "vlt_1",
                    "type": "vault",
                    "display_name": self.display_name,
                    "metadata": {},
                    "archived_at": None,
                    "created_at": "2026-09-01T00:00:00Z",
                    "updated_at": "2026-09-01T00:00:00Z",
                }
                return httpx.Response(200, json={"data": [vault], "has_more": False})
            if path == "/v1/vaults/vlt_1/credentials" and req.method == "GET":
                public = [
                    {**c, "auth": {k: v for k, v in c["auth"].items() if k != "token"}}
                    for c in self.creds
                ]
                return httpx.Response(200, json={"data": public, "has_more": False})
            if path == "/v1/vaults/vlt_1" and req.method == "GET":
                return httpx.Response(200, json=self.vault())
            body = json.loads(req.content)
            if path == "/v1/vaults/vlt_1/credentials" and req.method == "POST":
                cred: dict[str, Any] = {
                    "id": f"vcrd_{len(self.creds)}",
                    "type": "vault_credential",
                    "vault_id": "vlt_1",
                    "metadata": body.get("metadata") or {},
                    "created_at": "2026-10-01T00:00:00Z",
                    "updated_at": "2026-10-01T00:00:00Z",
                    "auth": body["auth"],
                }
                self.creds.append(cred)
                self.writes.append(("create", body))
                return httpx.Response(200, json=cred)
            if path.startswith("/v1/vaults/vlt_1/credentials/") and req.method == "POST":
                (cred,) = [c for c in self.creds if c["id"] == path.rsplit("/", 1)[-1]]
                cred["metadata"] = body.get("metadata") or {}
                cred["auth"] = {**cred["auth"], **body["auth"]}
                self.writes.append(("update", body))
                return httpx.Response(200, json=cred)
            raise AssertionError(f"unexpected call: {req.method} {req.url}")

        return handle


def _client(vault: _Vault) -> AsyncAnthropic:
    transport = httpx.MockTransport(vault.handler())
    return AsyncAnthropic(api_key="sk-test", http_client=httpx.AsyncClient(transport=transport))


async def _account(factory: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    async with factory() as db, db.begin():
        tenant = await make_tenant(db, platform="discord")
        account = await make_account(db, tenant=tenant)
    return account.id


def _signed(cred: dict[str, Any]) -> dict[str, Any]:
    return pyjwt.decode(
        cred["auth"]["token"], SECRET, algorithms=["HS256"], options={"verify_exp": False}
    )


async def _refresh(
    factory: async_sessionmaker[AsyncSession],
    vault: _Vault,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    *,
    relay_urls: tuple[str, ...],
    now: dt.datetime,
) -> None:
    await refresh_mounted_mcp_vaults(
        _client(vault), vault_ids=["vlt_1"], account_id=account_id, agent_id=agent_id,
        jwt_secret=SECRET, public_url=PUBLIC_URL, now=now, session_factory=factory,
        scope=SCOPE, relay_urls=relay_urls,
    )  # fmt: skip


async def _relay_vault(
    factory: async_sessionmaker[AsyncSession],
    binding: RelayBinding,
    *urls: str,
    account_id: uuid.UUID | None = None,
    agent_id: uuid.UUID | None = None,
    now: dt.datetime = NOW,
) -> tuple[_Vault, uuid.UUID, uuid.UUID]:
    account_id = account_id or await _account(factory)
    agent_id = agent_id or uuid.uuid4()
    vault = _Vault("unused")
    await create_relay_vault(
        _client(vault), session_factory=factory, account_id=account_id, agent_id=agent_id,
        jwt_secret=SECRET, relay_urls=urls, relay=binding, now=now, scope=SCOPE,
    )  # fmt: skip
    return vault, account_id, agent_id


async def test_relay_vault_holds_one_session_bound_credential_per_relay_url(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    key = uuid.uuid4()
    seed = encode_seed(generate_signing_key())
    vault, account_id, agent_id = await _relay_vault(
        db_session_factory, RelayBinding("Helper", key), RELAY, OTHER
    )
    assert vault.display_name == f"daimon-relay:{account_id}:{agent_id}", "its own vault"
    first, second = vault.by_url(RELAY), vault.by_url(OTHER)
    assert first["auth"]["token"] == second["auth"]["token"], "one credential serves each relay"
    assert first["metadata"][RELAY_METADATA_KEY] == "true", "the credential is marked"
    assert _signed(first)[RELAY_CLAIM] == {"agent_name": "Helper", "session": str(key)}, (
        "the session's binding is signed into the credential"
    )
    assert pyjwt.get_unverified_header(first["auth"]["token"])["alg"] == "HS256", (
        "the runtime only ever holds Daimon's own chat token, never an identity token"
    )
    assert seed not in json.dumps(vault.creds), "no signing key reaches the vault"


async def test_headless_relay_credential_names_no_session(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vault, _, _ = await _relay_vault(db_session_factory, RelayBinding("Helper"), RELAY)
    assert _signed(vault.by_url(RELAY))[RELAY_CLAIM] == {"agent_name": "Helper"}, (
        "a routine's credential binds no session, so the relay names no person for it"
    )


async def test_refresh_keeps_a_routines_signed_owner_and_destination(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    routine_id, execution = uuid.uuid4(), uuid.uuid4()
    binding = RelayBinding(
        "Helper", routine_id=routine_id, owner="42", destination="channel:9:", execution=execution
    )
    vault, account_id, agent_id = await _relay_vault(db_session_factory, binding, RELAY)
    assert _signed(vault.by_url(RELAY))[RELAY_CLAIM]["owner"] == "42"
    await _refresh(
        db_session_factory, vault, account_id, agent_id, relay_urls=(RELAY, OTHER),
        now=NOW + dt.timedelta(minutes=20),
    )  # fmt: skip
    for url in (RELAY, OTHER):
        claim = _signed(vault.by_url(url))[RELAY_CLAIM]
        assert (claim["routine"], claim["owner"], claim["destination"], claim["execution"]) == (
            str(routine_id),
            "42",
            "channel:9:",
            str(execution),
        ), "kept on refresh, with the fire the run was bound to"


@pytest.mark.usefixtures(fixed_row_ids.__name__)
@pytest.mark.parametrize("add_destination", [False, True])
async def test_refresh_keeps_the_binding_and_adds_a_relay_attached_since(
    db_session_factory: async_sessionmaker[AsyncSession],
    add_destination: bool,
) -> None:
    key = uuid.UUID(int=42)
    account_id = await _account(db_session_factory)
    async with db_session_factory() as db:
        tenant_id = (
            await db.execute(
                text("SELECT tenant_id FROM accounts WHERE id = :account"), {"account": account_id}
            )
        ).scalar_one()
    agent_id = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id="agent_a")
    current = dt.datetime.now(dt.UTC)
    vault, account_id, agent_id = await _relay_vault(
        db_session_factory,
        RelayBinding("Helper", key, grant="grant-1"),
        RELAY,
        account_id=account_id,
        agent_id=agent_id,
        now=current - dt.timedelta(minutes=20),
    )
    old = vault.by_url(RELAY)["auth"]["token"]

    async with db_session_factory() as db, db.begin():
        await identity.create_platform_principal(
            db,
            tenant_id=tenant_id,
            platform="discord",
            external_id="user-1",
            account_id=account_id,
        )
        await create_thread_session(
            db,
            id=key,
            tenant_id=tenant_id,
            platform="discord",
            thread_id="chan-1",
            account_id=account_id,
            ma_session_id="sess_1",
            ma_agent_id="agent_a",
            channel_id="chan-1",
        )
        origin = await create_origin(
            db,
            tenant_id=tenant_id,
            account_id=account_id,
            platform="discord",
            parent_channel_id="chan-1",
            thread_id="chan-1",
            responder_ma_agent_id="agent_a",
            responder_name="Helper",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            expires_at=current + dt.timedelta(hours=1),
            now=current,
            sender_foreign=False,
            shared_channel=False,
            platform_channel_id="chan-1",
            platform_message_id="msg-1",
        )
        await bind_origin_session(
            db, origin_id=origin.id, chat_session_id="grant-1", human_invocation=True
        )

    await _refresh(
        db_session_factory, vault, account_id, agent_id,
        relay_urls=(RELAY, OTHER) if add_destination else (RELAY,),
        now=current,
    )  # fmt: skip

    renewed = vault.by_url(RELAY)
    assert renewed["auth"]["token"] != old, "a credential near expiry is re-minted"
    if add_destination:
        added = vault.by_url(OTHER)
        assert added["auth"]["token"] == renewed["auth"]["token"], "the new relay gets the same one"
        assert _signed(added)[RELAY_CLAIM]["session"] == str(key), "the binding survives a refresh"
        assert _signed(added)[RELAY_CLAIM]["grant"] == "grant-1", "so does the execution grant"
    else:
        assert len(vault.creds) == 1, "renewal does not require adding a destination"
        assert _signed(renewed)[RELAY_CLAIM]["session"] == str(key), "the binding survives renewal"
        assert _signed(renewed)[RELAY_CLAIM]["grant"] == "grant-1", "so does the execution grant"

    signing_key = _PINNED_KEY
    upstream = _WireUpstream()
    async with _relay(
        db_session_factory,
        upstream,
        signing_key,
        jwt_secret=SECRET,
        clock=lambda: _FIXED_NOW,
        signer=_PinnedSigner(signing_key, door_names=frozenset()),
        expected_wire=[RENEWED_WIRE],
    ) as relay:
        response = await _post(relay, renewed["auth"]["token"], _tool_call())
    assert response.status_code == 200 and len(upstream.requests) == 1, (
        "the renewed mounted credential reaches the server through the relay"
    )
    compare_wire(upstream.requests[0], RENEWED_WIRE, response=response)
    claims = pyjwt.decode(
        upstream.requests[0].headers["authorization"].removeprefix("Bearer "),
        signing_key.public_key(),
        algorithms=["EdDSA"],
        audience="https://tools.example.com",
        options={"verify_exp": False},
    )
    assert (claims.get("sub"), claims.get("msg"), claims.get("wake")) == (
        "discord:user-1",
        "msg-1",
        "turn",
    ), "the renewed credential keeps its original person and turn binding"


async def test_a_dm_routines_binding_is_kept_whole_on_refresh_whatever_fire_runs_then(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    binding = RelayBinding(
        "Helper", uuid.uuid4(), grant="grant-1", routine_id=uuid.uuid4(), owner="42",
        destination="dm::", execution=uuid.uuid4(), revision=NOW.isoformat(), dm_channel="77",
    )  # fmt: skip
    vault, account_id, agent_id = await _relay_vault(db_session_factory, binding, RELAY)
    metadata = vault.by_url(RELAY)["metadata"]
    assert {k: metadata[k] for k in metadata if k.startswith("daimon_relay_")} == {
        "daimon_relay_agent_name": "Helper",
        "daimon_relay_session": str(binding.session_key),
        "daimon_relay_grant": "grant-1",
        "daimon_relay_routine": str(binding.routine_id),
        "daimon_relay_owner": "42",
        "daimon_relay_destination": "dm::",
        "daimon_relay_execution": str(binding.execution),
        "daimon_relay_revision": NOW.isoformat(),
        "daimon_relay_dm_channel": "77",
    }, "every field is recorded where a refresh finds it"
    # Another fire is running in this task when the refresh comes: it is not this turn's.
    other = current_intake_execution.set((uuid.uuid4(), uuid.uuid4()))
    try:
        await _refresh(
            db_session_factory, vault, account_id, agent_id, relay_urls=(RELAY, OTHER),
            now=NOW + dt.timedelta(minutes=20),
        )  # fmt: skip
    finally:
        current_intake_execution.reset(other)
    for url in (RELAY, OTHER):
        signed = _signed(vault.by_url(url))
        assert parse_relay_claim(signed[RELAY_CLAIM]) == binding, "rebuilt field for field"
        assert not {"routine_id", "execution_id"} & set(signed), (
            "the relay credential never carries the ordinary credential's fire"
        )


async def test_fresh_relay_vault_and_other_vaults_are_left_alone(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vault, account_id, agent_id = await _relay_vault(
        db_session_factory, RelayBinding("Helper", uuid.uuid4()), RELAY
    )
    writes = len(vault.writes)
    for urls in ((RELAY,), (RELAY + "/",)):
        await _refresh(db_session_factory, vault, account_id, agent_id, relay_urls=urls, now=NOW)
    assert len(vault.writes) == writes, "a fresh relay vault holding each server is not rewritten"

    async with db_session_factory() as db, db.begin():
        payload = await chat_mcp_credential(
            db, account_id=account_id, agent_id=agent_id, jwt_secret=SECRET,
            public_url=PUBLIC_URL, now=NOW,
        )  # fmt: skip
    shared = _Vault("shared", [{**payload, "id": "vcrd_main", "type": "vault_credential",
        "vault_id": "vlt_1", "created_at": "2026-10-01T00:00:00Z",
        "updated_at": "2026-10-01T00:00:00Z"}])  # fmt: skip
    await _refresh(db_session_factory, shared, account_id, agent_id, relay_urls=(RELAY,), now=NOW)
    assert [cred["auth"]["mcp_server_url"] for cred in shared.creds] == [PUBLIC_URL], (
        "the caller's shared vault never gets a relay credential"
    )


async def test_closing_a_session_archives_only_its_relay_vault() -> None:
    relay, shared = _Vault(f"daimon-relay:{uuid.uuid4()}:{uuid.uuid4()}"), _Vault("daimon-mcp:x")
    for vault in (relay, shared):
        await archive_relay_vaults(_client(vault), ["vlt_1"], scope=SCOPE)
    assert (relay.archived, shared.archived) == (True, False), "the shared vault stays"


async def test_a_session_opened_before_agent_chat_bindings_gains_one_on_its_next_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vault, account_id, agent_id = await _relay_vault(
        db_session_factory, RelayBinding("Helper"), RELAY
    )
    writes = len(vault.writes)
    await refresh_mounted_mcp_vaults(
        _client(vault), vault_ids=["vlt_1"], account_id=account_id, agent_id=agent_id,
        jwt_secret=SECRET, public_url=PUBLIC_URL, now=NOW, session_factory=db_session_factory,
        scope=SCOPE, relay_urls=(RELAY,), agent_chat="sesn_old",
    )  # fmt: skip
    assert len(vault.writes) > writes, "a fresh credential is still re-minted to gain the binding"
    assert _signed(vault.by_url(RELAY))[RELAY_CLAIM] == {
        "agent_name": "Helper",
        "agent_chat": "sesn_old",
    }, "the relay can now read that session's driver"

    await _refresh(
        db_session_factory, vault, account_id, agent_id, relay_urls=(RELAY,),
        now=NOW + dt.timedelta(minutes=20),
    )  # fmt: skip
    assert _signed(vault.by_url(RELAY))[RELAY_CLAIM]["agent_chat"] == "sesn_old", (
        "a later refresh that names no session keeps the binding"
    )


async def test_a_new_agent_chats_credential_keeps_its_grant_until_it_names_the_session(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vault, account_id, agent_id = await _relay_vault(
        db_session_factory, RelayBinding("Helper", chat_grant="g-1"), RELAY
    )
    await _refresh(
        db_session_factory, vault, account_id, agent_id, relay_urls=(RELAY,),
        now=NOW + dt.timedelta(minutes=20),
    )  # fmt: skip
    assert _signed(vault.by_url(RELAY))[RELAY_CLAIM] == {
        "agent_name": "Helper",
        "chat_grant": "g-1",
    }
    await refresh_mounted_mcp_vaults(
        _client(vault), vault_ids=["vlt_1"], account_id=account_id, agent_id=agent_id,
        jwt_secret=SECRET, public_url=PUBLIC_URL, now=NOW, session_factory=db_session_factory,
        scope=SCOPE, relay_urls=(RELAY,), agent_chat="sesn_new",
    )  # fmt: skip
    assert _signed(vault.by_url(RELAY))[RELAY_CLAIM] == {
        "agent_name": "Helper",
        "agent_chat": "sesn_new",
    }, "named, the session is found by its id alone"


async def test_a_chat_session_or_routine_binding_never_gains_an_agent_chat(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    for binding in (
        RelayBinding("Helper", uuid.uuid4(), grant="grant-1"),
        RelayBinding("Helper", routine_id=uuid.uuid4(), owner="42"),
    ):
        vault, account_id, agent_id = await _relay_vault(db_session_factory, binding, RELAY)
        before = _signed(vault.by_url(RELAY))[RELAY_CLAIM]
        await refresh_mounted_mcp_vaults(
            _client(vault), vault_ids=["vlt_1"], account_id=account_id, agent_id=agent_id,
            jwt_secret=SECRET, public_url=PUBLIC_URL, now=NOW,
            session_factory=db_session_factory, scope=SCOPE, relay_urls=(RELAY,),
            agent_chat="sesn_x",
        )  # fmt: skip
        assert _signed(vault.by_url(RELAY))[RELAY_CLAIM] == before, "its binding is unchanged"


async def test_refresh_keeps_a_dm_watch_reports_session_and_dm(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    binding = RelayBinding("Helper", uuid.uuid4(), grant="g-1", dm_channel="77")
    vault, account_id, agent_id = await _relay_vault(db_session_factory, binding, RELAY)
    await _refresh(
        db_session_factory, vault, account_id, agent_id, relay_urls=(RELAY,),
        now=NOW + dt.timedelta(minutes=20),
    )  # fmt: skip
    claim = _signed(vault.by_url(RELAY))[RELAY_CLAIM]
    assert (claim["grant"], claim["dm_channel"]) == ("g-1", "77"), "kept on refresh"


async def test_a_workflow_steps_run_and_lane_grant_survive_a_refresh(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    binding = RelayBinding(
        "Helper", owner="42", workflow_run_id=uuid.uuid4(), execution=uuid.uuid4(), dm_channel="77",
    )  # fmt: skip
    vault, account_id, agent_id = await _relay_vault(db_session_factory, binding, RELAY)
    await _refresh(
        db_session_factory, vault, account_id, agent_id, relay_urls=(RELAY, OTHER),
        now=NOW + dt.timedelta(minutes=20),
    )  # fmt: skip
    for url in (RELAY, OTHER):
        claim = parse_relay_claim(_signed(vault.by_url(url))[RELAY_CLAIM])
        assert claim == binding, "the re-minted credential still names the run and its lane"


async def _twin(
    factory: async_sessionmaker[AsyncSession],
    vault: _Vault,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    *,
    url: str = RELAY,
    now: dt.datetime = NOW,
) -> str | None:
    minted = await mint_relay_read_token(
        _client(vault), vault_ids=["vlt_1", "vlt_1"], account_id=account_id, agent_id=agent_id,
        jwt_secret=SECRET, relay_url=url, now=now, session_factory=factory, scope=SCOPE,
    )  # fmt: skip
    return None if minted is None else minted[0]


async def test_a_read_twin_carries_the_mounted_credentials_binding_and_hold_for_seconds(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    binding = RelayBinding(
        "Helper", uuid.uuid4(), grant="grant-1", routine_id=uuid.uuid4(), owner="42",
        destination="dm::", execution=uuid.uuid4(), revision=NOW.isoformat(), dm_channel="77",
    )  # fmt: skip
    hold = TurnHold(platform="discord", channel_id="9", client=False, relay=True)
    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    vault = _Vault("unused")
    await create_relay_vault(
        _client(vault), session_factory=db_session_factory, account_id=account_id,
        agent_id=agent_id, jwt_secret=SECRET, relay_urls=(RELAY,), relay=binding, now=NOW,
        scope=SCOPE, hold=hold,
    )  # fmt: skip
    mounted, writes = _signed(vault.by_url(RELAY)), len(vault.writes)

    token = await _twin(db_session_factory, vault, account_id, agent_id, url=RELAY + "/")
    assert token is not None and token != vault.by_url(RELAY)["auth"]["token"]
    twin = pyjwt.decode(token, SECRET, algorithms=["HS256"], options={"verify_exp": False})
    volatile = {"jti", "exp", "iat"}
    assert {k: v for k, v in twin.items() if k not in volatile} == {
        k: v for k, v in mounted.items() if k not in volatile
    }, "the same account, agent, binding and hold: nothing the mounted one lacks"
    assert parse_relay_claim(twin[RELAY_CLAIM]) == binding
    assert twin["exp"] == int((NOW + RELAY_READ_TTL).timestamp()), "seconds, not an hour"
    assert dt.timedelta(seconds=30) >= RELAY_READ_TTL
    assert len(vault.writes) == writes, "never stored in a vault"
    async with db_session_factory() as db:
        row = await get_mcp_token(db, jti=uuid.UUID(twin["jti"]))
    assert row is not None and (row.platform, row.channel_id) == ("discord", "9"), (
        "its row holds it to the same channel, which the verifier checks against the claim"
    )

    late = dt.datetime.fromtimestamp(mounted["exp"], dt.UTC) - dt.timedelta(seconds=10)
    token = await _twin(db_session_factory, vault, account_id, agent_id, now=late)
    assert token is not None
    assert (
        pyjwt.decode(token, SECRET, algorithms=["HS256"], options={"verify_exp": False})["exp"]
        == mounted["exp"]
    ), "it never outlives the mounted credential"


async def test_no_read_twin_where_the_session_credential_could_not_make_the_call(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vault, account_id, agent_id = await _relay_vault(
        db_session_factory, RelayBinding("Helper", uuid.uuid4()), RELAY
    )
    mounted = _signed(vault.by_url(RELAY))
    twin = partial(_twin, db_session_factory, vault)
    assert await twin(account_id, agent_id, url=OTHER) is None, "not mounted"
    assert await twin(account_id, uuid.uuid4()) is None, "another agent's"
    assert await twin(await _account(db_session_factory), agent_id) is None, (
        "another account's, in another workspace: not this session's credential"
    )
    expired = dt.datetime.fromtimestamp(mounted["exp"], dt.UTC)
    assert await twin(account_id, agent_id, now=expired) is None, "expired"

    async with db_session_factory() as db, db.begin():
        payload = await chat_mcp_credential(
            db, account_id=account_id, agent_id=agent_id, jwt_secret=SECRET,
            public_url=RELAY, now=NOW,
        )  # fmt: skip
    plain = _Vault("shared", [{**payload, "id": "vcrd_main", "type": "vault_credential",
        "vault_id": "vlt_1", "created_at": "2026-10-01T00:00:00Z",
        "updated_at": "2026-10-01T00:00:00Z"}])  # fmt: skip
    assert await _twin(db_session_factory, plain, account_id, agent_id) is None, (
        "a credential that is not a relay credential is never copied, whatever its URL"
    )

    jti = uuid.UUID(mounted["jti"])
    async with db_session_factory() as db, db.begin():
        await db.execute(
            text("UPDATE mcp_tokens SET label = 'a key a person made' WHERE jti = :jti"),
            {"jti": jti},
        )
    assert await twin(account_id, agent_id) is None, "its row is not a chat credential's"
    async with db_session_factory() as db, db.begin():
        await db.execute(
            text("UPDATE mcp_tokens SET label = :label WHERE jti = :jti"),
            {"jti": jti, "label": chat_token_label(jti)},
        )
    assert await twin(account_id, agent_id) is not None, "the row restored, it is copied again"
    async with db_session_factory() as db, db.begin():
        await revoke_mcp_token(db, jti=jti, now=NOW)
    assert await twin(account_id, agent_id) is None, "revoked"


@pytest.mark.parametrize("fails", [False, True], ids=["read", "read-fails"])
async def test_the_read_twin_is_revoked_when_its_read_ends(
    db_session_factory: async_sessionmaker[AsyncSession], fails: bool
) -> None:
    vault, account_id, agent_id = await _relay_vault(
        db_session_factory, RelayBinding("Helper", uuid.uuid4()), RELAY
    )
    seen: list[str] = []

    async def read() -> None:
        async with relay_read_token(
            _client(vault), vault_ids=["vlt_1"], account_id=account_id, agent_id=agent_id,
            jwt_secret=SECRET, relay_url=RELAY, clock=lambda: NOW,
            session_factory=db_session_factory, scope=SCOPE,
        ) as token:  # fmt: skip
            assert token is not None
            seen.append(token)
            async with db_session_factory() as db:
                live = await get_mcp_token(db, jti=uuid.UUID(_claims(token)["jti"]))
            assert live is not None and live.revoked_at is None, "usable during the read"
            if fails:
                raise ValueError("MCP catalogue read failed")

    if fails:
        with pytest.raises(ValueError):
            await read()
    else:
        await read()
    async with db_session_factory() as db:
        twin = await get_mcp_token(db, jti=uuid.UUID(_claims(seen[0])["jti"]))
        mounted = await get_mcp_token(db, jti=uuid.UUID(_signed(vault.by_url(RELAY))["jti"]))
    assert twin is not None and twin.revoked_at == NOW, "the twin ends with its read"
    assert mounted is not None and mounted.revoked_at is None, "the session's own stays"


async def test_a_failed_revoke_is_logged_without_the_twin_and_never_fails_the_read(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    vault, account_id, agent_id = await _relay_vault(
        db_session_factory, RelayBinding("Helper", uuid.uuid4()), RELAY
    )

    async def broken(*_: object, **__: object) -> None:
        raise RuntimeError("database gone")

    monkeypatch.setattr(mcp_vault, "revoke_mcp_token", broken)
    with capture_logs() as logs:
        async with relay_read_token(
            _client(vault), vault_ids=["vlt_1"], account_id=account_id, agent_id=agent_id,
            jwt_secret=SECRET, relay_url=RELAY, clock=lambda: NOW,
            session_factory=db_session_factory, scope=SCOPE,
        ) as token:  # fmt: skip
            assert token is not None
    (line,) = [e for e in logs if e["event"] == "mcp_vault.relay_read_revoke_failed"]
    assert token not in json.dumps(line), "the credential is never logged"
    assert _claims(token)["exp"] - int(NOW.timestamp()) <= 30, "its expiry ends it instead"


def _claims(token: str) -> dict[str, Any]:
    return pyjwt.decode(token, SECRET, algorithms=["HS256"], options={"verify_exp": False})


@pytest.mark.parametrize(
    "layout",
    ["receiver-only", "receiver-first", "ordinary-first", "double-marked", "recorded", "uncertain"],
)
async def test_relay_refresh_keeps_receiver_slots_out_of_ordinary_refresh(
    db_session_factory: async_sessionmaker[AsyncSession], layout: str
) -> None:
    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    receiver_url = relay_url(PUBLIC_URL, "receiver-a")
    relay = RelayBinding("example-agent", session_key=uuid.uuid4(), grant=str(uuid.uuid4()))
    vault, _, _ = await _relay_vault(
        db_session_factory, relay, RELAY, account_id=account_id, agent_id=agent_id
    )
    ordinary = vault.creds.pop()
    marked: dict[str, Any] = {
        **ordinary,
        "id": "vcrd_receiver",
        "auth": {"type": "static_bearer", "mcp_server_url": receiver_url},
        "metadata": {"daimon_door": "false"},
    }
    recorded: tuple[str, ...] = ()
    if layout == "ordinary-first":
        vault.creds.extend((ordinary, marked))
    else:
        vault.creds.append(marked)
        if layout != "receiver-only":
            vault.creds.append(ordinary)
    if layout in {"double-marked", "recorded"}:
        marked["metadata"] = dict(ordinary["metadata"])
        if layout == "double-marked":
            marked["metadata"]["daimon_door_digest"] = ""
        else:
            recorded = (receiver_url,)
    if layout == "uncertain":
        marked["auth"]["mcp_server_url"] = "unreadable"
    vault.writes.clear()

    await refresh_mounted_mcp_vaults(
        _client(vault),
        vault_ids=["vlt_1"],
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=SECRET,
        public_url=PUBLIC_URL,
        now=NOW + dt.timedelta(minutes=30),
        session_factory=db_session_factory,
        scope=SCOPE,
        relay_urls=(RELAY, receiver_url + "?variant=1"),
        receiver_vault_id="vlt_1",
        receiver_urls=recorded,
        ordinary_seed=mcp_vault.OrdinaryRelaySeed(relay, None, None),
    )
    operations = [operation for operation, _ in vault.writes]
    assert operations == (
        [] if layout == "uncertain" else ["create" if layout == "receiver-only" else "update"]
    )
    ordinary_claims = _signed(vault.by_url(RELAY))
    receiver_id = vault.creds[0 if layout != "ordinary-first" else 1]["id"]
    assert "daimon_door" not in ordinary_claims
    assert receiver_id == "vcrd_receiver"


@pytest.mark.parametrize(
    "change", ["none", "alias", "duplicate-id", "substituted-id", "metadata", "competing-alias"]
)
async def test_receiver_slot_requires_exact_provider_identity(
    db_session_factory: async_sessionmaker[AsyncSession],
    change: str,
) -> None:
    from daimon.core.door_registration import DoorRegistration
    from daimon.core.mcp_auth import DoorAuthority, DoorTokenFacts

    account_id, agent_id = await _account(db_session_factory), uuid.uuid4()
    authority = DoorAuthority(
        DoorRegistration(
            "receiver-a",
            "digest",
            relay_url(PUBLIC_URL, "receiver-a"),
            "https://upstream.example/mcp",
        ),
        uuid.uuid4(),
        account_id,
        agent_id,
        RelayBinding("example-agent", session_key=uuid.uuid4(), grant=str(uuid.uuid4())),
        None,
        frozenset(),
    )
    facts = DoorTokenFacts(authority, uuid.uuid4(), NOW)
    vault = _Vault(f"daimon-relay:{account_id}:{agent_id}")
    slot: dict[str, Any] = {
        "id": "vcrd_receiver",
        "type": "vault_credential",
        "vault_id": "vlt_1",
        "created_at": "2026-10-01T00:00:00Z",
        "updated_at": "2026-10-01T00:00:00Z",
        "auth": {"type": "static_bearer", "mcp_server_url": authority.registration.local_url},
        "metadata": mcp_vault.door_metadata(facts),
    }
    vault.creds.append(slot)
    match change:
        case "alias":
            slot["auth"]["mcp_server_url"] += "?variant=1"
        case "duplicate-id":
            vault.creds.append(slot.copy())
        case "substituted-id":
            slot["id"] = "vcrd_other"
        case "metadata":
            slot["metadata"]["daimon_door_name"] = "receiver-b"
        case "competing-alias":
            vault.creds.append(
                {
                    **slot,
                    "id": "vcrd_other",
                    "auth": {
                        "type": "static_bearer",
                        "mcp_server_url": authority.registration.upstream_url + "?variant=1",
                    },
                }
            )
        case _:
            pass
    scope = Scope(
        tenant_id=str(authority.tenant_id),
        account_id=str(account_id),
        principal_id=str(account_id),
        authorization_id="example",
    )
    view = await mcp_vault.read_door_vault(
        _client(vault), scope=scope, vault_id="vlt_1", account_id=account_id, agent_id=agent_id
    )
    assert mcp_vault.inspect_door_slot(view, credential_id="vcrd_receiver", expected=facts) is (
        change == "none"
    )


async def test_receiver_install_and_expired_rotation_keep_database_and_provider_separate(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.config import Settings
    from daimon.core.door_registration import eligible_door_registrations
    from daimon.core.mcp_auth import DoorAuthority, mint_door_mcp_token

    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp": {"public_url": PUBLIC_URL},
            "mcp_identity": {
                "servers": [
                    {
                        "name": "receiver-a",
                        "audience": "receiver-a",
                        "issuer": "example",
                        "url": "https://first.example/mcp",
                        "agents": ["example-agent"],
                        "workspaces": ["discord:example"],
                        "door": {"tools": [["summary", "read"]]},
                    }
                ]
            },
        }
    )
    (registration,) = eligible_door_registrations(settings)
    mapping_id, grant = uuid.uuid4(), str(uuid.uuid4())
    predecessor, replacement = uuid.uuid4(), uuid.uuid4()
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db, platform="discord", workspace_id="example")
        account = await make_account(db, tenant=tenant)
        agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_example")
        authority = DoorAuthority(
            registration,
            tenant.id,
            account.id,
            agent_id,
            RelayBinding("example-agent", session_key=mapping_id, grant=grant),
            TurnHold(platform="discord", channel_id="channel-1", client=False),
            frozenset({"channel-1", "thread-1"}),
        )
        issued = await mint_door_mcp_token(
            db, settings=settings, authority=authority, jti=predecessor, secret=SECRET, now=NOW
        )
    scope = Scope(
        tenant_id=str(tenant.id),
        account_id=str(account.id),
        principal_id=str(account.id),
        authorization_id="example",
    )
    vault = _Vault("different owner")
    client = _client(vault)

    async def _read() -> mcp_vault.DoorVaultView:
        return await mcp_vault.read_door_vault(
            client, scope=scope, vault_id="vlt_1", account_id=account.id, agent_id=agent_id
        )

    with pytest.raises(ValueError, match="live owner"):
        await _read()
    vault.display_name = f"daimon-relay:{account.id}:{agent_id}"
    vault.archived = True
    with pytest.raises(ValueError, match="live owner"):
        await _read()
    vault.archived = False
    created: dict[uuid.UUID, str] = {}
    await mcp_vault.install_door_credentials(
        client, scope=scope, vault_id="vlt_1", issued=[issued], created_ids=created
    )
    assert created == {predecessor: "vcrd_0"}
    metadata = vault.creds[0]["metadata"]
    assert metadata == {
        "daimon_door": "true",
        "daimon_door_name": "receiver-a",
        "daimon_door_digest": registration.digest,
        "daimon_door_local_url": "https://daimon.example.com/mcp-identity/receiver-a",
        "daimon_chat_identity": str(agent_id),
        "daimon_chat_jti": str(predecessor),
        "daimon_chat_expires_at": "2026-10-01T01:00:00+00:00",
        "daimon_relay_agent_name": "example-agent",
        "daimon_relay_session": str(mapping_id),
        "daimon_relay_grant": grant,
        "daimon_chat_hold": '{"channel_id":"channel-1","client":false,"platform":"discord"}',
        "daimon_chat_seals": "channel-1,thread-1",
    }
    view = await _read()
    # The slot can look ordinary while its registry row still belongs to the receiver.
    vault.creds[0]["metadata"] = {
        key: value for key, value in metadata.items() if not key.startswith("daimon_door")
    } | {RELAY_METADATA_KEY: "true"}
    disguised = await mint_relay_read_token(
        client,
        vault_ids=["vlt_1"],
        account_id=account.id,
        agent_id=agent_id,
        jwt_secret=SECRET,
        relay_url=registration.local_url,
        now=NOW,
        session_factory=db_session_factory,
        scope=scope,
    )
    minted = disguised is not None
    assert not minted
    vault.creds[0]["metadata"] = metadata

    async def _prepare(db: AsyncSession) -> mcp_vault.DoorSlotUpdate:
        return await mcp_vault.prepare_door_slot_update(
            db,
            settings=settings,
            view=view,
            credential_id="vcrd_0",
            current=issued.facts,
            jti=replacement,
            secret=SECRET,
            now=NOW + dt.timedelta(hours=2),
        )

    async with db_session_factory() as db:
        await _prepare(db)
        assert await get_mcp_token(db, jti=replacement) is not None
        await db.rollback()
    operations = [operation for operation, _ in vault.writes]
    assert operations == ["create"]
    async with db_session_factory.begin() as db:
        assert await get_mcp_token(db, jti=replacement) is None
        old = await get_mcp_token(db, jti=predecessor)
        assert old is not None and old.revoked_at is None
        update = await _prepare(db)
    with pytest.raises(ValueError, match="personal scope"):
        await mcp_vault.write_door_slot_update(client, scope=SCOPE, update=update)
    foreign_scope = scope.model_copy(update={"tenant_id": str(uuid.uuid4())})
    with pytest.raises(ValueError, match="personal scope"):
        await mcp_vault.write_door_slot_update(client, scope=foreign_scope, update=update)
    await mcp_vault.write_door_slot_update(client, scope=scope, update=update)
    operations = [operation for operation, _ in vault.writes]
    assert operations == ["create", "update"]
    auth_keys = set(vault.writes[-1][1]["auth"])
    assert auth_keys == {"type", "token"}
    observed = await _read()
    assert mcp_vault.inspect_door_slot(
        observed, credential_id="vcrd_0", expected=update.issued.facts
    )

    async with db_session_factory.begin() as db:
        await revoke_mcp_token(db, jti=predecessor, now=NOW + dt.timedelta(hours=2))
    async with db_session_factory() as db:
        with pytest.raises(ValueError, match="matching registry row"):
            await _prepare(db)


async def test_management_refresh_skips_receiver_markers_even_at_its_url(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vault, account_id, agent_id = await _relay_vault(
        db_session_factory, RelayBinding("example-agent"), PUBLIC_URL
    )
    vault.creds[0]["metadata"]["daimon_door"] = "false"
    vault.writes.clear()
    await _refresh(
        db_session_factory,
        vault,
        account_id,
        agent_id,
        now=NOW + dt.timedelta(hours=1),
        relay_urls=(),
    )
    events = [operation for operation, _ in vault.writes]
    assert events == []


async def test_catalogue_twin_skips_a_double_marked_slot_and_keeps_the_ordinary_sibling(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vault, account_id, agent_id = await _relay_vault(
        db_session_factory, RelayBinding("example-agent"), RELAY, OTHER
    )
    vault.by_url(RELAY)["metadata"]["daimon_door_digest"] = ""
    for url, expected in ((RELAY, False), (RELAY + "/", False), (OTHER, True)):
        twin = await mint_relay_read_token(
            _client(vault),
            vault_ids=["vlt_1"],
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=SECRET,
            relay_url=url,
            now=NOW,
            session_factory=db_session_factory,
            scope=SCOPE,
        )
        minted = twin is not None
        assert minted is expected


async def test_empty_relay_vault_does_not_mint_or_seed_an_agent_chat(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    binding = RelayBinding("example-agent", session_key=uuid.uuid4(), grant=str(uuid.uuid4()))
    vault, account_id, agent_id = await _relay_vault(db_session_factory, binding)
    wrote_credentials = bool(vault.writes)
    assert not wrote_credentials
    await refresh_mounted_mcp_vaults(
        _client(vault),
        vault_ids=["vlt_1"],
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=SECRET,
        public_url=PUBLIC_URL,
        now=NOW,
        session_factory=db_session_factory,
        scope=SCOPE,
        relay_urls=(RELAY,),
        receiver_vault_id="vlt_1",
        receiver_urls=(relay_url(PUBLIC_URL, "receiver-a"),),
        ordinary_seed=mcp_vault.OrdinaryRelaySeed(binding, None, None),
        agent_chat="session_example",
    )
    wrote_credentials = bool(vault.writes)
    assert not wrote_credentials


async def test_ordinary_refresh_keeps_a_url_with_unknown_receiver_comparison(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    unusual = "relative-mcp-url"
    binding = RelayBinding("example-agent", session_key=uuid.uuid4(), grant=str(uuid.uuid4()))
    vault, account_id, agent_id = await _relay_vault(db_session_factory, binding, RELAY, unusual)
    vault.writes.clear()
    await _refresh(
        db_session_factory,
        vault,
        account_id,
        agent_id,
        now=NOW + dt.timedelta(hours=1),
        relay_urls=(RELAY, unusual),
    )
    operations = [operation for operation, _ in vault.writes]
    assert operations == ["update", "update"]
