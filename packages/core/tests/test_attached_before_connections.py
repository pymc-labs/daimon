"""A session that got a data server attached before people reached it by a connection."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

from daimon.core.door_registration import DoorRegistration
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_server_url import session_mcp_url
from daimon.core.mcp_vault import chat_mcp_credential
from daimon.core.mux_backend import platform_scope
from daimon.core.mux_compat import store_credential
from daimon.core.session_snapshot import (
    DeclaredReceiver,
    SessionSnapshot,
    fingerprint_mutable,
    hash_mcp_servers,
)
from daimon.core.stores import thread_sessions
from daimon.core.turn.admission import Admission
from daimon.core.turn.prepare import PreparedTurn, bind_session

from .test_session_preparation import (
    _RECEIVER_THREAD,
    _RECEIVER_USER,
    _receiver_creation_world,
    _register,
)


async def _attach(
    deps: Any, create: Any, vaults: Any, native: Any, opened: SessionSnapshot, now: datetime
) -> tuple[str, SessionSnapshot]:
    """The session, its credentials and its record as the version before left them."""
    door = next(d for d in deps.settings.mcp_identity.doors if d.name == "reports")
    root = str(deps.settings.mcp.public_url)
    registered = DoorRegistration.from_declaration(door, deps.settings.mcp.public_url)
    assert registered is not None
    held = registered.for_session(root)
    grant, vault = str(uuid.uuid4()), "vlt_of_the_data_server"
    vaults.names[vault], vaults.credentials[vault] = "Data server", []
    native.vault_ids = [vault, *native.vault_ids]
    async with deps.sessionmaker.begin() as db:
        payload = await chat_mcp_credential(
            db,
            account_id=create.keywords["session_account_id"],
            agent_id=derive_agent_uuid(
                tenant_id=create.keywords["tenant_id"], ma_agent_id=opened.ma_agent_id
            ),
            jwt_secret=deps.settings.mcp.jwt_secret.get_secret_value().encode(),
            public_url=session_mcp_url(root, grant),
            now=now,
            chat_session_id=grant,
            session_kind="room",
        )
    # One credential in two slots: Daimon's own address, and the data server's.
    for url in (session_mcp_url(root, grant), held.local_url):
        slot = payload | {"auth": payload["auth"] | {"mcp_server_url": url}}
        await store_credential(deps.anthropic, vault, slot, scope=platform_scope("test"))
    native.agent = type(native.agent).model_validate(
        native.agent.model_dump(mode="json")
        | {
            "mcp_servers": [
                {"type": "url", "name": "daimon-mcp", "url": session_mcp_url(root, grant)},
                {"type": "url", "name": held.name, "url": held.local_url},
            ],
            "tools": [
                *(tool.model_dump(mode="json") for tool in native.agent.tools),
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": held.name,
                    "default_config": {
                        "enabled": True,
                        "permission_policy": {"type": "always_allow"},
                    },
                    "configs": [],
                },
            ],
        }
    )
    receiver = DeclaredReceiver(
        name=held.name, digest=held.digest, local_url=held.local_url, channel_scoped=False
    )
    changed = {
        "has_declared_receiver": True,
        "declared_receivers": (receiver,),
        "receiver_vault_id": vault,
        "uses_receiver_session_credentials": True,
        "chat_session_id": grant,
        # What the agent holds, so without the data server.
        "mcp_servers_sha256": hash_mcp_servers(native.agent.mcp_servers[:1]),
    }
    return held.local_url, SessionSnapshot.model_validate(opened.model_dump() | changed)


async def test_it_keeps_the_server_until_its_next_update_and_then_goes_on_without(
    committing_sessionmaker: Any, monkeypatch: Any
) -> None:
    now = datetime.now(UTC)
    deps, create, transport, vaults, _ = await _receiver_creation_world(
        committing_sessionmaker, monkeypatch, management=True, now=now
    )

    async def bind(admission: Admission) -> PreparedTurn:
        turn = await bind_session(
            deps,
            admission,
            tenant_id=create.keywords["tenant_id"],
            platform="discord",
            external_user_id=_RECEIVER_USER,
            thread_id=_RECEIVER_THREAD,
            session_account_id=create.keywords["session_account_id"],
            reuse_existing=True,
            transfer=None,
            now=lambda: now,
        )
        assert isinstance(turn, PreparedTurn)
        return turn

    async def recorded(mapping: uuid.UUID) -> SessionSnapshot:
        async with committing_sessionmaker() as db:
            row = await thread_sessions.get_thread_session_by_id(db, id=mapping)
        assert row is not None
        return SessionSnapshot.model_validate(row.effective_config)

    try:
        opened = await create()
        native = transport.state.sessions[opened.ma_session_id]
        address, attached = await _attach(deps, create, vaults, native, opened.snapshot, now)
        async with committing_sessionmaker.begin() as db:
            await thread_sessions.update_mutable_fingerprint(
                db,
                id=opened.mapping_id,
                snapshot=attached,
                mutable_fingerprint=fingerprint_mutable(attached),
            )

        def names() -> set[str]:
            return {server.url for server in native.agent.mcp_servers}

        before = create.args[1]
        kept = await bind(before)
        assert kept.ma_session_id == opened.ma_session_id
        assert not transport.updates and address in names(), "nothing changed, so it keeps it"
        assert (await recorded(opened.mapping_id)).declared_receivers == attached.declared_receivers

        renamed = [
            tool.model_copy(update={"name": "renamed"}) if tool.type == "custom" else tool
            for tool in before.agent.tools
        ]
        agent = before.agent.model_copy(update={"tools": renamed, "version": 2})
        _register(transport.state, agent)
        updated = await bind(replace(before, agent=agent))
        assert updated.ma_session_id == opened.ma_session_id, "the same conversation goes on"
        (sent,) = transport.updates
        assert [server["name"] for server in sent["agent"]["mcp_servers"]] == ["daimon-mcp"]
        assert "reports" not in {tool.get("mcp_server_name") for tool in sent["agent"]["tools"]}
        after = await recorded(opened.mapping_id)
        assert after.declared_receivers == () and after.receiver_vault_id is None
        assert (await bind(replace(before, agent=agent))).ma_session_id == opened.ma_session_id
    finally:
        await deps.anthropic.close()
