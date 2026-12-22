"""Consume certified personal evidence through real committed facts."""

from __future__ import annotations

import asyncio
import ssl
from collections.abc import Awaitable, Callable
from contextlib import ExitStack, asynccontextmanager
from dataclasses import fields, replace
from uuid import UUID, uuid4

import pytest
from daimon.core import door_execution, personal_access, signed_evidence
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_MANAGE_GUILD,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
)
from daimon.core.door_execution import locked_personal_read
from daimon.core.door_registration import personal_registration
from daimon.core.scope import DeploymentDefault
from daimon.core.signed_contents import ScanFacts
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import discord_signed_evidence
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.accounts import get_account
from daimon.core.stores.audience_facts import close_rooms
from daimon.core.stores.discord_raw_facts import MEMBER, Channel, Overwrite, put_members
from daimon.core.stores.external_ids import ExternalId, link
from daimon.core.stores.identity import PersonalIdentity, personal_identity
from daimon.core.stores.spaces import named_space_id, put_named_spaces, workspace_space_id
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_account, make_platform_principal, make_web_person
from daimon.testing.ma_models import ma_agent
from daimon_door import (
    Document,
    History,
    Person,
    PersonalCaller,
    Placed,
    Read,
    Space,
    document_text,
    read_document,
)
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncSession

from .stores.test_discord_signed_evidence import _at, _clock
from .test_config import _personal_receiver, _personal_registration_settings
from .test_place_decision import _rule
from .test_signed_evidence import (
    ASKER,
    BOT,
    CATEGORY,
    GENERAL,
    GUILD,
    OTHER,
    SCAN_FACTS,
    SECOND_BOT,
    SMALL,
    TEAM,
    THREAD,
    CertifiedRoom,
    _advance_lease,
    _ordinary,
    _release_gateway,
)
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions


@pytest.fixture
async def pinned_identity(certified_room: CertifiedRoom) -> PersonalIdentity:
    room = certified_room
    assert room.caller.person is not None, "the certified room has an account"
    async with room.sessions.begin() as writer:
        tenant = await get_tenant(writer, room.tenant_id)
        account = await get_account(writer, room.caller.person)
        assert tenant is not None and account is not None, "the tenant and account are committed"
        principal = await make_platform_principal(
            writer, platform="discord", external_id=ASKER, tenant=tenant, account=account
        )
    async with room.sessions() as reader:
        identity = await personal_identity(reader, tenant_id=room.tenant_id, account_id=account.id)
    assert isinstance(identity, PersonalIdentity), identity
    assert (
        identity.tenant_id,
        identity.account_id,
        identity.principal_id,
        identity.platform,
        identity.workspace_id,
        identity.platform_user_id,
    ) == (room.tenant_id, account.id, principal.id, "discord", GUILD, ASKER)
    return identity


def _request_values(identity: PersonalIdentity):
    workspace = identity.workspace_id
    settings = _personal_registration_settings(
        [
            _personal_receiver(
                "tools", "https://receiver.example/mcp", workspace=f"discord:{workspace}"
            )
        ]
    )
    selected = personal_registration(
        settings, platform="discord", workspace_id=workspace, server="tools"
    )
    assert selected is not None, "the configured receiver qualifies for personal reads"
    assert (selected.registration.name, selected.workspace_id, selected.registration.local_url) == (
        "tools",
        workspace,
        "https://app.example/mcp-identity/tools",
    )
    return {
        "identity": identity,
        "registration": selected,
        "settings": settings,
        "agents": (ma_agent(id="agent-a", name="example-agent", tenant_id=identity.tenant_id),),
        "deployment_default": DeploymentDefault(agent_name="example-agent"),
        "tool": "summary",
        "arguments": {},
    }


@pytest.fixture
def owned_clock(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    real_begin = door_execution._begin
    begins: list[str] = []
    base: float | None = None
    now: float | None = None

    async def begin(session, connection, statement):
        nonlocal base, now
        if base is None:
            base = now = asyncio.get_running_loop().time()
        root = await real_begin(session, connection, statement)
        snapshot = "READ ONLY" in statement
        await _clock(session, 3 if snapshot else 5)
        begins.append("B" if snapshot else "A")
        return root

    def sample() -> float:
        return asyncio.get_running_loop().time() if now is None else now

    def store_sample() -> float:
        nonlocal now
        if base is not None:
            now = base + 1
        return sample()

    monkeypatch.setattr(door_execution, "_begin", begin)
    monkeypatch.setattr(signed_evidence, "_monotonic", sample)
    monkeypatch.setattr(discord_signed_evidence, "_monotonic", store_sample)
    return begins


async def test_personal_evidence_is_an_owned_operation(
    certified_room: CertifiedRoom, pinned_identity: PersonalIdentity, owned_clock: list[str]
) -> None:
    identity = pinned_identity
    engine = certified_room.sessions.kw["bind"].sync_engine
    queries = []
    checkouts = []

    def checked_out(connection, record, proxy):
        checkouts.append(proxy.driver_connection.get_server_pid())

    def record(connection, cursor, statement, params, context, many):
        driver = connection.connection.driver_connection
        queries.append((driver.get_server_pid(), statement))

    def end_snapshot(connection):
        driver = connection.connection.driver_connection
        queries.append((driver.get_server_pid(), "ROLLBACK"))

    event.listen(engine, "before_cursor_execute", record)
    event.listen(engine, "rollback", end_snapshot)
    event.listen(engine.pool, "checkout", checked_out)
    try:
        async with _locked(certified_room, identity) as locked:
            assert callable(getattr(locked, "evidence", None))
            from daimon.core.personal_access import ConfirmedPersonalScope, PersonalEvidenceRequest

            assert {name for name in dir(locked) if not name.startswith("_")} == {
                "lock_key",
                "lock_cli",
                "lock_hub",
                "lock_identity",
                "snapshot",
                "evidence",
            }
            await locked.lock_identity(identity)
            result = await locked.evidence(PersonalEvidenceRequest(**_request_values(identity)))
    finally:
        event.remove(engine, "before_cursor_execute", record)
        event.remove(engine, "rollback", end_snapshot)
        event.remove(engine.pool, "checkout", checked_out)
    assert owned_clock == ["A", "B"], "the owned operation consumes exactly one snapshot"
    assert isinstance(result, ConfirmedPersonalScope), result
    assert len({pid for pid, _ in queries}) == 2, "the owner reserved two distinct backends"
    (a,) = (
        pid
        for pid, sql in queries
        if sql == "SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE"
    )
    (b,) = (
        pid
        for pid, sql in queries
        if sql == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
    )
    assert a != b
    assert checkouts == [a, b]
    assert engine.pool.checkedout() == 1, "only the fixture gateway is still checked out"
    (before_owner,) = (
        index
        for index, (pid, sql) in enumerate(queries)
        if pid == a and "pg_locks" in sql and "same_acquisition" not in sql
    )
    (final,) = (
        index for index, (pid, sql) in enumerate(queries) if pid == a and "same_acquisition" in sql
    )
    assert queries.index((b, "ROLLBACK")) < before_owner < final
    assert all(
        sql == "ROLLBACK"
        or (pid == a and sql == "SELECT pg_catalog.pg_current_xact_id_if_assigned()::text")
        for pid, sql in queries[final + 1 :]
    )
    final_sql = queries[final][1]
    assert "pg_locks" in final_sql and "sha256" in final_sql and "same_proof" in final_sql
    assert "feature_values" in final_sql and "switch_locked" in final_sql
    assert "transaction_isolation" in final_sql and "transaction_read_only" in final_sql
    assert "mode_ok" in final_sql and "locks_held" in final_sql
    assert not any(
        pid == a and "feature_values" in sql and index != final
        for index, (pid, sql) in enumerate(queries)
    )


async def test_personal_document_has_no_room_or_comparison_authority(
    certified_room: CertifiedRoom, pinned_identity: PersonalIdentity, owned_clock: list[str]
) -> None:
    from daimon.core.personal_access import (
        ConfirmedPersonalScope,
        PersonalEvidenceRequest,
        personal_read_document,
    )

    room, identity = certified_room, pinned_identity
    raw = replace(room.raw, channels=tuple(c for c in room.raw.channels if c.id != THREAD))
    await room.republish(raw, _ordinary(raw))
    async with locked_personal_read(
        room.sessions,
        tenant_id=identity.tenant_id,
        account_id=identity.account_id,
        principal_id=identity.principal_id,
        platform_user_id=identity.platform_user_id,
        deadline=asyncio.get_running_loop().time() + 3,
    ) as locked:
        await locked.lock_identity(identity)
        result = await locked.evidence(PersonalEvidenceRequest(**_request_values(identity)))
    document = (
        personal_read_document(result) if isinstance(result, ConfirmedPersonalScope) else result
    )
    assert document == Document(
        "tools",
        PersonalCaller(Person(str(identity.account_id), None, None)),
        Read(),
        Placed(
            kind="private",
            room=None,
            thread=None,
            policy_rev=room.revision,
            spaces=(Space("north", "member", {}),),
            history=History((), (), (), "closed"),
            all_readers_internal=False,
            reader_emails=None,
            own=None,
            private_coverage="checked",
        ),
    ), document
    encoded = document_text(document)
    assert document_text(read_document(encoded)) == encoded
    candidate = _candidate(await _observe(room, _request(identity)))
    with pytest.raises(TypeError, match="^confirmed personal evidence required$"):
        personal_read_document(candidate)
    document.place.spaces[0].settings["added"] = True
    assert document_text(personal_read_document(result)) == encoded


async def test_personal_release_compares_setting_types(
    certified_room,
    pinned_identity,
    owned_clock,
):
    covers = getattr(personal_access, "personal_scope_covers", None)
    assert callable(covers), "missing personal scope comparison"
    room = certified_room
    await _set_spaces(room, {"north": _member(attachments={"tools": {"limit": 1}})})
    original = _confirmed(await _owned(room, _request(pinned_identity))).scope
    (space,) = original.spaces
    assert space.settings_json == '{"limit":1}'
    assert covers(original, original)

    for changed in (
        replace(original, policy_rev=original.policy_rev + 1),
        replace(original, policy_digest="other"),
        replace(original, identity=replace(original.identity, principal_id=uuid4())),
        replace(original, person=Person(str(uuid4()), None, None)),
        replace(original, spaces=(replace(space, settings_json='{"limit":true}'),)),
        replace(original, spaces=(replace(space, id=uuid4()),)),
        replace(original, spaces=(replace(space, name="south"),)),
        replace(original, tools=replace(original.tools, agents=("agent-b",))),
        replace(original, registration=replace(original.registration, hub_url=None)),
    ):
        assert not covers(original, changed), "a changed authority was accepted"

    registered = original.registration.registration
    for field in ("digest", "local_url", "upstream_url"):
        changed = replace(registered, **{field: "different"})
        selected = replace(original.registration, registration=changed)
        assert not covers(original, replace(original, registration=selected)), field

    general = _history_key(GENERAL)
    small = _history_key(SMALL)
    thread = _history_key(THREAD)
    before = replace(
        original,
        history=History((general, small), (), (thread,), "closed"),
        thread_parents=((thread, general),),
    )
    assert covers(before, before)
    missing_parent = replace(before, history=History((small,), (), (thread,), "closed"))
    assert not covers(missing_parent, before)
    unlisted = replace(before, history=History((general, small)), thread_parents=())
    assert not covers(before, unlisted)
    assert not covers(before, replace(before, thread_parents=((thread, small),)))
    assert not covers(before, replace(before, thread_parents=()))
    assert not covers(before, replace(before, thread_parents=before.thread_parents * 2))
    assert not covers(
        before,
        replace(before, history=History((general,), (), (thread,), "closed")),
    )
    assert not covers(
        before,
        replace(
            before,
            history=History((general, small), (thread,), (), "closed"),
            thread_parents=(),
        ),
    )
    assert not covers(
        before,
        replace(before, history=History((general, small), (), (thread,), "public_only")),
    )
    extra = _history_key("95")
    assert covers(
        before,
        replace(before, history=History((general, small, extra), (), (thread,), "closed")),
    )


def _request(identity: PersonalIdentity, **changes: object):
    return personal_access.PersonalEvidenceRequest(**(_request_values(identity) | changes))


@asynccontextmanager
async def _locked(
    room: CertifiedRoom,
    identity: PersonalIdentity,
    *,
    deadline: float | None = None,
):
    async with locked_personal_read(
        room.sessions,
        tenant_id=identity.tenant_id,
        account_id=identity.account_id,
        principal_id=identity.principal_id,
        platform_user_id=identity.platform_user_id,
        deadline=asyncio.get_running_loop().time() + 3 if deadline is None else deadline,
    ) as locked:
        yield locked


async def _observe(room: CertifiedRoom, request, *, seconds: float = 3):
    async with room.snapshot(seconds) as reader:
        return await personal_access.personal_evidence_in(reader, request=request)


async def _owned(room: CertifiedRoom, request):
    async with _locked(room, request.identity) as locked:
        await locked.lock_identity(request.identity)
        result = await locked.evidence(request)
    return result


def _candidate(result):
    assert isinstance(result, personal_access.PersonalCandidate), result
    return result


def _confirmed(result):
    assert isinstance(result, personal_access.ConfirmedPersonalScope), result
    return result


def _forbid_personal_call(monkeypatch, name):
    def forbidden(*args, **kwargs):
        pytest.fail(f"{name} was called before refusal")

    monkeypatch.setattr(personal_access, name, forbidden)


async def _set_spaces(room: CertifiedRoom, spaces: dict, **overrides: object) -> int:
    async with room.sessions.begin() as writer:
        revision = await set_access_policy(
            writer,
            tenant_id=room.tenant_id,
            policy=TenantAccessPolicy.model_validate(
                {**from_yaml_spaces(spaces), "internal_role_ids": (TEAM,), **overrides}
            ),
        )
        await put_named_spaces(
            writer,
            tenant_id=room.tenant_id,
            rooms={name: tuple(spec.get("rooms", ())) for name, spec in spaces.items()},
        )
    return revision


def _member(*, rooms=(), attachments=("tools",)) -> dict:
    return {"member_roles": [TEAM], "rooms": list(rooms), "mcp_servers": attachments}


def _history_key(channel: str) -> str:
    return f"discord:{GUILD}:{channel}"


async def _email(room: CertifiedRoom, identity: PersonalIdentity, **changes: object) -> None:
    fields = {
        "kind": "email",
        "value": "reader@example.test",
        "how": "imported",
        "platform": "discord",
        "platform_user_id": ASKER,
    }
    async with room.sessions.begin() as writer:
        await link(
            writer,
            tenant_id=room.tenant_id,
            account_id=identity.account_id,
            tie=ExternalId(**(fields | changes)),
        )


async def test_personal_read_uses_every_attached_member_space_and_no_guest_space(
    certified_room, pinned_identity, owned_clock
):
    room = certified_room
    await _set_spaces(
        room,
        {
            "south": _member(),
            "other": _member(attachments=()),
            "north": _member(),
            "guest": {"member_roles": ["74"], "guest_roles": [TEAM], "mcp_servers": ["tools"]},
        },
    )
    scope = _confirmed(await _owned(room, _request(pinned_identity))).scope
    assert tuple(space.name for space in scope.spaces) == ("north", "south")
    assert tuple(space.id for space in scope.spaces) == (
        UUID("51bce374-5777-6755-e753-dee54dfc56b3"),
        UUID("18f89d47-db49-5e56-06e4-31bb589e00b9"),
    )


async def test_personal_read_preserves_real_attachment_settings(
    certified_room, pinned_identity, owned_clock
):
    room = certified_room
    await _set_spaces(
        room,
        {
            "north": _member(
                attachments={
                    "tools": {"options": [True, 1, ["item"], "value"]},
                    "other": {"omit": True},
                }
            ),
            "south": _member(),
        },
    )
    result = _confirmed(await _owned(room, _request(pinned_identity)))
    scope = result.scope
    assert tuple((s.name, s.settings_json) for s in scope.spaces) == (
        ("north", '{"options":[true,1,["item"],"value"]}'),
        ("south", "{}"),
    )
    document = personal_access.personal_read_document(result)
    assert isinstance(document, Document)
    settings = document.place.spaces[0].settings
    assert settings == {"options": [True, 1, ["item"], "value"]}
    assert type(settings["options"][0]) is bool
    assert type(settings["options"][1]) is int
    settings["options"][2].append("changed")
    again = personal_access.personal_read_document(result)
    assert isinstance(again, Document)
    assert again.place.spaces[0].settings == {"options": [True, 1, ["item"], "value"]}


@pytest.mark.parametrize("name", ["other", "nonmember"])
@pytest.mark.parametrize(
    "fault", ["absent", "wrong UUID", "duplicate source", "contradictory source"]
)
async def test_personal_read_rejects_missing_or_inconsistent_space_identity(
    certified_room, pinned_identity, monkeypatch, name, fault
):
    room = certified_room
    await _set_spaces(
        room,
        {
            "north": _member(),
            "other": _member(attachments=()),
            "nonmember": {"member_roles": ["74"], "mcp_servers": ["tools"]},
        },
    )
    request = _request(pinned_identity)
    _candidate(await _observe(room, request))
    if fault == "absent":
        await room.write("DELETE FROM spaces WHERE tenant_id=:tenant AND label=:name", name=name)
        _forbid_personal_call(monkeypatch, "_member_attachments")
    elif fault == "wrong UUID":
        await room.write(
            "UPDATE spaces SET id=:id WHERE tenant_id=:tenant AND label=:name",
            id=uuid4(),
            name=name,
        )
    else:
        real = personal_access.read_personal_sources

        async def change(session, *, identity):
            sources = await real(session, identity=identity)
            (row,) = (row for row in sources.spaces if row[3] == name)
            conflicting = row if fault == "duplicate source" else [str(uuid4()), *row[1:]]
            return replace(sources, spaces=[*sources.spaces, conflicting])

        monkeypatch.setattr(personal_access, "read_personal_sources", change)
    assert await _observe(room, request) == "invalid"


def _settings_without_agents():
    receiver = _personal_receiver(
        "tools",
        "https://receiver.example/mcp",
        workspace=f"discord:{GUILD}",
        agents=[],
    )
    settings = _personal_registration_settings([receiver])
    (declaration,) = settings.mcp_identity.doors
    assert declaration.agents == ()
    return settings


@pytest.mark.parametrize(
    ("fault", "expected"),
    [
        ("disabled claims", "connection"),
        ("no agents", "connection"),
        ("endpoint", "connection"),
        ("digest", "connection"),
        ("workspace", "membership"),
        ("off", "spaces_off"),
        ("shadow", "spaces_off"),
        ("no attachment", "connection"),
        ("guest only", "connection"),
        ("open workspace", "connection"),
    ],
)
async def test_personal_read_requires_current_registration_and_spaces(
    certified_room, pinned_identity, monkeypatch, fault, expected
):
    room, request = certified_room, _request(pinned_identity)
    _candidate(await _observe(room, request))
    calls = []
    real_select = personal_access.personal_registration

    def select(settings, **keys):
        calls.append(keys)
        return real_select(settings, **keys)

    monkeypatch.setattr(personal_access, "personal_registration", select)
    if fault == "no agents":
        request = replace(request, settings=_settings_without_agents())
    elif fault in ("disabled claims", "endpoint"):
        receiver = _personal_receiver(
            "tools",
            "https://changed.example/mcp"
            if fault == "endpoint"
            else "https://receiver.example/mcp",
            workspace=f"discord:{GUILD}",
            door={"personal_claims": fault != "disabled claims", "tools": [["summary", "read"]]},
        )
        request = replace(request, settings=_personal_registration_settings([receiver]))
    elif fault == "digest":
        registration = replace(request.registration.registration, digest="different")
        request = replace(
            request, registration=replace(request.registration, registration=registration)
        )
    elif fault == "workspace":
        request = replace(request, registration=replace(request.registration, workspace_id="19"))
    elif fault in ("off", "shadow"):
        await room.write(
            "UPDATE feature_values SET value=:value WHERE tenant_id=:tenant AND key='spaces'",
            value=fault,
        )
    else:
        await _set_spaces(
            room,
            {
                "no attachment": {"north": _member(attachments=())},
                "guest only": {"north": {"guest_roles": [TEAM], "mcp_servers": ["tools"]}},
                "open workspace": {},
            }[fault],
        )
    assert await _observe(room, request) == expected
    assert calls == (
        []
        if fault == "workspace"
        else [{"platform": "discord", "workspace_id": GUILD, "server": "tools"}]
    )


@pytest.mark.parametrize(
    ("fault", "expected"),
    [
        ("missing", "link"),
        ("multiple", "link"),
        ("replacement", "link"),
        ("foreign", "membership"),
        ("suspended", "membership"),
        ("member", "membership"),
        ("marker", "membership"),
    ],
)
async def test_personal_read_requires_the_pinned_current_identity(
    certified_room, pinned_identity, owned_clock, fault, expected
):
    room, identity = certified_room, pinned_identity
    request = _request(identity)
    _confirmed(await _owned(room, request))
    if fault == "missing":
        await room.write("DELETE FROM platform_principals WHERE id=:id", id=identity.principal_id)
    elif fault == "multiple":
        async with room.sessions.begin() as writer:
            tenant, account = (
                await get_tenant(writer, room.tenant_id),
                await get_account(writer, identity.account_id),
            )
            assert tenant is not None and account is not None
            await make_platform_principal(
                writer, platform="discord", external_id=OTHER, tenant=tenant, account=account
            )
    elif fault == "replacement":
        await room.write(
            "UPDATE platform_principals SET id=:new WHERE id=:id",
            new=uuid4(),
            id=identity.principal_id,
        )
    elif fault == "foreign":
        await room.write(
            "UPDATE platform_principals SET foreign_home_id='19' WHERE id=:id",
            id=identity.principal_id,
        )
    elif fault == "suspended":
        person = await _web_person(room, identity.account_id)
        await room.write("UPDATE web_people SET status='suspended' WHERE id=:id", id=person.id)
    elif fault == "member":
        await room.write(
            "DELETE FROM workspace_members WHERE tenant_id=:tenant AND platform_user_id=:user_id",
            user_id=ASKER,
        )
    else:
        await room.write("DELETE FROM workspace_member_syncs WHERE tenant_id=:tenant")
    assert await _observe(room, request) == expected
    with pytest.raises(door_execution.ExecutionRefused, match="^changed$"):
        await _owned(room, request)


@pytest.mark.parametrize(
    ("authority", "expected"),
    [
        ("stored admin", "membership"),
        ("manage guild", ("agent-a",)),
        ("administrator", ("agent-a",)),
        ("owner", ("agent-a",)),
        ("home", "membership"),
    ],
)
async def test_personal_admin_visibility_uses_certified_permissions(
    certified_room, pinned_identity, authority, expected
):
    room, identity = certified_room, pinned_identity
    _candidate(await _observe(room, _request(identity)))
    request = _request(identity, deployment_default=DeploymentDefault())
    await room.write("UPDATE accounts SET role='admin' WHERE id=:id", id=identity.account_id)
    raw = room.raw
    if authority in ("manage guild", "administrator", "home"):
        bit = DISCORD_MANAGE_GUILD if authority == "manage guild" else DISCORD_ADMINISTRATOR
        raw = replace(raw, roles=raw.roles | {TEAM: raw.roles[TEAM] | bit})
    elif authority == "owner":
        raw = replace(raw, owner_id=ASKER)
    if authority == "home":
        await _set_spaces(
            room,
            {"north": _member()},
            agent_rules={"example-agent": {"runs_in": [GENERAL]}},
            channel_rules={GENERAL: {"readers": "own", "writers": "own"}},
        )
    await room.republish(raw, _ordinary(raw))
    observed = await _observe(room, request)
    assert (observed if isinstance(observed, str) else observed.scope.tools.agents) == expected


async def _web_person(room, account_id):
    async with room.sessions.begin() as writer:
        tenant = await get_tenant(writer, room.tenant_id)
        account = await get_account(writer, account_id)
        assert tenant is not None and account is not None
        return await make_web_person(writer, tenant=tenant, account=account)


async def _other_account(room):
    async with room.sessions.begin() as writer:
        tenant = await get_tenant(writer, room.tenant_id)
        assert tenant is not None
        return await make_account(writer, tenant=tenant)


async def _tool_rule(room, request, space, key, rule, *, agent="agent-a", url=None):
    async with room.sessions.begin() as writer:
        record = _rule(
            room.tenant_id,
            space,
            key,
            rule,
            agent=agent,
            url=url or request.registration.registration.local_url,
        )
        if space is not None:
            record.agent_id = f"space:{space}"
        writer.add(record)
        await writer.flush()
        return record.id


async def _assert_bound_rule(room, *, mapped, saved="researcher", current="researcher"):
    async with room.sessions() as observer:
        row = (
            await observer.execute(
                text("""
                    SELECT m.space_id, m.agent_name, r.space_id, r.agent_name, r.revision
                    FROM space_agents AS m
                    JOIN agent_tool_rules AS r
                      ON r.tenant_id = m.tenant_id AND r.agent_id = m.ma_agent_id
                    WHERE m.tenant_id = :tenant AND m.ma_agent_id = 'agent-b'
                """),
                {"tenant": room.tenant_id},
            )
        ).one()
    assert tuple(row) == (mapped, saved, workspace_space_id(room.tenant_id), current, 1)


async def _bound_rule(room, key, url):
    from daimon.core.ma_identity import derive_agent_uuid

    tenant = room.tenant_id
    workspace = workspace_space_id(tenant)
    async with room.sessions.begin() as writer:
        await writer.execute(
            text("""
                INSERT INTO space_agents
                    (tenant_id, agent_uuid, ma_agent_id, agent_name, space_id)
                VALUES (:tenant, :agent, 'agent-b', 'researcher', :space)
            """),
            {
                "tenant": tenant,
                "agent": derive_agent_uuid(tenant_id=tenant, ma_agent_id="agent-b"),
                "space": workspace,
            },
        )
        record = _rule(tenant, workspace, key, "deny", url=url)
        record.agent_id = "agent-b"
        record.agent_name = "researcher"
        writer.add(record)
    await _assert_bound_rule(room, mapped=workspace)


async def _rename_bound_agent(room):
    from daimon.core.stores.agent_rename import rename_agent_references

    async with room.sessions.begin() as writer:
        await rename_agent_references(
            writer, tenant_id=room.tenant_id, old="researcher", new="analyst"
        )
    await _assert_bound_rule(room, mapped=workspace_space_id(room.tenant_id), current="analyst")


async def _move_bound_agent(room):
    north = named_space_id(room.tenant_id, "north")
    await room.write(
        "UPDATE space_agents SET space_id=:space WHERE tenant_id=:tenant AND ma_agent_id='agent-b'",
        space=north,
    )
    await _assert_bound_rule(room, mapped=north)


@pytest.mark.parametrize(
    "case",
    [
        "combined",
        "operator",
        "renamed key",
        "renamed owner",
        "unrelated rename",
        "wrong owner",
        "discovery",
    ],
)
async def test_personal_restrictions_use_the_whole_private_placement(
    certified_room, pinned_identity, owned_clock, case
):
    room = certified_room
    if case in ("renamed owner", "unrelated rename", "wrong owner"):
        request = _request(pinned_identity)
        key, url, denied = (
            ("other/summary", "https://other.example/mcp", frozenset())
            if case == "unrelated rename"
            else (
                "tools/summary",
                request.registration.registration.local_url,
                frozenset({"summary"}),
            )
        )
        await _bound_rule(room, key, url)
        before = _confirmed(await _owned(room, request)).scope.tools
        assert before.agents == ("agent-a",)
        assert before.denied == denied
        assert before.asks == before.operator_writes == frozenset()
        if case == "wrong owner":
            await _move_bound_agent(room)
            assert await _owned(room, request) == "invalid"
            return
        await _rename_bound_agent(room)
        after = _confirmed(await _owned(room, request)).scope.tools
        assert after == before
        return
    if case == "operator":
        from daimon.core.tool_safety import ToolSafetyPolicy

        request = _request(pinned_identity)
        _confirmed(await _owned(room, request))
        request.settings.tool_safety = ToolSafetyPolicy(
            denied=("tools",),
            effects={"tools/summary": "write"},
        )
        tools = _confirmed(await _owned(room, request)).scope.tools
        assert tools.denied == tools.operator_writes == frozenset({"summary"})
        assert tools.asks == frozenset()
        return
    if case == "renamed key":
        from daimon.core.tool_safety import DAIMON_SERVER_NAME

        request = _request(pinned_identity, tool="compute_launch_session")
        assert _candidate(await _observe(room, request)).scope.tools.denied == frozenset()
        await _tool_rule(room, request, None, f"{DAIMON_SERVER_NAME}/fly_launch_session", "deny")
        assert _candidate(await _observe(room, request)).scope.tools.denied == frozenset(
            {"compute_launch_session"}
        )
        await _tool_rule(room, request, None, f"{DAIMON_SERVER_NAME}/compute_launch_session", None)
        assert _candidate(await _observe(room, request)).scope.tools.denied == frozenset()
        return
    await _set_spaces(room, {"north": _member(), "other": _member(attachments=())})
    raw = replace(room.raw, owner_id=ASKER)
    await room.republish(raw, _ordinary(raw))
    receiver = _personal_receiver(
        "tools",
        "https://receiver.example/mcp",
        workspace=f"discord:{GUILD}",
        agents=["example-agent", "second-agent"],
    )
    settings = _personal_registration_settings([receiver])
    selected = personal_registration(
        settings, platform="discord", workspace_id=GUILD, server="tools"
    )
    request = _request(pinned_identity, settings=settings, registration=selected)
    if case == "discovery":
        request = replace(request, tool=None, arguments=None)
    request = replace(
        request,
        agents=(
            *request.agents,
            ma_agent(
                id="agent-b",
                name="second-agent",
                tenant_id=room.tenant_id,
            ),
        ),
    )
    assert _candidate(await _observe(room, request)).scope.tools.agents == ("agent-a", "agent-b")
    space = named_space_id(room.tenant_id, "other")
    deny = await _tool_rule(room, request, space, "tools/*", "deny")
    ask = await _tool_rule(room, request, None, "tools/summary", "ask", agent="agent-b")
    async with room.sessions() as observer:
        rows = (
            await observer.execute(
                text(
                    "SELECT id, space_id, agent_id FROM agent_tool_rules WHERE id IN (:deny, :ask)"
                ),
                {"deny": deny, "ask": ask},
            )
        ).all()
        assert {row.id: (row.space_id, row.agent_id) for row in rows} == {
            deny: (space, f"space:{space}"),
            ask: (None, "agent-b"),
        }
    result = _confirmed(await _owned(room, request))
    assert result.scope.tools.agents == ("agent-a", "agent-b")
    assert result.scope.tools.denied == result.scope.tools.asks == frozenset({"summary"})
    assert result.scope.tools.operator_writes == frozenset()
    document = personal_access.personal_read_document(result)
    assert isinstance(document, Document)
    assert tuple(space.name for space in document.place.spaces) == ("north",)


async def _readable_parents(room, *, remove: tuple[str, ...] = ()):
    await _set_spaces(room, {"north": _member()})
    return replace(
        room.raw,
        channels=tuple(
            replace(channel, overwrites=()) if channel.id == SMALL else channel
            for channel in room.raw.channels
            if channel.id not in remove
        ),
    )


async def test_private_history_never_opens_a_denied_parent_or_private_thread(
    certified_room, pinned_identity
):
    room = certified_room
    raw = await _readable_parents(room)
    await _set_spaces(room, {"north": _member(rooms=(SMALL,))}, excluded_room_ids=("91",))
    raw = replace(
        raw,
        channels=(
            *raw.channels,
            Channel("91", 11, GENERAL),
            Channel("92", 12, GENERAL),
            Channel("93", 11, SMALL),
            Channel("94", 11, GENERAL),
            Channel("95", 0),
            Channel("96", 0),
            Channel("97", 11, "96"),
        ),
    )
    scan = ScanFacts({GENERAL: CATEGORY, SMALL: CATEGORY}, ())
    ordinary = _ordinary(raw)
    del ordinary["94"]
    ordinary["96"] = replace(ordinary["96"], facts=replace(ordinary["96"].facts, narrow=True))
    await room.republish(raw, ordinary, scan_facts=scan)
    scope = _candidate(await _observe(room, _request(pinned_identity))).scope
    assert scope.history == History(
        (_history_key(GENERAL), _history_key("95")),
        tuple(_history_key(channel) for channel in ("91", "92", "93", "94", "97")),
        (_history_key(THREAD),),
        "closed",
    )
    assert scope.thread_parents == ((_history_key(THREAD), _history_key(GENERAL)),)


@pytest.mark.parametrize("match", [True, False])
async def test_personal_history_requires_matching_certified_parent(
    certified_room, pinned_identity, match
):
    room = certified_room
    raw = await _readable_parents(room)
    rows = _ordinary(raw)
    rows[THREAD] = replace(rows[THREAD], parent_id=GENERAL if match else SMALL)
    await room.republish(raw, rows)
    scope = _candidate(await _observe(room, _request(pinned_identity))).scope
    assert scope.history == History(
        (_history_key(GENERAL), _history_key(SMALL)),
        () if match else (_history_key(THREAD),),
        (_history_key(THREAD),) if match else (),
        "closed",
    )
    assert scope.thread_parents == (
        ((_history_key(THREAD), _history_key(GENERAL)),) if match else ()
    )


@pytest.mark.parametrize("missing", ["view", "history", "other bot"])
async def test_personal_history_requires_certified_bot_access(
    certified_room, pinned_identity, missing
):
    room = certified_room
    request = _request(pinned_identity)
    raw = await _readable_parents(room)
    await room.republish(raw, _ordinary(raw))
    _candidate(await _observe(room, request))
    bot = SECOND_BOT if missing == "other bot" else BOT
    deny = DISCORD_VIEW_CHANNEL if missing == "view" else DISCORD_READ_HISTORY
    raw = replace(
        raw,
        channels=tuple(
            replace(channel, overwrites=(*channel.overwrites, Overwrite(MEMBER, bot, 0, deny)))
            if channel.id == GENERAL
            else channel
            for channel in raw.channels
        ),
    )
    await room.republish(raw, _ordinary(raw), bot=bot)
    assert await _observe(room, request) == "unavailable"


@pytest.mark.parametrize("features", [(), ("DISCOVERABLE",), ("PREVIEW_ENABLED",)])
async def test_personal_history_handles_empty_and_preview(
    certified_room, pinned_identity, owned_clock, features
):
    room, request = certified_room, _request(pinned_identity)
    raw = replace(room.raw, channels=tuple(c for c in room.raw.channels if c.id != THREAD))
    await room.republish(raw, _ordinary(raw))
    valid = _confirmed(await _owned(room, request))
    assert valid.scope.history == History((), (), (), "closed")
    document = personal_access.personal_read_document(valid)
    assert isinstance(document, Document) and document.place.private_coverage == "checked"
    if features:
        await room.republish(
            raw, _ordinary(raw), scan_facts=ScanFacts(SCAN_FACTS.categories, features)
        )
        assert await _owned(room, request) == "unavailable"


@pytest.mark.parametrize(
    ("fault", "expected"),
    [
        ("absent", "synchronizing"),
        ("withdrawn", "synchronizing"),
        ("older", "synchronizing"),
        ("future", "invalid"),
        ("version", "invalid"),
        ("digest", "invalid"),
        ("invalid bot and expired proof", "unavailable"),
        ("invalid bot and live proof", "invalid"),
        ("stale", "unavailable"),
        ("unsynced", "membership"),
        ("mirror", "invalid"),
    ],
)
async def test_personal_proof_and_member_mirror_are_required(
    certified_room, pinned_identity, fault, expected
):
    room, request = certified_room, _request(pinned_identity)
    proof = _candidate(await _observe(room, request)).proof
    if fault == "absent":
        await room.write("DELETE FROM discord_signed_evidence WHERE tenant_id=:tenant")
    elif fault == "withdrawn":
        async with room.sessions.begin() as writer:
            assert (
                await discord_signed_evidence.withdraw(
                    writer,
                    tenant_id=room.tenant_id,
                    certification=proof.certification,
                )
                is None
            )
    elif fault == "older":
        await room.publish(room.raw, room.rows)
    elif fault == "future":
        await room.write(
            "UPDATE discord_signed_evidence SET generation=generation+1 WHERE tenant_id=:tenant"
        )
    elif fault == "version":
        await room.write(
            "UPDATE discord_signed_evidence SET scan_facts=jsonb_set(scan_facts, '{v}', '2') WHERE tenant_id=:tenant"
        )
    elif fault == "digest":
        await room.write(
            "UPDATE discord_signed_evidence SET contents_sha256=:digest WHERE tenant_id=:tenant",
            digest=bytes(32),
        )
    elif fault in ("invalid bot and expired proof", "invalid bot and live proof"):
        invalid_bot = "18446744073709551616"
        raw = replace(
            room.raw,
            members=tuple(
                replace(member, id=invalid_bot) if member.id == SECOND_BOT else member
                for member in room.raw.members
            ),
        )
        await room.republish(raw, _ordinary(raw), bot=invalid_bot)
        async with room.snapshot(3) as reader:
            base = await signed_evidence.evidence_base_in(reader, tenant_id=room.tenant_id)
            assert isinstance(base, signed_evidence.EvidenceBase)
            publication = await signed_evidence.evidence_publication_in(reader, base=base)
            assert isinstance(publication, signed_evidence.EvidencePublication)
            assert not publication.pending and publication.proof is not None
            assert publication.proof.bot_user_id == invalid_bot
            assert publication.valid_until == _at(22)
    elif fault == "stale":
        await room.write(
            "UPDATE discord_audience_state SET fresh_until=:at WHERE tenant_id=:tenant", at=_at(3)
        )
    elif fault == "unsynced":
        await room.write("DELETE FROM workspace_member_syncs WHERE tenant_id=:tenant")
    else:
        await _change_mirror(room)
    seconds = 22 if fault == "invalid bot and expired proof" else 3
    assert await _observe(room, request, seconds=seconds) == expected


async def _change_mirror(room):
    await room.write(
        "UPDATE workspace_members SET role_ids=ARRAY[]::text[] WHERE tenant_id=:tenant AND platform_user_id=:user_id",
        user_id=OTHER,
    )


async def _race(
    room, request, monkeypatch, placement, writer: Callable[[], Awaitable[None]], *, families=None
):
    reached, committed = asyncio.Event(), asyncio.Event()
    real_confirm = personal_access.observe_personal_confirmation
    real_owner = discord_signed_evidence.observe_confirmation_owner
    owner_connection = None
    actions = []
    candidates = []

    async def confirm(session, *, candidate, sampled_at):
        nonlocal owner_connection
        owner_connection = session
        actions.append("B closed")
        assert isinstance(candidate, personal_access.PersonalCandidate)
        candidates.append(candidate)
        if placement == "after B":
            reached.set()
            await committed.wait()
        return await real_confirm(session, candidate=candidate, sampled_at=sampled_at)

    async def observe_owner(session, key):
        current = await real_owner(session, key)
        if session is owner_connection:
            actions.append("A owner")
            if placement == "after owner":
                assert current.mode_ok and current.locks_held
                reached.set()
                await committed.wait()
        return current

    def observe_statement(connection, cursor, statement, params, context, many):
        if "same_acquisition" in statement:
            actions.append("A final")

    engine = room.sessions.kw["bind"].sync_engine
    with monkeypatch.context() as patch:
        patch.setattr(personal_access, "observe_personal_confirmation", confirm)
        patch.setattr(discord_signed_evidence, "observe_confirmation_owner", observe_owner)
        event.listen(engine, "before_cursor_execute", observe_statement)
        try:
            async with asyncio.TaskGroup() as tasks:

                async def write():
                    await reached.wait()
                    try:
                        await writer()
                        if families is not None:
                            (candidate,) = candidates
                            async with room.snapshot() as observer:
                                sources = await personal_access.read_personal_sources(
                                    observer, identity=request.identity
                                )
                            actual = {
                                field.name
                                for field in fields(candidate.observation)
                                if getattr(candidate.observation, field.name)
                                != getattr(sources.observation, field.name)
                            }
                            assert actual == families
                        actions.append("writer committed")
                    finally:
                        committed.set()

                change = tasks.create_task(write())
                try:
                    result = await _owned(room, request)
                finally:
                    if not reached.is_set():
                        change.cancel()
        finally:
            event.remove(engine, "before_cursor_execute", observe_statement)
    assert actions == (
        ["B closed", "writer committed", "A owner", "A final"]
        if placement == "after B"
        else ["B closed", "A owner", "writer committed", "A final"]
    )
    return result


@pytest.mark.parametrize("placement", ["after B", "after owner"])
@pytest.mark.parametrize("change", ["grant", "renew", "withdraw"])
async def test_personal_proof_replacement_requires_a_new_snapshot(
    certified_room, pinned_identity, owned_clock, monkeypatch, placement, change
):
    room, request = certified_room, _request(pinned_identity)
    proof = _candidate(await _observe(room, request)).proof
    _confirmed(await _owned(room, request))
    owned_clock.clear()

    async def writer():
        if change == "grant":
            await room.certify(room.raw, room.rows, room.generation)
        else:
            async with room.sessions.begin() as session:
                if change == "renew":
                    await _clock(session, 4)
                    outcome = await discord_signed_evidence.renew(
                        session,
                        tenant_id=room.tenant_id,
                        certification=proof.certification,
                        generation=proof.generation,
                        owner_key=room.owner_key,
                        confirmed_at=_at(4),
                    )
                else:
                    outcome = await discord_signed_evidence.withdraw(
                        session,
                        tenant_id=room.tenant_id,
                        certification=proof.certification,
                    )
                assert outcome is None

    assert await _race(room, request, monkeypatch, placement, writer) == "synchronizing"
    assert owned_clock == ["A", "B"]
    await room.certify(room.raw, room.rows, room.generation)
    _confirmed(await _owned(room, request))


@pytest.mark.parametrize("fault", ["locks", "acquisition", "release", "late locks"])
async def test_personal_proof_requires_current_ownership(
    certified_room, pinned_identity, owned_clock, monkeypatch, fault
):
    room, request = certified_room, _request(pinned_identity)
    _confirmed(await _owned(room, request))

    async def writer():
        if fault in ("locks", "late locks"):
            await _release_gateway(room)
        elif fault == "acquisition":
            await _advance_lease(room, 4)
        else:
            await room.write("UPDATE discord_gateway_lease SET released_at=:at", at=_at(4))

    if fault != "locks":
        assert await _race(room, request, monkeypatch, "after owner", writer) == "unavailable"
    else:
        real_confirm = personal_access.observe_personal_confirmation

        async def confirm(session, *, candidate, sampled_at):
            await writer()
            return await real_confirm(session, candidate=candidate, sampled_at=sampled_at)

        monkeypatch.setattr(personal_access, "observe_personal_confirmation", confirm)
        assert await _owned(room, request) == "unavailable"


@pytest.mark.parametrize(
    ("a_at", "fresh", "expected"),
    [
        (5, None, 118.0),
        (3, None, 119.0),
        (2, None, "invalid"),
        (5, 7, 103.0),
        (5, 5, "unavailable"),
        (22, None, "unavailable"),
    ],
)
async def test_personal_deadline_uses_both_observations(
    certified_room, pinned_identity, monkeypatch, a_at, fresh, expected
):
    room, request = certified_room, _request(pinned_identity)
    now = 100.0

    def store_sample():
        nonlocal now
        now = 101.0
        return now

    monkeypatch.setattr(signed_evidence, "_monotonic", lambda: now)
    monkeypatch.setattr(discord_signed_evidence, "_monotonic", store_sample)
    candidate = _candidate(await _observe(room, request))
    assert candidate.deadline == 119.0
    if fresh is not None:
        await room.write(
            "UPDATE discord_audience_state SET fresh_until=:at WHERE tenant_id=:tenant",
            at=_at(fresh),
        )
    async with room.outer(a_at) as outer:
        result = await personal_access.confirm_personal_evidence(outer, candidate=candidate)
    actual = result if isinstance(result, str) else result.deadline
    assert actual == expected


@pytest.mark.parametrize(
    ("fault", "expected"),
    [
        ("absent", None),
        ("broken", None),
        ("unimported", None),
        ("active", "reader@example.test"),
        ("wrong platform", "unavailable"),
        ("wrong user", "unavailable"),
        ("noncanonical", "unavailable"),
        ("competing", "unavailable"),
    ],
)
async def test_personal_email_absence_is_distinct_from_failed_evidence(
    certified_room, pinned_identity, fault, expected
):
    room, identity = certified_room, pinned_identity
    request = _request(identity)
    _candidate(await _observe(room, request))
    if fault != "absent":
        changes = {
            "broken": {"status": "broken"},
            "unimported": {"how": "admin"},
            "wrong platform": {"platform": "other"},
            "wrong user": {"platform_user_id": OTHER},
            "noncanonical": {"value": "Reader@Example.Test"},
        }.get(fault, {})
        await _email(room, identity, **changes)
    if fault == "competing":
        other = await _other_account(room)
        await _email(room, replace(identity, account_id=other.id), value="Reader@Example.Test")
    observed = await _observe(room, request)
    if expected == "unavailable":
        assert observed == expected
    else:
        assert _candidate(observed).scope.person == Person(
            str(identity.account_id), expected, None if expected is None else "imported"
        )


@pytest.mark.parametrize(
    "misuse", ["no lock", "after snapshot", "repeat", "snapshot after evidence", "child", "retired"]
)
async def test_personal_evidence_has_no_second_snapshot_or_escaped_session(
    certified_room, pinned_identity, owned_clock, monkeypatch, misuse
):
    room, identity = certified_room, pinned_identity
    request = _request(identity)
    _confirmed(await _owned(room, request))
    owned_clock.clear()
    if misuse == "child":
        _forbid_personal_call(monkeypatch, "prepare_personal_evidence")
    if misuse == "retired":
        async with _locked(room, identity) as locked:
            await locked.lock_identity(identity)
            _confirmed(await locked.evidence(request))
        with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
            await locked.evidence(request)
        assert owned_clock == ["A", "B"]
        return
    with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
        async with _locked(room, identity) as locked:
            if misuse != "no lock":
                await locked.lock_identity(identity)
            if misuse == "after snapshot":
                async with locked.snapshot():
                    pass
            if misuse in ("repeat", "snapshot after evidence"):
                _confirmed(await locked.evidence(request))
            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                if misuse == "child":
                    await asyncio.create_task(locked.evidence(request))
                elif misuse == "snapshot after evidence":
                    async with locked.snapshot():
                        pytest.fail("the second snapshot was opened")
                else:
                    await locked.evidence(request)
    assert owned_clock == (["A"] if misuse in ("no lock", "child") else ["A", "B"])


@pytest.mark.parametrize(
    "fault",
    [
        "workspace missing",
        "workspace UUID",
        "missing pin",
        "moved pin",
        "extra pin",
        "foreign pin",
        "room set",
    ],
)
@pytest.mark.parametrize("rule", ["deny", "ask"])
async def test_personal_workspace_and_pin_domain_is_complete(
    certified_room,
    pinned_identity,
    fault,
    monkeypatch,
    rule,
):
    room, request = certified_room, _request(pinned_identity)
    workspace = workspace_space_id(room.tenant_id)
    row = await _tool_rule(room, request, workspace, "tools/summary", rule)
    async with room.sessions() as observer:
        persisted = (
            await observer.execute(
                text("SELECT space_id, agent_id FROM agent_tool_rules WHERE id=:id"),
                {"id": row},
            )
        ).one()
        assert tuple(persisted) == (workspace, f"space:{workspace}")
    tools = _candidate(await _observe(room, request)).scope.tools
    assert (tools.denied, tools.asks) == (
        (frozenset({"summary"}), frozenset())
        if rule == "deny"
        else (frozenset(), frozenset({"summary"}))
    )
    if fault == "workspace missing":
        await room.write("DELETE FROM spaces WHERE id=:space", space=workspace)
        async with room.sessions() as observer:
            assert (
                await observer.scalar(
                    text("SELECT id FROM agent_tool_rules WHERE id=:id"), {"id": row}
                )
                == row
            )
    elif fault == "workspace UUID":
        await room.write("UPDATE spaces SET id=:new WHERE id=:space", new=uuid4(), space=workspace)
    elif fault == "missing pin":
        await room.write(
            "DELETE FROM space_rooms WHERE tenant_id=:tenant AND channel_id=:room", room=GENERAL
        )
    elif fault == "moved pin":
        await room.write(
            "UPDATE space_rooms SET space_id=:space WHERE tenant_id=:tenant AND channel_id=:room",
            space=workspace,
            room=GENERAL,
        )
    else:
        space = named_space_id(room.tenant_id, "north")
        if fault == "foreign pin":
            async with room.sessions.begin() as writer:
                from daimon.testing.factories import make_tenant

                tenant = await make_tenant(writer, workspace_id="19")
                await put_named_spaces(writer, tenant_id=tenant.id, rooms={"other": ()})
                space = named_space_id(tenant.id, "other")
        elif fault == "room set":
            from daimon.core.stores.spaces import room_set_id

            space = room_set_id(room.tenant_id, "example-agent")
            await room.write(
                "INSERT INTO spaces(id, tenant_id, kind, label, pinned_agent_name) "
                "VALUES (:id, :tenant, 'room_set', 'example-agent', 'example-agent')",
                id=space,
            )
        await room.write(
            "INSERT INTO space_rooms(tenant_id, channel_id, space_id) VALUES (:tenant, '99', :space)",
            space=space,
        )
    read_domain = personal_access._space_domain
    failures = []

    def domain(*args, **kwargs):
        try:
            return read_domain(*args, **kwargs)
        except ValueError as error:
            failures.append(str(error))
            raise

    monkeypatch.setattr(personal_access, "_space_domain", domain)
    result = await _observe(room, request)
    if fault == "room set":
        assert _candidate(result).scope.tools == tools
    else:
        assert result == "invalid"
    expected_failure = {
        "workspace missing": "missing Space identity",
        "workspace UUID": "invalid workspace Space",
        "missing pin": "inconsistent Space domain",
        "moved pin": "invalid room ownership",
        "extra pin": "invalid room ownership",
        "foreign pin": "invalid room ownership",
    }
    assert failures == ([] if fault == "room set" else [expected_failure[fault]])


@pytest.mark.parametrize(
    "fault",
    [
        "wrapper",
        "identity",
        "identity ids",
        "discovery args",
        "business args",
        "empty",
        "whitespace",
        "slash",
        "wildcard",
        "control",
        "unicode",
        "mapping",
        "key",
        "cycle",
        "nan",
        "infinity",
        "negative infinity",
        "agent container",
        "agent element",
        "copy",
        "detach",
    ],
)
async def test_personal_request_is_validated_and_detached_before_await(
    certified_room, pinned_identity, owned_clock, monkeypatch, fault
):
    room, request = (
        certified_room,
        _request(pinned_identity, arguments={"inner": {"values": [True, 1]}}),
    )
    _candidate(await _observe(room, request))

    class DictSubclass(dict):
        pass

    if fault == "detach":
        at_begin, edited = asyncio.Event(), asyncio.Event()
        begin = door_execution._begin
        tools = personal_access.personal_tools_in
        seen = []

        async def pause(session, connection, statement):
            if "READ ONLY" in statement:
                at_begin.set()
                await edited.wait()
            return await begin(session, connection, statement)

        async def inspect_inputs(session, **kwargs):
            seen.append((kwargs["arguments"], dict(kwargs["agents"][0].metadata)))
            return await tools(session, **kwargs)

        async def change():
            await at_begin.wait()
            request.arguments["inner"]["values"][0] = False
            request.agents[0].metadata["extra"] = "changed"
            edited.set()

        monkeypatch.setattr(door_execution, "_begin", pause)
        monkeypatch.setattr(personal_access, "personal_tools_in", inspect_inputs)
        original_metadata = dict(request.agents[0].metadata)
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(change())
            result = await _owned(room, request)
        _confirmed(result)
        assert seen == [({"inner": {"values": [True, 1]}}, original_metadata)]
        return

    cycle = {}
    cycle["cycle"] = cycle
    updates = {
        "identity": {"identity": object()},
        "identity ids": {"identity": replace(pinned_identity, tenant_id=1)},
        "discovery args": {"tool": None},
        "business args": {"arguments": None},
        "empty": {"tool": ""},
        "whitespace": {"tool": " summary"},
        "slash": {"tool": "a/b"},
        "wildcard": {"tool": "*"},
        "control": {"tool": "a\x7f"},
        "unicode": {"tool": "\ud800"},
        "mapping": {"arguments": DictSubclass()},
        "key": {"arguments": {1: "value"}},
        "cycle": {"arguments": cycle},
        "nan": {"arguments": {"inner": [float("nan")]}},
        "infinity": {"arguments": {"inner": [float("inf")]}},
        "negative infinity": {"arguments": {"inner": [float("-inf")]}},
        "agent container": {"agents": list(request.agents)},
        "agent element": {"agents": (object(),)},
    }

    def bad_copy(*args, **kwargs):
        raise RuntimeError("unreadable")

    if fault == "copy":
        monkeypatch.setattr(type(request.agents[0]), "__deepcopy__", bad_copy)
    bad = object() if fault == "wrapper" else replace(request, **updates.get(fault, {}))
    assert await _observe(room, bad) == ("unavailable" if fault == "copy" else "invalid")


@pytest.mark.parametrize(
    ("fault", "expected"),
    [
        ("duplicate", "connection"),
        ("stale", "connection"),
        ("empty agent", "invalid"),
        ("agent list", "invalid"),
        ("malformed pair", "invalid"),
        ("invalid second tool", "invalid"),
        ("rule key", "invalid"),
        ("rule URL", "invalid"),
        ("rule scope", "invalid"),
        ("orphan", "invalid"),
        ("operator key", "invalid"),
        ("effect", "invalid"),
        ("tombstone", None),
        ("different URL", None),
    ],
)
async def test_personal_registration_and_rule_inputs_cannot_disappear(
    certified_room, pinned_identity, monkeypatch, fault, expected
):
    room, request = certified_room, _request(pinned_identity)
    _candidate(await _observe(room, request))
    (declaration,) = request.settings.mcp_identity.doors
    if fault == "duplicate":
        object.__setattr__(
            request.settings.mcp_identity,
            "_door_entries",
            ((0, declaration), (1, declaration.model_copy())),
        )
        _forbid_personal_call(monkeypatch, "personal_registration")
    elif fault == "stale":
        request = replace(
            request,
            registration=replace(request.registration, key_url="https://other.example/call"),
        )
    elif fault == "empty agent":
        object.__setattr__(declaration, "agents", ("",))
    elif fault == "agent list":
        object.__setattr__(declaration, "agents", [])
        _forbid_personal_call(monkeypatch, "personal_registration")
    elif fault == "malformed pair":
        object.__setattr__(declaration.door, "tools", (("summary", "read"), ("item",)))
    elif fault == "invalid second tool":
        object.__setattr__(declaration.door, "tools", (("summary", "read"), ("bad/name", "read")))
    elif fault == "operator key":
        object.__setattr__(request.settings.tool_safety, "denied", ("tools//summary",))
    elif fault == "effect":
        request.settings.tool_safety.effects["tools/summary"] = "unknown"
    else:
        rule = await _tool_rule(
            room, request, None, "tools/summary", None if fault == "tombstone" else "deny"
        )
        if fault == "rule key":
            await room.write(
                "UPDATE agent_tool_rules SET tool_key='tools//summary' WHERE id=:id", id=rule
            )
        elif fault == "rule URL":
            await room.write("UPDATE agent_tool_rules SET server_url='' WHERE id=:id", id=rule)
        elif fault == "rule scope":
            real = personal_access.read_personal_sources

            async def invalid_scope(*args, **kwargs):
                sources = await real(*args, **kwargs)
                (record,) = sources.rules
                assert record[0] == rule and record[9] == "chat"
                row = [*record[:9], "unknown", record[10]]
                return replace(sources, rules=[row])

            monkeypatch.setattr(personal_access, "read_personal_sources", invalid_scope)
        elif fault == "orphan":
            await room.write(
                "UPDATE agent_tool_rules SET space_id=:space WHERE id=:id", id=rule, space=uuid4()
            )
        elif fault == "different URL":
            await room.write(
                "UPDATE agent_tool_rules SET server_url='https://other.example/mcp' WHERE id=:id",
                id=rule,
            )
    observed = await _observe(room, request)
    if expected is None:
        assert _candidate(observed).scope.tools.denied == frozenset()
    else:
        assert observed == expected


@pytest.mark.parametrize(
    ("fault", "expected"),
    [
        ("absent human", "membership"),
        ("bot human", "membership"),
        ("person", "invalid"),
        ("tenant", "invalid"),
        ("room", "invalid"),
        ("unknown", "invalid"),
        ("stale", "unavailable"),
        ("omitted member", "invalid"),
        ("duplicate row", "invalid"),
        ("alias", "invalid"),
        ("parent shape", "invalid"),
        ("history key", "invalid"),
        ("overwrite kind", "invalid"),
        ("overwrite mismatch", "invalid"),
    ],
)
async def test_personal_placement_requires_the_exact_human_and_room_facts(
    certified_room, pinned_identity, monkeypatch, fault, expected
):
    from daimon.core import place_decision, spaces

    room, request = certified_room, _request(pinned_identity)
    _candidate(await _observe(room, request))
    read = personal_access.evidence_publication_in
    place = personal_access.calculate_place_in

    async def publication(session, *, base):
        actual = await read(session, base=base)
        assert isinstance(actual, signed_evidence.EvidencePublication)
        if fault == "absent human":
            return replace(
                actual, members=tuple(member for member in actual.members if member.id != ASKER)
            )
        if fault == "bot human":
            return replace(
                actual,
                members=tuple(
                    replace(member, is_bot=True) if member.id == ASKER else member
                    for member in actual.members
                ),
            )
        if fault == "duplicate row":
            return replace(actual, rows=(*actual.rows, actual.rows[0]))
        return actual

    async def placement(session, caller, **kwargs):
        actual = await place(session, caller, **kwargs)
        changes = {
            "person": {"place": replace(actual.place, person=uuid4())},
            "tenant": {"place": replace(actual.place, tenant_id=uuid4())},
            "room": {"room": GENERAL},
            "unknown": {"found": replace(actual.found, place="unknown")},
            "stale": {"found": replace(actual.found, reason=spaces.STALE)},
            "omitted member": {"found": replace(actual.found, spaces=())},
        }
        return replace(actual, **changes.get(fault, {}))

    if fault in ("overwrite kind", "overwrite mismatch"):
        read_sources = personal_access.read_personal_sources
        checked = []

        async def change_sources(session, *, identity):
            sources = await read_sources(session, identity=identity)
            first, *rest = sources.raw_overwrites
            assert type(first[2]) is int and first[2] in (0, 1)
            kind = 2 if fault == "overwrite kind" else 1 - first[2]
            changed = [*first[:2], kind, *first[3:]]
            checked.append(True)
            return replace(sources, raw_overwrites=[changed, *rest])

        def forbidden_maps(*args, **kwargs):
            pytest.fail("contradictory overwrite reached private room maps")

        monkeypatch.setattr(personal_access, "read_personal_sources", change_sources)
        monkeypatch.setattr(personal_access, "room_maps", forbidden_maps)
        assert await _observe(room, request) == expected
        assert checked == [True]
        return
    if fault in ("alias", "parent shape"):
        rows = dict(room.rows)
        row = rows[GENERAL if fault == "alias" else THREAD]
        rows[GENERAL if fault == "alias" else THREAD] = replace(
            row,
            public_thread=True,
            parent_id=SMALL if fault == "alias" else THREAD,
        )
        await room.republish(room.raw, rows)
    elif fault == "history key":
        monkeypatch.setattr(
            place_decision.PlaceCalculation,
            "history",
            lambda _: place_decision.History(("wrong",), (), ()),
        )
    else:
        monkeypatch.setattr(personal_access, "evidence_publication_in", publication)
        monkeypatch.setattr(personal_access, "calculate_place_in", placement)
    assert await _observe(room, request) == expected


@pytest.mark.parametrize(
    ("fault", "expected"),
    [
        ("control email", "unavailable"),
        ("format email", "unavailable"),
        ("format space", "invalid"),
        ("settings", "invalid"),
        ("policy", "invalid"),
        ("revision", "invalid"),
        ("history", "invalid"),
        ("parser", "invalid"),
        ("URL", "invalid"),
        ("database", "unavailable"),
    ],
)
async def test_personal_persisted_values_have_typed_refusals(
    certified_room, pinned_identity, owned_clock, monkeypatch, caplog, fault, expected
):
    from daimon_door import Refused

    room, request = certified_room, _request(pinned_identity)
    _confirmed(await _owned(room, request))
    if fault in ("control email", "format email"):
        value = (
            "read\x01er@example.test" if fault == "control email" else "read\u200ber@example.test"
        )
        await _email(room, pinned_identity, value=value)
    elif fault == "format space":
        await _set_spaces(room, {"north": _member(), "oth\u200ber": _member(attachments=())})
    elif fault == "settings":
        await room.write(
            """UPDATE tenant_access_policies SET policy=jsonb_set(policy, '{spaces,north,mcp_servers}', '42') WHERE tenant_id=:tenant"""
        )
    elif fault == "policy":
        await room.write("UPDATE tenant_access_policies SET policy='[]' WHERE tenant_id=:tenant")
    elif fault == "database":
        from sqlalchemy.exc import StatementError

        async def failed_email(*_args, **_kwargs):
            certificate = ssl.SSLCertVerificationError("sensitive-example")
            raise StatementError("email query failed", None, None, certificate)

        monkeypatch.setattr(personal_access, "personal_email", failed_email)
        with pytest.raises(door_execution.ExecutionRefused, match="^unavailable$"):
            await _owned(room, request)
        assert "sensitive-example" not in caplog.text
        return
    else:

        def fail(*_args, **_kwargs):
            if fault == "parser":
                raise Refused("document_unreadable", "sensitive-example")
            raise ValueError("sensitive-example")

        if fault == "revision":
            real = personal_access.evidence_base_in

            async def invalid_revision(*args, **kwargs):
                base = await real(*args, **kwargs)
                return replace(base, base=replace(base.base, rev=-1))

            monkeypatch.setattr(personal_access, "evidence_base_in", invalid_revision)
        else:
            monkeypatch.setattr(
                personal_access,
                {"history": "History", "parser": "read_document", "URL": "personal_registration"}[
                    fault
                ],
                fail,
            )
    assert await _owned(room, request) == expected
    assert "sensitive-example" not in caplog.text


@pytest.mark.parametrize(
    ("change", "expected", "placement"),
    [
        (change, expected, placement)
        for change, expected in (
            ("suspend", "membership"),
            ("move", "link"),
            ("competitor", "unavailable"),
            ("replace tie", "unavailable"),
            ("unlink", "unavailable"),
        )
        for placement in ("after B", "after owner")
    ]
    + [
        ("new person", None, None),
        ("suspend before B", "membership", None),
    ],
)
async def test_personal_confirmation_detects_identity_and_email_writers(
    certified_room, pinned_identity, owned_clock, monkeypatch, placement, change, expected
):
    room, identity = certified_room, pinned_identity
    request = _request(identity)
    person = (
        await _web_person(room, identity.account_id)
        if change in ("suspend", "move", "suspend before B")
        else None
    )
    other = await _other_account(room)
    if change in ("competitor", "replace tie", "unlink"):
        await _email(room, identity)
    _confirmed(await _owned(room, request))

    async def writer():
        if change == "suspend":
            await room.write("UPDATE web_people SET status='suspended' WHERE id=:id", id=person.id)
        elif change == "move":
            await room.write(
                "UPDATE web_people SET account_id=:new WHERE id=:id", id=person.id, new=other.id
            )
        elif change == "competitor":
            await _email(room, replace(identity, account_id=other.id), value="Reader@Example.Test")
        elif change == "replace tie":
            await room.write(
                "UPDATE account_external_ids SET value='changed@example.test' WHERE account_id=:id",
                id=identity.account_id,
            )
        elif change == "unlink":
            await room.write(
                "DELETE FROM account_external_ids WHERE account_id=:id", id=identity.account_id
            )
        else:
            # An insertion referencing the locked account must be probed separately.
            async with room.sessions.begin() as writer:
                found = await writer.scalar(
                    text("SELECT id FROM accounts WHERE id=:id FOR KEY SHARE SKIP LOCKED"),
                    {"id": identity.account_id},
                )
                assert found is None

    if change == "suspend before B":
        async with _locked(room, identity) as locked:
            await locked.lock_identity(identity)
            await room.write("UPDATE web_people SET status='suspended' WHERE id=:id", id=person.id)
            assert await locked.evidence(request) == expected
        return
    if change == "new person":
        async with _locked(room, identity) as locked:
            await locked.lock_identity(identity)
            await writer()
            first = _confirmed(await locked.evidence(request))
        await _web_person(room, identity.account_id)
        next_result = _confirmed(await _owned(room, request))
        assert first.scope.person == next_result.scope.person
    else:
        families = {
            "suspend": {"web_people", "web_people_eligible"},
            "move": {"web_people"},
            "competitor": {"competing_holder"},
            "replace tie": {"email"},
            "unlink": {"email"},
        }
        assert (
            await _race(
                room,
                request,
                monkeypatch,
                placement,
                writer,
                families=families[change],
            )
            == expected
        )


@pytest.mark.parametrize(
    ("change", "expected", "placement"),
    [
        (change, expected, placement)
        for change, expected in (
            ("responder", "unavailable"),
            ("policy", "invalid"),
            ("agent", "unavailable"),
            ("rule", "invalid"),
            ("spaces", "invalid"),
            ("pins", "invalid"),
            ("binding name", "invalid"),
            ("binding move", "invalid"),
            ("rule rename", "invalid"),
            ("switch off", "spaces_off"),
            ("switch shadow", "spaces_off"),
            ("switch lock", "invalid"),
        )
        for placement in ("after B", "after owner")
    ]
    + [
        ("fenced writers", "spaces_off", None),
    ],
)
async def test_personal_confirmation_detects_policy_responder_agent_and_rule_writers(
    certified_room, pinned_identity, owned_clock, monkeypatch, placement, change, expected
):
    from daimon.core.stores.agent_rename import rename_policy_keys, rename_selfhosted_agent
    from daimon.core.stores.selfhosted_resources import list_live_agent_facts

    room, request = certified_room, _request(pinned_identity)
    if change == "fenced writers":
        from daimon.core.authz import Subject
        from daimon.core.stores.agent_tool_rules import set_rule
        from daimon.core.stores.domain import FeatureTarget
        from daimon.core.stores.feature_values import set_feature_value

        async with _locked(room, pinned_identity) as locked:
            await locked.lock_identity(pinned_identity)
            async with room.sessions.begin() as probe:
                scope = {"tenant": room.tenant_id, "key": f"policy_writes:{room.tenant_id}"}
                assert (
                    await probe.scalar(
                        text("""
                    SELECT pg_try_advisory_xact_lock(
                        hashtextextended(current_schema() || ':' || :key, 0)
                    )
                """),
                        scope,
                    )
                    is False
                )
                assert (
                    await probe.scalar(
                        text("""
                    SELECT id FROM tenants WHERE id=:tenant FOR NO KEY UPDATE SKIP LOCKED
                """),
                        scope,
                    )
                    is None
                )
                assert (
                    await probe.scalar(
                        text("""
                    SELECT id FROM tenants WHERE id=:tenant FOR UPDATE SKIP LOCKED
                """),
                        scope,
                    )
                    is None
                )
            _confirmed(await locked.evidence(request))
        revision = await _set_spaces(room, {"north": _member()})
        async with room.sessions.begin() as writer:
            await set_rule(
                writer,
                tenant_id=room.tenant_id,
                agent_id="agent-a",
                agent_name="example-agent",
                tool_key="tools/summary",
                server_url=request.registration.registration.local_url,
                rule="ask",
                set_by="admin",
                actor=Subject(is_admin=True),
            )
        current = _confirmed(await _owned(room, request))
        assert current.scope.policy_rev == revision and current.scope.tools.asks == frozenset(
            {"summary"}
        )
        async with room.sessions.begin() as writer:
            await set_feature_value(
                writer,
                tenant_id=room.tenant_id,
                target=FeatureTarget("workspace"),
                key="spaces",
                value="off",
                set_by=None,
                surface="cli",
            )
        assert await _owned(room, request) == expected
        return
    if change in ("switch off", "switch shadow", "switch lock"):
        _confirmed(await _owned(room, request))

        async def change_switch():
            if change == "switch lock":
                await room.write(
                    "UPDATE feature_values SET locked=true "
                    "WHERE tenant_id=:tenant AND tier='workspace' AND key='spaces'"
                )
            else:
                await room.write(
                    "UPDATE feature_values SET value=:value "
                    "WHERE tenant_id=:tenant AND tier='workspace' AND key='spaces'",
                    value="off" if change == "switch off" else "shadow",
                )

        changed = "switch_locked" if change == "switch lock" else "switch_value"
        assert (
            await _race(
                room,
                request,
                monkeypatch,
                placement,
                change_switch,
                families={"switch", changed},
            )
            == expected
        )
        return
    if change in ("spaces", "pins", "binding name", "binding move", "rule rename"):
        await _bound_rule(room, "tools/summary", request.registration.registration.local_url)
        baseline = _confirmed(await _owned(room, request))
        assert baseline.scope.tools.denied == frozenset({"summary"})

        async def change_space():
            if change == "spaces":
                await room.write(
                    "UPDATE spaces SET label='renamed' WHERE tenant_id=:tenant AND id=:space",
                    space=named_space_id(room.tenant_id, "north"),
                )
            elif change == "pins":
                await room.write(
                    "DELETE FROM space_rooms WHERE tenant_id=:tenant AND channel_id=:room",
                    room=GENERAL,
                )
            elif change == "binding name":
                await room.write(
                    "UPDATE space_agents SET agent_name='analyst' "
                    "WHERE tenant_id=:tenant AND ma_agent_id='agent-b'"
                )
                await _assert_bound_rule(
                    room, mapped=workspace_space_id(room.tenant_id), saved="analyst"
                )
            elif change == "binding move":
                await _move_bound_agent(room)
            else:
                await _rename_bound_agent(room)

        family = {
            "spaces": "spaces",
            "pins": "pins",
            "binding name": "space_agents",
            "binding move": "space_agents",
            "rule rename": "rules",
        }[change]
        result = await _race(room, request, monkeypatch, placement, change_space, families={family})
        assert result == expected
        return
    if change == "responder":
        await room.write(
            "INSERT INTO tenant_config(tenant_id, mode, agent_name) VALUES (:tenant, 'agent', 'example-agent')"
        )
    elif change == "policy":
        await _set_spaces(
            room, {"north": _member()}, agent_rules={"example-agent": {"runs_in": [GENERAL]}}
        )
        raw = replace(room.raw, owner_id=ASKER)
        await room.republish(raw, _ordinary(raw))
    elif change == "agent":
        from daimon.core.ma_metadata_keys import MA_METADATA_KEY_MANAGED
        from daimon.core.stores.selfhosted_resources import SelfHostedAgents

        from .stores.test_selfhosted_resources import agent_spec, scope

        spec = agent_spec("second-agent").model_copy(
            update={"metadata": {MA_METADATA_KEY_MANAGED: "true"}}
        )
        await SelfHostedAgents(room.sessions).create(
            scope(str(room.tenant_id), str(pinned_identity.account_id)),
            spec,
            key="second-agent",
        )
        async with room.sessions() as writer:
            local = await list_live_agent_facts(writer, tenant_id=room.tenant_id)
        request = replace(request, agents=(*request.agents, *local))
    else:
        rule = await _tool_rule(room, request, None, "tools/summary", "deny")
    _confirmed(await _owned(room, request))

    async def writer():
        if change == "responder":
            await room.write(
                "UPDATE tenant_config SET agent_name='second-agent' WHERE tenant_id=:tenant"
            )
        elif change == "policy":
            async with room.sessions.begin() as writer:
                assert await rename_policy_keys(
                    writer, tenant_id=room.tenant_id, old="example-agent", new="second-agent"
                ) == ["agent_rules"]
        elif change == "agent":
            async with room.sessions.begin() as writer:
                assert (
                    await rename_selfhosted_agent(
                        writer, tenant_id=room.tenant_id, old="second-agent", new="third-agent"
                    )
                    == "pending"
                )
        else:
            from daimon.core.stores.agent_rekey import rekey_agent

            async with room.sessions.begin() as writer:
                await rekey_agent(
                    writer, tenant_id=room.tenant_id, old_id="agent-a", new_id="agent-b"
                )
                assert (
                    await writer.scalar(
                        text("SELECT agent_id FROM agent_tool_rules WHERE id=:id"),
                        {"id": rule},
                    )
                    == "agent-b"
                )

    families = {
        "responder": {"responder", "responder_row"},
        "policy": {"policy"},
        "agent": {"local_agents"},
        "rule": {"rules"},
    }
    assert (
        await _race(
            room,
            request,
            monkeypatch,
            placement,
            writer,
            families=families[change],
        )
        == expected
    )


@pytest.mark.parametrize("placement", ["after B", "after owner"])
@pytest.mark.parametrize("change", ["mirror", "raw", "ordinary"])
async def test_personal_confirmation_detects_same_generation_changes(
    certified_room, pinned_identity, owned_clock, monkeypatch, placement, change
):
    room, request = certified_room, _request(pinned_identity)
    raw = await _readable_parents(room)
    rows = _ordinary(raw)
    generation = await room.publish(raw, rows)
    await room.certify(raw, rows, generation)
    proof = _candidate(await _observe(room, request)).proof
    _confirmed(await _owned(room, request))

    async def writer():
        if change == "mirror":
            await _change_mirror(room)
        else:
            async with room.sessions.begin() as writer:
                if change == "raw":
                    member = next(m for m in raw.members if m.id == OTHER)
                    await put_members(
                        writer,
                        tenant_id=room.tenant_id,
                        members=[replace(member, timed_out_until=_at(10))],
                    )
                else:
                    assert await close_rooms(
                        writer,
                        tenant_id=room.tenant_id,
                        generation=generation,
                        rows={},
                        removed=(GENERAL,),
                        now=_at(4),
                    )
        async with room.snapshot() as reader:
            snapshot = await discord_signed_evidence.read_proof_in(reader, tenant_id=room.tenant_id)
            assert snapshot.proof == proof and snapshot.proof.generation == generation

    families = {"mirror": {"mirror"}, "raw": {"raw_members"}, "ordinary": {"ordinary"}}
    assert (
        await _race(
            room,
            request,
            monkeypatch,
            placement,
            writer,
            families=families[change],
        )
        == "invalid"
    )


@pytest.mark.parametrize(
    ("room_key", "parent", "bot", "expected"),
    [
        (None, None, BOT, True),
        (None, None, ASKER, False),
        (_history_key("99"), None, BOT, False),
        (None, "99", BOT, False),
        ("discord:19:" + GENERAL, None, BOT, False),
        (_history_key(GENERAL), None, BOT, True),
    ],
)
def test_personal_bot_checks_are_total(room_key, parent, bot, expected):
    from daimon.core.place_decision import History as PlacementHistory

    from .test_signed_evidence import _publication

    raw = _publication()
    member = next(m for m in raw.members if m.id == bot)
    assert (
        signed_evidence.certified_bot_can_read(
            member,
            raw=raw,
            checked_at=_at(3),
            history=PlacementHistory(() if room_key is None else (room_key,), (), ()),
            parent_id=parent,
        )
        is expected
    )


_BAD_NUMBERS = [float("nan"), float("inf"), float("-inf"), -1, True]


@pytest.mark.parametrize(
    ("boundary", "value", "expected"),
    [
        *[
            (boundary, value, "unavailable")
            for boundary in ("B sample", "B now", "A before", "A store", "A after", "A deadline")
            for value in _BAD_NUMBERS
        ],
        ("B sample", 0.0, None),
        ("B now", 99.0, "unavailable"),
        ("B now", 119.0, "unavailable"),
        ("B now", 118.999999, None),
        ("A before", 119.0, "unavailable"),
        ("A store", 99.0, "unavailable"),
        ("A after", 118.0, "unavailable"),
        ("A deadline", 0.0, "unavailable"),
        ("A transaction", "repeatable read, read only", "invalid"),
        ("A transaction", "read committed, read only", "invalid"),
        ("A transaction", "repeatable read, read write", "invalid"),
        ("A mode and lost locks", "repeatable read, read only", "invalid"),
        ("A losing deadline", float("inf"), "unavailable"),
        ("B timestamp", "naive", "invalid"),
        ("B timestamp", "infinity", "invalid"),
        ("B timestamp", "overflow", "invalid"),
        *[("outer deadline", value, "invalid") for value in _BAD_NUMBERS[:-2]],
        ("outer deadline", -1, "unavailable"),
        ("outer deadline", 0, "unavailable"),
        ("outer deadline", True, "invalid"),
    ],
)
async def test_personal_window_rejects_every_invalid_operand(
    certified_room, pinned_identity, monkeypatch, boundary, value, expected
):
    from datetime import UTC, datetime

    from daimon.testing.db import statements

    room, request = certified_room, _request(pinned_identity)
    monkeypatch.setattr(signed_evidence, "_monotonic", lambda: 100.0)
    candidate = _candidate(await _observe(room, request))
    if boundary == "outer deadline":
        with pytest.raises(door_execution.ExecutionRefused, match=f"^{expected}$"):
            async with locked_personal_read(
                room.sessions,
                tenant_id=room.tenant_id,
                account_id=pinned_identity.account_id,
                principal_id=pinned_identity.principal_id,
                platform_user_id=ASKER,
                deadline=value,
            ):
                pytest.fail("invalid deadline acquired the personal context")
        return
    if boundary in ("A transaction", "A mode and lost locks"):
        if boundary == "A mode and lost locks":
            await _release_gateway(room)
        async with room.sessions.begin() as outer:
            await outer.execute(text(f"SET TRANSACTION ISOLATION LEVEL {value}"))
            await _clock(outer, 5)
            mode = (
                await outer.execute(
                    text("""
                    SELECT current_setting('transaction_isolation'),
                           current_setting('transaction_read_only')
                    """)
                )
            ).one()
            isolation, access = value.split(", ")
            assert tuple(mode) == (isolation, "on" if access == "read only" else "off")
            with statements(room.sessions.kw["bind"]) as sql:
                observed = await personal_access.confirm_personal_evidence(
                    outer, candidate=candidate
                )
            assert observed == expected
            assert len(sql) == 1 and "pg_locks" in sql[0]
            assert "same_acquisition" not in sql[0]
        return
    if boundary in ("B sample", "B now"):
        readings = iter([value] if boundary == "B sample" else [100.0, value])
        if boundary == "B sample" and expected is None:
            readings = iter((0.0, 0.0))
        monkeypatch.setattr(signed_evidence, "_monotonic", lambda: next(readings))
        observed = await _observe(room, request)
    elif boundary == "B timestamp":
        if value == "infinity":
            await room.write(
                "UPDATE discord_signed_evidence SET scan_started_at='-infinity' WHERE tenant_id=:tenant"
            )
        elif value == "overflow":
            await room.write(
                "UPDATE discord_signed_evidence SET scan_started_at=:when, confirmed_at=:when "
                "WHERE tenant_id=:tenant",
                when=datetime(9999, 12, 31, 23, 59, tzinfo=UTC),
            )
        else:
            read = signed_evidence.read_proof_in

            async def naive(*args, **kwargs):
                actual = await read(*args, **kwargs)
                return replace(actual, checked_at=actual.checked_at.replace(tzinfo=None))

            monkeypatch.setattr(signed_evidence, "read_proof_in", naive)
        observed = await _observe(room, request)
    elif boundary == "A losing deadline":
        monkeypatch.setattr(discord_signed_evidence, "_monotonic", lambda: 100.0)
        async with room.outer(5) as outer:
            actual = await personal_access.confirm_personal_proof_in(
                outer, proof=candidate.proof, identity=pinned_identity
            )
        assert isinstance(actual, tuple)
        observed_window = signed_evidence.finish_evidence_confirmation(
            sampled_at=100.0,
            proof=candidate.proof,
            checked_at=candidate.checked_at,
            valid_until=candidate.valid_until,
            deadline=value,
            confirmation=actual[0],
        )
        assert observed_window == signed_evidence.EvidenceRefused(expected)
        return
    else:
        samples = []
        first = value if boundary == "A before" else 100.0
        later = value if boundary == "A after" else 101.0

        def sample():
            reading = first if not samples else later
            samples.append(reading)
            return reading

        monkeypatch.setattr(signed_evidence, "_monotonic", sample)
        monkeypatch.setattr(
            discord_signed_evidence, "_monotonic", lambda: value if boundary == "A store" else 101.0
        )
        if boundary == "A deadline":
            candidate = replace(candidate, deadline=value)
        async with room.outer(5) as outer:
            with statements(room.sessions.kw["bind"]) as sql:
                observed = await personal_access.confirm_personal_evidence(
                    outer, candidate=candidate
                )
        if boundary == "A after":
            assert len(samples) == 2, "the shared final window must reject this reading"
        if boundary == "A store":
            assert len(samples) == 1, "reject the store sample before another clock read"
        assert any("pg_locks" in line for line in sql) == (
            boundary not in ("A before", "A deadline")
        )
    if expected is None:
        _candidate(observed)
    else:
        assert observed == expected


@pytest.mark.parametrize(
    ("at", "fault"),
    [
        (at, fault)
        for at in ("B begin", "calculate", "digest", "probe", "B close", "owner", "final", "commit")
        for fault in ("cancel", "child", "root", "retired")
    ]
    + [
        ("probe", "snapshot root"),
        ("calculate", "second snapshot"),
        ("closing", "cancel"),
        ("disposal", "cancel"),
        ("disposal", "child"),
    ],
)
async def test_personal_operation_cannot_recover_after_failure_or_retirement(
    certified_room,
    pinned_identity,
    owned_clock,
    monkeypatch,
    at,
    fault,
):
    room, identity = certified_room, pinned_identity
    request = _request(identity)
    _confirmed(await _owned(room, request))
    fired, later = [], []
    actual = []
    locked_read = None
    guard = door_execution._ProtectedTransaction.guard_connections
    cancellation = asyncio.CancelledError()
    engine = room.sessions.kw["bind"].sync_engine
    sql_after_failure = []

    def observe_statement(connection, cursor, statement, params, context, many):
        if fired:
            sql_after_failure.append(statement)

    def capture(transaction):
        guard(transaction)
        actual.append(transaction)

    async def interrupt():
        (transaction,) = actual
        assert not fired
        fired.append(transaction.state)
        if fault == "cancel":
            raise cancellation
        if fault == "root":
            await transaction.original.db.rollback()
            replacement = await transaction.original.db.begin()
            assert replacement is not transaction.original.session_tx
        elif fault == "snapshot root":
            snapshot = transaction.active_snapshot
            assert snapshot is not None
            assert snapshot.db is transaction.inner
            transaction.original.check()
            snapshot.check()
            await snapshot.db.rollback()
            replacement = await snapshot.db.begin()
            connection = await snapshot.db.connection()
            assert replacement is not snapshot.session_tx
            assert snapshot.db.get_transaction() is replacement
            assert connection is snapshot.conn
            assert connection.get_transaction() is not None
            assert connection.get_transaction() is not snapshot.connection_tx
            transaction.original.check()
        elif fault == "retired":
            transaction.state = "retired"
        elif fault == "second snapshot":
            assert transaction.active_snapshot is not None
            assert transaction.snapshot_side.ending is None

            async def second_snapshot():
                async with locked_read.snapshot():
                    pytest.fail("A child entered the active evidence snapshot")

            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                await asyncio.create_task(second_snapshot())
            assert transaction.state == "failed"
            assert transaction.snapshot_side.ending is None
        else:
            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                await asyncio.create_task(locked_read.evidence(request))
        later.append(transaction.state)

    def wrap(patch, module, name, condition=lambda args, kwargs: True):
        original = getattr(module, name)

        async def checked(*args, **kwargs):
            result = await original(*args, **kwargs)
            if actual and not fired and condition(args, kwargs):
                await interrupt()
            return result

        patch.setattr(module, name, checked)

    with monkeypatch.context() as patch, ExitStack() as cleanup:
        event.listen(engine, "after_cursor_execute", observe_statement)
        cleanup.callback(event.remove, engine, "after_cursor_execute", observe_statement)
        patch.setattr(door_execution._ProtectedTransaction, "guard_connections", capture)
        if at == "B begin":
            wrap(patch, door_execution, "_begin", lambda args, kw: "READ ONLY" in args[2])
            snapshot = door_execution._ProtectedTransaction.snapshot

            @asynccontextmanager
            async def checked_snapshot(transaction):
                async with snapshot(transaction) as db:
                    assert not fired, "an interrupted B entry yielded its snapshot"
                    yield db

            patch.setattr(door_execution._ProtectedTransaction, "snapshot", checked_snapshot)
        elif at == "calculate":
            wrap(patch, personal_access, "calculate_place_in")
        elif at == "digest":
            wrap(
                patch,
                asyncio,
                "to_thread",
                lambda args, kw: args[0] is signed_evidence._contents_digest,
            )
        elif at in ("probe", "final"):
            wrap(
                patch,
                AsyncSession,
                "execute",
                lambda args, kw: (
                    args[0] is actual[0].inner
                    and str(args[1])
                    in {
                        "SELECT 1",
                        "SELECT pg_catalog.pg_current_xact_id_if_assigned()::text",
                    }
                    if at == "probe"
                    else "same_acquisition" in str(args[1])
                ),
            )
            if fault == "snapshot root":

                async def no_disposal(*args, **kwargs):
                    pytest.fail("the replaced snapshot reached normal B disposal")

                patch.setattr(door_execution._Attempt, "wait_for_end", no_disposal)
        elif at == "B close":
            wrap(patch, door_execution._Attempt, "wait_for_end")
            _forbid_personal_call(patch, "begin_personal_confirmation")
        elif at == "owner":
            wrap(patch, discord_signed_evidence, "observe_confirmation_owner")
        elif at == "commit" and fault == "child":
            commit = door_execution._ProtectedTransaction.commit
            wrap(patch, AsyncSession, "commit", lambda args, kw: args[0] is actual[0].original.db)

            async def checked_commit(transaction):
                await commit(transaction)
                pytest.fail("the protected commit returned after child misuse")

            patch.setattr(door_execution._ProtectedTransaction, "commit", checked_commit)
        elif at == "commit":
            wrap(patch, door_execution._ProtectedTransaction, "commit")
        elif at == "closing":
            close_session = door_execution._Side.close_session

            async def close_during_disposal(side):
                (transaction,) = actual
                if side.db is transaction.original.db:
                    assert transaction.state == "retired"
                    assert side.sync.disposer is not None
                    assert not side.returned()
                    assert not transaction.attempt.released
                    assert transaction.owner is not None
                    assert transaction.owner is not asyncio.current_task()
                    fired.append(transaction.state)
                    assert transaction.owner.cancel()
                await close_session(side)

            patch.setattr(door_execution._Side, "close_session", close_during_disposal)
        else:
            wrap(patch, door_execution, "_finish")

        async def protected():
            nonlocal locked_read
            async with _locked(room, identity) as locked_read:
                await locked_read.lock_identity(identity)
                try:
                    result = await locked_read.evidence(request)
                except BaseException:
                    if fired and fault == "retired":
                        assert actual[0].state == "retired"
                    if fired and at == "final" and fault == "root":
                        assert actual[0].state == "failed"
                    raise
                if at == "final":
                    pytest.fail("evidence returned after interrupted final confirmation")
                _confirmed(result)

        if at == "closing":
            owner = asyncio.create_task(protected())
            with pytest.raises(asyncio.CancelledError):
                await owner
            assert owner.cancelled()
            assert fired == ["retired"]
            (transaction,) = actual
            assert transaction.attempt.released
            assert len(transaction.attempt.sides) == 2
            assert all(side.returned() for side in transaction.attempt.sides)
        elif fault == "cancel":
            with pytest.raises(asyncio.CancelledError) as caught:
                await protected()
            assert caught.value is cancellation
        elif at == "disposal":
            await protected()
            assert later == ["retired"]
        else:
            with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
                await protected()
            if fault == "child":
                assert later == ["failed"]
            elif fault == "retired":
                assert later == ["retired"]

    assert len(fired) == 1
    assert sql_after_failure == [], "an interrupted operation cannot issue another statement"
    assert actual[0].state == "retired"
    assert room.sessions.kw["bind"].pool.checkedout() == 1, "only the fixture gateway remains"
    _confirmed(await _owned(room, request))


@pytest.mark.parametrize("mode", ["normal", "throw", "during", "enter", "during-enter"])
async def test_personal_foreign_exit_cannot_accept_evidence(
    certified_room, pinned_identity, owned_clock, monkeypatch, mode
):
    room, identity = certified_room, pinned_identity
    request = _request(identity)
    manager = locked_personal_read(
        room.sessions,
        tenant_id=identity.tenant_id,
        account_id=identity.account_id,
        principal_id=identity.principal_id,
        platform_user_id=identity.platform_user_id,
        deadline=asyncio.get_running_loop().time() + 3,
    )
    owner = asyncio.current_task()
    finishes = []
    finish = door_execution._finish
    commit = door_execution._ProtectedTransaction.commit
    attempts = []

    async def record_finish(*args, **kwargs):
        finishes.append(asyncio.current_task())
        await finish(*args, **kwargs)

    async def child():
        attempts.append(mode)
        try:
            if mode in {"enter", "during-enter"}:
                await manager.__aenter__()
            elif mode == "throw":
                await manager.__aexit__(ValueError, ValueError("child"), None)
            else:
                await manager.__aexit__(None, None, None)
        except door_execution.ExecutionRefused as error:
            return error.reason
        except (AttributeError, RuntimeError) as error:
            return type(error).__name__
        return None

    async def checked_commit(tx):
        assert mode in {"during", "during-enter"}
        assert await asyncio.create_task(child()) == "invalid"
        assert tx.state == "failed"
        await commit(tx)
        pytest.fail("The poisoned commit returned")

    with monkeypatch.context() as patch:
        patch.setattr(door_execution, "_finish", record_finish)
        patch.setattr(door_execution._ProtectedTransaction, "commit", checked_commit)
        reached_exit = False
        with pytest.raises(door_execution.ExecutionRefused, match="^invalid$"):
            async with manager as locked:
                await locked.lock_identity(identity)
                _confirmed(await locked.evidence(request))
                assert owned_clock == ["A", "B"]
                if mode not in {"during", "during-enter"}:
                    reason = await asyncio.create_task(child())
                    assert finishes == []
                    assert reason == "invalid"
                    assert room.sessions.kw["bind"].pool.checkedout() == 3
                reached_exit = True
        assert reached_exit
        assert attempts == [mode]
        assert finishes == [owner]
    assert room.sessions.kw["bind"].pool.checkedout() == 1
    _confirmed(await _owned(room, request))


@pytest.mark.parametrize(
    "change",
    [
        "during B",
        "after owner",
        "deny after owner",
        "before commit",
        "no agents after owner",
        "no agents before commit",
        "malformed before commit",
        "during commit",
        "after cleanup",
        "evidence before commit",
        "evidence after cleanup",
        "outer before commit",
        "caller error",
        "cancel",
        "pending and unattached",
        "expired and mirror",
        "pending and mirror",
    ],
)
async def test_personal_result_survives_only_a_complete_current_exit(
    certified_room,
    pinned_identity,
    owned_clock,
    monkeypatch,
    change,
):
    room, identity = certified_room, pinned_identity
    request = _request(identity)
    _confirmed(await _owned(room, request))
    if " and " in change:
        if change == "pending and unattached":
            await _set_spaces(room, {"north": _member(attachments=())})
        else:
            await _change_mirror(room)
        if change != "expired and mirror":
            await room.write("DELETE FROM discord_signed_evidence WHERE tenant_id=:tenant")
            expected = "synchronizing" if change == "pending and unattached" else "invalid"
            assert await _owned(room, request) == expected
        else:
            assert await _observe(room, request, seconds=22) == "unavailable"
        return

    now = asyncio.get_running_loop().time()
    outer_deadline = now + (30 if change.startswith("evidence ") else 3)
    monkeypatch.setattr(signed_evidence, "_monotonic", lambda: now)
    monkeypatch.setattr(discord_signed_evidence, "_monotonic", lambda: now)
    original_commit = door_execution._ProtectedTransaction.commit
    committed = []
    evidence_deadline = None
    caller_error = RuntimeError("caller failure")
    seen = []

    async def commit(transaction):
        assert change not in ("evidence before commit", "outer before commit"), "expired commit"
        committed.append(True)
        await original_commit(transaction)
        if change == "during commit":
            request.settings.tool_safety.effects["tools/summary"] = "write"

    monkeypatch.setattr(door_execution._ProtectedTransaction, "commit", commit)
    if change in ("after cleanup", "evidence after cleanup"):
        real_finish = door_execution._finish

        async def finish(*args, **kwargs):
            nonlocal now
            await real_finish(*args, **kwargs)
            if change == "after cleanup":
                request.settings.mcp.public_url = None
            else:
                now = evidence_deadline

        monkeypatch.setattr(door_execution, "_finish", finish)
    if change == "during B":
        real_tools = personal_access.personal_tools_in

        async def tools(session, **kwargs):
            request.settings.tool_safety.effects["tools/summary"] = "write"
            seen.append(kwargs["safety"].effects.copy())
            return await real_tools(session, **kwargs)

        monkeypatch.setattr(personal_access, "personal_tools_in", tools)
    early = {
        "during B": "unavailable",
        "after owner": "unavailable",
        "deny after owner": "unavailable",
        "no agents after owner": "connection",
    }
    if change in ("after owner", "deny after owner", "no agents after owner", "cancel"):
        real_owner = discord_signed_evidence.observe_confirmation_owner

        async def owner(*args, **kwargs):
            result = await real_owner(*args, **kwargs)
            assert result.mode_ok and result.locks_held
            if change == "cancel":
                raise asyncio.CancelledError
            if change == "no agents after owner":
                request.settings.mcp_identity = _settings_without_agents().mcp_identity
            elif change == "deny after owner":
                safety = request.settings.tool_safety
                request.settings.tool_safety = safety.model_copy(
                    update={"denied": ("another-server",)}
                )
            else:
                request.settings.tool_safety.effects["tools/summary"] = "write"
            return result

        monkeypatch.setattr(discord_signed_evidence, "observe_confirmation_owner", owner)

    async def attempt():
        nonlocal now, evidence_deadline
        async with _locked(room, identity, deadline=outer_deadline) as locked:
            await locked.lock_identity(identity)
            result = await locked.evidence(request)
            if change in early:
                assert result == early[change]
                return
            evidence_deadline = _confirmed(result).deadline
            if change.startswith("evidence "):
                assert now < evidence_deadline < outer_deadline
            if change == "before commit":
                request.settings.mcp.public_url = None
            if change == "no agents before commit":
                request.settings.mcp_identity = _settings_without_agents().mcp_identity
            if change == "malformed before commit":
                (declaration,) = request.settings.mcp_identity.doors
                object.__setattr__(declaration, "agents", ("",))
            if change == "evidence before commit":
                now = evidence_deadline
            if change == "outer before commit":
                assert now < outer_deadline < evidence_deadline
                now = outer_deadline
            if change == "caller error":
                raise caller_error

    if change == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await attempt()
    elif change == "caller error":
        with pytest.raises(RuntimeError) as raised:
            await attempt()
        assert raised.value is caller_error
    elif change in early:
        await attempt()
        if change == "during B":
            assert seen == [{}]
    else:
        with pytest.raises(door_execution.ExecutionRefused) as refused:
            await attempt()
        expected = "invalid" if change == "malformed before commit" else "unavailable"
        assert refused.value.reason == expected
        assert bool(committed) == (
            change in ("during commit", "after cleanup", "evidence after cleanup")
        )
