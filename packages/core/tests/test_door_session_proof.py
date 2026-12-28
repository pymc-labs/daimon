"""Read admission and tool listing through the ordinary session credential."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from daimon.core._models import MuxOperation
from daimon.core.config import Settings
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_selection import (
    PERSONAL_GOOGLE_READS,
    PERSONAL_GOOGLE_TOOLS,
    listed_session_tools,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.stores import mux_state
from daimon.core.turn_hold import TurnHold
from sqlalchemy import event, update

from .conftest import origin_clock as origin_clock
from .test_door_decision import (
    AGENT_PATH,
    _at,
    _dispatch,
    _document_bytes,
    _open_north,
    _refused,
)
from .test_door_decision import api as api
from .test_door_decision import read_setup as read_setup
from .test_signed_evidence import GENERAL, _set_spaces, _set_tool
from .test_signed_evidence import certified_room as certified_room
from .test_signed_evidence import sessions as sessions


def _use(setup, **changes):
    setup.request["token"] = replace(setup.request["token"], **changes)


async def test_a_read_requires_the_recorded_vault(api, read_setup):
    setup = read_setup
    assert (await _dispatch(setup, api)).document_bytes == _document_bytes(setup)
    setup.effective["vault_ids"] = ["other"]
    setup.queue()
    await _refused(setup, api, "changed")


async def _stop(setup):
    scope = resource_scope(
        tenant_id=str(setup.room.tenant_id), account_id=str(setup.room.caller.person)
    )
    key = "turn-1:cancel:0"
    async with setup.sessions.begin() as db:
        operation = await mux_state.begin_operation(
            db,
            scope,
            key=key,
            request_digest="item-a",
            operation_id="item-b",
            now=setup.clock.now(),
            slot=setup.lease.slot,
        )
        record = operation.record.model_dump(mode="json")
        record["operation"]["status"] = "failed"
        await db.execute(
            update(MuxOperation)
            .where(MuxOperation.key == key)
            .values(record=record, status="failed")
        )


async def _hold_session(setup):
    data = setup.snapshot.model_dump(mode="json") | {"mcp_hold": "held"}
    await setup.change_mapping(effective_config=data)


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("no-stamp", "invocation"),
        ("not-a-mention", "invocation"),
        ("turn-over", "invocation"),
        ("stopped", "cancelled"),
        ("lease-lost", "changed"),
        ("held-session", "access"),
        ("write", "access"),
        ("unknown-tool", "access"),
    ],
)
@pytest.mark.parametrize("read_setup", [False], indirect=True, ids=["with-a-write"])
async def test_the_session_refuses_before_the_provider(api, read_setup, case, reason):
    setup = read_setup
    changes = {}
    if case == "no-stamp":
        await setup.change_origin(lease_holder=None, lease_fence=None)
    elif case == "not-a-mention":
        await setup.change_origin(direct_mention_message_id=None)
    elif case == "turn-over":
        await setup.change_origin(chat_session_id=None, lease_holder=None, lease_fence=None)
    elif case == "stopped":
        await _stop(setup)
    elif case == "lease-lost":
        await setup.change_origin(lease_fence=2)
    elif case == "held-session":
        await _hold_session(setup)
    else:
        (declaration,) = setup.request["settings"].mcp_identity.doors
        (write,) = [name for name, kind in declaration.door.tools if kind == "write"]
        changes["tool_name"] = {"write": write, "unknown-tool": "unlisted"}[case]
    await _refused(setup, api, reason, **changes)
    assert not setup.script.requests
    assert setup.discord.bot_reads == 0


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"grant": str(uuid4())}, "invocation"),
        ({"account_id": uuid4()}, "invocation"),
        ({"agent_id": uuid4()}, "changed"),
        ({"hold": TurnHold("discord", GENERAL, client=False)}, "access"),
    ],
    ids=["another-session", "another-person", "another-agent", "held"],
)
async def test_a_credential_that_is_not_this_turns_own_is_refused(api, read_setup, changes, reason):
    _use(read_setup, **changes)
    await _refused(read_setup, api, reason)
    assert not read_setup.script.requests


async def test_an_undeclared_workspace_is_refused(api, read_setup):
    setup = read_setup
    declared = setup.request["settings"]
    (server,) = declared.mcp_identity.doors
    server = server.model_copy(update={"workspaces": frozenset({"discord:1"})})
    settings = Settings.model_validate(
        declared.model_dump() | {"mcp_identity": {"servers": [server.model_dump()]}}
    )
    (registration,) = eligible_door_registrations(settings)
    await _refused(setup, api, "access", settings=settings, registration=registration)
    assert not setup.script.requests


@pytest.mark.parametrize("change", ["revoked", "deleted", "renewed", "moved"])
async def test_a_credential_withdrawn_during_the_read_is_refused(api, read_setup, change):
    setup = read_setup

    async def withdraw(request):
        if request.url.path == AGENT_PATH:
            values = {
                "revoked": {"revoked_at": _at(3)},
                "deleted": {"jti": uuid4()},
                "renewed": {"renewal_root": uuid4()},
                "moved": {"agent_id": str(uuid4())},
            }[change]
            await setup.change_token(**values)

    setup.interleave = withdraw
    setup.queue()
    await _refused(setup, api, "access")


async def test_a_read_ends_with_the_credential(api, read_setup, monkeypatch):
    setup = read_setup
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: 100.0)
    _use(setup, expires_at=_at(7))
    assert (await _dispatch(setup, api)).deadline == 104.0
    for expires_at in (_at(3), setup.issued.facts.expires_at + timedelta(seconds=1)):
        _use(setup, expires_at=expires_at)
        setup.queue()
        await _refused(setup, api, "access")


@pytest.mark.parametrize(
    ("stored_kind", "claim", "private"),
    [
        (None, "private", True),
        (None, None, False),
        ("room", "private", False),
        ("private", "room", True),
        ("replacement", "room", True),
    ],
)
async def test_a_tool_list_uses_the_stored_thread_or_precreate_claim(
    read_setup, stored_kind, claim, private
):
    setup = read_setup
    await _open_north(setup, {"integrations": ["google"]})
    personal = sorted(PERSONAL_GOOGLE_TOOLS - {"google_mail_draft"})
    declaration = setup.request["settings"].mcp_identity.doors[0]
    declaration = declaration.model_copy(
        update={
            "door": declaration.door.model_copy(
                update={
                    "tools": (
                        ("read", "read"),
                        ("write", "write"),
                        ("google_mail_draft", "write"),
                        *((name, "read") for name in personal),
                    )
                }
            )
        }
    )
    credential = replace(setup.request["token"], session_kind=claim)
    if stored_kind is None:
        credential = replace(credential, grant=str(uuid4()))
    elif stored_kind == "private":
        await setup.change_mapping(thread_id="dm:one-person")
    elif stored_kind == "replacement":
        from daimon.testing.builders import new_thread_session

        async with setup.sessions.begin() as writer:
            await new_thread_session(
                writer,
                tenant_id=setup.mapping.tenant_id,
                account_id=setup.mapping.account_id,
                thread_id="dm:newest",
                ma_session_id="session_newest",
                effective_config=setup.snapshot,
                created_at=setup.mapping.created_at + timedelta(seconds=1),
            )
    expected = ("read", *personal, "google_mail_draft") if private else ("read",)
    assert (
        await listed_session_tools(
            setup.sessions,
            settings=setup.request["settings"],
            declaration=declaration,
            credential=credential,
            registration=setup.request["registration"],
            policy=setup.request["settings"].tool_safety,
            clock=setup.clock.now,
        )
        == expected
    )
    await setup.change_origin(direct_mention_message_id=None, expires_at=_at(2))
    assert (
        await listed_session_tools(
            setup.sessions,
            settings=setup.request["settings"],
            declaration=declaration,
            credential=credential,
            registration=setup.request["registration"],
            policy=setup.request["settings"].tool_safety,
            clock=setup.clock.now,
        )
        == expected
    )
    assert not setup.script.requests and setup.discord.bot_reads == 0


@pytest.mark.parametrize("proven", [True, False], ids=["proven", "list not noted"])
@pytest.mark.parametrize(
    "started_private", [True, False, None], ids=["private claim", "shared claim", "no claim"]
)
@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
async def test_a_private_job_is_listed_the_personal_reads_only_with_its_proof(
    read_setup, proven, started_private
):
    from daimon.core.private_job import tools_digest

    from .test_door_decision import changed_declaration
    from .test_door_routine import start_fire

    setup = read_setup
    tools = [["read", "read"], ["revise", "write"]]
    tools += [[t, "read"] for t in sorted(PERSONAL_GOOGLE_READS | {"google_file_facts"})]
    tools += [["google_mail_draft", "write"]]
    settings = changed_declaration(setup.request["settings"], door={"tools": tools})
    _, credential = await start_fire(
        setup, digest=tools_digest(settings) if proven else None, now=datetime.now(UTC)
    )
    credential = replace(credential, routine_started_private=started_private)
    listed = await listed_session_tools(
        setup.sessions,
        settings=settings,
        declaration=settings.mcp_identity.doors[0],
        credential=credential,
        registration=eligible_door_registrations(settings)[0],
        policy=settings.tool_safety,
        clock=setup.clock.now,
    )
    assert listed == (
        "read",
        *(sorted(PERSONAL_GOOGLE_READS) if proven and started_private is True else ()),
    )


@pytest.mark.parametrize("read_setup", ["private"], indirect=True)
@pytest.mark.parametrize(
    "place", ["member", "unreadable", "stale", "non-member", "agent-deny", "old-agent"]
)
async def test_a_private_chat_lists_its_draft_its_file_edits_and_its_asked_writes(
    read_setup, place
):
    from .test_door_decision import changed_declaration
    from .test_door_selection import REVISE

    setup = read_setup
    door = {
        "tools": [
            ["read", "read"],
            ["google_mail_draft", "write"],
            ["revise", "write"],
            ["doc_edit", "file_edit"],
        ],
        "cards": {"revise": REVISE | {"private": True}},
        "from_apps": {"doc_edit": "file", "google_mail_draft": "chat_only", "revise": "chat_only"},
        "personal_claims": True,
    }
    settings = changed_declaration(setup.request["settings"], door=door)

    (registration,) = eligible_door_registrations(settings)
    await _open_north(setup, {"integrations": ["google"]})
    if place == "non-member":
        await _set_spaces(
            setup.room, {"north": {"member_roles": ["9876"], "mcp_servers": {"tools": {}}}}
        )
    elif place == "stale":
        from daimon.core.stores.spaces import named_space_id

        await _set_tool(
            setup.room,
            "tools/*",
            "deny",
            space=named_space_id(setup.room.tenant_id, "north"),
            url=registration.local_url,
        )
    elif place == "old-agent":
        _use(setup, agent_id=uuid4())
    elif place == "agent-deny":
        for name in ("google_mail_draft", "doc_edit", "revise"):
            await _set_tool(
                setup.room,
                f"tools/{name}",
                "deny",
                agent=setup.mapping.ma_agent_id,
                url=registration.local_url,
            )

    def refuse_place_read(_conn, _cursor, statement, _params, _context, _executemany):
        if statement.startswith("SET LOCAL statement_timeout"):
            raise ConnectionError("The database could not read the place")

    engine = setup.engine.sync_engine
    if place == "unreadable":
        event.listen(engine, "before_cursor_execute", refuse_place_read)
    try:
        tools = await listed_session_tools(
            setup.sessions,
            settings=settings,
            declaration=settings.mcp_identity.doors[0],
            credential=setup.request["token"],
            registration=registration,
            policy=settings.tool_safety,
            clock=lambda: (
                setup.clock.now() + (timedelta(days=1) if place == "stale" else timedelta())
            ),
        )
    finally:
        if place == "unreadable":
            event.remove(engine, "before_cursor_execute", refuse_place_read)
    assert tools == (
        ("read", "google_mail_draft", "doc_edit", "revise")
        if place == "member"
        else ("read", "google_mail_draft", "doc_edit")
        if place == "stale"
        else ("read",)
    )


@pytest.mark.parametrize("read_setup", [True], indirect=True)
@pytest.mark.parametrize(
    "case",
    [
        "room",
        "guest",
        "unpinned",
        "held",
        "routine",
        "observer",
        "denied",
        "old_session",
        "removed-write",
    ],
)
async def test_a_room_catalogue_only_lists_installed_public_writes(read_setup, case):
    from daimon.core.tool_safety import ToolSafetyPolicy

    from .test_door_issue import _GUEST_ROLE, _place_write_room, build_issuer
    from .test_door_room import _guest_view

    if case in ("guest", "unpinned"):
        await _place_write_room(read_setup, pinned=case == "guest")
    if case == "guest":
        room = _guest_view(read_setup.room, role=_GUEST_ROLE)
        await room.publish(room.raw, room.rows)
    issuer = await build_issuer(read_setup)
    credential = issuer["credential"]
    if case == "held":
        credential = replace(credential, hold=TurnHold("discord", GENERAL, client=False))
    elif case == "routine":
        credential = replace(credential, routine_execution=(uuid4(), uuid4()))
    elif case == "observer":
        await read_setup.change_origin(direct_mention_message_id=None, human_invocation=False)
    if case != "old_session":
        (slot,) = read_setup.snapshot.declared_receivers
        snapshot = read_setup.snapshot.model_copy(
            update={"declared_receivers": (slot.model_copy(update={"writes": ("revise",)}),)}
        )
        await read_setup.change_mapping(effective_config=snapshot.model_dump(mode="json"))
    settings = issuer["settings"]
    if case == "removed-write":
        from .test_door_decision import changed_declaration

        settings = changed_declaration(
            settings, door={"tools": [["read", "read"], ["summary", "read"]]}
        )
    (declaration,) = settings.mcp_identity.doors
    policy = (
        ToolSafetyPolicy(denied=("tools/revise",)) if case == "denied" else settings.tool_safety
    )
    tools = await listed_session_tools(
        read_setup.sessions,
        settings=settings,
        declaration=declaration,
        credential=credential,
        registration=eligible_door_registrations(settings)[0],
        policy=policy,
        clock=read_setup.clock.now,
    )
    assert tools == (
        ("read", "summary", "revise") if case in ("room", "unpinned") else ("read", "summary")
    )
