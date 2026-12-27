"""Receiver selection uses explicit registrations and positive evidence."""

from __future__ import annotations

import uuid
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core._models import ConnectorToken
from daimon.core.call_place import CallPlace
from daimon.core.config import Settings
from daimon.core.door_registration import DoorRegistration, eligible_door_registrations
from daimon.core.door_selection import (
    PERSONAL_GOOGLE_TOOLS,
    declared_door_choice,
    write_may_be_asked,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import (
    connector_tokens,
    credential_requests,
    mcp_oauth_flows,
)
from daimon.core.stores.spaces import named_space_id, put_named_spaces
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
)
from daimon.testing.ma_models import ma_agent
from daimon.testing.stored_rows import mark_flow_completed, upsert_credential
from sqlalchemy import update

NOW = datetime(2026, 12, 19, tzinfo=UTC)
REVISE: dict[str, object] = {
    "question": "Revise this record?",
    "button": "Revise",
    "done": "Record updated.",
    "private": False,
    "fields": [["name", "Name"]],
}
TENANT, ACCOUNT, AGENT = (uuid.UUID(int=index) for index in (1, 2, 3))
CALLER = CallPlace(
    TENANT,
    "turn",
    "discord",
    "channel",
    ACCOUNT,
    "100",
    "200",
    "300",
    public_thread=True,
    attended=True,
)
REGISTRATION = DoorRegistration(
    "reports",
    "example",
    "https://host.example/mcp-identity/reports",
    "https://service.example/mcp",
)
SERVER = {"type": "url", "name": "reports", "url": "https://host.example/mcp-identity/reports"}
ORDINARY_SERVER = {"type": "url", "name": "other", "url": "https://service.example/other"}
TOOLSET = {
    "type": "mcp_toolset",
    "mcp_server_name": "reports",
    "default_config": {"enabled": False, "permission_policy": {"type": "always_ask"}},
    "configs": [{"name": "summary", "enabled": True, "permission_policy": {"type": "always_ask"}}],
}


def _settings(*, ordinary_collision: bool = False, reports=None, additional=()) -> Settings:
    servers = [
        {
            "name": "reports",
            "url": "https://service.example/mcp",
            "issuer": "example",
            "audience": "reports",
            "agents": ["reader"],
            "workspaces": ["discord:400"],
            "channel_scoped": False,
            "door": {"tools": [["summary", "read"]]},
            **(reports or {}),
        },
        *additional,
    ]
    if ordinary_collision:
        servers.append(
            {
                "name": "other",
                "url": "https://service.example/mcp",
                "issuer": "example",
                "audience": "other",
            }
        )
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp": {"public_url": "https://host.example/mcp"},
            "mcp_identity": {"servers": servers},
        }
    )


def _unexpected_io(*args, **kwargs):
    pytest.fail("unusable evidence must be refused before I/O")


def test_selection_requires_explicit_current_registrations() -> None:
    from daimon.core.door_selection import door_declaration

    settings = _settings()
    (current,) = eligible_door_registrations(settings)
    assert door_declaration(settings, current) == settings.mcp_identity.doors[0], (
        "the exact current registration joins the declaration"
    )
    for change in (
        {"digest": "stale"},
        {"local_url": "https://host.example/other"},
        {"upstream_url": "https://service.example/other"},
    ):
        assert door_declaration(settings, replace(current, **change)) is None, change
    assert door_declaration(_settings(ordinary_collision=True), current) is None, (
        "an ordinary static address reserves the endpoint even without an explicit request"
    )


@pytest.mark.parametrize(
    ("agent_id", "saved_provider", "caller_provider", "allowed"),
    [
        ("dm_agent_reader", "openai", "openai", True),
        ("dm_agent_reader", "gemini", "gemini", True),
        ("dm_agent_reader", "openai", "anthropic", False),
        ("dm_agent_reader", "anthropic", "gemini", False),
        ("sh_agent_reader", "selfhosted", "selfhosted", True),
        ("sh_agent_reader", "selfhosted", "openai", True),
        ("dm_agent_reader", "openai", "selfhosted", True),
        ("sh_agent_reader", "selfhosted", "anthropic", False),
        ("sh_agent_reader", "openai", "gemini", False),
        ("dm_agent_reader", "selfhosted", "selfhosted", False),
    ],
)
def test_receiver_record_kind_requires_the_callers_provider(
    agent_id, saved_provider, caller_provider, allowed
) -> None:
    from daimon.core.door_selection import eligible_agent_doors, saved_agent_matches

    saved = ma_agent(id=agent_id, tenant_id=TENANT, name="reader")
    saved = saved.model_copy(
        update={"model": saved.model.model_copy(update={"provider": saved_provider})}
    )
    for agent, expected in (
        (saved, allowed),
        (saved.model_copy(update={"archived_at": NOW}), False),
    ):
        assert bool(eligible_agent_doors(_settings(), agent, provider=caller_provider)) is expected
        assert (
            saved_agent_matches(
                agent,
                tenant_id=TENANT,
                ma_agent_id=agent_id,
                agent_name="reader",
                provider=caller_provider,
            )
            is expected
        )


@pytest.mark.parametrize(
    ("where", "address"),
    [
        ("saved", "https://service.example/mcp"),
        ("effective", "https://SERVICE.example:443/a/../mcp/"),
        ("effective", "https://host.example/mcp-identity/reports"),
        ("connected", "invalid address"),
        ("connected", "https://service.example/mcp"),
        ("saved-toolset", None),
        ("effective-toolset", None),
        ("ordinary", "https://service.example/other"),
    ],
)
def test_names_and_both_addresses_must_be_proved_distinct(where, address) -> None:
    from daimon.core.door_selection import DoorConnections, door_conflicts

    saved = ma_agent(
        name="reader",
        tenant_id=TENANT,
        mcp_servers=[{**SERVER, "name": "elsewhere", "url": address}] if where == "saved" else [],
        tools=[{**TOOLSET, "configs": []}] if where == "saved-toolset" else [],
    )
    effective = ma_agent(
        mcp_servers=[{**SERVER, "name": "elsewhere", "url": address}]
        if where in {"effective", "ordinary"}
        else [],
        tools=[{**TOOLSET, "configs": []}] if where == "effective-toolset" else [],
    )
    assert door_conflicts(
        REGISTRATION,
        saved=saved,
        servers=effective.mcp_servers,
        tools=effective.tools,
        connections=DoorConnections(
            frozenset(), frozenset({address} if where == "connected" else ())
        ),
    ) is (where != "ordinary")


@pytest.mark.parametrize("endpoint", ["upstream", "local"])
async def test_selection_checks_applicable_database_connections(
    db_session, committing_sessionmaker, endpoint
) -> None:
    from daimon.core.door_selection import DoorChoice, door_connections, door_pair

    labels = (
        "revision",
        "reports",
        "pending",
        "personal",
        "personal-room",
        "shared",
        "shared-room",
        "other-person",
        "other-agent",
    )
    settings = _settings(
        reports={"url": "https://service.example/reports"},
        additional=(
            *(
                _second_receiver(name=name, audience=name, url=f"https://service.example/{name}")
                for name in labels
                if name != "reports"
            ),
            _second_receiver(
                name="sign-in", audience="sign-in", url="https://service.example/sign-in/reports"
            ),
        ),
    )
    choices = tuple(
        DoorChoice(registration, ("summary",))
        for registration in eligible_door_registrations(settings)
    )
    agent_id = derive_agent_uuid(tenant_id=TENANT, ma_agent_id="ag_test")
    registrations = {choice.registration.name: choice.registration for choice in choices}

    def connection_url(name):
        registration = registrations[name]
        if endpoint == "local":
            return registration.for_session(str(settings.mcp.public_url)).local_url
        return registration.upstream_url

    tenant = await make_tenant(db_session, workspace_id="400", id=TENANT)
    account = await make_account(db_session, tenant=tenant, id=ACCOUNT)
    await make_platform_principal(
        db_session, platform="discord", external_id="100", tenant=tenant, account=account
    )
    other = await make_account(db_session, tenant=tenant, id=uuid.UUID(int=4))
    other_agent = uuid.UUID(int=5)
    await put_named_spaces(db_session, tenant_id=TENANT, rooms={"room": ()})
    room_id = named_space_id(TENANT, "room")
    await upsert_credential(
        db_session,
        tenant_id=TENANT,
        agent_id=agent_id,
        mcp_server_url=connection_url("revision"),
        encrypted_token=b"example",
    )
    for index, (name, account, agent, completed) in enumerate(
        (
            ("reports", ACCOUNT, agent_id, True),
            ("pending", ACCOUNT, agent_id, False),
            ("other-person", other.id, agent_id, True),
            ("other-agent", ACCOUNT, other_agent, True),
        ),
        start=10,
    ):
        url = f"https://service.example/sign-in/{name}"
        await credential_requests.create_credential_request(
            db_session,
            token=name,
            kind="mcp_oauth",
            tenant_id=TENANT,
            agent_id=agent,
            account_id=account,
            target=name,
            mcp_server_url=url,
            requester_platform_user_id="100",
            channel_id="200",
            expires_at=NOW,
            idempotency_key=uuid.UUID(int=index),
            target_ma_agent_id="ag_test",
            target_name="reader",
            requested_work=None,
        )
        await mcp_oauth_flows.create_flow(
            db_session,
            state=name,
            request_token=name,
            tenant_id=TENANT,
            account_id=account,
            agent_id=agent,
            server_name=name,
            mcp_server_url=url,
            redirect_uri="https://host.example",
            code_verifier="example",
            expires_at=NOW,
        )
        if completed:
            await mark_flow_completed(db_session, state=name, now=NOW)
    for name, account, agent, owner in (
        ("personal", ACCOUNT, agent_id, "ma"),
        ("personal-room", ACCOUNT, agent_id, "daimon"),
        ("shared", None, agent_id, "daimon"),
        ("shared-room", None, agent_id, "ma"),
        ("other-person", other.id, agent_id, "daimon"),
        ("other-agent", None, other_agent, "ma"),
    ):
        row = await connector_tokens.upsert_connector_token(
            db_session,
            tenant_id=TENANT,
            account_id=account,
            agent_id=agent,
            server_url=connection_url(name),
            access_token_encrypted=b"example",
            refresh_token_encrypted=None,
            token_endpoint="https://service.example/token",
            client_id="example",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            scope=None,
            resource=None,
            expires_at=NOW - timedelta(days=1),
            refresh_owner=owner,
            now=NOW,
        )
        if name.endswith("-room"):
            await db_session.execute(
                update(ConnectorToken).where(ConnectorToken.id == row.id).values(space_id=room_id)
            )

    from daimon.core.door_comparison import ordinary_connections_clear
    from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent

    await db_session.commit()
    async with committing_sessionmaker() as reader:
        connections = await door_connections(
            reader, tenant_id=TENANT, agent_id=agent_id, account_id=ACCOUNT
        )
    expected_clear = {"pending", "other-person", "other-agent"}
    saved = ma_agent(name="reader", tenant_id=TENANT)
    for choice in choices:
        choice = replace(
            choice, registration=choice.registration.for_session(str(settings.mcp.public_url))
        )
        server, toolset = door_pair(choice)
        effective = ma_session(agent=ma_session_agent(mcp_servers=[server], tools=[toolset]))
        assert ordinary_connections_clear(effective, saved, choice, "summary", connections) is (
            choice.registration.name in expected_clear
        ), choice.registration.name


def test_generated_pair_requires_exact_paused_read() -> None:
    from daimon.core.door_selection import (
        DoorChoice,
        DoorConnections,
        checked_door_arrays,
        door_conflicts,
        door_pair,
        door_pair_present,
    )

    choice = DoorChoice(REGISTRATION, ("summary", "totals"))
    server, toolset = door_pair(DoorChoice(REGISTRATION, ("summary",)))
    assert server.model_dump(exclude_unset=True) == SERVER, "use the raw local address"
    assert toolset.model_dump(exclude_unset=True) == TOOLSET, "only named paused reads are enabled"
    assert door_pair_present(choice, servers=[server], tools=[toolset], tool_name="summary"), (
        "a proved subset can keep the requested read"
    )
    assert not door_pair_present(choice, servers=[server], tools=[toolset], tool_name="totals"), (
        "a removed read cannot reappear"
    )
    for field, value in (
        ("name", "other"),
        ("url", SERVER["url"] + "/"),
        ("type", "other"),
        ("extra", True),
    ):
        assert not door_pair_present(
            choice,
            servers=[{**SERVER, field: value}],
            tools=[toolset],
            tool_name="summary",
        ), field
    for path, value in (
        (("type",), "custom"),
        (("mcp_server_name",), "other"),
        (("default_config", "enabled"), True),
        (("default_config", "enabled"), 0),
        (("default_config", "extra"), True),
        (("default_config", "permission_policy", "type"), "always_allow"),
        (("configs",), []),
        (("configs",), TOOLSET["configs"] * 2),
        (("configs", 0, "name"), "submit"),
        (("configs", 0, "enabled"), False),
        (("configs", 0, "enabled"), "true"),
        (("configs", 0, "extra"), True),
        (("configs", 0, "permission_policy", "type"), "always_allow"),
        (("configs", 0, "permission_policy", "extra"), True),
        (("extra",), True),
    ):
        mutated = deepcopy(TOOLSET)
        child = mutated
        for key in path[:-1]:
            child = child[key]
        child[path[-1]] = value
        assert not door_pair_present(
            choice, servers=[server], tools=[mutated], tool_name="summary"
        ), path
    assert not door_pair_present(
        choice, servers=[server, server], tools=[toolset], tool_name="summary"
    ), "even an identical named competitor makes the pair ambiguous"
    assert not door_pair_present(
        choice, servers=[server], tools=[toolset, toolset], tool_name="summary"
    ), "two matching toolsets are ambiguous"
    assert door_conflicts(
        REGISTRATION,
        saved=ma_agent(mcp_servers=[server], tools=[toolset]),
        servers=(),
        tools=(),
        connections=DoorConnections(frozenset(), frozenset()),
    ), "removing the effective pair still leaves the saved competitor"

    ordinary = {
        "type": "custom",
        "name": "item-a",
        "description": "Read an item",
        "input_schema": {"type": "object", "additionalProperties": False},
    }
    checked_servers, checked_tools = checked_door_arrays(servers=(SERVER,), tools=(ordinary,))
    assert checked_servers[0].model_dump(exclude_unset=True) == SERVER, "retain the raw URL"
    assert checked_tools[0].model_dump(exclude_unset=True) == ordinary, "retain schema options"
    with pytest.raises(ValueError, match="^invalid receiver array evidence$"):
        checked_door_arrays(servers=[{**SERVER, "url": "invalid address"}], tools=[])


def test_installed_choice_returns_only_the_ordered_enabled_reads() -> None:
    from daimon.core import door_selection
    from daimon.core.door_selection import DoorChoice

    settings = _settings(
        reports={
            "door": {
                "tools": [
                    ["summary", "read"],
                    ["submit", "write"],
                    ["totals", "read"],
                    ["detail", "read"],
                ]
            }
        }
    )
    (registration,) = eligible_door_registrations(settings)
    (declaration,) = settings.mcp_identity.doors
    first = deepcopy(TOOLSET["configs"][0])
    last = {**first, "name": "detail"}
    installed = {**TOOLSET, "configs": [first, last]}

    def inspect_pair(
        tool: str, *, servers: object = (SERVER,), tools: object = (installed,)
    ) -> DoorChoice | None:
        checked_servers, checked_tools = door_selection.checked_door_arrays(
            servers=servers, tools=tools
        )
        return door_selection.installed_door_choice(
            registration,
            declaration,
            servers=checked_servers,
            tools=checked_tools,
            tool_name=tool,
        )

    expected = DoorChoice(registration, ("summary", "detail"))
    assert inspect_pair("summary") == expected
    assert inspect_pair("detail") == expected
    assert inspect_pair("totals") is None
    totals = {**TOOLSET, "configs": [{**first, "name": "totals"}]}
    assert inspect_pair("totals", tools=(totals,)) == DoorChoice(registration, ("totals",))
    assert inspect_pair("summary", tools=(totals,)) is None
    assert inspect_pair("submit") is None
    assert inspect_pair("summary", servers=(SERVER, SERVER)) is None
    assert inspect_pair("summary", tools=(installed, installed)) is None
    assert inspect_pair("summary", tools=({**installed, "configs": [last, first]},)) == expected
    with_write = {**installed, "configs": [first, {**last, "name": "submit"}]}
    disabled = {**installed, "configs": [{**first, "enabled": False}, last]}
    assert inspect_pair("summary", tools=(with_write,)) == DoorChoice(registration, ("summary",))
    dead_always_allowed = deepcopy(with_write)
    dead_always_allowed["configs"][1]["permission_policy"]["type"] = "always_allow"
    assert inspect_pair("summary", tools=(dead_always_allowed,)) is None
    assert inspect_pair("summary", tools=(disabled,)) is None


@pytest.mark.parametrize("kind", ["write", "needs_a_person"])
def test_public_write_requires_the_exact_generated_pair(kind):
    from daimon.core.door_selection import (
        checked_door_arrays,
        door_pair,
        door_pair_present,
        installed_door_choice,
    )

    settings = _settings(
        reports={
            "door": {
                "tools": [
                    ["summary", "read"],
                    ["revise", kind],
                    ["submit", "write"],
                    ["hide", "needs_a_person"],
                ],
                "cards": {"revise": REVISE, "hide": REVISE | {"private": True}},
            }
        }
    )
    (registration,) = eligible_door_registrations(settings)
    (declaration,) = settings.mcp_identity.doors
    read = {"name": "summary", "enabled": True, "permission_policy": {"type": "always_ask"}}
    write = {**read, "name": "revise"}
    mixed = {**TOOLSET, "configs": [read, write]}

    def installed(raw, name="revise"):
        servers, tools = checked_door_arrays(servers=[SERVER], tools=[raw])
        return installed_door_choice(
            registration, declaration, servers=servers, tools=tools, tool_name=name
        )

    choice = installed(mixed)
    assert choice is not None, "the current installation contains an explicitly paused write"
    assert choice.reads == ("summary",)
    assert choice.writes == ("revise",)
    hidden = {**write, "name": "hide"}
    assert installed({**mixed, "configs": [read, hidden]}, "hide") is None
    assert installed(mixed, "summary") == choice
    assert installed(TOOLSET) is None
    assert installed(mixed, "submit") is None
    assert installed({**mixed, "configs": [write, read]}) == choice
    assert installed({**mixed, "configs": [read, {**write, "enabled": False}]}) is None
    allowed = {**write, "permission_policy": {"type": "always_allow"}}
    assert installed({**mixed, "configs": [read, allowed]}) is None
    assert installed({**mixed, "configs": [read, {**write, "name": "submit"}]}) is None
    assert installed({**mixed, "configs": [read, {**write, "extra": True}]}) is None
    enabled = {"enabled": True, "permission_policy": {"type": "always_ask"}}
    assert installed({**mixed, "default_config": enabled}) is None

    only = installed({**mixed, "configs": [write]})
    assert only is not None and only.reads == () and only.writes == ("revise",)
    server, toolset = door_pair(only)
    assert door_pair_present(only, servers=[server], tools=[toolset], tool_name="revise")
    assert not door_pair_present(only, servers=[server], tools=[toolset], tool_name="summary")


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({}, True),
        ({"kind": "needs_a_person"}, True),
        ({"rule": "ask"}, True),
        ({"rule": "allow"}, True),
        ({"effects": {"reports": "read"}, "unattended_writes": ("*",)}, True),
        ({"rule": "deny"}, False),
        ({"denied": ("reports/revise",)}, False),
        ({"private": True}, False),
        ({"tool": "submit"}, False),
        ({"tool": "summary"}, False),
        ({"tool": "undeclared"}, False),
        ({"scoped": True}, False),
        ({"held": "200"}, False),
        ({"attended": False}, False),
        ({"dm": True}, True),
        ({"dm": True, "private": True}, True),
        ({"dm": True, "private": True, "rule": "deny"}, False),
        ({"dm": True, "private": True, "held": "200"}, False),
        ({"dm": True, "private": True, "attended": False}, False),
        ({"dm": True, "private": True, "routine_id": AGENT}, False),
        ({"dm": True, "private": True, "entry": "routine"}, False),
        ({"dm": True, "private": True, "platform": "slack"}, False),
        ({"dm": True, "private": True, "thread_id": "another-chat"}, False),
    ],
)
@pytest.mark.parametrize("enabled", [False, True], ids=["safety-off", "safety-on"])
def test_a_write_may_only_ever_be_asked(change, expected, enabled) -> None:
    from daimon.core.place_decision import Restriction

    tools = [["summary", "read"], ["revise", change.get("kind", "write")], ["submit", "write"]]
    cards = {"revise": REVISE | {"private": change.get("private", False)}}
    settings = _settings(
        reports={
            "door": {"tools": tools, "cards": cards},
            "channel_scoped": change.get("scoped", False),
        }
    )
    (declaration,) = settings.mcp_identity.doors
    place = {}
    if change.get("dm"):
        place = {"kind": "dm", "room_id": None, "thread_id": "dm:private", "public_thread": False}
    place.update(
        (key, change[key])
        for key in ("held", "attended", "routine_id", "entry", "platform", "thread_id")
        if key in change
    )
    caller = replace(CALLER, **place)
    options = {k: v for k, v in change.items() if k in ("effects", "denied", "unattended_writes")}
    tool = change.get("tool", "revise")
    rule = change.get("rule")
    assert (
        write_may_be_asked(
            declaration,
            caller=caller,
            tool=tool,
            policy=ToolSafetyPolicy(enabled=enabled, **options),
            restrictions=(Restriction(f"reports/{tool}", rule, "chat"),) if rule else (),
        )
        is expected
    )


@pytest.mark.parametrize("tool", sorted(PERSONAL_GOOGLE_TOOLS - {"google_mail_draft"}))
def test_a_room_never_gets_a_personal_google_write(tool) -> None:
    """Even when the server's entry says anyone may read its card."""
    settings = _settings(
        reports={
            "door": {"tools": [["summary", "read"], [tool, "write"]], "cards": {tool: REVISE}},
            "channel_scoped": False,
        }
    )
    (declaration,), (registration,) = (
        settings.mcp_identity.doors,
        eligible_door_registrations(settings),
    )
    dm = {"kind": "dm", "room_id": None, "thread_id": "dm:private", "public_thread": False}
    for caller, private in ((CALLER, False), (replace(CALLER, **dm), True)):
        assert (
            tool in declared_door_choice(registration, declaration, private=private).writes
        ) is private
        assert (
            write_may_be_asked(
                declaration,
                caller=caller,
                tool=tool,
                policy=ToolSafetyPolicy(enabled=True),
                restrictions=(),
            )
            is private
        )


def test_spaces_off_is_not_receiver_placement() -> None:
    from daimon.core.door_selection import door_space_allows
    from daimon.core.place_decision import Off, Operation

    operation = Operation("ag_reader", "reports", REGISTRATION.local_url, "summary")
    decision = Off(CALLER, operation)
    assert door_space_allows(decision, "reports") is False


def _second_receiver(**changes):
    return {
        "name": "totals",
        "url": "https://service.example/totals",
        "issuer": "example",
        "audience": "totals",
        "agents": ["reader"],
        "workspaces": ["discord:400"],
        "channel_scoped": False,
        "door": {"tools": [["summary", "read"]]},
        **changes,
    }


@pytest.mark.parametrize("enabled", [True, False])
@pytest.mark.parametrize(
    ("denied", "effects", "expected"),
    [
        ((), {}, True),
        (("reports/spend_report",), {}, False),
        (("reports",), {}, False),
        ((), {"reports": "write"}, False),
        ((), {"reports": "write", "reports/spend_report": "read"}, True),
        ((), {"reports": "read", "reports/spend_report": "write"}, False),
    ],
)
def test_operator_permits_only_a_declared_read_without_an_override(
    enabled, denied, effects, expected
):
    from daimon.core.door_selection import operator_permits_door_read

    settings = _settings(reports={"door": {"tools": [["spend_report", "read"]]}})
    (registration,) = eligible_door_registrations(settings)
    assert (
        operator_permits_door_read(
            ToolSafetyPolicy(enabled=enabled, denied=denied, effects=effects),
            server=registration.name,
            tool="spend_report",
            arguments={"period": "previous"},
        )
        is expected
    )


def test_a_file_tool_is_personal_and_its_facts_are_for_daimon_alone() -> None:
    from daimon.core.config import DoorServer
    from daimon.core.door_registration import DoorRegistration
    from daimon.core.door_selection import declared_door_choice, personal_google, private_writes
    from pydantic import AnyHttpUrl

    server = DoorServer.model_validate(
        {
            "name": "records",
            "url": "https://records.example/mcp",
            "issuer": "daimon",
            "audience": "records",
            "workspaces": ["discord:19"],
            "agents": ["item-a"],
            "channel_scoped": False,
            "door": {
                "tools": [
                    ["report", "read"],
                    ["file_outline", "read"],
                    ["file_facts", "read"],
                    ["file_insert", "file_edit"],
                    ["note_add", "write"],
                ],
                "from_apps": {
                    "file_outline": "file",
                    "file_facts": "facts",
                    "file_insert": "file",
                    "note_add": "everyday",
                },
            },
        }
    )
    registration = DoorRegistration.from_declaration(server, AnyHttpUrl("https://daimon.example"))
    assert registration is not None
    room = declared_door_choice(registration, server)
    assert room.reads == ("report",), "a room cannot list personal file tools"
    # A room session tries again each turn for a write it was not offered yet.
    assert room.writes == (), "an edit of one file is for a private chat alone"
    choice = declared_door_choice(registration, server, private=True)
    assert choice.reads == ("report", "file_outline"), "no agent is shown the facts"
    assert choice.writes == ("file_insert",), "a private chat is offered the edit of one file"
    assert private_writes(choice, server) == choice.writes
    personal = {name for name, _ in server.door.tools if personal_google(server.door, name)}
    assert personal == {"file_outline", "file_facts", "file_insert"}, "a plain change is not"


@pytest.mark.parametrize(
    ("policy", "draft", "edit"),
    [
        (ToolSafetyPolicy(enabled=True), True, True),
        (ToolSafetyPolicy(enabled=True, effects={"records": "write"}), False, True),
        (ToolSafetyPolicy(enabled=True, denied=frozenset({"records"})), False, False),
    ],
)
def test_the_press_on_the_file_meets_an_ask_but_never_a_deny(
    policy: ToolSafetyPolicy, draft: bool, edit: bool
) -> None:
    from daimon.core.door_selection import PRIVATE_DRAFT, private_write_permitted

    assert private_write_permitted(policy, server="records", tool=PRIVATE_DRAFT) is draft
    assert private_write_permitted(policy, server="records", tool="file_insert") is edit
