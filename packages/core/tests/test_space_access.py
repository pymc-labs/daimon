"""Contract suite for `daimon.core.space_access`: what a place reaches of the keys, sign-ins,
tool rules and GitHub grants that Spaces hold.

Pure tests build `Spaces` and rows by hand; the Spaces decision comes from
`daimon.core.spaces.decide` on the worlds of its own suite; one test reads it all back from the
database through `resolve_place`.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from daimon.core import space_access
from daimon.core._models import (
    AgentGitHubGrant,
    AgentMcpCredential,
    AgentToolRuleRecord,
    ConnectorToken,
    FeatureValue,
    Space,
    SpaceRoom,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.key_home import KeyAsk
from daimon.core.space_access import (
    WORKSPACE_VIEW,
    GrantRow,
    KeyRow,
    NoRoom,
    Place,
    Room,
    RuleRow,
    SignInRow,
    Spaces,
    Standing,
    load_spaces,
    normalize_channel_id,
    resolve_credentials,
    resolve_place,
    resolve_repo_grants,
    resolve_server_matches,
    rule_for,
    server_matches,
    server_rules,
    visible_spaces,
)
from daimon.core.spaces import WORKSPACE, Audience, from_yaml_spaces
from daimon.core.stores import agent_tool_rules
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.spaces import (
    named_space_id,
    put_named_spaces,
    room_set_id,
    rule_rows,
    space_ids,
    workspace_space_id,
)
from daimon.core.tool_safety import ResolvedAgentToolRule
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

from .test_spaces import ACME_ROOM, ALUMNI, GENERAL, GLOBEX_ROOM, SMALL, TEAM, ask

T = uuid.uuid5(uuid.NAMESPACE_DNS, "space-access.example")
WS = uuid.uuid5(T, "workspace")
SET_A = uuid.uuid5(T, "kept-north")
SET_B = uuid.uuid5(T, "kept-south")
P = uuid.uuid5(T, "person-one")
Q = uuid.uuid5(T, "person-two")
FIND = "https://find.example.test/mcp"
WIKI = "https://wiki.example.test/mcp"
DIARY = "https://diary.example.test/mcp"
POST = "https://post.example.test/mcp"
FILES = "https://files.example.test/mcp"

#: A workspace that tells nobody apart, with two rooms kept apart for agents pinned to them.
OPEN = Spaces(WS, pinned={"north-room": SET_A, "south-room": SET_B})

KEYS = (
    KeyRow(SET_A, FIND, "north-key"),
    KeyRow(SET_B, FIND, "south-key"),
    KeyRow(WS, WIKI, "open-key"),
)
# P signed in to the search server for the whole workspace, and to the wiki in the north room.
SIGN_INS = (
    SignInRow(WS, P, FIND, "one-everywhere"),
    SignInRow(SET_A, P, WIKI, "one-wiki-in-north"),
)


def at(
    room: str | None,
    person: uuid.UUID | None = P,
    *,
    platform: str = "discord",
    standing: Standing | None = None,
    hide_personal: bool = False,
    outside_room: bool = False,
    known: bool = True,
) -> Place:
    where = Room.of(room, platform) if room else NoRoom("direct message")
    return Place(T, platform, where, person, hide_personal, standing, outside_room, known=known)


def keys_at(
    place: Place,
    spaces: Spaces = OPEN,
    *,
    keys: tuple[KeyRow, ...] = KEYS,
    sign_ins: tuple[SignInRow, ...] = SIGN_INS,
) -> dict[str, str]:
    found = resolve_credentials(place, spaces, keys=keys, sign_ins=sign_ins)
    return {url: c.version for url, c in found.items()}


# ---- The place ------------------------------------------------------------------------------


def test_a_thread_is_its_parent_room_by_its_platforms_own_form() -> None:
    assert Room.of("north-room:1800000000.000200", "slack") == Room("north-room")
    teams = "19:north@thread.tacv2"
    assert Room.of(teams, "teams") == Room(teams), "a Teams channel id holds colons of its own"
    assert Room.of(f"{teams};messageid=1800", "teams") == Room(teams)
    assert Room.of("1300000000000000007", "discord") == Room("1300000000000000007")


def test_a_wrapped_channel_id_is_unwrapped_and_no_room_needs_a_reason() -> None:
    assert normalize_channel_id("root='1300000000000000009'") == "1300000000000000009"
    assert normalize_channel_id("1300000000000000009") == "1300000000000000009"
    assert normalize_channel_id("root='not-a-number'") == "root='not-a-number'"
    assert normalize_channel_id(None) is None and normalize_channel_id("") is None
    with pytest.raises(ValueError):
        NoRoom("")


def test_a_place_is_what_the_key_home_asks() -> None:
    ask_in: KeyAsk = at("north-room:18.02", platform="slack")
    assert (ask_in.tenant_id, ask_in.platform, ask_in.room_id) == (T, "slack", "north-room")
    assert (ask_in.person, ask_in.hide_personal) == (P, False)
    assert at(None).room_id is None


# ---- The rule on a workspace that tells nobody apart -----------------------------------------


def test_a_room_kept_apart_hides_the_workspace_and_any_other_room_sees_it() -> None:
    a = visible_spaces(at("north-room"), OPEN)
    assert a.order == (SET_A,) and a.kept_apart
    c = visible_spaces(at("open-room"), OPEN)
    assert c.order == (WS,) and not c.kept_apart
    assert visible_spaces(at("north-room", standing=Standing((WORKSPACE,))), OPEN) == a
    dm = visible_spaces(at(None, standing=Standing((WORKSPACE,))), OPEN)
    assert dm.order == (WS,) and dm.room is None
    assert visible_spaces(at(None, None, standing=WORKSPACE_VIEW), OPEN).order == (WS,)
    assert visible_spaces(at(None), OPEN).order == (), "no decision with no room is nothing"


def test_the_persons_own_sign_in_beats_a_shared_key_and_a_shared_thread_gets_shared_only() -> None:
    in_c = keys_at(at("open-room"))
    assert in_c == {WIKI: "open-key", FIND: "one-everywhere"}, (
        "the wiki sign-in stays in the north room"
    )
    assert keys_at(at("open-room", hide_personal=True)) == {WIKI: "open-key"}
    assert keys_at(at("open-room", None)) == {WIKI: "open-key"}
    assert keys_at(at("north-room"))[WIKI] == "one-wiki-in-north"


def test_a_sign_in_never_outranks_the_key_of_the_room_kept_apart() -> None:
    """P's workspace-wide sign-in would read the south room's data into the north room."""
    assert keys_at(at("north-room")) == {FIND: "north-key", WIKI: "one-wiki-in-north"}
    assert keys_at(at("south-room")) == {FIND: "south-key"}


def test_a_workspace_key_reaches_a_room_kept_apart_only_when_shared_across_spaces() -> None:

    keys = (*KEYS, KeyRow(WS, FILES, "open-files", shared_across_spaces=True))
    found = keys_at(at("north-room", None), keys=keys, sign_ins=())
    assert found == {FIND: "north-key", FILES: "open-files"}
    shared_sign_in = (SignInRow(WS, P, FILES, "one-files"),)
    assert FILES not in keys_at(at("north-room"), keys=KEYS, sign_ins=shared_sign_in), (
        "a person's sign-in is never shared across Spaces"
    )


def test_no_room_never_reaches_a_room_kept_apart() -> None:
    dm = at(None, standing=Standing((WORKSPACE,)))
    assert keys_at(dm) == {FIND: "one-everywhere", WIKI: "open-key"}
    assert resolve_repo_grants(dm, OPEN, grants=(GrantRow(SET_A, 8009, "read", "write"),)) == {}


def _tool_rule(
    place: Place, spaces: Spaces, rules: tuple[RuleRow, ...], tool_key: str, url: str
) -> ResolvedAgentToolRule | None:
    """The rule `server_rules` finds for one `server/tool` key."""
    return server_rules(place, spaces, rules=rules, server_url=url).get(tool_key.partition("/")[2])


def test_tool_rules_take_the_strictest_and_a_rooms_rule_stays_in_its_room() -> None:
    rules = (
        RuleRow(WS, "find/lookup", FIND, None, "allow"),
        RuleRow(WS, "find/lookup", FIND, "open-room", "deny"),
        RuleRow(SET_A, "find/lookup", FIND, None, "ask", "chat_and_routines"),
    )

    def rule(room: str | None) -> ResolvedAgentToolRule | None:
        place = at(room, standing=Standing((WORKSPACE,)))
        return _tool_rule(place, OPEN, rules, "find/lookup", FIND)

    assert rule("open-room") == ResolvedAgentToolRule(rule="deny")
    assert rule("other-room") == ResolvedAgentToolRule(rule="allow")
    assert rule(None) == ResolvedAgentToolRule(rule="allow")
    assert rule("north-room") == ResolvedAgentToolRule(rule="ask", scope="chat_and_routines")
    assert rule("south-room") is None


def test_a_renamed_tools_old_rule_stands_until_the_new_name_has_a_row() -> None:
    url = "https://own.example.test/mcp"
    renamed = agent_tool_rules._OLD_KEY  # pyright: ignore[reportPrivateUsage]
    new, old = next(iter(renamed.items()))
    place = at("open-room")
    only_old = (RuleRow(WS, old, url, None, "deny"),)
    assert _tool_rule(place, OPEN, only_old, new, url) == (ResolvedAgentToolRule(rule="deny"))
    cleared = (*only_old, RuleRow(WS, new, url, None, None))
    assert _tool_rule(place, OPEN, cleared, new, url) is None


def test_repository_grants_follow_the_place() -> None:
    grants = (
        GrantRow(WS, 8001, "read", "write"),
        GrantRow(WS, 8002, "read", "read", shared_across_spaces=True),
        GrantRow(SET_A, 8002, "none", "write"),
        GrantRow(SET_A, 8003, "read", "read"),
    )
    a = resolve_repo_grants(at("north-room"), OPEN, grants=grants)
    assert {r: (g.baseline, g.ceiling) for r, g in a.items()} == {
        8002: ("none", "write"),
        8003: ("read", "read"),
    }
    assert set(resolve_repo_grants(at("open-room"), OPEN, grants=grants)) == {8001, 8002}


# ---- The rule on a workspace with named Spaces -----------------------------------------------

TEAM_ID = uuid.uuid5(T, "team")
ACME_ID = uuid.uuid5(T, "acme")
GLOBEX_ID = uuid.uuid5(T, "globex")
NAMED = Spaces(
    WS,
    pinned={ACME_ROOM: ACME_ID, GLOBEX_ROOM: GLOBEX_ID},
    named={"team": TEAM_ID, "acme": ACME_ID, "globex": GLOBEX_ID},
    fenced=True,
)
NAMED_KEYS = (
    KeyRow(TEAM_ID, WIKI, "team-wiki"),
    KeyRow(ACME_ID, FIND, "acme-find"),
    KeyRow(GLOBEX_ID, FIND, "globex-find"),
    KeyRow(GLOBEX_ID, POST, "globex-post"),
)
OWN = (SignInRow(WS, P, DIARY, "one-diary"),)
NAMED_RULES = (
    RuleRow(TEAM_ID, "wiki/lookup", WIKI, None, "allow"),
    RuleRow(WS, "post/send", POST, None, "deny"),
    RuleRow(WS, "post/draft", POST, None, "ask"),
    RuleRow(WS, "wiki/lookup", WIKI, None, "allow"),
    RuleRow(ACME_ID, "find/lookup", FIND, None, "allow"),
)
NAMED_GRANTS = (
    GrantRow(TEAM_ID, 7101, "read", "write"),
    GrantRow(ACME_ID, 7201, "read", "read"),
    GrantRow(GLOBEX_ID, 7201, "none", "write"),
    GrantRow(GLOBEX_ID, 7301, "read", "write"),
)


def named(place: Place) -> tuple[dict[str, str], dict[str, str | None], dict[int, str]]:
    keys = keys_at(place, NAMED, keys=NAMED_KEYS, sign_ins=OWN)
    rules: dict[str, str | None] = {}
    for r in NAMED_RULES:
        got = _tool_rule(place, NAMED, NAMED_RULES, r.tool_key, r.server_url)
        rules[r.tool_key] = got.rule if got else None
    grants = resolve_repo_grants(place, NAMED, grants=NAMED_GRANTS)
    return keys, rules, {repo: g.ceiling for repo, g in grants.items()}


@pytest.mark.parametrize("room", [None, GENERAL, ACME_ROOM])
def test_an_unknown_decision_opens_nothing_where_people_are_told_apart(room: str | None) -> None:
    """The workspace's deny and ask rules, and with no room the person's own sign-in, stay."""
    keys, rules, repos = named(at(room))
    assert keys == ({} if room else {DIARY: "one-diary"})
    assert repos == {}
    assert rules["wiki/lookup"] is None
    if room is None:
        assert (rules["post/send"], rules["post/draft"]) == ("deny", "ask")
    pinned_only = Spaces(None, pinned={ACME_ROOM: ACME_ID}, named={"acme": ACME_ID})
    assert visible_spaces(at(room), pinned_only).order == (), "never the open workspace"


def test_a_private_place_reaches_only_the_spaces_the_person_belongs_to() -> None:
    keys, rules, repos = named(at(None, standing=Standing(("acme",))))
    assert keys == {FIND: "acme-find", DIARY: "one-diary"}
    assert rules == {
        "wiki/lookup": None,
        "post/send": "deny",
        "post/draft": "ask",
        "find/lookup": "allow",
    }
    assert repos == {7201: "read"}


def test_two_spaces_with_no_room_drop_a_colliding_shared_key_and_join_grants() -> None:
    keys, _, repos = named(at(None, standing=Standing(("acme", "globex"))))
    assert keys == {POST: "globex-post", DIARY: "one-diary"}, "which search key would be a guess"
    assert repos == {7201: "write", 7301: "write"}


def test_a_room_outside_every_space_reaches_nothing_but_the_workspaces_narrowing() -> None:
    keys, rules, repos = named(at(GENERAL, standing=Standing(()), outside_room=True))
    assert keys == {} and repos == {}
    assert (rules["wiki/lookup"], rules["post/send"], rules["post/draft"]) == (None, "deny", "ask")


def test_a_room_reaches_the_one_space_its_decision_opened() -> None:
    keys, rules, repos = named(at(GENERAL, standing=Standing(("team",))))
    assert keys == {WIKI: "team-wiki"}
    assert rules["wiki/lookup"] == "allow" and rules["post/send"] is None
    assert repos == {7101: "write"}
    acme = visible_spaces(at(ACME_ROOM, standing=Standing(("acme",))), NAMED)
    assert acme.order == (ACME_ID,) and acme.kept_apart


@pytest.mark.parametrize(
    ("acme", "globex", "joined"),
    [("none", "none", "none"), ("none", "read", "read"), ("read", "write", "write")],
)
def test_grants_joined_with_no_room_never_widen_past_either(
    acme: str, globex: str, joined: str
) -> None:
    grants = (GrantRow(ACME_ID, 7401, acme, "write"), GrantRow(GLOBEX_ID, 7401, globex, "write"))
    both = at(None, standing=Standing(("acme", "globex")))
    assert resolve_repo_grants(both, NAMED, grants=grants)[7401].baseline == joined


def test_what_is_shared_across_spaces_opens_rooms_kept_apart_and_no_private_place() -> None:
    """A member of pinned Spaces only, with no room, reaches those Spaces and nothing the
    workspace shares with rooms kept apart."""
    keys = (*NAMED_KEYS, KeyRow(WS, FILES, "open-files", shared_across_spaces=True))
    grants = (*NAMED_GRANTS, GrantRow(WS, 7501, "read", "write", shared_across_spaces=True))
    private = at(None, standing=Standing(("acme",)))
    assert not visible_spaces(private, NAMED).kept_apart
    assert FILES not in keys_at(private, NAMED, keys=keys, sign_ins=())
    assert 7501 not in resolve_repo_grants(private, NAMED, grants=grants)
    in_room = at(ACME_ROOM, standing=Standing(("acme",)))
    assert keys_at(in_room, NAMED, keys=keys, sign_ins=())[FILES] == "open-files"
    assert 7501 in resolve_repo_grants(in_room, NAMED, grants=grants)


@pytest.mark.parametrize("room", [None, GENERAL])
def test_a_renamed_tools_new_row_hides_the_old_denial_outside_the_spaces_in_reach(
    room: str | None,
) -> None:
    """With no room, or outside every Space, only the workspace's narrowing rules hold; a row
    under the new name, cleared or allowing, still hides the old name's denial."""
    url = "https://own.example.test/mcp"
    renamed = agent_tool_rules._OLD_KEY  # pyright: ignore[reportPrivateUsage]
    new, old = next(iter(renamed.items()))
    place = at(room, standing=Standing(("acme",) if room is None else ()), outside_room=bool(room))
    old_deny = RuleRow(WS, old, url, None, "deny")

    def rule(*rows: RuleRow) -> ResolvedAgentToolRule | None:
        return _tool_rule(place, NAMED, rows, new, url)

    assert rule(old_deny) == ResolvedAgentToolRule(rule="deny")
    assert rule(old_deny, RuleRow(WS, new, url, None, None)) is None
    assert rule(old_deny, RuleRow(WS, new, url, None, "allow")) is None
    assert rule(old_deny, RuleRow(WS, new, url, None, "ask")) == ResolvedAgentToolRule(rule="ask")


# ---- The Spaces decision fills the place ------------------------------------------------------

NAMES = {"team": TEAM_ID, "acme": ACME_ID, "globex": GLOBEX_ID}


def decided(who: str, room: str | None) -> tuple[tuple[uuid.UUID, ...], bool]:
    place = at(room).decided(ask(TEAM, who, room))
    return visible_spaces(place, NAMED).order, place.outside_room


@pytest.mark.parametrize(
    ("who", "room", "reaches", "outside"),
    [
        ("alice", GENERAL, ("team",), False),
        ("alice", SMALL, ("team",), False),
        ("alice", ALUMNI, (), True),
        ("acme_u", ACME_ROOM, ("acme",), False),
        ("alice", ACME_ROOM, ("acme",), False),
        ("acme_u", GLOBEX_ROOM, (), True),
        ("acme_u", None, ("acme",), False),
        ("dual", None, ("acme", "globex"), False),
        ("guest", None, (), False),
        ("alice", None, ("team",), False),
    ],
)
def test_a_place_reaches_what_the_spaces_decision_opened(
    who: str, room: str | None, reaches: tuple[str, ...], outside: bool
) -> None:
    assert decided(who, room) == (tuple(NAMES[n] for n in reaches), outside)


def test_a_decision_that_opens_nothing_in_a_room_makes_it_outside() -> None:
    nothing = Audience("unknown", (), (), (), "stale")
    place = at(GENERAL, standing=Standing(("team",))).decided(nothing)
    assert place.outside_room and place.standing == Standing((), "stale")
    assert not at(None).decided(nothing).outside_room


# ---- Read from the database -------------------------------------------------------------------


async def test_resolve_place_reads_what_a_place_reaches_by_space(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    person = (await make_account(db_session, tenant=tenant)).id
    ws, kept = workspace_space_id(tenant.id), room_set_id(tenant.id, "helper")
    db_session.add_all(
        [
            Space(id=ws, tenant_id=tenant.id, kind="workspace", label="workspace"),
            Space(id=kept, tenant_id=tenant.id, kind="room_set", label="rooms of helper"),
        ]
    )
    await db_session.flush()
    db_session.add(SpaceRoom(tenant_id=tenant.id, channel_id="kept", space_id=kept))
    now = datetime(2026, 12, 13, tzinfo=UTC)

    def key(space: uuid.UUID, url: str, *, shared: bool = False) -> AgentMcpCredential:
        return AgentMcpCredential(
            tenant_id=tenant.id,
            agent_id=space,
            space_id=space,
            mcp_server_url=url,
            encrypted_token=b"k",
            shared_across_spaces=shared,
        )

    def sign_in(
        space: uuid.UUID, url: str, owner: str, account: uuid.UUID | None
    ) -> ConnectorToken:
        return ConnectorToken(
            tenant_id=tenant.id,
            account_id=account,
            agent_id=space,
            space_id=space,
            server_url=url,
            access_token_encrypted=b"t",
            token_endpoint="https://sign-in.example.test/token",
            client_id="test-client",
            token_endpoint_auth_method="none",
            refresh_owner=owner,
            created_at=now,
            updated_at=now,
        )

    def rule(space: uuid.UUID, tool: str, value: str) -> AgentToolRuleRecord:
        return AgentToolRuleRecord(
            tenant_id=tenant.id,
            agent_id=str(space),
            agent_name="helper",
            space_id=space,
            tool_key=tool,
            server_url=FIND,
            rule=value,
            scope="chat",
            revision=1,
            set_by="admin",
            set_at=now,
        )

    def grant(
        space: uuid.UUID, repo: int, *, visible: bool = True, shared: bool = False
    ) -> AgentGitHubGrant:
        return AgentGitHubGrant(
            tenant_id=tenant.id,
            agent_id=space,
            space_id=space,
            repo_id=repo,
            baseline_access="read",
            ceiling_access="write",
            app_visible=visible,
            shared_across_spaces=shared,
        )

    db_session.add_all(
        [
            key(ws, WIKI),
            key(ws, FILES, shared=True),
            key(kept, FIND),
            sign_in(ws, DIARY, "daimon", None),
            sign_in(ws, FIND, "daimon", person),
            sign_in(ws, POST, "ma", person),
            rule(ws, "find/lookup", "allow"),
            rule(kept, "find/lookup", "deny"),
            grant(ws, 1),
            grant(ws, 2, visible=False),
            grant(ws, 3, shared=True),
            grant(kept, 4),
        ]
    )
    await db_session.flush()

    def place(room: str | None) -> Place:
        where = Room(room) if room else NoRoom("direct message")
        return Place(tenant.id, "discord", where, person, known=True)

    dm = await resolve_place(db_session, place(None))
    assert dm.place.standing is not None and dm.place.standing.spaces == (WORKSPACE,)
    assert {u: c.whose for u, c in dm.credentials.items()} == {
        WIKI: "shared",
        FILES: "shared",
        DIARY: "shared",
        FIND: "person",
    }, "a sign-in the provider renews is not Daimon's to use"
    assert set(dm.grants) == {1, 3}
    assert rule_for(dm, "find/lookup", FIND) == ResolvedAgentToolRule(rule="allow")

    in_kept = await resolve_place(db_session, place("kept"))
    assert set(in_kept.credentials) == {FIND, FILES}
    assert in_kept.credentials[FIND].space_id == kept
    assert set(in_kept.grants) == {3, 4}
    assert rule_for(in_kept, "find/lookup", FIND) == ResolvedAgentToolRule(rule="deny")

    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(internal_role_ids=("730000000000000001",)),
    )
    fenced = await resolve_place(db_session, place("open-room"))
    assert fenced.spaces.fenced and fenced.place.standing is None
    assert fenced.credentials == {} and fenced.grants == {}
    decided = await resolve_place(
        db_session, place("open-room").decided(Audience("space", (WORKSPACE,), (), (), "in"))
    )
    assert set(decided.credentials) == {WIKI, FILES, DIARY, FIND}
    assert set(decided.grants) == {1, 3}


async def test_spaces_stored_while_the_switch_is_off_change_nothing_a_place_reaches(
    db_session: AsyncSession,
) -> None:
    """What `daimon spaces apply --stage-only` writes (the policy's Spaces, their rows and
    pinned rooms) changes no key, rule or grant in reach until the switch is On."""
    tenant = await make_tenant(db_session)
    person = (await make_account(db_session, tenant=tenant)).id
    ws, kept = workspace_space_id(tenant.id), room_set_id(tenant.id, "helper")
    pinned = "1300000000000000041"
    db_session.add_all(
        [
            Space(id=ws, tenant_id=tenant.id, kind="workspace", label="workspace"),
            Space(id=kept, tenant_id=tenant.id, kind="room_set", label="rooms of helper"),
        ]
    )
    await db_session.flush()
    db_session.add_all(
        [
            SpaceRoom(tenant_id=tenant.id, channel_id="kept", space_id=kept),
            AgentMcpCredential(
                tenant_id=tenant.id,
                agent_id=ws,
                space_id=ws,
                mcp_server_url=WIKI,
                encrypted_token=b"k",
            ),
            AgentGitHubGrant(
                tenant_id=tenant.id,
                agent_id=ws,
                space_id=ws,
                repo_id=7601,
                baseline_access="read",
                ceiling_access="write",
                app_visible=True,
            ),
        ]
    )
    await db_session.flush()
    places = [
        Place(tenant.id, "discord", room, person, standing=standing, known=True)
        for room in (Room(pinned), Room("kept"), Room("open-room"), NoRoom("direct message"))
        for standing in (None, Standing((WORKSPACE,)), Standing(("north",)))
    ]

    async def reach() -> list[tuple[object, ...]]:
        found = [await resolve_place(db_session, p) for p in places]
        return [(a.spaces, a.place, a.credentials, a.grants, a.rows) for a in found]

    before = await reach()
    assert any(credentials and grants for _, _, credentials, grants, _ in before)
    north = from_yaml_spaces({"north": {"member_roles": ["730000000000000002"], "rooms": [pinned]}})
    await set_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy.model_validate(north)
    )
    await put_named_spaces(db_session, tenant_id=tenant.id, rooms={"north": (pinned,)})
    assert await reach() == before
    db_session.add(
        FeatureValue(tenant_id=tenant.id, tier="workspace", key="spaces", value="on", surface="cli")
    )
    await db_session.flush()
    assert await reach() != before, "On, the stored Spaces count"


async def test_a_space_taken_out_of_the_policy_stops_resolving(db_session: AsyncSession) -> None:
    """With the switch On, a Space the policy no longer names keeps its row and what is kept
    in it, but a decision made before it was taken out reaches none of it, its room is no
    longer pinned, and with no Space left the workspace is open again."""
    tenant = await make_tenant(db_session)
    person = (await make_account(db_session, tenant=tenant)).id
    ws, north = workspace_space_id(tenant.id), named_space_id(tenant.id, "north")
    pinned, role = "1300000000000000041", "730000000000000002"
    db_session.add(Space(id=ws, tenant_id=tenant.id, kind="workspace", label="workspace"))
    db_session.add(
        FeatureValue(tenant_id=tenant.id, tier="workspace", key="spaces", value="on", surface="cli")
    )
    await db_session.flush()

    async def write(spaces: dict[str, object]) -> None:
        part = from_yaml_spaces(spaces)
        await set_access_policy(
            db_session, tenant_id=tenant.id, policy=TenantAccessPolicy.model_validate(part)
        )
        rooms = {n: tuple(cast("dict[str, Any]", s)["rooms"]) for n, s in part["spaces"].items()}
        await put_named_spaces(db_session, tenant_id=tenant.id, rooms=rooms)

    await write(
        {
            "north": {"member_roles": [role], "rooms": [pinned]},
            "south": {"member_roles": ["730000000000000003"]},
        }
    )
    db_session.add_all(
        [
            AgentMcpCredential(
                tenant_id=tenant.id,
                agent_id=ws,
                space_id=space,
                mcp_server_url=url,
                encrypted_token=b"k",
            )
            for space, url in ((ws, WIKI), (north, FIND))
        ]
    )
    await db_session.flush()
    north_standing = Standing(("north",))
    stood = Place(tenant.id, "discord", Room(pinned), person, standing=north_standing, known=True)
    dm = Place(
        tenant.id, "discord", NoRoom("direct message"), person, standing=north_standing, known=True
    )
    assert set((await resolve_place(db_session, stood)).credentials) == {FIND}
    assert set((await resolve_place(db_session, dm)).credentials) == {FIND}

    await write({"south": {"member_roles": ["730000000000000003"]}})
    assert (await space_ids(db_session, tenant_id=tenant.id)).named["north"] == north
    for place in (stood, dm):
        assert (await resolve_place(db_session, place)).credentials == {}
    assert pinned not in (await load_spaces(db_session, tenant.id)).pinned

    await write({})
    undecided = Place(tenant.id, "discord", Room(pinned), person, known=True)
    assert set((await resolve_place(db_session, undecided)).credentials) == {WIKI}


def test_server_matches_keep_the_rows_that_produced_the_room_answer() -> None:
    place = at("open-room", standing=Standing((WORKSPACE,)))
    global_row = RuleRow(WS, "find/lookup", FIND, None, "deny")
    room_row = RuleRow(WS, "alias/lookup", FIND + "/", "open-room", "allow")
    hidden = RuleRow(SET_A, "find/lookup", FIND, None, "ask")
    rows = (global_row, room_row, hidden)
    matches = tuple(server_matches(place, OPEN, rules=rows, server_url=FIND))
    assert tuple(tool for tool, _ in matches) == ("lookup", "lookup")
    assert matches[0][1] is global_row and matches[1][1] is room_row
    expected = {"lookup": ResolvedAgentToolRule(rule="deny")}
    assert resolve_server_matches(matches) == expected
    assert server_rules(place, OPEN, rules=rows, server_url=FIND) == expected
    assert {"server_matches", "resolve_server_matches"} <= set(space_access.__all__)


async def test_space_rule_rows_return_only_the_calling_agents_unclaimed_denials(
    db_session: AsyncSession,
) -> None:
    tenant = (await make_tenant(db_session)).id
    for agent, key in (("agent-one", "find/read"), ("agent-two", "find/list")):
        await agent_tool_rules.set_rule(
            db_session,
            tenant_id=tenant,
            agent_id=agent,
            agent_name=agent,
            tool_key=key,
            server_url=FIND,
            rule="deny",
            set_by="admin",
            actor=Subject(is_admin=True),
        )
    first = await rule_rows(db_session, tenant_id=tenant, spaces=(), agent="agent-one")
    second = await rule_rows(db_session, tenant_id=tenant, spaces=(), agent="agent-two")
    assert first == (RuleRow(None, "find/read", FIND, None, "deny"),)
    assert second == (RuleRow(None, "find/list", FIND, None, "deny"),)
    assert await rule_rows(db_session, tenant_id=tenant, spaces=()) == ()
