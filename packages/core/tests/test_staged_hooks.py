"""The seam hooks a staged switch's build fills: each changes nothing until its switch is On.

`switch_on` is the one test: Report only (`shadow`) counts as Off. The hooks are the key
home (`key_home`), the signed `room` claim (`signed_room`), the tools of an integration
with no key in reach (`FeatureSnapshot.integrations_saved`), the integration table's
names and writes (`integration_registry`), and who is linked to GitHub
(`stores.github_links`). The MCP packs and the scheduler loops have their own tests in
their adapters.
"""

from __future__ import annotations

import ast
import uuid
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from daimon.core import integration_registry, key_home, space_access, spaces, tool_safety
from daimon.core._models import AccountExternalId, AgentMcpCredential, FeatureValue
from daimon.core.call_place import CallPlace
from daimon.core.features import snapshot
from daimon.core.features.model_input import SessionToolset
from daimon.core.features.snapshot import FeaturePlace, resolve_features
from daimon.core.features.staged import STAGED_SWITCHES, StagedSwitch, switch_on
from daimon.core.integration_registry import Integration
from daimon.core.key_home import KeyAsk, KeyHome, KeyPlace, NoKey, SavedKey
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.signed_room import SignedRoom, routine_room
from daimon.core.space_reads import Switch
from daimon.core.staged_tools.builtin_integrations import BUILTIN_INTEGRATION_TOOLS
from daimon.core.stores import github_links
from daimon.core.stores.agent_tool_rules import AgentToolRule
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 12, 13, tzinfo=UTC)
_TEAM = SavedKey({"token": "team"}, "shared", "v1")
ROOT = Path(__file__).parents[3]

SWITCH_ON = ("core/daimon/core/features/staged.py", "switch_on")


@dataclass(frozen=True)
class Mention:
    """A staged switch's key in product code that is not an argument of `switch_on`."""

    reason: str
    read_by: tuple[str, str] | None = None
    """The function that reads the switch this names, held to the same test as a hook."""


#: Every place a staged switch's key is written outside a `switch_on(...)` call, by file and
#: function, found by `test_every_staged_switch_is_read_through_switch_on`.
UNGATED: dict[tuple[str, str], Mention] = {
    ("adapters/history_sync/daimon/adapters/history_sync/drive_api.py", "children"): Mention(
        "Google Drive's own `spaces` query parameter on a file listing, not the switch"
    ),
    ("adapters/mcp/daimon/adapters/mcp/tools/history/_host.py", "<module>"): Mention(
        "the turned-off refusal's last sentence, who can turn the feature on (`ask_to_turn_on`): "
        "it reads the feature's spec, not its value"
    ),
    ("core/daimon/core/_models.py", "<module>"): Mention("the `spaces` table's name"),
    ("core/daimon/core/capability_tools.py", "<module>"): Mention(
        "the tools each switch offers; the feature gate hides and refuses them below On "
        "(`hides_tools`, `features/test_session_toolset.py`)"
    ),
    ("core/daimon/core/erasure.py", "<module>"): Mention(
        "an erasure entry, run whatever the switch says: a copy made in Report only is still "
        "the person's"
    ),
    ("core/daimon/core/features/registry.py", "<module>"): Mention("declares the switches"),
    ("core/daimon/core/features/staged.py", "<module>"): Mention("names the staged switches"),
    ("core/daimon/core/features/snapshot.py", "resolve_features"): Mention(
        "resolved in the same pass as the session's other features, so it is not read again",
        read_by=("core/daimon/core/features/snapshot.py", "resolve_features"),
    ),
    ("core/daimon/core/space_reads.py", "of"): Mention(
        "the switch a turn's feature snapshot already holds, so a read by place asks nothing",
        read_by=("core/daimon/core/space_reads.py", "of"),
    ),
    ("core/daimon/core/space_reads.py", "resolve"): Mention(
        "a request with no snapshot resolves the switch once, and tests it in `Switch.of`",
        read_by=("core/daimon/core/space_reads.py", "of"),
    ),
    ("core/daimon/core/headless_runner.py", "unattended_limits"): Mention(
        "a headless run resolves the switch in the time-limit read it already takes, and "
        "tests it in `Switch.of`",
        read_by=("core/daimon/core/space_reads.py", "of"),
    ),
    ("core/daimon/core/private_answer.py", "offer_settings"): Mention(
        "the offer after every Discord room turn reads `history_search` in the one read it "
        "takes for `audience_hold`, at the workspace's own platform, so a workspace with both "
        "Off pays one statement (`adapters/discord/tests/test_private_answer.py`)",
        read_by=("core/daimon/core/private_answer.py", "offer_settings"),
    ),
    ("core/daimon/core/history_copy.py", "<module>"): Mention(
        "the copy of a workspace's history is kept from Report only, so Report only measures "
        "on what On reads, and its windows get their meaning vectors from Report only of "
        "history search alone; neither changes what a person sees "
        "(`adapters/history_sync/tests/test_history_sync.py`)"
    ),
    ("core/daimon/core/spaces.py", "<module>"): Mention("the access policy's `spaces:` key"),
    ("core/daimon/core/spaces.py", "_specs"): Mention("the access policy's `spaces:` key"),
    ("core/daimon/core/spaces.py", "from_yaml_spaces"): Mention("the `spaces:` key"),
    ("core/daimon/core/spaces.py", "load_yaml_spaces_doc"): Mention("the `spaces:` key"),
    ("core/daimon/core/spaces.py", "spaces_of"): Mention("the `spaces:` key"),
    ("core/daimon/core/access_policy.py", "_spaces_in_order"): Mention(
        "the access policy's `spaces` field, put in its `space_order`"
    ),
    ("core/daimon/core/stores/access_policy.py", "_check_spaces"): Mention(
        "the access policy's `spaces` field"
    ),
    ("adapters/cli/daimon/adapters/cli/commands/spaces.py", "<module>"): Mention(
        "the Spaces file's `spaces:` key; the commands read the switch with `spaces_on`"
    ),
    ("adapters/cli/daimon/adapters/cli/main.py", "<module>"): Mention(
        "the `daimon spaces` group's name; the group runs before On on purpose "
        "(`adapters/cli/tests/commands/test_staged_groups.py`)"
    ),
    ("adapters/mcp/daimon/adapters/mcp/tools/history/__init__.py", "<module>"): Mention(
        "the pack's `SWITCH`", read_by=("adapters/mcp/daimon/adapters/mcp/staged.py", "gated")
    ),
    ("adapters/mcp/daimon/adapters/mcp/tools/integrations/__init__.py", "<module>"): Mention(
        "the pack's `SWITCH`", read_by=("adapters/mcp/daimon/adapters/mcp/staged.py", "gated")
    ),
    ("adapters/scheduler/daimon/adapters/scheduler/staged.py", "<module>"): Mention(
        "a loop's switch",
        read_by=("adapters/scheduler/daimon/adapters/scheduler/staged.py", "run_staged_loop"),
    ),
}


async def _set(session: AsyncSession, tenant: uuid.UUID, key: StagedSwitch, value: str) -> None:
    session.add(
        FeatureValue(tenant_id=tenant, tier="workspace", key=key, value=value, surface="cli")
    )
    await session.flush()


async def test_a_staged_switch_counts_as_on_only_at_on(db_session: AsyncSession) -> None:
    assert set(STAGED_SWITCHES) == {
        "history_search",
        "spaces",
        "builtin_integrations",
        "github_user_access",
    }
    tenant = (await make_tenant(db_session)).id
    assert not await switch_on(db_session, tenant, "spaces"), "Off by default"
    await _set(db_session, tenant, "spaces", "shadow")
    assert not await switch_on(db_session, tenant, "spaces"), "Report only changes nothing"
    await _set(db_session, tenant, "history_search", "on")
    assert await switch_on(db_session, tenant, "history_search")
    assert not await switch_on(db_session, uuid.uuid4(), "history_search"), "no workspace"


def test_the_integration_table_is_the_one_list_of_names_tools_and_writes() -> None:
    assert frozenset(integration_registry.BY_KEY) == spaces.INTEGRATIONS
    assert frozenset(i.key_target for i in integration_registry.REGISTRY) == {
        f"daimon:integration/{key}" for key in spaces.INTEGRATIONS
    }
    for row in integration_registry.REGISTRY:
        assert all(tool.startswith(f"{row.key}_") for tool in row.tools), row.key
        assert row.writes <= row.tools and set(row.confirmed) <= row.writes, row.key
    assert BUILTIN_INTEGRATION_TOOLS == integration_registry.TOOLS
    assert integration_registry.CONFIRMED.items() <= tool_safety.CONFIRMED_DAIMON_TOOLS.items()


async def test_today_s_key_home_holds_no_integration_key_for_anyone(
    db_session: AsyncSession,
) -> None:
    """Before Spaces no built-in integration has a key: not an agent's row at its key
    target, not anyone's, anywhere. Servers' keys stay by agent, and a row at an
    integration's key target is never listed as a server (`stores.key_targets`)."""
    tenant = (await make_tenant(db_session)).id
    agent = derive_agent_uuid(tenant_id=tenant, ma_agent_id="agent_a")
    for url in ("daimon:integration/hubspot", "https://elsewhere.example/mcp"):
        db_session.add(
            AgentMcpCredential(
                id=uuid.uuid4(),
                tenant_id=tenant,
                agent_id=agent,
                mcp_server_url=url,
                encrypted_token=b"k",
            )
        )
    await db_session.flush()
    home = key_home.AGENT_KEY_HOME
    asks: list[KeyAsk] = [
        KeyPlace(tenant, "discord", "C1", uuid.uuid4()),
        KeyPlace(tenant, "discord", None, uuid.uuid4()),
        KeyPlace.listing(FeaturePlace(tenant, "discord", "C1", agent_id="agent_a")),
    ]
    old = SavedKey({"token": "t"}, "shared", "v1")
    for ask in asks:
        assert await key_home.key_home(db_session, tenant) is home
        assert await key_home.saved_integrations(db_session, ask) == frozenset()
        for integration in spaces.INTEGRATIONS:
            assert await key_home.saved_key(db_session, ask, integration) == NoKey()
            assert not await home.replace_key(db_session, ask, integration, old, {"token": "u"})
    assert (await home.credential_urls(db_session, tenant, {agent: ()}))[agent] == {
        "https://elsewhere.example/mcp",
    }


class _SpacesHome:
    """A Spaces key home in miniature: keys saved for (room, person); None is shared."""

    def __init__(self, saved: dict[tuple[str | None, uuid.UUID | None, str], SavedKey]) -> None:
        self.saved = saved

    def _find(self, ask: KeyAsk, integration: str) -> SavedKey | None:
        own = None if ask.hide_personal else self.saved.get((ask.room_id, ask.person, integration))
        return own or self.saved.get((ask.room_id, None, integration))

    async def saved_integrations(self, session: AsyncSession, ask: KeyAsk) -> frozenset[str]:
        return frozenset(i for i in spaces.INTEGRATIONS if self._find(ask, i))

    async def saved_key(
        self, session: AsyncSession, ask: KeyAsk, integration: str
    ) -> SavedKey | NoKey:
        return self._find(ask, integration) or NoKey(kept_apart=True)

    async def replace_key(
        self, session: AsyncSession, ask: KeyAsk, integration: str, old: SavedKey,
        values: Mapping[str, Any],
    ) -> bool:  # fmt: skip
        if self._find(ask, integration) != old:
            return False
        whose = (ask.room_id, ask.person if old.whose == "person" else None, integration)
        self.saved[whose] = SavedKey(values, old.whose, old.version + "+")
        return True

    async def credential_urls(
        self, session: AsyncSession, tenant_id: uuid.UUID, agents: Mapping[uuid.UUID, object]
    ) -> dict[uuid.UUID, frozenset[str]]:
        return {}

    async def tool_rules(
        self, session: AsyncSession, tenant_id: uuid.UUID, agents: Mapping[str, str]
    ) -> list[AgentToolRule]:
        return []


async def test_a_key_home_answers_for_the_person_and_room_it_was_saved_for(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two people in the same private room are told apart; the home is asked only where
    `spaces` is On, and the shared listing never sees a person's own sign-in."""
    ana, ben = uuid.uuid4(), uuid.uuid4()
    hers = SavedKey({"token": "ana"}, "person", "v1")
    team = SavedKey({"token": "team"}, "shared", "v1")
    fake = _SpacesHome({("C1", ana, "hubspot"): hers, ("C2", None, "notion"): team})
    home: KeyHome = fake
    monkeypatch.setattr(space_access, "KEY_HOME", home)

    off = (await make_tenant(db_session, workspace_id="off")).id
    assert (
        await key_home.saved_key(db_session, KeyPlace(off, "slack", "C1", ana), "hubspot")
        == NoKey()
    )

    tenant = (await make_tenant(db_session, workspace_id="on")).id
    await _set(db_session, tenant, "spaces", "on")
    in_c1 = KeyPlace(tenant, "slack", "C1", ana)
    assert await key_home.saved_key(db_session, in_c1, "hubspot") == hers
    assert await key_home.saved_key(
        db_session, KeyPlace(tenant, "slack", "C1", ben), "hubspot"
    ) == NoKey(kept_apart=True)
    assert await key_home.saved_key(
        db_session, KeyPlace(tenant, "slack", "C2", ana), "hubspot"
    ) == NoKey(kept_apart=True)
    assert (
        await key_home.saved_key(db_session, KeyPlace(tenant, "slack", "C2", ben), "notion") == team
    )
    listing = KeyPlace.listing(FeaturePlace(tenant, "slack", "C1"))
    assert await key_home.saved_integrations(db_session, listing) == frozenset()
    assert await key_home.saved_integrations(db_session, in_c1) == {"hubspot"}

    assert await key_home.replace_key(db_session, in_c1, "hubspot", hers, {"token": "renewed"})
    assert not await key_home.replace_key(db_session, in_c1, "hubspot", hers, {"token": "late"})
    renewed = await key_home.saved_key(db_session, in_c1, "hubspot")
    assert isinstance(renewed, SavedKey) and renewed.values == {"token": "renewed"}


async def test_a_signed_room_is_the_spaces_answer_only_where_spaces_is_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = (await make_tenant(db_session)).id
    await db_session.commit()
    destination = {"place_type": "channel", "channel_id": "C1"}
    at = CallPlace(tenant, "routine", "slack", "channel", None, "U1", "C1")
    asked: list[CallPlace] = []

    class _Spaces:
        async def room_at(self, _: object, place: CallPlace, **__: object) -> SignedRoom:
            asked.append(place)
            return "team"

    async def room() -> tuple[str, SignedRoom] | None:
        snapshot.CACHE.clear()
        return await routine_room(
            db_session_factory,
            tenant_id=tenant,
            platform="slack",
            destination=destination,
            person=None,
            now=NOW,
            switch=Switch.read(db_session_factory, None, tenant_id=tenant, platform="slack"),
            at=at,
        )

    monkeypatch.setattr(space_access, "SIGNED_ROOM", None)
    assert await room() is None, "no answer set: off Discord names no room"
    monkeypatch.setattr(space_access, "SIGNED_ROOM", _Spaces())
    assert await room() is None, "spaces Off"
    await _set(db_session, tenant, "spaces", "shadow")
    await db_session.commit()
    assert await room() is None, "Report only"
    assert asked == [], "below On the answer is never asked"
    await db_session.execute(delete(FeatureValue))
    await _set(db_session, tenant, "spaces", "on")
    await db_session.commit()
    assert await room() == ("C1", "team")
    assert asked == [at], "for the place the caller verified"


async def test_who_is_linked_to_github_is_read_from_the_identity_home_only_where_the_switch_is_on(
    db_session: AsyncSession,
) -> None:
    """An imported tie with no sign-in is the one link only the identity home holds, so the
    answer shows which home was read."""
    for value in ("off", "shadow", "on"):
        row = await make_tenant(db_session, workspace_id=f"gh-{value}")
        tenant, account = row.id, (await make_account(db_session, tenant=row)).id
        number = {"off": 61, "shadow": 62, "on": 63}[value]
        db_session.add(
            AccountExternalId(
                tenant_id=tenant,
                account_id=account,
                kind="github",
                value=str(number),
                label="imported",
                how="imported",
            )
        )
        await _set(db_session, tenant, "github_user_access", value)
        found = await github_links.linked_github_identity(db_session, account_id=account)
        assert found == (number if value == "on" else None), value
        assert await github_links.account_link_status(db_session, account_id=account) is None


async def test_an_integration_with_no_key_in_reach_offers_no_tools_where_the_switch_is_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = (
        Integration("hubspot", tools=frozenset({"hubspot_find"}), person_sign_in=True),
        Integration("notion", tools=frozenset({"notion_find"})),
        Integration("dub", tools=frozenset({"dub_find"})),
    )
    monkeypatch.setattr(integration_registry, "REGISTRY", rows)
    monkeypatch.setattr(space_access, "KEY_HOME", _SpacesHome({("C1", None, "dub"): _TEAM}))

    async def workspace(value: str) -> FeaturePlace:
        tenant = (await make_tenant(db_session, workspace_id=value)).id
        await _set(db_session, tenant, "builtin_integrations", value)
        await _set(db_session, tenant, "spaces", "on")
        await db_session.commit()
        return FeaturePlace(tenant, "discord", "C1", agent_id="agent_a")

    keys = ("builtin_integrations",)
    shadow = await resolve_features(db_session_factory, None, await workspace("shadow"), keys=keys)
    assert shadow.integrations_saved is None, "Report only reads no keys"
    assert SessionToolset.of(shadow, {}).keyless_tools == frozenset()

    on = await resolve_features(db_session_factory, None, await workspace("on"), keys=keys)
    assert on.integrations_saved == {"dub"}
    toolset = SessionToolset.of(on, {})
    assert toolset.keyless_tools == {"notion_find"}, "a person's own sign-in is asked for later"
    assert "notion_find" in toolset.hidden_daimon_tools and toolset.changes


def _function(path: str, name: str) -> ast.FunctionDef | ast.AsyncFunctionDef:
    tree = ast.parse((ROOT / "packages" / path).read_text())
    [found] = [
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef) and n.name == name
    ]
    return found


def _calls_switch_on(node: ast.AST) -> bool:
    return isinstance(node, ast.Call) and (
        getattr(node.func, "id", getattr(node.func, "attr", None)) == "switch_on"
    )


def _on_problems(hook: ast.AST) -> list[str]:
    """Why `hook` may open on something other than On: a comparison with "on" that is not
    `<x>.value == "on"`, a read of `.on`, or no test for On at all."""
    problems: list[str] = []
    tests_on = False
    for node in ast.walk(hook):
        if isinstance(node, ast.Attribute) and node.attr == "on":
            problems.append(f"line {node.lineno}: reads .on")
        if _calls_switch_on(node):
            tests_on = True
        if isinstance(node, ast.Compare) and any(
            isinstance(side, ast.Constant) and side.value == "on"
            for side in (node.left, *node.comparators)
        ):
            equal = [type(op) for op in node.ops] == [ast.Eq]
            of_value = isinstance(node.left, ast.Attribute) and node.left.attr == "value"
            if equal and of_value:
                tests_on = True
            else:
                problems.append(f"line {node.lineno}: {ast.unparse(node)}")
    return problems if tests_on else [*problems, "never tests On"]


def _keys_in(node: ast.AST, where: str) -> Iterator[tuple[str, ast.Constant]]:
    """Each staged switch key under `node`, with the function it is in."""
    for child in ast.iter_child_nodes(node):
        if isinstance(child, ast.Constant) and child.value in STAGED_SWITCHES:
            yield where, child
        named = isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef)
        yield from _keys_in(child, child.name if named else where)  # pyright: ignore[reportAttributeAccessIssue]


def _staged_keys() -> Iterator[tuple[str, str, int, bool]]:
    """Each staged switch key in product code that is not a docstring: (file, function,
    line, whether it is an argument of `switch_on`)."""
    files = [
        *(ROOT / "packages/core").glob("daimon/**/*.py"),
        *(ROOT / "packages/adapters").glob("*/daimon/**/*.py"),
    ]
    for file in sorted(files):
        text = file.read_text()
        if not any(f"{q}{key}{q}" in text for key in STAGED_SWITCHES for q in "'\""):
            continue  # a cheap pass first: the key in either quote
        path = str(file.relative_to(ROOT / "packages"))
        tree = ast.parse(text)
        docs = {id(n.value) for n in ast.walk(tree) if isinstance(n, ast.Expr)}
        through = {id(a) for n in ast.walk(tree) if _calls_switch_on(n) for a in n.args}  # pyright: ignore[reportAttributeAccessIssue]
        for where, key in _keys_in(tree, "<module>"):
            if id(key) not in docs:
                yield path, where, key.lineno, id(key) in through


def test_every_staged_switch_is_read_through_switch_on() -> None:
    """Found from the code: a staged switch's key goes to `switch_on`, or it is in `UNGATED`
    with its reason, and a function that reads it another way passes the hook test."""
    found = list(_staged_keys())
    stray = [
        f"{path}:{line} ({where})"
        for path, where, line, through in found
        if not through and (path, where) not in UNGATED
    ]
    assert not stray, f"read a staged switch through switch_on, or list it in UNGATED: {stray}"
    stale = set(UNGATED) - {(path, where) for path, where, _, _ in found}
    assert not stale, f"no longer names a staged switch: {stale}"
    readers = {SWITCH_ON, *(m.read_by for m in UNGATED.values() if m.read_by)}
    readers |= {(p, w) for p, w, _, through in found if through and w != "<module>"}
    for path, name in sorted(readers):
        assert not _on_problems(_function(path, name)), (path, name, _on_problems(_function(path, name)))  # fmt: skip


@pytest.mark.parametrize(
    ("body", "opens_only_at_on"),
    [
        ('return f.value == "on"', True),
        ('return await switch_on(s, t, "spaces")', True),
        ('return f.value != "on"', False),
        ('return f.value in ("on", "shadow")', False),
        ('return "on" == f.value', False),
        ("return f.on", False),
        ('return f.value == "on" or g.on', False),
        ("return True", False),
    ],
)
def test_the_hook_test_rejects_any_other_reading_of_on(body: str, opens_only_at_on: bool) -> None:
    """`.on` is true for every value but off and hidden, so for Report only (`shadow`) too,
    which must change nothing."""
    hook = ast.parse(f"async def hook(f, g, s, t):\n    {body}\n")
    assert (not _on_problems(hook)) is opens_only_at_on
