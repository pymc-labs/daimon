"""The seam hooks a staged switch's build fills: each changes nothing until its switch is On.

`switch_on` is the one test: Report only (`shadow`) counts as Off. The hooks are the key
home (`key_home`) and the signed `room` claim (`signed_room`). The MCP packs and the
scheduler loops have their own tests in their adapters.
"""

from __future__ import annotations

import ast
import uuid
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pytest
from daimon.core import key_home, space_access
from daimon.core._models import AgentMcpCredential, FeatureValue
from daimon.core.features.staged import STAGED_SWITCHES, StagedSwitch, switch_on
from daimon.core.key_home import KeyHome
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.signed_room import SignedRoom, routine_room
from daimon.core.stores.agent_tool_rules import AgentToolRule
from daimon.testing.factories import make_tenant
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 12, 13, tzinfo=UTC)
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
    ("adapters/discord/daimon/adapters/discord/audience_raw.py", "raw_facts_wanted"): Mention(
        "Discord's raw facts are written from Report only, so Report only measures on what On "
        "reads; they change nothing a person sees "
        "(`adapters/discord/tests/test_audience_raw.py`)"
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
    assert set(STAGED_SWITCHES) == {"spaces", "github_user_access"}
    tenant = (await make_tenant(db_session)).id
    assert not await switch_on(db_session, tenant, "spaces"), "Off by default"
    await _set(db_session, tenant, "spaces", "shadow")
    assert not await switch_on(db_session, tenant, "spaces"), "Report only changes nothing"
    await _set(db_session, tenant, "github_user_access", "on")
    assert await switch_on(db_session, tenant, "github_user_access")
    assert not await switch_on(db_session, uuid.uuid4(), "github_user_access"), "no workspace"


async def test_today_s_key_home_keeps_servers_keys_by_agent(db_session: AsyncSession) -> None:
    """Before Spaces a server's key belongs to an agent, whoever asks and wherever."""
    tenant = (await make_tenant(db_session)).id
    agent = derive_agent_uuid(tenant_id=tenant, ma_agent_id="agent_a")
    for url in ("https://one.example/mcp", "https://elsewhere.example/mcp"):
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
    assert await key_home.key_home(db_session, tenant) is key_home.AGENT_KEY_HOME
    got = await key_home.AGENT_KEY_HOME.credential_urls(db_session, tenant, {agent: ()})
    assert got[agent] == {"https://one.example/mcp", "https://elsewhere.example/mcp"}


class _SpacesHome:
    """A Spaces key home in miniature: it holds a key for a server nobody else has."""

    async def credential_urls(
        self, session: AsyncSession, tenant_id: uuid.UUID, agents: Mapping[uuid.UUID, object]
    ) -> dict[uuid.UUID, frozenset[str]]:
        return {agent: frozenset({"https://spaces.example/mcp"}) for agent in agents}

    async def tool_rules(
        self, session: AsyncSession, tenant_id: uuid.UUID, agents: Mapping[str, str]
    ) -> list[AgentToolRule]:
        return []


async def test_the_spaces_key_home_answers_only_where_spaces_is_on(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The Spaces home is asked only where `spaces` is On; Off and Report only keep today's."""
    home: KeyHome = _SpacesHome()
    off = (await make_tenant(db_session, workspace_id="off")).id
    tenant = (await make_tenant(db_session, workspace_id="on")).id
    await _set(db_session, tenant, "spaces", "on")
    assert await key_home.key_home(db_session, tenant) is key_home.AGENT_KEY_HOME, "no hook yet"
    monkeypatch.setattr(space_access, "KEY_HOME", home)
    assert await key_home.key_home(db_session, off) is key_home.AGENT_KEY_HOME
    assert await key_home.key_home(db_session, tenant) is home


async def test_a_signed_room_is_the_spaces_answer_only_where_spaces_is_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = (await make_tenant(db_session)).id
    await db_session.commit()
    destination = {"place_type": "channel", "channel_id": "C1"}

    class _Spaces:
        async def routine_room(self, *_: object, **__: object) -> tuple[str, SignedRoom]:
            return "C1", "team"

    async def room() -> tuple[str, SignedRoom] | None:
        return await routine_room(
            db_session_factory,
            tenant_id=tenant,
            platform="slack",
            destination=destination,
            person=None,
            now=NOW,
        )

    assert await room() is None, "no hook: off Discord names no room"
    monkeypatch.setattr(space_access, "SIGNED_ROOM", _Spaces())
    assert await room() is None, "spaces Off"
    await _set(db_session, tenant, "spaces", "shadow")
    await db_session.commit()
    assert await room() is None, "Report only"
    await db_session.execute(delete(FeatureValue))
    await _set(db_session, tenant, "spaces", "on")
    await db_session.commit()
    assert await room() == ("C1", "team")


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
