"""The seam hooks a staged switch's build fills: each changes nothing until its switch is On.

`switch_on` is the one test: Report only (`shadow`) counts as Off. The hook here is the key
home (`key_home`); the Spaces decision (`place_decision`) has its own tests, as do the MCP
packs and the scheduler loops in their adapters.
"""

from __future__ import annotations

import ast
import uuid
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest
from daimon.core import key_home, space_access
from daimon.core._models import AgentMcpCredential, FeatureValue
from daimon.core.features.staged import STAGED_SWITCHES, StagedSwitch, switch_on
from daimon.core.key_home import KeyHome
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.agent_tool_rules import AgentToolRule
from daimon.testing.factories import make_tenant
from daimon.testing.source_scan import (
    REPO_ROOT,
    is_value_on_test,
    loose_value_tests,
    on_reads,
    sample_findings,
)
from sqlalchemy.ext.asyncio import AsyncSession

NOW = datetime(2026, 12, 13, tzinfo=UTC)

#: The file of `switch_on`, the one test of On.
STAGED = "core/daimon/core/features/staged.py"


@dataclass(frozen=True)
class Mention:
    """A file that holds a staged switch's key outside a `switch_on(...)` call, and why."""

    reason: str
    read_by: str | None = None
    """The file that reads the switch this names, held to the same test as a hook."""


#: Every file that holds a staged switch's key outside a `switch_on(...)` call, found by
#: `test_every_staged_switch_is_read_through_switch_on`.
UNGATED: dict[str, Mention] = {
    "core/daimon/core/_models.py": Mention("the `spaces` table's name"),
    "core/daimon/core/capability_tools.py": Mention(
        "the tools each switch offers; the feature gate hides and refuses them below On "
        "(`hides_tools`, `features/test_session_toolset.py`)"
    ),
    "core/daimon/core/erasure.py": Mention(
        "the erasure entry for the person's cached GitHub access, run whatever the switch "
        "says: a cache filled while `github_user_access` was Report only is still the person's"
    ),
    "core/daimon/core/features/registry.py": Mention("declares the switches"),
    STAGED: Mention("names the staged switches"),
    "core/daimon/core/spaces.py": Mention(
        "the access policy's and the Spaces file's `spaces:` key"
    ),
    "core/daimon/core/access_policy.py": Mention(
        "the access policy's `spaces` field, put in its `space_order`"
    ),
    "core/daimon/core/stores/access_policy.py": Mention("the access policy's `spaces` field"),
    "core/daimon/core/connections/access.py": Mention(
        "the access policy's `spaces` field, where a data server is shared with a Space. Who "
        "belongs to one is `decide_operation`'s answer, which reads the switch"
    ),
    "core/daimon/core/personal_access.py": Mention(
        "policy fields and the effective Spaces value from the fixed confirmation statement",
        read_by="core/daimon/core/personal_access.py",
    ),
    "core/daimon/core/stores/personal_evidence.py": Mention(
        "Space identities and the workspace switch inputs observed with the original proof",
        read_by="core/daimon/core/personal_access.py",
    ),
    "adapters/cli/daimon/adapters/cli/commands/spaces.py": Mention(
        "the Spaces file's `spaces:` key; the commands read the switch with `spaces_on`"
    ),
    "adapters/cli/daimon/adapters/cli/commands/cutover/swap_spaces.py": Mention(
        "the access policy's `spaces` field, which the swap preview reports. "
        "It reads the switch with `spaces_on` and changes nothing"
    ),
    "adapters/cli/daimon/adapters/cli/main.py": Mention(
        "the `daimon spaces` group's name; the group runs before On on purpose "
        "(`adapters/cli/tests/commands/test_staged_groups.py`)"
    ),
    "adapters/discord/daimon/adapters/discord/audience_raw.py": Mention(
        "Discord's raw facts are written from Report only, so Report only measures on what On "
        "reads; they change nothing a person sees "
        "(`adapters/discord/tests/test_audience_raw.py`)"
    ),
    "adapters/scheduler/daimon/adapters/scheduler/staged.py": Mention(
        "a loop's switch", read_by="adapters/scheduler/daimon/adapters/scheduler/staged.py"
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


def _calls_switch_on(node: ast.AST) -> bool:
    return isinstance(node, ast.Call) and (
        getattr(node.func, "id", getattr(node.func, "attr", None)) == "switch_on"
    )


def _on_problems(hook: ast.AST) -> list[str]:
    """Why `hook` (a reader's whole file) may open on something other than On: a comparison
    of a `.value` with "on" that is not `<x>.value == "on"`, a read of `.on`, or no test for
    On at all. Other comparisons with "on" (an audience hold's mode) are not a switch's."""
    problems = [f"reads .on: {ast.unparse(node)}" for node in on_reads(hook, STAGED_SWITCHES)]
    problems += [ast.unparse(node) for node in loose_value_tests(hook)]
    tests_on = any(_calls_switch_on(n) or is_value_on_test(n) for n in ast.walk(hook))
    return problems if tests_on else [*problems, "never tests On"]


def _staged_keys() -> Iterator[tuple[str, int, bool]]:
    """Each staged switch key in product code that is not a docstring: (file, line, whether
    it is an argument of `switch_on`)."""
    files = [
        *(REPO_ROOT / "packages/core").glob("daimon/**/*.py"),
        *(REPO_ROOT / "packages/adapters").glob("*/daimon/**/*.py"),
    ]
    for file in sorted(files):
        text = file.read_text()
        if not any(f"{q}{key}{q}" in text for key in STAGED_SWITCHES for q in "'\""):
            continue  # a cheap pass first: the key in either quote
        path = str(file.relative_to(REPO_ROOT / "packages"))
        tree = ast.parse(text)
        # A bare string statement: a docstring, or the note under a field.
        prose = {
            id(n.value)
            for n in ast.walk(tree)
            if isinstance(n, ast.Expr)
            and isinstance(n.value, ast.Constant)
            and isinstance(n.value.value, str)
        }
        through = {id(a) for n in ast.walk(tree) if _calls_switch_on(n) for a in n.args}  # pyright: ignore[reportAttributeAccessIssue]
        for key in ast.walk(tree):
            staged = isinstance(key, ast.Constant) and key.value in STAGED_SWITCHES
            if staged and id(key) not in prose:
                yield path, key.lineno, id(key) in through


def test_every_staged_switch_is_read_through_switch_on() -> None:
    """Found from the code: a staged switch's key goes to `switch_on`, or its file is in
    `UNGATED` with its reason, and every file that reads a switch passes the hook test."""
    found = list(_staged_keys())
    preview = "adapters/cli/daimon/adapters/cli/commands/cutover/swap_spaces.py"
    tree = ast.parse((REPO_ROOT / "packages" / preview).read_text())
    assert any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "spaces_on"
        for node in ast.walk(tree)
    )
    reason = UNGATED[preview].reason
    assert "spaces_on" in reason
    assert "reads no switch" not in reason
    expected_personal = {
        "core/daimon/core/personal_access.py": [
            ("_placement", "spaces"),
            ("_placement", "spaces"),
            ("_policy_spaces", "spaces"),
            ("_policy_spaces", "spaces"),
            ("_switch_is_on", "spaces"),
        ],
        "core/daimon/core/stores/personal_evidence.py": [
            ("", "spaces"),
            ("_comparison", "spaces"),
        ],
    }
    for path, expected in expected_personal.items():
        tree = ast.parse((REPO_ROOT / "packages" / path).read_text())
        actual = sorted(
            (getattr(scope, "name", ""), node.value)
            for scope in tree.body
            for node in ast.walk(scope)
            if isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and node.value in STAGED_SWITCHES
        )
        assert actual == expected, (path, actual)
        if path.endswith("/personal_access.py"):
            (reader,) = (
                node
                for node in tree.body
                if isinstance(node, ast.FunctionDef) and node.name == "_switch_is_on"
            )
            assert not _on_problems(reader)
    ungated = {path for path, _, through in found if not through}
    stray = sorted(ungated - set(UNGATED))
    assert not stray, (
        f"read a staged switch through switch_on, or list the file in UNGATED: {stray}"
    )
    stale = sorted(set(UNGATED) - ungated)
    assert not stale, f"no longer names a staged switch outside switch_on: {stale}"
    readers = {STAGED, *(m.read_by for m in UNGATED.values() if m.read_by)}
    readers |= {path for path, _, through in found if through}
    for path in sorted(readers):
        problems = _on_problems(ast.parse((REPO_ROOT / "packages" / path).read_text()))
        assert not problems, (path, problems)


@pytest.mark.parametrize(
    ("body", "opens_only_at_on"),
    [
        ('return f.value == "on"', True),
        ('return await switch_on(s, t, "spaces")', True),
        ('return f.value != "on"', False),
        ('return f.value in ("on", "shadow")', False),
        ('return "on" == f.value', True),
        ("return f.on", False),
        ('return f.value == "on" or g.on', False),
        ("return True", False),
        ('return f.value == "on" and mode != "on"', True),
        ('return f.value == "on"\n\ndef other(f):\n    return f.on', False),
        ('return f.value == "on"\n\ndef other(f):\n    return f.value in ("on", "shadow")', False),
        ('return f.value == "on" or g.value in ("on", "shadow")', False),
        ('return f.value == "on" or g.value in ["shadow", "on"]', False),
        ('g.on = True\n    return f.value == "on"', True),
        ('return f.value == "on" and g.on("outbound_reach")', True),
        ('return f.value == "on" and g.on("spaces")', False),
        ('return f.value == "on" and self.on', True),
    ],
    ids=[
        "value-is-on",
        "switch-on",
        "value-is-not-on",
        "value-in-on-and-shadow",
        "on-on-the-left",
        "reads-on",
        "reads-on-too",
        "no-test",
        "another-setting-s-mode",
        "another-function-of-the-file-reads-on",
        "another-function-of-the-file-tests-on-and-shadow",
        "a-valid-test-or-a-loose-one",
        "a-loose-one-in-a-list",
        "sets-on",
        "on-of-another-key",
        "on-of-the-switch-s-key",
        "an-object-s-own-on",
    ],
)
def test_the_hook_test_rejects_any_other_reading_of_on(body: str, opens_only_at_on: bool) -> None:
    """`.on` is true for every value but off and hidden, so for Report only (`shadow`) too,
    which must change nothing."""
    problems = sample_findings(_on_problems, f"async def hook(f, g, s, t):\n    {body}\n")
    assert (not problems) is opens_only_at_on
