"""The one allow-list rule for signed-identity servers: names, ids and renames."""

from __future__ import annotations

import ast
import uuid
from pathlib import Path

import pytest
from daimon.core.config import SignedIdentityServer
from daimon.core.signed_server_access import list_refusal, rename_refusal

_ID = uuid.uuid4()
_WORKSPACE = "discord:guild-1"


def _server(*agents: str, workspaces: tuple[str, ...] = (_WORKSPACE,)) -> SignedIdentityServer:
    return SignedIdentityServer(
        name="tools",
        url="https://tools.example.com/mcp",
        auth="bearer",
        workspaces=frozenset(workspaces),
        agents=agents or ("someone-else",),
    )


async def _seeded() -> bool:
    return False


async def _refusal(server: SignedIdentityServer, name: str, agent_id: uuid.UUID | None):
    return await list_refusal(
        server,
        workspace=_WORKSPACE,
        agent_name=name,
        agent_id=agent_id,
        is_seeded=_seeded,
        must_be_named=True,
    )


@pytest.mark.parametrize("entry", [str(_ID), str(_ID).upper()], ids=["lower", "upper"])
async def test_an_id_entry_lets_the_agent_in_under_any_name(entry: str) -> None:
    server = _server(entry)

    assert await _refusal(server, "before", _ID) is None, "the old name"
    assert await _refusal(server, "after", _ID) is None, "the new name"
    assert await _refusal(server, "after", uuid.uuid4()) == "agent_not_allowed", "another agent"
    assert await _refusal(server, "after", None) == "agent_not_allowed", "no id known"


async def test_an_entry_that_is_an_id_never_matches_a_name() -> None:
    server = _server(str(_ID))

    assert await _refusal(server, str(_ID), uuid.uuid4()) == "agent_not_allowed"
    assert not server.lists_agent(name=str(_ID), agent_id=None)


async def test_a_name_entry_does_not_follow_a_rename() -> None:
    server = _server("before")

    assert await _refusal(server, "before", _ID) is None
    assert await _refusal(server, "after", _ID) == "agent_not_allowed"


@pytest.mark.parametrize(
    ("agents", "old", "new", "says"),
    [
        (("before",), "before", "after", "before"),
        (("before", str(_ID)), "before", "after", "before"),
        (("after",), "before", "after", "after"),
        (("after", str(_ID).upper()), "before", "after", None),
        ((str(_ID),), "before", "after", None),
        (("unrelated",), "before", "after", None),
    ],
    ids=[
        "old name only",
        "old name left beside the id",
        "new name already listed for someone",
        "new name listed, agent listed by id",
        "id only",
        "not listed",
    ],
)
def test_a_rename_is_refused_when_it_would_lock_out_or_let_in(
    agents: tuple[str, ...], old: str, new: str, says: str | None
) -> None:
    message = rename_refusal(
        [_server(*agents)], workspace=_WORKSPACE, old=old, new=new, agent_id=_ID
    )

    if says is None:
        assert message is None
    else:
        assert message is not None
        assert "'tools'" in message and f"'{says}'" in message
        assert str(_ID) in message, "the id to list is named"


def test_a_server_of_another_workspace_or_with_no_list_never_refuses_a_rename() -> None:
    elsewhere = _server("before", workspaces=("discord:other",))
    unlisted = SignedIdentityServer(
        name="open", url="https://open.example.com/mcp", issuer="daimon", audience="open"
    )

    assert (
        rename_refusal(
            [elsewhere, unlisted], workspace=_WORKSPACE, old="before", new="after", agent_id=_ID
        )
        is None
    )


# Doors (`door_*`, cutover) keep their own name rule: a door's list is read by name at every
# step of its signed write path, and `rename_refusal` is not asked for them.
_DOORS = {"door_issue.py"}


def test_no_path_looks_a_name_up_in_a_servers_agent_list_outside_the_one_rule() -> None:
    core = Path(__file__).resolve().parents[1] / "daimon" / "core"
    found: set[str] = set()
    for path in core.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Compare) and any(
                isinstance(op, ast.In | ast.NotIn)
                and isinstance(right, ast.Attribute)
                and right.attr == "agents"
                and isinstance(right.value, ast.Name)
                and right.value.id == "server"
                for op, right in zip(node.ops, node.comparators, strict=True)
            ):
                found.add(path.name)

    assert found <= _DOORS, "ask `server.lists_agent` instead of `in server.agents`: " + ", ".join(
        sorted(found - _DOORS)
    )
