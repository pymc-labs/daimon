"""The one allow-list rule for signed-identity servers: names, ids and renames."""

from __future__ import annotations

import ast
import uuid
from pathlib import Path

import pytest
from daimon.core.config import SignedIdentityServer
from daimon.core.signed_server_access import list_refusal, rename_refusal
from pydantic import ValidationError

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
        (("Before",), "before", "after", None),
        (("unrelated",), "before", "after", None),
    ],
    ids=[
        "old name only",
        "old name left beside the id",
        "new name already listed for someone",
        "new name listed, agent listed by id",
        "id only",
        "a name in another case is another name",
        "not listed",
    ],
)
def test_a_rename_is_refused_when_it_would_lock_out_or_let_in(
    agents: tuple[str, ...], old: str, new: str, says: str | None
) -> None:
    message = rename_refusal(
        [_server(*agents)], workspace=_WORKSPACE, old=(old,), new=new, agent_id=_ID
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
            [elsewhere, unlisted], workspace=_WORKSPACE, old=("before",), new="after", agent_id=_ID
        )
        is None
    )


def test_a_rename_checks_every_name_the_agent_answers_to() -> None:
    message = rename_refusal(
        [_server("Researcher")],
        workspace=_WORKSPACE,
        old=("Helper", "Researcher"),
        new="after",
        agent_id=_ID,
    )

    assert message is not None and "'Researcher'" in message


def test_only_the_canonical_36_character_form_is_an_id() -> None:
    server = _server(_ID.hex, f"{{{_ID}}}", f"urn:uuid:{_ID}")

    assert not server.lists_agent(name="x", agent_id=_ID), "32 digits, braces and urn stay names"
    assert server.lists_agent(name=_ID.hex, agent_id=None), "and match the name they spell"
    assert _server(str(_ID)).lists_agent(name="x", agent_id=_ID)


@pytest.mark.parametrize(
    "entry",
    [
        "agent_011CZkYpogX7uDKUyvBhD5PS",
        "sh_agent_01KD7Z3M9QH5W2X8B4N6R0T1VC",
        "dm_agent_01KD7Z3M9QH5W2X8B4N6R0T1VC",
    ],
)
def test_an_entry_that_is_a_provider_agent_id_stops_startup_and_names_the_id_wanted(
    entry: str,
) -> None:
    with pytest.raises(ValidationError, match="daimon mcp signed-pairs"):
        _server(entry)


@pytest.mark.parametrize(
    "name",
    [
        "agent_researcher",
        "agent_infrastructure",
        "agent-01",
        "Agent",
        "dm_agent_helper",
        "sh_agent_1",
    ],
)
def test_an_agent_name_that_only_starts_like_a_provider_id_is_still_a_name(name: str) -> None:
    assert _server(name).lists_agent(name=name, agent_id=None)


# Doors keep their own name rule: a door's list is read by name at every step of its signed
# write path, and `rename_refusal` is not asked for them. These files read a door's
# (or a door's declaration's) list; any other file that looks a name up in an `agents` list is
# a miss, since the answer then ignores ids.
_DOOR_FILES = {
    "agent_company_data.py",
    "approvals.py",
    "door_comparison.py",
    "door_decision.py",
    "door_issue.py",
    "door_registration.py",
    "door_routine.py",
    "door_selection.py",
    "mcp_auth.py",
    "personal_tools.py",
    "signed_evidence.py",
    "swap.py",
    "swap_spaces.py",
}


# The variable names the code gives a server entry (ordinary or door).
_ENTRY_NAMES = {"server", "door", "declaration", "registration", "entry"}


def _is_entry_agents(node: ast.expr) -> bool:
    """`<entry>.agents`, alone or as `(<entry>.agents or ())`."""
    if isinstance(node, ast.BoolOp):
        return any(_is_entry_agents(value) for value in node.values)
    return (
        isinstance(node, ast.Attribute)
        and node.attr == "agents"
        and isinstance(node.value, ast.Name)
        and node.value.id in _ENTRY_NAMES
    )


def _name_lookups(*roots: Path) -> set[str]:
    found: set[str] = set()
    paths = [path for root in roots for path in root.rglob("*.py")]
    for path in paths:
        if "tests" in path.parts or ".venv" in path.parts:
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Compare) and any(
                isinstance(op, ast.In | ast.NotIn) and _is_entry_agents(right)
                for op, right in zip(node.ops, node.comparators, strict=True)
            ):
                found.add(path.name)
    return found


def test_no_path_looks_a_name_up_in_a_servers_agent_list_outside_the_one_rule() -> None:
    packages = Path(__file__).resolve().parents[2]
    found = _name_lookups(packages / "core" / "daimon", packages / "adapters")

    assert not found - _DOOR_FILES, "ask `server.lists_agent` instead of `in <entry>.agents`"
    assert not _DOOR_FILES - found, "a file that no longer looks a name up leaves the list"
