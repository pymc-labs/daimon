"""Who may create an agent is decided once, in `agent_lifecycle.agent_creation`.

The platform tables are beside each platform's form. Here: the answer itself, and two lists
found from the code, so a new way to make an agent, or a new caller that passes "the operator,
no person", fails until someone says here why it may.
"""

from __future__ import annotations

import ast
import re
import uuid
from pathlib import Path

import pytest
from daimon.core.agent_lifecycle import AgentDiscardFailedError, agent_creation
from daimon.core.authz import Subject
from daimon.core.errors import UserFacingError
from daimon.core.mux_backend import resource_scope
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic

OUTSIDE = "Only the team here can create an agent. Ask someone on the team."
NOT_KNOWN = "I couldn't check your access just now.\n\nTry again in a minute."


@pytest.mark.parametrize(
    ("subject", "refusal"),
    [
        (Subject(platform_user_id="1"), None),
        (Subject(platform_user_id="1", is_admin=True), None),
        (Subject(platform_user_id="1", via_agent_key=True), None),
        (Subject(is_admin=True, operator=True), None),
        (Subject(platform_user_id="1", client=True), OUTSIDE),
        (Subject(platform_user_id="1", client=True, membership_lookup_failed=True), NOT_KNOWN),
    ],
    ids=["staff", "admin", "agent-key", "operator", "outside", "not-known"],
)
async def test_the_rule_is_asked_before_anything_is_made(
    subject: Subject, refusal: str | None
) -> None:
    told, began = None, False
    try:
        async with agent_creation(
            build_fake_anthropic(MARouter().dispatch),
            None,
            subject=subject,
            tenant_id=(tenant_id := uuid.uuid4()),
            name="scout",
            scope=resource_scope(tenant_id=str(tenant_id)),
            discard_error=lambda: AgentDiscardFailedError("scout"),
        ):
            began = True
    except UserFacingError as error:
        told = str(error)
    assert (told, began) == (refusal, refusal is None)


_CORE, _CLI = "core/daimon/core/", "adapters/cli/daimon/adapters/cli/"
_MCP = "adapters/mcp/daimon/adapters/mcp/tools/"
_DISCORD = "adapters/discord/daimon/adapters/discord/"
_SLACK = "adapters/slack/daimon/adapters/slack/agent_setup/"
_TEAMS = "adapters/teams/daimon/adapters/teams/"
_WEB = "adapters/web/daimon/adapters/web/"
#: The core functions that make an agent for somebody, each told who by `subject` or `actor`.
_MAKERS = {
    "agent_creation",
    "create_user_agent",
    "create_blank_agent",
    "copy_agent",
    "fork_agent",
    "fork_host_agent",
    "set_channel_rule",
    "agent_editing.create_agent",
    "agent_admin.copy",
}
#: Who is said to ask, and where. A subject without the client mark reads as the team, so a
#: new place belongs here only once it says who is from outside, or admits admins alone.
_ASKED = {
    "subject": {  # handed on
        _CORE + "agent_lifecycle.py:create_user_agent",
        _CORE + "agent_lifecycle.py:create_blank_agent",
        _CORE + "agent_fork.py:copy_agent",
        _CORE + "agent_fork.py:fork_agent",
        _CORE + "channel_rules.py:set_channel_rule",
        _DISCORD + "agent_setup/write.py:create_blank_agent",
        _CLI + "commands/channels.py:channels_rule_set",
    },
    "actor.subject": {
        _CORE + "agent_editing.py:create_agent",
        _CORE + "agent_admin.py:copy",
        _CORE + "channel_changes.py:set_access",
    },
    "Subject(is_admin=True, operator=True)": {
        _CLI + "commands/agents.py:agents_create",
        _CLI + "commands/agents.py:agents_fork",
    },
    # People who may be from outside.
    "await setup_subject(interaction)": {
        _DISCORD + "agent_setup/new_agent.py:NewAgentModal.on_submit",
    },
    "build_subject(is_admin=False, platform_user_id=user_id, "
    "client=creator.foreign_home_id is not None)": {
        _SLACK + "submit.py:run_new_agent_submission",
    },
    "build_subject(is_admin=actor.is_admin, platform_user_id=actor.user_id, "
    "client=actor.foreign)": {_TEAMS + "setup_panel.py:SetupPanel._create"},
    "replace(_edit_actor(auth), subject=await creator_subject(runtime, auth))": {
        _MCP + "agents.py:_create_agent_impl",
    },
    "await creator_subject(runtime, auth)": {_MCP + "agents.py:_fork_agent_impl"},
    "mcp_subject(auth, is_admin=auth.admin_for(DelegatedAction.AGENT_LIFECYCLE))": {
        _MCP + "agents.py:_fork_agent_impl",
    },
    "mcp_subject(auth, is_admin=auth.admin_for(DelegatedAction.CHANNEL_PERMISSIONS))": {
        _MCP + "channel_rules.py:_set_channel_rule_impl",
    },
    "the web's actor": {
        _WEB + "agents.py:agents_router",
        _WEB + "agent_lifecycle.py:agent_lifecycle_router",
    },
    # Each has just refused everyone but an admin, who is never from outside.
    "build_subject(is_admin=True, platform_user_id=str(interaction.user.id), "
    "origin_channel_ids=interaction_origin(interaction))": {
        _DISCORD + "agent_setup/permissions_view.py:PermissionsView._change",
        _DISCORD + "confidential.py:MakeConfidentialView.make_confidential",
    },
    "build_subject(is_admin=True, platform_user_id=user_id, "
    "origin_channel_ids=origin_ids(channel))": {_SLACK + "rules.py:change_rule"},
    "build_subject(is_admin=True, platform_user_id=actor.user_id, "
    "origin_channel_ids=actor.origin)": {
        _TEAMS + "channel_settings.py:ChannelSettingsDialog._change_rule",
    },
}
_AGAIN = "makes an agent that exists again"
_UNSEEN = "a helper no person can pick or talk to"
#: Every function that writes an agent at a provider or in our records, and why it may.
_WRITES = {
    _CORE + "agent_editing.py:create_agent": "asks",
    _CORE + "agent_lifecycle.py:create_user_agent": "asks",
    _CLI + "commands/agents.py:agents_create": "asks",
    _CORE + "agent_fork.py:_copy_managed_agent": "inside an asking copy",
    _CORE + "agent_fork.py:_copy_owned_agent": "inside an asking copy",
    _CLI + "commands/agents.py:agents_update": _AGAIN,
    _CORE + "agent_convert.py:convert_agent_to_daimon": _AGAIN,
    _CORE + "agent_convert.py:convert_agent_to_anthropic": _AGAIN,
    _CORE + "workspace_move_copy.py:Workspace.create_agent": _AGAIN,
    _CORE + "workspace_move_copy.py:_create_agent": _AGAIN,
    _CORE + "neutral_resources.py:NeutralResourceHost.publish": _AGAIN,
    _CORE + "turn/gemini_prepare.py:_prepare_gemini_turn": _AGAIN,
    _CORE + "defaults/_reconcile.py:_reconcile_core": "the built-in agents",
    _CORE + "defaults/_reconcile.py:_reconcile_owned": "the built-in agents",
    _CORE + "defaults/preflight.py:check_model_accepted": _UNSEEN,
    _CORE + "reports/publish.py:publish_report": _UNSEEN,
    _CORE + "reader_agent.py:ensure_reader_variant": _UNSEEN,
    _CORE + "evals/runner/turns.py:EvalTurns._opened": _UNSEEN,
    _CORE + "evals/runner/turns.py:EvalTurns._own": _UNSEEN,
    _CORE + "ma.py:create_lane_marker_agent": _UNSEEN,
    _CLI + "lane_wipe.py:_create_marker": _UNSEEN,
    _CLI + "commands/openai.py:openai_init_command": "the operator tries a provider",
    _CLI + "commands/openai.py:openai_smoke_command": "the operator tries a provider",
    _CLI + "commands/selfhosted.py:initialize": "the operator tries a provider",
    # The writers themselves: one of the functions above is always the caller.
    _CORE + "mux_compat.py:create_agent": "writer",
    _CORE + "defaults/reconcile_agents.py:_write_agent": "writer",
    _CORE + "defaults/owned.py:reconcile_owned_agent": "writer",
    _CORE + "defaults/owned.py:create_owned_record": "writer",
}
_WRITERS = {
    "reconcile_agent",
    "create_agent",
    "create_owned_agent",
    "create_owned_record",
    "create_workspace_agent",
    "create_lane_marker_agent",
    "ensure_reader_variant",
}


def _name(call: ast.Call) -> str:
    return getattr(call.func, "attr", None) or getattr(call.func, "id", "")


def _production() -> dict[str, ast.Module]:
    """Each production file that names one of the things the lists below look for."""
    packages = Path(__file__).resolve().parents[2]
    looked_for = {*_MAKERS, *_WRITERS, "agents.create", "operator=True", "on_provider_create"}
    named = re.compile("|".join(map(re.escape, looked_for)))
    return {
        where: ast.parse(source)
        for path in sorted(packages.glob("**/daimon/**/*.py"))
        if not {"tests", ".venv"} & set((where := str(path.relative_to(packages))).split("/"))
        and named.search(source := path.read_text())
    }


def _calls(tree: ast.Module) -> list[tuple[str, ast.Call]]:
    """Each call with the top-level function or `Class.method` it stands in."""
    found: list[tuple[str, ast.Call]] = []
    for top in tree.body:
        inner = top.body if isinstance(top, ast.ClassDef) else [top]
        for node in inner:
            owner = getattr(node, "name", "module")
            owner = f"{top.name}.{owner}" if isinstance(top, ast.ClassDef) else owner
            found += [(owner, n) for n in ast.walk(node) if isinstance(n, ast.Call)]
    return found


def _keyword(call: ast.Call, name: str) -> str | None:
    return next((ast.unparse(k.value) for k in call.keywords if k.arg == name), None)


@pytest.fixture(scope="module")
def calls() -> list[tuple[str, ast.Call]]:
    return [
        (f"{where}:{owner}", call)
        for where, tree in _production().items()
        if not where.startswith("testing/")
        for owner, call in _calls(tree)
    ]


def test_every_way_to_ask_for_an_agent_says_who_asks(calls: list[tuple[str, ast.Call]]) -> None:
    asked: dict[str, set[str]] = {}
    for at, call in calls:
        if _name(call) in _MAKERS or ast.unparse(call.func) in _MAKERS:
            who = _keyword(call, "subject") or _keyword(call, "actor") or "nobody"
            asked.setdefault("the web's actor" if at.startswith(_WEB) else who, set()).add(at)
    assert asked == _ASKED


def test_every_writer_of_an_agent_is_listed_with_why_it_may(
    calls: list[tuple[str, ast.Call]],
) -> None:
    """`agents.create` is a provider's own call. A chat tool or a page calls an asking function."""
    writes = {
        at
        for at, call in calls
        if (_name(call) in _WRITERS or ast.unparse(call.func).endswith("agents.create"))
        and not ast.unparse(call.func).startswith("agent_editing.")
    }
    assert writes == set(_WRITES)


def test_only_the_command_line_says_it_is_the_operator(calls: list[tuple[str, ast.Call]]) -> None:
    said = {at for at, call in calls if _keyword(call, "operator") == "True"}
    assert said and {at for at in said if not at.startswith(_CLI)} == set()


def test_a_copy_that_skips_the_question_is_made_inside_one_that_asked(
    calls: list[tuple[str, ast.Call]],
) -> None:
    """`on_provider_create` tells `copy_agent` that its caller holds the creation already."""
    passed = [(at, _keyword(call, "on_provider_create")) for at, call in calls]
    starts = {at for at, given in passed if given == "creation.remember"}
    asks = {at for at, call in calls if _name(call) == "agent_creation"}
    assert starts == asks - {_CORE + "agent_fork.py:copy_agent"}
    assert {given for _, given in passed} == {
        None,
        "creation.remember",
        "on_provider_create",  # handed on by `fork_agent` and its like
        "remember",  # `copy_agent`'s own, or the one it was handed
        "remember_native",  # `set_channel_rule`'s, around its own creation
    }
