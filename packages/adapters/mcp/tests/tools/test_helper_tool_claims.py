"""Every sentence the agent reads about helpers is backed by a test, or is advice.

The four helper tools' descriptions, their parameters' descriptions and the setting's text are
split into sentences. A sentence that says what works maps to the test that proves it
(`CLAIMS`); one that only tells the agent what to do is listed in `ADVICE`. A new sentence fails
until it is listed, and a listed one that no sentence holds fails as stale.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Any

from daimon.adapters.mcp.tools import helpers as tool
from daimon.core.features.registry import FEATURES
from daimon.core.self_helpers import TURN_BUDGET_USD
from fastmcp import FastMCP

_ROOT = Path(__file__).resolve().parents[5]
_ASK = "packages/adapters/mcp/tests/tools/test_helpers.py"
_FOLDER = "packages/adapters/mcp/tests/test_helper_folder_route.py"
_DESK = "packages/core/tests/test_helper_desk.py"
_TEMPORARY = "tests/parity/test_asking_temporary_helpers.py"

CLAIMS: dict[str, str] = {
    # list_helpers
    "Who you may ask for help": f"{_ASK}::test_the_list_gives_this_turns_asks_and_the_folder_commands",
    "`self` is a copy of you": f"{_ASK}::test_new_is_offered_exactly_where_other_agents_may_be_asked",
    "`new` a temporary helper on any model": f"{_ASK}::test_new_is_offered_exactly_where_other_agents_may_be_asked",
    "`asks` is the helpers you asked": f"{_ASK}::test_the_list_gives_this_turns_asks_and_the_folder_commands",
    "commands to get, put back and delete files": f"{_FOLDER}::test_the_commands_the_helpers_are_given_work_with_real_tar_and_curl",
    "`folder_note` says what to do instead": f"{_ASK}::test_an_agent_that_cannot_reach_the_folder_is_told_instead_of_handed_commands",
    # ask_helper
    "Ask another agent to do part": f"{_ASK}::test_an_ask_waits_for_the_helpers_reply",
    "`helper` is a name from `list_helpers`": f"{_ASK}::test_an_ask_is_refused_outside_a_serving_turn_or_the_roster",
    "needs a `title`": f"{_TEMPORARY}::test_a_new_helper_asked_without_a_title_is_refused_but_asked_again_needs_none",
    "nothing of it is saved": f"{_TEMPORARY}::test_another_models_answer_leaves_no_agent_and_no_model_behind",
    "never more than you have": f"{_TEMPORARY}::test_a_tool_the_agent_lacks_and_a_provider_that_is_down_stop_only_that_helper",
    "The helper works for the same person": f"{_TEMPORARY}::test_a_helper_with_daimons_tools_can_ask_the_person_to_approve_a_write",
    "Its reply comes back to you": f"{_ASK}::test_an_ask_waits_for_the_helpers_reply",
    "asks them on a card that names the helper": f"{_TEMPORARY}::test_a_helper_with_daimons_tools_can_ask_the_person_to_approve_a_write",
    "To work in parallel": f"{_ASK}::test_waiting_for_the_first_returns_when_one_is_over",
    "waits until its reply ends": f"{_DESK}::test_a_message_to_a_running_helper_waits_until_its_reply_ends",
    "To redirect it now": f"{_TEMPORARY}::test_a_helper_asked_again_goes_on_even_after_it_was_stopped",
    "An agent made in this turn can use only what its maker has": f"{_TEMPORARY}::test_an_agent_made_in_this_turn_is_held_to_its_makers_tools",
    "share one spending limit": f"{_TEMPORARY}::test_the_spending_limit_stops_temporary_helpers_and_no_saved_agent",
    "share one folder for this message": f"{_ASK}::test_the_list_gives_this_turns_asks_and_the_folder_commands",
    "list their paths in `files`": f"{_ASK}::test_files_in_the_folder_are_shown_to_a_helper_and_handles_are_copied_in",
    "A handle id from `create_file_upload_url`": f"{_ASK}::test_files_in_the_folder_are_shown_to_a_helper_and_handles_are_copied_in",
    "copied in once, under its name, numbered": f"{_ASK}::test_an_uploaded_file_is_put_in_the_folder_once_under_a_name_of_its_own",
    "comes back in the answer's `files`": f"{_ASK}::test_an_answer_lists_only_what_its_own_helper_put_in_the_folder",
    "Helpers and the folder end with your turn": f"{_DESK}::test_a_helper_still_running_when_its_turn_ends_is_stopped",
    "A helper's name or agent id": f"{_ASK}::test_a_helper_asked_again_by_ask_id_keeps_its_conversation_and_checks",
    "It can't see this conversation": f"{_TEMPORARY}::test_a_helper_never_starts_with_an_earlier_turns_conversation",
    "False to start it and go on": f"{_ASK}::test_waiting_for_the_first_returns_when_one_is_over",
    "Paths in the shared folder": f"{_ASK}::test_files_in_the_folder_are_shown_to_a_helper_and_handles_are_copied_in",
    "required with `new`": f"{_TEMPORARY}::test_a_new_helper_asked_without_a_title_is_refused_but_asked_again_needs_none",
    "Cut at 60 characters": f"{_ASK}::test_a_title_is_one_line_cut_at_sixty_characters",
    "Only with `new`: the model": f"{_ASK}::test_new_is_offered_exactly_where_other_agents_may_be_asked",
    "Only with `new`: what the job needs": f"{_TEMPORARY}::test_a_tool_the_agent_lacks_and_a_provider_that_is_down_stop_only_that_helper",
    "or follow `folder_note` when it has no `url`": f"{_ASK}::test_an_agent_that_cannot_reach_the_folder_is_told_instead_of_handed_commands",
    # wait_for_helpers
    "returns when all finish": f"{_ASK}::test_an_ask_waits_for_the_helpers_reply",
    "its work stops with your turn": f"{_DESK}::test_a_helper_still_running_when_its_turn_ends_is_stopped",
    "ask_id values from ask_helper": f"{_ASK}::test_a_turn_reads_only_its_own_asks",
    "True to return as soon as one": f"{_ASK}::test_waiting_for_the_first_returns_when_one_is_over",
    # stop_helper
    "Stop a helper": f"{_ASK}::test_a_helper_is_stopped_with_the_rest_of_its_conversation",
    "holds what it had written so far": f"{_TEMPORARY}::test_a_stopped_helper_hands_over_what_it_had_written",
    "to go on in the same conversation": f"{_TEMPORARY}::test_a_helper_asked_again_goes_on_even_after_it_was_stopped",
    "The ask_id from ask_helper": f"{_ASK}::test_a_turn_reads_only_its_own_asks",
    # the setting's text
    "Agents may ask other agents": f"{_ASK}::test_new_is_offered_exactly_where_other_agents_may_be_asked",
    "on any model you may pick": f"{_TEMPORARY}::test_another_models_answer_leaves_no_agent_and_no_model_behind",
    "gets no tool its agent lacks": f"{_TEMPORARY}::test_a_tool_the_agent_lacks_and_a_provider_that_is_down_stop_only_that_helper",
    "is not saved": f"{_TEMPORARY}::test_another_models_answer_leaves_no_agent_and_no_model_behind",
    "Temporary helpers share $": f"{_TEMPORARY}::test_the_spending_limit_stops_temporary_helpers_and_no_saved_agent",
}

#: Sentences that tell the agent what to do or when; no behaviour to prove.
ADVICE: tuple[str, ...] = (
    "If the person names an agent that is not listed",
    "is not a missing agent",
    "Name a `model` only when the person did",
    "use `new` on that model",
    "Send each helper one job",
    "Send one to the person",
    "Call again for any still",
    "Don't write your final answer",
    "Everything the helper needs",
    "Leave out asks that already finished",
)


def _sentences(text: str) -> list[str]:
    return [s.strip() for s in re.split(r"(?<=[.!?])\s+", " ".join(text.split())) if s.strip()]


async def _tool_sentences() -> list[str]:
    mcp = FastMCP("helpers")
    tool.register_helper_tools(mcp, None)  # pyright: ignore[reportArgumentType]
    found: list[str] = []
    for one in await mcp.list_tools():
        found += _sentences(one.description or "")
        props: dict[str, Any] = one.parameters["properties"]
        for prop in props.values():
            found += _sentences(prop.get("description", ""))
    return found


def _exists(node_id: str) -> bool:
    path, _, name = node_id.partition("::")
    file = _ROOT / path
    return file.is_file() and any(
        isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == name
        for node in ast.walk(ast.parse(file.read_text()))
    )


async def test_every_sentence_the_agent_reads_about_helpers_is_backed_or_advice() -> None:
    said = await _tool_sentences() + _sentences(FEATURES["ask_agents"].doc)

    unlisted = [s for s in said if not any(k in s for k in (*CLAIMS, *ADVICE))]
    assert not unlisted, f"back these with a test in CLAIMS, or list them in ADVICE: {unlisted}"
    for key in (*CLAIMS, *ADVICE):
        assert any(key in s for s in said), f"stale key, no sentence holds it: {key!r}"
    for key, node_id in CLAIMS.items():
        assert _exists(node_id), f"{node_id} backs {key!r} but does not exist"


def test_a_wait_ends_before_a_minute_and_the_setting_names_the_limit_it_enforces() -> None:
    assert tool.WAIT_S < 60, "wait_for_helpers says it returns after under a minute"
    assert f"${TURN_BUDGET_USD} a message" in FEATURES["ask_agents"].doc, "the setting's limit"
