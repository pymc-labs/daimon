"""Executable record of the paths the stored card for the owner's rule deliberately skips.

A call on the owner's rule is asked once with a person there, by the stored card in a chat on
every model provider: the stored card is the only proof of a yes, never a session's pause
(`described.asks`). Two paths keep today's behaviour, each for its reason:

- A person's own MCP client and the CLI name no chat agent: the person is the one calling, at
  their own keyboard, and nobody else is waiting for a yes.
- Routines, workflow steps, agent keys and the headless runner are turns nobody watches, so a
  card would wait on nobody: they keep today's verdict on each provider, and their decisions
  are passed no owner's rule.

Where the server cannot name the person who asked, from a place it trusts, the call is
refused with a next step for the agent to pass on, never run (`REFUSED`):

- A Managed Agents credential that names no conversation, as a session bound before the
  server could tie a call to its conversation does: start a new conversation.
- The self-hosted harness, whose credential names none: it can't be done with this agent
  yet, and an admin or an owner can help.
- A Managed Agents credential that names its conversation where no reply is live and
  nothing proves nobody watches: an absent record proves nothing, so send the request again.

Each goes on as today only where the credential proves nobody watches the call
(`test_only_a_call_proven_unwatched_skips_the_refusal`).

The notebook family is the first on the owner's rule ("Ask before publishing notebooks").
Its rows (`NOTEBOOK_DELIBERATE`, `NOTEBOOK_REFUSED`) are the same paths with a real tool, in
`packages/adapters/mcp/tests/test_notebook_approval.py`. The feature is not available on the
self-hosted harness's backend, so there the harness keeps its own in-turn card, as today, and
the server's refusal is only a backstop for a credential whose place it can't read.

One platform shows a closed card differently. A chat app's card for a tool that changed
after the person was asked closes on its own line (`CHANGED_TEXT`). The web app's card has
only three closed states, so it closes as denied; what a person reads is its footer, the same
line, never "Denied" (`WEB_GAPS`).

The database half of each row is in
`packages/adapters/mcp/tests/test_stored_card_every_provider.py`, under the names below; the
no-conversation row's session half is in `packages/core/tests/test_session_preparation.py`.
No platform parametrization, no database: this is a scope check.
"""

from __future__ import annotations

import ast
import dataclasses
import uuid
from pathlib import Path
from typing import get_args

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.mcp_identity import _ask_path
from daimon.core.described.asks import (
    HARNESS,
    HARNESS_TEXT,
    NEW_CONVERSATION_TEXT,
    NO_TURN_TEXT,
    PROVIDER_HOST,
    asker,
    chat_session_path,
)
from daimon.core.host_calls import CHANGED_TEXT, answered_call_card
from daimon.core.stores.domain import Role, WebApprovalCard

REPO_ROOT = Path(__file__).resolve().parents[2]
EVERY_PROVIDER = REPO_ROOT / "packages/adapters/mcp/tests/test_stored_card_every_provider.py"
NOTEBOOKS = REPO_ROOT / "packages/adapters/mcp/tests/test_notebook_approval.py"
PREPARATION = REPO_ROOT / "packages/core/tests/test_session_preparation.py"
#: The no-conversation row's session half, in the session preparation tests.
SESSION_HALF = "test_a_session_with_no_conversation_keeps_todays_pause_list"

#: Each deliberate path, its reason, and the test proving it keeps today's behaviour.
DELIBERATE: dict[str, tuple[str, str]] = {
    "a person's own MCP client, the CLI": (
        "the person is the caller; nobody else waits for a yes",
        "test_a_persons_own_client_is_not_asked",
    ),
    "routines, steps, agent keys, the headless runner": (
        "nobody watches the turn, so a card would wait on nobody",
        "test_nobody_watching_keeps_todays_verdict",
    ),
}

#: The paths the server cannot ask on, each refused with its reason, its next step and the
#: test proving the refusal and that nothing runs.
REFUSED: dict[str, tuple[str, str, str]] = {
    "a credential naming no conversation": (
        "the server has no place it trusts to read the feature or the person from",
        NEW_CONVERSATION_TEXT,
        "test_a_credential_with_no_conversation_is_refused_with_its_next_step",
    ),
    "the same, the feature on only for its thread": (
        "the thread it would name is not trusted, so any place in the workspace counts",
        NEW_CONVERSATION_TEXT,
        "test_the_feature_on_only_for_the_thread_still_refuses",
    ),
    "the self-hosted harness": (
        "its credential names no conversation",
        HARNESS_TEXT,
        "test_the_self_hosted_harness_is_refused_with_its_next_step",
    ),
    "a conversation with no live reply and no proof nobody watches": (
        "an absent record proves nothing: a routine's grant would",
        NO_TURN_TEXT,
        "test_only_a_call_proven_unwatched_skips_the_refusal",
    ),
}

#: The notebook family's deliberate paths: as for any tool, and the harness, where the
#: feature is not available.
NOTEBOOK_DELIBERATE: dict[str, tuple[str, str]] = {
    "a person's own MCP client, the CLI": (
        "the person is the caller; nobody else waits for a yes",
        "test_a_persons_own_client_publishes_as_today",
    ),
    "routines, steps, agent keys, the headless runner": (
        "nobody watches, and the credential proves it: a routine's or a step's signed grant, "
        "an agent key, or live replies that each recorded nobody watching",
        "test_nobody_watching_publishes_as_today",
    ),
    "the self-hosted harness": (
        "it can't ask on the server's card, so the feature is not available on its backend "
        "and its own in-turn card asks, as today",
        "test_the_self_hosted_harness_cannot_have_it_on_and_keeps_its_own_card",
    ),
}

#: The notebook family's refused paths, each with its reason, its next step and its test.
NOTEBOOK_REFUSED: dict[str, tuple[str, str, str]] = {
    "a credential naming no conversation": (
        "it can't be tied to a person, so nobody can be asked",
        NEW_CONVERSATION_TEXT,
        "test_a_credential_with_no_conversation_never_publishes_unasked",
    ),
    "a conversation with no live reply and no proof nobody watches": (
        "an absent record proves nothing",
        NO_TURN_TEXT,
        "test_a_chat_reply_whose_turn_record_is_missing_never_publishes_unasked",
    ),
    "the self-hosted harness, where the feature reads On in doubt": (
        "a backstop: its credential names no conversation, so nobody can be asked",
        HARNESS_TEXT,
        "test_the_self_hosted_harness_is_refused_where_it_reads_on_in_doubt",
    ),
}

#: Product files that may hand the turn's owner features on to `unattended_decider`: the chat
#: confirmation, which picks it for a chat turn with no card to post.
_HANDS_ON = frozenset({"packages/core/daimon/core/turn/approvals.py"})


#: Where the web app shows a stored card differently from the chat apps, and why.
WEB_GAPS: dict[str, str] = {
    "no separate changed state": (
        "the web card closes as approved, always or denied; a card whose tool changed closes "
        "as denied, and its settled line reads its footer, `CHANGED_TEXT`, never Denied"
    ),
}
WEB_CARDS = REPO_ROOT / "web/src/modules/chat/Cards.tsx"
WEB_CARD_TEST = REPO_ROOT / "web/src/modules/chat/Cards.test.tsx"
WEB_CONTROL_TEST = REPO_ROOT / "packages/adapters/web/tests/test_control_cards.py"


def _chat() -> AuthIdentity:
    return AuthIdentity(
        account_id=uuid.UUID(int=1),
        tenant_id=uuid.UUID(int=2),
        role=Role.USER,
        platform="discord",
        chat_agent_id=uuid.UUID(int=3),
        platform_user_id="person",
        chat_session_id="grant",
        no_confirmation_surface=False,
    )


def _docstrings(path: Path) -> dict[str, str]:
    return {
        node.name: ast.get_docstring(node) or ""
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    }


def _deliberate_rows_hold(file: Path, rows: dict[str, tuple[str, str]]) -> None:
    docstrings = _docstrings(file)
    for path, (reason, test) in rows.items():
        assert reason, path
        assert test in docstrings, f"{path}: {test} is missing"
        assert docstrings[test].startswith("Deliberate:"), f"{test} says it is deliberate"


def _refused_rows_hold(
    file: Path, rows: dict[str, tuple[str, str, str]], deliberate: dict[str, tuple[str, str]]
) -> None:
    docstrings = _docstrings(file)
    for path, (reason, words, test) in rows.items():
        assert reason, path
        assert test in docstrings, f"{path}: {test} is missing"
        assert not docstrings[test].startswith("Deliberate:"), f"{test} is a refusal"
        assert len(words.splitlines()) == 2, f"{path}: what happened, then what to do"
    assert not set(rows) & set(deliberate)


def test_every_deliberate_path_has_its_test() -> None:
    _deliberate_rows_hold(EVERY_PROVIDER, DELIBERATE)
    _deliberate_rows_hold(NOTEBOOKS, NOTEBOOK_DELIBERATE)


def test_every_refused_path_has_its_test_and_tells_what_to_do() -> None:
    """Where the server cannot ask, the call is refused, not run: each row's test exists,
    its words say what happened on one line and what to do on the next, and no deliberate
    row names one of these paths. The same for the notebook family's rows."""
    _refused_rows_hold(EVERY_PROVIDER, REFUSED, DELIBERATE)
    _refused_rows_hold(NOTEBOOKS, NOTEBOOK_REFUSED, NOTEBOOK_DELIBERATE)


def test_the_server_and_the_session_read_the_same_path() -> None:
    """What the server reads of a credential's path is the path its session's tools were
    built for: so a tool leaves the pause list only where the server asks it, and the
    refusal the agent gets is its path's."""
    chat = _chat()
    assert _ask_path(chat) == chat_session_path(names_conversation=True)
    assert _ask_path(dataclasses.replace(chat, chat_session_id=None)) == chat_session_path(
        names_conversation=False
    )
    assert _ask_path(dataclasses.replace(chat, anthropic_disabled=True)) == HARNESS
    assert _ask_path(dataclasses.replace(chat, no_confirmation_surface=True)) == PROVIDER_HOST
    own = dataclasses.replace(chat, chat_agent_id=None, chat_session_id=None)
    assert asker(_ask_path(own)) == "today", "a person's own client is not asked"


def test_only_a_credential_naming_its_conversation_is_asked_by_the_server() -> None:
    """The server asks a credential that names its chat agent and its conversation and is
    not the self-hosted harness's; a person's own client is not asked; the rest are
    refused."""
    chat = _chat()
    assert asker(_ask_path(chat)) == "server"
    assert asker(_ask_path(dataclasses.replace(chat, no_confirmation_surface=True))) == "server"
    own = dataclasses.replace(chat, chat_agent_id=None, chat_session_id=None)
    assert asker(_ask_path(own)) == "today"
    for refused in (
        dataclasses.replace(chat, chat_session_id=None),  # no conversation
        dataclasses.replace(chat, anthropic_disabled=True),  # the self-hosted harness
    ):
        assert asker(_ask_path(refused)) == "refuse", refused


def test_a_session_with_no_conversation_has_its_creation_test() -> None:
    """The session half of the no-conversation row runs through real session creation, a
    refusal path, not a gap."""
    docstring = _docstrings(PREPARATION)[SESSION_HALF]
    assert docstring and not docstring.startswith("Deliberate:")


def test_unattended_decisions_are_passed_no_owners_rule() -> None:
    """A routine, a step, a watch and the headless runner decide with no owner's rule; only
    the chat confirmation hands the turn's owner features on."""
    found: list[str] = []
    for path in sorted((REPO_ROOT / "packages").rglob("daimon/**/*.py")):
        source = path.read_text()
        relative = str(path.relative_to(REPO_ROOT))
        if "unattended_decider(" not in source or relative in _HANDS_ON:
            continue
        found += [
            f"{relative}:{node.lineno}"
            for node in ast.walk(ast.parse(source))
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "unattended_decider"
            and any(keyword.arg == "owner_features" for keyword in node.keywords)
        ]
    assert found == []


def test_the_web_closes_a_changed_card_as_denied_and_reads_its_footer() -> None:
    """The web card has no changed state, the chat apps close on the changed line, and the
    tests that show what each reads exist: the server stores the line as the footer, and
    the settled card shows it in place of Denied."""
    assert set(WEB_GAPS) == {"no separate changed state"}
    states = get_args(WebApprovalCard.model_fields["state"].annotation)
    assert "changed" not in states and "denied" in states
    closed = answered_call_card(CHANGED_TEXT, approved=False)
    assert closed.headline == f"🛡️ {CHANGED_TEXT}", "the chat apps read the changed line"
    assert "def test_a_card_whose_tool_changed_closes_and_starts_no_turn" in (
        WEB_CONTROL_TEST.read_text()
    )
    assert "says the tool changed, not that anyone denied it" in WEB_CARD_TEST.read_text()
    assert "card.footer ||" in WEB_CARDS.read_text(), "the settled line reads the footer"
