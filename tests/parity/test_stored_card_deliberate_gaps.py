"""Executable record of the paths the stored card for the owner's rule deliberately skips.

A call on the owner's rule gets the stored card in a chat on every model provider. Four paths
keep today's behaviour, each for its reason:

- A person's own MCP client and the CLI name no chat agent: the person is the one calling, at
  their own keyboard, and nobody else is waiting for a yes.
- Routines, workflow steps, agent keys and the headless runner are turns nobody watches, so a
  card would wait on nobody: they keep today's verdict on each provider, and their decisions
  are passed no owner's rule.
- A Managed Agents credential that names no conversation cannot be tied to the person who asked,
  so the server does not ask; the session keeps the tool on its own pause list instead.
- The self-hosted harness keeps its in-turn card, decided by the same one decision, so the
  server does not ask a second time.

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
from daimon.adapters.mcp.middleware.mcp_identity import _managed_agents_chat
from daimon.core.host_calls import CHANGED_TEXT, answered_call_card
from daimon.core.stores.domain import Role, WebApprovalCard

REPO_ROOT = Path(__file__).resolve().parents[2]
EVERY_PROVIDER = REPO_ROOT / "packages/adapters/mcp/tests/test_stored_card_every_provider.py"
PREPARATION = REPO_ROOT / "packages/core/tests/test_session_preparation.py"
#: The no-conversation row's session half, in the session preparation tests.
SESSION_HALF = "test_a_session_with_no_conversation_keeps_the_tool_on_its_pause_list"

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
    "a credential naming no conversation": (
        "the call cannot be tied to the person who asked",
        "test_a_credential_with_no_conversation_keeps_todays_pause",
    ),
    "the self-hosted harness": (
        "its own in-turn card already asks, from the same decision",
        "test_the_self_hosted_harness_asks_on_its_own_card",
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


def test_every_deliberate_path_has_its_test() -> None:
    tree = ast.parse(EVERY_PROVIDER.read_text())
    defined = {
        node.name
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
    }
    for path, (reason, test) in DELIBERATE.items():
        assert reason, path
        assert test in defined, f"{path}: {test} is missing"
        docstring = next(
            ast.get_docstring(node) or ""
            for node in ast.walk(tree)
            if isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef) and node.name == test
        )
        assert docstring.startswith("Deliberate:"), f"{test} says it is deliberate"


def test_only_a_managed_agents_chat_is_asked_by_the_server() -> None:
    """The server asks a credential that names its chat agent and its conversation and is
    not the self-hosted harness's; OpenAI and Gemini are asked on their own branch."""
    chat = _chat()
    assert _managed_agents_chat(chat)
    for skipped in (
        dataclasses.replace(chat, chat_agent_id=None, chat_session_id=None),  # own client, CLI
        dataclasses.replace(chat, chat_session_id=None),  # no conversation
        dataclasses.replace(chat, anthropic_disabled=True),  # the self-hosted harness
    ):
        assert not _managed_agents_chat(skipped), skipped


def test_a_session_with_no_conversation_has_its_creation_test() -> None:
    """The session half of the no-conversation row runs through real session creation."""
    tree = ast.parse(PREPARATION.read_text())
    docstrings = {
        node.name: ast.get_docstring(node) or ""
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef)
    }
    assert docstrings[SESSION_HALF].startswith("Deliberate:")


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
