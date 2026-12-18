"""Agent chat answers an agent on Claude and one on another provider alike.

A Claude session and a `chat_` conversation return the same results and refuse with the
same words: archived, sealed since it started, agent changed, and, through the gate both
pass first, a pin or a spent balance. A caller with no person behind it is charged on
neither. The `chat_` paths run end to end in `test_agent_chat.py`; this records that each
refusal is one constant both paths raise.
"""

import ast
import datetime as dt
import uuid
from decimal import Decimal
from pathlib import Path

import pytest
from daimon.adapters.mcp.tools import _provider_chat, agent_chat
from daimon.core.stores.agent_chat_conversations import AgentChatConversationRow

SOURCE = Path(agent_chat.__file__)
PROVIDER = Path(_provider_chat.__file__)


def _function(path: Path, name: str) -> ast.AST:
    (found,) = [
        node
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef) and node.name == name
    ]
    return found


def _assigned(name: str) -> ast.AST:
    (found,) = [
        node
        for node in ast.walk(ast.parse(SOURCE.read_text()))
        if isinstance(node, ast.AnnAssign)
        and getattr(getattr(node, "target", None), "id", None) == name
    ]
    return found


def _names(node: ast.AST) -> set[str]:
    return {n.id for n in ast.walk(node) if isinstance(n, ast.Name)} | {
        n.value for n in ast.walk(node) if isinstance(n, ast.Constant) and isinstance(n.value, str)
    }


@pytest.mark.parametrize(
    "refusal",
    ["_SEALED_SINCE_START_MSG", "_AGENT_CHANGED_MSG", "This conversation is archived."],
)
def test_a_follow_up_is_refused_in_the_same_words_on_both_backends(refusal: str) -> None:
    claude = _names(_function(SOURCE, "_continue_turn_impl"))
    chat = _function(SOURCE, "_continue_chat")
    # A refused provider message maps its reason through `_REFUSED`.
    other = _names(chat) | (_names(_assigned("_REFUSED")) if "_REFUSED" in _names(chat) else set())
    assert refusal in claude, f"a Claude follow-up never refuses with {refusal}"
    assert refusal in other, f"a provider follow-up never refuses with {refusal}"


def test_the_agent_changed_refusal_is_one_text() -> None:
    assert agent_chat._REFUSED["agent_changed"] == agent_chat._AGENT_CHANGED_MSG, (  # pyright: ignore[reportPrivateUsage]
        "a provider conversation that changed is refused as a Claude session is"
    )


@pytest.mark.parametrize("tool", ["start_turn", "continue_turn", "ask"])
def test_pins_and_balance_gate_both_backends_before_the_dispatch(tool: str) -> None:
    register = _function(SOURCE, "register_agent_chat_tools")
    (body,) = [
        node
        for node in ast.walk(register)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == tool
    ]
    assert "_check_admission" in _names(body), f"{tool} skips the pin and balance gate"


def test_a_caller_with_no_person_is_charged_on_neither_backend() -> None:
    claude = ast.unparse(_function(SOURCE, "_start_turn_impl"))
    other = ast.unparse(_function(PROVIDER, "caller"))
    rule = "'mcp-internal-caller' if auth.platform_user_id is None else None"
    assert rule in claude and rule in other, "one exemption rule on both backends"


def test_a_conversation_starts_with_a_claude_sessions_keys() -> None:
    now = dt.datetime(2026, 12, 18, tzinfo=dt.UTC)
    row = AgentChatConversationRow.model_validate(
        {
            "id": uuid.uuid4(),
            "tenant_id": uuid.uuid4(),
            "account_id": uuid.uuid4(),
            "external_user_id": "ann",
            "agent_id": "agent",
            "agent_name": "helper",
            "platform": "slack",
            "channel_id": "C1",
            "surface": "agent_chat",
            "personal_memory": False,
            "billing_exempt": None,
            "seal_ids": "",
            "agent_revision": "r",
            "title": None,
            "session_id": None,
            "status": "running",
            "turn_id": "t",
            "message": "hi",
            "turn_started_at": now,
            "next_turn_id": None,
            "next_message": None,
            "cancel_requested": False,
            "cost_usd": Decimal(0),
            "error": None,
            "runner_seen_at": None,
            "created_at": now,
            "updated_at": now,
            "archived_at": None,
        }
    )
    claude = agent_chat._turn_handle("sesn_1", "evt", now)  # pyright: ignore[reportPrivateUsage]
    assert set(_provider_chat.started(row)) == set(claude), "one result shape on both backends"
