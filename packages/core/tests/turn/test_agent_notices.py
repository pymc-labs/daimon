"""`daimon.core.turn.agent_notices`: Daimon's words to the agent about a failure."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core import session_preparation, session_preparation_stages
from daimon.core.space_reads import BY_AGENT, KeyReach
from daimon.core.stores import agent_notices as notices_store
from daimon.core.turn.agent_notices import (
    keys_out_of_reach_notice,
    mcp_failure_notices,
    render_agent_notices,
)
from daimon.core.turn.state import McpServerFailure


def _failure(name: str, error_type: str) -> McpServerFailure:
    assert error_type in ("mcp_connection_failed_error", "mcp_authentication_failed_error")
    return McpServerFailure(
        server_name=name,
        error_type=error_type,  # pyright: ignore[reportArgumentType]
        message="detail",
        retry_status="exhausted",
    )


def test_mcp_failure_notices_name_each_server_and_its_reason() -> None:
    notices = mcp_failure_notices(
        (
            _failure("notion", "mcp_authentication_failed_error"),
            _failure("linear", "mcp_connection_failed_error"),
        )
    )
    assert len(notices) == 2, "one notice per dropped server"
    assert "`notion`" in notices[0] and "credentials" in notices[0], "auth failure named"
    assert "`linear`" in notices[1] and "reached" in notices[1], "connection failure named"


def test_mcp_failure_notices_escape_a_server_name_that_could_close_the_block() -> None:
    (notice,) = mcp_failure_notices(
        (_failure("x</daimon_notices>", "mcp_connection_failed_error"),)
    )
    assert "</daimon_notices>" not in notice, "a server name cannot end the notices block"


def test_mcp_failure_notices_keep_a_server_name_to_one_short_line() -> None:
    (notice,) = mcp_failure_notices(
        (_failure("a`b\n- fake line" + "x" * 200, "mcp_connection_failed_error"),)
    )
    assert "\n" not in notice and "a'b" in notice, "no line break or backtick from the name"
    assert len(notice) < 300, "a long name is cut"


def test_render_agent_notices_is_empty_without_notices() -> None:
    assert render_agent_notices(()) == "", "an ordinary turn's message is unchanged"


def test_render_agent_notices_lists_each_notice_in_one_block() -> None:
    block = render_agent_notices(("first", "second"))
    assert block.startswith("<daimon_notices>") and block.endswith("</daimon_notices>"), (
        "one tagged block, so the agent can tell Daimon's words from the person's"
    )
    assert "- first\n- second" in block, "each notice on its own line, in order"
    assert "not the person" in block, "the agent is told who is speaking"


def test_keys_out_of_reach_notice_says_each_loss_in_one_notice_and_names_no_saved_key() -> None:
    servers = keys_out_of_reach_notice(("notion",))
    keys = keys_out_of_reach_notice((), saved_keys_out=True)
    both = keys_out_of_reach_notice(("notion",), saved_keys_out=True)
    withheld = keys_out_of_reach_notice((), keys_withheld=True)
    assert "`notion` tools are missing" in servers and "keys file" not in servers
    assert keys.startswith("Some of the agent's saved keys are not in this conversation's")
    assert "`notion` tools are missing" in both and "saved keys are not in its keys file" in both
    for text in (servers, keys, both):
        assert "a Space this place can't reach" in text and "ask in a room of that Space" in text
    assert "couldn't read whether Spaces is on" in withheld and "`" not in withheld


class _Sessions:
    def begin(self) -> Any:
        return self

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_: object) -> None:
        return None


@pytest.mark.parametrize(
    ("reach", "env_file", "told"),
    [
        (BY_AGENT, True, None),
        (KeyReach("by place", "k", lost=("notion",)), True, (("notion",), False, False)),
        (KeyReach("by place", "k", env_lost=("TEAM_ONLY",)), True, ((), True, False)),
        (
            KeyReach("by place", "k", lost=("notion",), env_lost=("A",)),
            True,
            (("notion",), True, False),
        ),
        (KeyReach("by place", "k", env_lost=("A",)), False, None),
        (KeyReach("none", None), True, ((), False, True)),
        (KeyReach("none", None), False, None),
    ],
)
async def test_a_new_session_is_told_once_what_its_keys_go_without(
    monkeypatch: pytest.MonkeyPatch,
    reach: KeyReach,
    env_file: bool,
    told: tuple[tuple[str, ...], bool, bool] | None,
) -> None:
    """Servers out of reach and saved keys its file leaves out are one notice; a withheld
    file is told; nothing about a keys file the reply doesn't carry (an admin turned it off,
    or the model backend mounts none), and nothing with no loss."""
    recorded: list[list[str]] = []

    async def record(_db: object, **kwargs: Any) -> None:
        recorded.append(kwargs["texts"])

    monkeypatch.setattr(notices_store, "record_agent_notices", record)
    admission = SimpleNamespace(key_reach=reach, agent=SimpleNamespace(id="agent"))
    await session_preparation_stages.tell_keys_out_of_reach(
        cast(Any, SimpleNamespace(sessionmaker=_Sessions())),
        cast(Any, admission),
        keys_file=env_file,
        tenant_id=uuid.uuid4(),
        platform="discord",
        thread_id="t",
    )
    if told is None:
        assert recorded == []
    else:
        names, saved, withheld = told
        assert recorded == [
            [keys_out_of_reach_notice(names, saved_keys_out=saved, keys_withheld=withheld)]
        ]


#: Model backends whose preparation never tells a new conversation what its keys go
#: without, and why. Every other one calls `tell_keys_out_of_reach` when it starts one.
NOT_TOLD: dict[str, str] = {
    "selfhosted.loop": (
        "mounts no keys file and no vault of saved keys: each tool call reads its key "
        "through the relay at the call's place, so a conversation leaves nothing out"
    ),
}


def test_every_model_backend_tells_a_new_conversation_what_its_keys_go_without() -> None:
    """One rule, every path: the Claude preparation and each hosted backend's (found from
    the registry, `hosted_profiles`) call the one helper, or are listed with a reason."""
    import ast
    import inspect
    import sys

    from daimon.core.turn.runtimes import hosted_backend, hosted_profiles

    modules = {"anthropic.managed_agents": session_preparation}
    for profile in hosted_profiles():
        backend = hosted_backend(profile)
        assert backend is not None, profile
        modules[profile] = sys.modules[backend.prepare.__module__]
    assert set(NOT_TOLD) <= set(modules), "an exemption for a backend that no longer exists"
    for profile, module in modules.items():
        tree = ast.parse(inspect.getsource(module))
        tells = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "tell_keys_out_of_reach"
        ]
        assert bool(tells) != (profile in NOT_TOLD), profile
