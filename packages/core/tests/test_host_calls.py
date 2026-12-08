"""Pure parts of press-applies confirmation: digest, binding, custom ids, cards and callers."""

import ast
import uuid
from pathlib import Path

import daimon.core.host_calls as host_calls
import pytest
from daimon.core.described.table import revision
from daimon.core.host_calls import (
    Binding,
    binding_of,
    bound_call_digest,
    canonical_call_digest,
    card_custom_id,
    parse_custom_id,
    still_bound,
    wake_key,
)
from pydantic import ValidationError

_AGENT = uuid.uuid4()


def _digest(**changes: object) -> str:
    base: dict[str, object] = {
        "route": "daimon",
        "server": "https://mcp.example",
        "tool": "send_message",
        "args": {"channel": "c1", "text": "hi"},
        "executing_agent_id": _AGENT,
    }
    return canonical_call_digest(**{**base, **changes})  # pyright: ignore[reportArgumentType]


def test_digest_binds_route_server_tool_args_and_agent() -> None:
    """Changing any approved fact changes the digest, so a swapped call is refused."""
    base = _digest()
    for change in (
        {"route": "other"},
        {"server": "https://other.example"},
        {"tool": "delete_message"},
        {"args": {"channel": "c2", "text": "hi"}},
        {"executing_agent_id": uuid.uuid4()},
    ):
        assert _digest(**change) != base, f"{change} must change the digest"


def test_a_version_one_digest_is_unchanged() -> None:
    """A card made before version 2 is still pressed and run by the digest it was made with."""
    assert canonical_call_digest(
        route="daimon",
        server="https://mcp.example",
        tool="send_message",
        args={"channel": "c1", "text": "hi"},
        executing_agent_id=uuid.UUID(int=1),
    ) == ("be9f9d342a81646321f9b8137e1317c8afcf3697031d09ed33144a38e99d584c")


def _bound(binding: Binding, **changes: object) -> str:
    base: dict[str, object] = {
        "route": "daimon",
        "server": "https://mcp.example",
        "tool": "send_message",
        "args": {"channel": "c1", "text": "hi"},
        "executing_agent_id": _AGENT,
    }
    return bound_call_digest(**{**base, **changes}, binding=binding)  # pyright: ignore[reportArgumentType]


def test_a_bound_digest_binds_the_part_and_the_revision() -> None:
    """A version-2 card approves one part at one revision; it never equals version 1's."""
    base = _bound(Binding(part="message", revision=1))
    assert _bound(Binding(part="thread", revision=1)) != base, "another part"
    assert _bound(Binding(part=None, revision=1)) != base, "no part"
    assert _bound(Binding(part="message", revision=2)) != base, "another revision"
    assert _bound(Binding(part="message", revision=1), args={"channel": "c2"}) != base, "args"
    assert base != _digest(), "a version-2 digest never matches a version-1 one"
    assert _bound(Binding(part="message", revision=1)) == base, "stable"


def test_a_cards_binding_is_read_only_from_a_version_two_reference() -> None:
    """No "digest": a version-1 card. A "digest" with a broken binding raises, so it never
    reads as version 1."""
    assert binding_of({"args": {}, "title": "x"}) is None, "version 1"
    reference = {"args": {}, "digest": 2, "part": "thread", "revision": 3, "rule": "owner"}
    assert binding_of(reference) == Binding(part="thread", revision=3)
    assert binding_of({"digest": 2, "part": None, "revision": 1}) == Binding(None, 1)
    for broken in (
        {"digest": 2, "part": "thread"},
        {"digest": 2, "part": "thread", "revision": "3"},
        {"digest": 3, "part": "thread", "revision": 3},
    ):
        with pytest.raises(ValidationError):
            binding_of(broken)


def test_a_call_is_still_bound_only_to_the_same_part_at_the_same_revision() -> None:
    """The part comes from the call's arguments and the revision from its description."""
    message = {"to": "#general", "text": "Done."}
    thread = {**message, "new_thread": "Weekly notes"}
    now = revision("post")
    assert now is not None, "post is described"
    assert still_bound("post", message, Binding(part="message", revision=now))
    assert not still_bound("post", thread, Binding(part="message", revision=now)), "part"
    assert not still_bound("post", message, Binding(part="message", revision=now + 1)), "rev"
    whole = revision("grant_admin")
    assert whole is not None and still_bound("grant_admin", {}, Binding(None, whole)), "no parts"
    assert not still_bound("not_a_tool", {}, Binding(None, 1)), "a tool no longer described"


def test_digest_ignores_key_order_and_the_turn_origin() -> None:
    """The origin id is rewritten at execution, so it is not part of what was approved."""
    assert _digest(args={"text": "hi", "channel": "c1"}) == _digest(), "key order is canonical"
    assert _digest(args={"channel": "c1", "text": "hi", "origin_context_id": "x"}) == _digest(), (
        "origin_context_id is undigested"
    )


def test_custom_id_round_trips_and_rejects_others() -> None:
    """Only the card's own button ids parse, so other controls never reach the press."""
    card = uuid.uuid4()
    assert parse_custom_id(card_custom_id(card, "approve")) == (card, "approve"), "round trip"
    assert parse_custom_id(f"swc:{card}:confirm") is None, "a switch card id is not ours"
    assert len(card_custom_id(card, "deny")) <= 100, "Discord caps custom ids at 100"


def test_wake_key_is_one_per_record() -> None:
    """A double press can't queue two wakes for one record."""
    card = uuid.uuid4()
    assert wake_key(card) == wake_key(card), "stable per record"
    assert wake_key(card) != wake_key(uuid.uuid4()), "distinct across records"


def test_card_args_fence_outlasts_any_backtick_run_inside() -> None:
    """Arguments holding a fence of their own cannot close the card's block early."""
    block = host_calls.json_block('{"text": "````x"}')
    assert block.startswith("`````json\n") and block.endswith("\n`````"), f"five: {block}"
    assert host_calls.json_block("{}").startswith("```json\n"), "plain args keep three"


_ADAPTERS = Path(__file__).resolve().parents[2] / "adapters"


def _calls(name: str) -> dict[str, list[ast.Call]]:
    """Every call of `name` in the adapters' code, by file."""
    found: dict[str, list[ast.Call]] = {}
    for path in sorted(_ADAPTERS.glob("*/daimon/**/*.py")):
        source = path.read_text()
        if name not in source:
            continue
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.Call) and name in (
                getattr(node.func, "id", None),
                getattr(node.func, "attr", None),
            ):
                where = path.relative_to(_ADAPTERS).as_posix()
                found.setdefault(where, []).append(node)
    return found


def _keywords(call: ast.Call) -> dict[str, str]:
    return {kw.arg: ast.unparse(kw.value) for kw in call.keywords if kw.arg is not None}


def test_every_press_handler_passes_settings_and_its_bell() -> None:
    """Found by AST: each press reads its card's off switch from its process's settings, for
    its own platform, and rings the bell its process's wake poller sleeps on. The web app
    runs its own wake at once, so it queues none and has no bell."""
    presses = _calls("press_host_call")
    pollers = _calls("run_wake_poller")
    assert set(presses) == {
        "discord/daimon/adapters/discord/posted_controls/host_call.py",
        "slack/daimon/adapters/slack/own_cards.py",
        "teams/daimon/adapters/teams/own_cards.py",
        "web/daimon/adapters/web/control_cards.py",
    }, "the four press handlers"
    assert set(pollers) == {
        "discord/daimon/adapters/discord/bot.py",
        "slack/daimon/adapters/slack/app.py",
        "teams/daimon/adapters/teams/app.py",
    }, "the three wake pollers"
    for where, calls in presses.items():
        adapter = where.split("/", 1)[0]
        for call in calls:
            kw = _keywords(call)
            assert "settings" in kw and kw.get("platform") == repr(adapter), (where, kw)
            assert "enabled" not in kw, f"{where}: the off switch is read in the press"
            if adapter == "web":
                assert "bell" not in kw and kw.get("queue_wake") == "False", (where, kw)
            else:
                assert kw.get("bell", "").endswith("runtime.wake_bell"), (where, kw)
    for where, calls in pollers.items():
        for call in calls:
            assert _keywords(call).get("bell") == "self.runtime.wake_bell", where
