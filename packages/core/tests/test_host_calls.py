"""Pure parts of press-applies confirmation: digest, binding, custom ids, cards and callers."""

import ast
import datetime as dt
import uuid
from collections.abc import Mapping
from pathlib import Path

import daimon.core.host_calls as host_calls
import pytest
from daimon.core.confirmation import reach_title
from daimon.core.described.presentation import Presentation
from daimon.core.described.shape import Args
from daimon.core.described.table import revision
from daimon.core.host_calls import (
    Binding,
    answered_call_card,
    binding_of,
    bound_call_digest,
    canonical_call_digest,
    card_custom_id,
    parse_custom_id,
    requested_call_card,
    still_bound,
    wake_key,
)
from daimon.core.posted_controls import PostedCard
from daimon.core.stores.host_call_cards import HostCallCardRow
from daimon.core.tool_safety import CONFIRMED_DAIMON_TOOLS, confirmation_gated_tools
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


# --- the card's words --------------------------------------------------------------------

_DIGEST = "a" * 64
_ARGS: dict[str, dict[str, object]] = {
    "approve_reach": {"threads": 3, "places": 2, "people": 0, "where": "#general and #news"},
    "request_channel_pin": {
        "preview_digest": _DIGEST,
        "expected_revision": 0,
        "provider": "openai",
        "model": "gpt-5",
    },
    "request_provider_allowlist": {
        "preview_digest": _DIGEST,
        "expected_revision": "r1",
        "providers": ["openai", "gemini"],
    },
}


def _row(name: str, reference: Mapping[str, object]) -> HostCallCardRow:
    return HostCallCardRow(
        id=uuid.UUID(int=1),
        tenant_id=uuid.UUID(int=2),
        origin_id=uuid.UUID(int=3),
        requester_account_id=uuid.UUID(int=4),
        requester_platform_user_id="person",
        platform="discord",
        channel_id="channel",
        thread_id="thread",
        executing_agent_id=uuid.UUID(int=5),
        executing_ma_agent_id="agent",
        agent_name="Researcher",
        tool_name=name,
        args_digest="d",
        reference=dict(reference),
        status="pending",
        outcome=None,
        message_id=None,
        expires_at=dt.datetime(2026, 12, 8, tzinfo=dt.UTC),
    )


def _todays_card(name: str) -> PostedCard:
    """The card the gate makes today for `name`, as `HostCallGate.ask` stores it."""
    field = CONFIRMED_DAIMON_TOOLS.get(name)
    args = _ARGS.get(name, {} if field is None else {field: "x"})
    title = reach_title(args) if name == "approve_reach" else None
    return requested_call_card(_row(name, {"route": "daimon", "args": args, "title": title}))


#: Each card's headline and facts, recorded from the cards as they read before owner cards.
_RECORDED: dict[str, str] = {
    "add_server_skill": '🔧 Researcher wants to run add_server_skill\n```json\n{\n  "skill": "x"\n}\n```',
    "add_skill": '🔧 Researcher wants to run add_skill\n```json\n{\n  "content_hash": "x"\n}\n```',
    "approve_reach": 'Open 3 threads in #general and #news?\n```json\n{\n  "people": 0,\n  "places": 2,\n  "threads": 3,\n  "where": "#general and #news"\n}\n```',
    "approve_server_skill_update": '🔧 Researcher wants to run approve_server_skill_update\n```json\n{\n  "skill_id": "x"\n}\n```',
    "change_setting": "🔧 Researcher wants to run change_setting\n```json\n{}\n```",
    "change_workspace_settings": "🔧 Researcher wants to run change_workspace_settings\n```json\n{}\n```",
    "compute_extend_session": '🔧 Researcher wants to run compute_extend_session\n```json\n{\n  "hours": "x"\n}\n```',
    "compute_launch_session": '🔧 Researcher wants to run compute_launch_session\n```json\n{\n  "template": "x"\n}\n```',
    "create_attachment_upload_url": "🔧 Researcher wants to run create_attachment_upload_url\n```json\n{}\n```",
    "create_notebook_upload_url": "🔧 Researcher wants to run create_notebook_upload_url\n```json\n{}\n```",
    "create_watch": '🔧 Researcher wants to run create_watch\n```json\n{\n  "source": "x"\n}\n```',
    "delete_allowance": '🔧 Researcher wants to run delete_allowance\n```json\n{\n  "allowance_id": "x"\n}\n```',
    "delete_post": '🔧 Researcher wants to run delete_post\n```json\n{\n  "message": "x"\n}\n```',
    "lead_intake_resolve": '🔧 Researcher wants to run lead_intake_resolve\n```json\n{\n  "resolution": "x"\n}\n```',
    "microsoft_send": '🔧 Researcher wants to run microsoft_send\n```json\n{\n  "action": "x"\n}\n```',
    "microsoft_write": '🔧 Researcher wants to run microsoft_write\n```json\n{\n  "method": "x"\n}\n```',
    "publish": "🔧 Researcher wants to run publish\n```json\n{}\n```",
    "publish_report": "🔧 Researcher wants to run publish_report\n```json\n{}\n```",
    "remove_my_data": '🔧 Researcher wants to run remove_my_data\n```json\n{\n  "kind": "x"\n}\n```',
    "request_agent_backend_switch": '🔧 Researcher wants to run request_agent_backend_switch\n```json\n{\n  "expected_revision": "x"\n}\n```',
    "request_channel_pin": '🔧 Researcher wants to run request_channel_pin\n```json\n{\n  "expected_revision": 0,\n  "model": "gpt-5",\n  "preview_digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n  "provider": "openai"\n}\n```',
    "request_channel_pin_clear": '🔧 Researcher wants to run request_channel_pin_clear\n```json\n{\n  "preview_digest": "x"\n}\n```',
    "request_provider_allowlist": '🔧 Researcher wants to run request_provider_allowlist\n```json\n{\n  "expected_revision": "r1",\n  "preview_digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",\n  "providers": [\n    "openai",\n    "gemini"\n  ]\n}\n```',
    "restore_library_skill_version": '🔧 Researcher wants to run restore_library_skill_version\n```json\n{\n  "skill_id": "x"\n}\n```',
    "resume_watch": '🔧 Researcher wants to run resume_watch\n```json\n{\n  "watch_id": "x"\n}\n```',
    "revert_agent": '🔧 Researcher wants to run revert_agent\n```json\n{\n  "agent_id": "x"\n}\n```',
    "revoke_web_link": '🔧 Researcher wants to run revoke_web_link\n```json\n{\n  "kind": "x"\n}\n```',
    "rotate_watch_key": '🔧 Researcher wants to run rotate_watch_key\n```json\n{\n  "watch_id": "x"\n}\n```',
    "set_agent_helpers": '🔧 Researcher wants to run set_agent_helpers\n```json\n{\n  "agent_id": "x"\n}\n```',
    "set_agent_owners": '🔧 Researcher wants to run set_agent_owners\n```json\n{\n  "agent_id": "x"\n}\n```',
    "set_agent_web_access": '🔧 Researcher wants to run set_agent_web_access\n```json\n{\n  "agent_id": "x"\n}\n```',
    "set_routine_sandbox_tools": "🔧 Researcher wants to run set_routine_sandbox_tools\n```json\n{}\n```",
    "set_thread_model": '🔧 Researcher wants to run set_thread_model\n```json\n{\n  "revision": "x"\n}\n```',
    "start_long_job": '🔧 Researcher wants to run start_long_job\n```json\n{\n  "command": "x"\n}\n```',
    "update_watch": '🔧 Researcher wants to run update_watch\n```json\n{\n  "expected_revision": "x"\n}\n```',
    "update_web_person": '🔧 Researcher wants to run update_web_person\n```json\n{\n  "person_id": "x"\n}\n```',
}


def _owner_words() -> Presentation:
    def title(args: Args) -> str:
        return f"Share {args.get('file')} with {args.get('to')}?"

    def lines(args: Args) -> tuple[str, ...]:
        return ("It leaves the company.", f"To: {args.get('to')}", f"File: {args.get('file')}")

    return Presentation(title=title, lines=lines, after="Shared. Tell the person.")


def test_todays_cards_keep_todays_words() -> None:
    """Every card the gate can make for a tool on today's rule reads as recorded: its
    headline, its arguments as a JSON block (the providers and the model a switch card
    approves included), main's footer, and Approve and Deny. A presentation given for a
    version-1 card changes nothing."""
    assert sorted(_RECORDED) == sorted(confirmation_gated_tools()), "one record per gated tool"
    for name, recorded in _RECORDED.items():
        card = _todays_card(name)
        assert "\n".join((card.headline, *card.facts)) == recorded, name
        assert card.footer == host_calls.FOOTER, name
        assert [button.label for button in card.buttons] == ["Approve", "Deny"], name
        row = _row(name, {"route": "daimon", "args": _ARGS.get(name, {})})
        assert requested_call_card(row, _owner_words()) == requested_call_card(row), name


def test_an_owner_card_reads_as_its_presentation() -> None:
    """A version-2 card: the presentation's title as the headline, each line its own fact,
    the consequence first, main's footer, Approve and Deny. Closed, it keeps one line."""
    args = {"file": "q3.csv", "to": "partner@example.org"}
    reference = {"args": args, "digest": 2, "part": "outside", "revision": 1, "rule": "owner"}
    card = requested_call_card(_row("share_made_up", reference), _owner_words())

    assert card.headline == "Share q3.csv with partner@example.org?"
    assert card.facts == ("It leaves the company.", "To: partner@example.org", "File: q3.csv")
    assert card.footer == "Only {requester} can approve. Expires {expires}."
    assert [button.label for button in card.buttons] == ["Approve", "Deny"]
    closed = {
        text: answered_call_card(text, approved=text == host_calls.APPROVED_TEXT).headline
        for text in (
            host_calls.APPROVED_TEXT,
            host_calls.DENIED_TEXT,
            host_calls.CHANGED_TEXT,
            host_calls.EXPIRED_TEXT,
        )
    }
    assert list(closed.values()) == [
        "✅ Approved. It runs in a moment.",
        "🛡️ Denied. Nothing ran.",
        "🛡️ What this does changed after you were asked, so nothing ran. "
        "Ask again to see it as it is now.",
        "⌛ This request ended before anyone clicked. Ask again to redo it.",
    ]
