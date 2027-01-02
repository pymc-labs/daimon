"""Every direct message Daimon sends by itself names its server, or is listed with why not.

Found by AST: each place the bot, the scheduler or the MCP server opens a person's DM
(`create_dm`, `open_dm`, `open_member_dm`, `open_discord_dm`, `send_discord_dm`,
`send_discord_error_dm`) or sends to a `user`, `member`, `owner` or `recipient`. A sender is
`COVERED` when its function holds the marker that puts the server in the text, or `LEFT`
with its reason (it only opens the DM, or the text is an agent's, or the person asked
for it). A new sender is in neither and fails here: name the server in it and list it.
No database -- this reads the source.
"""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PACKAGES = ROOT / "packages"

OPENERS = frozenset(
    {
        "create_dm",
        "open_dm",
        "open_member_dm",
        "open_discord_dm",
        "send_discord_dm",
        "send_discord_error_dm",
    }
)
RECIPIENTS = frozenset({"user", "member", "owner", "recipient", "place"})

D = "packages/adapters/discord/daimon/adapters/discord"
C = "packages/core/daimon/core"
M = "packages/adapters/mcp/daimon/adapters/mcp"
S = "packages/adapters/scheduler/daimon/adapters/scheduler"

#: sender -> text in its outermost function that carries the server.
COVERED = {
    f"{D}/bot.py::DaimonBot._post_to_guild": "_naming",
    f"{D}/bot.py::DaimonBot._go_on_in_private.tell": "with_server(",
    f"{D}/bot.py::DaimonBot._poll_watch_import_notices.deliver": "server_of",
    f"{D}/bot.py::DaimonBot._run_dm_timer": "server_of",
    f"{D}/bot.py::DaimonBot._run_watch_report": "server_of",
    f"{D}/budget_notice.py::discord_budget_notifier.send": "server",
    f"{D}/commands/share_secret.py::confirm.send": "server=",
    f"{D}/commands/share_secret.py::share.send": "server=",
    f"{D}/feedback_reactions.py::FeedbackReactionCog._offer_support": "server",
    f"{D}/feedback_reactions.py::FeedbackReactionCog._send_feedback_prompt": "server",
    f"{D}/lead_notice.py::discord_lead_notifier.send": "server_of",
    f"{D}/lead_notice.py::discord_named_hold_notifier.prepare": "server_of",
    f"{D}/routine_delivery.py::make_discord_poster._dm_fallback": "_server(",
    f"{D}/routine_delivery.py::make_discord_poster._post": "small_line",
    f"{D}/timer_delivery.py::deliver_dm_timer.owner_dm": "small_line",
    f"{D}/watch_delivery.py::deliver_dm_report.opened": "small_line",
    f"{D}/workflow_cards.py::card_sender.send": "dm_card(",
    f"{D}/workflow_delivery.py::make_discord_workflow_poster.place": "post_words(",
    f"{M}/tools/secret_shares.py::share_secret_with_impl.send": "server=",
    f"{M}/tools/github_request_delivery.py::deliver_personal_denial_card.post_or_edit": "dm_card_parts(",
    f"{M}/tools/github_request_delivery.py::deliver_private_request_card": "dm_card_parts(",
    f"{M}/tools/discord/_app_install_button.py::_post_app_install_button_impl": 'fact_lines(("Server"',
    f"{M}/tools/discord/_credential_button.py::_post_credential_button_impl": "place.shown(card)",
    f"{M}/tools/discord/_switch_card.py::post_switch_card": "place.shown(card)",
    f"{M}/tools/watches.py::private_owner_message": "thing_in(",
}

LEFT = {
    f"{D}/timer_delivery.py::_deliver": "sends the turn text; its caller adds the server line",
    f"{M}/tools/discord/_wizard.py::_post_wizard_impl": "refuses direct messages before sending",
    f"{D}/bot.py::DaimonBot.__init__": "hands the opener to the budget notifier, which is covered",
    f"{D}/bot.py::DaimonBot.setup_hook": "hands the opener to the delivery loops, which are covered",
    f"{D}/bot.py::DaimonBot.open_member_dm": "opens the DM and sends nothing",
    f"{D}/bot.py::DaimonBot._watch_report_dm_opener": "opens the DM and sends nothing",
    f"{D}/bot.py::DaimonBot._refuse_message": "answers in the server's channel, never in a DM",
    f"{D}/bot.py::DaimonBot._card_rounds": "hands the opener to card_sender, which is covered",
    f"{D}/budget_notice.py::_deliver_notice": "sends the text its caller composed",
    f"{D}/budget_notice.py::send_member_notice": "sends the text its caller composed",
    f"{D}/budget_notice.py::send_watch_notice": "sends the text poll_watch_notices composed",
    f"{D}/budget_notice.py::with_budget_notifier": "hands the opener to the budget notifier",
    f"{D}/commands/direct_messages.py::DirectMessageCog.dm": "the person asked for this DM",
    f"{D}/commands/direct_messages.py::DirectMessageCog.go_on": "queued turn in the DM the person opened",
    f"{D}/commands/direct_messages.py::DirectMessageCog.start_private_answer": "the person pressed Go on in private",
    f"{D}/message_lifecycle.py::DiscordMessages._deliver": "answers in the server's channel, never in a DM",
    f"{D}/routine_delivery.py::make_discord_routine_poster": "hands the opener to make_discord_poster",
    f"{M}/tools/direct_messages.py::send_direct_message_impl": "an agent's own words, asked for by a person",
    f"{S}/main.py::_fire_deps": "hands the openers to the fire code",
    f"{S}/main.py::_fire_deps.deps": "hands the openers to the fire code",
    f"{S}/workflows/lane_turn.py::HeadlessLaneTurn._dm_channel": "opens the DM for a workflow turn",
    f"{C}/direct_messages.py::_run_dm_fire": "an agent's own DM routine turn",
    f"{C}/direct_messages.py::_with_owner_dm": "opens the owner's DM for an agent's own turn",
    f"{C}/direct_messages.py::run_dm_routine": "an agent's own DM routine turn",
    f"{C}/direct_messages.py::run_dm_watch": "an agent's own DM watch turn",
    f"{C}/fire/run.py::FireDeps": "the default opener, sends nothing",
    f"{C}/fire/run.py::_dm_routine_relay": "opens the DM for an agent's own turn",
    f"{C}/fire/run.py::_fire_dm": "an agent's own DM routine turn",
    f"{C}/owner_notices.py::discord_owner_dm.send": "sends the notice build_owner_notifier composed",
}


def _is_sender(node: ast.AST) -> bool:
    """A call of a DM opener (or its mention handed on), or `.send` to a person."""
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        owner = node.func.value
        if node.func.attr == "send" and isinstance(owner, ast.Name) and owner.id in RECIPIENTS:
            return True
    name = node.attr if isinstance(node, ast.Attribute) else getattr(node, "id", "")
    return name in OPENERS and isinstance(getattr(node, "ctx", None), ast.Load)


def _scan(path: Path, found: dict[str, str]) -> None:
    source = path.read_text()
    rel = path.relative_to(ROOT).as_posix()

    def visit(node: ast.AST, names: list[str], outer: ast.AST | None) -> None:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            names = [*names, node.name]
            if outer is None and not isinstance(node, ast.ClassDef):
                outer = node
        if _is_sender(node):
            found[f"{rel}::{'.'.join(names)}"] = ast.get_source_segment(source, outer or node) or ""
        for child in ast.iter_child_nodes(node):
            visit(child, names, outer)

    visit(ast.parse(source), [], None)


def _senders() -> dict[str, str]:
    """`file::Class.function` of each sender -> the source of its outermost function."""
    found: dict[str, str] = {}
    for path in sorted(PACKAGES.glob("**/daimon/**/*.py")):
        _scan(path, found)
    return found


def test_every_direct_message_sender_is_covered_or_left_with_a_reason() -> None:
    found = _senders()
    assert len(found) > 30, "the scan found too few senders to prove anything"
    unlisted = sorted(set(found) - set(COVERED) - set(LEFT))
    assert not unlisted, (
        "A direct message Daimon sends by itself must say which server it is about. "
        f"Name the server in it and add it to COVERED, or to LEFT with its reason: {unlisted}"
    )
    stale = sorted((set(COVERED) | set(LEFT)) - set(found))
    assert not stale, f"No longer a sender; remove from the lists: {stale}"
    both = sorted(set(COVERED) & set(LEFT))
    assert not both, f"Listed as covered and as left: {both}"


def test_a_covered_sender_holds_the_text_that_names_the_server() -> None:
    found = _senders()
    missing = [key for key, marker in COVERED.items() if key in found and marker not in found[key]]
    assert not missing, f"These no longer hold the text that names their server: {missing}"
