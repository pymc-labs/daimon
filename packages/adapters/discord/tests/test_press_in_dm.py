"""A press in a direct message is answered on the pressed message, not beside it."""

from __future__ import annotations

import ast
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import daimon.adapters.discord as adapter
import discord
import pytest
from daimon.adapters.discord.card import card_rows, card_view
from daimon.adapters.discord.names import server_name
from daimon.adapters.discord.press import acknowledge, tell_expired, tell_presser
from daimon.core.discord_card import component_text

from .shared_fakes import posted, press


def approval():
    button = discord.ui.Button(label="Approve", custom_id="approve:1")
    return card_view("Delete the file?", controls=card_rows([button]))


def refused(status=400):
    return discord.HTTPException(SimpleNamespace(status=status, reason="Bad Request"), "no")


async def test_a_card_in_a_dm_takes_the_line_and_keeps_its_buttons() -> None:
    first = press(posted(view=approval()))
    await tell_presser(first, "That run already ended.")

    view = first.edit_original_response.await_args.kwargs["view"]
    assert component_text(view.to_components()) == ["Delete the file?", "That run already ended."]
    assert [i.custom_id for i in view.walk_children() if isinstance(i, discord.ui.Button)] == [
        "approve:1"
    ]
    assert view.is_finished(), "a listening copy would take the buttons from the view that answers"
    first.response.send_message.assert_not_awaited()

    second = press(posted(view=view), acknowledged=True)
    await tell_presser(second, "Still ended.")
    again = second.edit_original_response.await_args.kwargs["view"]
    assert component_text(again.to_components()) == ["Delete the file?", "Still ended."]


async def test_a_plain_message_in_a_dm_takes_the_line_and_only_the_last_one() -> None:
    first = press(posted(content="## Send the report?"))
    await tell_presser(first, "That didn't work.")
    once = first.edit_original_response.await_args.kwargs
    assert "view" not in once, "an edit that names no view leaves the buttons"

    second = press(posted(content=once["content"]))
    await tell_presser(second, "Pick a date first.")
    twice = second.edit_original_response.await_args.kwargs["content"]
    assert (
        twice.replace("\N{INVISIBLE SEPARATOR}", "") == "## Send the report?\n\nPick a date first."
    )


async def test_a_finished_form_says_so_and_the_message_loses_its_buttons() -> None:
    card = press(posted(view=approval()))
    await tell_presser(card, "Thanks for the feedback.", done=True)
    view = card.edit_original_response.await_args.kwargs["view"]
    assert component_text(view.to_components()) == ["Delete the file?", "Thanks for the feedback."]
    assert not [i for i in view.walk_children() if isinstance(i, discord.ui.Button)]

    plain = press(posted(content="## Send the report?"))
    await tell_presser(plain, "Sent.", done=True)
    assert plain.edit_original_response.await_args.kwargs["view"] is None


@pytest.mark.parametrize("acknowledged", [False, True])
async def test_a_card_that_changed_since_the_press_does_not_get_its_old_words_back(
    acknowledged,
) -> None:
    """Approve and then Deny, before the first answer shows: the second finds an old card."""
    it = press(posted(view=approval()), acknowledged=acknowledged)
    it.original_response.return_value = posted(view=card_view("Approved"))
    await tell_presser(it, "This was already answered.")
    it.response.edit_message.assert_not_awaited()
    view = it.edit_original_response.await_args.kwargs["view"]
    assert component_text(view.to_components()) == ["Approved", "This was already answered."]
    assert not [i for i in view.walk_children() if isinstance(i, discord.ui.Button)]


async def test_a_question_that_ran_out_of_time_says_so_in_a_dm_and_not_in_a_server() -> None:
    dm = press(posted(view=approval()))
    await tell_expired(dm, "This request has ended.")
    view = dm.edit_original_response.await_args.kwargs["view"]
    assert component_text(view.to_components()) == [
        "Delete the file?",
        "**Not answered in time.**\nAsk again if it still matters.",
    ]
    assert not [i for i in view.walk_children() if isinstance(i, discord.ui.Button)]

    server = press(posted(view=approval()), guild_id=77)
    await tell_expired(server, "This request has ended.")
    assert server.response.send_message.await_args.kwargs["ephemeral"] is True


@pytest.mark.parametrize("acknowledged", [False, True])
async def test_a_server_press_and_a_command_get_a_private_notice(acknowledged) -> None:
    for message, guild_id in ((posted(view=approval()), 77), (None, None)):
        it = press(message, guild_id=guild_id, acknowledged=acknowledged)
        await tell_presser(it, "Only an admin can do that.")
        said = it.followup.send if acknowledged else it.response.send_message
        assert said.await_args.kwargs["ephemeral"] is True
        it.response.edit_message.assert_not_awaited()
        it.edit_original_response.assert_not_awaited()


async def test_a_server_message_only_the_presser_sees_comes_back_with_the_line() -> None:
    card = approval()
    it = press(posted(view=card), guild_id=77)
    it.original_response.return_value = posted(view=card_view("Deleting…"))
    for words in ("Try that again.", "Still not deleted."):
        await tell_presser(it, words, card=card)
        view = it.edit_original_response.await_args.kwargs["view"]
        assert component_text(view.to_components()) == ["Delete the file?", words]
        assert view is card and not view.is_finished(), "its buttons go on answering"
    it.response.send_message.assert_not_awaited()


async def test_a_line_the_message_cannot_take_is_still_said() -> None:
    it = press(posted(view=approval()), acknowledged=True)
    it.edit_original_response.side_effect = refused()
    await tell_presser(it, "That run already ended.")
    assert it.followup.send.await_args.kwargs["ephemeral"] is True


async def test_only_a_server_press_opens_a_private_wait() -> None:
    dm, server = press(posted(view=approval())), press(posted(view=approval()), guild_id=77)
    await acknowledge(dm)
    await acknowledge(server)
    dm.response.defer.assert_awaited_once_with()
    server.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)


def test_a_server_is_named_only_while_the_bot_is_in_it() -> None:
    client = MagicMock(spec=discord.Client)
    guild = MagicMock(spec=discord.Guild)
    guild.name = "Acme"
    client.get_guild = lambda guild_id: guild if guild_id == 77 else None
    assert server_name(client, "77") == "Acme"
    assert server_name(client, "78") is None
    assert server_name(client, "web") is None


# --- every path a direct message can reach answers through press.py ---

ADAPTER = Path(adapter.__file__).parent

#: Modules a direct message never reaches: server commands, panels and staff controls.
SERVER_ONLY = {
    "agent_setup/": "/agent-setup is a server command",
    "billing_panel/": "/billing is a server command",
    "routines_panel/": "/routines is a server command",
    "commands/agent_setup.py": "server command",
    "commands/away.py": "server command",
    "commands/billing.py": "server command",
    "commands/github.py": "server command",
    "commands/help.py": "server command",
    "commands/here.py": "server command",
    "commands/leads.py": "server command",
    "commands/memory.py": "server command",
    "commands/routines.py": "server command",
    "commands/settings.py": "server command",
    "commands/workflows.py": "server command",
    "checks.py": "admin and server guards run on server commands and panels only",
    "support_settle.py": "staff settle a request in the server's support channel",
    "thread_handoff.py": "buttons of a server conversation thread",
}

#: (module, function) -> why an ephemeral message stays. A bare module is every call in it.
ALLOWED: dict[tuple[str, str | None], str] = {
    ("bot.py", "DaimonBot._tell_not_registered"): "a server the bot is not set up in",
    ("commands/direct_messages.py", "DirectMessageCog._fresh_thread"): "/new in a server thread",
    ("commands/direct_messages.py", "DirectMessageCog._new_conversation"): (
        "/new outside a direct message with Daimon"
    ),
    ("commands/direct_messages.py", "DirectMessageCog.dm"): "/dm-me is a server command",
    ("commands/direct_messages.py", "DirectMessageCog.dm_settings"): (
        "/dm-settings outside a direct message with Daimon"
    ),
    ("commands/model.py", "ModelCog.model"): "slash command: nothing was pressed",
    ("commands/privacy.py", "PrivacyCog.privacy"): (
        "slash command: the private panel goes when it is closed or left alone"
    ),
    ("commands/share_secret.py", "reveal"): "a secret's value is shown once, to its reader",
    ("commands/share_secret.py", "ShareSecretCog.share_secret"): "slash command refusal",
    ("connection_forms.py", "_answer"): "the sign-in link is private to the person",
    ("document_versions.py", "hand_back"): "server only: in a DM the file is a normal message",
    ("github_connect_button.py", "GitHubConnectButton._reveal"): "private link with a token",
    ("privacy_panel/modal.py", "DeleteConfirmModal.on_submit"): (
        "a form another one overtook: a line could replace what the deletion says"
    ),
    (
        "privacy_panel/view.py",
        "PrivacyCard.interaction_check",
    ): "someone else pressed: servers only",
    ("privacy_panel/view.py", "PrivacyCard.turn_into"): (
        "the panel is gone, and how a deletion ended must still be told"
    ),
    ("support_escalation.py", "SupportEscalateButton._open"): (
        "the menu opens from an answer, which cannot become a menu; it goes by itself"
    ),
    ("tool_confirmation.py", "_ConfirmationView._on_details"): (
        "details too long for the card stay in pages, as in a server"
    ),
}


def ephemeral_calls() -> set[tuple[str, str]]:
    """(module, function) of every call that sets `ephemeral` to anything but False."""
    found: set[tuple[str, str]] = set()
    for path in sorted(ADAPTER.rglob("*.py")):
        module = path.relative_to(ADAPTER).as_posix()
        if module == "press.py" or module.startswith(tuple(SERVER_ONLY)):
            continue

        def visit(node: ast.AST, scope: str, module: str = module) -> None:
            for child in ast.iter_child_nodes(node):
                inner = scope
                if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                    inner = f"{scope}.{child.name}" if scope else child.name
                if isinstance(child, ast.Call):
                    for kw in child.keywords:
                        if kw.arg == "ephemeral" and not (
                            isinstance(kw.value, ast.Constant) and kw.value.value is False
                        ):
                            found.add((module, scope))
                visit(child, inner)

        visit(ast.parse(path.read_text()), "")
    return found


def test_a_dm_reaches_no_ephemeral_message_that_press_py_does_not_choose() -> None:
    loose = {
        call for call in ephemeral_calls() if call not in ALLOWED and (call[0], None) not in ALLOWED
    }
    assert not loose, (
        f"use press.tell_presser or press.acknowledge, or list it with a reason: {loose}"
    )


def test_every_allowed_ephemeral_message_still_exists() -> None:
    calls = ephemeral_calls()
    gone = [
        key
        for key in ALLOWED
        if not any(c == key or (key[1] is None and c[0] == key[0]) for c in calls)
    ]
    assert not gone, f"allowed but no longer ephemeral: {gone}"


def test_every_server_only_module_exists() -> None:
    assert [m for m in SERVER_ONLY if not (ADAPTER / m).exists()] == []


# --- every handler of a posted card that gives up without a server says why it may ---

#: (module, function) -> why a press that names no server stops there, or where it goes on.
WITHOUT_A_SERVER = {
    ("credential_modals.py", "_dispatch_origin_thread"): "a direct message opens its own wake",
    (
        "credential_origin.py",
        "is_credential_interaction_valid",
    ): "a direct message has its own rule",
    ("credential_repo_bind.py", "refuse_if_shared_and_not_admin_for_request"): (
        "no new card asks for a repo key"
    ),
    ("github_connect_button.py", "GitHubConnectButton._reveal"): (
        "a server's button; in a direct message the card holds the link itself"
    ),
    ("posted_controls/host_call.py", "HostCallControl.callback"): (
        "a server the bot cannot see; a direct message goes on"
    ),
    ("workflow_cards.py", "_presser"): "a direct message is read by `_dm_presser`",
    ("workflow_cards.py", "_answer"): "a direct message goes on once its presser is known",
}


def _no_server(test: ast.expr) -> bool:
    """Whether `test` asks if there is no server: `guild_id is None`, `not interaction.guild`."""
    for node in ast.walk(test):
        subject = None
        if isinstance(node, ast.Compare) and isinstance(node.ops[0], ast.Is):
            subject = node.left
        elif isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
            subject = node.operand
        if isinstance(subject, ast.Attribute | ast.Name) and ast.unparse(subject).rpartition(".")[
            2
        ] in ("guild", "guild_id"):
            return True
    return False


def give_ups() -> set[tuple[str, str]]:
    """(module, function) of every press that leaves its handler when it names no server."""
    found: set[tuple[str, str]] = set()
    for path in sorted(ADAPTER.rglob("*.py")):
        module = path.relative_to(ADAPTER).as_posix()
        if module.startswith((*SERVER_ONLY, "commands/")):
            continue

        def visit(node: ast.AST, scope: str, pressed: bool, module: str = module) -> None:
            for child in ast.iter_child_nodes(node):
                inner, takes = scope, pressed
                if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                    inner = f"{scope}.{child.name}" if scope else child.name
                if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef):
                    args = child.args
                    takes = any(a.arg == "interaction" for a in (*args.args, *args.kwonlyargs))
                if (
                    isinstance(child, ast.If)
                    and pressed
                    and _no_server(child.test)
                    and any(isinstance(n, ast.Return | ast.Raise) for n in ast.walk(child))
                ):
                    found.add((module, scope))
                visit(child, inner, takes)

        visit(ast.parse(path.read_text()), "", False)
    return found


def test_a_posted_card_gives_up_without_a_server_only_where_listed() -> None:
    assert give_ups() == set(WITHOUT_A_SERVER), (
        "a press in a direct message names no server: read the card's own record "
        "(`checks.card_presser`), or list the handler with its reason"
    )
