"""What an admin's review of a GitHub request offers, and what each press of it does.

Both platforms run their real press handlers against saved requests. Review and Cancel use
constructed ids. Approve and Decline use buttons returned by the review. The test checks the
refusal text, the absence of buttons in the answer and every saved request column.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, NamedTuple
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.agent_setup import github_requests as discord_cards
from daimon.adapters.slack.agent_setup import github_requests as slack_cards
from daimon.core.discord_card import component_text
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.github_access_requests import AccessRequest, grant_wake_key
from daimon.core.stores.github_links import save_verified_link
from daimon.core.stores.task_continuations import record_continuation
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_account, make_platform_principal
from sqlalchemy import text

from .test_card_gates import ADMIN, GUILD, MAYA, ROOM, TEAM, THREAD, World
from .test_card_gates import world as world

CARD, OWN_CARD, SAM = "9050", "9001", "89"
GONE = "This request is unavailable."
UNREADABLE = (
    "The access settings here could not be read, so nothing was changed. "
    "Ask an admin to check them."
)

both = pytest.mark.parametrize("world", ["discord", "slack"], indirect=True)


#: Something that happens before Discord answers.
Step = Callable[..., Awaitable[None]] | None


class Button(NamedTuple):
    """One button as it was sent: Discord's custom id, or Slack's action id and value."""

    label: str
    id: str
    value: str = ""


@dataclass
class Screen:
    """What the presser reads in private, and the buttons under it in order."""

    lines: list[str]
    buttons: list[Button] = field(default_factory=list[Button])

    def button(self, label: str) -> Button:
        [found] = [button for button in self.buttons if button.label == label]
        return found


def _buttons(found: Any) -> list[Button]:
    if isinstance(found, list):
        return [button for item in found for button in _buttons(item)]  # pyright: ignore[reportUnknownVariableType]
    if not isinstance(found, dict):
        return []
    if found.get("type") == 2:
        return [Button(found["label"], found.get("custom_id") or found["url"])]
    if found.get("type") == "button":
        label = found["text"]["text"]
        return [Button(label, found["action_id"], found.get("value") or found.get("url", ""))]
    return [button for value in found.values() for button in _buttons(value)]  # pyright: ignore[reportUnknownVariableType]


async def _sql(w: World, statement: str) -> None:
    async with w.sessions.begin() as session:
        await session.execute(text(statement))


async def _saved(w: World, *, repo: str = "acme/site") -> AccessRequest:
    """Maya's request in a room, with its one card for the admins."""
    request = await w.ask(room=True, repo=repo)
    await _sql(w, f"UPDATE github_access_requests SET admin_card_message_id = '{CARD}'")
    if w.platform == "slack":
        w.bad = {"ok": True, "message_ts": "9.1"}  # What Slack answers from here on.
    return request


async def _second_admin(w: World) -> None:
    w.admins.add(SAM)
    async with w.sessions.begin() as session:
        tenant = await get_tenant(session, w.tenant_id)
        assert tenant is not None
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform=w.platform, external_id=SAM, tenant=tenant, account=account
        )
        await set_role(session, account.id, Role.ADMIN)
        w.accounts[SAM] = account.id


async def _maya_signs_in(w: World) -> None:
    async with w.sessions.begin() as session:
        await save_verified_link(
            session, intent_account_id=w.accounts[MAYA], platform=w.platform,
            platform_user_id=MAYA, github_user_id=18, login="maya", access_token="a",
            refresh_token="r", expires_in=3600, refresh_expires_in=7200, fernet=w.adapter.fernet,
        )  # fmt: skip


async def _row(w: World) -> dict[str, Any]:
    """Every column of the one request."""
    async with w.sessions() as session:
        rows = await session.execute(text("SELECT * FROM github_access_requests"))
        return dict(rows.mappings().one())


async def review(w: World, request: AccessRequest, *, by: str = ADMIN) -> Screen:
    """An admin presses Review on the shared card."""
    shown = (
        Button("Review", f"github_request:{request.id}:review")
        if w.platform == "discord"
        else Button("Review", "github_request__review", str(request.id))
    )
    return await press(w, request, shown, by=by)


async def press(
    w: World, request: AccessRequest, pressed: Button, *, by: str = ADMIN, own: bool = False,
    while_answered: Step = None, while_sent: Step = None,
) -> Screen:  # fmt: skip
    """Press a button of the shared card, of the private screen it opened, or of the asker's
    `own` card.

    `while_answered` happens while the pressed screen changes, and `while_sent` while the presser
    gets the link to GitHub: on Discord in a message of its own, on Slack in that screen."""
    if w.platform == "discord":
        return await _press_discord(w, pressed, by, own, while_answered, while_sent)
    w.while_shown += [step for step in (while_answered or while_sent,) if step]
    window = {"request_id": str(request.id), "channel_id": ROOM, "message_id": CARD}
    where: dict[str, Any] = (
        {"channel": {"id": ROOM}, "message": {"ts": CARD}, "trigger_id": "t"}
        if pressed.label == "Review"
        else {"channel": {"id": ROOM}, "container": {"message_ts": OWN_CARD}}
        if own
        else {"view": {"id": "V1", "private_metadata": json.dumps(window)}}
    )
    w.sent.clear()
    w.tried.clear()
    await slack_cards.handle_action(w.adapter, {
        "team": {"id": TEAM, "name": "Acme"}, "user": {"id": by, "name": "Ada"},
        "actions": [{"action_id": pressed.id, "value": pressed.value}], **where,
    })  # fmt: skip
    sent = w.sent[0]
    if "view" not in sent:
        assert w.tried[0] == "chat.postEphemeral" and sent["user"] == by
        # A refusal is a notice of its own, shown only to the presser.
        blocks = sent["attachments"][0]["blocks"] if "attachments" in sent else sent["blocks"]
    else:
        assert w.tried[0] == ("views.open" if pressed.label == "Review" else "views.update")
        blocks = sent["view"]["blocks"]
    words = "\n".join(
        part["text"]
        for block in blocks
        if block["type"] == "section"
        for part in ([block["text"]] if "text" in block else block["fields"])
    )
    return Screen(words.replace("*", "").splitlines(), _buttons(blocks))


async def _press_discord(
    w: World, button: Button, by: str, own: bool, while_answered: Step, while_sent: Step
) -> Screen:
    admin = SimpleNamespace(
        id=int(by), display_name="Ada",
        guild_permissions=SimpleNamespace(
            administrator=by in w.admins, manage_guild=by in w.admins
        ),
    )  # fmt: skip
    guild = SimpleNamespace(
        id=int(GUILD), name="Acme", owner_id=int(ADMIN),
        get_member=lambda _id: admin if w.members_known else None,
        fetch_member=AsyncMock(return_value=admin),
    )  # fmt: skip
    w.pressed = pressed = MagicMock()
    pressed.data = {"custom_id": button.id}
    pressed.message.id = int(CARD if button.label == "Review" else OWN_CARD if own else 1)
    pressed.channel_id, pressed.user.id = int(THREAD), int(by)
    pressed.client = discord.Client(intents=discord.Intents.none())
    pressed.client.get_guild = lambda _id: guild
    pressed.response.defer = AsyncMock()
    pressed.edit_original_response = AsyncMock(side_effect=while_answered)
    pressed.response.edit_message = AsyncMock(side_effect=while_answered)
    pressed.response.send_message = AsyncMock()
    pressed.followup.send = AsyncMock(side_effect=while_sent)
    w.shown.clear()
    assert await discord_cards.handle_request_card(pressed, w.adapter)
    if not own:
        pressed.response.send_message.assert_not_awaited()
    [screen, *_] = [
        *pressed.response.send_message.await_args_list,
        *pressed.followup.send.await_args_list,
        *pressed.edit_original_response.await_args_list,
        *pressed.response.edit_message.await_args_list,
    ]
    components = screen.kwargs["view"].to_components()
    words = "\n".join(component_text(components))
    return Screen(words.removeprefix("### ").splitlines(), _buttons(components))


def _only_the_presser_reads_it(w: World) -> None:
    """After a refused press, nobody else's card changes: not Maya's, and not the shared one.

    `shown` has each message sent or edited on Discord; `tried` has every call to Slack."""
    assert w.shown == []
    assert w.tried == (["views.update"] if w.platform == "slack" else [])


def _cancel(w: World, request: AccessRequest) -> Button:
    """The Cancel request button of Maya's own card."""
    if w.platform == "discord":
        return Button("Cancel request", f"github_request:{request.id}:cancel")
    return Button("Cancel request", "github_request__decision", f"{request.id}:cancel")


# --- a Decline that comes after the request is over ----------------------------------------------


@both
@pytest.mark.parametrize(
    "first", ["approves", "approves unlinked", "declines", "cancels", "expires", "is late"]
)
async def test_an_old_decline_changes_nothing_once_the_request_is_over(
    world: World, first: str
) -> None:
    request = await _saved(world)
    await _second_admin(world)
    if first != "approves unlinked":
        await _maya_signs_in(world)
    sams = await review(world, request, by=SAM)
    adas = await review(world, request)
    # A request past its deadline keeps its status until the expiry poller runs: it is over all
    # the same.
    over = {
        "approves": "ready",
        "approves unlinked": "ready",
        "declines": "declined",
        "cancels": "cancelled",
        "expires": "expired",
        "is late": "open",
    }[first]
    if first.startswith("approves"):
        done = await press(world, request, adas.button("Approve"))
        assert done == Screen(["✓ Added. Researcher is continuing."])
    elif first == "declines":
        assert await press(world, request, adas.button("Decline")) == Screen(["Declined."])
    elif first == "cancels":
        done = await press(world, request, _cancel(world, request), by=MAYA, own=True)
        assert done == Screen(["Request cancelled."])
    else:
        status = "'expired'" if first == "expires" else "status"
        await _sql(
            world,
            f"UPDATE github_access_requests SET status = {status}, "
            "created_at = created_at - interval '8 days', "
            "expires_at = expires_at - interval '8 days'",
        )
    before = await _row(world)
    assert before["status"] == over
    assert (before["approved_by_account_id"] is not None) == first.startswith("approves")

    assert await press(world, request, sams.button("Decline"), by=SAM) == Screen([GONE])
    _only_the_presser_reads_it(world)
    assert await _row(world) == before
    async with world.sessions() as session:
        counts = [
            await session.scalar(text(f"SELECT count(*) FROM {table}"))
            for table in ("agent_github_grants", "task_continuations")
        ]
    granted = [1, 1] if first.startswith("approves") else [0, 0]
    assert counts == granted, "the grant and its queued work"


@both
async def test_a_press_on_a_request_that_the_release_before_queued_is_refused(world: World) -> None:
    """Its approver's account is erased since, so only the queued work tells that it is over.

    The work is there before the review opens, and the review still offers the buttons. So this
    proves what a press does, and not what a review offers."""
    request = await _saved(world)
    async with world.sessions.begin() as session:
        await record_continuation(
            session, tenant_id=world.tenant_id, platform=request.platform,
            parent_channel_id=request.parent_channel_id, thread_id=request.thread_id,
            requester_account_id=request.requester_account_id, requester_external_user_id=MAYA,
            target_ma_agent_id=request.ma_agent_id, target_name=request.agent_name,
            reason="github_access_ready", idempotency_key=grant_wake_key(request.id),
            requested_work="Fix the footer",
        )  # fmt: skip
    shown = await review(world, request)
    before = await _row(world)

    assert await press(world, request, shown.button("Approve")) == Screen([GONE])
    _only_the_presser_reads_it(world)
    after = await _row(world)
    assert after["status"] == "ready"
    assert {name for name in after if after[name] != before[name]} == {"status", "updated_at"}
    assert await review(world, request) == Screen([GONE])
    for label in ("Decline", "Connect and add"):
        assert await press(world, request, shown.button(label)) == Screen([GONE])
        _only_the_presser_reads_it(world)
    assert await _row(world) == after
    async with world.sessions() as session:
        counts = [
            await session.scalar(text(f"SELECT count(*) FROM {table}"))
            for table in ("agent_github_grants", "task_continuations")
        ]
    assert counts == [0, 1], "no repo is added, and the work is not queued again"


@both
async def test_another_admin_can_decline_while_github_confirmation_is_awaited(world: World) -> None:
    """Ada opened GitHub, so she is the approver, but nothing is added before GitHub confirms."""
    request = await _saved(world, repo="acme/new")
    await _second_admin(world)
    adas = await review(world, request)
    await press(world, request, adas.button("Connect and add"))
    waiting = await _row(world)
    assert waiting["status"] == "waiting_github"
    assert waiting["approved_by_account_id"] == world.accounts[ADMIN]

    sams = await review(world, request, by=SAM)
    assert await press(world, request, sams.button("Decline"), by=SAM) == Screen(["Declined."])
    after = await _row(world)
    assert after["status"] == "declined"
    assert after["approved_by_account_id"] == world.accounts[ADMIN]
    assert {name for name in after if after[name] != waiting[name]} == {"status", "updated_at"}


@both
@pytest.mark.parametrize(
    ("label", "repo"), [("Approve", "acme/site"), ("Connect and add", "acme/new")]
)
async def test_another_approval_is_refused_while_github_confirmation_is_awaited(
    world: World, label: str, repo: str
) -> None:
    request = await _saved(world, repo=repo)
    await _second_admin(world)
    sams = await review(world, request, by=SAM)
    await _sql(
        world,
        "UPDATE github_access_requests SET status = 'waiting_github', "
        f"approved_by_account_id = '{world.accounts[ADMIN]}'",
    )
    waiting = await _row(world)

    assert await press(world, request, sams.button(label), by=SAM) == Screen([GONE])
    _only_the_presser_reads_it(world)
    assert await _row(world) == waiting


# --- a refusal says what is in the way -----------------------------------------------------------

NO_LONGER_KNOWN = "UPDATE accounts SET role = 'user'"
SOME_CHANNELS = """
    INSERT INTO tenant_access_policies (tenant_id, policy)
    SELECT tenant_id, '{"agent_rules": {"Researcher": {"runs_in": ["444"]}}}'
    FROM github_access_requests
"""


@both
@pytest.mark.parametrize(
    ("label", "repo"), [("Approve", "acme/site"), ("Connect and add", "acme/new")]
)
@pytest.mark.parametrize(
    ("change", "said"),
    [
        (
            NO_LONGER_KNOWN,
            "Daimon doesn't know you as an admin yet. Send it a message, then try again.",
        ),
        (
            SOME_CHANNELS,
            "This agent needs its own GitHub connection. In its Details, open GitHub repos, "
            "press Connect GitHub and add the repo. Then open this request again and press Approve. "
            "If it is your own request, ask the agent to continue.",
        ),
    ],
    ids=["unknown-admin", "some-channels"],
)
async def test_a_refused_approval_tells_the_admin_the_way_on(
    world: World, label: str, repo: str, change: str, said: str
) -> None:
    request = await _saved(world, repo=repo)
    shown = await review(world, request)
    await _sql(world, change)
    before = await _row(world)

    assert await press(world, request, shown.button(label)) == Screen([said])
    _only_the_presser_reads_it(world)
    assert await _row(world) == before


# --- access settings that can't be read ----------------------------------------------------------

BROKEN = """
    INSERT INTO tenant_access_policies (tenant_id, policy)
    SELECT tenant_id, '{"agent_rules": "broken"}' FROM github_access_requests
"""


@both
@pytest.mark.parametrize(
    ("label", "repo", "said", "status"),
    [
        ("Approve", "acme/site", UNREADABLE, "open"),
        ("Connect and add", "acme/new", UNREADABLE, "open"),
        ("Decline", "acme/site", "Declined.", "declined"),
    ],
)
async def test_unreadable_access_settings_stop_only_what_would_add_a_repo(
    world: World, label: str, repo: str, said: str, status: str
) -> None:
    request = await _saved(world, repo=repo)
    shown = await review(world, request)
    await _sql(world, BROKEN)
    before = await _row(world)

    assert await press(world, request, shown.button(label)) == Screen([said])
    after = await _row(world)
    assert after["status"] == status
    assert (after == before) is (status == "open")
