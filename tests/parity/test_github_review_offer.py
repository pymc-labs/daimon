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
from daimon.core.stores import github_app_installations
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.github_access import stage_grant
from daimon.core.stores.github_access_requests import (
    AccessRequest,
    grant_wake_key,
    record_delivery,
)
from daimon.core.stores.github_links import save_verified_link
from daimon.core.stores.task_continuations import record_continuation
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant_github_repo,
)
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from structlog.testing import capture_logs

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
        # What Slack answers from here on.
        w.bad = {"ok": True, "message_ts": "9.1", "view": {"id": "V1"}}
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
    views = [sent["view"] for sent in w.sent if "view" in sent]
    if views:
        # The last one is what stays on the screen.
        blocks = views[-1]["blocks"]
    else:
        assert w.tried[0] == "chat.postEphemeral" and w.sent[0]["user"] == by
        sent = w.sent[0]
        # A refusal is a notice of its own, shown only to the presser.
        blocks = sent["attachments"][0]["blocks"] if "attachments" in sent else sent["blocks"]
    return _slack_screen(blocks)


def _slack_screen(blocks: list[dict[str, Any]]) -> Screen:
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
    private = [
        *pressed.response.send_message.await_args_list,
        *pressed.followup.send.await_args_list,
    ]
    changed = [
        *pressed.edit_original_response.await_args_list,
        *pressed.response.edit_message.await_args_list,
    ]
    # Beside the changed card, the presser alone may get a link or a notice.
    w.said = [
        line for call in private for line in component_text(call.kwargs["view"].to_components())
    ]
    [screen, *_] = [*changed, *private] if own else [*private, *changed]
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
    return Button("Cancel request", "github_request__decision_cancel", f"{request.id}:cancel")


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

    The buttons are from a review that was opened before."""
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
    approve, connect, decline = offered(world, request, "approve", "connect", "decline")
    before = await _row(world)

    assert await press(world, request, approve) == Screen([GONE])
    _only_the_presser_reads_it(world)
    after = await _row(world)
    assert after["status"] == "ready"
    assert {name for name in after if after[name] != before[name]} == {"status", "updated_at"}
    assert await review(world, request) == Screen([GONE])
    for button in (decline, connect):
        assert await press(world, request, button) == Screen([GONE])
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


# --- what a review offers ------------------------------------------------------------------------

SITE = "Repo: acme/site"
TITLE = "Researcher needs GitHub access"
READ_ONLY = "This agent can only read this repo."
ONE_MISSING = "1 repo needs a connection."
ONE_OWN = "1 repo is connected for this agent only."
WAITING = "Waiting for GitHub confirmation."
ADDED = "✓ Added. Researcher is continuing."
NO_AGENT = "This agent is unavailable."
SIGN_IN = "This request isn't waiting for an admin."
STRANGER = "Daimon doesn't know you as an admin yet. Send it a message, then try again."
READ_LIMIT = """
    INSERT INTO tenant_github_repos (id, tenant_id, repo_id, scope_agent_id, owner_id,
        installation_id, repo_full_name, max_access, authorized_by_github_user_id)
    SELECT gen_random_uuid(), repo.tenant_id, repo.repo_id, request.agent_id, repo.owner_id,
        repo.installation_id, repo.repo_full_name, 'read', repo.authorized_by_github_user_id
    FROM tenant_github_repos repo, github_access_requests request
"""
OWN_ONLY = """
    UPDATE tenant_github_repos SET scope_agent_id = request.agent_id
    FROM github_access_requests request
"""
PERSON = "UPDATE github_access_requests SET waits_for = 'person'"
LATE = "UPDATE github_access_requests SET expires_at = now() - interval '1 second'"
GITHUB = "UPDATE github_access_requests SET status = 'waiting_github'"
BOTH = 'UPDATE github_access_requests SET repo_names = \'["acme/site", "acme/new"]\''
PAUSED = "UPDATE github_app_installations SET suspended_at = now()"
CANCELLED = "UPDATE github_access_requests SET status = 'cancelled'"
LABELS = {"approve": "Approve", "connect": "Connect and add", "decline": "Decline"}


def offered(w: World, request: AccessRequest, *decisions: str) -> list[Button]:
    """The buttons of a review for these decisions, in order."""
    return [
        Button(LABELS[each], f"github_request:{request.id}:{each}:{CARD}")
        if w.platform == "discord"
        else Button(LABELS[each], f"github_request__decision_{each}", f"{request.id}:{each}")
        for each in decisions
    ]


@both
@pytest.mark.parametrize(
    ("repo", "change", "lines", "decisions"),
    [
        ("acme/site", None, [TITLE, SITE], ["approve", "decline"]),
        ("acme/new", None, [TITLE, ONE_MISSING], ["connect", "decline"]),
        ("acme/site", BOTH, [TITLE, SITE, ONE_MISSING], ["connect", "decline"]),
        ("acme/site", PAUSED, [TITLE, ONE_MISSING], ["connect", "decline"]),
        ("acme/site", READ_LIMIT, [TITLE, SITE, READ_ONLY], ["connect", "decline"]),
        ("acme/site", "agent gone", [TITLE, SITE, NO_AGENT], ["decline"]),
        ("acme/site", NO_LONGER_KNOWN, [TITLE, SITE, STRANGER], ["decline"]),
        ("acme/site", GITHUB, [TITLE, SITE, WAITING], ["decline"]),
        ("acme/site", PERSON, [SIGN_IN], []),
        ("acme/site", BROKEN, [TITLE, UNREADABLE], ["decline"]),
        ("acme/site", OWN_ONLY, [TITLE, ONE_OWN], ["approve", "decline"]),
        ("acme/site", LATE, [GONE], []),
        ("acme/site", CANCELLED, [GONE], []),
    ],
    ids=[
        "connected", "not connected", "one of two", "app paused", "read limit", "agent gone",
        "unknown admin", "waiting for GitHub", "waiting for the sign-in",
        "settings unreadable", "own connection", "late", "cancelled",
    ],
)  # fmt: skip
async def test_a_review_offers_what_its_buttons_can_do(
    world: World, repo: str, change: str | None, lines: list[str], decisions: list[str]
) -> None:
    request = await _saved(world, repo=repo)
    await _maya_signs_in(world)
    if change == "agent gone":
        world.agent_there = False
    elif change is not None:
        await _sql(world, change)
    shown = await review(world, request)
    assert shown == Screen(lines, offered(world, request, *decisions))
    if not decisions:
        return
    first = await press(world, request, shown.buttons[0])
    if decisions[0] == "approve":
        assert first == Screen([ADDED])
    elif decisions[0] == "decline":
        assert first == Screen(["Declined."])
    else:
        assert any("/oauth/github/connect/" in button.id + button.value for button in first.buttons)
        assert await world.status(request) == "waiting_github"


@pytest.mark.parametrize("world", ["slack"], indirect=True)
async def test_slacks_window_opens_before_the_agents_provider_is_asked(world: World) -> None:
    """Slack opens a window only within three seconds of the press."""
    request = await _saved(world)
    asked_first: list[bool] = []

    async def opening() -> None:
        asked_first.append("agent lookup" in world.steps)

    world.steps.clear()
    world.while_shown.append(opening)
    await review(world, request)
    assert asked_first == [False] and "agent lookup" in world.steps
    assert world.tried == ["views.open", "views.update"]


CHECKING = "Checking…\nIf nothing appears, close this window and press Review again."


class _Database:
    """The database's sessions, until it goes `down`."""

    def __init__(self, real: Any) -> None:
        self.real, self.down = real, False

    def _up(self) -> Any:
        if self.down:
            raise OperationalError("SELECT 1", {}, ConnectionError("down"))
        return self.real

    def __call__(self) -> Any:
        return self._up()()

    def begin(self) -> Any:
        return self._up().begin()


@pytest.mark.parametrize("world", ["slack"], indirect=True)
@pytest.mark.parametrize("failure", ["database", "refused update"])
async def test_a_slack_window_that_cannot_be_filled_says_what_to_do(
    world: World, failure: str
) -> None:
    request = await _saved(world)
    real: Any = world.sessions
    database: Any = _Database(real)

    async def opened() -> None:
        if failure == "database":
            database.down = True
        else:
            world.bad = {"ok": False, "error": "not_found"}

    world.sessions = database
    world.while_shown.append(opened)
    with capture_logs() as logs:
        if failure == "database":
            with pytest.raises(OperationalError):
                await review(world, request)
        else:
            await review(world, request)
    world.sessions = real
    [block] = world.sent[0]["view"]["blocks"]
    assert block["text"]["text"] == CHECKING
    refused = failure == "refused update"
    assert world.tried == ["views.open", "views.update"][: 1 + refused]
    assert [line["event"] for line in logs].count("slack.views_update_failed") == refused


@pytest.mark.parametrize("world", ["slack"], indirect=True)
async def test_a_button_of_the_window_that_slack_was_sent_decides(world: World) -> None:
    request = await _saved(world)
    await review(world, request)
    window = world.sent[-1]["view"]
    [button] = [each for each in _buttons(window["blocks"]) if each.label == "Decline"]
    world.sent.clear()
    await slack_cards.handle_action(world.adapter, {
        "team": {"id": TEAM, "name": "Acme"}, "user": {"id": ADMIN, "name": "Ada"},
        "actions": [{"action_id": button.id, "value": button.value}],
        "view": {"id": "V1", "private_metadata": window["private_metadata"]},
    })  # fmt: skip
    assert _slack_screen(world.sent[0]["view"]["blocks"]) == Screen(["Declined."])
    assert await world.status(request) == "declined"


@both
async def test_only_an_admin_reads_a_review(world: World) -> None:
    request = await _saved(world)
    who = "server" if world.platform == "discord" else "workspace"
    refused = await review(world, request, by=MAYA)
    assert refused == Screen([f"Only a {who} admin can review GitHub requests."])


@both
async def test_an_old_approve_says_how_to_connect_the_repo(world: World) -> None:
    """The review was opened while the repo was connected, or before it told the two apart."""
    request = await _saved(world)
    shown = await review(world, request)
    await _sql(world, PAUSED)
    before = await _row(world)
    refused = await press(world, request, shown.button("Approve"))
    assert refused == Screen(["Review the request again to connect the repo."])
    assert await _row(world) == before
    assert await review(world, request) == Screen(
        [TITLE, ONE_MISSING], offered(world, request, "connect", "decline")
    )


@both
@pytest.mark.parametrize(
    ("label", "repo"), [("Approve", "acme/site"), ("Connect and add", "acme/new")]
)
@pytest.mark.parametrize(
    ("change", "said"),
    [
        (CANCELLED, GONE),
        (LATE, GONE),
        (GITHUB, GONE),
        (PERSON, SIGN_IN),
        ("agent gone", NO_AGENT),
    ],
    ids=["cancelled", "late", "another admin opened GitHub", "sign-in", "agent gone"],
)
async def test_an_old_button_says_why_it_no_longer_works(
    world: World, label: str, repo: str, change: str, said: str
) -> None:
    """The review was opened before the change."""
    request = await _saved(world, repo=repo)
    shown = await review(world, request)
    if change == "agent gone":
        world.agent_there = False
    else:
        await _sql(world, change)
    before = await _row(world)
    assert await press(world, request, shown.button(label)) == Screen([said])
    assert await _row(world) == before
    if change == "agent gone":
        assert await press(world, request, shown.button("Decline")) == Screen(["Declined."])
        assert await world.status(request) == "declined"


@both
async def test_a_provider_that_does_not_answer_stops_nobody(world: World) -> None:
    request = await _saved(world)
    await _maya_signs_in(world)
    world.provider_down = True
    shown = await review(world, request)
    assert shown == Screen([TITLE, SITE], offered(world, request, "approve", "decline"))
    assert await press(world, request, shown.button("Approve")) == Screen([ADDED])
    assert await world.status(request) == "ready"


@both
@pytest.mark.parametrize("change", [CANCELLED, LATE, PERSON, PAUSED])
@pytest.mark.parametrize("step", ["review", "approve"])
async def test_what_changes_during_the_last_check_counts(
    world: World, step: str, change: str
) -> None:
    """The change lands while the agent's provider is asked, after the request was first read."""
    request = await _saved(world)
    shown = await review(world, request)
    world.meanwhile = change
    if step == "review":
        said = (await review(world, request)).lines[-1]
        expected = {CANCELLED: GONE, LATE: GONE, PERSON: SIGN_IN, PAUSED: ONE_MISSING}
    else:
        said = (await press(world, request, shown.button("Approve"))).lines[-1]
        again = "Review the request again to connect the repo."
        expected = {CANCELLED: GONE, LATE: GONE, PERSON: SIGN_IN, PAUSED: again}
    assert (world.meanwhile, said) == (None, expected[change])
    async with world.sessions() as session:
        assert await session.scalar(text("SELECT count(*) FROM agent_github_grants")) == 0


# --- an admin's own card -------------------------------------------------------------------------


@both
async def test_an_admins_own_card_gets_the_button_that_works(world: World) -> None:
    """The card was posted while the repo was connected. Its Add repo turns into Connect and add."""
    request = await world.ask(room=True, by=ADMIN)
    if world.platform == "slack":
        world.bad = {"ok": True, "message_ts": OWN_CARD, "view": {"id": "V1"}}
    await _sql(world, PAUSED)
    add, connect, cancel = (
        Button(label, f"github_request:{request.id}:{action}")
        if world.platform == "discord"
        else Button(label, f"github_request__decision_{action}", f"{request.id}:{action}")
        for label, action in (
            ("Add repo", "approve"),
            ("Connect and add", "connect"),
            ("Cancel request", "cancel"),
        )
    )
    shown = await press(world, request, add, own=True)
    if world.platform == "slack":
        assert shown == Screen(["Connect the repo first."])
        _, card = world.sent
        shown = _slack_screen(card["blocks"])
    assert shown == Screen(
        [
            "Let Researcher use a repo that isn't connected yet?",
            "GitHub will ask someone who manages it to confirm.",
            "The agent can read and change the repo.",
        ],
        [connect, cancel],
    )
    if world.platform == "discord":
        assert world.said == ["Connect the repo first."]
    await press(world, request, shown.button("Connect and add"), own=True)
    assert await world.status(request) == "waiting_github"


@both
async def test_a_card_that_is_not_the_requests_own_does_nothing(world: World) -> None:
    request = await _saved(world)
    shown = await review(world, request)
    await _sql(world, "UPDATE github_access_requests SET admin_card_message_id = '9051'")
    before = await _row(world)
    if world.platform == "slack":
        assert await press(world, request, shown.button("Approve")) == Screen([GONE])
        assert await review(world, request) == Screen([GONE])
    else:
        for button in (
            shown.button("Approve"),
            Button("Review", f"github_request:{request.id}:review"),
        ):
            pressed = await _refused_at_once(world, button)
            assert pressed == [GONE]
    assert await _row(world) == before


async def _refused_at_once(w: World, button: Button) -> list[str]:
    """What Discord answers a press that it does not even look into."""
    pressed = MagicMock()
    pressed.data = {"custom_id": button.id}
    pressed.message.id, pressed.channel_id, pressed.user.id = int(CARD), int(THREAD), int(ADMIN)
    pressed.response.send_message = AsyncMock()
    assert await discord_cards.handle_request_card(pressed, w.adapter)
    kwargs = pressed.response.send_message.await_args.kwargs
    assert kwargs["ephemeral"] is True
    return component_text(kwargs["view"].to_components())


@both
async def test_a_limit_of_the_agent_is_named(world: World) -> None:
    """The agent already reads a repo of another account, which it may not combine with this one."""
    request = await _saved(world)
    shown = await review(world, request)
    async with world.sessions.begin() as session:
        await github_app_installations.upsert(
            session, installation_id=702, account_login="other", repo_full_names=["other/docs"]
        )
        await make_tenant_github_repo(
            session, tenant_id=world.tenant_id, repo_id=702, full_name="other/docs",
            installation_id=702,
        )  # fmt: skip
        await stage_grant(
            session, tenant_id=world.tenant_id, agent_id=request.agent_id, repo_id=702,
            baseline_access="read", ceiling_access="read", granted_by_account_id=None,
        )  # fmt: skip
    limit = (
        "Researcher has read-only GitHub repos. Make them read-write or remove them before adding "
        "repos from another account or org."
    )
    assert await press(world, request, shown.button("Approve")) == Screen([limit])
    assert await review(world, request) == Screen(
        [TITLE, SITE, limit], offered(world, request, "decline")
    )


@both
async def test_an_agent_with_twelve_accounts_gets_no_thirteenth(world: World) -> None:
    request = await _saved(world)
    for number in range(801, 813):
        name = f"org{number}/docs"
        async with world.sessions.begin() as session:
            await github_app_installations.upsert(
                session, installation_id=number, account_login=f"org{number}",
                repo_full_names=[name],
            )  # fmt: skip
            await make_tenant_github_repo(
                session, tenant_id=world.tenant_id, repo_id=number, full_name=name,
                installation_id=number,
            )  # fmt: skip
            await stage_grant(
                session, tenant_id=world.tenant_id, agent_id=request.agent_id, repo_id=number,
                baseline_access="write", ceiling_access="write", granted_by_account_id=None,
            )  # fmt: skip
    limit = (
        "Researcher can use repos from up to 12 GitHub accounts or orgs, and this change would "
        "make it 13. Nothing was saved."
    )
    assert await review(world, request) == Screen(
        [TITLE, SITE, limit], offered(world, request, "decline")
    )


@pytest.mark.parametrize("world", ["discord"], indirect=True)
@pytest.mark.parametrize("action", ["hide", "approve", "paused"])
async def test_a_press_waits_for_a_member_discord_did_not_know(world: World, action: str) -> None:
    """The press is acknowledged first, and then changes the asker's own card in the thread."""
    world.members_known = False
    request = await world.ask(room=True, by=MAYA if action == "hide" else ADMIN)
    if action == "hide":
        # An asker can't hide their request; an admin who has a card of it can.
        async with world.sessions.begin() as session:
            assert await record_delivery(
                session, tenant_id=world.tenant_id, request_id=request.id, platform_user_id=ADMIN,
                recipient_account_id=world.accounts[ADMIN], message_id=OWN_CARD,
            )  # fmt: skip
    if action == "paused":
        await _sql(world, PAUSED)
    pressed = "hide" if action == "hide" else "approve"
    shown = await press(
        world, request, Button("", f"github_request:{request.id}:{pressed}"), own=True
    )
    world.pressed.response.defer.assert_awaited_once_with(thinking=False)
    if action == "paused":
        assert [button.label for button in shown.buttons] == ["Connect and add", "Cancel request"]
        assert world.said == ["Connect the repo first."]
    else:
        assert shown.lines == ["Hidden for you." if action == "hide" else ADDED]
