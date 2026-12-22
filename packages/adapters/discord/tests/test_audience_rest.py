"""Our own REST read of a server: all or nothing, bounded, and polite to Discord's rate
limits. Discord is a fake (`httpx.MockTransport`), with controlled waits."""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from daimon.adapters.discord import audience_rest
from daimon.adapters.discord.audience_rest import (
    MEMBER_PAGE,
    DiscordRestReader,
    ReadFailed,
    ValidatedScan,
    ValidationError,
    rooms_from_snapshot,
    snapshot_from_payloads,
    validate_rest_payloads,
)
from daimon.core.audience_facts import AudienceMember, RoomFacts
from daimon.core.signed_contents import ScanFacts
from pydantic import SecretStr

from . import audience_fakes as fake

NOW = datetime(2026, 5, 1, tzinfo=UTC)
ROLES = (str(fake.CORE), str(fake.FRIEND))


def _facts(snapshot: Any) -> dict[str, RoomFacts]:
    rooms = rooms_from_snapshot(snapshot, internal_role_ids=ROLES, team_role_ids=(str(fake.CORE),))
    return {cid: RoomFacts(r.facts.contained, r.facts.narrow) for cid, r in rooms.items()}


async def test_a_read_turns_raw_payloads_into_room_facts_and_pages_to_the_end() -> None:
    server = fake.RestServer()
    timed_out = fake.rest_member(21, fake.FRIEND)
    timed_out["communication_disabled_until"] = (NOW + timedelta(hours=1)).isoformat()
    server.members.append(timed_out)
    discord_api = fake.RestDiscord(server)

    snapshot = await discord_api.reader(retry_backoff_s=0).read(fake.GUILD, now=NOW)

    assert _facts(snapshot) == {
        "1": RoomFacts(False, False),
        "2": RoomFacts(True, False),
        "3": RoomFacts(False, True),
    }, "the outsider sees room 2; the active private thread takes its parent's facts"
    assert (
        rooms_from_snapshot(snapshot, internal_role_ids=ROLES, team_role_ids=())["3"].parent_id
        == "1"
    )
    by_id = {m.user_id: m for m in snapshot.members}
    assert by_id["10"].is_owner and by_id["40"].is_bot and by_id["21"].timed_out
    assert by_id["20"] == AudienceMember("20", frozenset({str(fake.FRIEND)}))
    assert snapshot.member_pages == 1

    server.members = [fake.rest_member(1000 + n, fake.CORE) for n in range(MEMBER_PAGE)]
    server.owner_id = 1000
    snapshot = await discord_api.reader(retry_backoff_s=0).read(fake.GUILD, now=NOW)
    assert len(snapshot.members) == MEMBER_PAGE
    assert snapshot.member_pages == 2, "exactly 1,000 members: a second, empty page ends it"


def _payloads(server: fake.RestServer) -> dict[str, Any]:
    pages: list[object] = [server.payload("members", {"after": "0", "limit": "1000"})]
    return {
        "guild": server.payload("guild", {}),
        "channels": server.payload("channels", {}),
        "threads": server.payload("threads", {}),
        "member_pages": pages,
    }


def _break(path: str) -> Callable[[dict[str, Any]], None]:
    """Delete or change one field in the payloads."""

    def apply(payloads: dict[str, Any]) -> None:
        *head, last = path.split(".")
        target: Any = payloads
        for key in head:
            target = target[int(key)] if key.isdigit() else target[key]
        if last.isdigit():
            del target[int(last)]
        else:
            del target[last]

    return apply


def _set(change: Callable[[dict[str, Any]], None]) -> Callable[[dict[str, Any]], None]:
    return change


@pytest.mark.parametrize(
    ("label", "change", "reason"),
    [
        ("no owner", _break("guild.owner_id"), "owner_id_missing"),
        ("role without bits", _break("guild.roles.1.permissions"), "role_permissions_missing"),
        ("no @everyone", _break("guild.roles.0"), "everyone_role_missing"),
        ("channel without name", _break("channels.0.name"), "channel_name_missing"),
        ("no overwrites", _break("channels.1.permission_overwrites"), "overwrites_missing"),
        (
            "overwrite without allow",
            _break("channels.0.permission_overwrites.0.allow"),
            "overwrite_allow_missing",
        ),
        ("thread without parent", _break("threads.threads.0.parent_id"), "thread_parent_missing"),
        ("member without roles", _break("member_pages.0.6.roles"), "roles_missing"),
        (
            "a role the role list lacks",
            _set(lambda p: p["member_pages"][0][6]["roles"].append("4999")),
            "member_role_unresolved",
        ),
        ("the owner is not listed", _break("member_pages.0.0"), "owner_not_a_member"),
        (
            "members out of order",
            _set(lambda p: p["member_pages"][0].reverse()),
            "member_order",
        ),
        (
            "a full last page",
            _set(
                lambda p: p["member_pages"].__setitem__(
                    0,
                    [
                        fake.rest_member(10 if n == 0 else 1000 + n, fake.CORE)
                        for n in range(MEMBER_PAGE)
                    ],
                )
            ),
            "member_pages_incomplete",
        ),
        ("no pages", _set(lambda p: p["member_pages"].clear()), "member_pages_incomplete"),
    ],
)
def test_a_snapshot_with_a_missing_or_unresolvable_field_is_rejected(
    label: str, change: Callable[[dict[str, Any]], None], reason: str
) -> None:
    payloads = copy.deepcopy(_payloads(fake.RestServer()))
    snapshot_from_payloads(str(fake.GUILD), now=NOW, **copy.deepcopy(payloads))  # whole: fine
    change(payloads)
    with pytest.raises(ReadFailed) as failed:
        snapshot_from_payloads(str(fake.GUILD), now=NOW, **payloads)
    assert failed.value.reason == reason, label


async def test_a_failed_member_page_or_a_lost_answer_fails_the_whole_read() -> None:
    server = fake.RestServer()
    server.members = [fake.rest_member(1000 + n, fake.CORE) for n in range(MEMBER_PAGE + 5)]
    server.owner_id = 1000
    discord_api = fake.RestDiscord(server)

    async def second_page_down(request: httpx.Request) -> httpx.Response | None:
        return httpx.Response(503) if request.url.params["after"] != "0" else None

    server.hooks["members"] = second_page_down
    with pytest.raises(ReadFailed) as failed:
        await discord_api.reader(attempts=2, retry_backoff_s=0).read(fake.GUILD, now=NOW)
    assert failed.value.reason == "attempts_exhausted"
    assert server.reads["members"] == 3, "page one, then page two twice"

    async def forbidden(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, json={"message": "Missing Access"})

    server.hooks = {"channels": forbidden}
    with pytest.raises(ReadFailed) as failed:
        await discord_api.reader(retry_backoff_s=0).read(fake.GUILD, now=NOW)
    assert failed.value.reason == "http_403", "no retry for a refusal"


async def test_a_read_never_outlives_its_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    server = fake.RestServer()
    discord_api = fake.RestDiscord(server)
    entered, never = asyncio.Event(), asyncio.Event()
    deadline = asyncio.timeout(None)
    budgets = []

    async def hang(_request: httpx.Request) -> None:
        entered.set()
        await never.wait()

    def timeout(budget: float) -> asyncio.Timeout:
        budgets.append(budget)
        return deadline

    server.hooks["members"] = hang
    _replace_rest_asyncio(monkeypatch, timeout=timeout)
    reading = asyncio.create_task(
        discord_api.reader(scan_deadline_s=5, retry_backoff_s=0).read(fake.GUILD, now=NOW)
    )
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert budgets == [5]
        deadline.reschedule(asyncio.get_running_loop().time())
        with pytest.raises(ReadFailed) as failed:
            await asyncio.wait_for(reading, 2)
    finally:
        reading.cancel()
        await asyncio.gather(reading, return_exceptions=True)
    assert failed.value.reason == "deadline"


def _replace_rest_asyncio(monkeypatch, *, sleep=asyncio.sleep, timeout=asyncio.timeout):
    monkeypatch.setattr(
        audience_rest,
        "asyncio",
        SimpleNamespace(
            get_running_loop=asyncio.get_running_loop,
            TaskGroup=asyncio.TaskGroup,
            sleep=sleep,
            timeout=timeout,
        ),
    )


def _limited(*, is_global: bool, retry_after: float) -> httpx.Response:
    return httpx.Response(
        429,
        json={
            "message": "You are being rate limited.",
            "retry_after": retry_after,
            "global": is_global,
        },
        headers={"X-RateLimit-Scope": "global" if is_global else "user"},
    )


async def test_429_cooldowns_are_shared_kept_between_reads_and_survive_a_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A route 429 holds back only its route, a global one every route of every server.
    The cooldowns are plain numbers on the reader, so a read cancelled while it waits
    leaves them standing, and the next read waits out the rest instead of hanging."""
    one, two = fake.RestServer(), fake.RestServer(4001)
    discord_api = fake.RestDiscord(one, two)
    now = 0.0
    held = False
    entered, release = asyncio.Event(), asyncio.Event()
    delays = []

    async def sleep(delay: float) -> None:
        nonlocal now
        delays.append(delay)
        if held:
            entered.set()
            await release.wait()
        now += delay

    _replace_rest_asyncio(monkeypatch, sleep=sleep)
    reader = discord_api.reader(attempts=2, retry_backoff_s=0, monotonic=lambda: now)
    sent: list[tuple[str, float]] = []
    first = [True]

    async def route_limited(request: httpx.Request) -> httpx.Response | None:
        sent.append(("members", now))
        if first[0]:
            first[0] = False
            return _limited(is_global=False, retry_after=0.03)
        return None

    one.hooks["members"] = route_limited
    await reader.read(fake.GUILD, now=NOW)
    assert sent == [("members", 0), ("members", 0.03)], "the retry waited out the route"
    assert delays == [0.03]
    assert reader.limits.global_until == 0, "a route limit is not global"

    # A global 429 on server one holds back server two's read, which is cancelled while
    # it waits; the next read still waits out the rest, then reaches Discord.
    global_attempts = 0

    async def global_limited(_request: httpx.Request) -> httpx.Response:
        nonlocal global_attempts, held
        global_attempts += 1
        if global_attempts == 2:
            held = True
        return _limited(is_global=True, retry_after=0.04)

    one.hooks = {"guild": global_limited}
    with pytest.raises(ReadFailed):
        await reader.read(fake.GUILD, now=NOW)
    assert global_attempts == 2
    until = reader.limits.global_until
    assert until > now
    before = len(discord_api.log)
    entered.clear()
    waiting = asyncio.create_task(reader.read(4001, now=NOW))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert len(discord_api.log) == before, "server two waits for the global cooldown"
        assert delays[-1] == pytest.approx(until - now)
    finally:
        waiting.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await waiting
    assert reader.limits.global_until == until, "the cancel left the cooldown standing"

    snapshot = await reader.read(4001, now=NOW)
    assert now == until and snapshot.guild_id == "4001", "then it reads, not hangs"
    assert len(discord_api.log) == before + 4

    # A cooldown longer than the read's deadline fails the read at once.
    reader_two = fake.RestDiscord(two).reader(
        scan_deadline_s=1, retry_backoff_s=0, monotonic=lambda: now
    )
    reader_two.limits.global_until = now + 10
    before_waits = len(delays)
    with pytest.raises(ReadFailed) as failed:
        await reader_two.read(4001, now=NOW)
    assert failed.value.reason == "rate_limited" and len(delays) == before_waits

    reader.limits.global_until = now + 30.0
    before_waits = len(delays)
    before_requests = len(discord_api.log)
    with pytest.raises(ReadFailed) as failed:
        await reader.read(4001, now=NOW, ready_by=now + 20.0)
    assert failed.value.reason == "rate_limited"
    assert len(delays) == before_waits
    assert len(discord_api.log) == before_requests


async def test_a_waiting_request_honours_a_cooldown_that_grew_while_it_slept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Another server's global 429 can lengthen the cooldown while a request waits out the
    old one: it waits again instead of going early."""
    server = fake.RestServer()
    now = 0.0
    reader = fake.RestDiscord(server).reader(retry_backoff_s=0, monotonic=lambda: now)
    sent: list[float] = []
    sleeping: asyncio.Queue[tuple[float, asyncio.Future[None]]] = asyncio.Queue()

    async def sleep(delay: float) -> None:
        wake = asyncio.get_running_loop().create_future()
        sleeping.put_nowait((delay, wake))
        await wake

    async def record(_request: httpx.Request) -> None:
        sent.append(now)

    async def collect_waits(delay: float) -> list[asyncio.Future[None]]:
        waits = [await asyncio.wait_for(sleeping.get(), 2) for _ in range(4)]
        assert [seconds for seconds, _ in waits] == pytest.approx([delay] * 4)
        assert sent == [], "all requests are still waiting"
        return [wake for _, wake in waits]

    for route in ("guild", "channels", "threads", "members"):
        server.hooks[route] = record
    _replace_rest_asyncio(monkeypatch, sleep=sleep)
    reader.limits.global_until = 0.02
    reading = asyncio.create_task(reader.read(fake.GUILD, now=NOW))
    try:
        original = await collect_waits(0.02)
        reader.limits.global_until = 0.04
        now = 0.02
        for wake in original:
            wake.set_result(None)
        extended = await collect_waits(0.02)
        now = 0.04
        for wake in extended:
            wake.set_result(None)
        await asyncio.wait_for(reading, 2)
    finally:
        reading.cancel()
        await asyncio.gather(reading, return_exceptions=True)
    assert sent == [0.04] * 4, "no request before the longer cooldown"


async def test_an_exhausted_bucket_cools_its_route_before_the_next_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = fake.RestServer()
    server.members = [fake.rest_member(1000 + n, fake.CORE) for n in range(MEMBER_PAGE)]
    server.owner_id = 1000
    discord_api = fake.RestDiscord(server)
    now = 0.0
    sent: list[float] = []
    waits = []

    async def sleep(delay: float) -> None:
        nonlocal now
        waits.append(delay)
        now += delay

    async def last_in_bucket(request: httpx.Request) -> httpx.Response:
        sent.append(now)
        answer = server.payload("members", request.url.params)
        headers = {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset-After": "0.03"}
        return httpx.Response(200, json=answer, headers=headers)

    server.hooks["members"] = last_in_bucket
    _replace_rest_asyncio(monkeypatch, sleep=sleep)
    await discord_api.reader(retry_backoff_s=0, monotonic=lambda: now).read(fake.GUILD, now=NOW)
    assert sent == [0, 0.03]
    assert waits == [0.03]


def _signed_payloads() -> dict[str, Any]:
    return _payloads(fake.RestServer())


@pytest.mark.parametrize("value", [..., False, True, None, 1, {}])
def test_signed_scan_ignores_age_fields(value):
    payloads = _signed_payloads()
    guild = payloads["guild"]
    guild.pop("nsfw_level", None)
    for channel in payloads["channels"]:
        channel.pop("nsfw", None)
    room = payloads["channels"][0]
    room["parent_id"] = "8"
    thread = payloads["threads"]["threads"][0]
    thread["type"] = 11
    category = {"id": "8", "type": 4, "name": "item-a", "permission_overwrites": []}
    payloads["channels"].append(category)
    if value is not ...:
        guild["nsfw_level"] = value
        for channel in (room, category, thread):
            channel["nsfw"] = value
    before = copy.deepcopy(payloads)
    found = validate_rest_payloads(str(fake.GUILD), bot_user_id=str(fake.BOT), now=NOW, **payloads)
    assert found == ValidatedScan(ScanFacts({"1": "8"}, ()), "40")
    assert payloads == before


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (lambda p: p["channels"][0].update(flags=1 << 17), "channel_masked"),
        (lambda p: p["channels"].append(p["channels"][0]), "channel_duplicate"),
        (lambda p: p["channels"][0].update(flags=True), "channel_flags"),
        (lambda p: p["channels"][0].update(parent_id="2"), "category_invalid"),
        pytest.param(_break("guild.features"), "guild_features_missing", id="missing-features"),
        pytest.param(
            lambda p: p["guild"].update(features=None), "guild_features_invalid", id="null-features"
        ),
    ],
)
def test_signed_validation_refuses_unsafe_ordinary_success(change, reason) -> None:
    payloads = _signed_payloads()
    change(payloads)
    snapshot = snapshot_from_payloads(str(fake.GUILD), now=NOW, **payloads)
    assert snapshot.guild_id == str(fake.GUILD), "ordinary parsing still accepts this response"

    assert validate_rest_payloads(
        str(fake.GUILD), bot_user_id=str(fake.BOT), now=NOW, **payloads
    ) == ValidationError(reason), "signed validation refuses the ambiguous result"


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (_break("guild"), "guild_missing"),
        (_break("guild.id"), "guild_id_missing"),
        (_break("guild.owner_id"), "owner_id_missing"),
        (_break("guild.roles"), "roles_missing"),
        (lambda p: p["guild"]["roles"].__setitem__(0, None), "role_missing"),
        (_break("guild.roles.0.id"), "role_id_missing"),
        (_break("guild.roles.0.permissions"), "role_permissions_missing"),
        (_break("channels"), "channels_missing"),
        (lambda p: p["channels"].__setitem__(0, None), "channel_missing"),
        (_break("channels.0.id"), "channel_id_missing"),
        (_break("channels.0.type"), "channel_type_missing"),
        (_break("channels.0.name"), "channel_name_missing"),
        (_break("channels.0.permission_overwrites"), "overwrites_missing"),
        (
            lambda p: p["channels"][0]["permission_overwrites"].__setitem__(0, None),
            "overwrite_missing",
        ),
        (_break("channels.0.permission_overwrites.0.id"), "overwrite_id_missing"),
        (_break("channels.0.permission_overwrites.0.type"), "overwrite_type_missing"),
        (_break("channels.0.permission_overwrites.0.allow"), "overwrite_allow_missing"),
        (_break("channels.0.permission_overwrites.0.deny"), "overwrite_deny_missing"),
        (_break("threads.threads"), "threads_missing"),
        (lambda p: p["threads"]["threads"].__setitem__(0, None), "thread_missing"),
        (_break("threads.threads.0.id"), "thread_id_missing"),
        (_break("threads.threads.0.type"), "thread_type_missing"),
        (_break("threads.threads.0.name"), "thread_name_missing"),
        (_break("threads.threads.0.parent_id"), "thread_parent_missing"),
        (lambda p: p["member_pages"].__setitem__(0, None), "members_missing"),
        (lambda p: p["member_pages"][0].__setitem__(0, None), "member_missing"),
        (_break("member_pages.0.0.user"), "member_user_missing"),
        (_break("member_pages.0.0.user.id"), "member_id_missing"),
        (lambda p: p["member_pages"][0][0]["roles"].append(1), "member_role_missing"),
        (
            lambda p: p["member_pages"][0][0].update(communication_disabled_until=1),
            "timeout_missing",
        ),
        (lambda p: p["guild"].update(id="9"), "guild_id_mismatch"),
        (lambda p: p["guild"]["roles"].append(p["guild"]["roles"][0]), "role_duplicate"),
        (_break("guild.roles.0"), "everyone_role_missing"),
        (lambda p: p["member_pages"][0].extend([None] * 1000), "member_page_too_long"),
        (lambda p: p["member_pages"].append([]), "member_page_short"),
        (lambda p: p["member_pages"][0].reverse(), "member_order"),
        (lambda p: p["member_pages"].clear(), "member_pages_incomplete"),
        (_break("member_pages.0.0"), "owner_not_a_member"),
        (lambda p: p["member_pages"][0][0]["roles"].append("9"), "member_role_unresolved"),
        (lambda p: p["member_pages"][0][7]["user"].update(bot=1), "member_bot"),
        (lambda p: p["threads"]["threads"][0].update(type=4), "thread_type"),
        (lambda p: p["channels"][0]["permission_overwrites"][0].update(type=3), "overwrite_type"),
        (lambda p: p["member_pages"][0][0].update(communication_disabled_until="bad"), "timeout"),
        (lambda p: p["channels"][0].update(id="01"), "invalid_id"),
        (lambda p: p["guild"].update(id="0" + str(fake.GUILD)), "invalid_id"),
        (lambda p: p["guild"].update(owner_id="010"), "invalid_id"),
        (lambda p: p["member_pages"][0][0]["user"].update(id="²"), "invalid_id"),
        (lambda p: p["channels"][0].update(guild_id="9"), "guild_id_mismatch"),
        (lambda p: p["guild"]["roles"][0].update(permissions="١"), "permission_bits"),
        (lambda p: p["guild"]["roles"][0].update(permissions=str(1 << 63)), "permission_bits"),
        (
            lambda p: p["member_pages"][0][0]["roles"].append(str(fake.CORE)),
            "member_role_duplicate",
        ),
        (lambda p: p.update(now=NOW.replace(tzinfo=None)), "now_timezone"),
        (
            lambda p: p["member_pages"][0][0].update(
                communication_disabled_until="2026-05-01T00:00:00"
            ),
            "timeout_timezone",
        ),
        (lambda p: p.update(bot_user_id="9"), "bot_missing"),
        (lambda p: p.update(bot_user_id="10"), "bot_not_bot"),
        pytest.param(
            _break("guild.features"), "guild_features_missing", id="guild-features-missing"
        ),
        pytest.param(
            lambda p: p["guild"].update(features=[0]),
            "guild_features_invalid",
            id="guild-features-invalid",
        ),
        pytest.param(
            lambda p: (p["guild"].pop("features"), p.update(bot_user_id="10")),
            "bot_not_bot",
            id="bot-before-features",
        ),
        pytest.param(
            lambda p: (p["guild"].update(features=None), p["channels"][0].update(flags=True)),
            "guild_features_invalid",
            id="features-before-channel",
        ),
        (lambda p: p["threads"]["threads"][0].update(id="2"), "channel_duplicate"),
        (lambda p: p["channels"][0].update(type=3), "channel_type"),
        (lambda p: p["channels"][0].update(flags=-1), "channel_flags"),
        (lambda p: p["channels"][0].update(flags=(1 << 17) | 1), "channel_masked"),
        (
            lambda p: p["channels"][0]["permission_overwrites"].append(
                p["channels"][0]["permission_overwrites"][0]
            ),
            "overwrite_duplicate",
        ),
        (
            lambda p: p["channels"][0]["permission_overwrites"][0].update(type=0, id="9"),
            "overwrite_role_unresolved",
        ),
        pytest.param(_break("channels.0.parent_id"), "category_missing", id="room-parent-omitted"),
        (lambda p: p["channels"][0].update(parent_id="1"), "category_invalid"),
        pytest.param(
            lambda p: p["channels"].extend(
                [
                    {
                        "id": "8",
                        "name": "item-a",
                        "type": 4,
                        "parent_id": None,
                        "permission_overwrites": [],
                    },
                    {
                        "id": "9",
                        "name": "item-b",
                        "type": 4,
                        "parent_id": "8",
                        "permission_overwrites": [],
                    },
                ]
            ),
            "category_invalid",
            id="nested-category",
        ),
        (lambda p: p["threads"]["threads"][0].update(parent_id="9"), "thread_parent_unresolved"),
        (_break("threads.threads.0.thread_metadata.archived"), "thread_metadata"),
        (
            lambda p: p["threads"]["threads"][0]["thread_metadata"].update(archived=True),
            "thread_archived",
        ),
        (lambda p: p["channels"][0].update(permissions="0"), "permission_shape"),
        pytest.param(None, None, id="category-parent-null"),
        pytest.param(_break("channels.2.parent_id"), None, id="category-parent-omitted"),
    ],
)
def test_signed_validation_binds_bot_categories_and_complete_pages(change, reason):
    payloads = _signed_payloads()
    guild_id = str(fake.GUILD)
    payloads.update(now=NOW, bot_user_id=str(fake.BOT))
    if reason is not None:
        change(payloads)
        for key in ("guild", "channels", "threads"):
            payloads.setdefault(key, None)
        assert validate_rest_payloads(guild_id, **payloads) == ValidationError(reason)
        return
    payloads["channels"][0]["parent_id"] = "8"
    payloads["channels"].append(
        {
            "id": "8",
            "name": "item-a",
            "type": 4,
            "parent_id": None,
            "permission_overwrites": [],
        }
    )
    if change is not None:
        change(payloads)
    original_page = payloads["member_pages"][0]
    payloads["member_pages"] = [
        original_page + [fake.rest_member(100 + n, fake.CORE) for n in range(992)],
        [],
    ]
    before = copy.deepcopy(payloads)
    assert validate_rest_payloads(guild_id, **payloads) == ValidatedScan(
        ScanFacts({"1": "8"}, ()),
        "40",
    )
    assert (
        snapshot_from_payloads(
            guild_id,
            now=NOW,
            **{k: v for k, v in payloads.items() if k not in {"now", "bot_user_id"}},
        )
        .channels[0]
        .parent_id
        is None
    ), "the ordinary snapshot continues to ignore channel categories"
    assert payloads == before, "the reader's payloads are unchanged"
    payloads["member_pages"].pop()
    assert validate_rest_payloads(guild_id, **payloads) == ValidationError(
        "member_pages_incomplete"
    )


@pytest.mark.parametrize("observer_error", [None, RuntimeError, asyncio.CancelledError])
async def test_on_parsed_preserves_ordinary_result_and_failures(observer_error):
    servers = {gid: _payloads(fake.RestServer(gid)) for gid in (fake.GUILD, fake.GUILD + 1)}
    calls, scans = [], {}
    reached, release = asyncio.Event(), asyncio.Event()

    class DecodedResponse(httpx.Response):
        def __init__(self, value):
            super().__init__(200)
            self.value = value

        def json(self):
            return self.value

    async def transport(request):
        _, _, _, guild_id, *suffix = request.url.path.strip("/").split("/")
        gid = int(guild_id)
        route = suffix[0] if suffix else "guild"
        calls.append((gid, route))
        if route == "guild" and gid == fake.GUILD:
            reached.set()
            await release.wait()
        if route == "members":
            assert request.url.params == httpx.QueryParams({"after": "0", "limit": "1000"})
            return DecodedResponse(servers[gid]["member_pages"][0])
        return DecodedResponse(servers[gid][route])

    def observe(scan):
        scans[scan.guild_id] = scan
        if observer_error is not None:
            raise observer_error("optional observer")

    clock = 2.0
    second_now = NOW + timedelta(seconds=1)
    reader = DiscordRestReader(
        SecretStr("example"), transport=httpx.MockTransport(transport), monotonic=lambda: clock
    )
    reader.limits.global_until = 1.0
    first = asyncio.create_task(reader.read(fake.GUILD, now=NOW, on_parsed=observe))
    try:
        await asyncio.wait_for(reached.wait(), timeout=2)
        second = await reader.read(fake.GUILD + 1, now=second_now, on_parsed=observe)
        assert str(fake.GUILD) not in scans, "an incomplete simultaneous scan has no callback"
    finally:
        release.set()
        first_snapshot = await first
    for snapshot, now in [(first_snapshot, NOW), (second, second_now)]:
        scan = scans[snapshot.guild_id]
        payloads = servers[int(snapshot.guild_id)]
        assert scan.snapshot is snapshot and scan.now is now
        assert scan.guild is payloads["guild"] and scan.channels is payloads["channels"]
        assert (
            scan.threads is payloads["threads"]
            and scan.member_pages[0] is payloads["member_pages"][0]
        )
        before = copy.deepcopy(payloads)
        expected = (
            ValidatedScan(ScanFacts({}, ()), "40")
            if scan.guild_id == str(fake.GUILD)
            else ValidationError("overwrite_role_unresolved")
        )
        assert (
            validate_rest_payloads(
                scan.guild_id,
                guild=scan.guild,
                channels=scan.channels,
                threads=scan.threads,
                member_pages=scan.member_pages,
                bot_user_id=str(fake.BOT),
                now=now,
            )
            == expected
        ), "signed validation runs separately on the captured payload"
        assert snapshot_from_payloads(scan.guild_id, now=now, **payloads) == snapshot, (
            "signed validation preserves the ordinary result"
        )
        assert payloads == before, "signed validation leaves the captured input untouched"
    assert sorted(calls) == [
        (gid, route)
        for gid in (fake.GUILD, fake.GUILD + 1)
        for route in ("channels", "guild", "members", "threads")
    ]
    assert reader.limits.global_until == 1.0 and not reader.limits.routes
    scans.clear()
    del servers[fake.GUILD]["guild"]["owner_id"]
    with pytest.raises(ReadFailed, match="owner_id_missing"):
        await reader.read(fake.GUILD, now=NOW, on_parsed=observe)
    reached.clear()
    release.clear()
    cancelled = asyncio.create_task(reader.read(fake.GUILD, now=NOW, on_parsed=observe))
    await asyncio.wait_for(reached.wait(), timeout=2)
    cancelled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled
    assert not scans, "failed and cancelled ordinary reads do not invoke the callback"


@pytest.mark.parametrize("observer_error", [RuntimeError, asyncio.CancelledError])
@pytest.mark.usefixtures("db_clean")
async def test_audience_parsed_failure_records_loss_on_the_actual_observer(
    db_committing_engine, monkeypatch, observer_error
):
    from daimon.adapters.discord.member_sync import tenant_of
    from daimon.adapters.discord.signed_events import ReadyAllocation
    from daimon.adapters.discord.signed_worker import Offered
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from .signed_support import OWNER, ActiveHandle, Clock, Probe, connect
    from .test_audience_sync import START, World, _setup, _status
    from .test_audience_sync import Clock as OrdinaryClock

    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions() as session:
        await _setup(session)
    clock, world = OrdinaryClock(), World()
    observer = ActiveHandle(OWNER, clock=Clock(), guilds=(fake.GUILD,))
    client, _, _ = await connect(observer, bot_user_id=str(fake.BOT))
    observer.ownership_restored()
    inbox = observer.bind(asyncio.get_running_loop())
    Probe().drain(inbox)
    inbox.worker_at = 0.0
    tenant = tenant_of(fake.GUILD)
    allocation = ReadyAllocation(tenant, 1, START, 1, observer.socket_epoch, OWNER, str(fake.BOT))
    assert inbox.put_ready(fake.GUILD, Offered(allocation, 0.0)), "the callback needs a real ticket"
    audience = world.sync(sessions, clock, signed_observer=observer, reader={"retry_backoff_s": 0})
    parsed, published = [], []
    publish = audience._publish

    def broken_callback(ticket, scan):
        parsed.append((ticket, scan, observer.issued))
        raise observer_error("optional observer")

    async def record_publication(guild, tenant_id, snapshot, **kwargs):
        published.append((snapshot, observer.lost_through))
        return await publish(guild, tenant_id, snapshot, **kwargs)

    monkeypatch.setattr(observer, "parsed", broken_callback)
    monkeypatch.setattr(audience, "_publish", record_publication)
    try:
        assert await asyncio.wait_for(audience.reconcile(world.guild), 5), (
            "ordinary publication succeeds"
        )
        assert len(parsed) == 1, "the reader invoked the ticketed production callback"
        ((_, scan, issued),) = parsed
        ((snapshot, loss),) = published
        assert loss == issued + 1, (
            "the actual handle recorded loss before the publication transaction"
        )
        assert scan.snapshot is snapshot, "the original reader result reaches the transaction"
        assert world.server.reads["members"] == 1, "observer failure adds no requests"
        status = await _status(sessions, clock)
        assert status is not None and status.usable, (
            "a separate transaction sees the ordinary publication"
        )
    finally:
        observer.stop()
        await client.close()


@pytest.mark.parametrize(
    ("features", "expected"),
    [
        pytest.param(["EXAMPLE"], (), id="unfamiliar"),
        pytest.param(
            ["discoverable", " PREVIEW_ENABLED", "DISCOVERABLE "], (), id="exact-spelling"
        ),
        pytest.param(["MEMBER_VERIFICATION_GATE_ENABLED"], (), id="screening-only"),
        pytest.param(["COMMUNITY"], (), id="community-only"),
        pytest.param(["DISCOVERABLE"], ("DISCOVERABLE",), id="discoverable"),
        pytest.param(["PREVIEW_ENABLED"], ("PREVIEW_ENABLED",), id="preview"),
        pytest.param(
            ["DISCOVERABLE", "PREVIEW_ENABLED"], ("DISCOVERABLE", "PREVIEW_ENABLED"), id="both"
        ),
        pytest.param(
            ["PREVIEW_ENABLED", "EXAMPLE", "DISCOVERABLE"],
            ("DISCOVERABLE", "PREVIEW_ENABLED"),
            id="reordered",
        ),
        pytest.param(["EXAMPLE", "EXAMPLE"], "guild_features_invalid", id="duplicate-unknown"),
        pytest.param(
            ["DISCOVERABLE", "DISCOVERABLE"], "guild_features_invalid", id="duplicate-protected"
        ),
        pytest.param("DISCOVERABLE", "guild_features_invalid", id="features-not-list"),
    ],
)
def test_signed_scan_normalizes_guild_evidence(features, expected):
    payloads = _signed_payloads()
    payloads["guild"]["features"] = features
    found = validate_rest_payloads(str(fake.GUILD), bot_user_id=str(fake.BOT), now=NOW, **payloads)
    if isinstance(expected, str):
        assert found == ValidationError(expected)
    else:
        assert found == ValidatedScan(ScanFacts({}, expected), "40")


@pytest.mark.parametrize(
    ("kind", "parent_kind", "expected"),
    [
        pytest.param(10, 5, None, id="announcement"),
        pytest.param(11, 0, None, id="public"),
        pytest.param(12, 0, None, id="private"),
        pytest.param(10, 0, "thread_parent_unresolved", id="incompatible-parent"),
        pytest.param(12, 5, "thread_parent_unresolved", id="incompatible-private-parent"),
    ],
)
def test_signed_scan_checks_thread_parent_kind(kind, parent_kind, expected):
    payloads = _signed_payloads()
    payloads["threads"]["threads"][0]["type"] = kind
    payloads["channels"][0].update(type=parent_kind, parent_id="8")
    payloads["channels"].append(
        {"id": "8", "type": 4, "name": "item-a", "permission_overwrites": []}
    )
    payloads["channels"].reverse()
    found = validate_rest_payloads(str(fake.GUILD), bot_user_id=str(fake.BOT), now=NOW, **payloads)
    if expected is None:
        assert found == ValidatedScan(ScanFacts({"1": "8"}, ()), "40")
    else:
        assert found == ValidationError(expected)


async def test_live_discord_shared_bucket_cools_all_known_routes():
    server = fake.RestServer()
    reader = fake.RestDiscord(server).reader()
    exhausted = False

    async def answer(request):
        route = request.url.path.rsplit("/", 1)[-1]
        headers = {"X-RateLimit-Bucket": "shared"}
        if exhausted and route == "channels":
            headers.update({"X-RateLimit-Remaining": "0", "X-RateLimit-Reset-After": "90"})
        return httpx.Response(200, json=server.payload(route, request.url.params), headers=headers)

    server.hooks.update(channels=answer, members=answer)
    await reader.read(fake.GUILD, now=NOW)
    exhausted = True
    with pytest.raises(ReadFailed, match="rate_limited"):
        await reader.read(fake.GUILD, now=NOW)
    assert server.reads["channels"] == 2
    assert server.reads["members"] == 1


async def test_live_discord_nonfinite_reset_cannot_poison_the_next_read():
    server = fake.RestServer()
    reader = fake.RestDiscord(server).reader()

    async def exhausted(request):
        return httpx.Response(
            200,
            json=server.channels,
            headers={"X-RateLimit-Remaining": "0", "X-RateLimit-Reset-After": "inf"},
        )

    server.hooks["channels"] = exhausted
    await reader.read(fake.GUILD, now=NOW)
    server.hooks.clear()
    snapshot = await reader.read(fake.GUILD, now=NOW)
    assert snapshot.guild_id == str(fake.GUILD)
    assert server.reads["channels"] == 2


async def test_live_discord_outer_read_uses_the_shorter_deadline(monkeypatch):
    loop = asyncio.get_running_loop()
    original = loop.call_at
    scheduled = []
    monkeypatch.setattr(loop, "time", lambda: 100.0)

    def record(when, callback, *args, **kwargs):
        scheduled.append(when)
        return original(when, callback, *args, **kwargs)

    monkeypatch.setattr(loop, "call_at", record)
    reader = fake.RestDiscord(fake.RestServer()).reader(scan_deadline_s=60)
    await reader.read(fake.GUILD, now=NOW, ready_by=103.0)
    assert 103.0 in scheduled
    assert 160.0 not in scheduled
