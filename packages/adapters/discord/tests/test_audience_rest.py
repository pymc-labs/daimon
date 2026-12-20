"""Our own REST read of a server: all or nothing, bounded, and polite to Discord's rate
limits. Discord is a fake (`httpx.MockTransport`); waits are a few milliseconds."""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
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

    snapshot = await discord_api.reader().read(fake.GUILD, now=NOW)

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
    snapshot = await discord_api.reader().read(fake.GUILD, now=NOW)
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
        await discord_api.reader(attempts=2).read(fake.GUILD, now=NOW)
    assert failed.value.reason == "attempts_exhausted"
    assert server.reads["members"] == 3, "page one, then page two twice"

    async def forbidden(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, json={"message": "Missing Access"})

    server.hooks = {"channels": forbidden}
    with pytest.raises(ReadFailed) as failed:
        await discord_api.reader().read(fake.GUILD, now=NOW)
    assert failed.value.reason == "http_403", "no retry for a refusal"


async def test_a_read_never_outlives_its_deadline() -> None:
    server = fake.RestServer()
    discord_api = fake.RestDiscord(server)
    never = asyncio.Event()

    async def hang(_request: httpx.Request) -> None:
        await never.wait()

    server.hooks["members"] = hang
    loop = asyncio.get_running_loop()
    started = loop.time()
    with pytest.raises(ReadFailed) as failed:
        await discord_api.reader(scan_deadline_s=0.05).read(fake.GUILD, now=NOW)
    assert failed.value.reason == "deadline"
    assert loop.time() - started < 0.5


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


async def test_429_cooldowns_are_shared_kept_between_reads_and_survive_a_cancel() -> None:
    """A route 429 holds back only its route, a global one every route of every server.
    The cooldowns are plain numbers on the reader, so a read cancelled while it waits
    leaves them standing, and the next read waits out the rest instead of hanging."""
    one, two = fake.RestServer(), fake.RestServer(4001)
    discord_api = fake.RestDiscord(one, two)
    reader = discord_api.reader(attempts=2)
    loop = asyncio.get_running_loop()
    sent: list[tuple[str, float]] = []
    first = [True]

    async def route_limited(request: httpx.Request) -> httpx.Response | None:
        sent.append(("members", loop.time()))
        if first[0]:
            first[0] = False
            return _limited(is_global=False, retry_after=0.03)
        return None

    one.hooks["members"] = route_limited
    started = loop.time()
    await reader.read(fake.GUILD, now=NOW)
    assert len(sent) == 2 and sent[1][1] - sent[0][1] >= 0.03, "the retry waited out the route"
    assert reader.limits.global_until < started, "a route limit is not global"

    # A global 429 on server one holds back server two's read, which is cancelled while
    # it waits; the next read still waits out the rest, then reaches Discord.
    async def global_limited(_request: httpx.Request) -> httpx.Response:
        return _limited(is_global=True, retry_after=0.04)

    one.hooks = {"guild": global_limited}
    with pytest.raises(ReadFailed):
        await reader.read(fake.GUILD, now=NOW)
    until = reader.limits.global_until
    assert until > loop.time()
    before = len(discord_api.log)
    waiting = asyncio.create_task(reader.read(4001, now=NOW))
    await asyncio.sleep(0.01)
    assert len(discord_api.log) == before, "server two waits for the global cooldown"
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    assert reader.limits.global_until == until, "the cancel left the cooldown standing"

    snapshot = await reader.read(4001, now=NOW)
    assert loop.time() >= until and snapshot.guild_id == "4001", "then it reads, not hangs"
    assert len(discord_api.log) == before + 4

    # A cooldown longer than the read's deadline fails the read at once.
    reader_two = fake.RestDiscord(two).reader(scan_deadline_s=1)
    reader_two.limits.global_until = loop.time() + 10
    started = loop.time()
    with pytest.raises(ReadFailed) as failed:
        await reader_two.read(4001, now=NOW)
    assert failed.value.reason == "rate_limited" and loop.time() - started < 0.5


async def test_a_waiting_request_honours_a_cooldown_that_grew_while_it_slept() -> None:
    """Another server's global 429 can lengthen the cooldown while a request waits out the
    old one: it waits again instead of going early."""
    server = fake.RestServer()
    reader = fake.RestDiscord(server).reader()
    loop = asyncio.get_running_loop()
    sent: list[float] = []

    async def record(_request: httpx.Request) -> None:
        sent.append(loop.time())

    for route in ("guild", "channels", "threads", "members"):
        server.hooks[route] = record
    reader.limits.global_until = loop.time() + 0.02
    reading = asyncio.create_task(reader.read(fake.GUILD, now=NOW))
    await asyncio.sleep(0.01)
    extended = reader.limits.global_until = loop.time() + 0.04  # a 429 elsewhere, meanwhile
    await reading
    assert len(sent) == 4 and min(sent) >= extended, "no request before the longer cooldown"


async def test_an_exhausted_bucket_cools_its_route_before_the_next_request() -> None:
    server = fake.RestServer()
    server.members = [fake.rest_member(1000 + n, fake.CORE) for n in range(MEMBER_PAGE)]
    server.owner_id = 1000
    discord_api = fake.RestDiscord(server)
    loop = asyncio.get_running_loop()
    sent: list[float] = []

    async def last_in_bucket(request: httpx.Request) -> httpx.Response:
        sent.append(loop.time())
        answer = server.payload("members", request.url.params)
        headers = {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset-After": "0.03"}
        return httpx.Response(200, json=answer, headers=headers)

    server.hooks["members"] = last_in_bucket
    await discord_api.reader().read(fake.GUILD, now=NOW)
    assert len(sent) == 2 and sent[1] - sent[0] >= 0.03


def _signed_payloads() -> dict[str, Any]:
    return _payloads(fake.RestServer())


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
        pytest.param(_break("guild.nsfw_level"), "guild_nsfw_level_missing", id="missing-level"),
        pytest.param(
            lambda p: p["guild"].update(nsfw_level=True),
            "guild_nsfw_level_invalid",
            id="boolean-level",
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
            _break("guild.nsfw_level"), "guild_nsfw_level_missing", id="guild-level-missing"
        ),
        pytest.param(
            lambda p: p["guild"].update(nsfw_level=4),
            "guild_nsfw_level_invalid",
            id="guild-level-invalid",
        ),
        pytest.param(
            lambda p: (p["guild"].pop("features"), p.update(bot_user_id="10")),
            "bot_not_bot",
            id="bot-before-features",
        ),
        pytest.param(
            lambda p: p["guild"].update(features=None, nsfw_level=None),
            "guild_features_invalid",
            id="features-before-level",
        ),
        pytest.param(
            lambda p: (p["guild"].pop("nsfw_level"), p["channels"][0].update(flags=True)),
            "guild_nsfw_level_missing",
            id="level-before-channel",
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
            "nsfw": False,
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
        ScanFacts({"1": "8"}, {"8": False}, {"1": False, "2": False}, frozenset(), 0, ()),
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
            ValidatedScan(ScanFacts({}, {}, {"1": False, "2": False}, frozenset(), 0, ()), "40")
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


@pytest.mark.parametrize(
    ("features", "level", "expected"),
    [
        pytest.param(["EXAMPLE"], 0, (), id="unfamiliar"),
        pytest.param(
            ["discoverable", " PREVIEW_ENABLED", "DISCOVERABLE "], 1, (), id="exact-spelling"
        ),
        pytest.param(["MEMBER_VERIFICATION_GATE_ENABLED"], 2, (), id="screening-only"),
        pytest.param(["COMMUNITY"], 3, (), id="community-only"),
        pytest.param(["DISCOVERABLE"], 0, ("DISCOVERABLE",), id="discoverable"),
        pytest.param(["PREVIEW_ENABLED"], 0, ("PREVIEW_ENABLED",), id="preview"),
        pytest.param(
            ["DISCOVERABLE", "PREVIEW_ENABLED"], 0, ("DISCOVERABLE", "PREVIEW_ENABLED"), id="both"
        ),
        pytest.param(
            ["PREVIEW_ENABLED", "EXAMPLE", "DISCOVERABLE"],
            0,
            ("DISCOVERABLE", "PREVIEW_ENABLED"),
            id="reordered",
        ),
        pytest.param(["EXAMPLE", "EXAMPLE"], 0, "guild_features_invalid", id="duplicate-unknown"),
        pytest.param(
            ["DISCOVERABLE", "DISCOVERABLE"], 0, "guild_features_invalid", id="duplicate-protected"
        ),
        pytest.param("DISCOVERABLE", 0, "guild_features_invalid", id="features-not-list"),
        pytest.param([], False, "guild_nsfw_level_invalid", id="level-false"),
        pytest.param([], True, "guild_nsfw_level_invalid", id="level-true"),
        pytest.param([], 0.0, "guild_nsfw_level_invalid", id="level-float"),
        pytest.param([], "0", "guild_nsfw_level_invalid", id="level-string"),
        pytest.param([], -1, "guild_nsfw_level_invalid", id="level-negative"),
    ],
)
def test_signed_scan_normalizes_guild_evidence(features, level, expected):
    payloads = _signed_payloads()
    payloads["guild"].update(features=features, nsfw_level=level)
    found = validate_rest_payloads(str(fake.GUILD), bot_user_id=str(fake.BOT), now=NOW, **payloads)
    if isinstance(expected, str):
        assert found == ValidationError(expected), "malformed guild evidence refuses certification"
    else:
        assert found == ValidatedScan(
            ScanFacts({}, {}, {"1": False, "2": False}, frozenset(), level, expected), "40"
        ), "only explicitly protected feature names are certified"


@pytest.mark.parametrize(
    ("target", "supplied", "expected"),
    [
        pytest.param(target, supplied, expected, id=f"{target}-{label}")
        for target in ("room", "category")
        for label, supplied, expected in (
            ("false", False, False),
            ("true", True, True),
            ("null", None, None),
            ("omitted", ..., None),
            ("numeric", 0, None),
            ("malformed", {"example": True}, None),
        )
    ],
)
def test_signed_scan_age_evidence_is_local(target, supplied, expected):
    payloads = _signed_payloads()
    room = payloads["channels"][0]
    category = {"id": "8", "type": 4, "name": "item-a", "nsfw": False, "permission_overwrites": []}
    room["parent_id"] = "8"
    payloads["channels"].append(category)
    for channel_id, kind in [("11", 2), ("12", 13), ("13", 15), ("14", 16)]:
        payloads["channels"].append(
            {
                "id": channel_id,
                "type": kind,
                "name": "item-a",
                "parent_id": "8",
                "nsfw": False,
                "permission_overwrites": [],
            }
        )
    selected = room if target == "room" else category
    if supplied is ...:
        del selected["nsfw"]
    else:
        selected["nsfw"] = supplied
    found = validate_rest_payloads(str(fake.GUILD), bot_user_id=str(fake.BOT), now=NOW, **payloads)
    assert found == ValidatedScan(
        ScanFacts(
            {"1": "8", "11": "8", "12": "8", "13": "8", "14": "8"},
            {"8": expected if target == "category" else False},
            {"1": expected if target == "room" else False, "2": False, "13": False, "14": False},
            frozenset(),
            0,
            (),
        ),
        "40",
    ), "the scan retains local uncertainty and ignores voice and stage age fields"


@pytest.mark.parametrize(
    ("kind", "supplied", "parent_age", "category_age", "expected"),
    [
        pytest.param(10, ..., False, False, False, id="announcement-omitted"),
        pytest.param(10, True, False, False, True, id="announcement-true"),
        pytest.param(11, ..., False, False, False, id="public-omitted"),
        pytest.param(11, False, False, False, False, id="public-false"),
        pytest.param(11, True, False, False, True, id="public-true"),
        pytest.param(11, None, False, False, True, id="public-null"),
        pytest.param(11, 0, False, False, True, id="public-zero"),
        pytest.param(11, 1, False, False, True, id="public-one"),
        pytest.param(11, {}, False, False, True, id="public-object"),
        pytest.param(11, True, True, False, False, id="restricted-parent"),
        pytest.param(11, True, None, False, False, id="unknown-parent-age"),
        pytest.param(11, True, False, True, False, id="restricted-category"),
        pytest.param(11, True, False, None, False, id="unknown-category-age"),
        pytest.param(12, True, False, False, False, id="private"),
        pytest.param(11, ..., False, False, "thread_parent_unresolved", id="missing-parent"),
        pytest.param(10, ..., False, False, "thread_parent_unresolved", id="incompatible-parent"),
        pytest.param(11, True, False, False, "thread_archived", id="archived"),
    ],
)
def test_signed_scan_thread_exceptions_follow_the_eligible_parent(
    kind,
    supplied,
    parent_age,
    category_age,
    expected,
):
    payloads = _signed_payloads()
    thread = payloads["threads"]["threads"][0]
    thread["type"] = kind
    parent = payloads["channels"][0]
    parent.update(parent_id="8", nsfw=parent_age)
    if kind == 10 and expected != "thread_parent_unresolved":
        parent["type"] = 5
    payloads["channels"].append(
        {"id": "8", "type": 4, "name": "item-a", "nsfw": category_age, "permission_overwrites": []}
    )
    if supplied is not ...:
        thread["nsfw"] = supplied
    if expected == "thread_parent_unresolved" and kind == 11:
        thread["parent_id"] = "9"
    if expected == "thread_archived":
        thread["thread_metadata"]["archived"] = True
    payloads["channels"].reverse()
    found = validate_rest_payloads(str(fake.GUILD), bot_user_id=str(fake.BOT), now=NOW, **payloads)
    wanted = (
        ValidationError(expected)
        if isinstance(expected, str)
        else ValidatedScan(
            ScanFacts(
                {"1": "8"},
                {"8": category_age},
                {"1": parent_age, "2": False},
                frozenset({"3"}) if expected else frozenset(),
                0,
                (),
            ),
            "40",
        )
    )
    assert found == wanted, "only an eligible public branch can need a thread exception"
