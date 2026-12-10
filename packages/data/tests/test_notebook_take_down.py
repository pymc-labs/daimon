"""A published notebook's take-down in the change journal: the rows it writes, the one claim
and its one sender, the one routine that settles and tells the chat, and the bounded pass.

Real here: Postgres with the journal's migration and its row rule, the data store's login, and
main's login for the chat's wake. The notebook host is a function that answers from a script;
the clock the journal sees is passed in, and every deadline is a short one.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import replace
from datetime import datetime, timedelta

import httpx
import pytest
from daimon.core.audience import scope
from daimon.core.ids import ChangeId, IdentityRef, TenantId
from daimon.core.notebooks import take_down as td
from daimon.core.notebooks.host_client import HostAnswer
from daimon.testing.data_world import World
from daimon.testing.sources.chat_world import NOW, person
from pydantic import HttpUrl, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

MAKER = person("alice")
PLACE = td.Place(
    platform="discord", parent_channel_id="1", thread_id="2", account_id=uuid.uuid4(),
    user_id="3", agent_ma_id="agent_1", agent_name="Dan",
)  # fmt: skip


async def publish(world: World, link: str = "jti-1", slug: str = "q3") -> ChangeId:
    return await td.record_publication(world.engine, world.tenant_id, MAKER, slug, link, NOW)


async def own(world: World, pub: ChangeId, maker: IdentityRef = MAKER) -> td.Publication | None:
    async with world.engine.begin() as conn:
        return await td.own_publication(conn, world.tenant_id, pub, maker)


async def test_publication_row_and_claim_row_write_the_columns_the_page_names(world: World) -> None:
    pub = await publish(world)
    found = await own(world, pub)
    assert found is not None and found.claim is None
    async with world.engine.begin() as conn:
        ask = td.Ask(world.tenant_id, pub, MAKER, PLACE)
        first = await td.claim_undo(conn, ask, found, now=NOW, lease_until=NOW)
        second = await td.claim_undo(
            conn, replace(ask, place=None), found, now=NOW, lease_until=NOW
        )
        assert first is not None and second is None, "one claim at a time"
        rows = (
            await conn.execute(
                text(
                    "SELECT op, state, undo_how, target, undoes IS NOT NULL, settled_at IS NOT "
                    "NULL, after, outside - 'lease' - 'place', outside ? 'place', before IS NULL "
                    "FROM public.change_journal ORDER BY undoes IS NOT NULL"
                )
            )
        ).all()
    made = {"service": "notebook_host", "slug": "q3", "link": "jti-1"}
    assert [tuple(r) for r in rows] == [
        ("publish", "confirmed", "take_down", "q3", False, True, {"link": "jti-1"}, made, False,
         True),
        ("take_down", "intended", "none", "q3", True, False, None, made, True, True),
    ]  # fmt: skip
    claimed = await own(world, pub)
    assert claimed is not None and claimed.claim == td.Claim(first, "intended", None, PLACE)


class Host:
    """A notebook host that answers from a script, after `delay` seconds, and counts what it
    was sent and what it finished answering."""

    def __init__(self, *answers: HostAnswer, delay: float = 0) -> None:
        self.answers, self.delay = list(answers), delay
        self.sent: list[str] = []
        self.answered = 0

    async def __call__(self, slug: str, link: str) -> HostAnswer:
        self.sent.append(slug)
        await asyncio.sleep(self.delay)
        self.answered += 1
        return self.answers.pop(0) if self.answers else "no_answer"


class Told:
    def __init__(self) -> None:
        self.told: list[tuple[ChangeId, str]] = []

    async def __call__(self, _t: TenantId, claim: ChangeId, _p: td.Place, words: str) -> None:
        self.told.append((claim, words))


async def press(
    world: World, pub: ChangeId, host: td.Send, *, place: td.Place | None = None,
    at: timedelta = timedelta(0), tell: td.Tell | None = None, maker: IdentityRef = MAKER,
    wait: float = 1.0,
) -> str:  # fmt: skip
    ask = td.Ask(world.tenant_id, pub, maker, place)
    deadline = asyncio.get_running_loop().time() + wait
    return await td.press(
        world.engine, ask, now=NOW + at, io=td.Io(host, tell or Told()), deadline=deadline
    )


async def crash(*_: object) -> None:
    raise ConnectionError("main's database went away")


async def row(world: World, claim: ChangeId) -> tuple[str, str | None]:
    async with world.engine.begin() as conn:
        await scope(conn, world.tenant_id)
        found = await conn.execute(
            text("SELECT state, outside->>'answer' FROM public.change_journal WHERE id = :i"),
            {"i": claim},
        )
        state, answer = found.one()
    return state, answer


async def claim_of(world: World, pub: ChangeId) -> td.Claim:
    found = await own(world, pub)
    assert found is not None and found.claim is not None
    return found.claim


async def test_another_person_or_workspace_gets_one_answer_before_any_host_call(
    world: World,
) -> None:
    pub = await publish(world)
    host = Host("removed")
    other = await world.other_workspace()
    async with world.engine.begin() as conn:
        assert await td.tool_of(conn, other, pub, MAKER) is None
        assert await td.tool_of(conn, world.tenant_id, pub, person("bob")) is None
        assert await td.tool_of(conn, world.tenant_id, pub, MAKER) == td.TOOL
    theirs = await td.press(
        world.engine, td.Ask(other, pub, MAKER), now=NOW, io=td.Io(host, Told()),
        deadline=asyncio.get_running_loop().time() + 1,
    )  # fmt: skip
    bobs = await press(world, pub, host, maker=person("bob"))
    missing = await press(world, ChangeId(uuid.uuid4()), host)
    assert theirs == bobs == missing == td.NO_SUCH and host.sent == []


async def test_a_proved_answer_settles_once_and_nothing_unproved_settles(world: World) -> None:
    """Nothing unproved is held. A host without the conditional route (404, then 405) gets
    only that route, never the plain delete, and leaves the claim open with the unresolved
    words. The first proved answer is held even when its delivery fails, and a later answer
    neither replaces it nor demotes it once settled."""
    pub = await publish(world)
    sent: list[tuple[str, str, str | None]] = []
    for i, status in enumerate((404, 405)):

        def old_host(request: httpx.Request, status: int = status) -> httpx.Response:
            sent.append((request.method, request.url.path, request.headers.get("If-Match")))
            return httpx.Response(status)

        async with httpx.AsyncClient(transport=httpx.MockTransport(old_host)) as client:
            send = td.host_sender(HttpUrl("http://host"), SecretStr("s"), client)
            said = await press(world, pub, send, at=td.LEASE * 2 * i)
        assert said == td.UNRESOLVED and await row(world, (await claim_of(world, pub)).id) == (
            "intended",
            None,
        ), status
    route = ("DELETE", "/admin/notebooks/q3/publication", "jti-1")
    assert sent == [route, route], "only the conditional route, never the plain delete"
    at = td.LEASE * 4
    said = await press(world, pub, Host("no_answer"), place=PLACE, at=at)
    assert said == td.UNRESOLVED_IN_CHAT
    claim = (await claim_of(world, pub)).id
    told = Told()
    for unproved in ("unknown", "unavailable", "no_answer"):
        settled = await td.settle_and_deliver(
            world.engine, world.tenant_id, claim, unproved, told, NOW
        )
        assert settled is None
    assert await row(world, claim) == ("intended", None)
    with pytest.raises(ConnectionError):
        await td.settle_and_deliver(world.engine, world.tenant_id, claim, "removed", crash, NOW)
    for late in ("none", "other"):
        held = await td.settle_and_deliver(world.engine, world.tenant_id, claim, late, told, NOW)
        assert held == "removed", "the first proved answer wins"
    assert await row(world, claim) == ("confirmed", "removed")
    assert told.told == [(claim, td.WORDS["removed"])]
    assert await press(world, pub, Host()) == td.WORDS["removed"]


async def test_a_proved_not_current_settles_and_frees_the_next_ask(world: World) -> None:
    pub = await publish(world)
    assert await press(world, pub, Host("other")) == td.WORDS["other"]
    again = Host("removed")
    assert await press(world, pub, again) == td.WORDS["removed"] and len(again.sent) == 1


async def test_asks_at_once_make_one_claim_and_one_request(world: World) -> None:
    pub = await publish(world)
    host = Host("removed", delay=0.05)
    said = await asyncio.gather(*(press(world, pub, host) for _ in range(4)))
    assert len(host.sent) == 1 and td.WORDS["removed"] in said
    assert set(said) <= {td.WORDS["removed"], td.UNRESOLVED}
    again = await press(world, pub, host, at=td.LEASE * 2)
    assert again == td.WORDS["removed"] and len(host.sent) == 1


async def test_the_window_stops_a_new_claim_but_not_one_already_made(world: World) -> None:
    pub = await publish(world)
    late = timedelta(days=31)
    host = Host("no_answer", "removed")
    assert await press(world, pub, host, at=late) == td.EXPIRED and host.sent == []
    await press(world, pub, host)
    assert await press(world, pub, host, at=late) == td.WORDS["removed"]


async def test_an_attempt_ends_at_its_deadline_inside_its_lease_and_the_next_one_sends(
    world: World,
) -> None:
    """A deadline reached before the claim is saved is an error, not a promise to keep trying:
    nothing was saved to retry. A send slower than the call's deadline is stopped there,
    before its lease ends; an ask inside the lease sends nothing; once the lease has passed,
    the next ask sends."""
    pub = await publish(world)
    async with world.owner.begin() as locked:
        await locked.execute(text("LOCK TABLE public.change_journal IN SHARE MODE"))
        with pytest.raises(TimeoutError):
            await press(world, pub, Host("removed"), wait=0.05)
    found = await own(world, pub)
    assert found is not None and found.claim is None, "no claim was saved"
    slow = Host("removed", delay=5)  # the deadline leaves the claim's save room under load
    assert await press(world, pub, slow, wait=0.5) == td.UNRESOLVED
    assert slow.sent == ["q3"] and slow.answered == 0, "cut at its deadline"
    quick = Host("removed")
    assert await press(world, pub, quick, at=td.LEASE / 2) == td.UNRESOLVED and not quick.sent
    assert await press(world, pub, quick, at=td.LEASE) == td.WORDS["removed"]
    assert quick.sent == ["q3"] and slow.answered == 0


async def test_two_senders_across_the_lease_end_keep_the_first_proved_answer(world: World) -> None:
    """A send still running when its lease ends, and the next attempt's: both reach the host,
    the first proved answer is the one kept, the chat is told once, and both say it."""
    pub = await publish(world)
    entered, release = asyncio.Event(), asyncio.Event()

    async def held(_slug: str, _link: str) -> HostAnswer:
        entered.set()
        await release.wait()
        return "none"

    told = Told()
    first = asyncio.create_task(press(world, pub, held, place=PLACE, tell=told, wait=5))
    await entered.wait()
    second = await press(world, pub, Host("removed"), place=PLACE, at=td.LEASE, tell=told)
    release.set()
    assert [second, await first] == [td.WORDS["removed"]] * 2
    claim = await claim_of(world, pub)
    assert told.told == [(claim.id, td.WORDS["removed"])]
    assert await row(world, claim.id) == ("confirmed", "removed")


async def test_one_destination_whichever_path_asks_first(world: World) -> None:
    """A chat's ask fills an empty destination, and a direct client's ask is told the result
    goes there; a chat's ask over a claim with no destination is never told "I'll tell you
    here" unless its destination was stored. Of two chat repeats racing to fill it, the one
    that loses answers from the destination the other stored."""
    direct_first = await publish(world, "a", "a")
    assert await press(world, direct_first, Host()) == td.UNRESOLVED
    said = await press(world, direct_first, Host(), place=PLACE)
    assert said == td.UNRESOLVED_IN_CHAT and (await claim_of(world, direct_first)).place == PLACE
    chat_first = await publish(world, "b", "b")
    assert await press(world, chat_first, Host(), place=PLACE) == td.UNRESOLVED_IN_CHAT
    assert await press(world, chat_first, Host()) == td.UNRESOLVED_IN_CHAT
    raced = await publish(world, "c", "c")
    assert await press(world, raced, Host()) == td.UNRESOLVED
    async with world.engine.begin() as held:
        await scope(held, world.tenant_id)
        await held.execute(
            text("SELECT 1 FROM public.change_journal WHERE undoes = :p FOR UPDATE"), {"p": raced}
        )
        repeats = asyncio.gather(*(press(world, raced, Host(), place=PLACE) for _ in range(2)))
        await waiting(world, 2)
    assert await repeats == [td.UNRESOLVED_IN_CHAT] * 2, "the repeat that lost reads the winner's"
    told = Told()
    for pub in (direct_first, chat_first):
        done = await press(world, pub, Host("removed"), at=td.LEASE, tell=told)
        assert done == td.WORDS["removed"]
    assert [w for _, w in told.told] == [td.WORDS["removed"]] * 2


async def waiting(world: World, n: int) -> None:
    """Return once `n` transactions wait for a row lock."""
    async with world.owner.connect() as conn:
        for _ in range(500):
            found = await conn.execute(
                text(
                    "SELECT count(*) FROM pg_locks WHERE NOT granted AND locktype IN ('transactionid', 'tuple')"
                )
            )
            if found.scalar_one() >= n:
                return
            await asyncio.sleep(0.01)
    raise AssertionError("nobody waited")


async def test_a_crash_between_the_answer_and_the_wake_is_told_on_recovery(world: World) -> None:
    pub = await publish(world)
    host = Host("removed")
    with pytest.raises(ConnectionError):
        await press(world, pub, host, place=PLACE, tell=crash)
    claim = await claim_of(world, pub)
    assert await row(world, claim.id) == ("intended", "removed"), "answer held, not settled"
    told = Told()
    assert await press(world, pub, host, place=PLACE, tell=told) == td.WORDS["removed"]
    assert told.told == [(claim.id, td.WORDS["removed"])] and len(host.sent) == 1


async def test_two_deliveries_of_one_claim_queue_one_wake(world: World) -> None:
    account = uuid.uuid4()
    await world.as_owner(
        "INSERT INTO accounts (id, tenant_id, role, created_at) VALUES (:a, :t, 'user', now())",
        {"a": account, "t": world.tenant_id},
    )
    place = PLACE.model_copy(update={"account_id": account})
    tell = td.chat_teller(async_sessionmaker(world.owner), now=lambda: NOW)
    claim = ChangeId(uuid.uuid4())
    await asyncio.gather(*(tell(world.tenant_id, claim, place, "w") for _ in range(3)))
    async with world.owner.begin() as conn:
        found = await conn.execute(
            text("SELECT reason, thread_id FROM task_continuations WHERE tenant_id = :t"),
            {"t": world.tenant_id},
        )
        assert [tuple(r) for r in found] == [("job_finished", "2")]


async def redrive(
    world: World, host: Host, at: timedelta, bounds: td.Bounds = td.PASS
) -> td.PassResult:
    return await td.redrive(
        world.engine, [world.tenant_id], now=lambda: NOW + at, io=td.Io(host, Told()),
        deadline=asyncio.get_running_loop().time() + bounds.budget, bounds=bounds,
    )  # fmt: skip


async def test_old_claims_that_never_settle_do_not_starve_a_newer_one(world: World) -> None:
    """Two old claims the host never settles and one newer: each pass takes the two least
    recently attempted, so the newer one is sent by the second pass, and nothing is freed."""
    pubs = [await publish(world, f"j{i}", f"s{i}") for i in range(3)]
    for i, pub in enumerate(pubs):
        await press(world, pub, Host("unknown"), at=timedelta(seconds=i))
    host = Host()
    for n in range(1, 3):
        await redrive(world, host, td.LEASE * 2 * n)
    assert host.sent == ["s0", "s1", "s2", "s0"]
    for pub in pubs:
        assert (await claim_of(world, pub)).state == "intended"


async def test_no_row_starts_once_the_budget_is_spent(world: World) -> None:
    """Of two claims due, a pass capped at one request sends one. A pass whose budget runs
    out after its first row settles never starts the second; a send cut short settles
    nothing. Each deadline leaves the pass a second for its reads, and the clock or the send
    then blocks until it has passed: no pass depends on how fast the database answers."""
    pubs = [await publish(world, f"j{i}", f"s{i}") for i in range(3)]
    for i, pub in enumerate(pubs):
        await press(world, pub, Host(), at=timedelta(seconds=i))
    at = NOW + td.LEASE * 2
    assert await due(world, at) == 3
    capped = Host("removed", "removed")
    done = await redrive(world, capped, td.LEASE * 2, td.Bounds(max_sends=1))
    assert capped.sent == ["s0"] and done == td.PassResult(sent=1, settled=1)

    reads = 0
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 1  # room for row one under load

    def clock() -> datetime:
        nonlocal reads
        reads += 1
        if reads == 4:  # the pass's reads: due rows, row one's lease and settle, row two's lease
            time.sleep(deadline - loop.time() + 0.01)
        return at

    host = Host("removed", "removed")
    io = td.Io(host, Told())
    done = await td.redrive(world.engine, [world.tenant_id], now=clock, io=io, deadline=deadline)
    assert host.sent == ["s1"] and done == td.PassResult(sent=1, settled=1) and reads == 4
    assert (await claim_of(world, pubs[2])).state == "intended"

    slow = Host("removed", delay=0.2)
    cut = loop.time() + 1  # room for the pass's reads before the send, under load

    async def past_the_deadline(slug: str, link: str) -> HostAnswer:
        time.sleep(max(0.0, cut - loop.time()) + 0.01)  # the send outlasts the pass
        return await slow(slug, link)

    io = td.Io(past_the_deadline, Told())
    done = await td.redrive(
        world.engine, [world.tenant_id], now=lambda: NOW + td.LEASE * 4, io=io, deadline=cut
    )
    assert slow.sent == ["s2"] and slow.answered == 0 and done.settled == 0


async def due(world: World, at: datetime) -> int:
    """How many claims a pass at `at` may send."""
    async with world.engine.connect() as conn:
        await scope(conn, world.tenant_id)
        found = await conn.execute(
            text(
                "SELECT count(*) FROM public.change_journal WHERE state = 'intended' AND "
                "undoes IS NOT NULL AND (outside->>'lease')::timestamptz <= :at"
            ),
            {"at": at},
        )
        return found.scalar_one()
