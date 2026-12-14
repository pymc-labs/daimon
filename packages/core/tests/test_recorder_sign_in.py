"""A sign-in to the meeting recorder, renewed claim first (`daimon.core.recorder_sign_in`).

The rule is checked two ways. Every interleaving of two renewals of one sign-in, each step
of each taken in every order, runs against a store that keeps the rule's compare and swap
in memory and a recorder whose refresh tokens rotate and refuse reuse: no refresh token is
ever sent twice, except the one try after an answer that never came. Then a person's own
sign-in runs through the real store: saved only when the recorder says it is theirs,
renewed and waited for, given up, erased, and read for the history search.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, NoReturn, cast

import httpx
import pytest
from daimon.core import recorder_sign_in
from daimon.core._models import ConnectorToken
from daimon.core.history_copy import RECORDER_KEY, PersonRecorder, recorder_person
from daimon.core.recorder_api import (
    ReconnectNeeded,
    RecorderError,
    RenewalBusy,
    SignInMissing,
)
from daimon.core.recorder_sign_in import (
    PERSON_LEASE,
    Mark,
    NotTheirs,
    Renewal,
    Renewed,
    Saved,
    TokenEnded,
    keep_alive,
    person_sign_in,
    save_person_recorder_sign_in,
    sign_in_address,
)
from daimon.core.stores import connector_tokens, external_ids, space_keys
from daimon.core.stores.tenants import delete_tenant
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.recorder_tools import refused_arguments
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
TOKEN_URL = "https://signin.bluedothq.com/oauth/token"
ANA = "ana@example.test"


# ---- Every interleaving of two renewals --------------------------------------------------


class Turns:
    """Runs the renewals one step at a time, in the order `plan` names, then the first
    ready one; records each choice and what else was ready, for the search below."""

    def __init__(self, plan: list[str]) -> None:
        self.plan = plan
        self.taken: list[tuple[str, tuple[str, ...]]] = []
        self.parked: dict[str, asyncio.Future[None]] = {}
        self.renewing: set[str] = set()
        """Who has sent a refresh token and not yet finished: the call ends at its timeout,
        well inside the lease, and its save follows at once, so the lease never passes
        then. The clock may pass the lease at any other step, before a claim is saved or
        between the claim and the send included."""

    async def park(self, who: str) -> None:
        fut = asyncio.get_running_loop().create_future()
        self.parked[who] = fut
        await fut

    async def run(self, tasks: dict[str, asyncio.Task[Any]]) -> None:
        while True:
            while any(not t.done() and n not in self.parked for n, t in tasks.items()):
                await asyncio.sleep(0)
            self.renewing &= {n for n, t in tasks.items() if not t.done()}
            ready = sorted(n for n in self.parked if n != "tick" or not self.renewing)
            if not ready:
                return
            step = len(self.taken)
            pick = self.plan[step] if step < len(self.plan) else ready[0]
            self.taken.append((pick, tuple(ready)))
            self.parked.pop(pick).set_result(None)


@dataclass
class Vendor:
    """The recorder's sign-in: each refresh token works once and is rotated; `lose` names
    the sends whose answer never comes back (the recorder took it all the same)."""

    turns: Turns
    lose: frozenset[int] = frozenset()
    live: str = "r0"
    issued: int = 0
    sent: list[str] = field(default_factory=list[str])
    lost: Counter[str] = field(default_factory=Counter[str])

    async def handler(self, request: httpx.Request) -> httpx.Response:
        who = request.headers["x-who"]
        self.turns.renewing.add(who)
        await self.turns.park(who)
        refresh = dict(x.split("=") for x in request.content.decode().split("&"))["refresh_token"]
        self.sent.append(refresh)
        index = len(self.sent) - 1
        if refresh != self.live:
            answer = httpx.Response(400, json={"error": "invalid_grant"})
        else:
            self.issued += 1
            self.live = f"r{self.issued}"
            body = {"access_token": f"a{self.issued}", "refresh_token": self.live}
            answer = httpx.Response(200, json=body | {"expires_in": 900})
        await self.turns.park(who)
        if index in self.lose:
            self.lost[refresh] += 1
            raise httpx.ConnectError("lost", request=request)
        return answer


@dataclass
class Memory:
    """One saved sign-in, its writes a compare and swap on a version, as both stores do."""

    turns: Turns
    who: str
    state: dict[str, Any]
    history: list[str]

    async def read(self, session: AsyncSession) -> Saved:
        await self.turns.park(self.who)
        if self.state.get("gone"):
            raise SignInMissing("none")
        s = self.state
        return Saved(s["a"], s["r"], s["exp"], TOKEN_URL, "client-1", s["mark"], s["v"])

    async def _swap(self, saved: Saved, **changes: Any) -> bool:
        await self.turns.park(self.who)
        if self.state.get("gone") or self.state["v"] != saved.held:
            return False
        self.state.update(changes, v=self.state["v"] + 1)
        return True

    async def claim(self, session: AsyncSession, saved: Saved, mark: Mark) -> bool:
        return await self._swap(saved, mark=mark)

    async def save(self, session: AsyncSession, claimed: Saved, renewed: Renewed) -> bool:
        won = await self._swap(
            claimed,
            a=renewed.access_token,
            r=renewed.refresh_token,
            exp=renewed.expires_at,
            mark=None,
        )
        if won:
            self.history.append(renewed.access_token)
        return won

    async def release(self, session: AsyncSession, claimed: Saved) -> None:
        await self._swap(claimed, mark=None)

    async def give_up(self, session: AsyncSession, saved: Saved, why: str) -> NoReturn:
        await self._swap(saved, gone=True)
        raise ReconnectNeeded(why)

    def address(self, token_url: str) -> httpx.URL:
        return sign_in_address(token_url)

    def unsaved(self) -> None:
        pass


class _Nothing:
    async def rollback(self) -> None:
        pass


@asynccontextmanager
async def _no_session() -> AsyncIterator[_Nothing]:
    yield _Nothing()


@dataclass
class Outcome:
    taken: list[tuple[str, tuple[str, ...]]]
    sent: list[str]
    lost: Counter[str]
    returned: dict[str, str | type[Exception]]
    saved: list[str]
    state: dict[str, Any]
    live: str


async def _one_run(plan: list[str], lose: frozenset[int], tick: bool) -> Outcome:
    turns = Turns(plan)
    vendor = Vendor(turns, lose)
    now = [NOW]
    state: dict[str, Any] = {
        "a": "a0",
        "r": "r0",
        "exp": NOW + timedelta(seconds=30),
        "mark": None,
        "v": 0,
    }
    history: list[str] = ["a0"]
    returned: dict[str, str | type[Exception]] = {}
    lease = timedelta(seconds=60)

    async def actor(who: str) -> None:
        http = httpx.AsyncClient(
            transport=httpx.MockTransport(vendor.handler), headers={"x-who": who}
        )
        renewal = Renewal(
            cast(async_sessionmaker[AsyncSession], _no_session),
            Memory(turns, who, state, history),
            http,
            timeout_s=5.0,
            lease=lease,
            now=lambda: now[0],
        )
        try:
            returned[who] = await renewal.access()
        except RecorderError as err:
            returned[who] = type(err)

    async def ticker() -> None:
        await turns.park("tick")
        now[0] += lease

    tasks = {who: asyncio.ensure_future(actor(who)) for who in ("A", "B")}
    if tick:
        tasks["tick"] = asyncio.ensure_future(ticker())
    await turns.run(tasks)
    await asyncio.gather(*tasks.values())
    return Outcome(
        turns.taken, vendor.sent, vendor.lost, returned, history, dict(state), vendor.live
    )


async def _every_run(lose: frozenset[int], tick: bool) -> list[Outcome]:
    """Every order of the two renewals' steps (and of the clock passing the lease, never
    while a call is out), found by replaying each prefix with each other choice."""
    found: list[Outcome] = []
    todo: list[list[str]] = [[]]
    while todo:
        plan = todo.pop()
        run = await _one_run(plan, lose, tick)
        found.append(run)
        for step in range(len(plan), len(run.taken)):
            pick, ready = run.taken[step]
            prefix = [p for p, _ in run.taken[:step]]
            todo += [[*prefix, other] for other in ready if other != pick]
    return found


@pytest.mark.parametrize(
    ("lose", "tick"),
    [
        (frozenset[int](), False),
        (frozenset[int](), True),
        (frozenset({0}), True),
        (frozenset({0, 1}), True),
    ],
    ids=["all-answered", "lease-passes", "first-answer-lost", "two-answers-lost"],
)
async def test_no_refresh_token_is_sent_twice_in_any_interleaving_of_two_renewals(
    lose: frozenset[int], tick: bool
) -> None:
    """Two users renew one due sign-in at once, every order of their steps taken. A refresh
    token goes to the recorder at most once, or, when the answer to it never came, once
    more and no further; each token a user is given is one that was saved; and with every
    answer back, the saved refresh token is the one the recorder holds live."""
    runs = await _every_run(lose, tick)
    assert len(runs) > 10
    for run in runs:
        sends = Counter(run.sent)
        for token, count in sends.items():
            assert count <= 1 + run.lost[token] and count <= 2, (token, run.taken)
        for who, got in run.returned.items():
            assert not isinstance(got, str) or got in run.saved, (who, run.taken)
        if not lose:
            assert run.state["r"] == run.live and not run.state.get("gone"), run.taken
            # One renewal for both; with the lease passing, a claim too old to send under
            # sends nothing.
            assert len(run.sent) == 1 or (tick and not run.sent), run.taken


async def test_the_one_try_after_a_cut_off_renewal_is_spent_once() -> None:
    """A renewal whose answer never came leaves its mark; past the lease the next user
    tries once more with the same refresh token, and when that answer is lost too, the
    sign-in is given up and nothing is sent again."""
    turns = Turns([])
    vendor = Vendor(turns, frozenset({0, 1}))
    now = [NOW]
    state: dict[str, Any] = {
        "a": "a0",
        "r": "r0",
        "exp": NOW + timedelta(seconds=30),
        "mark": None,
        "v": 0,
    }

    async def attempt() -> str | type[Exception]:
        http = httpx.AsyncClient(
            transport=httpx.MockTransport(vendor.handler), headers={"x-who": "A"}
        )
        renewal = Renewal(
            cast(async_sessionmaker[AsyncSession], _no_session),
            Memory(turns, "A", state, []),
            http,
            timeout_s=5.0,
            lease=PERSON_LEASE,
            now=lambda: now[0],
        )
        task = asyncio.ensure_future(renewal.access())
        await turns.run({"A": task})
        try:
            return await task
        except RecorderError as err:
            return type(err)

    assert await attempt() is RecorderError
    assert await attempt() is RenewalBusy, "a fresh mark: another renewal may be out"
    now[0] += PERSON_LEASE
    assert await attempt() is RecorderError
    assert state["mark"].retry is True
    now[0] += PERSON_LEASE
    assert await attempt() is ReconnectNeeded
    assert vendor.sent == ["r0", "r0"] and state["gone"] is True


# ---- A person's own sign-in, in the real store -------------------------------------------


@dataclass
class Person:
    sessions: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    account_id: uuid.UUID
    other: uuid.UUID

    async def read(self) -> space_keys.PersonCopyKey | None:
        async with self.sessions() as s:
            return await space_keys.read_person_copy_key(
                s, tenant_id=self.tenant_id, account_id=self.account_id, name="meetings"
            )

    async def put(self, access: str, refresh: str, minutes: float) -> None:
        async with self.sessions.begin() as s:
            await space_keys.save_person_copy_key(
                s,
                tenant_id=self.tenant_id,
                account_id=self.account_id,
                name="meetings",
                access_token=access,
                refresh_token=refresh,
                client_id="client-1",
                token_endpoint=TOKEN_URL,
                expires_at=NOW + timedelta(minutes=minutes),
            )


@pytest.fixture
async def person(db_committing_engine: AsyncEngine) -> AsyncIterator[Person]:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as s:
        tenant = await make_tenant(s, workspace_id=f"w-{uuid.uuid4().hex[:10]}")
        ana = await make_account(s, tenant=tenant)
        bo = await make_account(s, tenant=tenant)
        await external_ids.link(
            s,
            tenant_id=tenant.id,
            account_id=ana.id,
            tie=external_ids.ExternalId(external_ids.EMAIL, ANA, "test"),
        )
    try:
        yield Person(sessions, tenant.id, ana.id, bo.id)
    finally:
        async with sessions.begin() as s:
            await delete_tenant(s, tenant_id=tenant.id)


@dataclass
class Recorder:
    """The recorder's two hosts: its sign-in, and its tools as `user` (who the token is)."""

    user: Mapping[str, Any] = field(
        default_factory=lambda: {"id": "u1", "email": "Ana@Example.test"}
    )
    renew: Callable[[httpx.Request], httpx.Response] | None = None
    seen: list[httpx.Request] = field(default_factory=list[httpx.Request])

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.seen.append(request)
        if request.url.host == "signin.bluedothq.com":
            if self.renew is not None:
                return self.renew(request)
            return httpx.Response(
                200, json={"access_token": "new-a", "refresh_token": "new-r", "expires_in": 900}
            )
        assert request.url.host == "app.bluedothq.com", request.url
        body = json.loads(request.content)
        if body["method"] != "tools/call":
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": body.get("id"), "result": {}})
        params = body["params"]
        refused = refused_arguments(params["name"], params["arguments"])
        assert refused is None, refused
        assert params["name"] == "get_current_user"
        result = {"structuredContent": dict(self.user)}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self.handler))


def values(access: str = "imp-a", refresh: str = "imp-r", minutes: float = 10) -> dict[str, Any]:
    return {
        "access_token": access,
        "refresh_token": refresh,
        "client_id": "client-1",
        "token_url": TOKEN_URL,
        "expires_at": NOW + timedelta(minutes=minutes),
    }


async def _save(person: Person, recorder: Recorder, given: dict[str, Any]) -> None:
    async with person.sessions.begin() as s:
        await save_person_recorder_sign_in(
            s, person.tenant_id, person.account_id, given, recorder.client(), now=lambda: NOW
        )


async def test_a_sign_in_is_saved_only_when_the_recorder_says_it_is_the_persons(
    person: Person,
) -> None:
    """The recorder's own read of who the token is gives the person's linked company
    address: it is saved, replacing their older one. A token the recorder says is someone
    else's, or a person with no linked address, saves nothing."""
    recorder = Recorder()
    await person.put("old-a", "old-r", 5)
    await _save(person, recorder, values())
    saved = await person.read()
    assert saved is not None and saved.access_token == "imp-a" and saved.refresh_token == "imp-r"
    assert saved.claimed_at is None and saved.token_endpoint == TOKEN_URL
    assert [r.url.host for r in recorder.seen].count("signin.bluedothq.com") == 0

    other = Recorder(user={"id": "u2", "email": "bo@example.test"})
    with pytest.raises(NotTheirs):
        await _save(person, other, values("bo-a", "bo-r"))
    nobody = Recorder(user={"id": "u3"})
    with pytest.raises(NotTheirs):
        await _save(person, nobody, values("x-a", "x-r"))
    assert (await person.read()).access_token == "imp-a"  # type: ignore[union-attr]

    async with person.sessions.begin() as s:
        with pytest.raises(NotTheirs):
            await save_person_recorder_sign_in(
                s, person.tenant_id, person.other, values(), recorder.client(), now=lambda: NOW
            )


async def test_a_sign_in_is_saved_as_given_and_never_renewed_while_it_is_saved(
    person: Person,
) -> None:
    """Saving sends no refresh token: a token near its end is read once and saved as it is
    (its first user renews it claim first); one too near its end to be read is refused with
    nothing sent. Saving again keeps the same tokens, a saved sign-in that ends later, and
    one whose renewal is under way; it writes over an older one only."""
    recorder = Recorder()
    with pytest.raises(TokenEnded):
        await _save(person, recorder, values(minutes=0.25))
    assert recorder.seen == [] and await person.read() is None

    await _save(person, recorder, values(minutes=0.75))
    assert [r.url.host for r in recorder.seen].count("signin.bluedothq.com") == 0
    saved = await person.read()
    assert saved is not None and (saved.access_token, saved.refresh_token) == ("imp-a", "imp-r")

    async def outcome(given: dict[str, Any]) -> str:
        async with person.sessions.begin() as s:
            return await save_person_recorder_sign_in(
                s, person.tenant_id, person.account_id, given, recorder.client(), now=lambda: NOW
            )

    assert await outcome(values(minutes=0.75)) == "already"
    assert await outcome(values("old-a", "old-r", minutes=0.6)) == "kept", "ends earlier"
    async with person.sessions.begin() as s:
        claimed = await space_keys.claim_person_copy_key(
            s, tenant_id=person.tenant_id, name=RECORDER_KEY, version=saved.version, at=NOW,
            retry=False,
        )  # fmt: skip
    assert claimed
    assert await outcome(values("new-a", "new-r", minutes=10)) == "busy", "a renewal is under way"
    assert (await person.read()).access_token == "imp-a"  # type: ignore[union-attr]
    async with person.sessions.begin() as s:
        now_saved = await person.read()
        assert now_saved is not None
        await space_keys.release_person_copy_key(
            s, tenant_id=person.tenant_id, name=RECORDER_KEY, version=now_saved.version
        )
    assert await outcome(values("new-a", "new-r", minutes=10)) == "replaced"
    assert (await person.read()).access_token == "new-a"  # type: ignore[union-attr]


@pytest.mark.parametrize(
    "address",
    [
        "http://signin.bluedothq.com/oauth/token",
        "https://app.bluedothq.com/oauth/token",
        "https://signin.bluedothq.com.example.test/oauth/token",
        "https://evil.example.test/signin.bluedothq.com",
        "https://signin.bluedothq.com:8443/oauth/token",
        "https://user@signin.bluedothq.com/oauth/token",
        "https://signin.bluedothq.com/oauth/token?next=https://evil.example.test",
    ],
    ids=["plain-http", "another-host", "suffixed", "elsewhere", "port", "userinfo", "query"],
)
async def test_the_refresh_token_goes_to_the_recorder_s_sign_in_host_alone(
    person: Person, address: str
) -> None:
    """At saving and at every renewal: an address but HTTPS to exactly the sign-in host on
    the default port is refused before anything is sent, and a saved row pointing anywhere
    else is removed at its next renewal, its refresh token never sent."""
    recorder = Recorder()
    with pytest.raises(RecorderError):
        await _save(person, recorder, values(minutes=0.5) | {"token_url": address})
    assert recorder.seen == [] and await person.read() is None

    await person.put("old-a", "old-r", 0.5)
    async with person.sessions.begin() as s:
        await s.execute(update(ConnectorToken).values(token_endpoint=address))
    sign_in = person_sign_in(
        person.sessions, person.tenant_id, person.account_id, recorder.client(), now=lambda: NOW
    )
    with pytest.raises(ReconnectNeeded):
        await sign_in.access()
    assert recorder.seen == [] and await person.read() is None


def _renewing(
    person: Person, recorder: Recorder, now: Callable[[], datetime], **kw: Any
) -> Renewal:
    return person_sign_in(
        person.sessions,
        person.tenant_id,
        person.account_id,
        recorder.client(),
        clock=now,
        now=now,
        **kw,
    )


async def test_a_due_person_token_is_renewed_claim_first_and_saved_before_use(
    person: Person,
) -> None:
    """The claim is committed before the call (another session sees it then), and the
    answer is saved, the claim cleared, before the new token is used."""
    await person.put("old-a", "old-r", 0.5)
    during: list[space_keys.PersonCopyKey | None] = []

    def watched(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"access_token": "new-a", "refresh_token": "new-r", "expires_in": 900}
        )

    recorder = Recorder(renew=watched)
    real = recorder.handler

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "signin.bluedothq.com":
            during.append(await person.read())
        return real(request)

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    sign_in = person_sign_in(
        person.sessions, person.tenant_id, person.account_id, http, now=lambda: NOW
    )
    assert await sign_in.access() == "new-a"
    assert during[0] is not None and during[0].claimed_at == NOW
    after = await person.read()
    assert after is not None and after.claimed_at is None and after.refresh_token == "new-r"
    assert await sign_in.access() == "new-a" and len(during) == 1


async def test_the_loser_of_a_race_waits_for_the_winner_and_never_sends_the_old_token(
    person: Person,
) -> None:
    """The live check finds the worker's renewal under way: it waits, within its time, and
    uses the token the worker saved. With no time left it opens nothing, and sends
    nothing either way."""
    await person.put("old-a", "old-r", 0.5)
    found = await person.read()
    assert found is not None
    async with person.sessions.begin() as s:
        assert await space_keys.claim_person_copy_key(
            s, tenant_id=person.tenant_id, name="meetings", version=found.version,
            at=NOW, retry=False,
        )  # fmt: skip
    now = [NOW + timedelta(seconds=1)]
    recorder = Recorder()

    async def winner_saves(seconds: float) -> None:
        now[0] += timedelta(seconds=seconds)
        claimed = await person.read()
        assert claimed is not None
        async with person.sessions.begin() as s:
            await space_keys.renew_person_copy_key(
                s, tenant_id=person.tenant_id, name="meetings", version=claimed.version,
                access_token="worker-a", refresh_token="worker-r",
                expires_at=NOW + timedelta(minutes=15),
            )  # fmt: skip

    until = now[0] + timedelta(seconds=3)
    waiting = _renewing(
        person, recorder, lambda: now[0], wait_until=lambda: until, sleep=winner_saves
    )
    assert await waiting.access(stale="old-a") == "worker-a"
    assert recorder.seen == []

    await person.put("old-a", "old-r", 0.5)
    found = await person.read()
    assert found is not None
    async with person.sessions.begin() as s:
        await space_keys.claim_person_copy_key(
            s, tenant_id=person.tenant_id, name="meetings", version=found.version,
            at=now[0], retry=False,
        )  # fmt: skip

    async def nothing(seconds: float) -> None:
        now[0] += timedelta(seconds=seconds)

    late = now[0] + timedelta(seconds=1)
    busy = _renewing(person, recorder, lambda: now[0], wait_until=lambda: late, sleep=nothing)
    with pytest.raises(RenewalBusy):
        await busy.access()
    assert recorder.seen == []


@pytest.mark.parametrize("ahead", ["the waiting one", "the renewing one"])
async def test_two_processes_whose_clocks_disagree_never_both_send_the_refresh_token(
    person: Person, ahead: str
) -> None:
    """Marks are stamped and judged by the database's clock alone. With the history tools'
    host and the copy worker ten minutes apart (either way), a renewal whose answer is still
    out is found under way, never cut off: the other sends nothing, then uses the token the
    renewal saved. The refresh token is sent once."""
    async with person.sessions.begin() as s:
        await space_keys.save_person_copy_key(
            s,
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            name="meetings",
            access_token="old-a",
            refresh_token="old-r",
            client_id="client-1",
            token_endpoint=TOKEN_URL,
            expires_at=datetime.now(UTC) - timedelta(minutes=1),
        )
    out, answered = asyncio.Event(), asyncio.Event()
    sent: list[bytes] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "signin.bluedothq.com"
        sent.append(request.content)
        out.set()
        await answered.wait()
        return httpx.Response(
            200, json={"access_token": "new-a", "refresh_token": "new-r", "expires_in": 900}
        )

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    skew = timedelta(minutes=10)

    def own(behind: bool) -> Callable[[], datetime]:
        return lambda: datetime.now(UTC) + (timedelta(0) if behind else skew)

    first = person_sign_in(
        person.sessions,
        person.tenant_id,
        person.account_id,
        http,
        clock=own(ahead != "the renewing one"),
    )
    other = person_sign_in(
        person.sessions,
        person.tenant_id,
        person.account_id,
        http,
        clock=own(ahead != "the waiting one"),
    )
    renewing = asyncio.ensure_future(first.access())
    await out.wait()
    with pytest.raises(RenewalBusy):
        await other.access()
    answered.set()
    assert await renewing == "new-a"
    assert await other.access() == "new-a"
    assert sent == [b"grant_type=refresh_token&refresh_token=old-r&client_id=client-1"]


async def test_a_refused_renewal_or_a_second_cut_off_removes_the_persons_sign_in(
    person: Person,
) -> None:
    await person.put("old-a", "old-r", 0.5)
    refused = Recorder(renew=lambda _r: httpx.Response(400, json={"error": "invalid_grant"}))
    with capture_logs() as logs, pytest.raises(ReconnectNeeded):
        await _renewing(person, refused, lambda: NOW).access()
    assert await person.read() is None and len(refused.seen) == 1
    assert [e["event"] for e in logs] == ["recorder_sign_in.person_removed"]

    await person.put("old-a", "old-r", 0.5)
    now = [NOW]

    def lost(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("lost", request=request)

    cut = Recorder(renew=lost)
    with pytest.raises(RecorderError):
        await _renewing(person, cut, lambda: now[0]).access()
    now[0] += PERSON_LEASE
    with pytest.raises(RecorderError):
        await _renewing(person, cut, lambda: now[0]).access()
    retried = await person.read()
    assert retried is not None and retried.expires_at is None, "the retry is marked spent"
    now[0] += PERSON_LEASE
    with pytest.raises(ReconnectNeeded):
        await _renewing(person, cut, lambda: now[0]).access()
    assert len(cut.seen) == 2 and await person.read() is None


async def test_a_sign_in_saved_again_outlives_the_removal_of_the_old_one(
    person: Person,
) -> None:
    """Every write names the copy it read: a sign-in saved again since is never removed or
    written over by a renewal of the old one."""
    await person.put("old-a", "old-r", 0.5)
    old = await person.read()
    await person.put("again-a", "again-r", 10)
    assert old is not None
    async with person.sessions.begin() as s:
        for write in (
            space_keys.delete_person_copy_key(
                s, tenant_id=person.tenant_id, name="meetings", version=old.version
            ),
            space_keys.release_person_copy_key(
                s, tenant_id=person.tenant_id, name="meetings", version=old.version
            ),
            space_keys.claim_person_copy_key(
                s, tenant_id=person.tenant_id, name="meetings", version=old.version, at=NOW,
                retry=True,
            ),
        ):  # fmt: skip
            assert not await write
    assert (await person.read()).access_token == "again-a"  # type: ignore[union-attr]


async def test_the_history_search_reads_the_person_s_sign_in_and_their_company_address(
    person: Person,
) -> None:
    async with person.sessions() as s:
        assert await recorder_person(s, person.tenant_id, person.account_id) == "no_access"
    await person.put("ana-token-0123456789", "ana-r", 10)
    async with person.sessions() as s:
        found = await recorder_person(s, person.tenant_id, person.account_id)
        assert await recorder_person(s, person.tenant_id, person.other) == "no_access"
    assert isinstance(found, PersonRecorder)
    assert (found.email, found.tenant_id, found.account_id) == (
        ANA,
        person.tenant_id,
        person.account_id,
    )
    assert found.expires_at == NOW + timedelta(minutes=10)
    async with person.sessions.begin() as s:
        await external_ids.unlink(s, account_id=person.account_id, kind=external_ids.EMAIL)
    async with person.sessions() as s:
        assert await recorder_person(s, person.tenant_id, person.account_id) == "no_access"


async def test_erasure_removes_the_sign_in_and_the_keep_alive_then_sends_nothing(
    person: Person,
) -> None:
    """A person's erasure removes their recorder sign-in with their other sign-ins. The
    keep-alive reads each row at its turn: one removed or erased since it was listed sends
    nothing, and one erased while its renewal is out is not saved back."""
    await person.put("old-a", "old-r", 0.5)
    recorder = Recorder()
    async with person.sessions() as s:
        listed = await recorder_sign_in.people_signed_in(s, person.tenant_id)
    assert listed == [person.account_id]
    async with person.sessions.begin() as s:
        await connector_tokens.delete_connector_tokens_for_account(s, account_id=person.account_id)
    for account in listed:
        assert (
            await keep_alive(person.sessions, person.tenant_id, account, recorder.client())
            == "gone"
        )
    assert recorder.seen == []

    await person.put("old-a", "old-r", 0.5)

    def erased_meanwhile(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"access_token": "new-a", "refresh_token": "new-r", "expires_in": 900}
        )

    async def handler(request: httpx.Request) -> httpx.Response:
        async with person.sessions.begin() as s:
            await connector_tokens.delete_connector_tokens_for_account(
                s, account_id=person.account_id
            )
        return erased_meanwhile(request)

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    outcome = await keep_alive(
        person.sessions, person.tenant_id, person.account_id, http, now=lambda: NOW
    )
    assert outcome == "gone" and await person.read() is None


async def test_a_fresh_sign_in_is_kept_alive_without_a_call(person: Person) -> None:
    await person.put("ana-a", "ana-r", 10)
    recorder = Recorder()
    got = await keep_alive(
        person.sessions, person.tenant_id, person.account_id, recorder.client(), now=lambda: NOW
    )
    assert got == "fresh" and recorder.seen == []
    got = await keep_alive(
        person.sessions,
        person.tenant_id,
        person.account_id,
        recorder.client(),
        now=lambda: NOW + timedelta(minutes=9, seconds=30),
    )
    assert got == "fresh" and len(recorder.seen) == 1


async def test_neither_token_reaches_a_log_an_error_or_a_repr(person: Person) -> None:
    secrets = ("sec-access-0123", "sec-refresh-0123", "new-a", "new-r")
    shown: list[str] = []
    with capture_logs() as logs:
        answers: list[Callable[[httpx.Request], httpx.Response]] = [
            lambda _r: httpx.Response(500, text=secrets[1]),
            lambda _r: httpx.Response(200, text="not json " + secrets[1]),
            lambda _r: httpx.Response(400, json={"error": "invalid_grant", "x": secrets[1]}),
        ]
        for renew in answers:
            await person.put(secrets[0], secrets[1], 0.5)
            try:
                await _renewing(person, Recorder(renew=renew), lambda: NOW).access()
            except RecorderError as err:
                shown += [str(err), repr(err), repr(err.__cause__)]
        await person.put(secrets[0], secrets[1], 10)
        async with person.sessions() as s:
            found = await recorder_person(s, person.tenant_id, person.account_id)
            saved = await space_keys.read_person_copy_key(
                s, tenant_id=person.tenant_id, account_id=person.account_id, name="meetings"
            )
        shown += [repr(found), repr(saved)]
        shown.append(
            repr(Saved(secrets[0], secrets[1], NOW, TOKEN_URL, "c", None, "held"))
            + repr(Renewed(secrets[0], secrets[1], NOW))
        )
        with pytest.raises(NotTheirs) as refused:
            await _save(person, Recorder(user={"email": "bo@example.test"}), values(*secrets[:2]))
        shown += [str(refused.value), repr(refused.value)]
    text = json.dumps(logs, default=str) + " ".join(shown)
    for secret in secrets:
        assert secret not in text
