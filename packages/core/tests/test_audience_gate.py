"""The audience gate: one rule, three callers (output latch, POST decision, protection)."""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
import structlog
from daimon.core import audience_gate, channel_audience, routine_hold
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_gate import POST_EXEMPTIONS, PostAudience, audience_fact
from daimon.core.audience_refusal import audience_refusal
from daimon.core.authz import Action, Place, Subject, authorize
from daimon.core.channel_audience import ChannelAudience
from daimon.core.stores.audience_facts import FactsWait
from daimon.core.turn import output as output_mod
from daimon.core.turn.errors import AdmissionDenied, AudienceUnconfirmed
from daimon.core.turn.output import OutputAuthorization, OutputGate, audience_output_check
from daimon.core.turn.protection import ProtectionState, protection_state
from daimon.core.turn.run import _install_audience_gate  # pyright: ignore[reportPrivateUsage]
from daimon.core.turn_hold import RequesterOrg, TurnHold
from structlog.testing import capture_logs

TENANT = uuid.UUID(int=7)
OPEN = ChannelAudience(contained=False, known=True, narrow=False, source="facts")
CONTAINED = ChannelAudience(contained=True, known=True, narrow=False, source="facts")
#: What the stored facts say of every room while the server's facts are withdrawn.
UNKNOWN = ChannelAudience(contained=True, known=False, narrow=True, source="facts")
HOLD = TurnHold("discord", "room-1", client=False)


class _Session:
    """A session stand-in: the mode and the fact are patched, so no row is read."""

    @asynccontextmanager
    async def begin_nested(self) -> Any:
        yield self


class _Sessions:
    def __init__(self) -> None:
        self.opened = 0

    def __call__(self) -> Any:
        self.opened += 1

        @asynccontextmanager
        async def session() -> Any:
            yield _Session()

        return session()


class _World:
    """The patched mode and facts, a count of fact reads, and the wait for a republish.

    Every deciding read goes through `settled_audience`, so the raw read and the store's
    settling are patched where it calls them. `republish` is what the next wait publishes;
    `published_before_check` is a publish that lands between the first read and the
    readiness check, so no wait is needed; `stays_unknown` makes a wait give up with the
    facts still withdrawn. Each wait's budget is recorded in `waits`."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, mode: str = "on") -> None:
        self.mode: Any = mode
        self.facts: dict[str, ChannelAudience] = {}
        self.fact_reads = 0
        self.mode_reads = 0
        self.republish: dict[str, ChannelAudience] | None = None
        self.published_before_check: dict[str, ChannelAudience] | None = None
        self.stays_unknown = False
        self.waits: list[float | None] = []
        self.settles = 0
        monkeypatch.setattr(audience_gate, "audience_mode", self._mode)
        monkeypatch.setattr(channel_audience, "channel_has_outsiders", self._fact)
        monkeypatch.setattr(channel_audience, "settle_facts", self._settle)

    async def _mode(self, session: object, place: object) -> str:
        self.mode_reads += 1
        if isinstance(self.mode, Exception):
            raise self.mode
        return self.mode

    async def _fact(
        self, session: object, *, tenant_id: uuid.UUID, platform: str, channel_id: str, **_: object
    ) -> ChannelAudience:
        self.fact_reads += 1
        return self.facts.get(channel_id, UNKNOWN)

    async def _settle(
        self, session: object, *, tenant_id: uuid.UUID, budget_s: float | None = None
    ) -> FactsWait:
        self.settles += 1
        if self.published_before_check is not None:
            self.facts.update(self.published_before_check)
            self.published_before_check = None
            return FactsWait(usable=True, waited_s=None)  # usable at once: no sleep
        if self.republish is None and not self.stays_unknown:
            return FactsWait(usable=False, waited_s=None)  # no publish expected
        self.waits.append(budget_s)
        if self.republish is not None:
            self.facts.update(self.republish)
            self.republish = None
            return FactsWait(usable=True, waited_s=0.5)
        return FactsWait(usable=False, waited_s=budget_s or 20.0)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    return _World(monkeypatch)


# ── the pure rule ────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("fact", "hold", "channel", "parent", "refused"),
    [
        (OPEN, None, "room-1", None, False),
        (CONTAINED, None, "room-1", None, True),
        (UNKNOWN, None, "room-1", None, True),
        (CONTAINED, HOLD, "room-1", None, False),  # held, own room
        (CONTAINED, HOLD, "thread-9", "room-1", False),  # held, its thread
        (CONTAINED, HOLD, "room-2", None, True),  # held elsewhere
        (CONTAINED, HOLD, "thread-9", "room-2", True),
        (CONTAINED, HOLD, None, None, True),
        (OPEN, HOLD, "room-2", None, False),  # this rule only adds the audience term
    ],
)
def test_audience_refusal(
    fact: ChannelAudience,
    hold: TurnHold | None,
    channel: str | None,
    parent: str | None,
    refused: bool,
) -> None:
    assert audience_refusal(fact, hold, channel, parent) == (
        "audience_contained" if refused else None
    )


@pytest.mark.parametrize(
    ("fact", "hold", "channel", "parent", "allowed"),
    [
        (None, None, "room-1", None, True),  # not checked: today's decision
        (OPEN, None, "room-1", None, True),
        (CONTAINED, None, "room-1", None, False),
        (CONTAINED, HOLD, "room-1", None, True),
        (CONTAINED, HOLD, "thread-9", "room-1", True),
    ],
)
def test_the_post_decision_carries_the_audience_term(
    fact: ChannelAudience | None,
    hold: TurnHold | None,
    channel: str,
    parent: str | None,
    allowed: bool,
) -> None:
    decision = authorize(
        TenantAccessPolicy(),
        subject=Subject(),
        action=Action.POST,
        place=Place(channel_id=channel, parent_channel_id=parent),
        hold=hold,
        audience=fact,
    )
    assert decision.allowed is allowed
    assert decision.reason == (None if allowed else "audience_contained")


# ── the allow-list ───────────────────────────────────────────────────────────


def test_every_exemption_names_its_reason_and_budget_alerts_are_gated() -> None:
    assert set(POST_EXEMPTIONS) == {
        "reaction",
        "turn_notice",
        "hand_over_notice_edit",
        "setup_thread",
        "support_escalation",
        "private_reply",
    }
    assert all(len(reason.split()) >= 4 for reason in POST_EXEMPTIONS.values())
    assert "budget_alert" not in POST_EXEMPTIONS


# ── Gate A: the output latch ─────────────────────────────────────────────────


def _guarded(
    world: _World,
    *,
    hold: TurnHold | None = None,
    channel: str = "room-1",
    thread: str | None = None,
) -> tuple[OutputGate, AsyncMock]:
    check = audience_output_check(
        _Sessions(),  # type: ignore[arg-type]
        tenant_id=TENANT,
        platform="discord",
        channel_id=channel,
        thread_id=thread,
        hold=hold,
        agent="helper",
    )
    assert check is not None
    gate = OutputGate()
    gate.set_output_authorization(OutputAuthorization(check))
    return gate, AsyncMock(return_value="sent")


async def test_mode_off_reads_no_fact_and_posts(world: _World) -> None:
    world.mode = "off"
    gate, send = _guarded(world)
    for _ in range(3):
        await gate.guarded_output(send)()
    assert send.await_count == 3
    assert (world.mode_reads, world.fact_reads) == (1, 0)


@pytest.mark.parametrize("final_space", ["south", ""])
async def test_a_changed_space_stops_the_answer_before_a_post(
    world: _World, final_space: str
) -> None:
    current = "north"
    checks = 0

    async def space() -> str:
        nonlocal checks
        checks += 1
        return current

    check = audience_output_check(
        _Sessions(),  # type: ignore[arg-type]
        tenant_id=TENANT, platform="discord", channel_id="room-1", thread_id=None,
        hold=None, agent="helper", space_binding="north", space_check=space,
    )  # fmt: skip
    assert check is not None
    gate = OutputGate()
    gate.set_output_authorization(OutputAuthorization(check))
    send = AsyncMock(return_value="sent")
    world.facts["room-1"] = OPEN
    await gate.guarded_output(send)()
    current = None  # The room's Space facts are temporarily stale.
    await gate.guarded_output(send)()
    current = "north"
    await gate.guarded_output(send)()
    current = final_space
    with pytest.raises(AdmissionDenied) as denied:
        await gate.guarded_output(send)()
    assert denied.value.detail == "room_access_changed"
    assert send.await_count == 3
    assert checks == 4, "one Space lookup per write, including the stale fact"


async def test_an_outside_reader_keeps_the_outside_reader_stop_when_space_also_changes(
    world: _World,
) -> None:
    async def space() -> str:
        return ""

    check = audience_output_check(
        _Sessions(),  # type: ignore[arg-type]
        tenant_id=TENANT, platform="discord", channel_id="room-1", thread_id=None,
        hold=None, agent="helper", space_binding="north", space_check=space,
    )  # fmt: skip
    assert check is not None
    world.facts["room-1"] = CONTAINED
    with pytest.raises(AdmissionDenied) as denied:
        await check()
    assert denied.value.detail == "audience_contained"


async def test_an_outsider_added_between_the_internal_read_and_the_post_blocks_the_post(
    world: _World,
) -> None:
    world.facts["room-1"] = OPEN  # what admission saw
    gate, send = _guarded(world)
    world.facts["room-1"] = CONTAINED  # a person with no internal role joins during the turn
    with pytest.raises(AdmissionDenied) as denied:
        await gate.guarded_output(send)()
    assert denied.value.detail == "audience_contained"
    send.assert_not_awaited()


async def test_an_outsider_added_after_the_first_post_blocks_each_later_edit(world: _World) -> None:
    """A known contained room refuses at once, with no wait, and the latch keeps the
    refusal with its detail, so the turn's end says why."""
    world.facts["room-1"] = OPEN
    gate, send = _guarded(world)
    await gate.guarded_output(send)()
    world.facts["room-1"] = CONTAINED
    world.republish = {"room-1": OPEN}  # never asked for: a known fact is not waited on
    for _ in range(2):
        with pytest.raises(AdmissionDenied) as denied:
            await gate.guarded_output(send)()
        assert denied.value.detail == "audience_contained"
    assert send.await_count == 1
    assert world.waits == [] and world.fact_reads == 2, "the second refusal is the latch's"
    assert gate.output_authorization is not None and gate.output_authorization.failed


@pytest.mark.parametrize("replaceable", [False, True])
async def test_a_republish_between_two_card_writes_is_waited_out_and_nothing_is_kept(
    world: _World, replaceable: bool
) -> None:
    """The incident: the server's facts were withdrawn for a second between two writes of a
    running turn in a team room. The write waits for the new facts and goes out; nothing
    is kept against the next one. A progress update waits briefly, any other write the
    full budget."""
    world.facts["room-1"] = OPEN
    gate, send = _guarded(world)
    await gate.guarded_output(send)()
    world.facts["room-1"] = UNKNOWN  # withdrawn
    world.republish = {"room-1": OPEN}  # published again during the wait
    if replaceable:
        with output_mod.replaceable_output():
            await gate.guarded_output(send)()
    else:
        await gate.guarded_output(send)()
    assert send.await_count == 2
    assert world.waits == [output_mod.REPLACEABLE_WAIT_S if replaceable else None]
    assert gate.output_authorization is not None and not gate.output_authorization.failed


@pytest.mark.parametrize("republished", ["open", "contained"])
async def test_a_publish_between_the_first_read_and_the_readiness_check_is_read(
    world: _World, republished: str
) -> None:
    """The facts were published after the first read found them withdrawn but before the
    check for a publish: nothing to wait for, yet the first, obsolete answer must not
    stand. The room is read again and judged on the new facts, in both directions."""
    world.facts["room-1"] = OPEN
    gate, send = _guarded(world)
    await gate.guarded_output(send)()
    world.facts["room-1"] = UNKNOWN
    world.published_before_check = {"room-1": OPEN if republished == "open" else CONTAINED}
    if republished == "open":
        await gate.guarded_output(send)()
        assert send.await_count == 2
    else:
        with pytest.raises(AdmissionDenied):
            await gate.guarded_output(send)()
        assert send.await_count == 1
    assert world.waits == [] and world.fact_reads == 3, "no sleep, one more read"


async def test_a_room_that_gains_an_outsider_during_the_republish_is_refused_and_kept(
    world: _World,
) -> None:
    """The dangerous direction: an outsider joined, the facts were withdrawn, and the new
    facts say contained. The write waited for them and is refused: it never goes out on
    the old facts, and the refusal is kept."""
    world.facts["room-1"] = OPEN
    gate, send = _guarded(world)
    await gate.guarded_output(send)()
    world.facts["room-1"] = UNKNOWN
    world.republish = {"room-1": CONTAINED}
    with pytest.raises(AdmissionDenied) as denied:
        await gate.guarded_output(send)()
    assert denied.value.detail == "audience_contained"
    assert send.await_count == 1 and world.waits == [None]
    world.facts["room-1"] = OPEN
    with pytest.raises(AdmissionDenied) as again:
        await gate.guarded_output(send)()
    assert again.value.detail == "audience_contained", "kept, with its detail"
    assert send.await_count == 1


async def test_a_progress_update_unconfirmed_past_its_wait_is_skipped_not_kept(
    world: _World,
) -> None:
    world.facts["room-1"] = OPEN
    gate, send = _guarded(world)
    await gate.guarded_output(send)()
    world.facts["room-1"] = UNKNOWN
    world.stays_unknown = True
    with output_mod.replaceable_output(), pytest.raises(AudienceUnconfirmed):
        await gate.guarded_output(send)()
    assert send.await_count == 1 and world.waits == [output_mod.REPLACEABLE_WAIT_S]
    assert gate.output_authorization is not None and not gate.output_authorization.failed
    world.stays_unknown = False
    world.facts["room-1"] = OPEN  # published at last
    with output_mod.replaceable_output():
        await gate.guarded_output(send)()
    assert send.await_count == 2, "the next update checks again and goes out"


async def test_an_answer_unconfirmed_past_the_full_wait_ends_the_turns_output(
    world: _World,
) -> None:
    """An answer's write is never skipped: still unknown after the full budget, it is
    refused and the refusal is kept, with its own reason, so nothing after it goes out
    (no half-delivered or reordered answer), even once the facts are back."""
    world.facts["room-1"] = OPEN
    gate, send = _guarded(world)
    await gate.guarded_output(send)()
    world.facts["room-1"] = UNKNOWN
    world.stays_unknown = True
    with pytest.raises(AdmissionDenied) as refused:
        await gate.guarded_output(send)()
    assert refused.value.detail == "audience_unconfirmed" and world.waits == [None]
    assert gate.output_authorization is not None and gate.output_authorization.failed
    world.stays_unknown = False
    world.facts["room-1"] = OPEN
    with pytest.raises(AdmissionDenied) as again:
        await gate.guarded_output(send)()
    assert again.value.detail == "audience_unconfirmed"
    assert send.await_count == 1


async def test_a_held_answer_in_its_own_room_never_waits(world: _World) -> None:
    world.facts["room-1"] = UNKNOWN
    world.stays_unknown = True
    gate, send = _guarded(world, hold=HOLD, thread="thread-9")
    await gate.guarded_output(send)()
    assert send.await_count == 1 and world.waits == []
    assert world.fact_reads == 1, "the fact is still read: an unreadable one refuses"


async def test_a_held_answer_posts_in_its_own_room_and_its_thread(world: _World) -> None:
    world.facts["room-1"] = CONTAINED
    for thread in (None, "thread-9"):
        gate, send = _guarded(world, hold=HOLD, thread=thread)
        await gate.guarded_output(send)()
        await gate.guarded_output(send)()
        assert send.await_count == 2


async def test_an_unknown_room_is_contained(world: _World) -> None:
    """No fact and no publish on its way: the answer is refused for the turn."""
    gate, send = _guarded(world)  # no fact recorded for room-1
    for _ in range(2):
        with pytest.raises(AdmissionDenied) as refused:
            await gate.guarded_output(send)()
        assert refused.value.detail == "audience_unconfirmed"
    send.assert_not_awaited()
    assert world.fact_reads == 1, "the second refusal is the latch's"


async def test_shadow_posts_and_logs_one_record_without_text(world: _World) -> None:
    world.mode = "shadow"
    world.facts["room-1"] = CONTAINED
    gate, send = _guarded(world)
    with capture_logs() as logs:
        for _ in range(3):
            await gate.guarded_output(send)(content="the secret text")  # type: ignore[call-arg]
    assert send.await_count == 3
    records = [log for log in logs if log["event"] == "audience.shadow"]
    assert records == [
        {
            "event": "audience.shadow",
            "log_level": "info",
            "kind": "post_refused",
            "tenant_id": str(TENANT),
            "channel_id": "room-1",
            "agent": "helper",
            "reason": "audience_contained",
        }
    ]
    assert "secret" not in str(logs)


async def test_a_failed_mode_read_fails_the_post_and_a_later_post_reads_again(
    world: _World,
) -> None:
    world.mode = RuntimeError("database down")
    world.facts["room-1"] = OPEN
    gate, send = _guarded(world)
    with pytest.raises(RuntimeError):
        await gate.guarded_output(send)()
    send.assert_not_awaited()
    world.mode = "on"
    await gate.guarded_output(send)()
    send.assert_awaited_once()


@pytest.mark.parametrize(
    ("platform", "channel", "private_dm"),
    [
        ("slack", "C1", None),
        ("teams", "19:x", None),
        ("discord", None, None),
        ("discord", "d1", "d1"),
    ],
)
def test_a_turn_with_no_gated_room_installs_nothing(
    platform: str, channel: str | None, private_dm: str | None
) -> None:
    installed: list[OutputAuthorization] = []
    lifecycle = SimpleNamespace(set_output_authorization=installed.append)
    admission = SimpleNamespace(
        private_dm_id=private_dm,
        origin_channel_id=channel,
        origin_thread_id=None,
        hold=None,
        agent=SimpleNamespace(name="helper"),
        audience_mode=None,
    )
    guard = _install_audience_gate(
        SimpleNamespace(sessionmaker=_Sessions()),  # type: ignore[arg-type]
        tenant_id=TENANT,
        platform=platform,
        admission=admission,  # type: ignore[arg-type]
        lifecycle=lifecycle,  # type: ignore[arg-type]
        prior=None,
    )
    assert guard is None and installed == []


async def test_the_turn_latch_keeps_the_earlier_latch(world: _World) -> None:
    world.facts["room-1"] = OPEN
    installed: list[OutputAuthorization] = []
    latches: list[OutputAuthorization] = []
    lifecycle = SimpleNamespace(
        set_output_authorization=installed.append, set_audience_latch=latches.append
    )
    admission = SimpleNamespace(
        private_dm_id=None,
        origin_channel_id="room-1",
        origin_thread_id="room-1",  # a thread equal to its channel is none
        hold=None,
        agent=SimpleNamespace(name="helper"),
        audience_mode=None,
    )
    revoked = {"yes": False}

    async def earlier() -> None:
        if revoked["yes"]:
            raise AdmissionDenied(reason="invoker_not_allowed")

    guard = _install_audience_gate(
        SimpleNamespace(sessionmaker=_Sessions()),  # type: ignore[arg-type]
        tenant_id=TENANT,
        platform="discord",
        admission=admission,  # type: ignore[arg-type]
        lifecycle=lifecycle,  # type: ignore[arg-type]
        prior=OutputAuthorization(earlier),
    )
    # The audience latch goes apart from the earlier one, which a sweep reads as a restriction.
    assert guard is not None and installed == [] and len(latches) == 1
    await guard.check()
    revoked["yes"] = True
    with pytest.raises(AdmissionDenied) as denied:
        await guard.check()
    assert denied.value.reason == "invoker_not_allowed"


# ── Gate B: protection_state and audience_fact ───────────────────────────────


@pytest.fixture
def policy(monkeypatch: pytest.MonkeyPatch) -> None:
    from daimon.core.turn import protection

    monkeypatch.setattr(
        protection, "load_access_policy", AsyncMock(return_value=TenantAccessPolicy())
    )


async def _state(audience: PostAudience | None, *, thread: str | None = None) -> ProtectionState:
    return await protection_state(
        _Sessions(),  # type: ignore[arg-type]
        tenant_id=TENANT,
        channel_id="room-1",
        thread_id=thread,
        audience=audience,
    )


@pytest.mark.parametrize(
    ("mode", "audience", "expected"),
    [
        ("on", None, ProtectionState.UNPROTECTED),  # no opt-in: nothing about the audience
        ("off", PostAudience("discord"), ProtectionState.UNPROTECTED),
        ("shadow", PostAudience("discord"), ProtectionState.UNPROTECTED),
        ("on", PostAudience("discord"), ProtectionState.PROTECTED),
        ("on", PostAudience("discord", hold=HOLD), ProtectionState.UNPROTECTED),
        ("on", PostAudience("discord", held_if_contained=True), ProtectionState.UNPROTECTED),
        ("on", PostAudience("slack"), ProtectionState.UNPROTECTED),  # no audience_hold there
    ],
)
async def test_protection_state_with_the_audience(
    world: _World,
    policy: None,
    mode: str,
    audience: PostAudience | None,
    expected: ProtectionState,
) -> None:
    world.mode = mode
    world.facts["room-1"] = CONTAINED
    assert await _state(audience) is expected


async def test_protection_state_reads_nothing_without_the_opt_in(
    world: _World, policy: None
) -> None:
    assert await _state(None) is ProtectionState.UNPROTECTED
    assert (world.mode_reads, world.fact_reads) == (0, 0)


async def test_a_thread_is_held_through_its_parent(world: _World, policy: None) -> None:
    world.facts["room-1"] = CONTAINED
    assert await _state(PostAudience("discord", hold=HOLD), thread="thread-9") is (
        ProtectionState.UNPROTECTED
    )
    assert await _state(PostAudience("discord"), thread="thread-9") is ProtectionState.PROTECTED


async def test_an_unreadable_fact_is_unknown_and_posts_nothing(world: _World, policy: None) -> None:
    world.mode = RuntimeError("down")
    assert await _state(PostAudience("discord", held_if_contained=True)) is ProtectionState.UNKNOWN


async def test_audience_fact_modes(world: _World) -> None:
    world.facts["room-1"] = CONTAINED
    args: dict[str, Any] = {
        "tenant_id": TENANT,
        "platform": "discord",
        "channel_id": "thread-9",
        "parent_id": "room-1",
        "hold": None,
    }
    world.mode = "on"
    assert await audience_fact(_Sessions(), **args) == CONTAINED  # type: ignore[arg-type]
    world.mode = "off"
    assert await audience_fact(_Sessions(), **args) is None  # type: ignore[arg-type]
    world.mode = "shadow"
    with capture_logs() as logs:
        assert await audience_fact(_Sessions(), **args) is None  # type: ignore[arg-type]
    assert [log["channel_id"] for log in logs if log["event"] == "audience.shadow"] == ["thread-9"]
    world.mode = "on"
    world.fact_reads = 0
    assert await audience_fact(_Sessions(), **{**args, "platform": "slack"}) is None  # type: ignore[arg-type]
    assert world.fact_reads == 0


# ── C3: the stored hold ──────────────────────────────────────────────────────


def _routine(**changes: Any) -> Any:
    base: dict[str, Any] = {
        "tenant_id": TENANT,
        "id": uuid.UUID(int=1),
        "agent_name": "helper",
        "delivery_hold": None,
        "channel_id": None,
    }
    return SimpleNamespace(**{**base, **changes})


BY_MARK = ChannelAudience(
    contained=False, known=True, narrow=False, source="facts", team_by_mark=True
)


@pytest.mark.parametrize(
    ("fact", "owner", "standing", "held"),
    [
        (BY_MARK, "user-1", RequesterOrg.HOST, False),
        (BY_MARK, "user-1", RequesterOrg.OUTSIDER, True),
        (BY_MARK, None, RequesterOrg.OUTSIDER, False),  # delivery asks about the room alone
        (OPEN, "user-1", RequesterOrg.OUTSIDER, False),  # only a team room reads the owner
        (CONTAINED, "user-1", RequesterOrg.HOST, True),
    ],
)
async def test_a_fire_into_a_team_room_is_held_unless_its_owner_is_internal(
    monkeypatch: pytest.MonkeyPatch,
    fact: ChannelAudience,
    owner: str | None,
    standing: RequesterOrg,
    held: bool,
) -> None:
    """A team room is open for its internal people only: a routine of an owner with no
    internal role runs held there, as it did before the room was marked."""

    async def read_fact(_session: object, **_kw: object) -> ChannelAudience:
        return fact

    async def read_standing(_session: object, **kw: object) -> RequesterOrg:
        assert (kw["user_id"], kw["channel_id"], kw["mode"]) == ("user-1", "room-1", "on")
        return standing

    monkeypatch.setattr(routine_hold, "settled_audience", read_fact)
    monkeypatch.setattr(routine_hold, "requester_standing", read_standing)
    hold = await routine_hold.routine_hold(
        _Session(),  # type: ignore[arg-type]
        _routine(destination_kind="channel", destination_id="room-1"),
        platform="discord",
        owner_user_id=owner,
    )
    assert hold == (TurnHold("discord", "room-1", client=False) if held else None)


@pytest.mark.parametrize(
    ("mode", "destination", "fact", "owner", "answer"),
    [
        ("on", "room-1", replace(CONTAINED, source="facts"), "internal", ("withhold", "contained")),
        # A team room keeps GitHub whoever owns the routine.
        ("on", "room-1", BY_MARK, "not_internal", ("keep", None)),
        ("on", "room-1", BY_MARK, "internal", ("keep", None)),
        ("on", "room-1", BY_MARK, "unknown", ("keep", None)),
        ("on", "room-1", OPEN, "unknown", ("unknown", "standing_unknown")),
        ("on", None, None, "not_internal", ("withhold", "not_internal")),
        ("off", "room-1", replace(CONTAINED, source="facts"), "not_internal", ("keep", None)),
    ],
)
async def test_a_fire_gets_the_github_answer_of_its_destination_and_owner(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    destination: str | None,
    fact: ChannelAudience | None,
    owner: str,
    answer: tuple[str, str | None],
) -> None:
    """The room rule on the routine and watch path (`routine_place`): the owner's standing is
    its own input, so a fire held with `client=False` is still judged on its owner."""

    async def read_fact(_session: object, **_kw: object) -> ChannelAudience | None:
        return fact

    async def read_mode(_session: object, _place: object, **_kw: object) -> str:
        return mode

    async def read_owner(_session: object, **kw: object) -> str:
        assert kw["user_id"] == "user-1"
        return owner

    async def read_standing(_session: object, **_kw: object) -> RequesterOrg:
        return RequesterOrg.HOST if owner == "internal" else RequesterOrg.OUTSIDER

    from daimon.core import outside_place

    monkeypatch.setattr(routine_hold, "settled_audience", read_fact)
    monkeypatch.setattr(outside_place, "audience_mode", read_mode)
    monkeypatch.setattr(outside_place, "person_standing", read_owner)
    monkeypatch.setattr(routine_hold, "requester_standing", read_standing)
    with structlog.testing.capture_logs() as logs:
        _, github = await routine_hold.routine_place(
            _Session(),  # type: ignore[arg-type]
            _routine(
                destination_kind="channel" if destination else "dm", destination_id=destination
            ),
            platform="discord",
            owner_user_id="user-1",
            agent_name="helper",
        )
    assert (github.answer, github.reason) == answer
    lines = [(e["kind"], e["channel_id"], e["agent"]) for e in logs if "kind" in e]
    assert lines == (
        []
        if answer[0] == "keep"
        else [
            (
                f"github_{'withheld' if answer[0] == 'withhold' else 'unknown'}",
                destination,
                "helper",
            )
        ]
    )


def test_the_stored_hold_round_trips_and_null_is_legacy() -> None:
    held = routine_hold.delivery_hold_value(TurnHold("discord", "room-1", client=False))
    assert held == {"held": True, "channel_id": "room-1", "client": False, "relay": False}
    assert routine_hold.delivery_hold_value(None) == {"held": False}
    stored = routine_hold.stored_delivery_hold(_routine(delivery_hold=held), platform="discord")
    assert stored.recorded and stored.hold == TurnHold("discord", "room-1", client=False)
    assert routine_hold.stored_delivery_hold(
        _routine(delivery_hold={"held": False}), platform="discord"
    ) == routine_hold.StoredHold(recorded=True, hold=None)
    assert not routine_hold.stored_delivery_hold(_routine(), platform="discord").recorded
    unreadable = routine_hold.stored_delivery_hold(
        _routine(delivery_hold={"held": True}), platform="discord"
    )
    assert unreadable == routine_hold.StoredHold(recorded=True, hold=None)


@pytest.mark.parametrize(
    ("mode", "stored", "refuses", "keeps_inside"),
    [
        ("off", {"held": False}, False, False),
        ("shadow", {"held": False}, False, False),
        ("on", None, True, False),  # no stored hold counts as unheld in on
        ("on", {"held": False}, True, False),  # made outside, room now contained
        (
            "on",
            {"held": True, "channel_id": "room-1", "client": False, "relay": False},
            False,
            True,
        ),
    ],
)
async def test_delivery_gate(
    world: _World, mode: str, stored: dict[str, Any] | None, refuses: bool, keeps_inside: bool
) -> None:
    world.mode = mode
    world.facts["room-1"] = CONTAINED
    gate = await routine_hold.delivery_gate(
        _Sessions(),  # type: ignore[arg-type]
        _routine(delivery_hold=stored, destination_kind="channel", destination_id="room-1"),
        platform="discord",
    )
    fact = await gate.audience("room-1", None)
    decision = authorize(
        TenantAccessPolicy(),
        subject=Subject(),
        action=Action.POST,
        place=Place(channel_id="room-1"),
        hold=gate.post_hold,
        audience=fact,
    )
    assert decision.allowed is not refuses
    assert gate.keeps_inside(held_today=False) is keeps_inside


# ── Review fixes: shadow never blocks, and mode `off` adds no read ───────────


class _FailingFacts(_World):
    """A world whose fact read fails while the mode read works."""

    async def _fact(
        self, session: object, *, tenant_id: uuid.UUID, platform: str, channel_id: str, **_: object
    ) -> ChannelAudience:
        self.fact_reads += 1
        raise RuntimeError("registry down")


@pytest.fixture
def failing(monkeypatch: pytest.MonkeyPatch) -> _FailingFacts:
    return _FailingFacts(monkeypatch)


async def test_shadow_logs_a_failed_fact_read_and_posts(failing: _FailingFacts) -> None:
    failing.mode = "shadow"
    gate, send = _guarded(failing)
    with capture_logs() as logs:
        for _ in range(2):
            await gate.guarded_output(send)(content="the secret text")  # type: ignore[call-arg]
    assert send.await_count == 2
    records = [log for log in logs if log["event"] == "audience.shadow"]
    assert [(r["kind"], r["reason"]) for r in records] == [("fact_unreadable", "RuntimeError")] * 2
    assert "secret" not in str(logs)


async def test_on_keeps_a_failed_fact_read_closed_and_a_mode_error_explicit(
    failing: _FailingFacts,
) -> None:
    gate, send = _guarded(failing)
    with pytest.raises(RuntimeError, match="registry down"):
        await gate.guarded_output(send)()
    send.assert_not_awaited()
    failing.mode = RuntimeError("database down")
    gate, send = _guarded(failing)
    with pytest.raises(RuntimeError, match="database down"):
        await gate.guarded_output(send)()
    failing.mode = "shadow"  # a mode that resolved, then a fact that did not, is the shadow case
    failing.mode = RuntimeError("database down")
    gate, send = _guarded(failing)
    with pytest.raises(RuntimeError, match="database down"):
        await gate.guarded_output(send)()


async def test_audience_fact_in_shadow_posts_when_the_fact_cannot_be_read(
    failing: _FailingFacts,
) -> None:
    failing.mode = "shadow"
    args: dict[str, Any] = {
        "tenant_id": TENANT,
        "platform": "discord",
        "channel_id": "room-1",
        "parent_id": None,
        "hold": None,
    }
    with capture_logs() as logs:
        assert await audience_fact(_Sessions(), **args) is None  # type: ignore[arg-type]
    assert [log["kind"] for log in logs if log["event"] == "audience.shadow"] == ["fact_unreadable"]
    failing.mode = "on"
    with pytest.raises(RuntimeError, match="registry down"):
        await audience_fact(_Sessions(), **args)  # type: ignore[arg-type]


@pytest.mark.parametrize("admitted", ["off", "shadow", "on"])
async def test_a_turn_admitted_under_a_mode_reads_no_mode_and_opens_no_session_in_off(
    world: _World, admitted: str
) -> None:
    """The mode comes from the admission snapshot: the latch asks the database nothing for it."""
    world.facts["room-1"] = OPEN
    sessions = _Sessions()
    check = audience_output_check(
        sessions,  # type: ignore[arg-type]
        tenant_id=TENANT,
        platform="discord",
        channel_id="room-1",
        thread_id=None,
        hold=None,
        agent="helper",
        mode=admitted,  # type: ignore[arg-type]
    )
    assert check is not None
    for _ in range(3):
        await check()
    assert world.mode_reads == 0
    assert sessions.opened == (0 if admitted == "off" else 3), "only the fact is read"


async def test_the_mode_is_read_once_per_turn_when_admission_gave_none(world: _World) -> None:
    world.mode = "off"
    gate, send = _guarded(world)
    for _ in range(4):
        await gate.guarded_output(send)()
    assert world.mode_reads == 1


async def test_protection_state_reads_the_mode_and_fact_in_its_own_session(
    world: _World, policy: None
) -> None:
    sessions = _Sessions()
    world.facts["room-1"] = OPEN
    for mode in ("off", "shadow", "on"):
        world.mode = mode
        sessions.opened = 0
        state = await protection_state(
            sessions,  # type: ignore[arg-type]
            tenant_id=TENANT,
            channel_id="room-1",
            audience=PostAudience("discord"),
        )
        assert state is ProtectionState.UNPROTECTED
        assert sessions.opened == 1, f"one session for the policy, the mode and the fact ({mode})"


# ── every reader waits out a republish ───────────────────────────────────────

#: The raw reads of a room's audience, by the module that defines them.
_RAW_READS: dict[str, frozenset[str]] = {
    "daimon.core.channel_audience": frozenset({"channel_has_outsiders"}),
    "daimon.core.stores.audience_facts": frozenset({"read_channel_facts", "read_place_facts"}),
}

#: Every reference to a raw read, and every `settled_audience` call that may judge without
#: waiting (`wait` other than `True`), by `file::function` with its count and why it may.
#: Anything else fails `test_every_audience_read_waits_out_a_republish_or_says_why_not`.
RAW_AUDIENCE_READS: dict[str, tuple[int, str]] = {
    "packages/core/daimon/core/channel_audience.py::settled_audience": (
        2,
        "The one helper: it reads, settles a republish of the server's facts, and reads again.",
    ),
    "packages/core/daimon/core/channel_audience.py::_facts_audience": (
        1,
        "The raw read's own path to the store.",
    ),
    "packages/core/daimon/core/stores/audience_facts.py::read_channel_facts": (
        1,
        "The store's own read of one room, which every read above wraps.",
    ),
    "packages/core/daimon/core/turn/admission.py::_record_shared_channel": (
        1,
        "Admission waits first, in the same function (`wait_for_usable_facts` with the turn's "
        "shared budget, its typing callback and its timing marks).",
    ),
    "packages/core/daimon/core/dm_access.py::private_turn_hold_refusal": (
        1,
        "Reauthorization waits with its turn budget. Approval reads once under its locks "
        "and refuses when source facts are unknown.",
    ),
    "packages/core/daimon/core/turn/admission.py::_tightened_hold": (
        1,
        "`reauthorize` waits first with what is left of the turn's shared budget.",
    ),
    "packages/core/daimon/core/signed_room.py::_room_in_one_snapshot": (
        1,
        "Facts and the admin's mark in one repeatable-read snapshot, which cannot see a publish "
        "that lands during it: `_place_room` settles the facts in its own session, then takes "
        "a new snapshot.",
    ),
    "packages/adapters/discord/daimon/adapters/discord/away_reaction.py::AwayReactionCog._react": (
        1,
        "Only whether to add the away emoji, on every message: unknown facts add none, and "
        "nothing is refused or held.",
    ),
    "packages/core/daimon/core/turn/output.py::audience_output_check.check": (
        1,
        "Waits unless the turn is held to this room, where any fact lets the answer through.",
    ),
    "packages/core/daimon/core/memory_view.py::held_place": (
        1,
        "Every caller's transaction already holds the asker's principal write, which a wait "
        "would commit: judged at once, unknown held, as before.",
    ),
}


#: The one helper a deciding path reads through, by the module that defines it.
_SETTLED: dict[str, frozenset[str]] = {
    "daimon.core.channel_audience": frozenset({"settled_audience"})
}


def _raw_reads_in(module: str, source: str) -> dict[str, int]:
    """Function (`Class.method`, `outer.inner`) to the number of raw audience reads in it.

    A raw read is any reference to a function of `_RAW_READS`, called or passed on, and any
    use of `settled_audience` other than a direct call with `wait=True`: a call with another
    `wait`, or the helper passed on, where its `wait` cannot be seen. Both are found however
    they were imported (`from ... import x as y`, a module alias, a dotted module path)."""
    import ast

    tables = (_RAW_READS, _SETTLED)
    local: list[set[str]] = [set(table.get(module, frozenset())) for table in tables]
    modules: dict[str, str] = {}  # local name or dotted path -> defining module
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            for alias in node.names:
                bound = alias.asname or alias.name
                for names, table in zip(local, tables, strict=True):
                    if alias.name in table.get(node.module, frozenset()):
                        names.add(bound)
                if any(f"{node.module}.{alias.name}" in table for table in tables):
                    modules[bound] = f"{node.module}.{alias.name}"
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if any(alias.name in table for table in tables):
                    modules[alias.asname or alias.name] = alias.name

    def dotted(node: ast.expr) -> str | None:
        if isinstance(node, ast.Name):
            return node.id
        if isinstance(node, ast.Attribute):
            head = dotted(node.value)
            return None if head is None else f"{head}.{node.attr}"
        return None

    def refers(node: ast.AST, which: int) -> bool:
        """Whether `node` names a function of `tables[which]`."""
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            return node.id in local[which]
        if isinstance(node, ast.Attribute):
            owner = dotted(node.value)
            defining = modules.get(owner or "", owner)
            return node.attr in tables[which].get(defining or "", frozenset())
        return False

    found: dict[str, int] = {}

    def count(scope: tuple[str, ...]) -> None:
        key = ".".join(scope) or "<module>"
        found[key] = found.get(key, 0) + 1

    def visit(node: ast.AST, scope: tuple[str, ...]) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            scope = (*scope, node.name)
        elif isinstance(node, ast.Call) and refers(node.func, 1):
            wait = next((k.value for k in node.keywords if k.arg == "wait"), None)
            if not (isinstance(wait, ast.Constant) and wait.value is True):
                count(scope)
            for argument in (*node.args, *(k.value for k in node.keywords)):
                visit(argument, scope)
            return
        elif refers(node, 0) or refers(node, 1):
            count(scope)
            return  # `module.read` is one reference, not two
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    visit(tree, ())
    return found


def _raw_audience_reads() -> dict[str, int]:
    """`file::function` to its count of raw audience reads, across the shipped code."""
    from pathlib import Path

    root = Path(__file__).resolve().parents[3]
    sources = [
        *root.glob("packages/core/daimon/**/*.py"),
        *root.glob("packages/adapters/*/daimon/**/*.py"),
        *root.glob("apps/*/**/*.py"),
    ]
    found: dict[str, int] = {}
    words = {"settled_audience", *(n for group in _RAW_READS.values() for n in group)}
    for path in sources:
        if "tests" in path.parts:
            continue
        text = path.read_text(encoding="utf-8")
        if not any(word in text for word in words):
            continue  # parsing only the files that name a read keeps this fast
        relative = path.relative_to(root)
        parts = relative.with_suffix("").parts
        module = ".".join(parts[parts.index("daimon") :]) if "daimon" in parts else str(path)
        for function, count in _raw_reads_in(module, text).items():
            found[f"{relative.as_posix()}::{function}"] = count
    return found


def _unexplained(found: dict[str, int]) -> list[str]:
    """Each raw read that the allow-list does not explain, and each stale entry."""
    listed = {key: count for key, (count, _) in RAW_AUDIENCE_READS.items()}
    return [
        f"{key}: {found.get(key, 0)} raw reads, {listed.get(key, 0)} listed"
        for key in sorted(found.keys() | listed.keys())
        if found.get(key, 0) != listed.get(key, 0)
    ]


def test_every_audience_read_waits_out_a_republish_or_says_why_not() -> None:
    """A path that decides on a room's audience reads it with `settled_audience` and lets it
    wait, so the second or two while the server's facts are republished is not read as
    contained; any other read is listed, counted, with its reason."""
    problems = _unexplained(_raw_audience_reads())
    assert not problems, f"use settled_audience(wait=True), or list why not: {problems}"
    assert all(len(reason.split()) >= 6 for _, reason in RAW_AUDIENCE_READS.values())


def test_the_reader_scan_catches_aliases_module_paths_values_and_a_second_read() -> None:
    sneaky = """
import daimon.core.channel_audience
import daimon.core.stores.audience_facts
from daimon.core import channel_audience as ca
from daimon.core.channel_audience import channel_has_outsiders as peek, settled_audience
from daimon.core.channel_audience import settled_audience as settle

async def aliased(s): return await peek(s)
async def through_module(s): return await ca.channel_has_outsiders(s)
async def dotted(s): return await daimon.core.stores.audience_facts.read_place_facts(s)
async def passed_on(s, run):
    return await run(ca.channel_has_outsiders, s)
async def no_wait(s, flag): return await settled_audience(s, wait=flag)
async def fine(s): return await settled_audience(s, wait=True)
async def aliased_no_wait(s): return await settle(s, wait=False)
async def aliased_fine(s): return await settle(s, wait=True)
async def module_no_wait(s): return await ca.settled_audience(s, wait=False)
async def dotted_no_wait(s): return await daimon.core.channel_audience.settled_audience(s)
async def helper_passed_on(s, run): return await run(settle, s)
async def raw_inside_a_fine_call(s): return await settle(peek, wait=True)
class Cog:
    async def method(self, s):
        async def inner(): return await peek(s)
        return await inner()
"""
    assert _raw_reads_in("daimon.adapters.sneaky", sneaky) == {
        "aliased": 1,
        "through_module": 1,
        "dotted": 1,
        "passed_on": 1,
        "no_wait": 1,
        "aliased_no_wait": 1,
        "module_no_wait": 1,
        "dotted_no_wait": 1,
        "helper_passed_on": 1,
        "raw_inside_a_fine_call": 1,
        "Cog.method.inner": 1,
    }
    found = _raw_audience_reads()
    key = "packages/core/daimon/core/turn/admission.py::_record_shared_channel"
    assert not _unexplained(found)
    assert _unexplained({**found, key: found[key] + 1}), "a second read in a listed function"
    assert _unexplained({**found, "packages/x.py::new_reader": 1}), "a new reader"


def test_admission_reads_the_mode_from_its_snapshot_and_the_turn_asks_for_it() -> None:
    from daimon.core.features.resolver import ResolvedFeature
    from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot
    from daimon.core.turn.admission import (
        _TURN_FEATURE_KEYS,  # pyright: ignore[reportPrivateUsage]
        Admission,
    )

    assert "audience_hold" in _TURN_FEATURE_KEYS
    place = FeaturePlace.of(TENANT, "discord", "room-1", None)

    def mode_of(snapshot: FeatureSnapshot | None) -> Any:
        return Admission.audience_mode.fget(
            SimpleNamespace(
                resolved=lambda key: (  # type: ignore[union-attr,arg-type]
                    snapshot.features.get(key) if snapshot is not None else None
                )
            )
        )

    for value in ("on", "shadow", "off"):
        snap = FeatureSnapshot(
            place, 1, {"audience_hold": ResolvedFeature("audience_hold", value, "workspace")}
        )
        assert mode_of(snap) == value
    assert mode_of(None) is None, "a hand-built admission reads the mode at the first output"
