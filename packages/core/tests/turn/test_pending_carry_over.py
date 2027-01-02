"""`turn.run`: a replacement's framing waits in the database until its first send."""

from __future__ import annotations

import contextlib
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from anthropic.types.beta import BetaManagedAgentsSystemContentBlockParam
from daimon.core.pending_carry_over_sweep import sweep_stale_pending_carry_overs
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores.agent_rekey import rekey_agent
from daimon.core.stores.pending_carry_overs import (
    delete_pending_carry_over,
    get_pending_carry_over,
    record_pending_carry_over,
)
from daimon.core.turn import run as run_module
from daimon.core.turn.agent_notices import loadable_skills_notice
from daimon.core.turn.driver import SEND_ATTEMPTED, SEND_CLAIM
from daimon.core.turn.prepare import CONTINUED, ContinuityOutcome
from daimon.core.turn.state import TurnState
from daimon.core.turn_hold import TurnHold
from daimon.core.who_answers import NO_HOLD, HoldRecord
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.turn_fakes import (
    FakeAnthropic,
    YieldEvent,
    run_turn_on_leg,
)
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import make_end_turn, make_status_idle

SYSTEM: tuple[BetaManagedAgentsSystemContentBlockParam, ...] = (
    {"type": "text", "text": "You took over this conversation."},
)
_SNAPSHOT: dict[str, Any] = {
    **dict.fromkeys(("ma_agent_id", "model_id", "system_sha256", "skills_sha256"), "x"),
    **dict.fromkeys(("environment_id", "tools_sha256", "mcp_servers_sha256", "agent_name"), "x"),
    **dict.fromkeys(("repo_url", "repo_branch", "memory_store_id", "vault_id", "env_sha256")),
    "agent_version": 1,
}
_MEMBER = TurnHold("discord", "room", False)
_CLIENT = TurnHold("discord", "room", True)
REPLACED = ContinuityOutcome(
    state="replaced", user_prefix="EARLIER CONVERSATION\n\n", system_blocks=SYSTEM
)


@dataclass(frozen=True)
class _Prepared:
    """The fields `run_prepared_turn` reads, as a dataclass so the framing can be put back."""

    admission: Any
    continuity: ContinuityOutcome
    ma_session_id: str = "sess_new"
    model_input: None = None
    watermark: str | None = None
    reused: bool = True
    mapping_id: uuid.UUID | None = None
    snapshot: SessionSnapshot | None = None
    space_binding: str | None = None
    _finalize: None = None


async def _turn(
    monkeypatch: pytest.MonkeyPatch,
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    continuity: ContinuityOutcome,
    origin: str,
    sends: bool,
    session_id: str = "sess_new",
    fails_after_send: bool = False,
    reused: bool = True,
    snapshot: SessionSnapshot | None = None,
    profile: str | None = None,
    agent_id: str = "agt",
    space_binding: str | None = None,
    hold: TurnHold | None = None,
) -> ContinuityOutcome:
    """Run one turn; return the continuity the driver was handed."""
    handed: list[ContinuityOutcome] = []

    async def unchanged(*_a: Any, user_message: str, **_k: Any) -> tuple[str, None]:
        return user_message, None

    async def no_notices(
        *_a: Any, user_message: str, reseed_user_message: Any, **_k: Any
    ) -> tuple[str, Any, list[str]]:
        return user_message, reseed_user_message, []

    async def no_queue(*_a: Any, **_k: Any) -> None:
        return None

    async def driver(_deps: Any, prepared: Any, **_k: Any) -> Any:
        handed.append(prepared.continuity)
        if not sends:
            raise RuntimeError("provider unreachable")
        if (claim := SEND_CLAIM.get()) is not None:
            await claim.take()
        mark = SEND_ATTEMPTED.get()
        assert mark is not None, "the turn runs with a send mark"
        mark.append(True)
        if fails_after_send:
            raise RuntimeError("stream lost")
        return run_module.RunOutcome(
            state=TurnState(content=[]),
            ma_session_id=prepared.ma_session_id,
            mapping_id=None,
            recovered=False,
            continuity=prepared.continuity,
        )

    def _finish(**_k: Any) -> None:
        return None

    monkeypatch.setattr(run_module, "_with_handoff_summary", unchanged)
    monkeypatch.setattr(run_module, "_with_agent_notices", no_notices)
    monkeypatch.setattr(run_module, "_queue_agent_notices", no_queue)
    monkeypatch.setattr(run_module, "run_prepared_turn_impl", driver)
    observation = SimpleNamespace(
        activate=contextlib.nullcontext,
        finish=_finish,
        session_id=None,
        model_by_session={},
    )
    prepared = _Prepared(
        admission=SimpleNamespace(
            observation=observation,
            account_id=account_id,
            agent=SimpleNamespace(id=agent_id, name="daimon"),
            backend_footer_profile=None,
            shared_owner=None,
            hold=hold,
            features=None,
            backend_revision=(
                None
                if profile is None
                else SimpleNamespace(backend="openai", profile=profile, model="test")
            ),
        ),
        continuity=continuity,
        ma_session_id=session_id,
        reused=reused,
        snapshot=snapshot,
        space_binding=space_binding,
    )
    deps = SimpleNamespace(
        sessionmaker=sessions,
        running_turns=SimpleNamespace(track=contextlib.nullcontext),
        backend_selection_enabled=False,
    )
    with contextlib.suppress(RuntimeError):
        await run_module.run_prepared_turn(
            deps,  # pyright: ignore[reportArgumentType]
            prepared,  # pyright: ignore[reportArgumentType]
            tenant_id=tenant_id,
            platform="discord",
            thread_id="T",
            external_user_id="42",
            user_message="hi",
            lifecycle=None,  # pyright: ignore[reportArgumentType]
            cancel=None,  # pyright: ignore[reportArgumentType]
            reseed_user_message=None,  # pyright: ignore[reportArgumentType]
            recovery_lifecycle=None,  # pyright: ignore[reportArgumentType]
            origin=origin,  # pyright: ignore[reportArgumentType]
        )
    (continuity_handed,) = handed
    return continuity_handed


@pytest.mark.parametrize("origin", ["chat", "routine"])
async def test_a_retry_after_an_unsent_first_message_gets_the_original_framing(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    origin: str,
) -> None:
    """The retry reuses the session and prepares no framing; the kept one is sent as it was."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant) if origin == "chat" else None
    common: dict[str, Any] = {
        "tenant_id": tenant.id,
        "account_id": account.id if account is not None else None,
        "origin": origin,
    }

    first = await _turn(monkeypatch, db_session_factory, continuity=REPLACED, sends=False, **common)
    assert first.user_prefix == REPLACED.user_prefix, "the first try carries the framing"
    async with db_session_factory() as db:
        kept = await get_pending_carry_over(db, tenant_id=tenant.id, session_id="sess_new")
    assert kept is not None, "an unsent framing is kept"

    retry = await _turn(monkeypatch, db_session_factory, continuity=CONTINUED, sends=True, **common)
    assert retry.user_prefix == REPLACED.user_prefix, "the retry opens with the original framing"
    assert retry.system_blocks == SYSTEM, "and keeps its system blocks"
    async with db_session_factory() as db:
        gone = await get_pending_carry_over(db, tenant_id=tenant.id, session_id="sess_new")
    assert gone is None, "a sent framing is dropped"

    later = await _turn(monkeypatch, db_session_factory, continuity=CONTINUED, sends=True, **common)
    assert later == CONTINUED, "the turn after that is an ordinary one"


async def test_a_new_sessions_skill_notice_reaches_it_exactly_once(
    monkeypatch: pytest.MonkeyPatch, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A new session with loadable skills keeps its notice for its own first send, so a
    retry after an unsent first try still tells it, and nothing after that repeats it."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    common: dict[str, Any] = {"tenant_id": tenant.id, "account_id": account.id, "origin": "chat"}
    notice = replace(CONTINUED, user_prefix="<daimon_notices>skills</daimon_notices>")
    loads = SessionSnapshot.model_validate(
        {**_SNAPSHOT, "loadable_skills": [["skill_a", "latest"]]}
    )
    first = await _turn(
        monkeypatch,
        db_session_factory,
        continuity=notice,
        sends=False,
        reused=False,
        snapshot=loads,
        **common,
    )
    assert first.user_prefix == notice.user_prefix, "the creating turn carries it"
    retry = await _turn(monkeypatch, db_session_factory, continuity=CONTINUED, sends=True, **common)
    assert retry.user_prefix == notice.user_prefix, "an unsent notice reaches the retry"
    later = await _turn(monkeypatch, db_session_factory, continuity=CONTINUED, sends=True, **common)
    assert later == CONTINUED, "and never again"
    plain = SessionSnapshot.model_validate(_SNAPSHOT)
    await _turn(
        monkeypatch,
        db_session_factory,
        continuity=notice,
        sends=False,
        reused=False,
        snapshot=plain,
        session_id="sess_plain",
        **common,
    )
    async with db_session_factory() as db:
        kept = await get_pending_carry_over(db, tenant_id=tenant.id, session_id="sess_plain")
    assert kept is None, "a new session with nothing to load keeps nothing, as before"


async def test_an_unsent_new_session_replaced_hands_on_one_skill_notice(
    monkeypatch: pytest.MonkeyPatch, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A Dynamic session replaced before its first send: the replacement's first message
    carries its own skill notice once, and the earlier session's gives way to it."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    common: dict[str, Any] = {"tenant_id": tenant.id, "account_id": account.id, "origin": "chat"}
    old, new = (loadable_skills_notice([(n, "")]) for n in ("a", "b"))
    loads = SessionSnapshot.model_validate(
        {**_SNAPSHOT, "loadable_skills": [["skill_a", "latest"]]}
    )
    await _turn(
        monkeypatch,
        db_session_factory,
        continuity=replace(CONTINUED, user_prefix=old),
        sends=False,
        reused=False,
        snapshot=loads,
        session_id="sess_a",
        **common,
    )
    swap = ContinuityOutcome(
        state="replaced", user_prefix=f"EARLIER\n\n{new}", predecessor_session_id="sess_a"
    )
    handed = await _turn(
        monkeypatch,
        db_session_factory,
        continuity=swap,
        sends=True,
        reused=False,
        snapshot=loads,
        session_id="sess_b",
        **common,
    )
    assert handed.user_prefix == swap.user_prefix, f"one notice, the new one: {handed!r}"


async def test_a_framing_older_than_a_week_is_swept(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A session abandoned before its first send leaves a row the sweep drops."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        await record_pending_carry_over(
            db,
            tenant_id=tenant.id,
            session_id="sess_old",
            account_id=None,
            user_prefix="EARLIER",
            system_blocks=SYSTEM,
        )
    now = datetime.now(UTC)
    assert await sweep_stale_pending_carry_overs(db_session_factory, now=now) == 0, (
        "a fresh row stays"
    )
    swept = await sweep_stale_pending_carry_overs(db_session_factory, now=now + timedelta(days=8))
    assert swept == 1, "a week-old row goes"


async def _kept(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, session_id: str
) -> str | None:
    async with sessions() as db:
        row = await get_pending_carry_over(db, tenant_id=tenant_id, session_id=session_id)
    return None if row is None else row.user_prefix


async def test_a_second_replacement_before_the_first_send_keeps_the_conversation(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """R0 -> R1 (first send fails) -> R2: R2 opens with R0's conversation, R1's row is gone."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    common: dict[str, Any] = {"tenant_id": tenant.id, "account_id": account.id, "origin": "chat"}
    to_r1 = replace(REPLACED, predecessor_session_id="sess_r0")
    await _turn(
        monkeypatch,
        db_session_factory,
        continuity=to_r1,
        sends=False,
        session_id="sess_r1",
        **common,
    )
    assert await _kept(db_session_factory, tenant.id, "sess_r1") == REPLACED.user_prefix

    to_r2 = ContinuityOutcome(
        state="replaced", user_prefix="R1 HAD NOTHING", predecessor_session_id="sess_r1"
    )
    handed = await _turn(
        monkeypatch,
        db_session_factory,
        continuity=to_r2,
        sends=False,
        session_id="sess_r2",
        **common,
    )
    merged = f"{REPLACED.user_prefix}\n\nR1 HAD NOTHING"
    assert handed.user_prefix == merged, "R0's conversation goes ahead of R2's own framing"
    assert handed.system_blocks == SYSTEM, "with R0's system blocks"
    assert await _kept(db_session_factory, tenant.id, "sess_r1") is None, "R1's row is taken over"
    assert await _kept(db_session_factory, tenant.id, "sess_r2") == merged, "and kept under R2"

    retry = await _turn(
        monkeypatch,
        db_session_factory,
        continuity=CONTINUED,
        sends=True,
        session_id="sess_r2",
        **common,
    )
    assert retry.user_prefix == merged, "R2's retry still carries R0's conversation"
    assert await _kept(db_session_factory, tenant.id, "sess_r2") is None, "sent, so dropped"


async def test_a_hold_change_discards_an_unsent_predecessors_framing(
    monkeypatch: pytest.MonkeyPatch, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The row the first turn itself kept names its hold: the same one takes it over, another
    drops it."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    common: dict[str, Any] = {
        "tenant_id": tenant.id, "account_id": account.id, "origin": "chat", "sends": False
    }  # fmt: skip
    for after, text in ((_MEMBER, REPLACED.user_prefix), (_CLIENT, "")):
        kind = "same" if after is _MEMBER else "other"
        await _turn(
            monkeypatch, db_session_factory, continuity=REPLACED, session_id=kind, hold=_MEMBER,
            **common,
        )  # fmt: skip
        assert await _kept(db_session_factory, tenant.id, kind) == REPLACED.user_prefix
        handed = await _turn(
            monkeypatch,
            db_session_factory,
            continuity=ContinuityOutcome(state="replaced", predecessor_session_id=kind),
            session_id=f"{kind}-next",
            hold=after,
            **common,
        )
        assert handed.user_prefix == text, kind
        assert await _kept(db_session_factory, tenant.id, kind) is None


@pytest.mark.parametrize("profile", [None, "openai.persistent_workspace"])
@pytest.mark.parametrize("reasons", [(), ("agent_identity",), ("budget_channel",)])
async def test_a_responder_change_discards_an_unsent_predecessors_framing(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    profile: str | None,
    reasons: tuple[str, ...],
) -> None:
    """A -> unsent A replacement -> B: neither turn in B receives A's saved text."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    common: dict[str, Any] = {"tenant_id": tenant.id, "account_id": account.id, "origin": "chat"}
    await _turn(
        monkeypatch,
        db_session_factory,
        continuity=replace(REPLACED, predecessor_session_id="sess_a0"),
        sends=False,
        session_id="sess_a1",
        profile=profile,
        **common,
    )
    assert await _kept(db_session_factory, tenant.id, "sess_a1") == REPLACED.user_prefix

    into_b = ContinuityOutcome(state="replaced", applied=reasons, predecessor_session_id="sess_a1")
    handed = await _turn(
        monkeypatch,
        db_session_factory,
        continuity=into_b,
        sends=False,
        session_id="sess_b",
        agent_id="other-agent",
        profile=profile,
        **common,
    )
    assert handed.user_prefix == "" and handed.system_blocks == ()
    assert await _kept(db_session_factory, tenant.id, "sess_a1") is None
    assert await _kept(db_session_factory, tenant.id, "sess_b") is None
    retry = await _turn(
        monkeypatch,
        db_session_factory,
        continuity=CONTINUED,
        sends=True,
        session_id="sess_b",
        profile=profile,
        **common,
    )
    assert retry == CONTINUED


@pytest.mark.parametrize(
    ("recorded_agent", "source_space", "source_hold", "now_space", "now_hold", "carries"),
    [
        (None, None, NO_HOLD, None, None, False),
        ("other-agent", None, NO_HOLD, None, None, False),
        ("agt", None, NO_HOLD, None, None, True),
        ("agt", "north", NO_HOLD, None, None, True),
        ("agt", "north", NO_HOLD, "south", None, False),
        ("agt", None, "discord:room:member", None, _MEMBER, True),
        ("agt", None, "discord:room:member", None, _CLIENT, False),
        ("agt", None, "discord:room:client", None, _MEMBER, False),
        ("agt", None, NO_HOLD, None, _MEMBER, False),
        ("agt", None, "discord:room:member", None, None, False),
        ("agt", None, None, None, None, False),
    ],
)
async def test_pending_predecessor_uses_its_own_recorded_origin(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    recorded_agent: str | None,
    source_space: str | None,
    source_hold: HoldRecord | None,
    now_space: str | None,
    now_hold: TurnHold | None,
    carries: bool,
) -> None:
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        await record_pending_carry_over(
            db,
            tenant_id=tenant.id,
            session_id="predecessor",
            account_id=None,
            agent_id=recorded_agent,
            space_binding=source_space,
            credential_hold=source_hold,
            user_prefix="PRIVATE FRAMING",
            system_blocks=SYSTEM,
        )
    handed = await _turn(
        monkeypatch,
        db_session_factory,
        tenant_id=tenant.id,
        account_id=None,
        origin="routine",
        continuity=ContinuityOutcome(state="replaced", predecessor_session_id="predecessor"),
        sends=False,
        space_binding=now_space,
        hold=now_hold,
    )
    assert ("PRIVATE FRAMING" in handed.user_prefix) is carries
    assert bool(handed.system_blocks) is carries
    # Refusing a predecessor's pending row does not change this turn's carry decision.
    assert not handed.clean_start
    assert await _kept(db_session_factory, tenant.id, "predecessor") is None


async def test_rekeyed_responder_keeps_its_unsent_framing(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        await record_pending_carry_over(
            db,
            tenant_id=tenant.id,
            session_id="predecessor",
            account_id=None,
            agent_id="before",
            space_binding="north",
            credential_hold=NO_HOLD,
            user_prefix="PRIVATE FRAMING",
            system_blocks=SYSTEM,
        )
    async with db_session_factory.begin() as db:
        await rekey_agent(db, tenant_id=tenant.id, old_id="before", new_id="after")
    handed = await _turn(
        monkeypatch,
        db_session_factory,
        tenant_id=tenant.id,
        account_id=None,
        origin="routine",
        continuity=ContinuityOutcome(state="replaced", predecessor_session_id="predecessor"),
        sends=False,
        agent_id="after",
        space_binding="north",
    )
    assert "PRIVATE FRAMING" in handed.user_prefix
    assert handed.system_blocks == SYSTEM
    assert not handed.clean_start
    assert await _kept(db_session_factory, tenant.id, "predecessor") is None


async def test_unstamped_predecessor_does_not_replace_this_turns_valid_carry(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        await record_pending_carry_over(
            db,
            tenant_id=tenant.id,
            session_id="predecessor",
            account_id=None,
            agent_id=None,
            space_binding=None,
            user_prefix="OLD PRIVATE FRAMING",
            system_blocks=SYSTEM,
        )
    handed = await _turn(
        monkeypatch,
        db_session_factory,
        tenant_id=tenant.id,
        account_id=None,
        origin="routine",
        continuity=ContinuityOutcome(
            state="replaced",
            predecessor_session_id="predecessor",
            user_prefix="VALID CARRY",
            has_previous_session=True,
        ),
        sends=False,
    )
    assert "VALID CARRY" in handed.user_prefix
    assert "OLD PRIVATE FRAMING" not in handed.user_prefix
    assert handed.has_previous_session
    assert not handed.clean_start


async def test_a_sessions_own_unstamped_skill_notice_is_still_sent(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        await record_pending_carry_over(
            db,
            tenant_id=tenant.id,
            session_id="same-session",
            account_id=None,
            user_prefix="SKILLS NOTICE",
            system_blocks=(),
        )
    handed = await _turn(
        monkeypatch,
        db_session_factory,
        tenant_id=tenant.id,
        account_id=None,
        origin="routine",
        continuity=CONTINUED,
        session_id="same-session",
        sends=True,
    )
    assert handed.user_prefix == "SKILLS NOTICE"
    assert not handed.clean_start


async def test_a_kept_framing_goes_ahead_of_a_retrys_own_prefix(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A retry with a notice of its own still opens with the kept framing."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    common: dict[str, Any] = {"tenant_id": tenant.id, "account_id": account.id, "origin": "chat"}
    lost = replace(REPLACED, state="replaced_after_loss")
    await _turn(monkeypatch, db_session_factory, continuity=lost, sends=False, **common)
    assert await _kept(db_session_factory, tenant.id, "sess_new") == REPLACED.user_prefix, (
        "a framing after a lost workspace is kept too"
    )

    noticed = ContinuityOutcome(user_prefix="A CONNECTOR IS UNAVAILABLE")
    retry = await _turn(monkeypatch, db_session_factory, continuity=noticed, sends=True, **common)
    assert retry.user_prefix == f"{REPLACED.user_prefix}\n\nA CONNECTOR IS UNAVAILABLE"
    assert retry.system_blocks == SYSTEM, "the kept system blocks come along"
    assert await _kept(db_session_factory, tenant.id, "sess_new") is None


async def test_a_framing_is_dropped_at_the_send_even_when_the_turn_then_fails(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The send claims the framing: a failure after it never sends the framing twice."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
    common: dict[str, Any] = {"tenant_id": tenant.id, "account_id": account.id, "origin": "chat"}
    await _turn(
        monkeypatch,
        db_session_factory,
        continuity=REPLACED,
        sends=True,
        fails_after_send=True,
        **common,
    )
    assert await _kept(db_session_factory, tenant.id, "sess_new") is None, "claimed at the send"
    later = await _turn(monkeypatch, db_session_factory, continuity=CONTINUED, sends=True, **common)
    assert later == CONTINUED, "the next turn carries no second framing"


class _BrokenSessionmaker:
    """A sessionmaker whose transactions cannot open, as when the database is down."""

    def begin(self) -> Any:
        raise OperationalError("DELETE", {}, Exception("connection lost"))


@dataclass
class _Send:
    """What one `run_turn` did: the row as `io.send` was entered, and what it sent."""

    kept_at_send: list[str | None]
    sent: list[list[dict[str, Any]]]
    marked: list[bool]
    failure: BaseException | None


async def _real_send(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    claim_sessions: Any = None,
    before_send: Any = None,
) -> _Send:
    """Drive the real `run_turn` with a fake provider and the real claim, as `run.py` wires it."""
    fake = FakeAnthropic()
    fake.beta.sessions.events.stream_scripts = [
        [YieldEvent(make_status_idle(event_id="idle", stop_reason=make_end_turn()))]
    ]
    kept_at_send: list[str | None] = []
    events = fake.beta.sessions.events
    deliver = events.send

    async def spy(session_id: str, *, events: list[dict[str, Any]]) -> Any:
        kept_at_send.append(await _kept(sessions, tenant_id, "sess_new"))
        return await deliver(session_id, events=events)

    events.send = spy  # pyright: ignore[reportAttributeAccessIssue]
    claim = run_module._claim_carry_over(  # pyright: ignore[reportPrivateUsage]
        SimpleNamespace(sessionmaker=claim_sessions or sessions),  # pyright: ignore[reportArgumentType]
        "sess_new",
        REPLACED.user_prefix,
        tenant_id=tenant_id,
    )
    marked: list[bool] = []
    claiming = SEND_CLAIM.set(claim)
    marking = SEND_ATTEMPTED.set(marked)
    failure: BaseException | None = None
    try:
        await run_turn_on_leg(
            fake,
            session_id="sess_new",
            user_message=f"{REPLACED.user_prefix}hi",
            system_blocks=SYSTEM,
            before_send=before_send,
        )
    except Exception as error:
        failure = error
    finally:
        SEND_ATTEMPTED.reset(marking)
        SEND_CLAIM.reset(claiming)
    return _Send(kept_at_send, [sent for _, sent in events.sent_events], marked, failure)


async def _keep_framing(
    sessions: async_sessionmaker[AsyncSession],
) -> uuid.UUID:
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        await record_pending_carry_over(
            db,
            tenant_id=tenant.id,
            session_id="sess_new",
            account_id=None,
            user_prefix=REPLACED.user_prefix,
            system_blocks=SYSTEM,
        )
    return tenant.id


async def test_the_real_driver_claims_the_framing_before_it_sends(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The row is gone when `io.send` is entered, so a crash after it cannot send it twice."""
    tenant_id = await _keep_framing(db_session_factory)
    turn = await _real_send(db_session_factory, tenant_id)
    assert turn.failure is None, f"the turn should complete: {turn.failure!r}"
    assert turn.kept_at_send == [None], "the framing is claimed before the message is handed over"
    (batch,) = turn.sent
    assert [event["type"] for event in batch] == ["user.message", "system.message"], (
        "the claiming send carries its framing"
    )


async def test_a_refused_send_keeps_the_framing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The claim comes after the caller's last checks: a refusal leaves the row for the retry."""
    tenant_id = await _keep_framing(db_session_factory)

    async def refuse() -> None:
        raise PermissionError("send is denied")

    turn = await _real_send(db_session_factory, tenant_id, before_send=refuse)
    assert isinstance(turn.failure, PermissionError), "the refusal fails the turn"
    assert not turn.sent, "nothing was sent"
    assert await _kept(db_session_factory, tenant_id, "sess_new") == REPLACED.user_prefix, (
        "a refused send keeps the framing"
    )


async def test_a_claim_that_cannot_reach_the_database_fails_the_turn_unsent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """If the claim cannot be made the message is not sent, and the framing stays kept."""
    tenant_id = await _keep_framing(db_session_factory)
    turn = await _real_send(db_session_factory, tenant_id, claim_sessions=_BrokenSessionmaker())
    assert isinstance(turn.failure, OperationalError), f"the turn fails: {turn.failure!r}"
    assert not turn.sent, "nothing was sent"
    assert not turn.marked, "the turn is not marked as having sent"
    assert await _kept(db_session_factory, tenant_id, "sess_new") == REPLACED.user_prefix, (
        "the framing is kept for the retry"
    )


async def test_a_send_that_finds_the_framing_already_claimed_goes_without_it(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A second turn that loaded the same row sends neither its prefix nor its system blocks."""
    tenant_id = await _keep_framing(db_session_factory)
    async with db_session_factory.begin() as db:
        await delete_pending_carry_over(db, tenant_id=tenant_id, session_id="sess_new")
    turn = await _real_send(db_session_factory, tenant_id)
    assert turn.failure is None, f"the turn should complete: {turn.failure!r}"
    (batch,) = turn.sent
    assert [event["type"] for event in batch] == ["user.message"], "no system framing again"
    assert batch[0]["content"][-1]["text"] == "hi", "and no framing in the user text"
