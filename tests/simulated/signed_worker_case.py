"""Explicitly launched offline gateway cases with their own database schema."""

from __future__ import annotations

import asyncio
import json
import threading
from collections import defaultdict
from datetime import timedelta
from functools import partial
from secrets import randbits
from types import SimpleNamespace

import aiohttp
import discord
import pytest
from daimon.adapters.discord import audience_sync, runtime, signed_proof
from daimon.adapters.discord import bot as discord_bot
from daimon.adapters.discord import signed_worker as worker
from daimon.adapters.discord.__main__ import start_when_leased
from daimon.adapters.discord.member_sync import member_states
from daimon.adapters.discord.signed_events import (
    GatewayState,
    SignedObservationHandle,
    signed_hook_current,
)
from daimon.core.skills import rate_limit
from daimon.core.stores.access_policy import load_access_policy, set_access_policy
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.workspace_members import replace_members
from daimon.core.turn.openai_late_usage import LATE_USAGE
from daimon.testing.db import require_owned_sessionmaker
from daimon.testing.discord_builders import discord_runtime
from daimon.testing.sim.discord import HOST, DiscordAPI
from daimon.testing.sim.script import Turn
from discord.gateway import DiscordWebSocket, KeepAliveHandler
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import async_sessionmaker

from packages.adapters.discord.tests.signed_support import (
    HANG_S,
    SCRIPT_HANG_S,
    ActiveHandle,
    Clock,
    ObservedWorker,
    PrimaryClock,
    ProbeDeath,
    WorkerSteps,
    private_gateway_key,
    wait_thread,
)

from .discord import (
    BOT,
    CHANNEL,
    GUILD,
    PERSON,
    Discord,
    _Bot,
    _user,
    answer_of,
)
from .world import world

CATEGORY = 4102
ROLE = "4110"
VIEW_HISTORY = (1 << 10) | (1 << 16)
HELLO = '{"op":10,"d":{"heartbeat_interval":45000}}'
# Each active mode freezes the worker at one phase; the two discard modes are the
# ordinary baselines for the plain script and the one with a replacement scan.
DISCARD = {"discard", "replacement_discard"}
PHASE = {"recoverable": "classification", "fatal": "classification", "permanent": "classification"}
RENEWAL = {"checkout", "submission", "cleanup"}
REPLACEMENT = {"replacement_discard", "validation", "comparison"}
RECOVERABLE = {"recoverable", "validation", "comparison", *RENEWAL}
HOLDS_CHECKOUT = {"checkout", "submission", "cleanup", "comparison"}


def _role(role_id: str, permissions: int, position: int = 0):
    return {
        "id": role_id,
        "name": "example",
        "permissions": str(permissions),
        "position": position,
        "color": 0,
        "hoist": False,
        "managed": False,
        "mentionable": False,
    }


def _member(user_id: int):
    return {
        "user": _user(user_id, bot=user_id == BOT),
        "roles": [ROLE] if user_id == PERSON else [],
        "joined_at": "2026-11-01T00:00:00+00:00",
        "deaf": False,
        "mute": False,
        "flags": 0,
    }


class _Rest(DiscordAPI):
    def _guild(self):
        return {
            **super()._guild(),
            "features": [],
            "nsfw_level": 0,
            "roles": [_role(str(GUILD), VIEW_HISTORY), _role(ROLE, VIEW_HISTORY, 1)],
        }

    def _member(self, request, match):
        return self._json(_member(int(match[1])))

    def _members(self, request, match):
        assert request.url.params.get("after", "0") == "0", "the whole roster fits the first page"
        return self._json([_member(PERSON), _member(BOT)])


class _Discord(Discord):
    def __init__(self, world, lease, owner_key, ownership_lost, observer):
        self.lease = lease
        self.owner_key = owner_key
        self.ownership_lost = ownership_lost
        self.observer = observer
        super().__init__(world)

    def _serve_rest(self):
        self.api = _Rest(guild=GUILD, owner=PERSON)
        self.world.network.fakes[HOST] = self.api
        super()._serve_rest()
        self.api.channels[0].update(parent_id=str(CATEGORY), nsfw=False)
        self.api.channels.append(
            {
                "id": str(CATEGORY),
                "name": "example",
                "type": 4,
                "parent_id": None,
                "position": 0,
                "nsfw": False,
                "permission_overwrites": [],
            }
        )
        threads = self.api.threads
        self.api.threads = lambda: [
            {**thread, "thread_metadata": {"archived": False}} for thread in threads()
        ]

    def _boot(self):
        w = self.world
        self.bot = _Bot(
            runtime=discord_runtime(
                settings=w.settings,
                anthropic=w.anthropic,
                sessionmaker=w.sessions,
                deployment_default=w.deps.deployment_default,
                resolver_cache=w.deps.resolver_cache,
                turn_deps=w.deps,
                gateway_lease=self.lease,
                owner_key=self.owner_key,
                ownership_lost=self.ownership_lost,
                signed_observer=self.observer,
            ),
            intents=discord.Intents(members=True),
            http_client=self.http,
        )
        self.bot._audience_sync._debounce_s = 0.0

    async def _connect(self):
        guild = await super()._connect()
        state = self.bot._connection
        for role_id, permissions, position in [
            (str(GUILD), VIEW_HISTORY, 0),
            (ROLE, VIEW_HISTORY, 1),
        ]:
            guild._add_role(
                discord.Role(guild=guild, state=state, data=_role(role_id, permissions, position))
            )
        guild._add_channel(
            discord.CategoryChannel(guild=guild, state=state, data=self.api.channels[1])
        )
        guild._add_channel(discord.TextChannel(guild=guild, state=state, data=self.api.channels[0]))
        for user_id in (PERSON, BOT):
            guild._add_member(discord.Member(data=_member(user_id), guild=guild, state=state))
        return guild

    async def message(self, socket, message_id, text):
        payload = {
            "id": str(message_id),
            "guild_id": str(GUILD),
            "channel_id": str(CHANNEL),
            "type": 0,
            "content": f"<@{BOT}> {text}",
            "attachments": [],
            "embeds": [],
            "components": [],
            "author": _user(PERSON),
            "mentions": [_user(BOT, bot=True)],
            "mention_roles": [],
            "mention_everyone": False,
            "pinned": False,
            "timestamp": "2026-11-19T12:00:00+00:00",
            "edited_timestamp": None,
            "member": {key: value for key, value in _member(PERSON).items() if key != "user"},
        }
        self.http.history.setdefault(CHANNEL, []).append(json.loads(json.dumps(payload)))
        start = len(self.http.posts)
        await self.dispatch_frame(socket, message_id, "MESSAGE_CREATE", payload)
        assert not self.bot._processing and self.bot.turn_queue.in_flight() == 0, (
            "ordinary message work has released its queue and task claims"
        )
        answer = answer_of(self.texts(start))
        assert not self.bot.errors, "the bot finished the actual message without errors"
        return answer.splitlines()[0]

    async def dispatch_frame(self, socket, sequence, kind, payload):
        start = len(self.bot.tasks)
        await socket.received_message(json.dumps({"op": 0, "t": kind, "s": sequence, "d": payload}))
        async with asyncio.timeout(HANG_S):
            offset = start
            while offset < len(self.bot.tasks):
                pending = self.bot.tasks[offset:]
                offset += len(pending)
                await asyncio.gather(*pending)


class _Transport:
    closed = False
    close_code = None

    async def receive(self, *, timeout):
        return aiohttp.WSMessage(aiohttp.WSMsgType.TEXT, HELLO, "")

    async def send_str(self, data):
        return None

    async def close(self, *, code):
        self.close_code = code
        self.closed = True


def _observe_publication(monkeypatch, bot, observer):
    sync = bot._audience_sync
    reader = sync._reader
    actual_read = reader.read
    actual_publish = sync._publish
    actual_rooms = audience_sync.rooms_from_snapshot
    actual_facts = audience_sync.facts_store.publish_facts
    actual_raw = sync._raw_published
    actual_invalidate = sync._invalidate
    actual_start_writer = sync._start_writer
    records = {}
    results = []

    async def read(G, *, now):
        ticket = observer.take_ready_allocation(G, bot.fixture_tenant)
        task = asyncio.current_task()
        records[task] = {"ticket": ticket}
        try:
            if isinstance(observer, ActiveHandle) and ticket is not None:
                snapshot = await actual_read(G, now=now, on_parsed=observer.on_parsed(ticket))
            else:
                snapshot = await actual_read(G, now=now)
            records[task]["snapshot"] = snapshot
            return snapshot
        except BaseException:
            records.pop(task, None)
            if ticket is not None:
                observer.abandon(ticket)
            raise

    def rooms(snapshot, **kwargs):
        result = actual_rooms(snapshot, **kwargs)
        found = records.get(asyncio.current_task())
        if found is not None and found["snapshot"] is snapshot:
            found["rooms"] = result
        return result

    async def facts(session, **kwargs):
        generation = await actual_facts(session, **kwargs)
        found = records.get(asyncio.current_task())
        if found is not None:
            assert found["rooms"] is kwargs["rooms"], "the publisher writes the observed room map"
            found["generation"] = generation
        return generation

    def raw(tenant, *, wrote, generation, since):
        actual_raw(tenant, wrote=wrote, generation=generation, since=since)
        found = records.get(asyncio.current_task())
        if found is not None:
            assert found["generation"] == generation, (
                "raw publication matches the ordinary generation"
            )
            found["raw"] = wrote

    def invalidate(tenant, **kwargs):
        observer.invalidate(tenant, "commit_uncertain")
        return actual_invalidate(tenant, **kwargs)

    def start_writer(tenant):
        if tenant in sync._unknown_due:
            observer.invalidate(tenant, "retirement")
        return actual_start_writer(tenant)

    actual_retire = audience_sync.facts_store.retire_facts

    async def retire(session, *, tenant_id, **kwargs):
        observer.invalidate(tenant_id, "retirement")
        return await actual_retire(session, tenant_id=tenant_id, **kwargs)

    async def publish(guild, tenant, snapshot, **kwargs):
        task = asyncio.current_task()
        found = records[task]
        ticket = found["ticket"]
        try:
            result = await actual_publish(guild, tenant, snapshot, **kwargs)
            if result:
                assert found["snapshot"] is snapshot, "the publication belongs to the exact scan"
                roles = sync._stored[tenant].roles
                generation, wrote = found["generation"], found["raw"]
                observer.published(
                    tenant, ticket, generation, wrote, roles, found["rooms"], snapshot
                )
                results.append((generation, wrote))
            elif ticket is not None:
                observer.abandon(ticket)
            return result
        except BaseException:
            observer.invalidate(tenant, "commit_uncertain")
            if ticket is not None:
                observer.abandon(ticket)
            raise
        finally:
            records.pop(task, None)

    monkeypatch.setattr(reader, "read", read)
    monkeypatch.setattr(sync, "_publish", publish)
    monkeypatch.setattr(sync, "_raw_published", raw)
    monkeypatch.setattr(sync, "_invalidate", invalidate)
    monkeypatch.setattr(sync, "_start_writer", start_writer)
    monkeypatch.setattr(audience_sync, "rooms_from_snapshot", rooms)
    monkeypatch.setattr(audience_sync.facts_store, "publish_facts", facts)
    monkeypatch.setattr(audience_sync.facts_store, "retire_facts", retire)
    return results


@pytest.mark.parametrize(
    "mode",
    [
        "discard",
        "recoverable",
        "fatal",
        "permanent",
        "checkout",
        "submission",
        "cleanup",
        "replacement_discard",
        "validation",
        "comparison",
    ],
)
async def test_signed_worker_case(
    request,
    mode,
    db_preflight,
    db_schema,
    db_clean,
    db_committing_engine,
    db_nullpool_engine,
    monkeypatch,
):
    if mode == "permanent" and (
        hasattr(request.config, "workerinput") or request.session.testscollected > 1
    ):
        from packages.adapters.discord.tests.test_signed_worker import permanent_case

        summary = await permanent_case()
    else:
        summary = await run_case(
            mode, db_preflight, db_schema, db_committing_engine, db_nullpool_engine, monkeypatch
        )
    print("SIGNED_WORKER_CASE " + json.dumps(summary, sort_keys=True), flush=True)


async def run_case(
    mode, db_preflight, db_schema, db_committing_engine, db_nullpool_engine, monkeypatch
):
    for engine in (db_committing_engine, db_nullpool_engine):
        require_owned_sessionmaker(engine)
    owner_key = randbits(62)
    gateway_key = await private_gateway_key(db_committing_engine, db_schema, monkeypatch)

    async def unpaced(self):
        await asyncio.sleep(0)

    monkeypatch.setattr(rate_limit._Pacer, "wait", unpaced)

    async def yield_only(delay):
        await asyncio.sleep(0)

    monkeypatch.setattr(
        discord_bot,
        "deliver_session_outputs",
        partial(discord_bot.deliver_session_outputs, sleep=yield_only),
    )
    monkeypatch.setattr(LATE_USAGE, "_sleep", yield_only)
    observer = (
        SignedObservationHandle()
        if mode in DISCARD
        else ActiveHandle(owner_key, clock=Clock(), guilds=(GUILD,))
    )
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    primary = PrimaryClock(db_schema, db_nullpool_engine)
    lost, heartbeat = asyncio.Event(), asyncio.Event()
    entered, ready, changed = (asyncio.Event() for _ in range(3))
    freeze, resume, renewing = threading.Event(), threading.Event(), threading.Event()
    phase = PHASE.get(mode, mode)
    loop = asyncio.get_running_loop()
    daemon = None
    leave_stalled = False
    ordinary = defaultdict(lambda: [0, 0, 0])
    operation = None
    transport = _Transport()
    owner_sql = []
    gateway_attempts = 0
    signed_sql = []
    signed_checkouts = 0
    peak = 0
    renewed_at = []

    heartbeat_finished = asyncio.Event()
    heartbeat_entries = 0

    async def probe_sleep(delay):
        nonlocal heartbeat_entries
        assert delay == 0, "only the controlled ownership heartbeat may wait"
        heartbeat_entries += 1
        if heartbeat_entries == 2:
            heartbeat_finished.set()
        await heartbeat.wait()
        heartbeat.clear()

    monkeypatch.setattr(runtime, "OWNER_PROBE_TIMEOUT_S", HANG_S)
    monkeypatch.setattr(
        runtime, "asyncio", SimpleNamespace(**(vars(asyncio) | {"sleep": probe_sleep}))
    )
    steps = (
        WorkerSteps(monkeypatch, observer, signed_proof, changed)
        if isinstance(observer, ActiveHandle)
        else None
    )
    monkeypatch.setattr(KeepAliveHandler, "start", lambda self: None)
    classify = signed_proof.classify_frame

    def hold(name):
        # Runs on the daemon: blocking here stops its whole loop at this phase.
        if phase == name and freeze.is_set():
            freeze.clear()
            loop.call_soon_threadsafe(entered.set)
            resume.wait()
            if mode == "fatal":
                raise ProbeDeath

    def classify_then_freeze(frame, projections):
        hold("classification")
        return classify(frame, projections)

    validate = signed_proof.validate_rest_payloads

    def validate_then_freeze(guild_id, **payloads):
        hold("validation")
        return validate(guild_id, **payloads)

    raw_facts_in = signed_proof.raw_facts_in

    async def compare_then_freeze(session, tenant_id):
        stored = await raw_facts_in(session, tenant_id)
        hold("comparison")
        return stored

    renew = signed_proof.renew

    async def submit_then_freeze(session, **kwargs):
        renewed_at.append(kwargs["confirmed_at"])
        result = await renew(session, **kwargs)
        hold("submission")
        return result

    renewal = signed_proof.SignedProof._renew

    async def observe_renewal(driver, *args):
        renewing.set()
        try:
            return await renewal(driver, *args)
        finally:
            renewing.clear()

    cleanup = signed_proof.SignedProof._exit

    async def clean_up_then_freeze(stack, error):
        if renewing.is_set():
            hold("cleanup")
        return await cleanup(stack, error)

    monkeypatch.setattr(signed_proof, "classify_frame", classify_then_freeze)
    monkeypatch.setattr(signed_proof, "validate_rest_payloads", validate_then_freeze)
    monkeypatch.setattr(signed_proof, "raw_facts_in", compare_then_freeze)
    monkeypatch.setattr(signed_proof, "renew", submit_then_freeze)
    monkeypatch.setattr(signed_proof.SignedProof, "_renew", observe_renewal)
    monkeypatch.setattr(signed_proof.SignedProof, "_exit", staticmethod(clean_up_then_freeze))

    def statement(conn, cursor, statement, params, context, executemany):
        # A statement belongs to the step that checked out its connection, even
        # when it runs just after the next step's label is set.
        checked_out_for = conn.info.get("observed_operation", operation)
        if checked_out_for is not None:
            ordinary[checked_out_for][0] += 1
        assert "discord_signed_evidence" not in statement, (
            "signed statements stay off the ordinary pool"
        )

    def take(conn, record, proxy):
        record.info["observed_operation"] = operation
        if operation is not None:
            ordinary[operation][1] += 1

    def give(conn, record):
        checked_out_for = record.info.pop("observed_operation", None)
        if checked_out_for is not None:
            ordinary[checked_out_for][2] += 1

    def owner_statement(conn, cursor, statement, params, context, executemany):
        nonlocal gateway_attempts
        if "pg_try_advisory_lock" in statement and params[0] == gateway_key:
            gateway_attempts += 1
        if (
            "pg_try_advisory_lock" in statement
            or "discord_worker_heartbeats" in statement
            or "discord_gateway_lease" in statement
        ):
            owner_sql.append(" ".join(statement.split()))

    # The shared engines outlive this case, so its listeners leave with it.
    listeners = [
        (db_committing_engine.sync_engine, "before_cursor_execute", statement),
        (db_committing_engine.sync_engine, "checkout", take),
        (db_committing_engine.sync_engine, "checkin", give),
        (db_nullpool_engine.sync_engine, "before_cursor_execute", owner_statement),
    ]
    for target, name, listener in listeners:
        event.listen(target, name, listener)

    def build(config, timeout_s):
        engine = primary.engine(config, timeout_s)

        @event.listens_for(engine.sync_engine, "before_cursor_execute")
        def observe(conn, cursor, statement, params, context, executemany):
            signed_sql.append(statement)

        @event.listens_for(engine.sync_engine, "checkout")
        def checkout(*args):
            nonlocal signed_checkouts, peak
            signed_checkouts += 1
            peak = max(peak, signed_checkouts)
            if renewing.is_set():
                hold("checkout")

        @event.listens_for(engine.sync_engine, "checkin")
        def checkin(*args):
            nonlocal signed_checkouts
            signed_checkouts -= 1
            loop.call_soon_threadsafe(changed.set)

        return engine

    try:
        async with (
            world(sessions) as w,
            runtime.hold_worker_owner(
                db_nullpool_engine,
                owner_key=owner_key,
                ownership_lost=lost,
                probe_interval_s=0,
                gateway_lock_key=gateway_key,
                signed_observer=observer,
            ) as lease,
        ):
            lease._poll_interval_s = 0.001
            lease._op_timeout_s = HANG_S
            d = _Discord(w, lease, owner_key, lost, observer)
            bot = d.bot
            bot._audience_sync._db_wait_s = HANG_S
            bot._audience_sync._switch_wait_s = HANG_S
            bot._audience_sync._reader._retry_backoff_s = 0.001
            bot._audience_sync._reader._request_timeout_s = HANG_S
            posts = []

            async def evidence():
                async with db_nullpool_engine.connect() as control:
                    return (
                        await control.execute(
                            text("""
                                SELECT certification, generation, scan_started_at, confirmed_at,
                                       encode(contents_sha256, 'hex') AS digest
                                FROM discord_signed_evidence WHERE tenant_id=:tenant
                            """),
                            {"tenant": d.tenant_id},
                        )
                    ).one_or_none()

            async def confirmation(after=None, *, generation=None):
                assert steps is not None
                await steps.idle()
                row = await evidence()
                assert row is not None and row.confirmed_at is not None
                if after is not None:
                    assert row.confirmed_at > after
                if generation is not None:
                    assert row.generation == generation
                return row

            async def withdrawn():
                assert steps is not None
                await steps.idle()
                assert not observer.inbox.lost, "a service gap must be recoverable"
                row = await evidence()
                assert row is not None and row.confirmed_at is None
                return row

            async def offline_start(token):
                nonlocal operation, daemon, leave_stalled
                await d.install()
                guild = bot.get_guild(GUILD)
                assert guild is not None, "the SDK installed the scripted guild"
                bot.fixture_tenant = d.tenant_id
                started = await primary.install()
                async with sessions.begin() as session:
                    policy = await load_access_policy(session, tenant_id=d.tenant_id)
                    await set_access_policy(
                        session,
                        tenant_id=d.tenant_id,
                        policy=policy.model_copy(update={"internal_role_ids": (ROLE,)}),
                    )
                    await set_feature_value(
                        session,
                        tenant_id=d.tenant_id,
                        target=FeatureTarget("workspace"),
                        key="spaces",
                        value="on",
                        set_by=None,
                        surface="chat",
                    )
                    await replace_members(
                        session,
                        tenant_id=d.tenant_id,
                        members=member_states(guild, guild.members),
                        workspace_name="example",
                        now=started,
                    )

                async def socket_connect(url):
                    return transport

                monkeypatch.setattr(d.http, "ws_connect", socket_connect, raising=False)
                monkeypatch.setattr(d.http, "token", token, raising=False)
                socket = await DiscordWebSocket.from_client(bot, initial=True)
                bot.ws = socket
                assert signed_hook_current(bot, observer), "the real SDK receipt hook is installed"
                assert observer.issued >= 1, "HELLO crossed the installed receive hook"

                sync = bot._audience_sync
                sync._clock = lambda: started
                sync.connected()
                publications = _observe_publication(monkeypatch, bot, observer)
                if isinstance(observer, ActiveHandle):
                    observer.bot = bot
                    observer.gateway_changed(
                        GatewayState(
                            frozenset({GUILD}),
                            True,
                            str(BOT),
                            True,
                            True,
                            True,
                            observer.socket_epoch,
                        )
                    )
                    inbox = observer.bind(loop)
                    put_ready = inbox.put_ready

                    def offered(guild_id, allocation):
                        result = put_ready(guild_id, allocation)
                        if result:
                            loop.call_soon_threadsafe(ready.set)
                        return result

                    monkeypatch.setattr(inbox, "put_ready", offered)
                    daemon = ObservedWorker(
                        worker.WorkerConfig(db_preflight.url, (), True, owner_key),
                        inbox,
                        runner=signed_proof.run_proof,
                        engine_factory=build,
                    )
                    daemon.start()
                    async with asyncio.timeout(HANG_S):
                        await ready.wait()
                    assert steps is not None
                    await steps.idle()
                before_heartbeat = len(owner_sql)
                heartbeat.set()
                async with asyncio.timeout(HANG_S):
                    await heartbeat_finished.wait()
                assert heartbeat_entries == 2
                assert not lost.is_set()
                assert (
                    sum(
                        "UPDATE discord_worker_heartbeats" in statement
                        for statement in owner_sql[before_heartbeat:]
                    )
                    == 1
                )
                operation = "initial publication"
                assert await sync.reconcile(guild), (
                    "the ordinary transaction publishes the first scan"
                )
                await sync.settle()
                operation = None
                initial = None
                if daemon is not None:
                    initial = await confirmation()
                    assert initial.scan_started_at == initial.confirmed_at == started, (
                        "pre-read scan and first grant use controlled primary time"
                    )
                    assert initial.generation == 1 and len(initial.digest) == 64, (
                        "independent connection sees the real grant"
                    )
                    assert steps is not None
                    observer.clock.now = 3.0
                    observer._emit_report()
                    await steps.tick()
                    await steps.idle()
                    await primary.set(started + timedelta(seconds=5))
                    observer.clock.now = 5.0
                    observer._emit_report()
                    await steps.tick()
                    renewed = await confirmation(initial.confirmed_at)
                    assert (
                        renewed.certification == initial.certification
                        and renewed.scan_started_at == initial.scan_started_at
                    )
                    initial = renewed
                    await steps.idle()
                    assert signed_checkouts == 0
                    # The stalled worker's backlog meets each intake limit in its own variant.
                    if mode == "permanent":
                        monkeypatch.setattr(worker, "SIGNED_PENDING", 4)
                    elif mode == "fatal":
                        monkeypatch.setattr(worker, "SIGNED_FRAME_BYTES", 512)
                    freeze.set()
                    if mode in RENEWAL:
                        # The next renewal of the acknowledged proof freezes.
                        observer.clock.now = 8.0
                        observer._emit_report()
                        await steps.tick()
                        await steps.idle()
                        assert observer.inbox.worker_at == 8.0
                        await primary.set(started + timedelta(seconds=10))
                        observer.clock.now = 10.0
                        observer._emit_report()

                if mode in REPLACEMENT:
                    operation = "replacement scan"
                    assert await sync.reconcile(guild), "a replacement scan publishes"
                    await sync.settle()
                if mode in RENEWAL | REPLACEMENT - DISCARD:
                    async with asyncio.timeout(HANG_S):
                        await entered.wait()

                operation = "revocation"
                await d.dispatch_frame(
                    socket,
                    4999,
                    "GUILD_ROLE_UPDATE",
                    {"guild_id": str(GUILD), "role": _role(ROLE, VIEW_HISTORY | 32, 1)},
                )
                if phase == "classification":
                    async with asyncio.timeout(HANG_S):
                        await entered.wait()
                await sync.settle()
                operation = "message while stalled"
                w.script.add(Turn("Here is the first result."))
                posts.append(await d.message(socket, 5001, "find the first result"))
                await sync.settle()
                if mode in ("fatal", "permanent"):
                    assert observer.inbox.lost, "the bounded inbox refused the stalled backlog"
                operation = "member replacement"
                observer.mirror_started(d.tenant_id)
                async with sessions.begin() as session:
                    await replace_members(
                        session,
                        tenant_id=d.tenant_id,
                        members=member_states(guild, guild.members),
                        workspace_name="example",
                        now=started,
                    )
                observer.mirror_finished(d.tenant_id, ok=True, is_reload=True)

                operation = "repair while stalled"
                assert await sync.reconcile(guild), (
                    "ordinary repair can commit during a worker stall"
                )
                await sync.settle()
                operation = None
                if daemon is not None:
                    await primary.set(started + timedelta(seconds=30))
                    observer.clock.now = 30.0
                    observer._emit_report()
                    held = await evidence()
                    assert held is not None and initial is not None
                    if mode in REPLACEMENT and held.confirmed_at is None:
                        assert held.certification == initial.certification, (
                            "the replacement retires only the preceding proof"
                        )
                    else:
                        assert held.confirmed_at == initial.confirmed_at, (
                            "no confirmation from the frozen interval"
                        )
                        assert held.confirmed_at + timedelta(seconds=20) < started + timedelta(
                            seconds=30
                        )
                    assert signed_checkouts == (mode in HOLDS_CHECKOUT), (
                        "the frozen phase holds at most its own worker checkout"
                    )
                    if mode == "fatal":
                        resume.set()
                        await wait_thread(daemon)
                        assert daemon.failed, "the real runner reached terminal failure"
                    if mode in RECOVERABLE:
                        assert steps is not None
                        ready.clear()
                        resume.set()
                        await steps.tick()
                        tombstone = await withdrawn()
                        assert tombstone.certification == initial.certification, (
                            "the released worker withdraws the crossed certification"
                        )
                        frozen_at = started + timedelta(seconds=10 if mode in RENEWAL else 5)
                        assert max(renewed_at) <= frozen_at, (
                            "no renewal is submitted beyond the frozen timestamp"
                        )
                        assert ready.is_set(), "recovery supplied a fresh offer"
                        assert steps.driver._guilds[d.tenant_id].offered is not None

                operation = "message after failure"
                w.script.add(Turn("Here is the second result."))
                posts.append(await d.message(socket, 5002, "find the second result"))
                await sync.settle()
                if mode in RECOVERABLE:
                    assert steps is not None
                    await steps.idle()
                    assert steps.driver._guilds[d.tenant_id].offered is not None
                operation = "repair after failure"
                assert await sync.reconcile(guild), "ordinary repair still commits after failure"
                await sync.settle()
                if mode in RECOVERABLE:
                    assert initial is not None
                    recovered = await confirmation(generation=publications[-1][0])
                    assert recovered.certification > initial.certification, (
                        "a fresh scan qualifies after a recoverable crossing"
                    )
                assert posts == [
                    f"<@{PERSON}> Here is the first result.",
                    f"<@{PERSON}> Here is the second result.",
                ]
                assert not bot.errors, "gateway handlers completed without errors"
                w.network.assert_clean()
                operation = "shutdown"
                observer.stop()
                if daemon is not None:
                    daemon.stop()
                async with asyncio.timeout(HANG_S):
                    await bot._drain_and_close()
                assert transport.closed, "the SDK transport closed cleanly"
                leave_stalled = mode == "permanent"
                operation = None
                summary["publications"] = publications

            summary = {}
            monkeypatch.setattr(bot, "start", offline_start)
            try:
                async with asyncio.timeout(SCRIPT_HANG_S):
                    await start_when_leased(
                        bot, "example", stop=asyncio.Event(), started=asyncio.Event()
                    )
            finally:
                observer.stop()
                if daemon is not None:
                    daemon.stop()
                    if not leave_stalled:
                        resume.set()
                        await wait_thread(daemon)

            async with db_nullpool_engine.connect() as control:
                release = await control.scalar(
                    text("SELECT released_at FROM discord_gateway_lease WHERE id=1")
                )
            assert release is not None, "the real lease is released after transport close"
            if mode == "permanent":
                assert daemon is not None and not daemon.exited, (
                    "shutdown leaves the blocked daemon behind"
                )
            assert gateway_attempts == 1, "the private gateway key needs one attempt"
            assert signed_checkouts == 0, "no signed checkout may survive gateway shutdown"
            summary.update(
                {
                    "mode": mode,
                    "ordinary": dict(ordinary),
                    "owner_sql": owner_sql,
                    "http": [(r.method, r.path, r.query) for r in d.api.seen],
                    "answers": posts,
                    "peak": peak,
                    "signed_statements": len(signed_sql),
                }
            )
    finally:
        for target, name, listener in listeners:
            event.remove(target, name, listener)
    return json.loads(json.dumps(summary, sort_keys=True))
