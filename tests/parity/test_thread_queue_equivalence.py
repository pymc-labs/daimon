"""Pin admission order, responses, resumes and queue ownership across scheduled interleavings."""

from __future__ import annotations

import ast
import asyncio
import dataclasses
import itertools
from collections import Counter
from pathlib import Path
from types import MethodType, SimpleNamespace
from uuid import UUID

import pytest
from daimon.adapters.discord import bot as discord
from daimon.adapters.discord.thread_gone import ThreadStops
from daimon.adapters.discord.typed_stop import TypedStops
from daimon.adapters.slack import app as slack
from daimon.adapters.teams import app as teams
from daimon.adapters.teams.identity import TeamsInbound
from daimon.adapters.teams.reactions import TeamsReactions
from daimon.core.dm_debounce import DmBursts
from daimon.core.errors import DaimonError
from daimon.core.turn.thread_queue import HeldThreads, ThreadQueue
from daimon.core.turn_queue import TurnQueue
from daimon.testing.recorded_effects import Recording

TENANT = UUID(int=1)
MODULES = {"discord": discord, "slack": slack, "teams": teams}
CLASSES = {"discord": discord.DaimonBot, "slack": slack.SlackApp, "teams": teams.TeamsApp}


_RECORDING = Recording(Path(__file__).with_name("thread_queue_effects.json"))
_TEAMS_STOPPED_GAPS = {
    "teams-112-turn-ok-True-False": {"1", "2"},
    "teams-112-turn-unexpected-False-False": {"1", "2"},
    "teams-121-turn-ok-True-False": {"1", "3"},
    "teams-121-turn-unexpected-False-False": {"1", "3"},
    "teams-211-turn-ok-True-False": {"1"},
    "teams-211-turn-unexpected-False-False": {"1"},
}


def test_only_the_shared_queue_takes_waiting_messages() -> None:
    for platform, module in MODULES.items():
        tree = ast.parse(Path(module.__file__).read_text())
        direct_takes = [
            node.lineno
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "pop"
            and isinstance(node.func.value, ast.Attribute)
            and node.func.value.attr == "_pending"
            and isinstance(node.func.value.value, ast.Name)
            and node.func.value.value.id == "self"
        ]
        if platform == "teams":
            # Teams stays on the existing path: its admission fence marks a
            # message handled before the first card, so a pre-card shutdown
            # cannot use the existing restart hold without a durable redesign.
            functions = [
                node
                for node in ast.walk(tree)
                if isinstance(node, ast.AsyncFunctionDef) and node.end_lineno is not None
            ]
            owners = {
                max(
                    (fn for fn in functions if fn.lineno <= line <= fn.end_lineno),
                    key=lambda fn: fn.lineno,
                ).name
                for line in direct_takes
            }
            assert owners == {"_holding", "drain"}, (platform, direct_takes)
            dispatch = next(fn for fn in functions if fn.name == "dispatch_after_input")
            assert any(dispatch.lineno <= line <= dispatch.end_lineno for line in direct_takes)
        else:
            assert direct_takes == [], (platform, direct_takes)


def test_every_recorded_message_has_one_end_or_the_declared_teams_gap() -> None:
    """Read every row; only the stopped Teams path retains its recorded gap."""
    for key, result in _RECORDING.entries.items():
        if key.startswith(("caps-", "teams-compose-", "teams-setup-threads")):
            # These rows exercise caps or composition, and contain no inbound
            # message lifecycle. They still participate in this exhaustive read.
            assert result, key
            continue
        if not any(part in key for part in ("-turn-", "-dispatch-")):
            assert result, key
            continue
        effects = result[0]
        if not effects:
            # A Teams shutdown before dispatch admits no messages in this row.
            assert key.startswith("teams-") and key.endswith("-True"), key
            continue
        groups: dict[str, list[str]] = {}
        ends: Counter[str] = Counter()
        generic_notices = 0
        individually_notified = {
            str(effect[1])
            for effect in effects
            if effect[0] == "response" and not isinstance(effect[1], dict)
        }
        for effect in effects:
            if effect[0] == "admit":
                groups[str(effect[2])] = [
                    str(item["id"])[1:] if isinstance(item, dict) else str(item)
                    for item in effect[4]
                ]
            elif effect[:2] == ["write", "turn"]:
                ends.update(groups[str(effect[2])])
            elif effect[0] == "held":
                ends[str(effect[1])] += 1
            elif effect[0] == "response":
                if isinstance(effect[1], dict):
                    generic_notices += 1  # Slack's fake post has no event id.
                else:
                    carrier = str(effect[1])
                    # A card for a composed turn ends all its input messages.
                    group = groups.get(carrier, [carrier])
                    covered = (
                        group
                        if any(item not in individually_notified for item in group)
                        else [carrier]
                    )
                    for item in covered:
                        ends[item] += 1
        expected = {"1", "2", "3", "8", "9"}
        if key.startswith("slack-"):
            admitted = {item for group in groups.values() for item in group}
            unanswered_groups = [group for group in groups.values() if not set(group) & ends.keys()]
            unadmitted = expected - admitted
            needed = len(unadmitted) + sum(
                1 if "-turn-expected-" in key else len(group) for group in unanswered_groups
            )
            assert generic_notices == needed, (key, generic_notices, needed)
            ends.update(unadmitted)
            for group in unanswered_groups:
                ends.update(group)
        missing = expected - ends.keys()
        if key in _TEAMS_STOPPED_GAPS:
            assert missing == _TEAMS_STOPPED_GAPS[key], (key, ends)
            assert all(count == 1 for count in ends.values()), (key, ends)
        else:
            assert ends == Counter({item: 1 for item in expected}), (key, ends)


class Replay:
    def __init__(self, platform, fault="ok", cap=3, draining=False):
        self.platform, self.fault, self.cap = platform, fault, cap
        self.effects, self.resumes, self.cleared = [], [], []
        self.rows = ["handoff"]
        cls = CLASSES[platform]
        self.obj = SimpleNamespace(
            _processing=HeldThreads(),
            _pending={},
            _queued_reactions={},
            # Teams' reactions, with no client: every call does nothing.
            _reactions=TeamsReactions(None),
            _thread_stops=ThreadStops(),
            _typed_stops=TypedStops(),
            user=SimpleNamespace(id=999),
            _deferred_dispatch={},
            _inflight={},
            turn_queue=TurnQueue(
                platform=platform,
                global_cap=None,
                max_queued_per_tenant=50,
                max_queued=500,
                max_wait_s=300,
            ),
            _last_message_at={},
            _recovery=None,
            _participation=None,
            draining=draining,
            runtime=SimpleNamespace(sessionmaker=None, settings=None),
            _processing_tasks={},
            _track_processing_task=lambda thread_id: None,
            _dm_bursts=DmBursts(lambda item: item.text),
        )
        self.obj._thread_queue = ThreadQueue(
            self.obj._processing, self.obj._pending, start_turn=self.obj._processing.start_turn
        )
        # Teams' admission fence and drain hold: always clear here, and recorded if reached.
        self.obj._replay_queued = {}
        self.obj._finish = self.finish
        self.obj._finish_admitted_messages = self.finish_admitted
        self.obj._hold = self.hold
        self.obj._may_start_turn = MethodType(teams.TeamsApp._may_start_turn, self.obj)
        names = {
            "discord": [
                "_queue_behind_inflight_turn",
                "_drain_pending_mentions",
                "_release_thread",
                "dispatch_continuations_in_thread",
            ],
            "slack": [
                "_drain_pending_mentions",
                "_release_thread",
                "dispatch_continuations_in_thread",
            ],
            "teams": [
                "_orchestrate",
                "_holding",
                "_run_turns",
                "_release",
                "dispatch_after_input",
                "_answer_burst",
                "_burst_mark",
                "_load",
            ],
        }[platform]
        if platform == "discord":
            names += [
                "_remove_mention_reaction",
                "_clear_queued_reactions",
                "_thread_lost",
                "_drop_queued",
                "_release_and_clear",
            ]
        for name in names:
            setattr(self.obj, name, MethodType(getattr(cls, name), self.obj))
        self.obj._dispatch_continuations = self.dispatch
        self.obj._wait_for_orphan_recovery = self.barrier
        self.obj._handle_mention = self.discord_turn
        self.obj._run_thread_turn = self.slack_turn
        self.obj._run_turn_guarded = self.teams_turn
        self.obj._turn_cap = self.turn_cap
        self.obj._message_feature_on = self.feature_off
        self.obj._may_post_in = self.may_post
        self.obj._handle_prologue_failure = self.discord_failure
        self.obj._supersede_batch = lambda item: self.effects.append(
            ("supersede", item.activity_id)
        )
        self.obj._say = self.say
        self.obj._spawn = self.spawn
        self.obj.spawn = self.spawn
        # The base never removes ⌛, so removals stay out of the compared effects.
        self.client = SimpleNamespace(chat_postMessage=self.post, reactions_remove=self.unreact)
        self.obj._notify_undrained_mentions = MethodType(
            slack.SlackApp._notify_undrained_mentions, self.obj
        )
        self.obj._clear_pending_reactions = MethodType(
            slack.SlackApp._clear_pending_reactions, self.obj
        )
        self.key = 7 if platform == "discord" else "chat"
        self.thread = SimpleNamespace(id=self.key)
        self.paused, self.proceed = asyncio.Event(), asyncio.Event()
        self.pause_at = None
        self.turn_count = 0

    @property
    def state_key(self):
        # Slack scopes ownership to its workspace conversation.
        if self.platform == "slack":
            return ("team", "channel", self.key)
        return self.key

    def base_key(self, key):
        # Recorded by bare conversation key on every platform.
        if self.platform == "slack":
            return key[2]
        return key

    def spawn(self, coroutine, **kwargs):
        # Record exactly what release schedules, without running a second owner yet.
        frame = coroutine.cr_frame
        self.resumes.append({k: v for k, v in frame.f_locals.items() if k != "self"})
        coroutine.close()

    async def barrier(self):
        self.effects.append(("recovery",))

    async def finish(self, items):
        return items

    async def finish_admitted(self, tenant_id, message_ids, **kwargs):
        # The recorded harness has no database; the adapter's existing finish
        # boundary is exercised here, while database tests check replay.
        pass

    async def hold(self, items):
        self.effects.extend(("held", item.activity_id) for item in items)

    async def turn_cap(self, tenant):
        self.effects.append(("cap", self.cap))
        return self.cap

    async def feature_off(self, *args, **kwargs):
        return False

    async def may_post(self, **kwargs):
        return True

    async def discord_failure(self, item, exc, guild_id, *, post_state):
        self.effects.append(("response", item.id, "turn failed"))

    async def post(self, **kwargs):
        # The apology is a card now, in other words; the flow is what is compared.
        if "attachments" in kwargs or "text" in kwargs:
            kwargs = {k: v for k, v in kwargs.items() if k not in ("text", "attachments")}
            kwargs["notice"] = True
        self.effects.append(("response", kwargs))

    async def unreact(self, **kwargs):
        self.cleared.append(kwargs["timestamp"])

    async def say(self, item, text):
        self.effects.append(("response", item.activity_id, text))

    async def stop(self, where):
        if self.pause_at == where:
            self.pause_at = None
            self.paused.set()
            await self.proceed.wait()

    async def dispatch(self, *args, **kwargs):
        self.effects.append(("dispatch", bool(self.rows)))
        await self.stop("dispatch")
        if self.fault == "dispatch":
            raise RuntimeError("dispatch failed")
        if self.rows:
            self.effects.append(("write", "settle", tuple(self.rows)))
            self.rows.clear()

    async def record_turn(self, author, carrier, content, files, ids=()):
        self.turn_count += 1
        self.effects.append(("admit", author, carrier, content, files, ids))
        await self.stop("turn")
        if self.turn_count == 1 and self.fault in {"expected", "unexpected"}:
            if self.fault == "expected":
                raise DaimonError("turn failed")
            raise RuntimeError("unexpected failure")
        self.effects.append(("write", "turn", carrier))

    async def discord_turn(self, item, *args, **kwargs):
        try:
            await self.record_turn(
                item.author.id, item.id, kwargs["content_override"], kwargs["attachments_override"]
            )
        except DaimonError:
            # Discord's existing turn callback renders expected errors internally.
            self.effects.append(("response", item.id, "turn failed"))

    async def slack_turn(self, item, **kwargs):
        await self.record_turn(
            item.get("user"), item["ts"], kwargs["content_override"], kwargs["files"]
        )

    async def teams_turn(self, item, tenant):
        try:
            await self.record_turn(
                item.user_id, item.activity_id, item.text, list(item.files), item.message_ids
            )
        except DaimonError:
            self.effects.append(("response", item.activity_id, "turn failed"))

    def message(self, author, number):
        text = f"message {number}"
        if self.platform == "discord":

            async def react(emoji):
                self.effects.append(("wait", number, emoji))
                await self.stop("reaction")

            async def unreact(emoji, user):
                self.cleared.append(number)

            return SimpleNamespace(
                author=SimpleNamespace(id=author, display_name=str(author)),
                id=number,
                content=text,
                attachments=[number],
                add_reaction=react,
                remove_reaction=unreact,
                guild=SimpleNamespace(id=1, me=self.obj.user),
                channel=SimpleNamespace(id=self.key),
            )
        if self.platform == "slack":
            return dict(
                user=str(author) if author is not None else "",
                ts=str(number),
                text=text,
                channel="channel",
                files=[dict(id=f"F{number}")],
            )
        # A group chat: a personal chat's queued messages open a DM burst, which the recording predates.
        return TeamsInbound(
            kind="group",
            entra_tenant_id=str(TENANT),
            user_id=str(author),
            conversation_id="chat",
            channel_id="chat",
            activity_id=str(number),
            text=text,
            service_url="regional",
            files=(number,),
        )

    async def arrive(self, author, number):
        item = self.message(author, number)
        if self.platform == "discord":
            await self.obj._queue_behind_inflight_turn(self.key, item)
        elif self.platform == "slack":
            # Slack's busy front door is unchanged and appends before its wait response.
            self.obj._pending.setdefault(self.state_key, []).append(item)
            self.effects.append(("wait", number, "⌛"))
        else:
            await self.obj._orchestrate(item, TENANT)

    async def external(self, url="regional", capped=False, thread=None):
        if self.platform == "discord":
            await self.obj.dispatch_continuations_in_thread(
                tenant_id=TENANT, thread=self.thread, guild_id="guild"
            )
        elif self.platform == "slack":
            await self.obj.dispatch_continuations_in_thread(
                web_client=self.client,
                tenant_id=TENANT,
                channel="channel",
                thread_id=self.key,
                account_id=TENANT,
                team_id="team",
            )
        else:
            await self.obj.dispatch_after_input(TENANT, thread or self.key, url, capped=capped)

    def pending_message(self, item):
        if self.platform == "discord":
            return item.author.id, item.id, item.content, item.attachments
        if self.platform == "teams":
            return dataclasses.asdict(item)
        return item

    def hold_slot(self):
        """Another turn holds one of TENANT's slots."""
        self.obj.turn_queue.claim(TENANT)

    def in_flight(self):
        """Slots held per tenant."""
        queue = self.obj.turn_queue
        return {TENANT: queue.in_flight(TENANT)} if queue.in_flight(TENANT) else {}

    def result(self, error=None):
        # The client object is opaque; retain all other resume facts.
        resumes = [
            {
                k: ("client" if k == "web_client" else v.id if k == "thread" else v)
                for k, v in request.items()
            }
            for request in self.resumes
        ]
        return (
            self.effects,
            resumes,
            {self.base_key(key) for key in self.obj._processing},
            {
                self.base_key(key): [self.pending_message(m) for m in batch]
                for key, batch in self.obj._pending.items()
            },
            {self.base_key(key): request for key, request in self.obj._deferred_dispatch.items()},
            self.in_flight(),
            self.rows,
            error,
        )


@pytest.fixture(autouse=True)
def route_without_io(monkeypatch):
    async def route(_factory, item, _tenant):
        return item

    monkeypatch.setattr(teams, "route_to_setup", route)

    async def no_dm_wait(*_args):
        return 0.0  # the recording predates the DM wait; off, a chat runs as before

    monkeypatch.setattr(teams, "debounce_seconds", no_dm_wait)


async def replay(platform, authors, pause_at, fault, cancel, draining):
    run = Replay(platform, fault=fault, draining=draining)
    if platform == "teams" and draining:
        await run.external()
        return run.result()
    # Both owners see a pre-existing batch, then more arrivals at a controlled await.
    run.obj._pending[run.state_key] = [run.message(a, n) for n, a in enumerate(authors, 1)]
    run.pause_at = pause_at
    task = asyncio.create_task(run.external())
    await asyncio.wait_for(run.paused.wait(), 3)
    await run.arrive(2, 8)
    await run.arrive(1, 9)
    run.rows.append("private input")
    await run.external(url=None, capped=True)
    await run.external(url="new region", capped=False)
    if cancel:
        task.cancel()
    else:
        run.proceed.set()
    error = None
    try:
        await task
    except (RuntimeError, asyncio.CancelledError) as exc:
        error = type(exc).__name__
    return run.result(error)


@pytest.mark.parametrize("platform", MODULES)
@pytest.mark.parametrize("authors", sorted(set(itertools.permutations((1, 1, 2)))))
@pytest.mark.parametrize(
    "pause_at,fault,cancel",
    [
        ("dispatch", "ok", False),
        ("turn", "ok", False),
        ("dispatch", "dispatch", False),
        ("turn", "expected", False),
        ("turn", "unexpected", False),
        ("dispatch", "ok", True),
        ("turn", "ok", True),
    ],
)
@pytest.mark.parametrize("draining", [False, True])
async def test_scheduled_arrivals_errors_and_cancels_match_recording(
    platform, authors, pause_at, fault, cancel, draining
):
    result = await replay(platform, authors, pause_at, fault, cancel, draining)
    key = f"{platform}-{''.join(map(str, authors))}-{pause_at}-{fault}-{cancel}-{draining}"
    _RECORDING.check(key, result)


@pytest.mark.parametrize("platform", MODULES)
@pytest.mark.parametrize("capped,cap", [(False, 0), (True, 0), (True, 1)])
async def test_wake_caps_and_busy_before_cap_match_recording(platform, capped, cap):
    run = Replay(platform, cap=cap)
    run.hold_slot()
    await run.external(capped=capped)
    run.obj._processing.add(run.state_key)
    await run.external(url="saved region", capped=False)
    await run.external(url=None, capped=True)
    if platform == "teams":
        run.obj._release(run.key)
    else:
        run.obj._release_thread(run.state_key)
    _RECORDING.check(f"caps-{platform}-{capped}-{cap}", run.result())


async def test_discord_enqueue_precedes_suspended_wait_response():
    run = Replay("discord")
    run.obj._processing.add(run.key)
    run.pause_at = "reaction"
    arrived = asyncio.create_task(run.arrive(1, 1))
    await asyncio.wait_for(run.paused.wait(), 3)
    await run.obj._drain_pending_mentions(run.key, "guild", TENANT)
    run.obj._release_thread(run.key)
    run.proceed.set()
    await arrived
    result = run.result()
    assert any(effect[0] == "admit" for effect in result[0]), "the queued mention never ran"
    _RECORDING.check("discord-enqueue-before-wait", result)


async def test_slack_authorless_events_and_per_author_errors_match_recording():
    run = Replay("slack", fault="expected")
    run.obj._pending[run.state_key] = [run.message(a, n) for n, a in enumerate((None, 1, 2, 1), 1)]
    await run.external()
    result = run.result()
    assert [effect[1] for effect in result[0] if effect[0] == "admit"] == ["1", "2"]
    assert sorted(run.cleared) == ["1", "2", "3", "4"]
    _RECORDING.check("slack-authorless", result)


async def test_teams_setup_threads_resume_in_order_with_merged_url_and_cap():
    run = Replay("teams")
    run.obj._processing.add(run.key)
    # Multiple setup threads share a conversation guard and each retains its resume.
    for thread in ("chat;setup=one", "chat;setup=two"):
        await run.external(url="region", capped=False, thread=thread)
        await run.external(url=None, capped=True, thread=thread)
    run.obj._release(run.key)
    _RECORDING.check("teams-setup-threads", run.result())


@pytest.mark.parametrize("authors", sorted(set(itertools.permutations((1, 1, 2)))))
def test_teams_last_carrier_content_files_and_message_ids_match_recording(authors):
    run = Replay("teams")
    queued = [run.message(a, n) for n, a in enumerate(authors, 1)]
    composed = [teams._compose(items) for items in teams._by_author(queued)]
    _RECORDING.check(f"teams-compose-{''.join(map(str, authors))}", composed)


@pytest.mark.parametrize("platform", MODULES)
async def test_another_thread_runs_while_the_first_dispatch_waits(platform):
    run = Replay(platform)
    run.pause_at = "dispatch"
    first = asyncio.create_task(run.external())
    await asyncio.wait_for(run.paused.wait(), 3)
    run.key = 12 if platform == "discord" else "other chat"
    run.thread = SimpleNamespace(id=run.key)
    item = run.message(2, 5)
    if platform == "teams":
        item = dataclasses.replace(item, conversation_id=run.key)
    run.obj._pending[run.state_key] = [item]
    await run.external()
    assert any(effect[0] == "admit" for effect in run.effects), "the other thread never ran"
    run.proceed.set()
    await first
    _RECORDING.check(f"other-thread-{platform}", run.result())
