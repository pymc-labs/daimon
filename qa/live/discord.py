"""Reuse the installed stdlib qa.py driver, adding ownership and evidence bounds."""

from __future__ import annotations

import argparse
import asyncio
import importlib.util
import json
import os
import re
import subprocess
import threading
import time
import urllib.parse
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol, cast

from pydantic import JsonValue
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from qa.live.billing import BillingEvidence, amount, request_refs, totals
from qa.live.config import Config, Target
from qa.live.deploy_quiet import QuietGate
from qa.live.errors import redact
from qa.live.schema import Assertion, Step
from qa.live.types import (
    Message,
    Pending,
    Turn,
    Usage,
    WatchTimeout,
    component_text,
    footer_texts,
    is_v2_card,
    obj,
    objects,
    utcnow,
)

CHANNEL_MARKER = "daimon-live-qa"
TRANSPORT_FAILURE = re.compile(
    r"connection\s+(?:refused|reset)|econn\w*|errno\s+1\d\d|"
    r"timed?\s*out|timeout|operationalerror|connecterror|could not connect|"
    r"dns|name or service not known|name resolution|tls|ssl|"
    r"\b5\d\d\b|\b5xx\b|traceback|unhandled exception",
    re.IGNORECASE,
)


def log_scope(field: str, value: str) -> str:
    structured = f"jsonPayload.{field}={json.dumps(value)}"
    numeric = f" OR jsonPayload.{field}={value}" if value.isdigit() else ""
    # GCE's container logger wraps the event as a JSON string. Query broadly
    # there, then enforce exact parsed IDs/events before accepting evidence.
    wrapped = (
        f"(jsonPayload.message:{json.dumps(field)} AND jsonPayload.message:{json.dumps(value)})"
    )
    return f"({structured}{numeric} OR {wrapped})"


class Driver(Protocol):
    def set_role(self, role: str) -> None: ...

    TERMINAL: frozenset[str]

    def call(self, method: str, path: str, *, body: Message | None = None) -> JsonValue: ...
    def messages(self, channel_id: str, *, after: str | None, limit: int = 50) -> list[Message]: ...
    def turn_messages(self, channel_id: str, *, after: str, daimon_id: str) -> list[Message]: ...
    def exists(self, channel: str) -> bool: ...
    def classify(self, message: Message) -> str: ...
    def cmd_say(self, args: argparse.Namespace) -> None: ...
    def cmd_warm(self, args: argparse.Namespace) -> None: ...
    def cmd_access(self, args: argparse.Namespace) -> None: ...
    def cmd_selftest(self, args: argparse.Namespace) -> None: ...
    def effective_permissions(
        self, *, guild: Message, overwrites: list[Message], user_id: str, api_guild_id: str
    ) -> int: ...


def load_driver(path: Path) -> Driver:
    spec = importlib.util.spec_from_file_location("daimon_qa_legacy_driver", path)
    if spec is None or spec.loader is None:
        raise ValueError("cannot load the qa.py driver")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for public, legacy in (
        ("call", "_call"),
        ("messages", "_messages"),
        ("exists", "_exists"),
        ("effective_permissions", "_effective_permissions"),
    ):
        setattr(module, public, getattr(module, legacy))

    def set_role(role: str) -> None:
        module.__dict__["_role"] = role

    module.__dict__["set_role"] = set_role
    return cast(Driver, cast(object, module))


def fingerprint(message: Message) -> str:
    return json.dumps(
        {
            k: message.get(k)
            for k in (
                "id",
                "content",
                "embeds",
                "components",
                "attachments",
                "edited_timestamp",
            )
        },
        sort_keys=True,
    )


def message_created_at(message: Message) -> datetime | None:
    timestamp = message.get("timestamp")
    if isinstance(timestamp, str):
        created = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        if created.tzinfo is None:
            raise ValueError("Discord timestamp lacks a timezone")
        return created
    identity = str(message.get("id", ""))
    if identity.isdigit() and int(identity) >= 1 << 22:
        return datetime.fromtimestamp(((int(identity) >> 22) + 1420070400000) / 1000, UTC)
    return None


def message_visible_at(
    message: Message, trigger_at: datetime, *, reused: bool = False
) -> tuple[datetime, str] | None:
    created = message_created_at(message)
    # Allow the legacy driver's documented 5s cross-worker snowflake skew.
    # A reused card predating this trigger needs an edit from this turn.
    if created and not reused and (created - trigger_at).total_seconds() >= -5:
        source = "message_created" if created >= trigger_at else "message_created_clock_skew"
        return created, source
    edited = message.get("edited_timestamp")
    if isinstance(edited, str):
        timestamp = datetime.fromisoformat(edited.replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            raise ValueError("Discord edit timestamp lacks a timezone")
        if (timestamp - trigger_at).total_seconds() >= -5:
            return timestamp, "card_edited"
    return None


class DiscordBackend:
    def __init__(self, config: Config, env: str, *, driver: Driver | None = None) -> None:
        self.config = config
        self.env = env
        self.target: Target = config.target(env)
        self._driver = driver
        self.owned: set[str] = set()
        self.threads: set[str] = set()
        self.baselines: dict[str, set[str]] = {}
        self.baseline_ids: dict[str, set[str]] = {}
        self.parent = ""
        self.thread_parents: dict[str, str] = {}
        self.fallback_watch_s = config.fallback_watch_s
        self.bindings: dict[str, str] = {}
        self.billing_cache: dict[str, BillingEvidence] = {}
        # Overlapping same-thread turns (a queued follow-up sent while its
        # predecessor is still running) share one message stream; attribution
        # between them is tracked here across concurrent watchers.
        self.overlap_lock = threading.Lock()
        self.collected: list[Turn] = []
        self.predecessors: dict[str, list[Turn]] = {}
        # Successor triggers keyed by predecessor trigger: (trigger id, send time).
        self.successors: dict[str, list[tuple[str, datetime]]] = {}
        self.ever_working: set[str] = set()
        self.inflight: dict[str, list[Message]] = {}

    @property
    def driver(self) -> Driver:
        if self._driver is None:
            self._driver = load_driver(Path(self.config.driver_path))
        return self._driver

    def context(self) -> dict[str, str]:
        return {
            **self.bindings,
            "guild_id": self.target.guild_id,
            **{f"env.{key}": value for key, value in self.target.context.items()},
        }

    def preflight(self, roles: set[str]) -> None:
        if not os.environ.get(self.target.database_env):
            raise Pending("read-only usage database is required before a live run")
        self.driver.set_role("user")
        self.driver.cmd_selftest(argparse.Namespace())
        category = obj(self.driver.call("GET", f"/channels/{self.target.category_id}"))
        if category.get("guild_id") != self.target.guild_id or category.get("type") != 4:
            raise ValueError("QA parent must be a category in the configured guild")
        guild = obj(self.driver.call("GET", f"/guilds/{self.target.guild_id}"))
        for role in roles | {"user"}:
            self.driver.set_role(role)
            me = obj(self.driver.call("GET", "/users/@me"))
            qa_id = str(me.get("id", ""))
            if qa_id not in self.target.qa_user_ids:
                raise ValueError("QA bot identity is not configured in the allow-list")
            self.driver.cmd_access(
                argparse.Namespace(
                    parent=self.target.category_id,
                    guild=self.target.guild_id,
                    qa=qa_id,
                    daimon=self.target.daimon_id,
                )
            )
            for user_id, needed in (
                (qa_id, (1 << 4) | (1 << 6) | (1 << 15)),
                (self.target.daimon_id, (1 << 14) | (1 << 18) | (1 << 34)),
            ):
                effective = self.driver.effective_permissions(
                    guild=guild,
                    overwrites=objects(category.get("permission_overwrites")),
                    user_id=user_id,
                    api_guild_id=self.target.guild_id,
                )
                if effective & needed != needed:
                    raise ValueError(
                        "QA category lacks channel/thread/embed/attachment permissions"
                    )
        self.driver.set_role("user")
        self.sweep_orphans()
        if self.env == "staging":
            self.driver.cmd_warm(argparse.Namespace(url=self.target.warm_url, timeout=90))

    def create_channel(self, name: str) -> str:
        self.driver.set_role("user")
        channel = obj(
            self.driver.call(
                "POST",
                f"/guilds/{self.target.guild_id}/channels",
                body={
                    "name": name[:100],
                    "type": 0,
                    "parent_id": self.target.category_id,
                    "topic": CHANNEL_MARKER,
                },
            )
        )
        channel_id = str(channel["id"])
        self.owned.add(channel_id)
        if not self.parent:
            self.parent = channel_id
        return channel_id

    def _owned(self, channel: str) -> None:
        if channel not in self.owned | self.threads:
            raise ValueError("refusing to write outside a channel created by this run")

    def delete_channel(self, channel: str) -> None:
        self._owned(channel)
        self.driver.set_role("user")
        for attempt in range(3):
            try:
                self.driver.call("DELETE", f"/channels/{channel}")
                break
            except (Exception, SystemExit):
                if attempt == 2:
                    raise
                time.sleep(self.config.delete_retry_s * (attempt + 1))
        self.owned.discard(channel)

    def sweep_orphans(self) -> None:
        channels = objects(self.driver.call("GET", f"/guilds/{self.target.guild_id}/channels"))
        swept = 0
        for channel in channels:
            identity = str(channel.get("id", ""))
            if (
                channel.get("parent_id") != self.target.category_id
                or not str(channel.get("name", "")).startswith("qa-")
                or channel.get("topic") != CHANNEL_MARKER
                or not identity.isdigit()
            ):
                continue
            created = ((int(identity) >> 22) + 1420070400000) / 1000
            if utcnow().timestamp() - created < self.config.orphan_after_s:
                continue
            if swept >= 20:
                raise Pending("stale QA channel sweep reached its bounded limit")
            self.owned.add(identity)
            self.delete_channel(identity)
            swept += 1

    def verify_model(self, channel: str) -> None:
        from qa.live.model_probe import ModelEvidence

        self._owned(channel)
        parent = channel if channel in self.owned else self.thread_parents.get(channel)
        if not parent:
            raise Pending("thread has no verified QA parent for model readback")
        if not self.target.model_probe or not self.target.qa_agent_name:
            raise Pending("read-only deployment model probe and QA agent name are required")
        request = {
            "guild_id": self.target.guild_id,
            "channel_id": parent,
            "category_id": self.target.category_id,
        }
        for attempt in range(2):
            try:
                response = subprocess.run(
                    self.target.model_probe,
                    input=json.dumps(request),
                    capture_output=True,
                    text=True,
                    timeout=60,
                    check=False,
                )
            except (OSError, subprocess.TimeoutExpired):
                if attempt:
                    raise
                time.sleep(2)
                continue
            if not response.returncode:
                break
            if attempt:
                raise RuntimeError(
                    f"read-only deployment model probe exited {response.returncode}; "
                    f"stdout={redact(response.stdout)}; stderr={redact(response.stderr)}"
                )
            time.sleep(2)
        else:
            raise RuntimeError("read-only deployment model probe did not finish")
        evidence = ModelEvidence.model_validate_json(response.stdout)
        if (
            evidence.guild_id != self.target.guild_id
            or evidence.channel_id != parent
            or evidence.agent_name != self.target.qa_agent_name
            or not evidence.agent_id
            or not self.config.models.accepts(self.target.backend, evidence.model, self.env)
            or (self.env == "prod" and not evidence.channel_pinned)
        ):
            raise ValueError(
                "QA channel agent is not a verified cheap-model pin (Haiku for Claude)"
            )

    def send(
        self,
        channel: str,
        step: Step,
        *,
        mention: bool,
        reply_message_id: str | None = None,
    ) -> str:
        self._owned(channel)
        self.driver.set_role(step.role)
        baseline = self.driver.messages(channel, after=None, limit=100)
        sent_at = utcnow()
        content = (f"<@{self.target.daimon_id}> " if mention else "") + (step.text or "")
        payload: Message = {"content": content}
        if reply_message_id:
            payload["message_reference"] = {"message_id": reply_message_id, "channel_id": channel}
        if step.file and reply_message_id:
            raise Pending("file with reply reference is not yet supported by qa.py")
        pending = f"pending-{uuid.uuid4().hex}" if step.do == "thread_reply" else None
        if pending is not None:
            # Register the successor boundary BEFORE the POST: Discord can accept
            # the trigger while its receipt is delayed, and the predecessor's
            # watcher must not settle on this follow-up's messages meanwhile.
            # Until the real trigger id is known, the send time bounds it.
            with self.overlap_lock:
                self._link(pending, channel, sent_at, followup=True)
        try:
            message_id = self._post(channel, step, content, payload)
        except BaseException:
            if pending is not None:
                with self.overlap_lock:
                    self._unlink(pending)
            raise
        self.baselines[message_id] = {fingerprint(m) for m in baseline}
        self.baseline_ids[message_id] = {str(m.get("id")) for m in baseline}
        if pending is not None:
            # A Daimon card still working when the follow-up is posted proves
            # an in-flight predecessor, even if no watcher is collecting it.
            with self.overlap_lock:
                self.inflight[message_id] = [
                    m
                    for m in baseline
                    if str(obj(m.get("author")).get("id")) == self.target.daimon_id
                    and self.classify(m) == "working"
                ]
                self._rename(pending, message_id)
        self.driver.set_role("user")
        return message_id

    def _post(self, channel: str, step: Step, content: str, payload: Message) -> str:
        if step.file:
            # Reuse qa.py's multipart upload; only the emitted message ID is captured.
            import contextlib
            import io

            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                self.driver.cmd_say(
                    argparse.Namespace(channel=channel, text=content, file=step.file)
                )
            message_id = output.getvalue().strip()
        else:
            result = obj(
                self.driver.call(
                    "POST",
                    f"/channels/{channel}/messages",
                    body=payload,
                )
            )
            message_id = str(result["id"])
        if not message_id.isdigit():
            raise ValueError("driver did not return a Discord message id")
        return message_id

    def _unlink(self, trigger_id: str) -> None:
        """Roll back a pre-POST link whose follow-up was never sent. Lock held."""
        for prior in self.predecessors.pop(trigger_id, []):
            self.successors[prior.trigger_id] = [
                link for link in self.successors.get(prior.trigger_id, []) if link[0] != trigger_id
            ]

    def _rename(self, pending: str, trigger_id: str) -> None:
        """Rekey a pre-POST link to the posted trigger id. Lock held."""
        for prior in self.predecessors.pop(pending, []):
            self.predecessors.setdefault(trigger_id, []).append(prior)
            self.successors[prior.trigger_id] = [
                (trigger_id, sent) if link == pending else (link, sent)
                for link, sent in self.successors.get(prior.trigger_id, [])
            ]

    def _link(self, trigger_id: str, channel: str, sent_at: datetime, *, followup: bool) -> None:
        """Link a trigger to every turn still unfinished in the thread it was sent to.

        Called with `overlap_lock` held. A thread follow-up (`followup`) links to
        in-thread predecessors too; a turn otherwise links only to the parent
        mention whose thread it was sent into, so in-thread bursts are unchanged.
        """
        for prior in self.collected:
            if prior.trigger_id == trigger_id:
                continue
            if channel == prior.channel_id and not followup:
                continue
            if channel not in {prior.thread_id, prior.trigger_id}:
                continue
            if prior.ended_at is not None and prior.ended_at <= sent_at:
                continue
            if prior not in self.predecessors.get(trigger_id, []):
                self.predecessors.setdefault(trigger_id, []).append(prior)
                self.successors.setdefault(prior.trigger_id, []).append((trigger_id, sent_at))

    def _link_overlaps(self, turn: Turn) -> None:
        with self.overlap_lock:
            followup = turn.trigger_id in self.inflight
            self._link(turn.trigger_id, turn.channel_id, turn.started_at, followup=followup)
            if turn not in self.collected:
                self.collected.append(turn)

    @staticmethod
    def _trigger_time(turn: Turn) -> datetime:
        return message_created_at({"id": turn.trigger_id}) or turn.started_at

    def _boundary(self, successor: Turn, messages: list[Message]) -> datetime | None:
        return self._boundary_at(self._trigger_time(successor), messages)

    def _boundary_at(self, start: datetime, messages: list[Message]) -> datetime | None:
        """Creation time of the follow-up's first card, if positively observed.

        The product runs a thread's turns serially: a queued follow-up's card is
        created only after its predecessor finishes. The boundary is the first
        card created after the follow-up trigger that was observed working and
        that postdates the finalization of every pre-trigger predecessor card.
        A predecessor card still working means no follow-up card can exist yet.
        """
        finalized = start
        for message in messages:
            created = message_created_at(message)
            if created is None or created >= start:
                continue
            if self.classify(message) == "working":
                return None
            edited = message.get("edited_timestamp")
            if isinstance(edited, str):
                stamp = datetime.fromisoformat(edited.replace("Z", "+00:00"))
                finalized = max(finalized, stamp)
        cards = [
            created
            for m in messages
            if (created := message_created_at(m)) is not None
            and created >= finalized
            and str(m.get("id")) in self.ever_working
        ]
        return min(cards) if cards else None

    def _attribute(self, turn: Turn, messages: list[Message]) -> list[Message]:
        """Partition one overlapping thread stream between predecessor and follow-up."""
        with self.overlap_lock:
            self.ever_working.update(
                str(m.get("id")) for m in messages if self.classify(m) == "working"
            )
            predecessors = list(self.predecessors.get(turn.trigger_id, []))
            successors = list(self.successors.get(turn.trigger_id, []))
            inflight = list(self.inflight.get(turn.trigger_id, []))
        if predecessors or inflight:
            start = self._trigger_time(turn)
            # The predecessor's own latest view supplies its card even when the
            # follow-up's time-window read no longer lists it.
            pool = {str(m.get("id")): m for m in inflight}
            pool.update({str(m.get("id")): m for p in predecessors for m in p.messages})
            pool.update({str(m.get("id")): m for m in messages})
            boundary = self._boundary(turn, list(pool.values()))
            if boundary is None:
                return []
            messages = [
                m
                for m in messages
                if (created := message_created_at(m)) is not None
                and created >= start
                and created >= boundary
            ]
        for trigger_id, sent_at in successors:
            start = message_created_at({"id": trigger_id}) or sent_at
            boundary = self._boundary_at(start, messages)
            messages = [
                m
                for m in messages
                if (created := message_created_at(m)) is None
                or created < start
                or boundary is None
                or created < boundary
            ]
        return messages

    def _unsettled_predecessor(self, turn: Turn) -> bool:
        with self.overlap_lock:
            return any(not p.settled for p in self.predecessors.get(turn.trigger_id, []))

    def _finish_overlap(self, turn: Turn) -> None:
        with self.overlap_lock:
            predecessors = self.predecessors.get(turn.trigger_id, [])
            if predecessors and not turn.messages:
                # No follow-up card was positively observed: messages after its
                # trigger cannot be split between the two turns.
                start = self._trigger_time(turn)
                for prior in predecessors:
                    late = [
                        m
                        for m in prior.messages
                        if (created := message_created_at(m)) is not None and created >= start
                    ]
                    if late:
                        reason = (
                            "overlapping follow-up evidence unattributed: no follow-up card "
                            "was observed after the predecessor finished"
                        )
                        prior.attribution_pending = reason
                        turn.attribution_pending = reason

    def collect(self, turn: Turn, timeout: float) -> None:
        self._link_overlaps(turn)
        try:
            self._collect(turn, timeout)
        finally:
            self._finish_overlap(turn)

    def _collect(self, turn: Turn, timeout: float) -> None:
        # An end timestamp bounds evidence; only terminal stability proves it complete.
        turn.settled = False
        self._owned(turn.channel_id)
        self.driver.set_role("user")
        turn.guild_id = self.target.guild_id
        trigger_at = message_created_at({"id": turn.trigger_id}) or turn.started_at
        deadline = time.monotonic() + timeout
        stable_since: float | None = None
        previous = ""
        progress_snapshots = {
            fingerprint(obj(row.get("message"))) for row in turn.progress_text_history
        }
        while time.monotonic() < deadline:
            # Sample acknowledgements before the slower message/thread reads.
            # Keep history: successful turns remove their transient reactions.
            trigger = obj(
                self.driver.call("GET", f"/channels/{turn.channel_id}/messages/{turn.trigger_id}")
            )
            turn.trigger_reactions = []
            for reaction in objects(trigger.get("reactions")):
                emoji = obj(reaction.get("emoji"))
                name = str(emoji.get("name", ""))
                if emoji.get("id"):
                    name += ":" + str(emoji["id"])
                users = objects(
                    self.driver.call(
                        "GET",
                        f"/channels/{turn.channel_id}/messages/{turn.trigger_id}/reactions/"
                        f"{urllib.parse.quote(name, safe='')}?limit=100",
                    )
                )
                if any(u.get("id") == self.target.daimon_id for u in users):
                    turn.trigger_reactions.append(reaction)
            reaction_elapsed = max(0, (utcnow() - trigger_at).total_seconds())
            turn.trigger_reaction_history.append(
                {
                    "elapsed_s": reaction_elapsed,
                    "reactions": list(turn.trigger_reactions),
                }
            )
            if turn.trigger_reactions and turn.first_visible_s is None:
                turn.first_visible_s = reaction_elapsed
                turn.first_visible_evidence = {
                    "source": "reaction_observed",
                    "elapsed_s": reaction_elapsed,
                }
            candidates = self.driver.turn_messages(
                turn.channel_id,
                after=turn.trigger_id,
                daimon_id=self.target.daimon_id,
            )
            # Poll membership: every card listed working in this poll shares
            # this listing time, taken before any slow direct card read.
            listed_at = utcnow()
            turn.baseline_message_ids = sorted(self.baseline_ids.get(turn.trigger_id, set()))
            raw = self.driver.messages(turn.channel_id, after=None, limit=100)
            if self.driver.exists(turn.trigger_id):
                raw.extend(self.driver.messages(turn.trigger_id, after=None, limit=100))
            identity_authors = {
                str(obj(m.get("author"))["id"])
                for m in raw
                if m.get("webhook_id")
                and obj(m.get("author")).get("id")
                and str(m.get("application_id")) == self.target.daimon_id
            }
            for author_id in identity_authors:
                candidates.extend(
                    self.driver.turn_messages(
                        turn.channel_id,
                        after=turn.trigger_id,
                        daimon_id=author_id,
                    )
                )
            candidates = list({str(m.get("id")): m for m in candidates}.values())
            messages = [
                m
                for m in candidates
                if fingerprint(m) not in self.baselines.get(turn.trigger_id, set())
            ]
            messages = self._attribute(turn, messages)
            elapsed = (utcnow() - turn.started_at).total_seconds()
            for message in messages:
                event = message_visible_at(
                    message,
                    trigger_at,
                    reused=str(message.get("id")) in self.baseline_ids.get(turn.trigger_id, set()),
                )
                if event:
                    timestamp, source = event
                    visible_s = max(0, (timestamp - trigger_at).total_seconds())
                    if turn.first_visible_s is None or visible_s < turn.first_visible_s:
                        turn.first_visible_s = visible_s
                        turn.first_visible_evidence = {
                            "source": source,
                            "message_id": str(message.get("id", "")),
                            "timestamp": timestamp.isoformat(),
                            "trigger_timestamp": trigger_at.isoformat(),
                            "elapsed_s": visible_s,
                        }
            header_pattern = r"^-#\s+" + re.escape(self.target.qa_agent_name or "") + r"\s*$"
            for message in messages if self.target.qa_agent_name else []:
                for match in re.finditer(
                    header_pattern, str(message.get("content") or ""), re.MULTILINE
                ):
                    header: Message = {
                        "message_id": str(message.get("id")),
                        "line": match[0].strip(),
                    }
                    if header not in turn.agent_subtext_headers:
                        turn.agent_subtext_headers.append(header)
            turn.messages = messages
            turn.parent_messages = [m for m in messages if str(m.get("channel_id")) in self.owned]
            thread_ids = {
                str(m["channel_id"])
                for m in messages
                if m.get("channel_id") and str(m.get("channel_id")) not in self.owned
            }
            if thread_ids:
                if len(thread_ids) != 1:
                    raise ValueError("turn unexpectedly answered in multiple threads")
                observed_thread = next(iter(thread_ids))
                self.threads.add(observed_thread)
                parent = (
                    turn.channel_id
                    if turn.channel_id in self.owned
                    else self.thread_parents.get(turn.channel_id)
                )
                if parent:
                    self.thread_parents[observed_thread] = parent
                turn.thread_id = observed_thread
            turn.verdicts = [self.classify(m) for m in messages]
            for message, verdict in zip(messages, turn.verdicts, strict=True):
                # Every positively classified working card is sampled on every
                # poll, edited or not: a card later converted into an answer
                # chunk needs proof it ran this turn (chunks_gap_max_s).
                if verdict == "working":
                    self.sample_running_card(turn, message, listed_at=listed_at)

            observed_at = utcnow()
            observed_s = max(0, (observed_at - trigger_at).total_seconds())
            if turn.progress_first_poll_s is None:
                turn.progress_first_poll_s = observed_s
            turn.progress_observed_until_s = observed_s
            for message, verdict in zip(messages, turn.verdicts, strict=True):
                snapshot = fingerprint(message)
                # A V2 card the driver read (notice, error, stop) has a known
                # state; an unread one ("empty") or an unflagged one does not.
                unknown_components = (
                    bool(component_text(message))
                    and not message.get("embeds")
                    and not (is_v2_card(message) and verdict != "empty")
                )
                if (
                    verdict in {"working", "other_embed"} or unknown_components
                ) and snapshot not in progress_snapshots:
                    # Content may disappear on a final card edit. Freeze it at
                    # the actual poll time; a snowflake cannot date edited text.
                    frozen = obj(json.loads(json.dumps(message)))
                    turn.progress_text_history.append(
                        {
                            "message": frozen,
                            "classification": "component_state_unknown"
                            if unknown_components
                            else verdict,
                            "observed_at": observed_at.isoformat(),
                            "elapsed_s": observed_s,
                        }
                    )
                    progress_snapshots.add(snapshot)
            if "working" in turn.verdicts and turn.progress_seen_s is None:
                turn.progress_seen_s = elapsed
            terminal = bool(messages) and all(v in self.driver.TERMINAL for v in turn.verdicts)
            current = json.dumps(messages, sort_keys=True)
            if terminal and self._unsettled_predecessor(turn):
                # A follow-up cannot prove terminal stability before its
                # predecessor has claimed its own late messages.
                terminal = False
            if terminal:
                if turn.done_s is None:
                    turn.done_s = elapsed
                if current != previous or stable_since is None:
                    stable_since = time.monotonic()
                if time.monotonic() - stable_since >= self.config.settle_s:
                    turn.ended_at = utcnow()
                    turn.settled = True
                    return
            else:
                turn.done_s = None
                stable_since = None
            previous = current
            time.sleep(min(self.config.poll_interval_s, max(0, deadline - time.monotonic())))
        turn.ended_at = utcnow()
        raise WatchTimeout("watch timed out; collected last messages, no terminal proof")

    def sample_running_card(
        self, turn: Turn, message: Message, *, listed_at: datetime | None = None
    ) -> None:
        """Read the actual card each poll, including unchanged and never-edited cards.

        `listed_at` is when the poll's listing showed the card working; it is
        recorded separately from the snapshot time so a slow direct read can't
        erase the known running start, and it identifies poll membership. A
        failed or mismatched readback is kept as card-specific unavailable
        evidence, and a card that raced to terminal before its direct read is
        kept as its observed end; neither carries a payload or counts as an edit.
        """
        listed = listed_at or utcnow()
        channel = str(message.get("channel_id") or turn.thread_id or turn.channel_id)
        self._owned(channel)
        identity = str(message.get("id") or "")
        if not identity:
            raise Pending("running card has no message identity")
        unavailable: str | None = None
        row: Message = {}
        try:
            row = obj(self.driver.call("GET", f"/channels/{channel}/messages/{identity}"))
        except (Exception, SystemExit) as exc:
            unavailable = "running card readback unavailable: " + type(exc).__name__
        if unavailable is None and (
            str(row.get("id")) != identity or str(row.get("channel_id")) != channel
        ):
            unavailable = "running card readback did not match the owned message"
        observed = utcnow()
        sample: Message = {
            "message_id": identity,
            "phase": "running",
            "listed_at": listed.isoformat(),
            "observed_at": observed.isoformat(),
            "elapsed_s": (observed - turn.started_at).total_seconds(),
            "poll_interval_s": self.config.poll_interval_s,
        }
        if unavailable is not None:
            turn.card_history.append({**sample, "unavailable": unavailable})
            return
        # A card can become terminal between the list read and this direct read:
        # it was running at `listed_at` and had ended by `observed_at`.
        if self.classify(row) != "working":
            turn.card_history.append({**sample, "ended": True})
            return
        turn.card_history.append(
            {
                **sample,
                "edited_timestamp": row.get("edited_timestamp"),
                "message": json.loads(json.dumps(row)),
            }
        )

    def current_messages(self, turn: Turn) -> list[Message]:
        """Refresh only recorded bot messages inside this run's owned channels."""
        if not turn.messages:
            raise Pending("no recorded messages to refresh")
        rows: list[Message] = []
        for message in turn.messages:
            channel = str(message.get("channel_id") or turn.thread_id or turn.channel_id)
            self._owned(channel)
            identity = str(message.get("id") or "")
            if not identity:
                raise Pending("recorded message has no identity")
            row = obj(self.driver.call("GET", f"/channels/{channel}/messages/{identity}"))
            if str(row.get("id")) != identity:
                raise Pending("message refresh returned no matching evidence")
            rows.append(row)
        return rows

    def created_threads(self, turns: list[Turn]) -> set[str]:
        """Probe every trigger, including threads with no Daimon messages."""
        identities = {turn.thread_id for turn in turns if turn.thread_id}
        for turn in turns:
            self._owned(turn.channel_id)
            path = f"/channels/{turn.trigger_id}"
            try:
                row = obj(self.driver.call("GET", path))
            except SystemExit as exc:
                if str(exc).startswith(f"HTTP 404 on GET {path}:"):
                    continue
                raise Pending("thread inventory read unavailable") from None
            except Exception as exc:
                raise Pending("thread inventory read unavailable") from exc
            if (
                str(row.get("id")) != turn.trigger_id
                or row.get("type") not in {10, 11, 12}
                or str(row.get("parent_id")) != turn.channel_id
            ):
                raise Pending("thread inventory returned incomplete or mismatched evidence")
            identities.add(turn.trigger_id)
        return identities

    def channel_messages(self, turn: Turn) -> list[Message]:
        self._owned(turn.channel_id)
        if not turn.settled or turn.ended_at is None:
            raise Pending("channel history requires a settled reference turn")
        observation_start = turn.ended_at
        reference_ids = {str(row.get("id")) for row in turn.messages}
        observed: dict[str, Message] = {}
        for channel in self.owned | self.threads:
            self._owned(channel)
            rows = self.driver.messages(channel, after=None, limit=100)
            if len(rows) >= 100:
                raise Pending("channel history exceeds bounded observation")
            for row in rows:
                created = message_created_at(row)
                if (
                    row.get("type", 0) in {0, 19}
                    and (
                        obj(row.get("author")).get("id") == self.target.daimon_id
                        or str(row.get("application_id")) == self.target.daimon_id
                    )
                    and created is not None
                    and created > observation_start
                    and str(row.get("id")) not in reference_ids
                ):
                    observed[str(row.get("id"))] = row
        return list(observed.values())

    def react(self, channel: str, message: str, emoji: str) -> None:
        self._owned(channel)
        self.driver.set_role("user")
        self.driver.call(
            "PUT",
            f"/channels/{channel}/messages/{message}/reactions/"
            f"{urllib.parse.quote(emoji, safe='')}/@me",
        )

    def admin(self, step: Step, channel: str) -> None:
        self._owned(channel)
        if self.env != "staging":
            raise ValueError("admin and restart actions are forbidden in production")
        tool = "restart_workers" if step.do == "restart_workers" else (step.tool or "")
        command = self.config.admin_hooks.get(tool)
        if not command:
            raise Pending(f"staging admin hook is not configured: {tool}")
        context = {
            "guild_id": self.target.guild_id,
            "channel_id": channel,
            "role": step.role,
            "args": step.args,
            "allow_fail": step.allow_fail,
            "allow_fail_pattern": step.allow_fail_pattern,
            "allow_fail_exit_codes": step.allow_fail_exit_codes,
        }
        result = subprocess.run(
            command,
            input=json.dumps(context),
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        if result.returncode:
            raise RuntimeError("configured staging admin hook failed")
        if result.stdout.strip():
            data = cast(JsonValue, json.loads(result.stdout))
            exit_code = obj(data).get("exit_code", 0)
            if type(exit_code) is not int or exit_code < 0:
                raise ValueError("admin hook must return a nonnegative CLI exit_code")
            if exit_code:
                output = obj(data).get("stdout", "")
                stderr = obj(data).get("stderr", "")
                if (
                    isinstance(output, str)
                    and isinstance(stderr, str)
                    and TRANSPORT_FAILURE.search(output + "\n" + stderr)
                ):
                    raise RuntimeError("staging CLI command reported a transport failure")
                if (
                    not step.allow_fail
                    or exit_code not in step.allow_fail_exit_codes
                    or not step.allow_fail_pattern
                    or not isinstance(output, str)
                    or not isinstance(stderr, str)
                    or not (output + stderr).strip()
                    or not re.search(step.allow_fail_pattern, output + "\n" + stderr, re.MULTILINE)
                ):
                    raise RuntimeError(
                        "staging CLI command failed without expected refusal evidence"
                    )
                return
            bindings = obj(data).get("context", {})
            if not isinstance(bindings, dict) or any(
                not isinstance(v, str) for v in bindings.values()
            ):
                raise ValueError("admin hook context must be string bindings")
            self.bindings.update(cast(dict[str, str], bindings))

    def cli_read(self, command: str) -> str:
        import re
        import shlex

        if self.env != "staging":
            raise Pending("CLI readback is staging-only")
        try:
            tokens = shlex.split(command)
        except ValueError as exc:
            raise Pending("CLI readback command is malformed") from exc
        if (
            len(tokens) != 6
            or tokens[:3] != ["daimon", "agents", "--guild"]
            or tokens[3] != self.target.guild_id
            or tokens[4] != "get"
            or re.fullmatch(r"qa-[a-z0-9-]{1,96}", tokens[5]) is None
        ):
            raise Pending("CLI readback only supports this QA guild's agents get")
        hook = self.config.admin_hooks.get("cli_check")
        if not hook:
            raise Pending("read-only staging CLI hook is not configured")
        try:
            response = subprocess.run(
                hook,
                input=json.dumps(
                    {"guild_id": self.target.guild_id, "argv": tokens, "read_only": True}
                ),
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise Pending(f"read-only staging CLI hook unavailable: {type(exc).__name__}") from exc
        if response.returncode:
            raise Pending(f"read-only staging CLI hook exited {response.returncode}")
        if len(response.stdout.encode("utf-8")) > 131072:
            raise Pending("CLI readback exceeds bounded observation")
        return redact(response.stdout)

    def deployment_quiet(self) -> Message:
        if self.env != "staging":
            raise Pending("deployment quiet gate is staging-only")
        return QuietGate().wait()

    def deployment_image(self) -> str:
        if self.env != "staging":
            raise Pending("deployment observation is staging-only")
        hook = self.target.deployment_probe
        if not hook:
            raise Pending("read-only staging deployment probe is not configured")
        try:
            response = subprocess.run(
                hook,
                input=json.dumps(
                    {"guild_id": self.target.guild_id, "env": "staging", "read_only": True}
                ),
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            if response.returncode:
                raise Pending("staging workers are not ready for observation")
            if len(response.stdout) > 16384:
                raise Pending("deployment probe exceeded its evidence bound")
            data = obj(cast(JsonValue, json.loads(response.stdout)))
            image = data.get("image")
            if not isinstance(image, str) or re.fullmatch(r"[a-f0-9]{40}", image) is None:
                raise Pending(
                    "deployment probe requires one verified full image SHA for all workers"
                )
            workers = obj(data.get("workers"))
            # Deploys overlap the Discord containers, so compose numbers the
            # surviving one -1, -2, -3...; the other services keep -1.
            if sorted(
                re.sub(r"^daimon-discord-\d+$", "daimon-discord-N", name) for name in workers
            ) != [
                "daimon-discord-N",
                "daimon-scheduler-1",
                "daimon-slack-1",
                "daimon-teams-1",
            ] or any(value != image for value in workers.values()):
                raise Pending("deployment probe found missing or mixed worker images")
            return image
        except (OSError, subprocess.TimeoutExpired, ValueError) as exc:
            raise Pending("read-only deployment probe unavailable") from exc

    def deployment_events(self, start: datetime, end: datetime, turns: list[Turn]) -> list[Message]:
        if self.env != "staging":
            return []
        delay = self.config.log_ingestion_delay_s - (utcnow() - end).total_seconds()
        if delay > 0:
            time.sleep(delay)
        message_ids = {
            str(message["id"]) for turn in turns for message in turn.messages if message.get("id")
        }
        events = [log_scope("event", "discord.draining")]
        if message_ids:
            messages = " OR ".join(log_scope("message_id", mid) for mid in sorted(message_ids))
            orphans = " OR ".join(
                log_scope("event", event)
                for event in (
                    "turn.card_orphan_retirement_issued",
                    "turn.card_orphan_retirement_completed",
                )
            )
            events.append(f"(({orphans}) AND ({messages}))")
        query = (
            f"timestamp>={json.dumps(start.isoformat())} AND "
            f"timestamp<={json.dumps(end.isoformat())} AND ({' OR '.join(events)})"
        )
        evidence: list[Message] = []
        for row in self._read_logs(query):
            payload = obj(row.get("jsonPayload"))
            event = payload.get("event")
            stamp = str(payload.get("timestamp") or row.get("timestamp") or "")
            try:
                at = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            except ValueError as exc:
                raise Pending("deployment event timestamp is unavailable") from exc
            if at.tzinfo is None or not start <= at <= end:
                continue
            if event == "discord.draining":
                affects = any(turn.started_at <= at <= (turn.ended_at or end) for turn in turns)
            elif (
                event
                in {"turn.card_orphan_retirement_issued", "turn.card_orphan_retirement_completed"}
                and str(payload.get("message_id")) in message_ids
            ):
                affects = True
            else:
                continue
            evidence.append(
                {
                    **{
                        key: payload[key]
                        for key in ("event", "rid", "thread_id", "message_id", "turn_id", "source")
                        if key in payload
                    },
                    "timestamp": stamp,
                    "affects_turn": affects,
                }
            )
        return evidence

    def logs(self, assertion: Assertion, turn: Turn) -> list[Message]:
        if not turn.thread_id or not turn.ended_at:
            raise Pending("logs require a thread id and bounded turn window")
        self._wait_for_logs(turn)
        window = " AND ".join(
            [
                f"timestamp>={json.dumps(turn.started_at.isoformat())}",
                f"timestamp<={json.dumps(turn.ended_at.isoformat())}",
            ]
        )
        thread_scope = log_scope("thread_id", turn.thread_id)
        anchors = [
            row
            for row in self._read_logs(f"{window} AND {thread_scope}")
            if str(obj(row.get("jsonPayload")).get("thread_id")) == turn.thread_id
        ]
        # Core preparation events carry rid but no thread_id. Discover that rid only
        # through this turn's thread-scoped logs, never through an unscoped event search.
        rids = {
            str(obj(row.get("jsonPayload"))["rid"])
            for row in anchors
            if obj(row.get("jsonPayload")).get("rid")
        }
        scope = " OR ".join([thread_scope, *[log_scope("rid", rid) for rid in sorted(rids)]])
        if assertion.kind == "log_absent" and not rids:
            raise Pending("no request-correlated logs; event absence is unproven")
        query = f"{window} AND ({scope}) AND {log_scope('event', assertion.event or '')}"
        rows = self._read_logs(query)
        return [
            row
            for row in rows
            if obj(row.get("jsonPayload")).get("event") == assertion.event
            and (
                str(obj(row.get("jsonPayload")).get("thread_id")) == turn.thread_id
                or str(obj(row.get("jsonPayload")).get("rid")) in rids
            )
            and all(
                obj(row.get("jsonPayload")).get(key) == value
                for key, value in assertion.fields.items()
            )
        ]

    def _wait_for_logs(self, turn: Turn) -> None:
        if turn.ended_at:
            delay = self.config.log_ingestion_delay_s - (utcnow() - turn.ended_at).total_seconds()
            if delay > 0:
                time.sleep(delay)

    def _read_logs(self, query: str) -> list[Message]:
        try:
            result = subprocess.run(
                [
                    "gcloud",
                    "logging",
                    "read",
                    query,
                    f"--project={self.target.project}",
                    "--format=json",
                    "--limit=1000",
                    "--order=asc",
                    "--quiet",
                ],
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise Pending("Cloud Logging query is unavailable") from exc
        if result.returncode:
            raise Pending("Cloud Logging query failed; absence is unproven")
        try:
            decoded = cast(JsonValue, json.loads(result.stdout))
            if not isinstance(decoded, list) or any(not isinstance(row, dict) for row in decoded):
                raise ValueError("expected log record array")
            rows = objects(decoded)
        except ValueError as exc:
            raise Pending("Cloud Logging returned malformed evidence") from exc
        if len(rows) >= 1000:
            raise Pending("Cloud Logging results were truncated")
        for row in rows:
            wrapped = obj(row.get("jsonPayload")).get("message")
            if isinstance(wrapped, str):
                try:
                    payload = json.loads(wrapped)
                except ValueError as exc:
                    raise Pending("Cloud Logging contained malformed wrapped evidence") from exc
                if not isinstance(payload, dict):
                    raise Pending("Cloud Logging contained invalid wrapped evidence")
                row["jsonPayload"] = payload
        return rows

    async def _query(self, sql: str, params: dict[str, object] | None = None) -> JsonValue:
        import re

        if not re.match(r"(?is)^\s*(?:SELECT|WITH)\b", sql):
            raise Pending("db_check permits only SELECT/WITH queries")
        url = os.environ.get(self.target.database_env)
        if not url:
            raise Pending(f"read-only database unavailable: {self.target.database_env}")
        if not url.startswith(("postgresql://", "postgresql+asyncpg://")):
            raise Pending("QA evidence database must be PostgreSQL")
        engine = create_async_engine(url.replace("postgresql://", "postgresql+asyncpg://"))
        try:
            async with engine.begin() as conn:
                await conn.execute(text("SET TRANSACTION READ ONLY"))
                await conn.execute(text("SET LOCAL statement_timeout = '15000ms'"))
                rows = await conn.execute(text(sql), params or {})
                return cast(
                    JsonValue,
                    json.loads(
                        json.dumps(
                            [dict(row) for row in rows.mappings()],
                            default=str,
                        )
                    ),
                )
        finally:
            await engine.dispose()

    def db_check(self, sql: str, turn: Turn | None = None) -> JsonValue:
        if "{headless." in sql:
            raise Pending("headless SQL context is not available")
        params: dict[str, object] = {"guild_id": self.target.guild_id, "channel_id": self.parent}
        if turn:
            params.update(thread_id=turn.thread_id, trigger_message_id=turn.trigger_id)
        if ":tenant_id" in sql:
            tenants = objects(
                asyncio.run(
                    self._query(
                        "SELECT id FROM tenants WHERE platform = 'discord' "
                        "AND external_id = :guild",
                        {"guild": self.target.guild_id},
                    )
                )
            )
            if len(tenants) != 1:
                raise Pending("QA tenant is not uniquely resolved")
            params["tenant_id"] = tenants[0]["id"]
        try:
            result = asyncio.run(self._query(sql, params))
        except Pending:
            raise
        except Exception as exc:
            raise Pending(f"read-only SQL evidence unavailable: {type(exc).__name__}") from exc
        rows = objects(result)
        if len(rows) == 1 and len(rows[0]) == 1:
            return next(iter(rows[0].values()))
        return result

    def billing_evidence(self, turn: Turn) -> BillingEvidence:
        from daimon.core.ma_identity import derive_tenant_uuid

        if self.env != "staging" or turn.guild_id != self.target.guild_id:
            raise Pending("billing verification is restricted to the staging QA guild")
        self._owned(turn.channel_id)
        if not turn.settled or not turn.thread_id or not turn.ended_at:
            raise Pending("billing requires a settled turn with a bounded thread window")
        self._owned(turn.thread_id)
        if turn.trigger_id in self.billing_cache:
            return self.billing_cache[turn.trigger_id]
        command = self.target.billing_probe
        if not command:
            raise Pending("read-only deployment billing markup probe is not configured")
        try:
            probe = subprocess.run(
                command,
                input=json.dumps(
                    {"env": "staging", "guild_id": self.target.guild_id, "read_only": True}
                ),
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            if probe.returncode:
                raise Pending("read-only billing markup probe failed")
            data = obj(cast(JsonValue, json.loads(probe.stdout)))
            if data.get("guild_id") != self.target.guild_id or not data.get("source"):
                raise Pending("billing markup probe lacks scoped provenance")
            markup = amount(data.get("markup"))
            tenant = str(derive_tenant_uuid(platform="discord", workspace_id=self.target.guild_id))
            outcomes = objects(
                asyncio.run(
                    self._query(
                        "SELECT id,tenant_id,thread_id,session_id,started_at,ended_at,"
                        "usage_refs,model_calls "
                        "FROM turn_outcomes WHERE tenant_id=CAST(:tenant AS uuid) "
                        "AND thread_id=:thread "
                        "AND started_at>=:start AND started_at<=:end ORDER BY started_at",
                        {
                            "tenant": tenant,
                            "thread": turn.thread_id,
                            "start": turn.started_at,
                            "end": turn.ended_at,
                        },
                    )
                )
            )
            if len(outcomes) != 1:
                raise Pending("billing turn outcome is missing or ambiguous")
            outcome = outcomes[0]
            if (
                str(outcome.get("tenant_id")) != tenant
                or outcome.get("thread_id") != turn.thread_id
            ):
                raise Pending("billing outcome scope does not match the QA turn")
            for field in ("started_at", "ended_at"):
                timestamp = datetime.fromisoformat(
                    str(outcome.get(field) or "").replace("Z", "+00:00")
                )
                if timestamp.tzinfo is None or not turn.started_at <= timestamp <= turn.ended_at:
                    raise Pending("billing outcome window does not match the QA turn")
            request_refs(outcome)
            if not outcome.get("id"):
                raise Pending("billing outcome identity is unavailable")
            requests = objects(
                asyncio.run(
                    self._query(
                        "SELECT u.id,u.tenant_id,u.channel_id,u.managed_session_id,"
                        "u.event_id,u.model,"
                        "u.input_tokens,u.output_tokens,u.cache_creation_input_tokens,u.cache_read_input_tokens,"
                        "l.id AS ledger_id,l.tenant_id AS ledger_tenant,"
                        "l.channel_id AS ledger_channel,"
                        "l.delta_usd,l.reason AS ledger_reason,l.idempotency_key "
                        "FROM usage_events u LEFT JOIN tenant_ledger l ON l.tenant_id=u.tenant_id "
                        "AND l.idempotency_key='turn:' || u.managed_session_id "
                        "|| ':' || u.event_id "
                        "WHERE u.tenant_id=CAST(:tenant AS uuid) "
                        "AND EXISTS (SELECT 1 FROM turn_outcomes o,"
                        "jsonb_array_elements(o.usage_refs) ref WHERE o.id=CAST(:outcome AS uuid) "
                        "AND o.tenant_id=u.tenant_id AND ref->>'session_id'=u.managed_session_id "
                        "AND ref->>'event_id'=u.event_id) ORDER BY u.occurred_at,u.event_id",
                        {"tenant": tenant, "outcome": str(outcome["id"])},
                    )
                )
            )
            parent = self.thread_parents.get(turn.channel_id, turn.channel_id)
            if any(
                str(row.get("tenant_id")) != tenant
                or str(row.get("ledger_tenant")) != tenant
                or row.get("channel_id") != parent
                or row.get("ledger_channel") != parent
                for row in requests
            ):
                raise Pending("billing usage or ledger scope is missing or foreign")
            evidence = BillingEvidence(
                outcome, requests, markup, self.config.billing_rates, self.config.models
            )
            totals(evidence)
            turn.billing = {
                "outcome": outcome,
                "requests": cast(JsonValue, requests),
                "markup": str(markup),
                "markup_source": data.get("source"),
                "rates": {
                    model: schedule.model_dump(mode="json")
                    for model, schedule in self.config.billing_rates.items()
                },
            }
            self.billing_cache[turn.trigger_id] = evidence
            return evidence
        except Pending:
            raise
        except Exception as exc:
            raise Pending("read-only billing evidence unavailable: " + type(exc).__name__) from exc

    def usage(self, turn: Turn) -> Usage:
        footer = self._footer_usage(turn)
        if self.env == "staging" and not turn.thread_id and not turn.messages and turn.ended_at:
            try:
                skipped = self._skipped_usage(turn)
            except Pending:
                skipped = None
            if skipped:
                return skipped
        try:
            rows = objects(
                asyncio.run(
                    self._query(
                        "SELECT input_tokens, output_tokens, cache_read_input_tokens, "
                        "cache_creation_input_tokens, cost_usd, model_ids FROM turn_outcomes "
                        "WHERE thread_id = :thread AND started_at >= :start AND started_at <= :end "
                        "ORDER BY started_at",
                        {
                            "thread": turn.thread_id,
                            "start": turn.started_at,
                            "end": turn.ended_at or utcnow(),
                        },
                    )
                )
            )
            if len(rows) == 1:
                row = rows[0]
                models = row.get("model_ids")
                return Usage(
                    input_tokens=int(str(row["input_tokens"]))
                    if row.get("input_tokens") is not None
                    else None,
                    output_tokens=int(str(row["output_tokens"]))
                    if row.get("output_tokens") is not None
                    else None,
                    cache_read_input_tokens=int(str(row["cache_read_input_tokens"]))
                    if row.get("cache_read_input_tokens") is not None
                    else None,
                    cache_creation_input_tokens=int(str(row["cache_creation_input_tokens"]))
                    if row.get("cache_creation_input_tokens") is not None
                    else None,
                    usd=float(str(row["cost_usd"]))
                    if row.get("cost_usd") is not None
                    else footer.usd,
                    source="turn_outcomes+footer_rounded"
                    if row.get("cost_usd") is None and footer.usd is not None
                    else "turn_outcomes",
                    models=[str(m) for m in models] if isinstance(models, list) else [],
                )
        except Exception:
            pass
        return footer

    def _skipped_usage(self, turn: Turn) -> Usage | None:
        """Positive pre-admission evidence only; silence never proves a skip."""
        if not turn.ended_at or turn.guild_id != self.target.guild_id:
            return None
        self._wait_for_logs(turn)
        event = "turn.skipped.writers_none"
        query = " AND ".join(
            [
                f"timestamp>={json.dumps(turn.started_at.isoformat())}",
                f"timestamp<={json.dumps(turn.ended_at.isoformat())}",
                log_scope("event", event),
                log_scope("guild_id", turn.guild_id),
                log_scope("channel_id", turn.channel_id),
            ]
        )
        for row in self._read_logs(query):
            payload = obj(row.get("jsonPayload"))
            stamp = str(payload.get("timestamp") or row.get("timestamp") or "")
            try:
                at = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            except ValueError:
                continue
            if (
                payload.get("event") == event
                and str(payload.get("guild_id")) == turn.guild_id
                and str(payload.get("channel_id")) == turn.channel_id
                and at.tzinfo is not None
                and turn.started_at <= at <= turn.ended_at
            ):
                return Usage(
                    input_tokens=0,
                    output_tokens=0,
                    cache_read_input_tokens=0,
                    cache_creation_input_tokens=0,
                    usd=0,
                    source="pre-admission skip log",
                    skipped_reason=event,
                    skip_evidence={
                        "event": event,
                        "guild_id": turn.guild_id,
                        "channel_id": turn.channel_id,
                        "timestamp": stamp,
                    },
                )
        return None

    @staticmethod
    def _footer_usage(turn: Turn) -> Usage:
        # Older deployments retain tokens and price in the footer. Current ones only carry price.
        import re

        footers = "\n".join(text for m in turn.messages for text in footer_texts(m))
        cost = re.search(r"\$(\d+(?:\.\d+)?)\s+used", footers)
        tokens = re.search(r"([\d.]+)(k?) in / ([\d.]+)(k?) out", footers)
        old_cost = re.search(r"·\s*\$(\d+(?:\.\d+)?)", footers)
        if cost or old_cost:
            match = cost or old_cost
            assert match is not None
            return Usage(
                input_tokens=int(float(tokens[1]) * (1000 if tokens[2] else 1)) if tokens else None,
                output_tokens=int(float(tokens[3]) * (1000 if tokens[4] else 1))
                if tokens
                else None,
                usd=float(match[1]),
                source="footer_rounded",
            )
        return Usage()

    def thread_name(self, turn: Turn) -> str:
        if not turn.thread_id:
            raise Pending("no observed thread for name readback")
        self._owned(turn.thread_id)
        self.driver.set_role("user")
        metadata = obj(self.driver.call("GET", f"/channels/{turn.thread_id}"))
        parent = self.thread_parents.get(turn.thread_id)
        if (
            str(metadata.get("id")) != turn.thread_id
            or metadata.get("guild_id") != self.target.guild_id
            or metadata.get("parent_id") != parent
            or parent not in self.owned
            or metadata.get("type") != 11
            or not isinstance(metadata.get("name"), str)
        ):
            raise Pending("thread name readback did not match the owned QA thread")
        return str(metadata["name"])

    def classify(self, message: Message) -> str:
        return self.driver.classify(message)
