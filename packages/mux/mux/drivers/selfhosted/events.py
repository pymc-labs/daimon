"""Turn lifecycle over C3, with durable replay as the recovery authority."""

from __future__ import annotations

import asyncio
import logging
import random
import re
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Literal, Protocol, cast
from urllib.parse import urlencode
from uuid import NAMESPACE_URL, uuid5

from pydantic import JsonValue, ValidationError

from mux.contracts.actions import InputEvent, UserMessage, UserToolConfirmation, UserToolResult
from mux.contracts.events import (
    Event,
    ImagePart,
    NativePart,
    RequiredAction,
    RequiresActionPayload,
    TextPart,
    TurnEndedPayload,
    VideoPart,
)
from mux.contracts.ids import Page, PageRequest, ResourceRef, Scope, SkillRef
from mux.contracts.receipts import CancelReceipt, SendReceipt, StopObservation
from mux.contracts.resources import AgentSpec, ProjectionSnapshot
from mux.contracts.usage import UsageObservation
from mux.drivers.selfhosted import wire
from mux.drivers.selfhosted.context import Context
from mux.drivers.selfhosted.normalize import normalize, thread_of, usage
from mux.drivers.selfhosted.options import FILE_NAMESPACE, Abilities, ModelAbilities, TurnOptions
from mux.drivers.selfhosted.sessions import SelfHostedSessions
from mux.drivers.selfhosted.transport import secure_url
from mux.drivers.selfhosted.wire import wire_id
from mux.errors import (
    ContinuityLost,
    OperationConflict,
    ProviderError,
    ScopeViolation,
    UnsupportedCapability,
)
from mux.profiles.selfhosted import LOOP
from mux.state.operations import request_digest

log = logging.getLogger(__name__)

#: The harness's reply to a decision for a turn it does not run (a parked turn that lost its
#: volume).
NO_ACTIVE_TURN = "No active turn"


def next_delay(delay: float, *, new: bool, took: float) -> float:
    """The most to wait before the next events read. It grows while nothing happens, except
    after a read the harness held (`wire.EVENTS_WAIT`), which was the wait."""
    return 0.1 if new or took >= wire.EVENTS_WAIT_S / 2 else min(2.0, delay * 2)


SkillResolver = Callable[[Scope, SkillRef], Awaitable[wire.Skill]]


class TurnTools(Protocol):
    @property
    def mcp_servers(self) -> Sequence[wire.MCPServer]: ...
    @property
    def skills(self) -> Sequence[wire.Skill]: ...


ToolsResolver = Callable[[Scope, AgentSpec], Awaitable[TurnTools]]
HighWater = Callable[[ResourceRef], Awaitable[int]]


def harness_turn_id(session: ResourceRef, key: str) -> str:
    """The harness turn a send under `key` starts: a retry names the same one."""
    return "sh_turn_" + str(uuid5(NAMESPACE_URL, session.model_dump_json() + key))


def segment(value: str) -> str:
    from urllib.parse import quote

    return quote(value, safe="")


# The wire name of a capability, where mux names it otherwise.
MUX_CAPABILITY = {"workers": "multiagent"}
# How far before the persisted cursor a fresh driver starts reading, in events. The read
# widens until it holds the end of a turn: the turn after it is the only one still open.
REPLAY_WINDOW = 1_000


def refuse_missing_capabilities(
    parts: Iterable[wire.Part], missing: Iterable[str]
) -> UnsupportedCapability:
    """Refuse a request the live harness cannot take, naming the mux capability where one exists."""
    video = any(isinstance(p, wire.FilePart) and p.media_type.startswith("video/") for p in parts)
    names = {
        "video_input" if video and name == "file_parts" else MUX_CAPABILITY.get(name, name)
        for name in missing
    }
    return UnsupportedCapability(tuple(sorted(names)), "selfhosted.loop")


def _unread(what: str, kinds: str) -> wire.TextPart:
    """The line that stands in for an input part the model cannot read."""
    return wire.TextPart(text=f"{what} was attached here. This model can't read {kinds}.")


def _builtins(*, search_tools: bool, workers: bool) -> set[str]:
    """A harness's built-ins: `glob` and `grep` with `search_tools`, `delegate` with workers."""
    names = {"bash", "read", "write", "edit"}
    if search_tools:
        names |= {"glob", "grep"}
    if workers:
        names.add("delegate")
    return names


def agent_tool_policy(
    spec: AgentSpec, *, search_tools: bool = True, workers: bool = False
) -> dict[str, Literal["auto", "ask", "deny"]]:
    """Compile the pinned agent permissions before adding host safety gates.

    Custom tools are an eval agent's only: the host runs them (`host_tools`), so they
    carry no harness permission. `glob` and `grep` get a default only for a harness
    that lists `search_tools`: any other harness has no such tool to deny. The host
    turns workers on, so a turn with workers runs `delegate` unasked unless the agent
    lists it; a turn without workers has no `delegate`, whatever the agent lists."""
    denied = _builtins(search_tools=search_tools, workers=False)
    policy: dict[str, Literal["auto", "ask", "deny"]] = {}
    if spec.tools is not None:
        if any(
            (tool.kind == "custom" and spec.purpose != "eval")
            or (tool.kind == "builtin" and tool.name not in wire.BUILTIN_TOOLS)
            for tool in spec.tools
        ):
            raise UnsupportedCapability(("custom_tools_or_tool_permissions",), "selfhosted.loop")
        policy.update(dict.fromkeys(denied, "deny"))
        for tool in spec.tools:
            if tool.kind == "custom":
                continue
            name = tool.name + "/*" if tool.kind == "mcp_toolset" else tool.name
            policy[name] = tool.permission
    for connection in spec.mcp_servers or ():
        configured = connection.tool_policy
        allowed = configured.get("allowed_tools")
        default = policy.get(connection.name + "/*", "auto")
        if "allowed_tools" in configured:
            if not isinstance(allowed, list) or any(
                not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", name)
                for name in allowed
            ):
                raise UnsupportedCapability(("mcp_allowed_tools",), "selfhosted.loop")
            policy[connection.name + "/*"] = "deny"
            for name in allowed:
                policy[connection.name + "/" + str(name)] = default
        for name, permission in configured.items():
            if name == "allowed_tools":
                continue
            if permission not in ("auto", "ask", "deny"):
                raise UnsupportedCapability(("mcp_tool_policy",), "selfhosted.loop")
            qualified = (
                name if name.startswith(connection.name + "/") else connection.name + "/" + name
            )
            if "/" in name and not name.startswith(connection.name + "/"):
                raise UnsupportedCapability(("mcp_tool_policy_scope",), "selfhosted.loop")
            tool_name = qualified.removeprefix(connection.name + "/")
            if isinstance(allowed, list) and tool_name not in allowed and permission != "deny":
                raise UnsupportedCapability(
                    ("mcp_tool_policy_widens_allowlist",), "selfhosted.loop"
                )
            policy[qualified] = permission
    if workers:
        policy.setdefault("delegate", "auto")
    else:
        policy.pop("delegate", None)
    return policy


class SelfHostedEvents:
    def __init__(
        self,
        context: Context,
        sessions: SelfHostedSessions,
        *,
        model: str | None = None,
        max_tool_calls: int = 100,
        deadline_s: float = 300,
        skill_resolver: SkillResolver | None = None,
        tools_resolver: ToolsResolver | None = None,
        high_water: HighWater | None = None,
        turn: TurnOptions | None = None,
        abilities: Abilities | None = None,
    ) -> None:
        self._c, self._sessions = context, sessions
        self._turn = turn or TurnOptions()
        self._abilities = abilities
        self._normalized: dict[ResourceRef, dict[int, Event]] = {}
        self._skill_resolver = skill_resolver
        self._tools_resolver = tools_resolver
        self.high_water = high_water
        self._high_water: dict[ResourceRef, int] = {}
        if max_tool_calls < 0 or deadline_s <= 0:
            raise ValueError("invalid turn limits")
        self._model, self._max_tool_calls, self._deadline_s = model, max_tool_calls, deadline_s
        self._history: dict[ResourceRef, dict[int, wire.Event]] = {}
        # The seq a fresh read started after: earlier turns had ended and were persisted.
        self._floor: dict[ResourceRef, int] = {}
        # Turns a harness that lost its volume no longer knows and never ended.
        self._lost: dict[ResourceRef, set[str]] = {}
        # Each request's newest observation, and the turns that have one.
        self._observed: dict[ResourceRef, dict[str, UsageObservation]] = {}
        self._metered: dict[ResourceRef, set[str]] = {}
        self._sends: dict[tuple[ResourceRef, str], tuple[str, SendReceipt]] = {}
        #: The turn requests that asked for open events and that the harness answered other than
        #: with an error: evidence of a request, also when its answer could not be read.
        self._sent_open_events: set[tuple[ResourceRef, str]] = set()
        self._locks: dict[ResourceRef, asyncio.Lock] = {}
        self._intents: dict[tuple[ResourceRef, str], str] = {}
        self._approvals: dict[tuple[ResourceRef, str, str], tuple[str, SendReceipt]] = {}
        self._cancels: dict[tuple[ResourceRef, str], CancelReceipt] = {}
        self._stream_cursors: dict[ResourceRef, int] = {}
        self._capabilities: dict[ResourceRef, frozenset[str]] = {}

    def steer_key(self, session: ResourceRef, input_id: str) -> str | None:
        """The sender's key for a steered input this driver sent in `session`: the harness
        names an input by its wire id, which is a hash of a key it cannot carry."""
        return next(
            (
                key
                for (ref, key), (_, receipt) in self._sends.items()
                if ref == session and input_id in receipt.input_ids
            ),
            None,
        )

    def sent_open_events(self, session: ResourceRef, key: str) -> bool:
        """Whether a turn request under `key` asked the harness for its events while they are
        open, and got an answer that was no error. It does not say that the turn was accepted.
        Makes no request."""
        return (session, key) in self._sent_open_events

    async def capabilities(self, session: ResourceRef) -> frozenset[str]:
        """What the session's harness lists, read once per session (a harness that predates
        the list reads as none): in a pool, each conversation's container answers for itself."""
        if session not in self._capabilities:
            raw = await self._c.transport.request(
                "GET", "/v0/healthz", session_id=session.id, after_seq=await self.cursor(session)
            )
            try:
                listed = wire.HealthResponse.model_validate(raw).capabilities
            except ValidationError:
                raise ProviderError(
                    "upstream", retryable=False, native_code="malformed_health"
                ) from None
            self._capabilities[session] = frozenset(listed)
        return self._capabilities[session]

    def _remember(self, ref: ResourceRef, raw: wire.Event) -> Event | None:
        if raw.session_id != ref.id:
            raise ScopeViolation(ref.id, "harness replay contains a foreign session")
        history = self._history.setdefault(ref, {})
        previous = history.get(raw.seq)
        if previous is not None and previous != raw:
            raise ContinuityLost(ref.id, ("harness changed a committed event",))
        if raw.type in ("usage", "model_request_started") or (
            raw.type == "error" and raw.data.get("kind") in ("usage_unavailable", "usage_missing")
        ):
            observation = usage(raw, ref)
            observed = self._observed.setdefault(ref, {})
            prior = observed.get(observation.id)
            settles = prior is not None and prior.estimated and not observation.estimated
            if (
                raw.type == "usage"
                and prior is not None
                and prior.completeness == "measured"
                and not settles  # the gateway's record replaces the harness's estimate
            ):
                same = {"observed_at", "native_meter"}
                if prior.model_dump(exclude=same) != observation.model_dump(exclude=same):
                    raise ProviderError("upstream", retryable=False, native_code="duplicate_usage")
                # Keep the raw seq for continuity, but deliver and account for this
                # logical model response only once.
                history[raw.seq] = raw
                return None
            if prior is None or observation.revision > prior.revision:
                observed[observation.id] = observation
            self._metered.setdefault(ref, set()).add(raw.turn_id)
        normalized = normalize(raw, ref)
        history[raw.seq] = raw
        if raw.type == "turn_ended" and raw.turn_id not in self._metered.get(ref, set()):
            ended = TurnEndedPayload.model_validate(normalized.payload)
            # A stopped turn keeps why it stopped, such as its time limit, and a turn that
            # lost its volume stays failed for its lost working files.
            if ended.outcome != "interrupted" and ended.native_reason != wire.SANDBOX_LOST:
                payload = TurnEndedPayload(
                    root_turn_id=raw.turn_id, outcome="errored", native_reason="turn_usage_required"
                )
                normalized = normalized.model_copy(
                    update={"payload": payload.model_dump(mode="json")}
                )
        if raw.type == "requires_action":
            prior_events = tuple(self._normalized.get(ref, {}).values()) + (normalized,)
            actions = self.projection(ref, prior_events, False).required_actions
            normalized = normalized.model_copy(
                update={"payload": RequiresActionPayload(actions=actions).model_dump(mode="json")}
            )
        self._normalized.setdefault(ref, {})[raw.seq] = normalized
        return normalized

    @staticmethod
    def _lost_files() -> ProviderError:
        """A decision that cannot continue its turn because the working files are gone."""
        return ProviderError("upstream", retryable=False, native_code=wire.SANDBOX_LOST)

    def _ended_lost(self, session: ResourceRef, turn_id: str) -> bool | None:
        """Whether the harness ended the turn as lost with its volume; None if it never ended it."""
        for raw in self._history.get(session, {}).values():
            if raw.type == "turn_ended" and raw.turn_id == turn_id:
                error = raw.data.get("error")
                return isinstance(error, dict) and error.get("kind") == wire.SANDBOX_LOST
        return None

    def end_is_assumed(self, session: ResourceRef, turn_id: str) -> bool:
        """Whether only this driver says that the turn is over (`_lost_end`), not its harness,
        which can still hold it. Makes no request."""
        return turn_id in self._lost.get(session, ()) and self._ended_lost(session, turn_id) is None

    def _lost_end(self, ref: ResourceRef, turn_id: str, sequence: int) -> Event:
        """The end a lost turn never got from its harness. It shares the last event's sequence,
        so a reader that follows sequences skips it, and a projection reads the turn as over."""
        raw = wire.Event(
            seq=sequence,
            session_id=ref.id,
            turn_id=turn_id,
            at=datetime.now(UTC),
            type="turn_ended",
            data={
                "outcome": "interrupted",
                "error": {"kind": wire.SANDBOX_LOST, "message": "The working files are gone"},
            },
        )
        return normalize(raw, ref).model_copy(
            update={"id": f"selfhosted:{ref.id}:{turn_id}:{wire.SANDBOX_LOST}"}
        )

    async def cursor(self, session: ResourceRef) -> int:
        persisted = await self.high_water(session) if self.high_water is not None else 0
        value = max(
            persisted,
            self._high_water.get(session, 0),
            self._stream_cursors.get(session, 0),
            next(reversed(self._history.get(session, {})), 0),
        )
        if not 0 <= value <= 2**53:
            raise ValueError("invalid session high-water")
        self._high_water[session] = value
        return value

    async def replay(
        self,
        scope: Scope,
        ref: ResourceRef,
        *,
        deadline: datetime | None = None,
        since: int | None = None,
        wait: bool = False,
    ) -> tuple[tuple[Event, ...], bool]:
        """The session's events from the end of the turn before the cursor, or before `since`,
        the seq a reader resumes after (an invocation recovered from its own baseline). With
        `wait`, a harness that can holds the answer until a running turn writes the next one."""
        binding = self._c.binding(scope, ref)
        spec = await self._sessions.spec(scope, ref)
        if spec.environment is None:
            raise self._c.missing_capability_error("selfhosted_environment_required")
        environment = await self._c.environments.retrieve(scope, spec.environment)
        if environment.lifecycle != "active" or environment.revision != self._c.revision(
            binding, "environment"
        ):
            raise ContinuityLost(binding.id, ("environment changed since session creation",))
        self._c.check_environment(environment)
        after = await self.cursor(ref)
        floor = self._floor.get(ref)
        if floor is not None and since is not None and since < floor:
            # Read again as a fresh driver would: the events past `since` were skipped.
            for state in (self._floor, self._history, self._normalized, self._observed):
                state.pop(ref, None)
            self._metered.pop(ref, None)
            floor = None
        if floor is not None:
            start = max(self._history.get(ref, {}), default=floor)
            response = await self._read(ref, after, start, deadline, wait=wait)
        else:
            # Everything up to the cursor is persisted; only the turn open across it, or
            # across `since`, needs its earlier events: read back to the end of the turn before.
            bound = after if since is None else min(after, since)
            window = REPLAY_WINDOW
            while True:
                start = max(0, bound - window)
                response = await self._read(ref, after, start, deadline)
                ends = [e.seq for e in response.events if e.type == "turn_ended" and e.seq <= bound]
                if ends or start == 0:
                    break
                window *= 4
            floor = self._floor[ref] = max(ends, default=0)
        result: list[Event] = []
        last = -1
        for event in response.events:
            if event.seq <= last:
                raise ProviderError("upstream", retryable=False, native_code="unordered_replay")
            last = event.seq
            if event.seq <= floor:
                continue
            if event.seq not in self._history.get(ref, {}):
                if remembered := self._remember(ref, event):
                    result.append(remembered)
            elif self._history[ref][event.seq] != event:
                raise ContinuityLost(ref.id, ("harness changed a committed event",))
        result = [event for _, event in sorted(self._normalized.get(ref, {}).items())]
        over = {event.turn_id for event in result if event.type == "session.turn_ended"}
        for turn_id in sorted(self._lost.get(ref, set()) - over):
            result.append(self._lost_end(ref, turn_id, result[-1].sequence if result else floor))
        pending = {
            receipt.turn_id
            for (session, _), (_, receipt) in self._sends.items()
            if session == ref and receipt.turn_id is not None
        }
        ended = {event.turn_id for event in result if event.type == "session.turn_ended"}
        return tuple(result), response.complete and pending.issubset(ended)

    async def _read(
        self,
        ref: ResourceRef,
        after: int,
        start: int,
        deadline: datetime | None,
        *,
        wait: bool = False,
    ) -> wire.EventsResponse:
        """The session's events after `start`, fenced at `after`."""
        query = {"after_seq": after}
        if start < after:
            query["replay_after_seq"] = start
        if wait and wire.EVENTS_WAIT in self._capabilities.get(ref, ()):
            query["wait_s"] = wire.EVENTS_WAIT_S
        raw = await self._c.transport.request(
            "GET",
            f"/v0/sessions/{segment(ref.id)}/events?{urlencode(query)}",
            session_id=ref.id,
            after_seq=after,
            deadline=deadline,
        )
        try:
            return wire.EventsResponse.model_validate(raw)
        except ValidationError:
            raise ProviderError(
                "upstream", retryable=False, native_code="malformed_replay"
            ) from None

    @staticmethod
    def projection(ref: ResourceRef, events: Sequence[Event], complete: bool) -> ProjectionSnapshot:
        state = "idle" if complete else "running"
        active: str | None = None
        actions: dict[str, RequiredAction] = {}
        for event in events:
            if event.type == "session.status_running":
                if active != event.turn_id:
                    actions.clear()
                state, active = "running", event.turn_id
            elif event.type == "session.requires_action":
                state, active = "requires_action", event.turn_id
                for action in RequiresActionPayload.model_validate(event.payload).actions:
                    actions[action.id] = action
            elif event.type == "session.turn_ended":
                state, active = "idle", None
                actions.clear()
            elif event.type in ("agent.tool_use", "agent.tool_result"):
                # Threads name their calls apart: only the call's own thread clears it.
                call = event.payload.get("call_id"), event.thread_id
                actions = {
                    key: action
                    for key, action in actions.items()
                    if (action.call_id, action.payload.get("thread_id")) != call
                }
                state, active = "running", event.turn_id
        return ProjectionSnapshot.model_validate(
            {
                "session": ref,
                "cursor": str(events[-1].sequence) if events else "0",
                "state": "requires_action" if actions else state,
                "active_root_turn": active,
                "required_actions": tuple(actions.values()),
                "gaps": tuple(event.id for event in events if event.type == "session.history_gap"),
                "taken_at": datetime.now(UTC),
            }
        )

    async def reconcile(self, scope: Scope, session: ResourceRef) -> ProjectionSnapshot:
        events, complete = await self.replay(scope, session)
        snapshot = self.projection(session, events, complete)
        ended = {event.turn_id for event in events if event.type == "session.turn_ended"}
        accepted = next(
            (
                receipt.turn_id
                for (ref, _), (_, receipt) in self._sends.items()
                if ref == session and receipt.turn_id not in ended
            ),
            None,
        )
        if snapshot.active_root_turn is None and accepted is not None:
            snapshot = snapshot.model_copy(
                update={"state": "running", "active_root_turn": accepted}
            )
        return snapshot

    async def _can(self, session: ResourceRef, turn_id: str) -> ModelAbilities:
        """What the turn's admitted model takes: read from its admission, never the live catalog."""
        if self._abilities is None:
            return ModelAbilities()
        return await self._abilities(session, turn_id)

    def _parts(
        self, message: UserMessage, can: ModelAbilities, capabilities: frozenset[str]
    ) -> list[wire.Part]:
        """The wire parts; one a model cannot read becomes a line of text saying so.

        A video goes once, as a watch part named as the person's file, which the harness both
        saves and shows the model: the same clip's plain file part is dropped. A harness that
        does not list `video` gets the line of text and the plain file part instead.
        """
        watch = "video" in can.input and "video" in capabilities
        watched = {p.data_base64 for p in message.content if watch and isinstance(p, VideoPart)}
        parts: list[wire.Part] = []
        for part in message.content:
            if isinstance(part, TextPart):
                parts.append(wire.TextPart(text=part.text))
            elif isinstance(part, ImagePart) and part.data_base64 is not None:
                parts.append(
                    wire.ImagePart(media_type=part.media_type, data_b64=part.data_base64)
                    if "image" in can.input
                    else _unread("An image", "images")
                )
            elif isinstance(part, VideoPart) and not watch:
                parts.append(_unread("A video", "videos"))
            elif isinstance(part, VideoPart):
                subtype = re.sub(r"[^A-Za-z0-9]", "", part.media_type.partition("/")[2])[:16]
                name = part.filename or f"video-{len(parts)}.{subtype or 'bin'}"
                parts.append(self._file(part.media_type, name, part.data_base64, watch=True))
            elif (
                isinstance(part, NativePart)
                and part.namespace == FILE_NAMESPACE
                and part.version == 1
            ):
                fields = {
                    key: part.payload.get(key) for key in ("media_type", "filename", "data_base64")
                }
                if not all(isinstance(value, str) for value in fields.values()):
                    raise self._c.missing_capability_error("input_part")
                if fields["data_base64"] in watched:
                    continue
                parts.append(self._file(*cast(tuple[str, str, str], tuple(fields.values()))))
            else:
                raise self._c.missing_capability_error("input_part")
        return parts

    def _file(
        self, media_type: str, filename: str, data_b64: str, *, watch: bool = False
    ) -> wire.FilePart:
        try:
            return wire.FilePart(
                media_type=media_type, filename=filename, data_b64=data_b64, watch=watch
            )
        except ValidationError:  # its message would quote the file
            raise self._c.missing_capability_error("input_part") from None

    def _effort(
        self, options: Mapping[str, JsonValue], chosen: str | None
    ) -> Literal["low", "medium", "high"] | None:
        """The effort on the wire: the host's pick, else the model's `effort` option; any other
        option is refused."""
        if LOOP.undeclared_model_options(options):
            raise self._c.missing_capability_error("agent_options_or_extensions")
        value = chosen if chosen is not None else options.get("effort")
        mapped = {str(neutral): wire_value for neutral, wire_value in LOOP.effort_map.items()}
        if value is None:
            return None
        if not isinstance(value, str) or value not in mapped:
            raise self._c.missing_capability_error("effort")
        return cast(Literal["low", "medium", "high"], mapped[value])

    async def _steer(
        self,
        scope: Scope,
        session: ResourceRef,
        message: UserMessage,
        key: str,
        digest: str,
        turn_id: str | None,
        expected_turn: str | None,
    ) -> SendReceipt:
        """Queue `message` for the running turn; a retry keeps the first attempt's turn and,
        until the input is delivered, asks the harness again for its state."""
        if not message.content:
            raise ProviderError("invalid_request", retryable=False, native_code="empty_input")
        input_id = (
            key
            if re.fullmatch(r"[A-Za-z0-9_-]{1,128}", key)
            else "sh_input_" + str(uuid5(NAMESPACE_URL, session.model_dump_json() + key))
        )
        turn_id = turn_id or (await self.reconcile(scope, session)).active_root_turn
        if turn_id is None:
            raise ProviderError("conflict", retryable=False, native_code="turn_not_running")
        if expected_turn is not None and expected_turn != turn_id:
            raise ProviderError("conflict", retryable=False, native_code="expected_turn_mismatch")
        capabilities = await self.capabilities(session)
        body = wire.SteerRequest(
            input_id=input_id,
            input=self._parts(message, await self._can(session, turn_id), capabilities),
        )
        if missing := wire.required_capabilities(body) - capabilities:
            raise refuse_missing_capabilities(body.input, missing)
        receipt = SendReceipt(
            operation_id=key, status="outcome_unknown", input_ids=(input_id,), turn_id=turn_id
        )
        self._sends[session, key] = digest, receipt
        raw = await self._c.transport.request(
            "POST",
            f"/v0/turns/{segment(turn_id)}/input?after_seq={await self.cursor(session)}",
            session_id=session.id,
            after_seq=await self.cursor(session),
            body=body.model_dump(mode="json"),
        )
        try:
            state = wire.SteerResponse.model_validate(raw).state
        except ValidationError:
            return receipt
        if state == "undelivered":
            raise ProviderError("conflict", retryable=False, native_code="turn_not_running")
        if state == "queued":
            return receipt.model_copy(update={"status": "queued"})
        receipt = receipt.model_copy(update={"status": "processed"})
        self._sends[session, key] = digest, receipt
        return receipt

    async def _request(
        self, scope: Scope, session: ResourceRef, message: UserMessage, key: str
    ) -> wire.TurnRequest:
        if not message.content:
            raise ProviderError("invalid_request", retryable=False, native_code="empty_input")
        spec = await self._sessions.spec(scope, session)
        agent = await self._c.agents.retrieve(scope, spec.agent)
        self._c.check(scope, agent.ref, "agent")
        binding = self._c.binding(scope, session)
        if agent.ref != spec.agent or agent.revision != self._c.revision(binding, "agent"):
            raise ContinuityLost(binding.id, ("agent changed since session creation",))
        if spec.environment is None:
            raise self._c.missing_capability_error("selfhosted_environment_required")
        environment = await self._c.environments.retrieve(scope, spec.environment)
        self._c.check(scope, environment.ref, "environment")
        if (
            environment.ref != spec.environment
            or environment.lifecycle != "active"
            or environment.revision != self._c.revision(binding, "environment")
        ):
            raise ContinuityLost(binding.id, ("environment changed since session creation",))
        self._c.check_environment(environment)
        if agent.lifecycle != "active" or agent.spec.model.provider != "selfhosted":
            raise self._c.missing_capability_error("agent_lifecycle_or_provider")
        if agent.spec.extensions:
            raise self._c.missing_capability_error("agent_options_or_extensions")
        turn = self._turn
        turn_id = harness_turn_id(session, key)
        effort = self._effort(agent.spec.model.options, turn.effort)
        # The host sends the admitted model; the record's own is only its default.
        model = self._model or agent.spec.model.id
        can = await self._can(session, turn_id)
        if self._tools_resolver is not None:
            tools = await self._tools_resolver(scope, agent.spec)
            servers, skills = list(tools.mcp_servers), list(tools.skills)
        else:
            servers: list[wire.MCPServer] = []
            for connection in agent.spec.mcp_servers or ():
                if connection.transport != "streamable_http":
                    raise self._c.missing_capability_error("mcp_policy_or_transport")
                headers: dict[str, str] = {}
                if connection.credential_ref is not None:
                    raise self._c.missing_capability_error(
                        "credentialed_mcp_requires_scoped_tools_resolver"
                    )
                servers.append(
                    wire.MCPServer(name=connection.name, url=connection.url, headers_env=headers)
                )
            skills: list[wire.Skill] = []
            for skill in agent.spec.skills or ():
                if self._skill_resolver is None:
                    raise self._c.missing_capability_error("skills_bundle")
                if skill.version is not None:
                    raise self._c.missing_capability_error("skills_versions")
                skills.append(await self._skill_resolver(scope, skill))
        names: set[str] = set()
        for server in servers:
            if server.headers_env and self._tools_resolver is None:
                raise self._c.missing_capability_error(
                    "credentialed_mcp_requires_scoped_tools_resolver"
                )
            if server.name in names or any(
                not (
                    re.fullmatch(r"HARNESS_MCP_CRED_[A-Za-z0-9_]+", name)
                    or name == "DAIMON_MCP_AUTHORIZATION"
                )
                for name in server.headers_env.values()
            ):
                raise self._c.missing_capability_error("mcp_server_names_or_credential_references")
            names.add(server.name)
            if (server.headers_env or server.name == "daimon-mcp") and not secure_url(server.url):
                raise self._c.missing_capability_error("credential_mcp_requires_https")
            if (
                "DAIMON_MCP_AUTHORIZATION" in server.headers_env.values()
                and server.name != "daimon-mcp"
                and not wire.daimon_relayed(server, servers)
            ):
                raise self._c.missing_capability_error("reserved_mcp_credential")
            if (
                server.name == "daimon-mcp"
                and server.headers_env.get("Authorization") != "DAIMON_MCP_AUTHORIZATION"
            ):
                raise self._c.missing_capability_error("reserved_mcp_credential")
        total_bytes = 0
        for skill in skills:
            if not isinstance(skill, wire.InlineSkill):
                raise self._c.missing_capability_error("unbounded_url_skill")
            size = sum(map(len, skill.decoded_files().values()))
            if size > wire.SKILL_MAX_BYTES:
                raise self._c.missing_capability_error("skill_size_limit")
            total_bytes += size
        if total_bytes > wire.TURN_SKILLS_MAX_BYTES:
            raise self._c.missing_capability_error("turn_skills_size_limit")
        # The harness is asked only once the turn's own checks pass.
        capabilities = await self.capabilities(session)
        parts = self._parts(message, can, capabilities)
        if effort is not None and not (can.effort and "effort" in capabilities):
            log.info("selfhosted.effort_dropped", extra={"model": model, "effort": effort})
            effort = None
        search, workers = "search_tools" in capabilities, turn.workers is not None
        policy = agent_tool_policy(agent.spec, search_tools=search, workers=workers)
        if turn.read_only:
            # Nothing runs unasked: no built-in, and every server tool waits for the host.
            policy.update({name: "ask" for name, level in policy.items() if level == "auto"})
            policy.update(dict.fromkeys(_builtins(search_tools=search, workers=workers), "deny"))
            policy.update({s.name + "/*": "ask" for s in servers if s.name + "/*" not in policy})
        elif turn.builtins is not None and not turn.builtins():
            # As on Managed Agents, only `read` stays, and only where skills need it.
            kept = {"read"} if skills else set[str]()
            off = _builtins(search_tools=search, workers=workers) - kept
            policy.update(dict.fromkeys(off, "deny"))
        tokens = {r.url: r.token for r in turn.repositories if r.token is not None}
        cost = turn.max_cost_usd
        try:
            request = wire.TurnRequest(
                session_id=session.id,
                turn_id=turn_id,
                idempotency_key=turn_id,
                model=model,
                tool_policy=policy,
                instructions="\n\n".join(
                    filter(None, (agent.spec.system, turn.extra_instructions))
                ),
                input=parts,
                mcp_servers=servers,
                skills=skills,
                limits=wire.Limits(
                    max_tool_calls=self._max_tool_calls,
                    deadline_s=self._deadline_s,
                    max_cost_usd=None if cost is None else format(cost, "f"),
                    command_s=turn.command_s,
                ),
                host_tools=[
                    wire.HostTool(
                        name=tool.name,
                        description=tool.description or "",
                        input_schema=tool.model_dump(mode="json")["input_schema"]
                        or {"type": "object"},
                    )
                    for tool in agent.spec.tools or ()
                    if tool.kind == "custom"
                ],
                effort=effort,
                repositories=[
                    wire.Repository(url=r.url, path=r.path, ref=r.ref) for r in turn.repositories
                ],
                secrets=wire.TurnSecrets(keys_file=turn.keys_file, repository_tokens=tokens)
                if turn.keys_file is not None or tokens
                else None,
                web_search=turn.web_search and can.web_search,
                workers=turn.workers,
                open_events="open_events" in capabilities,
                hosts=turn.hosts,
            )
        except ValidationError:  # its message would quote the keys file and the tokens
            raise ProviderError(
                "invalid_request", retryable=False, native_code="invalid_turn_options"
            ) from None
        if missing := wire.required_capabilities(request) - capabilities:
            raise refuse_missing_capabilities(request.input, missing)
        return request

    async def send(
        self,
        scope: Scope,
        session: ResourceRef,
        events: Sequence[InputEvent],
        *,
        key: str,
        expected_turn: str | None = None,
        mcp_authorization: str | None = None,
    ) -> SendReceipt:
        self._c.binding(scope, session)
        async with self._locks.setdefault(session, asyncio.Lock()):
            return await self._send(
                scope,
                session,
                events,
                key=key,
                expected_turn=expected_turn,
                mcp_authorization=mcp_authorization,
            )

    async def _send(
        self,
        scope: Scope,
        session: ResourceRef,
        events: Sequence[InputEvent],
        *,
        key: str,
        expected_turn: str | None,
        mcp_authorization: str | None,
    ) -> SendReceipt:
        if len(events) != 1:
            raise self._c.missing_capability_error("batched_inputs")
        digest = request_digest(
            {"events": [e.model_dump(mode="json") for e in events], "expected_turn": expected_turn}
        )
        self._intent(session, key, digest)
        prior = self._sends.get((session, key))
        if prior:
            if prior[0] != digest:
                raise OperationConflict(key)
            if prior[1].status != "outcome_unknown":
                return prior[1]
        event = events[0]
        if isinstance(event, UserMessage):
            if event.mode == "steer":
                turn = prior[1].turn_id if prior else None
                return await self._steer(scope, session, event, key, digest, turn, expected_turn)
            request = await self._request(scope, session, event, key)
            snapshot = await self.reconcile(scope, session)
            if (
                snapshot.active_root_turn is not None
                and snapshot.active_root_turn != request.turn_id
            ):
                raise ProviderError("conflict", retryable=False, native_code="turn_already_running")
            if expected_turn is not None and expected_turn != request.turn_id:
                raise ProviderError(
                    "conflict", retryable=False, native_code="expected_turn_mismatch"
                )
            try:
                raw = await self._c.transport.request(
                    "POST",
                    f"/v0/turns?after_seq={await self.cursor(session)}",
                    session_id=session.id,
                    after_seq=await self.cursor(session),
                    body=request.model_dump(mode="json"),
                    mcp_authorization=mcp_authorization,
                )
            except ProviderError as error:
                if error.native_code != "malformed_response":
                    raise
                raw = None
            if request.open_events:
                self._sent_open_events.add((session, key))
            if (
                not isinstance(raw, dict)
                or raw.get("accepted") is not True
                or raw.get("turn_id") != request.turn_id
            ):
                receipt = SendReceipt(
                    operation_id=key,
                    status="outcome_unknown",
                    input_ids=(key,),
                    turn_id=request.turn_id,
                )
                self._sends[session, key] = digest, receipt
                return receipt
            turn_id = request.turn_id
        elif isinstance(event, UserToolConfirmation | UserToolResult):
            values, _ = await self.replay(scope, session)
            requested = next(
                (
                    raw
                    for raw in reversed(tuple(self._history.get(session, {}).values()))
                    if raw.type == "requires_action"
                    and raw.data.get("action_id") == event.action_id
                    and (expected_turn is None or raw.turn_id == expected_turn)
                ),
                None,
            )
            if requested is None:
                # Nothing in the conversation asked for this decision (a stale or old card); a
                # lost volume shows as the harness refusing a pending one, below.
                raise ProviderError(
                    "conflict", retryable=False, native_code=wire.ACTION_NOT_PENDING
                )
            turn_id = requested.turn_id
            call = wire_id(str(requested.data.get("call_id"))), thread_of(requested)
            if isinstance(event, UserToolConfirmation):
                told = "deny_message" in await self.capabilities(session)
                body = wire.ActionRequest(
                    action_id=event.action_id,
                    decision=event.decision,
                    message=(event.deny_message or None) if told else None,
                )
            else:
                body = wire.ActionRequest(
                    action_id=event.action_id,
                    decision="result",
                    result={
                        "content": [part.model_dump(mode="json") for part in event.content],
                        "is_error": event.is_error,
                    },
                )
            action_digest = request_digest(
                body.model_dump(mode="json", exclude_unset=True, exclude={"message"})
            )
            action_key = (session, turn_id, event.action_id)
            attempted = self._approvals.get(action_key)
            if attempted is not None and attempted[0] != action_digest:
                raise OperationConflict(key)
            settled = any(
                value.turn_id == turn_id
                and value.type == "agent.tool_result"
                and (value.payload.get("call_id"), value.thread_id) == call
                for value in values
            )
            snapshot = self.projection(session, values, False)
            pending = any(action.id == event.action_id for action in snapshot.required_actions)
            lost = turn_id in self._lost.get(session, ()) or self._ended_lost(session, turn_id)
            if lost and not settled and not pending:
                raise self._lost_files()
            if settled:
                receipt = SendReceipt(
                    operation_id=key, status="processed", input_ids=(key,), turn_id=turn_id
                )
            elif not pending:
                receipt = SendReceipt(
                    operation_id=key, status="outcome_unknown", input_ids=(key,), turn_id=turn_id
                )
            else:
                receipt = SendReceipt(
                    operation_id=key, status="outcome_unknown", input_ids=(key,), turn_id=turn_id
                )
                # Keep the decision before HTTP. Retrying the identical body is
                # safe because the harness deduplicates actions by their id.
                self._approvals[action_key] = action_digest, receipt
                self._sends[session, key] = digest, receipt
                try:
                    await self._c.transport.request(
                        "POST",
                        f"/v0/turns/{segment(turn_id)}/actions"
                        f"?after_seq={await self.cursor(session)}",
                        body=body.model_dump(mode="json", exclude_unset=True),
                        session_id=session.id,
                        after_seq=await self.cursor(session),
                        # A turn parked across a harness restart continues with its MCP servers.
                        mcp_authorization=mcp_authorization,
                    )
                except ProviderError as error:
                    if error.native_code == "404" and error.native_error_code == NO_ACTIVE_TURN:
                        await self.replay(scope, session)
                        if self._ended_lost(session, turn_id) is not False:
                            self._lost.setdefault(session, set()).add(turn_id)
                            raise self._lost_files() from error
                    if not error.retryable:
                        raise
                    try:
                        values, _ = await self.replay(scope, session)
                    except ProviderError as replay_error:
                        if not replay_error.retryable:
                            raise
                    settled = any(
                        value.turn_id == turn_id
                        and value.type == "agent.tool_result"
                        and (value.payload.get("call_id"), value.thread_id) == call
                        for value in values
                    )
                    if settled:
                        receipt = receipt.model_copy(update={"status": "processed"})
                else:
                    receipt = receipt.model_copy(update={"status": "queued"})
            self._approvals[action_key] = action_digest, receipt
            self._sends[session, key] = digest, receipt
            return receipt
        else:
            raise self._c.missing_capability_error("native_input")
        receipt = SendReceipt(operation_id=key, status="queued", input_ids=(key,), turn_id=turn_id)
        self._sends[session, key] = digest, receipt
        return receipt

    async def open_stream(
        self,
        scope: Scope,
        session: ResourceRef,
        *,
        after: str | None = None,
        previews: bool = False,
    ) -> AsyncIterator[Event]:
        self._c.binding(scope, session)
        cursor = int(after or "0")
        if not 0 <= cursor <= 2**53:
            raise ValueError("invalid session cursor")
        self._high_water[session] = max(self._high_water.get(session, 0), cursor)
        # Each HTTP request is bounded by the transport. An idle reader may
        # wait for a later turn, whose execution and cleanup have their own limits.
        initial, complete = await self.replay(
            scope,
            session,
            deadline=datetime.now(UTC) + timedelta(seconds=30),
            since=None if after is None else cursor,
        )
        if after is None:
            cursor = self._stream_cursors.get(session, 0)
            active = self.projection(session, initial, complete).active_root_turn
            if active is not None:
                active_events = [event.sequence for event in initial if event.turn_id == active]
                if active_events:
                    cursor = max(cursor, min(active_events) - 1)

        async def iterate() -> AsyncIterator[Event]:
            nonlocal cursor
            replayed, done = initial, complete
            observed_end = False
            delay = 0.1
            while True:
                for event in replayed:
                    if event.sequence > cursor:
                        cursor = event.sequence
                        self._stream_cursors[session] = max(
                            self._stream_cursors.get(session, 0), cursor
                        )
                        observed_end = observed_end or event.type == "session.turn_ended"
                        if previews or event.authority != "preview":
                            yield event
                ended = {event.turn_id for event in replayed if event.type == "session.turn_ended"}
                pending = {
                    receipt.turn_id
                    for (ref, _), (_, receipt) in self._sends.items()
                    if ref == session and receipt.turn_id is not None
                }
                if done and observed_end and pending.issubset(ended):
                    return
                await asyncio.sleep(random.uniform(0.1, delay))
                asked = time.monotonic()
                replayed, done = await self.replay(
                    scope,
                    session,
                    deadline=datetime.now(UTC) + timedelta(seconds=30),
                    wait=True,
                )
                new = any(event.sequence > cursor for event in replayed)
                delay = next_delay(delay, new=new, took=time.monotonic() - asked)

        return iterate()

    async def stream(
        self,
        scope: Scope,
        session: ResourceRef,
        *,
        after: str | None = None,
        previews: bool = False,
    ) -> AsyncIterator[Event]:
        source = await self.open_stream(scope, session, after=after, previews=previews)
        try:
            async for event in source:
                yield event
        finally:
            close = getattr(source, "aclose", None)
            if close is not None:
                await close()

    async def list(self, scope: Scope, session: ResourceRef, *, page: PageRequest) -> Page[Event]:
        after = int(page.cursor or "0")
        values, _ = await self.replay(
            scope, session, since=after if page.order != "desc" and page.cursor else None
        )
        if page.order == "desc":
            selected = tuple(
                e for e in reversed(values) if page.cursor is None or e.sequence < after
            )
        else:
            selected = tuple(e for e in values if e.sequence > after)
        count = page.limit or 100
        more = len(selected) > count
        selected = selected[:count]
        return Page(
            data=selected, has_more=more, next_cursor=str(selected[-1].sequence) if more else None
        )

    def _intent(self, session: ResourceRef, key: str, digest: str) -> None:
        previous = self._intents.get((session, key))
        if previous is not None and previous != digest:
            raise OperationConflict(key)
        self._intents[session, key] = digest

    async def cancel(
        self, scope: Scope, session: ResourceRef, *, turn_id: str, key: str
    ) -> CancelReceipt:
        self._c.binding(scope, session)
        self._intent(session, key, request_digest({"kind": "cancel", "turn_id": turn_id}))
        prior = self._cancels.get((session, key))
        if prior is not None:
            return prior
        values, _ = await self.replay(scope, session)
        ended = any(e.turn_id == turn_id and e.type == "session.turn_ended" for e in values)
        known_send = any(
            ref == session and receipt.turn_id == turn_id
            for (ref, _), (_, receipt) in self._sends.items()
        )
        if not ended and not known_send and not any(e.turn_id == turn_id for e in values):
            raise ScopeViolation(turn_id, "cancel target is not in this session")
        status = "already_stopped"
        if not ended:
            raw = await self._c.transport.request(
                "POST",
                f"/v0/turns/{segment(turn_id)}/cancel?after_seq={await self.cursor(session)}",
                body={},
                session_id=session.id,
                after_seq=await self.cursor(session),
            )
            result = wire.CancelResponse.model_validate(raw)
            status = "requested" if result.cancelled else "outcome_unknown"
        receipt = CancelReceipt.model_validate(
            {
                "operation_id": key,
                "session": session,
                "turn_id": turn_id,
                "status": status,
                "requested_at": datetime.now(UTC),
            }
        )

        self._cancels[session, key] = receipt
        return receipt

    async def wait_stopped(
        self, scope: Scope, receipt: CancelReceipt, *, deadline: datetime
    ) -> StopObservation:
        delay = 0.1
        while (deadline - datetime.now(UTC)).total_seconds() > 0:
            asked = time.monotonic()
            try:
                values, _ = await self.replay(scope, receipt.session, deadline=deadline, wait=True)
            except ProviderError as error:
                if error.native_code == "polling_deadline":
                    break
                raise
            for event in values:
                if event.turn_id == receipt.turn_id and event.type == "session.turn_ended":
                    payload = TurnEndedPayload.model_validate(event.payload)
                    return StopObservation(
                        receipt_operation_id=receipt.operation_id,
                        stopped=True,
                        outcome=payload.outcome,
                        observed_at=datetime.now(UTC),
                    )
            remaining = (deadline - datetime.now(UTC)).total_seconds()
            await asyncio.sleep(max(0, min(random.uniform(0.1, delay), remaining)))
            delay = next_delay(delay, new=False, took=time.monotonic() - asked)
        return StopObservation(
            receipt_operation_id=receipt.operation_id, stopped=False, observed_at=datetime.now(UTC)
        )

    def observations(self, session: ResourceRef) -> tuple[UsageObservation, ...]:
        """Each request's newest observation among the events read."""
        return tuple(self._observed.get(session, {}).values())

    async def aclose(self) -> None:
        """Polling holds no outstanding connection between calls."""
