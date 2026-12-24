"""Revisioned best-effort turn usage; nullable counts are never fabricated."""

from __future__ import annotations

import json
from collections import OrderedDict
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Protocol, cast

from pydantic import JsonValue

from mux.contracts.ids import Page, PageRequest, ResourceRef, Scope
from mux.contracts.usage import UsageObservation
from mux.drivers.openai._common import Context, objects, owned, query, text
from mux.drivers.openai.transport import Object, object_json, segment


class UsageRevisions(Protocol):
    """Host-owned atomic revision allocation; retain it across driver restarts.

    compare-and-swap the meter and increment only when it changes. A production
    host must persist this data and serialize refreshes per session; a worker
    cannot assign ordered revisions to stale overlapping provider snapshots.
    """

    async def revise(
        self, session: ResourceRef, observation_id: str, meter: Mapping[str, JsonValue]
    ) -> int: ...

    async def latest(
        self, session: ResourceRef, observation_id: str
    ) -> Mapping[str, JsonValue] | None:
        """The meter of the observation's newest revision, if any."""
        ...


class MemoryUsageRevisions:
    """Offline implementation. Sharing this object simulates host persistence."""

    def __init__(self) -> None:
        self._values: dict[tuple[ResourceRef, str], tuple[Object, int]] = {}

    async def revise(
        self, session: ResourceRef, observation_id: str, meter: Mapping[str, JsonValue]
    ) -> int:
        identity = (session, observation_id)
        prior = self._values.get(identity)
        rev = 1 if prior is None else prior[1] + (prior[0] != meter)
        self._values[identity] = (object_json(dict(meter)), rev)
        return rev

    async def latest(
        self, session: ResourceRef, observation_id: str
    ) -> Mapping[str, JsonValue] | None:
        prior = self._values.get((session, observation_id))
        return None if prior is None else prior[0]


#: Ended turns: their items no longer change, so their search count is cached.
_ENDED = frozenset({"completed", "cancelled", "failed"})
_SEARCH_CACHE = 4096


def billable_search(item: Mapping[str, JsonValue]) -> bool:
    """A completed `web_search_call` search action; page opens and finds are not searches."""
    action = item.get("action")
    kind = action.get("type") if isinstance(action, dict) else None
    return (
        item.get("type") == "web_search_call"
        and item.get("status") == "completed"
        and kind in (None, "search")
    )


def observation(
    turn: Object,
    session: ResourceRef,
    *,
    revision: int,
    web_searches: int = 0,
    final: bool = False,
) -> UsageObservation:
    value = turn.get("usage")
    meter = {} if value is None else object_json(value)

    def count(raw: JsonValue) -> int | None:
        if raw is None:
            return None
        if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
            raise ValueError("invalid token count")
        return raw

    cached = object_json(meter.get("input_tokens_details") or {})
    reasoning = object_json(meter.get("output_tokens_details") or {})
    inputs, outputs = count(meter.get("input_tokens")), count(meter.get("output_tokens"))
    return UsageObservation(
        id="openai:turn:" + text(turn["id"]),
        revision=revision,
        session=session,
        turn_id=text(turn["id"]),
        thread_id=text(turn["subagent_id"]) if turn.get("subagent_id") is not None else None,
        grain="turn",
        basis="cumulative",
        input_tokens=inputs,
        input_cached_tokens=count(cached.get("cached_tokens")),
        output_tokens=outputs,
        output_reasoning_tokens=count(reasoning.get("reasoning_tokens")),
        native_meter=meter,
        completeness="unknown"
        if value is None
        else "measured"
        if inputs is not None and outputs is not None
        else "partial",
        observed_at=datetime.now(UTC),
        final=final,
        web_searches=web_searches,
    )


class OpenAIUsage:
    def __init__(self, context: Context, revisions: UsageRevisions) -> None:
        self._c, self._revisions = context, revisions
        self._searches_of: OrderedDict[tuple[ResourceRef, str], tuple[str, int]] = OrderedDict()
        self._terminal: OrderedDict[tuple[ResourceRef, str], Object] = OrderedDict()

    def note_terminal(self, session: ResourceRef, turn_id: str, usage: Object) -> None:
        """Keep a root terminal event's own usage for a resource read that lacks it."""
        self._terminal[session, turn_id] = usage
        self._terminal.move_to_end((session, turn_id))
        if len(self._terminal) > _SEARCH_CACHE:
            self._terminal.popitem(last=False)

    @owned
    async def list(
        self, scope: Scope, session: ResourceRef, *, page: PageRequest
    ) -> Page[UsageObservation]:
        self._c.check(scope, session, "session")
        raw = await self._c.call(
            "GET", f"/agents/sessions/{segment(session.id)}/turns", params=query(page)
        )
        values = [
            await self._observe(session, *await self._settled(session, turn))
            for turn in objects(raw["data"])
        ]
        more = raw["has_more"]
        if not isinstance(more, bool):
            raise ValueError("invalid has_more")
        return Page(
            data=tuple(values), has_more=more, next_cursor=text(raw["last_id"]) if more else None
        )

    @owned
    async def reconcile_turn(
        self, scope: Scope, session: ResourceRef, turn_id: str
    ) -> tuple[UsageObservation, ...]:
        """The root turn's own observation, reading no other turn or its items.

        One read: usage the resource still lacks is the host's to re-read later.
        """
        self._c.check(scope, session, "session")
        turn = await self._c.call(
            "GET", f"/agents/sessions/{segment(session.id)}/turns/{segment(turn_id)}"
        )
        if turn.get("id") != turn_id:
            raise ValueError("usage belongs to another turn")
        value = await self._observe(session, *await self._settled(session, turn))
        return () if value.thread_id is not None else (value,)

    @owned
    async def retained_turn(
        self, scope: Scope, session: ResourceRef, turn_id: str
    ) -> tuple[UsageObservation, ...]:
        """Keep the last root meter or mark it unknown for the host's late re-read."""
        self._c.check(scope, session, "session")
        meter = await self._revisions.latest(session, "openai:turn:" + turn_id)
        if meter is None:
            meter = {"usage": self._terminal.get((session, turn_id)), "subagent_id": None}
        if meter.get("subagent_id") is not None:
            return ()
        return (await self._revise(session, turn_id, meter),)

    async def _settled(self, session: ResourceRef, turn: Object) -> tuple[Object, bool]:
        """The turn with usage filled in, and whether that fill is a fallback.

        A resource lacking usage keeps what is known: a stored final reading, else
        its terminal event's, else stored. A fresh driver never saw the event, so a
        stored meter's usage stands; a null read never replaces counts already
        revised, and a lagging replica never turns a final reading back into a fallback.
        """
        if turn.get("usage") is not None:
            return turn, False
        turn_id = text(turn["id"])
        stored = await self._revisions.latest(session, "openai:turn:" + turn_id)
        if stored is not None and stored.get("final") is True:
            return {**turn, "usage": stored.get("usage")}, False
        noted = self._terminal.get((session, turn_id)) if turn.get("status") in _ENDED else None
        if noted is None and stored is not None:
            noted = stored.get("usage")
        return (turn, False) if noted is None else ({**turn, "usage": noted}, True)

    async def _observe(
        self, session: ResourceRef, turn: Object, fallback: bool = False
    ) -> UsageObservation:
        """`final` only for an ended turn whose resource itself reported usage.

        A fallback (stream or stored) value may be a mid-turn snapshot, so the host
        keeps re-reading until the resource answers.
        """
        if turn.get("session_id") != session.id:
            raise ValueError("usage belongs to another session")
        observation(turn, session, revision=1)
        searches = await self._searches(session, turn)
        # Null usage and an empty reported meter have different completeness.
        # Attribution also belongs to observation identity. Retain both in
        # the revision signature rather than collapsing them to counts.
        meter: Object = {"usage": turn.get("usage"), "subagent_id": turn.get("subagent_id")}
        if searches:
            meter["web_searches"] = searches
        final = not fallback and turn.get("usage") is not None and turn.get("status") in _ENDED
        # Finality too: the resource confirming the terminal event's counts is
        # a new revision, never the fallback's revision with another value.
        if final:
            meter["final"] = True
        return await self._revise(session, text(turn["id"]), meter)

    async def _revise(
        self, session: ResourceRef, turn_id: str, meter: Mapping[str, JsonValue]
    ) -> UsageObservation:
        rev = await self._revisions.revise(session, "openai:turn:" + turn_id, meter)
        return observation(
            {"id": turn_id, **meter},
            session,
            revision=rev,
            web_searches=cast(int, meter.get("web_searches", 0)),
            final=meter.get("final") is True,
        )

    async def _searches(self, session: ResourceRef, turn: Object) -> int:
        """Billable searches of an ended turn, read from its items.

        Turn usage carries no search count. A running turn reports none yet: its
        final observation carries them all, under a new revision.
        """
        if turn.get("status") not in _ENDED:
            return 0
        turn_id = text(turn["id"])
        key, signature = (session, turn_id), json.dumps([turn.get("status"), turn.get("usage")])
        cache = self._searches_of
        if (hit := cache.get(key)) is not None and hit[0] == signature:
            cache.move_to_end(key)
            return hit[1]
        searches, cursor, seen = set[str](), None, set[str]()
        path = f"/agents/sessions/{segment(session.id)}/turns/{segment(turn_id)}/items"
        while True:
            params: dict[str, str | int] = {"order": "asc", "limit": 100}
            if cursor is not None:
                params["after"] = cursor
            raw = await self._c.call("GET", path, params=params)
            items = objects(raw["data"])
            searches.update(text(item["id"]) for item in items if billable_search(item))
            if raw["has_more"] is False:
                break
            if raw["has_more"] is not True:
                raise ValueError("invalid has_more")
            cursor = text(raw["last_id"])
            if cursor in seen:
                raise ValueError("usage pagination loop")
            seen.add(cursor)
        cache[key] = (signature, len(searches))
        if len(cache) > _SEARCH_CACHE:
            cache.popitem(last=False)
        return len(searches)

    @owned
    async def reconcile(self, scope: Scope, session: ResourceRef) -> tuple[UsageObservation, ...]:
        values: list[UsageObservation] = []
        cursor: str | None = None
        seen: set[str] = set()
        while True:
            page = await self.list(scope, session, page=PageRequest(cursor=cursor, order="asc"))
            values.extend(page.data)
            if page.next_cursor is None:
                return tuple(values)
            if page.next_cursor in seen:
                raise ValueError("usage pagination loop")
            seen.add(page.next_cursor)
            cursor = page.next_cursor
