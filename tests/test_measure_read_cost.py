"""The by-hand measure of the copy's reads (`scripts/measure_read_cost.py`): its arithmetic and
the server it builds, not its timings, which are taken by hand at the gate's size."""

from __future__ import annotations

import importlib.util
import sys
from datetime import UTC, datetime
from pathlib import Path

from daimon.core.directory import Population
from daimon.core.ids import discord_room, person_identity
from daimon.data.connectors.discord.rooms import holder_of

_SPEC = importlib.util.spec_from_file_location(
    "measure_read_cost", Path(__file__).resolve().parents[1] / "scripts" / "measure_read_cost.py"
)
assert _SPEC and _SPEC.loader
measure = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = measure
_SPEC.loader.exec_module(measure)


def test_the_set_holds_the_size_asked_and_the_readers_and_gates_it_promises() -> None:
    """Days and chunks add up to the size asked, threads holding days of their own under their
    parents' readers; the busy room lists `listed` people, the open
    room none; the widest reader reads every room, the narrow one two, the middle about
    half; each asker has a direct chat. A p95 at a gate's limit is over it."""
    size = measure.Size(rooms=7, people=70, days=52, chunks=97, listed=64)
    assert size.problem() is None
    assert measure.Size(7, 70, 6, 97, 64).problem() is not None, "a room with no day"
    assert measure.Size(7, 64, 52, 97, 64).problem() is not None, "the busy room is everyone's"
    assert sum(size.days_of(r) for r in range(size.rooms)) == size.days
    assert sum(size.chunks_of(n) for n in range(size.days)) == size.chunks
    threaded = measure.Size(7, 70, 52, 97, 64, threads=3)
    assert sum(threaded.days_of(n) for n in range(threaded.places)) == threaded.days
    assert measure.Size(7, 70, 9, 97, 64, threads=3).problem() is not None, "a thread, no day"
    keys = [threaded.key(n) for n in range(threaded.places)]
    assert len(set(keys)) == 10 and all("/" in k for k in keys[7:]), "three threads"
    assert {holder_of(k) for k in keys} == set(keys[:7]), "a thread's days are its parent's"

    directory = measure.server_directory(size, datetime(2026, 12, 1, tzinfo=UTC))
    rooms = {r.room_key: r for r in directory.rooms}
    busy = rooms[discord_room(measure.GUILD, measure.channel_id(measure.BUSY))]
    open_room = rooms[discord_room(measure.GUILD, measure.channel_id(measure.OPEN))]
    assert len(busy.readers) == size.listed
    assert open_room.unlisted == {Population.WORKSPACE_FULL_MEMBERS}
    reach = {
        name: sum(
            1
            for r in directory.rooms
            if r.kind == "channel"
            and (r.unlisted or person_identity("discord", measure.GUILD, measure.user_id(p))
                 in {reader.identity for reader in r.readers})
        )
        for name, p in measure.READERS.items()
    }  # fmt: skip
    assert reach == {"widest": 7, "middle": 5, "narrow": 2}
    assert sorted(r.kind for r in directory.rooms).count("dm") == len(measure.READERS)

    assert measure.percentiles([float(n) for n in range(1, 21)]) == (10.5, 19.0)
    assert measure.under([99.0], 100.0, over_means="x") == "under 100 ms: pass"
    assert measure.under([100.0], 100.0, over_means="batch") == "over 100 ms: batch"
