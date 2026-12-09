"""What became of each upload link: the evidence a take-back and a state query read.

Every publication of a name has a generation: an upload link's ``jti``, or an
admin route's own id. The live generation of a read-only notebook is on its
registry record (``BlogRecord.generation``) for as long as it is live, so
taking back a live notebook never depends on this file. This file answers the
rest: whether an upload is in flight (so a take-back can stop it committing),
whether a link was taken back and with what result, and whether a publication
that is no longer live had gone live.

What is kept, and for how long (``formal/notebook_undo``):

- an ``admitted`` link, until its upload ends or a restart marks it ``lost``;
- a take-back's result, until Daimon acknowledges it, whatever its age. Only
  the acknowledgement releases it, so a redriven take-back whose first answer
  was lost always hears the same result;
- anything else until ``max(exp, back_at) + HISTORY_SECONDS``. After that the
  state route says ``unknown``, never ``not_published``.

Pure functions over one file, like ``consumed_store``: a malformed file or
entry is treated as absent, and writes are atomic and private. Callers hold the
slug lock and call these with nothing awaited in between, which is what makes
each read-check-write one step (the host is one process per data directory:
``process_lock``).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, OnErrorOmit, TypeAdapter, ValidationError

from notebook_host.files import write_private_file

HISTORY_SECONDS = 7 * 86400
"""How long a finished link's record is kept after its expiry or its take-back."""

LinkState = Literal["admitted", "committed", "refused", "lost"]
"""An upload link's fate: let in and sending its body, published, refused
(taken back, too large, invalid, timed out), or cut short by a restart."""

TakeBackResult = Literal["removed", "stopped", "gone"]
"""What a take-back did: removed a live notebook, stopped an upload before it
was published, or found nothing of that generation to take back."""

_REGISTRY_MODE = 0o600


class LinkRecord(BaseModel):
    """One upload link's entry in ``generations.json``, keyed by its ``jti``."""

    slug: str
    exp: int
    # None: the link was never used, and the record exists only to keep a
    # take-back's result (a link burned before use).
    state: LinkState | None = None
    # A take-back's result, answered again to every later take-back of this
    # generation. While set, the link is refused, an admitted upload is refused
    # at its commit, and a data file bound to this generation is refused.
    back: TakeBackResult | None = None
    back_at: int | None = None
    # Daimon has settled its own rows from ``back``: the record may be pruned.
    acked: bool = False


_LINKS = TypeAdapter(dict[str, OnErrorOmit[LinkRecord]])


def load_links(path: Path) -> dict[str, LinkRecord]:
    """Read every link's record; a missing or malformed file reads as empty."""
    try:
        return _LINKS.validate_json(path.read_bytes())
    except (OSError, ValidationError):
        return {}


def _save(path: Path, records: dict[str, LinkRecord]) -> None:
    payload = {jti: rec.model_dump(mode="json") for jti, rec in records.items()}
    write_private_file(path, json.dumps(payload, indent=2).encode(), mode=_REGISTRY_MODE)


def _kept(rec: LinkRecord, now: int) -> bool:
    if rec.state == "admitted" or (rec.back is not None and not rec.acked):
        return True
    return max(rec.exp, rec.back_at or 0) + HISTORY_SECONDS > now


def _prune(records: dict[str, LinkRecord], *, now: int) -> dict[str, LinkRecord]:
    """Drop finished records past their history: never an upload in flight, and
    never a take-back result Daimon has not acknowledged."""
    return {jti: rec for jti, rec in records.items() if _kept(rec, now)}


def admit(path: Path, jti: str, *, slug: str, exp: int, now: int) -> bool:
    """Record an upload let in; False when the link already has a record (it was
    taken back before use). Prunes what is due, bounding the file."""
    records = _prune(load_links(path), now=now)
    if jti in records:
        _save(path, records)
        return False
    records[jti] = LinkRecord(slug=slug, exp=exp, state="admitted")
    _save(path, records)
    return True


def still_admitted(path: Path, jti: str) -> bool:
    """Whether an upload may commit: admitted, and not taken back since."""
    found = load_links(path).get(jti)
    return found is not None and found.state == "admitted" and found.back is None


def data_refused(path: Path, *, slug: str, generation: str | None) -> bool:
    """Whether a data file may no longer land because its publication was taken back.

    A link bound to a generation is refused once that generation has a
    take-back result. A link made before links were bound (``None``) is refused
    once any generation of the name has one. No clock is compared: Daimon's
    clock and the host's may disagree.
    """
    records = load_links(path)
    if generation is not None:
        found = records.get(generation)
        return found is not None and found.back is not None
    return any(rec.slug == slug and rec.back is not None for rec in records.values())


def is_taken_back(path: Path, generation: str) -> bool:
    """Whether ``generation`` has a kept ``removed`` or ``stopped`` result: it is
    never to be served again."""
    found = load_links(path).get(generation)
    return found is not None and found.back in ("removed", "stopped")


def finish(path: Path, jti: str, state: Literal["committed", "refused"]) -> None:
    """Settle an admitted upload once; a record in any other state is left as it is."""
    records = load_links(path)
    found = records.get(jti)
    if found is None or found.state != "admitted":
        return
    records[jti] = found.model_copy(update={"state": state})
    _save(path, records)


def take_back(
    path: Path, jti: str, *, slug: str, exp: int, result: TakeBackResult, now: int
) -> None:
    """Keep a take-back's result until it is acknowledged.

    ``removed`` also records the link as committed: it was live, so it was
    published, even if its history had been pruned while it was live.
    """
    records = load_links(path)
    found = records.get(jti) or LinkRecord(slug=slug, exp=exp)
    kept = found.model_copy(update={"back": result, "back_at": now, "acked": False})
    if result == "removed":
        kept = kept.model_copy(update={"state": "committed"})
    records[jti] = kept
    _save(path, records)


def acknowledge(path: Path, jti: str, *, now: int) -> bool:
    """Daimon settled its rows from this take-back: release the result, and prune
    what is due now. Safe to repeat; False when there is no result to acknowledge
    (none was kept, or it was already pruned)."""
    records = load_links(path)
    found = records.get(jti)
    if found is None or found.back is None:
        return False
    records[jti] = found.model_copy(update={"acked": True})
    _save(path, _prune(records, now=now))
    return True


def mark_lost(path: Path, committed: dict[str, str]) -> list[str]:
    """At start-up, settle every upload that was in flight when the host stopped.

    Its request died with the process. ``committed`` maps a slug to its
    registry record's generation: an upload whose record was written before the
    stop had committed; any other is ``lost``. Returns the settled ``jti``s.
    """
    records = load_links(path)
    changed: list[str] = []
    for jti, rec in records.items():
        if rec.state != "admitted":
            continue
        state: LinkState = "committed" if committed.get(rec.slug) == jti else "lost"
        records[jti] = rec.model_copy(update={"state": state})
        changed.append(jti)
    if changed:
        _save(path, records)
    return changed
