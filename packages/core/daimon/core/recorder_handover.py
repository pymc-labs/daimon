"""Hand the meeting recorder's sign-ins over from the source system at the switch.

At the switch, once the source system has stopped renewing them, an operator gives Daimon
the recorder sign-ins it held: the workspace's own (with the recorder webhook's signing
secret) and each person's. The operator's file says nothing about whose a person's
sign-in is; the recorder does (`recorder_sign_in.import_person_recorder_sign_in`).

The file, read from a path or standard input, never from an argument or the environment,
and never kept or copied:

    {"workspace": {"access_token": "...", "refresh_token": "...", "client_id": "...",
                   "token_url": "https://signin.bluedothq.com/...",
                   "expires_at": "2026-12-20T03:30:00+00:00",
                   "webhook_secret": "whsec_..."},
     "people": [{"access_token": "...", "refresh_token": "...", "client_id": "...",
                 "token_url": "https://signin.bluedothq.com/...",
                 "expires_at": "2026-12-20T03:31:00+00:00"}]}

Both keys are optional; `webhook_secret` too (without it, any secret saved stays). The whole
file is checked before anything is read or sent: each entry's shape, and its sign-in
address: a person's exactly the recorder's sign-in host (`recorder_sign_in.sign_in_address`),
the workspace's the recorder's as its store checks it (`recorder_api.recorder_address`).

The recorder rotates refresh tokens and refuses one sent twice, so nothing here sends one
outside the claim-first renewal:

- The workspace's sign-in is saved as it is; the meetings copy renews it claim first when it
  is due (`daimon.adapters.history_sync.recorder.SignIn`).
- A person's sign-in is read once with its access token (`get_current_user`) to learn
  whose it is, and saved for the one person whose linked company email that is. A token
  with too little left to be read is skipped with nothing sent (`TokenEnded`). Once saved,
  one that is due is renewed at once through the claim-first rule
  (`recorder_sign_in.keep_alive`). What it says is the state at the end: one that renewal
  removed (the recorder refused it) is not saved.
- A sign-in already saved with the very same tokens is found without a call; one saved that
  ends later, or one being renewed, is kept. A save writes only where nothing was saved
  since its read, so it never replaces a newer sign-in another writer saved meanwhile. A
  second run writes nothing and renews nothing; only a person's sign-in renewed since the
  first is read once more, to find the newer one saved.
- When the recorder asks to wait, at a read or a renewal, the run stops: nothing more is
  sent, and the rest of the file is listed as not tried.

A dry run calls nothing: it checks the file, finds what is already saved, and says what a
real run would do. What it prints: the entry's place in the file (`people[3]`), outcomes,
counts and fixed reasons. Never a token, a secret, an email, a part of one, or a person;
and an error in the file names the entry's place, never a key or a value from it.
"""

from __future__ import annotations

import base64
import binascii
import json
import uuid
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Final, Literal, cast

import httpx
from daimon.core.errors import StoreError
from daimon.core.history_copy import (
    RECORDER_KEY,
    RECORDER_RECONNECT,
    RECORDER_RENEWING,
    RECORDER_SECRET_PREFIX,
)
from daimon.core.key_home import SavedKey, copy_key, replace_copy_key
from daimon.core.recorder_api import RateLimited, RecorderError, SignInRefused, recorder_address
from daimon.core.recorder_sign_in import (
    PERSON_RENEW_SECONDS,
    SAVE_TRIES,
    Given,
    NoOneHere,
    TokenEnded,
    already_saved,
    database_now,
    import_person_recorder_sign_in,
    keep_alive,
    sign_in_address,
    token_until,
)
from daimon.core.stores import space_keys
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_FIELDS: Final = ("access_token", "refresh_token", "client_id", "token_url", "expires_at")


class FileError(ValueError):
    """What is wrong with the file, by the entry's place and a fixed field name: never a key
    or a value from the file."""


@dataclass(frozen=True)
class Entry:
    """One sign-in in the file: where it is (`people[3]`), checked."""

    label: str
    given: Given
    webhook_secret: str | None = field(default=None, repr=False)


@dataclass(frozen=True)
class HandOver:
    workspace: Entry | None
    people: tuple[Entry, ...]


def _signing_secret(value: object) -> bool:
    """Whether `value` is a signing secret the webhook can check deliveries with."""
    if not isinstance(value, str) or not value.startswith(RECORDER_SECRET_PREFIX):
        return False
    try:
        return bool(base64.b64decode(value.removeprefix(RECORDER_SECRET_PREFIX), validate=True))
    except (ValueError, binascii.Error):
        return False


def _entry(label: str, row: object, *, workspace: bool) -> Entry:
    if not isinstance(row, dict):
        raise FileError(f"{label}: not an object.")
    found = cast("dict[str, Any]", row)
    allowed = {*_FIELDS, "webhook_secret"} if workspace else set(_FIELDS)
    if any(k not in allowed for k in found):
        raise FileError(f"{label}: has a field that is not part of the file's shape.")
    for name in _FIELDS:
        if not isinstance(found.get(name), str) or not found[name]:
            raise FileError(f"{label}: {name}: missing or not text.")
    try:
        expires = datetime.fromisoformat(found["expires_at"].replace("Z", "+00:00"))
    except ValueError:
        raise FileError(f"{label}: expires_at: not a date and time.") from None
    if expires.tzinfo is None:
        raise FileError(f"{label}: expires_at: has no time zone.")
    try:
        ends = expires.astimezone(UTC)
    except (ValueError, OverflowError):
        raise FileError(f"{label}: expires_at: not a date and time.") from None
    try:
        given = Given.of(
            {**found, "expires_at": ends}, recorder_address if workspace else sign_in_address
        )
    except (ValueError, TypeError, RecorderError):
        raise FileError(f"{label}: token_url: not the recorder's sign-in address.") from None
    secret = found.get("webhook_secret")
    if secret is not None and not _signing_secret(secret):
        raise FileError(f"{label}: webhook_secret: not a webhook signing secret.")
    return Entry(label, given, secret)


def parse(doc: object) -> HandOver:
    """The file, checked whole before anything is read or sent."""
    if not isinstance(doc, dict):
        raise FileError("the file is not a JSON object.")
    found = cast("dict[str, Any]", doc)
    if any(k not in ("workspace", "people") for k in found):
        raise FileError("the file has a field that is not part of its shape.")
    workspace = found.get("workspace")
    people = found.get("people", [])
    if not isinstance(people, list):
        raise FileError("people: not a list.")
    return HandOver(
        None if workspace is None else _entry("workspace", workspace, workspace=True),
        tuple(
            _entry(f"people[{i}]", row, workspace=False)
            for i, row in enumerate(cast("list[object]", people))
        ),
    )


def loads(text: str) -> HandOver:
    """Parse the file's text. A file that is not JSON says where, never what: no error here
    names a key or a value from the file, since either may be a secret."""
    try:
        doc = json.loads(text)
    except json.JSONDecodeError as exc:
        raise FileError(f"not JSON (line {exc.lineno}, column {exc.colno}).") from None
    except (ValueError, RecursionError):
        raise FileError("not JSON that can be read.") from None
    return parse(doc)


# ---- Handing over --------------------------------------------------------------------------

Outcome = Literal[
    "saved",
    "replaced",
    "already",
    "kept",
    "busy",
    "unreadable",
    "lost",
    "gone",
    "no_one",
    "ended",
    "refused",
    "failed",
    "waiting",
    "would_read",
]


@dataclass(frozen=True)
class Result:
    label: str
    outcome: Outcome
    note: str = ""
    wrote: Literal["saved", "replaced"] | None = None
    """What the run wrote for this entry, whatever became of it after: a sign-in saved or
    replaced and then removed by its renewal still changed what was saved."""

    @property
    def written(self) -> Literal["saved", "replaced"] | None:
        if self.note == "would be":
            return None
        if self.outcome in ("saved", "replaced"):
            return "saved" if self.outcome == "saved" else "replaced"
        return self.wrote


_SAID: Final[Mapping[Outcome, str]] = {
    "saved": "saved",
    "replaced": "saved in place of an older one",
    "already": "already saved; unchanged",
    "kept": "a sign-in that ends later is saved; kept",
    "busy": "not saved: the saved one is being renewed right now; run again in a minute",
    "unreadable": "not saved: a sign-in is saved that the encryption keys set can't open; "
    "it is left as it is",
    "lost": "not saved: it was saved, then the recorder refused to renew it, so it was "
    "removed; the person signs in again",
    "gone": "not saved: it was saved, then removed elsewhere before its renewal",
    "no_one": "not saved: the recorder's email for it is no one's linked email here, or "
    "more than one person's",
    "ended": "not saved: its access token has ended, so it can't be read; nothing was sent",
    "refused": "not saved: the recorder refused its access token",
    "failed": "not saved: the recorder did not answer",
    "waiting": "not tried: the recorder asked to wait; run again later",
    "would_read": "would be read at the recorder once and saved for the person whose "
    "linked email it gives",
}
_RENEWED: Final[Mapping[str, str]] = {
    "fresh": "it was due and is renewed",
    "busy": "it was due; its renewal is under way elsewhere",
    "failed": "it was due; its renewal failed, and the copy tries again on its next pass",
    "waiting": "it was due, but the recorder asked to wait, so it is not renewed yet; the copy "
    "renews it after",
}
_LOST: Final[Mapping[str, Outcome]] = {"removed": "lost", "gone": "gone"}
"""A renewal after the save that left no sign-in saved: the save does not count."""
_NOT_SAVED: Final = frozenset(
    {"busy", "unreadable", "lost", "gone", "no_one", "ended", "refused", "failed", "waiting"}
)


def _when(value: object) -> datetime | None:
    """A saved sign-in's end, or None when it has none that can be read."""
    try:
        at = datetime.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        return None
    return at if at is not None and at.tzinfo is not None else None


async def _workspace(
    session: AsyncSession, tenant_id: uuid.UUID, entry: Entry, *, dry_run: bool
) -> Result:
    """Save the workspace's sign-in as it is, unless the same is saved or one that ends later.
    One the recorder refused is replaced whatever its end; one whose renewal is under way is
    left alone, to try again once it ends. Nothing is written over a key another write saved
    after the read: a first save inserts only where none is saved, a replace writes only over
    the copy read, and either, losing that race, reads again and judges again."""
    given = entry.given
    lost = False
    for _ in range(SAVE_TRIES):
        values: dict[str, Any] = {
            "access_token": given.access_token,
            "refresh_token": given.refresh_token,
            "client_id": given.client_id,
            "token_url": str(given.address),
            "expires_at": given.expires_at.isoformat(),
        }
        try:
            saved = await copy_key(session, tenant_id, RECORDER_KEY)
        except space_keys.CopyKeyUnreadable:
            return Result(entry.label, "unreadable")  # saved, and the keys set can't open it
        if isinstance(saved, SavedKey):
            old = saved.values
            secret = entry.webhook_secret or old.get("webhook_secret")
            if secret:
                values["webhook_secret"] = secret
            refused = bool(old.get(RECORDER_RECONNECT))
            if old.get(RECORDER_RENEWING) and not refused:
                return Result(entry.label, "busy")
            same = all(old.get(k) == values.get(k) for k in ("access_token", "refresh_token"))
            if same and not refused and old.get("webhook_secret") == values.get("webhook_secret"):
                return Result(entry.label, "already")
            ends = _when(old.get("expires_at"))
            if ends is not None and ends > given.expires_at and not (same or refused):
                return Result(entry.label, "kept")
            if dry_run:
                return Result(entry.label, "replaced", "would be")
            if await replace_copy_key(session, tenant_id, RECORDER_KEY, saved, values):
                return Result(entry.label, "replaced")
            continue  # it changed since the read: judge the newer one
        if lost:
            return Result(entry.label, "unreadable")  # a key is there the keys set can't open
        if entry.webhook_secret:
            values["webhook_secret"] = entry.webhook_secret
        if dry_run:
            return Result(entry.label, "saved", "would be")
        lost = not await space_keys.save_copy_key(
            session, tenant_id=tenant_id, name=RECORDER_KEY, values=values, if_absent=True
        )
        if not lost:
            return Result(entry.label, "saved")
    return Result(entry.label, "busy")


async def _person(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    entry: Entry,
    http: httpx.AsyncClient,
    *,
    dry_run: bool,
    clock: Callable[[], datetime],
    now: Callable[[], datetime] | None,
) -> tuple[Result, bool]:
    """What became of one person's sign-in, and whether the recorder asked to wait (the run
    stops then). The outcome is the state at the end: a sign-in a renewal after the save
    left unsaved counts as not saved."""
    given = entry.given
    async with sessions() as session:
        if await already_saved(session, tenant_id, given) is not None:
            return Result(entry.label, "already"), False
        at = now() if now is not None else await database_now(session)
        if given.ended(at):
            return Result(entry.label, "ended"), False
        if dry_run:
            return Result(entry.label, "would_read"), False
        try:
            account, saving = await import_person_recorder_sign_in(
                session, tenant_id, given, http, clock=clock, now=now
            )
        except TokenEnded:
            return Result(entry.label, "ended"), False
        except NoOneHere:
            return Result(entry.label, "no_one"), False
        except SignInRefused:
            return Result(entry.label, "refused"), False
        except RateLimited:
            return Result(entry.label, "waiting"), True
        except RecorderError:
            return Result(entry.label, "failed"), False
        await session.commit()
    due = token_until(given.access_token, given.expires_at, at) is None
    if saving not in ("saved", "replaced") or not due:
        return Result(entry.label, saving), False
    # Due: renewed now through the claim-first rule, so it does not lapse before the
    # copy's next pass.
    try:
        kept = await keep_alive(sessions, tenant_id, account, http, now=now)
    except RateLimited:
        return Result(entry.label, saving, _RENEWED["waiting"]), True
    if kept in _LOST:
        note = "the older one it replaced is gone too" if saving == "replaced" else ""
        return Result(entry.label, _LOST[kept], note, wrote=saving), False
    return Result(entry.label, saving, _RENEWED[kept]), False


async def hand_over(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    given: HandOver,
    http: httpx.AsyncClient,
    *,
    dry_run: bool,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    now: Callable[[], datetime] | None = None,
) -> list[Result]:
    """Save the workspace's sign-in, then each person's, each in its own transaction; one
    person's failure leaves the others alone. A wait the recorder asks for, at the read of
    whose a sign-in is or at its renewal, stops the run: that entry says what it reached, and
    the rest are listed as not tried. `now` stands in for the database's clock in tests."""
    if http.follow_redirects:
        raise ValueError("the recorder's client must not follow redirects")
    async with sessions() as session:
        tenant = await get_tenant(session, tenant_id)
        if tenant is None or tenant.archived_at is not None:
            raise StoreError("Select an active tenant.")
    results: list[Result] = []
    if given.workspace is not None:
        async with sessions() as session:
            results.append(await _workspace(session, tenant_id, given.workspace, dry_run=dry_run))
            await (session.rollback() if dry_run else session.commit())
    for i, entry in enumerate(given.people):
        result, wait = await _person(
            sessions, tenant_id, entry, http, dry_run=dry_run, clock=clock, now=now
        )
        results.append(result)
        if wait:
            results.extend(Result(e.label, "waiting") for e in given.people[i + 1 :])
            break
    return results


def _changed(wrote: int, replaced: int, removed: int) -> str:
    """What the run changed, apart from what is saved at the end: "Nothing changed." only
    when it wrote nothing (and so removed nothing)."""
    if not wrote:
        return " Nothing changed."
    said = f" Written: {wrote}"
    if replaced:
        said += f", {replaced} in place of older ones"
    if removed:
        said += f"; removed since: {removed}"
    return said + "."


async def run(
    sessions: async_sessionmaker[AsyncSession],
    out: Callable[[str], None],
    *,
    tenant_id: uuid.UUID,
    given: HandOver,
    dry_run: bool,
    http: httpx.AsyncClient | None = None,
    now: Callable[[], datetime] | None = None,
) -> int:
    """Hand over and say what became of each sign-in; 1 when one was not saved."""
    if http is None:
        async with httpx.AsyncClient(follow_redirects=False, timeout=PERSON_RENEW_SECONDS) as own:
            return await run(
                sessions, out, tenant_id=tenant_id, given=given, dry_run=dry_run, http=own, now=now
            )
    results = await hand_over(sessions, tenant_id, given, http, dry_run=dry_run, now=now)
    for r in results:
        said = _SAID[r.outcome]
        if r.note == "would be":
            said = f"would be {said}"
        elif r.note:
            said = f"{said}; {r.note}"
        out(f"{r.label}: {said}")
    if given.workspace is not None and not given.workspace.webhook_secret:
        out("No webhook signing secret in the file: the meetings webhook stays as it was.")
    count = Counter(r.outcome for r in results)
    saved = count["saved"] + count["replaced"]
    wrote = [r.written for r in results if r.written is not None]
    removed = count["lost"] + count["gone"]
    people = len(given.people)
    if dry_run:
        out(
            f"Dry run: {people} people's sign-ins: {count['already']} already saved, "
            f"{count['would_read']} to read and match, {count['ended']} ended. "
            "Nothing was sent or written."
        )
    else:
        out(
            f"Saved {saved} sign-ins; {count['already']} already saved, {count['kept']} "
            f"kept as newer, {count['no_one']} matched no one, {count['ended']} ended, "
            f"{count['refused'] + count['failed'] + count['lost'] + count['gone']} failed, "
            f"{count['busy'] + count['unreadable'] + count['waiting']} not tried."
            + _changed(len(wrote), wrote.count("replaced"), removed)
        )
    return 1 if any(r.outcome in _NOT_SAVED for r in results) else 0


__all__ = ["Entry", "FileError", "HandOver", "Result", "hand_over", "loads", "parse", "run"]
