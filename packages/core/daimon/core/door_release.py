"""Validate the record of a signed read and compare its permissions."""

from __future__ import annotations

import base64
import re
from typing import Literal, Self, cast

from daimon.core.config import SignedServerName
from daimon.core.door_registration import DoorRegistration
from daimon.core.place_decision import History, Operation, Restriction, is_receiver_tool_restricted
from daimon.core.signed_evidence import SignedEvidence, SignedViewer
from daimon_door import strict_json
from pydantic import BaseModel, ConfigDict, field_validator, model_validator

_ID = re.compile(r"[1-9][0-9]*")
_HISTORY_KEY = re.compile(r"discord:([1-9][0-9]*):[1-9][0-9]*")
_REGISTRATION_DIGEST = re.compile(r"[A-Za-z0-9_-]{43}")
_POLICY_DIGEST = re.compile(r"[0-9a-f]{64}")
_INVALID = "invalid receiver release"
_RELEASE_CONFIG = ConfigDict(
    frozen=True,
    extra="forbid",
    strict=True,
    revalidate_instances="always",
    hide_input_in_errors=True,
)


def _valid_revision(value: object) -> bool:
    return type(value) is int and 0 <= value <= 2147483647


def _text(value: object) -> bool:
    return isinstance(value, str) and bool(value) and value == value.strip()


def _has_tool_key(name: str, key: object) -> bool:
    prefix = f"{name}/"
    return isinstance(key, str) and key.startswith(prefix) and _text(key[len(prefix) :])


def _history_guild(key: object) -> str:
    matched = _HISTORY_KEY.fullmatch(key) if isinstance(key, str) else None
    if matched is None:
        raise ValueError(_INVALID)
    return matched[1]


def _unique_ordered(values: tuple[str, ...]) -> bool:
    return all(left < right for left, right in zip(values, values[1:], strict=False))


def _array_as_tuple(value: object) -> object:
    if type(value) is list:
        return tuple(cast("list[object]", value))
    if type(value) is tuple:
        return cast("tuple[object, ...]", value)
    raise ValueError(_INVALID)


class ReleasedReceiver(BaseModel):
    model_config = _RELEASE_CONFIG

    name: SignedServerName
    registration_digest: str
    space_name: str
    operation_agent: str
    tool_key: str
    rooms: tuple[str, ...]
    open_threads: tuple[str, ...]

    @field_validator("rooms", "open_threads", mode="before")
    @classmethod
    def _history_arrays(cls, value: object) -> object:
        return _array_as_tuple(value)

    @model_validator(mode="after")
    def _valid_entry(self) -> Self:
        registered = self.registration_digest
        if _REGISTRATION_DIGEST.fullmatch(registered) is None:
            raise ValueError(_INVALID)
        raw_digest = base64.urlsafe_b64decode(f"{registered}=")
        if base64.urlsafe_b64encode(raw_digest).decode().rstrip("=") != registered:
            raise ValueError(_INVALID)

        if (
            not _text(self.space_name)
            or not _text(self.operation_agent)
            or not _has_tool_key(self.name, self.tool_key)
            or not _unique_ordered(self.rooms)
            or not _unique_ordered(self.open_threads)
        ):
            raise ValueError(_INVALID)
        for key in (*self.rooms, *self.open_threads):
            _history_guild(key)
        return self


class DoorRelease(BaseModel):
    model_config = _RELEASE_CONFIG

    v: Literal[1]
    thread_type: Literal[10, 11]
    category_id: str
    viewer_ids: tuple[str, ...]
    policy_digest: str
    receivers: tuple[ReleasedReceiver, ...]

    @field_validator("v", "thread_type", mode="before")
    @classmethod
    def _actual_integer(cls, value: object) -> object:
        if type(value) is not int:
            raise ValueError(_INVALID)
        return value

    @field_validator("viewer_ids", "receivers", mode="before")
    @classmethod
    def _release_arrays(cls, value: object) -> object:
        return _array_as_tuple(value)

    @model_validator(mode="after")
    def _valid_release(self) -> Self:
        if (
            not self.viewer_ids
            or not self.receivers
            or not _unique_ordered(self.viewer_ids)
            or _ID.fullmatch(self.category_id) is None
            or any(_ID.fullmatch(viewer) is None for viewer in self.viewer_ids)
            or (
                self.policy_digest != "none"
                and _POLICY_DIGEST.fullmatch(self.policy_digest) is None
            )
        ):
            raise ValueError(_INVALID)

        identities: set[tuple[str, str]] = set()
        registrations: dict[str, tuple[str, str, str]] = {}
        rooms: set[str] = set()
        open_threads: set[str] = set()
        for receiver in self.receivers:
            identity = (receiver.name, receiver.tool_key)
            registration = (
                receiver.registration_digest,
                receiver.space_name,
                receiver.operation_agent,
            )
            if (
                identity in identities
                or registrations.setdefault(receiver.name, registration) != registration
            ):
                raise ValueError(_INVALID)
            identities.add(identity)
            rooms.update(receiver.rooms)
            open_threads.update(receiver.open_threads)
        if (
            not rooms.isdisjoint(open_threads)
            or len({_history_guild(key) for key in rooms | open_threads}) > 1
        ):
            raise ValueError(_INVALID)
        return self


type Released = tuple[int, DoorRelease]


def _checked_history(history: History, guild: str) -> History:
    if type(history) is not History:
        raise ValueError(_INVALID)
    for keys in (history.rooms, history.open_threads, history.closed_threads):
        if (
            type(keys) is not tuple
            or any(_history_guild(key) != guild for key in keys)
            or len(set(keys)) != len(keys)
        ):
            raise ValueError(_INVALID)
    opened = set(history.open_threads)
    if not opened.isdisjoint(history.rooms) or not opened.isdisjoint(history.closed_threads):
        raise ValueError(_INVALID)
    return history


def _release_from_evidence(
    evidence: SignedEvidence, registration: DoorRegistration, operation: Operation
) -> DoorRelease:
    if type(registration) is not DoorRegistration or type(operation) is not Operation:
        raise ValueError(_INVALID)
    tool = operation.tool
    if (
        operation.listing is not False
        or tool is None
        or not _text(tool)
        or not _text(operation.agent)
        or not _text(operation.server)
        or not _text(operation.server_url)
        or evidence.receiver != registration.name
        or registration.name != operation.server
        or operation.server_url != registration.local_url
    ):
        raise ValueError(_INVALID)
    if (
        _ID.fullmatch(evidence.guild_id) is None
        or _ID.fullmatch(evidence.asker_id) is None
        or type(evidence.viewers) is not tuple
        or not evidence.viewers
        or any(type(viewer) is not SignedViewer for viewer in evidence.viewers)
    ):
        raise ValueError(_INVALID)
    viewer_ids = tuple(sorted(viewer.discord_id for viewer in evidence.viewers))
    if evidence.asker_id not in viewer_ids or not _unique_ordered(viewer_ids):
        raise ValueError(_INVALID)
    history = _checked_history(evidence.history, evidence.guild_id)

    restrictions = evidence.restrictions
    if type(restrictions) is not tuple:
        raise ValueError(_INVALID)
    keys: set[str] = set()
    for rule in restrictions:
        if (
            type(rule) is not Restriction
            or not _has_tool_key(operation.server, rule.tool_key)
            or rule.tool_key in keys
            or rule.rule not in ("allow", "ask", "deny")
            or rule.scope not in ("chat", "chat_and_routines")
        ):
            raise ValueError(_INVALID)
        keys.add(rule.tool_key)
    if is_receiver_tool_restricted(restrictions, server=operation.server, tool=tool):
        raise ValueError(_INVALID)

    receiver = ReleasedReceiver(
        name=registration.name,
        registration_digest=registration.digest,
        space_name=evidence.space_name,
        operation_agent=operation.agent,
        tool_key=f"{operation.server}/{tool}",
        rooms=tuple(sorted(history.rooms)),
        open_threads=tuple(sorted(history.open_threads)),
    )
    return DoorRelease(
        v=1,
        thread_type=evidence.thread_type,
        category_id=evidence.category_id,
        viewer_ids=viewer_ids,
        policy_digest=evidence.policy_digest,
        receivers=(receiver,),
    )


def release_for_read(
    evidence: SignedEvidence,
    *,
    registration: DoorRegistration,
    operation: Operation,
) -> Released:
    if type(evidence) is not SignedEvidence:
        raise ValueError(_INVALID)
    try:
        if not _valid_revision(evidence.policy_rev):
            raise ValueError(_INVALID)
        release = _release_from_evidence(evidence, registration, operation)
        return evidence.policy_rev, release
    except (ValueError, AttributeError, TypeError):
        raise ValueError(_INVALID) from None


def release_disposition(
    row: tuple[int | None, str | None] | None,
) -> Released | None:
    if type(row) is not tuple or len(row) != 2:
        raise ValueError(_INVALID)
    revision, source = row
    if revision is None and source is None:
        return None
    if revision is None or not _valid_revision(revision) or type(source) is not str:
        raise ValueError(_INVALID)
    try:
        document = strict_json(source)
        if (
            not isinstance(document, dict)
            or type(document.get("viewer_ids")) is not list
            or not isinstance(receivers := document.get("receivers"), list)
            or any(
                not isinstance(entry, dict)
                or type(entry.get("rooms")) is not list
                or type(entry.get("open_threads")) is not list
                for entry in receivers
            )
        ):
            raise ValueError(_INVALID)
        return revision, DoorRelease.model_validate(document)
    except ValueError:
        raise ValueError(_INVALID) from None


def release_still_matches(
    released: Released,
    *,
    receiver: ReleasedReceiver,
    evidence: SignedEvidence,
    registration: DoorRegistration,
    operation: Operation,
) -> bool:
    if (
        type(evidence) is not SignedEvidence
        or type(released) is not tuple
        or len(released) != 2
        or type(released[1]) is not DoorRelease
        or type(receiver) is not ReleasedReceiver
    ):
        return False

    try:
        revision, release = released
        release = DoorRelease.model_validate(release)
        receiver = ReleasedReceiver.model_validate(receiver)
        if (
            not _valid_revision(revision)
            or not _valid_revision(evidence.policy_rev)
            or revision != evidence.policy_rev
            or receiver not in release.receivers
        ):
            return False
        current = _release_from_evidence(evidence, registration, operation)
        if (
            release.policy_digest != current.policy_digest
            or release.thread_type != current.thread_type
            or release.category_id != current.category_id
            or release.viewer_ids != current.viewer_ids
        ):
            return False
        (active,) = current.receivers
        if (
            receiver.name != active.name
            or receiver.registration_digest != active.registration_digest
            or receiver.space_name != active.space_name
            or receiver.operation_agent != active.operation_agent
            or receiver.tool_key != active.tool_key
        ):
            return False
        if any(
            _history_guild(key) != evidence.guild_id
            for entry in release.receivers
            for key in (*entry.rooms, *entry.open_threads)
        ):
            return False
        return (
            set(receiver.rooms) <= set(evidence.history.rooms)
            and set(receiver.open_threads) <= set(evidence.history.open_threads)
            and set(receiver.open_threads).isdisjoint(evidence.history.closed_threads)
        )
    except (ValueError, AttributeError, TypeError):
        return False
