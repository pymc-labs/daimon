"""What the file's service returns: a plan, or the sentences that refuse a file."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

from daimon.core.ids import AccountId, PlatformKey, TenantId
from pydantic import JsonValue


@dataclass(frozen=True)
class Change:
    """One effect of applying a plan, in words: a gain widens who reads what (it needs the
    digest confirmed), a loss only narrows it."""

    kind: Literal["gain", "loss"]
    words: str


@dataclass(frozen=True)
class Resolved:
    """One name as written, and whom it means now: their account, their platform id and the
    name they were last seen with (display text only)."""

    written: str
    account_id: AccountId
    platform_id: PlatformKey
    name: str | None


@dataclass(frozen=True)
class Plan:
    """What applying a file makes: revision `revision` after `parent` (the head it was planned
    on), each group's accounts, each `<family>:<label>`'s groups, the changes against the head,
    the digest that binds them, and the file as it will be stored (`body`)."""

    tenant_id: TenantId
    workspace: PlatformKey
    parent: int | None
    revision: int
    people: tuple[Resolved, ...]
    groups: Mapping[str, tuple[AccountId, ...]]
    readers: Mapping[str, tuple[str, ...]]
    changes: tuple[Change, ...]
    digest: str
    body: Mapping[str, JsonValue]

    @property
    def gains(self) -> tuple[Change, ...]:
        return tuple(change for change in self.changes if change.kind == "gain")


@dataclass(frozen=True)
class Refused:
    """Why a file is not planned or applied: one sentence for each thing wrong. `plan` is the
    fresh plan when the file plans but cannot apply as confirmed, so the caller can show it."""

    sentences: tuple[str, ...]
    plan: Plan | None = None
