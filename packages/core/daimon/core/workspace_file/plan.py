"""A file's plan: whom each name means now, each gain and loss against the head, and a digest.

Names resolve fresh at plan time and the plan shows whom. A username that now means another
account than the head held under it shows as a loss for the old person and a gain for the new
one, so membership never moves without being shown. The digest binds the plan: apply plans
again and refuses when anything that decides the result has moved.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

from daimon.core.ids import AccountId, InvalidId, PlatformKey, TenantId
from daimon.core.stores import platform_names
from daimon.core.stores import workspace_file_revisions as revisions
from daimon.core.stores.domain import WorkspaceFileRevisionRow
from daimon.core.workspace_file.lines import FamilyLine, FileLines, canonical, read_lines
from daimon.core.workspace_file.model import Change, Plan, Refused, Resolved
from daimon.core.workspace_file.reading import tenant_of
from pydantic import JsonValue, TypeAdapter
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class _Side:
    """One side of the comparison: the head's revision or the file's plan."""

    groups: Mapping[str, Sequence[AccountId]]
    readers: Mapping[str, Sequence[str]]
    families: Mapping[str, FamilyLine]
    people: Mapping[str, AccountId]


_FAMILIES: TypeAdapter[tuple[FamilyLine, ...]] = TypeAdapter(tuple[FamilyLine, ...])
_EMPTY = _Side({}, {}, {}, {})


def _head_side(head: WorkspaceFileRevisionRow | None) -> _Side:
    if head is None:
        return _EMPTY
    families = _FAMILIES.validate_python(head.body.get("tool_families") or [])
    return _Side(
        {group: tuple(AccountId(a) for a in accounts) for group, accounts in head.groups.items()},
        head.readers,
        {family.key: family for family in families},
        {name: AccountId(account) for name, account in head.people.items()},
    )


def _unresolved(found: platform_names.Unresolved) -> str:
    match found.why:
        case "never_seen":
            return f"No one here has been seen with the username {found.name}."
        case "several_people":
            each = ", ".join(f"{key.key()} ({handle})" for key, handle in found.holders)
            return (
                f"{len(found.holders)} people here have been seen with the username "
                f"{found.name}: {each}; write the one you mean as their platform id."
            )
        case "no_account":
            return f"{found.name} has no account here."


async def _resolve(
    session: AsyncSession, tenant_id: TenantId, names: Iterable[str]
) -> tuple[list[Resolved], list[str]]:
    """Each distinct name, resolved now; and a sentence for each that names nobody here."""
    resolved: list[Resolved] = []
    said: list[str] = []
    for name in dict.fromkeys(names):
        try:
            found = await platform_names.find_person(session, tenant_id, name)
        except InvalidId as exc:
            said.append(f"{name} is not a platform id this file can hold: {exc}.")
            continue
        if isinstance(found, platform_names.Unresolved):
            said.append(_unresolved(found))
        else:
            resolved.append(Resolved(name, found.account_id, found.platform_id, found.name))
    return resolved, said


def _revision_after(
    lines: FileLines, head: WorkspaceFileRevisionRow | None
) -> tuple[int, list[str]]:
    """The revision applying the file makes, and a sentence if its parent is not the head."""
    workspace = lines.workspace.key()
    said: list[str] = []
    if head is None:
        if lines.parent is not None:
            said.append(f"{workspace} has no file yet: a first file has no parent.")
        revision = 1
    else:
        if lines.parent != head.revision:
            said.append(
                f"The head of {workspace} is revision {head.revision}: write "
                f"`parent: {head.revision}` and plan again."
            )
        revision = head.revision + 1
    if lines.revision is not None and lines.revision != revision:
        said.append(f"Applying this file makes revision {revision}, not {lines.revision}.")
    return revision, said


class _Labels:
    """How the plan names an account: as the file writes it, or as the head did. A username
    that now means someone else names both people, each marked."""

    def __init__(self, head: _Side, new: _Side) -> None:
        self._moved = {
            name
            for name, account in new.people.items()
            if head.people.get(name, account) != account
        }
        self._new = _first_names(new.people)
        self._old = _first_names(head.people)

    def of(self, account: AccountId) -> str:
        if (name := self._new.get(account)) is not None:
            return f"{name} (the new account)" if name in self._moved else name
        if (name := self._old.get(account)) is not None:
            return f"{name} (the old account)" if name in self._moved else name
        return f"the account {account}"


def _first_names(people: Mapping[str, AccountId]) -> dict[AccountId, str]:
    named: dict[AccountId, str] = {}
    for name, account in people.items():
        named.setdefault(account, name)
    return named


def _group_changes(head: _Side, new: _Side, labels: _Labels) -> list[Change]:
    changes: list[Change] = []
    for group in sorted({*head.groups, *new.groups}):
        before, after = head.groups.get(group, ()), new.groups.get(group, ())
        changes += [
            Change("loss", f"{labels.of(a)} loses {group}") for a in before if a not in after
        ]
        changes += [
            Change("gain", f"{labels.of(a)} gains {group}") for a in after if a not in before
        ]
    return changes


def _family_changes(head: _Side, new: _Side) -> list[Change]:
    changes: list[Change] = []
    for key in sorted({*head.families, *new.families}):
        before, after = head.families.get(key), new.families.get(key)
        if after is None:
            changes.append(Change("loss", f"{key} is turned off"))
        elif before is None:
            changes.append(Change("gain", f"{key} is turned on"))
        else:
            if before.connection != after.connection:
                changes.append(
                    Change(
                        "gain",
                        f"{key} connects to {after.connection} (was {before.connection})",
                    )
                )
            if before.namespace != after.namespace:
                changes.append(
                    Change(
                        "gain",
                        f"{key} reads namespace {after.namespace!r} (was {before.namespace!r})",
                    )
                )
    return changes


def _reader_changes(head: _Side, new: _Side) -> list[Change]:
    changes: list[Change] = []
    for key in sorted({*head.readers, *new.readers}):
        family, _, label = key.partition(":")
        before, after = head.readers.get(key, ()), new.readers.get(key, ())
        changes += [
            Change("loss", f"{label} in {family} is no longer read by {g}")
            for g in before
            if g not in after
        ]
        changes += [
            Change("gain", f"{label} in {family} is read by {g}") for g in after if g not in before
        ]
    return changes


def _changes_between(head: _Side, new: _Side) -> tuple[Change, ...]:
    """Every gain and loss applying `new` over `head` makes, losses of a group first."""
    labels = _Labels(head, new)
    return (
        *_group_changes(head, new, labels),
        *_family_changes(head, new),
        *_reader_changes(head, new),
    )


def digest_of(
    workspace: PlatformKey,
    parent: int | None,
    body: Mapping[str, JsonValue],
    people: Sequence[Resolved],
    gains: Sequence[Change],
) -> str:
    """The first 16 hex characters of a SHA-256 over canonical JSON of the workspace, the
    parent, the file, every resolved account and every gain: any of them moving between plan
    and apply gives another digest."""
    bound: dict[str, JsonValue] = {
        "workspace": workspace.key(),
        "parent": parent,
        "file": dict(body),
        "accounts": {p.written: str(p.account_id) for p in people},
        "gains": [change.words for change in gains],
    }
    text = json.dumps(bound, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def _new_side(lines: FileLines, resolved: Sequence[Resolved]) -> _Side:
    account = {p.written: p.account_id for p in resolved}
    groups = {
        name: tuple(dict.fromkeys(account[p] for p in group.people))
        for name, group in lines.groups.items()
    }
    readers = {
        f"{family.key}:{label}": tuple(dict.fromkeys(reader.groups))
        for family in lines.tool_families
        for label, reader in family.readers.items()
    }
    families = {family.key: family for family in lines.tool_families}
    return _Side(groups, readers, families, account)


async def _plan(session: AsyncSession, lines: FileLines) -> Plan | Refused:
    """The plan of a file already read: resolve its names now and compare it with the head."""
    workspace = lines.workspace
    tenant_id = await tenant_of(session, workspace)
    if tenant_id is None:
        return Refused((f"Daimon is not installed in {workspace.key()}.",))
    head = await revisions.head(session, tenant_id=tenant_id)
    revision, said = _revision_after(lines, head)
    names = (name for name in sorted(lines.groups) for name in lines.groups[name].people)
    resolved, unresolved = await _resolve(session, tenant_id, names)
    if said or unresolved:
        return Refused((*said, *unresolved))
    new = _new_side(lines, resolved)
    changes = _changes_between(_head_side(head), new)
    parent = None if head is None else head.revision
    body = canonical(lines)
    gains = [change for change in changes if change.kind == "gain"]
    return Plan(
        tenant_id=tenant_id,
        workspace=workspace,
        parent=parent,
        revision=revision,
        people=tuple(resolved),
        groups={name: tuple(accounts) for name, accounts in new.groups.items()},
        readers={key: tuple(groups) for key, groups in new.readers.items()},
        changes=changes,
        digest=digest_of(workspace, parent, body, resolved, gains),
        body=body,
    )


async def plan_file(session: AsyncSession, text: str) -> Plan | Refused:
    """Read `text`, resolve its names now and compare it with the workspace's head. Changes
    nothing."""
    lines = read_lines(text)
    return lines if isinstance(lines, Refused) else await _plan(session, lines)


def plan_words(plan: Plan) -> tuple[str, ...]:
    """The plan as an operator reads it: whom each name means, each gain and loss, the digest."""
    whom = tuple(
        f"{p.written} is {p.platform_id.key()}"
        if p.written != p.platform_id.key()
        else f"{p.written} is {p.name or 'a person here with no name on file'}"
        for p in plan.people
    )
    changes = tuple(change.words for change in plan.changes) or ("No change in who reads what.",)
    return (*whom, *changes, f"digest {plan.digest}")
