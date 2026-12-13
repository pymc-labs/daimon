"""An agent's stored keys (its `.env`): the names, and adding or removing one.

Values go in and never come out. The rules are the chat key flow's: a new name
is a contribution any setup-seeing actor may make; replacing or removing takes
an admin or the agent's owner (`operation_policy`).

With Spaces On, the page is the person's own place: it lists each copy of a key in their
Spaces, with the Space it is in, and saves into one of them (`daimon.core.key_saves`), with
these rules on top. A replace or removal names the copy's version; a save without one only
adds. Off and Report only, each function below is today's, by agent.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from daimon.core import key_saves, space_reads
from daimon.core.agent_editing import (
    AgentActor,
    AgentEditDeps,
    AgentEditError,
    AgentEditRefusal,
)
from daimon.core.agent_target import AgentTarget, ChangeRecorder, load_target, require_setup
from daimon.core.constants import MAX_SECRET_VALUE_BYTES
from daimon.core.credential_submit import env_name_refusal
from daimon.core.env_file import env_alias_shadowed, env_name_problem
from daimon.core.errors import StoreError
from daimon.core.operation_policy import OperationKind, TargetFacts, decide_operation
from daimon.core.stores.agent_files import (
    AgentEnvEncryptionRequiredError,
    agent_env_writes_allowed,
    delete_agent_file,
    list_agent_file_revisions,
    lock_agent_keys,
    put_agent_file_if_unchanged,
)
from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncSession


class KeyName(BaseModel):
    model_config = ConfigDict(frozen=True)

    key: str
    updated_at: datetime
    # Spaces On only: the copy a replace or removal acts on, and whether this person may;
    # the Space it is in, named by its effect.
    version: str | None = None
    can_change: bool | None = None
    note: str | None = None
    space: uuid.UUID | None = None
    space_label: str | None = None


class KeySpace(BaseModel):
    """A Space a key saved from the page can go into, named by its effect."""

    model_config = ConfigDict(frozen=True)

    id: uuid.UUID
    label: str


async def _by_place(deps: AgentEditDeps, actor: AgentActor) -> key_saves.Here | None:
    """None Off and Report only (today's read by agent); where the person is On. A switch
    with no value refuses, in the one wording."""
    from daimon.core.call_place import of_personal
    from daimon.core.turn.approvals import SWITCH_UNREAD_STEP, SWITCH_UNREAD_WHAT

    switch = space_reads.Switch.read(
        deps.session_factory, None, tenant_id=actor.tenant_id, platform=None
    )
    mode = await space_reads.key_mode(switch)
    if mode == "by agent":
        return None
    if mode == "none":
        raise AgentEditError(f"{SWITCH_UNREAD_WHAT} {SWITCH_UNREAD_STEP}", kind="unavailable")
    return await key_saves.here_at(
        deps.session_factory,
        of_personal(actor.tenant_id, person=actor.account_id),
        admin=actor.subject.is_admin,
    )


def _refusal(exc: key_saves.KeySaveRefused) -> AgentEditError:
    kind: AgentEditRefusal = (
        "stale" if exc.kind == "stale" else "invalid" if exc.kind == "choose" else "forbidden"
    )
    return AgentEditError(str(exc), kind=kind)


def _check_allowed(
    target: AgentTarget, actor: AgentActor, operation: OperationKind, key: str
) -> None:
    outcome = decide_operation(
        operation,
        is_admin=actor.subject.is_admin,
        target=TargetFacts(
            is_daimon_managed=target.managed,
            is_reachable_in_tenant=False,
            owned_by_caller=target.owned,
        ),
    )
    if outcome != "allow":
        verb = "Removing" if operation == "key_remove" else "Replacing"
        raise AgentEditError(f"{verb} {key} needs the agent's owner or an admin.", kind="forbidden")


async def list_key_names(
    deps: AgentEditDeps, *, actor: AgentActor, ma_agent_id: str
) -> list[KeyName]:
    """The names of the agent's stored keys, for an admin or the agent's owner."""
    target = await load_target(deps, actor=actor, ma_agent_id=ma_agent_id)
    require_setup(target, "Keys", read_only=True)
    here = await _by_place(deps, actor)
    if here is not None:
        async with deps.session_factory() as session:
            found = await key_saves.listed(session, here, each_space=True)
        return [
            KeyName(
                key=k.key,
                updated_at=k.updated_at,
                version=k.version,
                can_change=k.changeable,
                note=k.note,
                space=k.space_id,
                space_label=here.label(k.space_id),
            )
            for k in found
        ]
    async with deps.session_factory() as session:
        rows = await list_agent_file_revisions(
            session, tenant_id=actor.tenant_id, agent_id=target.agent_id
        )
    return [KeyName(key=key, updated_at=at) for key, at in rows]


async def key_spaces(deps: AgentEditDeps, *, actor: AgentActor, ma_agent_id: str) -> list[KeySpace]:
    """Where a key saved from the page can go: empty Off and Report only (the agent's), one
    Space, or the person's Spaces to choose from ("Who can use this key")."""
    target = await load_target(deps, actor=actor, ma_agent_id=ma_agent_id)
    require_setup(target, "Keys", read_only=True)
    here = await _by_place(deps, actor)
    if here is None:
        return []
    return [KeySpace(id=c.space_id, label=c.label) for c in here.choices]


async def set_key(
    deps: AgentEditDeps,
    *,
    actor: AgentActor,
    ma_agent_id: str,
    key: str,
    value: str,
    audited: ChangeRecorder | None = None,
    space: uuid.UUID | None = None,
    version: str | None = None,
) -> KeyName:
    """Store ``value`` under ``key``: a new name, or a replacement where the actor may.
    With Spaces On, into ``space`` (one of the person's, `key_spaces`); a replacement names
    the listed copy's ``version``, and without one a name that Space holds is refused."""
    target = await load_target(deps, actor=actor, ma_agent_id=ma_agent_id)
    require_setup(target, "Keys")
    if not value.strip():
        raise AgentEditError("Enter the value first.", kind="invalid")
    if len(value.encode()) > MAX_SECRET_VALUE_BYTES:
        raise AgentEditError(
            f"That value is too large. Max {MAX_SECRET_VALUE_BYTES} bytes.", kind="invalid"
        )
    problem = env_name_problem(key, is_admin=actor.subject.is_admin)
    if problem is not None:
        raise AgentEditError(env_name_refusal(key, problem), kind="invalid")
    async with deps.session_factory() as session:
        if not agent_env_writes_allowed(session):
            raise AgentEditError(str(AgentEnvEncryptionRequiredError()), kind="invalid")
    here = await _by_place(deps, actor)
    if here is not None:

        def allowed(replaces: bool) -> None:
            _check_allowed(target, actor, "key_replace" if replaces else "key_add", key)

        async def record(session: AsyncSession) -> None:
            if audited is not None:
                await audited(session, target.agent.name)

        try:
            saved = await key_saves.save(
                deps.session_factory,
                here,
                key=key,
                content=value,
                set_by=actor.account_id,
                space=space,
                version=version,
                allowed=allowed,
                audited=record,
            )
        except key_saves.KeySaveRefused as exc:
            raise _refusal(exc) from exc
        except StoreError as exc:
            raise AgentEditError(str(exc), kind="invalid") from exc
        return KeyName(key=saved.key, updated_at=saved.updated_at)
    async with deps.session_factory() as session, session.begin():
        await lock_agent_keys(session, tenant_id=actor.tenant_id, agent_id=target.agent_id)
        held = dict(
            await list_agent_file_revisions(
                session, tenant_id=actor.tenant_id, agent_id=target.agent_id
            )
        )
        replaces = held.get(key)
        if replaces is not None or env_alias_shadowed(key, held) is not None:
            _check_allowed(target, actor, "key_replace", key)
        else:
            _check_allowed(target, actor, "key_add", key)
        try:
            written = await put_agent_file_if_unchanged(
                session,
                tenant_id=actor.tenant_id,
                agent_id=target.agent_id,
                key=key,
                content=value,
                set_by_account_id=actor.account_id,
                expected_updated_at=replaces,
            )
        except StoreError as exc:
            raise AgentEditError(str(exc), kind="invalid") from exc
        if written is not None and audited is not None:
            await audited(session, target.agent.name)
    if written is None:
        raise AgentEditError(f"{key} changed meanwhile. Reload and try again.", kind="stale")
    return KeyName(key=written.key, updated_at=written.updated_at)


async def remove_key(
    deps: AgentEditDeps,
    *,
    actor: AgentActor,
    ma_agent_id: str,
    key: str,
    audited: ChangeRecorder | None = None,
    version: str | None = None,
) -> bool:
    """Remove ``key``; whether it was there. With Spaces On, only the copy whose ``version``
    the page listed: a removal without one is refused, so a page loaded before a change
    never removes a key it did not show."""
    target = await load_target(deps, actor=actor, ma_agent_id=ma_agent_id)
    require_setup(target, "Keys")
    _check_allowed(target, actor, "key_remove", key)
    here = await _by_place(deps, actor)
    if here is not None:
        if version is None:
            raise AgentEditError(
                f"{key} changed, or this page is out of date. Reload and try again.",
                kind="stale",
            )

        async def record(session: AsyncSession) -> None:
            if audited is not None:
                await audited(session, target.agent.name)

        try:
            return await key_saves.remove(
                deps.session_factory, here, key=key, version=version, audited=record
            )
        except key_saves.KeySaveRefused as exc:
            raise _refusal(exc) from exc
    async with deps.session_factory() as session, session.begin():
        await lock_agent_keys(session, tenant_id=actor.tenant_id, agent_id=target.agent_id)
        held = await list_agent_file_revisions(
            session, tenant_id=actor.tenant_id, agent_id=target.agent_id
        )
        await delete_agent_file(
            session, tenant_id=actor.tenant_id, agent_id=target.agent_id, key=key
        )
        if audited is not None and any(name == key for name, _ in held):
            await audited(session, target.agent.name)
    return any(name == key for name, _ in held)
