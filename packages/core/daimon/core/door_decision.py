"""Decide whether a signed read may be dispatched or released."""

from __future__ import annotations

import asyncio
import json
import math
from asyncio import sleep
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime
from functools import partial
from typing import TYPE_CHECKING, Literal, cast
from weakref import WeakKeyDictionary

import structlog
from anthropic import AnthropicError, APIStatusError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsSession
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.anthropic_guard import AnthropicDisabled, require_anthropic
from daimon.core.authz import build_agent_ref
from daimon.core.call_place import CallPlace
from daimon.core.caller_proof import REFUSE_PERSONAL_GOOGLE_IN_ROOM
from daimon.core.config import DoorServer, Settings
from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import database_failure_fields, is_database_io_failure
from daimon.core.discord_admission import DiscordAdmission, LiveGuild
from daimon.core.door_comparison import (
    effective_session_matches,
    installed_read_present,
    installed_slot,
    installed_write_present,
    memory_access_permitted,
    ordinary_connections_clear,
    read_document_for,
    recorded_door_registration,
    relay_scope_clear,
    require_current_permission,
    same_installation,
    seals_match,
    unheld_installation,
)
from daimon.core.door_execution import (
    ExecutionFacts,
    ExecutionRefused,
    Phase,
    ReadPin,
    Sessions,
    identify_read,
    locked_read,
)
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_release import (
    Released,
    release_disposition,
    release_for_read,
    release_still_matches,
)
from daimon.core.door_selection import (
    PERSONAL_GOOGLE_TOOLS,
    DoorConnections,
    declared_door_choice,
    door_connections,
    door_declaration,
    operator_permits_door_read,
    saved_agent_matches,
)
from daimon.core.mcp_auth import (
    DoorTokenFacts,
    SessionCredential,
    confirm_door_token_in,
    session_door_facts,
    verify_door_mcp_token,
)
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.place_decision import History, Operation
from daimon.core.session_ports_compat import retrieve_session_record
from daimon.core.signed_evidence import (
    EvidenceCandidate,
    EvidenceRefused,
    SignedEvidence,
    confirm_signed_evidence,
    signed_evidence_in,
)
from daimon.core.stores import UnflushedReadState, mux_state
from daimon.core.stores.audience_facts import FACTS_WAIT_POLL_S, FACTS_WAIT_S
from daimon.core.stores.domain import ThreadSessionRow, TurnOriginRow
from daimon.core.stores.turn_origins import read_origin_release_in, record_door_release_in
from daimon.core.turn.errors import AdmissionDenied
from daimon_door import Document, JsonValue, document_text, read_document, strict_json
from mux.errors import ProviderError, ScopeViolation
from mux.state.lease import Lease
from pydantic import ValidationError
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.door_routine import PrivateReadDecision

log = structlog.get_logger(__name__)

type ReadRefusalReason = Literal[
    "credential",
    "invocation",
    "incapable",
    "uncategorized",
    "access",
    "changed",
    "cancelled",
    "expired",
    "invalid",
    "unavailable",
]


class ReadRefused(Exception):
    reason: ReadRefusalReason

    def __init__(self, reason: ReadRefusalReason, message: str | None = None) -> None:
        self.reason = reason
        self.message = message
        super().__init__(reason)


@dataclass(frozen=True, slots=True, repr=False)
class _Decision:
    phase: Phase
    pin: ReadPin
    facts: DoorTokenFacts
    operation: Operation
    arguments_json: bytes
    document_bytes: bytes
    history: History
    released: Released
    deadline: float
    origin: TurnOriginRow
    mapping_json: str
    lease: Lease
    checked_at: datetime
    sampled_at: float

    def execution(self) -> ExecutionFacts:
        return ExecutionFacts(
            deepcopy(self.pin.execution),
            deepcopy(self.origin),
            ThreadSessionRow.model_validate_json(self.mapping_json),
            deepcopy(self.lease),
            self.checked_at,
            self.sampled_at,
        )


class ReadDecision:
    """An issued decision for one execution, operation and audience."""

    __slots__ = ("__weakref__",)

    def __init__(self) -> None:
        raise TypeError("ReadDecision is issued by decide_read")

    @property
    def phase(self) -> Phase:
        return _issued[self].phase

    @property
    def tool(self) -> str | None:
        return _issued[self].operation.tool

    @property
    def pin(self) -> ReadPin:
        return deepcopy(_issued[self].pin)

    @property
    def facts(self) -> DoorTokenFacts:
        return deepcopy(_issued[self].facts)

    @property
    def registration(self) -> DoorRegistration:
        return deepcopy(_issued[self].facts.authority.registration)

    @property
    def operation(self) -> Operation:
        return deepcopy(_issued[self].operation)

    @property
    def arguments_json(self) -> bytes:
        return _issued[self].arguments_json

    @property
    def arguments(self) -> dict[str, JsonValue]:
        return cast("dict[str, JsonValue]", strict_json(self.arguments_json.decode("utf-8")))

    @property
    def document_bytes(self) -> bytes:
        return _issued[self].document_bytes

    @property
    def document(self) -> Document:
        return read_document(self.document_bytes.decode("utf-8"))

    @property
    def history(self) -> History:
        return deepcopy(_issued[self].history)

    @property
    def released(self) -> Released:
        return deepcopy(_issued[self].released)

    @property
    def execution(self) -> ExecutionFacts:
        return _issued[self].execution()

    @property
    def deadline(self) -> float:
        return _issued[self].deadline


_issued: WeakKeyDictionary[ReadDecision, _Decision] = WeakKeyDictionary()


def _check_json(value: object) -> None:
    if value is None or type(value) in (bool, int):
        return
    if type(value) is str:
        value.encode("utf-8")
        return
    if type(value) is float and math.isfinite(value):
        return
    if type(value) is list:
        for item in cast("list[object]", value):
            _check_json(item)
        return
    if type(value) is dict:
        for key, item in cast("dict[object, object]", value).items():
            if type(key) is not str:
                raise ValueError
            key.encode("utf-8")
            _check_json(item)
        return
    raise ValueError


def freeze_read_arguments(arguments: object) -> tuple[bytes, dict[str, JsonValue]]:
    try:
        if type(arguments) is not dict:
            raise ValueError
        _check_json(cast("dict[object, object]", arguments))
        encoded = json.dumps(
            arguments, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")
        return encoded, cast("dict[str, JsonValue]", strict_json(encoded.decode("utf-8")))
    except (ValueError, RecursionError):
        raise ReadRefused("invalid") from None


async def _require_empty_release(db: AsyncSession, pin: ReadPin) -> None:
    execution, stamp = pin.execution, pin.stamp
    row = await read_origin_release_in(
        db,
        origin_id=execution.origin_id,
        tenant_id=execution.tenant_id,
        account_id=execution.account_id,
        parent_channel_id=execution.parent_id,
        thread_id=execution.thread_id,
        message_id=stamp.message_id,
        author_id=stamp.author_id,
    )
    try:
        released = release_disposition(row)
    except ValueError:
        raise ReadRefused("invalid") from None
    if released is not None:
        raise ReadRefused("invocation")


def _require_installation(
    settings: Settings,
    facts: DoorTokenFacts,
    original: ExecutionFacts,
) -> None:
    mapping = original.mapping
    snapshot = mapping.effective_config
    if snapshot is None:
        raise ReadRefused("invalid")
    # The mount holds the receiver token, so only that token needs one.
    mount = snapshot.door_mount
    if mount is None and not facts.by_session:
        raise ReadRefused("incapable")
    if not same_installation(mapping, mapping):
        raise ReadRefused("invalid")
    if not facts.by_session:
        name = facts.authority.registration.name
        if mount is None or not any(slot.name == name for slot in mount.slots):
            raise ReadRefused("incapable")
        if installed_slot(settings, facts, snapshot) is None:
            raise ReadRefused("access")
    if not unheld_installation(facts.authority, original.origin, snapshot):
        raise ReadRefused("access")


async def fetch_provider_records(
    client: AsyncAnthropic,
    pin: ReadPin,
    declaration: DoorServer,
    registration: DoorRegistration,
    tool_name: str,
    original: ExecutionFacts,
    *,
    write: bool = False,
) -> tuple[BetaManagedAgentsAgent, BetaManagedAgentsSession]:
    execution = pin.execution
    if execution.ma_agent_id.startswith(DAIMON_ID_PREFIXES):
        raise ReadRefused("changed")
    try:
        require_anthropic(client)
        provider = client.with_options(max_retries=0)
        scope = resource_scope(
            tenant_id=str(execution.tenant_id),
            account_id=str(execution.account_id),
            authorization_id="admitted-turn",
        )
        saved = await retrieve_agent(provider, execution.ma_agent_id, scope=scope, records=None)
        if not saved_agent_matches(
            saved,
            tenant_id=execution.tenant_id,
            ma_agent_id=execution.ma_agent_id,
            agent_name=execution.agent_name,
        ):
            raise ReadRefused("changed")
        session = await retrieve_session_record(provider, execution.ma_session_id, scope=scope)
    except ScopeViolation:
        raise ReadRefused("access") from None
    except APIStatusError as failure:
        raise ReadRefused(
            "changed" if failure.status_code in (400, 404) else "unavailable"
        ) from None
    except ValueError:
        raise ReadRefused("invalid") from None
    except (AnthropicDisabled, AnthropicError, ProviderError, TimeoutError):
        raise ReadRefused("unavailable") from None

    installed = installed_write_present if write else installed_read_present
    if not installed(session, declaration, registration, tool_name):
        raise ReadRefused("access")
    if not effective_session_matches(session, original):
        raise ReadRefused("changed")
    return saved, session


async def _read_snapshot(
    db: AsyncSession,
    current: ExecutionFacts,
    caller: CallPlace,
    *,
    pin: ReadPin,
    original: ExecutionFacts,
    operation: Operation,
    expected_viewers: frozenset[str] | None,
    live: LiveGuild | None,
) -> tuple[EvidenceCandidate | EvidenceRefused, DoorConnections]:
    await _require_empty_release(db, pin)
    if (
        not same_installation(original.mapping, current.mapping)
        or original.origin.role != current.origin.role
        or original.origin.memory_read_only != current.origin.memory_read_only
    ):
        raise ReadRefused("changed")
    candidate = await signed_evidence_in(
        db,
        caller=caller,
        operation=operation,
        expected_viewers=expected_viewers,
        live=live,
    )
    execution = pin.execution
    connections = await door_connections(
        db,
        tenant_id=execution.tenant_id,
        agent_id=execution.agent_id,
        account_id=execution.account_id,
    )
    return candidate, connections


def _require_matching_release(
    original: _Decision,
    evidence: SignedEvidence,
    registration: DoorRegistration,
    operation: Operation,
) -> None:
    _, release = original.released
    if len(release.receivers) != 1:
        raise ReadRefused("invalid")
    (receiver,) = release.receivers
    if not release_still_matches(
        original.released,
        receiver=receiver,
        evidence=evidence,
        registration=registration,
        operation=operation,
    ):
        raise ReadRefused("access")

    bounded = replace(evidence, history=original.history)
    try:
        rebuilt = release_for_read(bounded, registration=registration, operation=operation)
    except ValueError:
        raise ReadRefused("invalid") from None
    if rebuilt != original.released:
        raise ReadRefused("invalid")

    document_bytes = _document_bytes(bounded)
    if document_bytes != original.document_bytes:
        raise ReadRefused("access")


def _document_bytes(evidence: SignedEvidence) -> bytes:
    try:
        return document_text(read_document_for(evidence)).encode("utf-8")
    except (TypeError, ValueError):
        raise ReadRefused("invalid") from None


def _check_deadline(now: float, ready_by: float, deadline: float) -> None:
    if now >= ready_by:
        raise ReadRefused("unavailable")
    if now >= deadline:
        raise ReadRefused("expired")


@asynccontextmanager
async def read_decision_io() -> AsyncIterator[None]:
    try:
        yield
    except ReadRefused:
        raise
    except ExecutionRefused as refusal:
        raise ReadRefused(refusal.reason, refusal.message) from None
    except AdmissionDenied:
        raise ReadRefused("access") from None
    except (UnflushedReadState, ValidationError, MultipleResultsFound):
        raise ReadRefused("invalid") from None
    except Exception as error:
        if not is_database_io_failure(error):
            raise
        log.warning("door_decision.database_unavailable", **database_failure_fields(error))
        raise ReadRefused("unavailable") from None


@asynccontextmanager
async def read_readiness(ready_by: float) -> AsyncIterator[None]:
    timeout = asyncio.timeout_at(ready_by)
    try:
        async with timeout:
            yield
    except TimeoutError:
        if timeout.expired():
            raise ReadRefused("unavailable") from None
        raise


async def confirm_private_read_release(
    confirm: Callable[[float], Awaitable[float]], *, ready_by: float
) -> float:
    """Confirm a buffered private reply within its original signing window."""
    async with read_readiness(ready_by), read_decision_io():
        return min(ready_by, await confirm(ready_by))


async def decide_read(
    sessions: Sessions,
    *,
    settings: Settings,
    discord: DiscordAdmission,
    client: AsyncAnthropic,
    token: str | SessionCredential,
    registration: DoorRegistration,
    tool_name: str,
    arguments: dict[str, JsonValue],
    previous: ReadDecision | None = None,
) -> ReadDecision | PrivateReadDecision:
    """Check current permission for a signed read, retaining its original obligation.

    `token` is the receiver's own token, or the session's ordinary credential once verified.
    """
    loop = asyncio.get_running_loop()
    ready_by = loop.time() + FACTS_WAIT_S
    if type(tool_name) is not str or not tool_name or tool_name != tool_name.strip():
        raise ReadRefused("invalid")
    arguments_json, admitted_arguments = freeze_read_arguments(arguments)
    if isinstance(token, SessionCredential) and (
        token.routine_execution is not None or token.session_kind == "private"
    ):
        from daimon.core.door_routine import decide_private_read

        if previous is not None:
            raise ReadRefused("invalid")
        async with read_readiness(ready_by), read_decision_io():
            return await decide_private_read(
                sessions,
                settings=settings,
                discord=discord,
                client=client,
                credential=token,
                registration=registration,
                tool_name=tool_name,
                arguments=admitted_arguments,
                arguments_json=arguments_json,
                ready_by=ready_by,
            )
    if tool_name in PERSONAL_GOOGLE_TOOLS:
        raise ReadRefused("access", REFUSE_PERSONAL_GOOGLE_IN_ROOM)
    phase: Phase = "dispatch" if previous is None else "release"
    prior = None
    if previous is not None:
        if type(cast("object", previous)) is not ReadDecision:
            raise ReadRefused("invalid")
        prior = _issued.get(previous)
        if prior is None or prior.phase != "dispatch":
            raise ReadRefused("invalid")
        if (
            registration != prior.facts.authority.registration
            or tool_name != prior.operation.tool
            or arguments_json != prior.arguments_json
        ):
            raise ReadRefused("access")

    secret = settings.mcp.jwt_secret
    if secret is None:
        raise ReadRefused("unavailable")
    verifier_secret = secret.get_secret_value().encode()
    original_facts = prior.facts if prior is not None else None
    identified = (prior.pin, prior.execution()) if prior is not None else None
    expected_viewers = frozenset(prior.released[1].viewer_ids) if prior is not None else None
    operation = None
    async with read_readiness(ready_by):
        while True:
            _check_deadline(loop.time(), ready_by, ready_by)
            async with read_decision_io(), read_only_snapshot(sessions) as db:
                if isinstance(token, SessionCredential):
                    if identified is None:
                        identified = await identify_read(db, facts=token)
                    execution, mapping = identified[0].execution, identified[1].mapping
                    if mapping.seal_ids is None:
                        raise ReadRefused("invalid")
                    facts = await session_door_facts(
                        db,
                        settings=settings,
                        registration=registration,
                        credential=token,
                        agent_name=execution.agent_name,
                        session_key=execution.mapping_id,
                        seal_ids=frozenset(mapping.seal_ids),
                    )
                else:
                    facts = await verify_door_mcp_token(
                        db,
                        settings=settings,
                        registration=registration,
                        token=token,
                        secret=verifier_secret,
                        now=await mux_state.database_clock(db),
                    )
                if facts is None:
                    if isinstance(token, SessionCredential):
                        raise ReadRefused("access")
                    if phase == "dispatch" and original_facts is None:
                        raise ReadRefused("credential")
                    raise ReadRefused("access")
                if original_facts is None:
                    original_facts = facts
                elif original_facts != facts:
                    raise ReadRefused("access")

                if identified is None:
                    identified = await identify_read(db, facts=original_facts)
                pin, original = identified
                await _require_empty_release(db, pin)

            execution = pin.execution
            if operation is None:
                operation = Operation(
                    agent=execution.ma_agent_id,
                    server=registration.name,
                    server_url=registration.local_url,
                    tool=tool_name,
                )
                if prior is not None:
                    if operation != prior.operation:
                        raise ReadRefused("access")
                    operation = prior.operation

            declaration = door_declaration(settings, registration)
            if (
                declaration is None
                or declaration.channel_scoped is not False
                or execution.agent_name not in declaration.agents
            ):
                raise ReadRefused("access")
            choice = declared_door_choice(registration, declaration)
            if tool_name not in choice.reads:
                raise ReadRefused("access")
            _require_installation(settings, original_facts, original)

            # The signed decision keeps its registered receiver. Only the provider's
            # installed server and connector conflicts use the session's live address.
            installed = registration
            recorded = original.mapping.effective_config
            if recorded is not None and recorded.declared_receivers:
                address = recorded_door_registration(settings, recorded, registration)
                if not original_facts.by_session or address is None:
                    raise ReadRefused("access")
                installed = address
                choice = replace(choice, registration=installed)
            saved, session = await fetch_provider_records(
                client, pin, declaration, installed, tool_name, original
            )

            live: LiveGuild | None = None
            if prior is None:
                workspaces = declaration.workspaces
                if workspaces is None or len(workspaces) != 1:
                    raise ReadRefused("access")
                (workspace,) = workspaces
                platform, separator, guild_id = workspace.partition(":")
                if platform != "discord" or not separator:
                    raise ReadRefused("access")
                observed = await discord.read_for_room(
                    tenant_id=execution.tenant_id,
                    guild_id=guild_id,
                    parent_id=execution.parent_id,
                    thread_id=execution.thread_id,
                    ready_by=ready_by,
                )
                if isinstance(observed, str):
                    raise ReadRefused("unavailable" if observed == "unavailable" else "access")
                live = observed

            decision = None
            async with (
                read_decision_io(),
                locked_read(
                    sessions,
                    pin=pin,
                    phase=phase,
                    deadline=ready_by,
                    verified_hold=original_facts.authority.hold,
                    read_snapshot=partial(
                        _read_snapshot,
                        pin=pin,
                        original=original,
                        operation=operation,
                        expected_viewers=expected_viewers,
                        live=live,
                    ),
                ) as (locked, (candidate, connections)),
            ):
                credential_deadline = await confirm_door_token_in(
                    locked.outer, settings=settings, facts=original_facts
                )
                if credential_deadline is None:
                    raise ReadRefused("access")

                evidence = (
                    candidate
                    if isinstance(candidate, EvidenceRefused)
                    else await confirm_signed_evidence(locked.outer, candidate=candidate)
                )
                if isinstance(evidence, EvidenceRefused):
                    match evidence.reason:
                        case "synchronizing":
                            pass
                        case "uncategorized" | "invalid" | "unavailable" as reason:
                            raise ReadRefused(reason)
                        case _:
                            raise ReadRefused("access")

                current = locked.facts
                snapshot = current.mapping.effective_config
                if snapshot is None:
                    raise ReadRefused("invalid")
                if not ordinary_connections_clear(session, saved, choice, tool_name, connections):
                    raise ReadRefused("access")
                if isinstance(evidence, SignedEvidence):
                    require_current_permission(current.origin, evidence, saved)
                if not operator_permits_door_read(
                    settings.tool_safety,
                    server=registration.name,
                    tool=tool_name,
                    arguments=admitted_arguments,
                ) or not relay_scope_clear(settings, snapshot, saved, session):
                    raise ReadRefused("access")

                if isinstance(evidence, SignedEvidence):
                    if not seals_match(
                        original_facts.authority,
                        current.mapping,
                        session.metadata,
                        evidence.policy,
                        execution.parent_id,
                        execution.thread_id,
                    ) or not memory_access_permitted(
                        current.origin,
                        snapshot,
                        session,
                        evidence,
                        build_agent_ref(saved.name, saved.metadata, current.origin.responder_name),
                        original_facts.authority.seal_ids,
                    ):
                        raise ReadRefused("access")

                    origin_deadline = (
                        current.sampled_at
                        + (current.origin.expires_at - current.checked_at).total_seconds()
                    )
                    lease_deadline = (
                        current.sampled_at
                        + (current.lease.expires_at - current.checked_at).total_seconds()
                        - 30.0
                    )
                    deadline = min(
                        ready_by,
                        credential_deadline,
                        evidence.deadline,
                        origin_deadline,
                        lease_deadline,
                    )
                    if prior is None:
                        decision = _dispatch_record(
                            pin,
                            original,
                            original_facts,
                            operation,
                            arguments_json,
                            registration,
                            evidence,
                            deadline,
                        )
                    else:
                        _require_matching_release(prior, evidence, registration, operation)
                        decision = replace(prior, phase="release", deadline=deadline)

                    _check_deadline(loop.time(), ready_by, decision.deadline)
                    if prior is not None:
                        revision, release = prior.released
                        recorded = await record_door_release_in(
                            locked.outer,
                            tenant_id=execution.tenant_id,
                            account_id=execution.account_id,
                            parent_channel_id=execution.parent_id,
                            thread_id=execution.thread_id,
                            stamp=pin.stamp,
                            release_revision=revision,
                            release_evidence=release.model_dump(mode="json"),
                        )
                        if not recorded:
                            raise ReadRefused("changed")
                        _check_deadline(loop.time(), ready_by, decision.deadline)

            if decision is not None:
                _check_deadline(loop.time(), ready_by, decision.deadline)
                issued = object.__new__(ReadDecision)
                _issued[issued] = decision
                return issued

            if loop.time() + FACTS_WAIT_POLL_S >= ready_by:
                raise ReadRefused("unavailable")
            await sleep(FACTS_WAIT_POLL_S)


def _dispatch_record(
    pin: ReadPin,
    original: ExecutionFacts,
    facts: DoorTokenFacts,
    operation: Operation,
    arguments_json: bytes,
    registration: DoorRegistration,
    evidence: SignedEvidence,
    deadline: float,
) -> _Decision:
    try:
        released = release_for_read(evidence, registration=registration, operation=operation)
        mapping_json = original.mapping.model_dump_json()
        if (
            len(released[1].receivers) != 1
            or ThreadSessionRow.model_validate_json(mapping_json) != original.mapping
        ):
            raise ValueError
    except (TypeError, ValueError):
        raise ReadRefused("invalid") from None

    return _Decision(
        phase="dispatch",
        pin=deepcopy(pin),
        facts=deepcopy(facts),
        operation=deepcopy(operation),
        arguments_json=arguments_json,
        document_bytes=_document_bytes(evidence),
        history=deepcopy(evidence.history),
        released=deepcopy(released),
        deadline=deadline,
        origin=deepcopy(original.origin),
        mapping_json=mapping_json,
        lease=deepcopy(original.lease),
        checked_at=original.checked_at,
        sampled_at=original.sampled_at,
    )
