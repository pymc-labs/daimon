"""Decide whether a signed read may be dispatched."""

from __future__ import annotations

import asyncio
import json
import math
from asyncio import sleep
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import UTC, datetime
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
from daimon.core.caller_proof import (
    REFUSE_PERSONAL_GOOGLE_IN_ROOM,
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    REFUSE_UNVERIFIED_COMPANY_EMAIL,
)
from daimon.core.config import DoorServer, Settings
from daimon.core.db import read_only_snapshot
from daimon.core.db_transient import database_failure_fields, is_database_io_failure
from daimon.core.discord_admission import DiscordAdmission, LiveGuild
from daimon.core.door_comparison import (
    called_door_registration,
    effective_session_matches,
    installed_read_present,
    installed_write_present,
    memory_access_permitted,
    ordinary_connections_clear,
    read_document_for,
    relay_scope_clear,
    require_current_permission,
    same_installation,
    seals_match,
    unheld_installation,
)
from daimon.core.door_execution import (
    ExecutionFacts,
    ExecutionPin,
    ExecutionRefused,
    Phase,
    ReadPin,
    Sessions,
    identify_read,
    locked_read,
)
from daimon.core.door_private import has_verified_company_email
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_selection import (
    PERSONAL_GOOGLE_READS,
    DoorConnections,
    declared_door_choice,
    door_connections,
    door_declaration,
    operator_permits_door_read,
    personal_google,
    saved_agent_matches,
)
from daimon.core.mcp_auth import (
    DoorTokenFacts,
    SessionCredential,
    confirm_door_token_in,
    session_door_facts,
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
from daimon.core.stores import UnflushedReadState
from daimon.core.stores.audience_facts import FACTS_WAIT_POLL_S, FACTS_WAIT_S
from daimon.core.stores.domain import ThreadSessionRow, TurnOriginRow
from daimon.core.turn.errors import AdmissionDenied
from daimon_door import (
    Document,
    JsonValue,
    LiveCaller,
    UnattendedCaller,
    document_text,
    read_document,
    strict_json,
)
from mux.errors import ProviderError, ScopeViolation
from mux.state.lease import Lease
from pydantic import ValidationError
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.door_routine import PrivateReadDecision

log = structlog.get_logger(__name__)

type ReadRefusalReason = Literal[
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
    deadline: float
    origin: TurnOriginRow
    mapping_json: str
    lease: Lease
    checked_at: datetime
    sampled_at: float
    confirm_release: Callable[[float], Awaitable[float]] | None = None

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
    def execution(self) -> ExecutionFacts:
        return _issued[self].execution()

    @property
    def deadline(self) -> float:
        return _issued[self].deadline

    @property
    def confirm_release(self) -> Callable[[float], Awaitable[float]] | None:
        return _issued[self].confirm_release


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


def _require_installation(
    facts: DoorTokenFacts,
    original: ExecutionFacts,
) -> None:
    mapping = original.mapping
    snapshot = mapping.effective_config
    if snapshot is None:
        raise ReadRefused("invalid")
    if not same_installation(mapping, mapping):
        raise ReadRefused("invalid")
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
    connection: bool = False,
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
    if not (connection or installed(session, declaration, registration, tool_name)):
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
    live: LiveGuild,
) -> tuple[EvidenceCandidate | EvidenceRefused, DoorConnections]:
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
    token: SessionCredential,
    registration: DoorRegistration,
    tool_name: str,
    arguments: dict[str, JsonValue],
    utc_now: Callable[[], datetime] = lambda: datetime.now(UTC),
    saved_agent: BetaManagedAgentsAgent | None = None,
) -> ReadDecision | PrivateReadDecision:
    """Check current permission for a signed read.

    `token` is the session's verified credential, `saved_agent` the record the relay read
    for a turn on another provider.
    """
    loop = asyncio.get_running_loop()
    ready_by = loop.time() + FACTS_WAIT_S
    if type(tool_name) is not str or not tool_name or tool_name != tool_name.strip():
        raise ReadRefused("invalid")
    arguments_json, admitted_arguments = freeze_read_arguments(arguments)
    declared = door_declaration(settings, registration)
    app_use = declared.door.from_apps.get(tool_name) if declared is not None else None
    if app_use == "facts":
        raise ReadRefused("access")
    if (
        app_use == "file"
        and token.unattended
        # Routine reads continue to the private-run proof below. Workflow reads stay blocked.
        and (token.routine_execution is None or tool_name not in PERSONAL_GOOGLE_READS)
    ):
        raise ReadRefused("access", REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE)
    if token.unattended or token.session_kind == "private":
        from daimon.core.door_routine import decide_private_read

        async with read_readiness(ready_by), read_decision_io():
            dispatch = await decide_private_read(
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
                utc_now=utc_now,
                saved=saved_agent,
            )
            if app_use == "file":
                caller = dispatch.document.caller
                if (
                    not isinstance(caller, LiveCaller | UnattendedCaller)
                    or caller.person is None
                    or not has_verified_company_email(caller.person)
                ):
                    raise ReadRefused("access", REFUSE_UNVERIFIED_COMPANY_EMAIL)
            return dispatch
    if declared is not None and personal_google(declared.door, tool_name):
        raise ReadRefused("access", REFUSE_PERSONAL_GOOGLE_IN_ROOM)
    if settings.mcp.jwt_secret is None:
        raise ReadRefused("unavailable")

    original_facts = None
    identified = None
    operation = None
    async with read_readiness(ready_by):
        while True:
            _check_deadline(loop.time(), ready_by, ready_by)
            async with read_decision_io(), read_only_snapshot(sessions) as db:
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
                if facts is None:
                    raise ReadRefused("access")
                if original_facts is None:
                    original_facts = facts
                elif original_facts != facts:
                    raise ReadRefused("access")

                pin, original = identified

            execution = pin.execution
            if operation is None:
                operation = Operation(
                    agent=execution.ma_agent_id,
                    server=registration.name,
                    server_url=registration.local_url,
                    tool=tool_name,
                )
            declaration = door_declaration(settings, registration)
            if declaration is None or declaration.channel_scoped is not False:
                raise ReadRefused("access")
            choice = declared_door_choice(registration, declaration)
            if tool_name not in choice.reads:
                raise ReadRefused("access")
            _require_installation(original_facts, original)

            # The signed decision keeps its registered receiver. Only the provider's
            # installed server and connector conflicts use the session's live address.
            recorded = original.mapping.effective_config
            assert recorded is not None
            if not (token.connection or recorded.declared_receivers):
                raise ReadRefused("incapable")
            installed = called_door_registration(settings, recorded, registration, token)
            if installed is None:
                raise ReadRefused("access")
            choice = replace(choice, registration=installed)
            saved, session = await fetch_provider_records(
                client,
                pin,
                declaration,
                installed,
                tool_name,
                original,
                connection=token.connection,
            )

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

            decision = None
            async with (
                read_decision_io(),
                locked_read(
                    sessions,
                    pin=pin,
                    phase="dispatch",
                    deadline=ready_by,
                    verified_hold=original_facts.authority.hold,
                    read_snapshot=partial(
                        _read_snapshot,
                        pin=pin,
                        original=original,
                        operation=operation,
                        live=observed,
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
                if not ordinary_connections_clear(
                    session, saved, choice, tool_name, connections, installed=not token.connection
                ):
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
                    decision = _dispatch_record(
                        pin,
                        original,
                        original_facts,
                        operation,
                        arguments_json,
                        evidence,
                        deadline,
                    )
                    _check_deadline(loop.time(), ready_by, decision.deadline)

            if decision is not None:
                _check_deadline(loop.time(), ready_by, decision.deadline)

                async def confirm_release(
                    by: float,
                    *,
                    decision: _Decision = decision,
                    execution: ExecutionPin = execution,
                    guild_id: str = guild_id,
                    pin: ReadPin = pin,
                    original_facts: DoorTokenFacts = original_facts,
                    original: ExecutionFacts = original,
                    operation: Operation = operation,
                    saved: BetaManagedAgentsAgent = saved,
                ) -> float:
                    # Nothing from the dispatch is trusted here: the turn, its credential and the
                    # room's readers are all read again under the lock, so its deadline is over.
                    deadline = by
                    fresh_live = await discord.read_for_room(
                        tenant_id=execution.tenant_id,
                        guild_id=guild_id,
                        parent_id=execution.parent_id,
                        thread_id=execution.thread_id,
                        ready_by=deadline,
                    )
                    if isinstance(fresh_live, str):
                        raise ReadRefused(
                            "unavailable" if fresh_live == "unavailable" else "access"
                        )
                    async with locked_read(
                        sessions,
                        pin=pin,
                        phase="release",
                        deadline=deadline,
                        verified_hold=original_facts.authority.hold,
                        read_snapshot=partial(
                            _read_snapshot,
                            pin=pin,
                            original=original,
                            operation=operation,
                            live=fresh_live,
                        ),
                    ) as (locked, (candidate, _connections)):
                        token_deadline = await confirm_door_token_in(
                            locked.outer, settings=settings, facts=original_facts
                        )
                        if token_deadline is None:
                            raise ReadRefused("access")
                        evidence = (
                            candidate
                            if isinstance(candidate, EvidenceRefused)
                            else await confirm_signed_evidence(locked.outer, candidate=candidate)
                        )
                        if isinstance(evidence, EvidenceRefused):
                            raise ReadRefused(
                                "unavailable" if evidence.reason == "unavailable" else "access"
                            )
                        if _document_bytes(evidence) != decision.document_bytes:
                            raise ReadRefused("changed")
                        require_current_permission(locked.facts.origin, evidence, saved)
                        deadline = min(deadline, token_deadline, evidence.deadline)
                        _check_deadline(loop.time(), by, deadline)
                        return deadline

                issued = object.__new__(ReadDecision)
                _issued[issued] = replace(decision, confirm_release=confirm_release)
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
    evidence: SignedEvidence,
    deadline: float,
) -> _Decision:
    try:
        mapping_json = original.mapping.model_dump_json()
        if ThreadSessionRow.model_validate_json(mapping_json) != original.mapping:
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
        deadline=deadline,
        origin=deepcopy(original.origin),
        mapping_json=mapping_json,
        lease=deepcopy(original.lease),
        checked_at=original.checked_at,
        sampled_at=original.sampled_at,
    )
