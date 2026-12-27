"""Authenticated C3 endpoints and a disconnect-independent turn supervisor."""

from __future__ import annotations

import asyncio
import base64
import binascii
import fcntl
import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated, TypeVar, cast

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi import Path as PathParam
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response, StreamingResponse
from mux.drivers.selfhosted.wire import (
    CLEANUP_EXHAUSTED,
    EVENTS_WAIT,
    EVENTS_WAIT_S,
    MODEL_INCOMPLETE,
    OPEN_EVENT_TYPES,
    THREAD_TOO_LONG,
    WORKSPACE_TOO_LARGE,
    ActionRequest,
    CancelResponse,
    CompleteRequest,
    CompleteResponse,
    EventsResponse,
    EventType,
    FilePart,
    HealthResponse,
    InvocationEnvelope,
    ModelPrice,
    ModelsResponse,
    OutputContent,
    OutputDeleted,
    OutputsResponse,
    SteerRequest,
    SteerResponse,
    TurnAccepted,
    TurnRequest,
    URLSkill,
    WorkspaceArchive,
    WorkspaceRestore,
    WorkspaceRestored,
    output_route,
    required_capabilities,
)
from pydantic import JsonValue, ValidationError
from starlette.requests import Request

from .auth import Authenticator
from .budget import spent
from .catalog import Catalog, ModelsUnavailableError
from .checkpoint_archive import OverLimit
from .checkpoints import (
    Checkpoints,
    Snapshot,
    configured_checkpoints,
    newer_version,
    sync_directory,
    told,
)
from .codex_adapter import CodexModelAdapter
from .completions import CompleteRefused, Completions
from .credentials import (
    credential_log_redaction,
    load_bindings,
    process_credentials,
    redact,
    turn_credentials,
)
from .egress_forward import EGRESS_PORT, forward_loopback
from .errors import HarnessError
from .isolation import (
    can_switch_uid,
    prepare_service,
    protect_process,
    validate_credential_files,
    validate_credential_sources,
    validate_session_mode,
)
from .journal import (
    MAX_CURSOR,
    ConflictError,
    Journal,
    Parked,
    identifier,
    input_body,
    stored_request,
)
from .model_adapter import AzureModelAdapter, ModelAdapter, placeholder
from .outputs import content, listing
from .outputs import operate as output_operation
from .pi_adapter import PiModelAdapter, check_pi_version
from .providers import ProviderRegistry, UnknownModelError, load_registry
from .relay import (
    check_extras,
    keep_looking,
    lookups,
    provider_auth,
    recorded_estimate,
    report,
    settling,
    unseen_ending,
    usage_record,
)
from .repository_forward import RepositoryForwarder
from .runtime import (
    PendingInput,
    TurnContext,
    Video,
    current_thread,
    discard_event,
    disk_limit,
    thread_emit,
)
from .storage_worker import StorageWorker
from .workspace_archive import export_workspace, import_workspace
from .workspace_setup import (
    keep_clips,
    kept_clips,
    prepare_workspace,
    resume_workspace,
    save_input_files,
    secret_values,
)

T = TypeVar("T")

LOOPS = ("agents_sdk", "codex", "pi")
# What every loop lists; `capabilities` adds what a loop and its providers bring.
# Every loop runs its commands through the harness's own Bash, so every loop has `command_limit`.
CAPABILITIES = frozenset(
    {
        "command_limit",
        "deny_message",
        EVENTS_WAIT,
        "file_parts",
        "keys_file",
        "open_events",
        "repositories",
        "search_tools",
        "workspace",
    }
)
MODELS_TIMEOUT_S = 15.0
COMPLETE_TIMEOUT = httpx.Timeout(120.0, connect=10.0)

CHECKPOINT_SHUTDOWN_TIMEOUT = 5.0
CLEANUP_TIMEOUT = 10.0
CLEANUP_FAILURE_LIMIT = 3
CLEANUP_EXHAUSTED_MESSAGE = "Tool cleanup failed. Start a new conversation."
REPLACEMENT_REQUIRED = "Sandbox cleanup exhausted; replacement required"
CLEANUP_RETRY_DELAY = 1.0
CANCEL_JOIN_TIMEOUT = CLEANUP_TIMEOUT + 1.0
WAL_TIMEOUT = 15.0
BASH_CLEANUP_TIMEOUT = 17.0
OWNER_TAIL_MARGIN = 5.0
CLEANUP_BACKOFF_CAP = 30.0


async def no_price(_model: str) -> ModelPrice | None:
    return None


def served_registry(loop: str, registry: ProviderRegistry) -> ProviderRegistry:
    """The providers a loop can reach: pi every one, the other loops the Azure one only."""
    if loop == "pi":
        return registry
    providers = {pid: provider for pid, provider in registry.providers.items() if pid == "azure"}
    return ProviderRegistry(providers, "azure" if providers else None)


def capabilities(loop: str, registry: ProviderRegistry) -> frozenset[str]:
    """What `/v0/healthz` lists for a loop: the one place this is decided. A capability is
    named for a loop only once it works there."""
    names = set(CAPABILITIES)
    if loop == "pi":
        names |= {
            "cost_limit",
            "effort",
            "steer",
            "video",
            "web_search",
            "workers",
        }
    if served_registry(loop, registry).providers:
        # `/v0/complete` calls the relay directly, whatever the loop.
        names |= {"providers", "complete"}
        if any(p.host_choice for p in served_registry(loop, registry).providers.values()):
            names.add("hosts")
    return frozenset(names)


def loop_adapter(
    loop: str, served: ProviderRegistry, environ: Mapping[str, str], pi_binary: str, root: Path
) -> ModelAdapter:
    if loop == "codex":
        binary = environ.get("HARNESS_CODEX_BINARY", "codex")
        if shutil.which(binary) is None:
            raise RuntimeError(
                f"HARNESS_LOOP=codex needs the Codex binary ({binary!r}), which this image lacks"
            )
        return CodexModelAdapter()
    if loop == "pi":
        return PiModelAdapter(served, provider_auth(served, environ), pi_binary, root / "pi")
    return AzureModelAdapter()


def owner_tail_bound(pending_requests: int) -> float:
    return (
        BASH_CLEANUP_TIMEOUT
        + CLEANUP_TIMEOUT
        + WAL_TIMEOUT * (pending_requests + 1)
        + OWNER_TAIL_MARGIN
    )


audit_logger = logging.getLogger("daimon_harness.audit")
audit_logger.setLevel(logging.INFO)
if not audit_logger.handlers:
    audit_logger.addHandler(logging.StreamHandler())
audit_logger.propagate = False


@dataclass
class Waiting:
    """A turn parked on its approval with no process: it continues once decided."""

    request: TurnRequest  # as journaled: no secrets, file bytes as a digest
    parked: Parked
    decision: ActionRequest | None = None
    # Clips its steer inputs bring, shown to the model once it continues (`TurnContext.videos`).
    videos: dict[str, Video] = field(default_factory=dict[str, Video])


def reason_of(error: ValueError) -> str:
    """Why the harness refused, in its own words; a library's error can quote the input, so
    one with more than plain words (a quote, a URL) is named by its type."""
    plain = type(error) is ValueError and re.fullmatch(r"[\w .,;-]{1,100}", str(error))
    return str(error) if plain else type(error).__name__


def remaining(request: TurnRequest, started: datetime) -> float:
    """Seconds left of the turn's deadline, counted from when it started running."""
    return request.limits.deadline_s - (datetime.now(UTC) - started).total_seconds()


class Supervisor:
    def __init__(
        self,
        home: Path,
        adapter: ModelAdapter,
        session_mode: str = "single",
        token: str = "",
        checkpoints: Checkpoints | None = None,
    ) -> None:
        if checkpoints is not None and session_mode != "single":
            raise RuntimeError("remote checkpoints require single session mode")
        self.checkpoints = checkpoints
        self.restored = False
        self.reopen_pending = False
        self.checkpoint_warned = False
        self.storage_worker = StorageWorker("harness-storage")
        self.wal_worker = StorageWorker("harness-wal")
        self.reservation_worker = StorageWorker("harness-reservations")
        self.checkpoint_task: asyncio.Task[None] | None = None
        self.checkpoint_dirty: str | None = None
        self.pending_snapshot: Snapshot | None = None
        self.checkpoint_pending: str | None = None
        self.operator_credentials = {
            name: value
            for name, value in os.environ.items()
            if name.startswith("HARNESS_MCP_CRED_") and name != "HARNESS_MCP_CRED_BINDINGS"
        }
        self.credential_bindings = load_bindings()
        self.worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="harness-journal")
        self.submissions = asyncio.Lock()
        self.steering = asyncio.Lock()
        self.journal = Journal(home)
        self.attach_durability()
        pending = self.journal.root / "checkpoint.pending"
        if pending.exists():
            if checkpoints is None:
                raise RuntimeError("pending checkpoint requires storage configuration")
            self.checkpoint_pending = identifier(pending.read_text())
        self.session_mode = session_mode
        if session_mode == "single":
            try:
                self.journal.configure_single_session()
            except BaseException:
                self.journal.close()
                self.wal_worker.shutdown(wait=False)
                self.reservation_worker.shutdown(wait=False)
                self.storage_worker.shutdown(wait=True)
                self.worker.shutdown(wait=True)
                raise
        self.secrets = process_credentials()
        if token:
            self.secrets["HARNESS_TOKEN"] = token
        self.log_redaction = credential_log_redaction(self.secrets)
        self.log_redaction.__enter__()
        self.home = home
        self.adapter = adapter
        self.tasks: dict[str, asyncio.Task[None]] = {}
        self.contexts: dict[str, TurnContext] = {}
        self.parked: dict[str, Waiting] = {}
        self.changed = asyncio.Event()
        self.cleanups: dict[str, asyncio.Task[None]] = {}
        self.cleanup_failures: dict[str, int] = {}
        self.cleanup_results: dict[str, asyncio.Future[None]] = {}
        self.cleanup_verified: set[str] = set()
        self.owner_stalled: set[str] = set()
        self.cleanup_sessions: dict[str, str] = {}
        self.unhealthy = False
        self.sealed_sessions: set[str] = set()
        self.watchdogs: set[asyncio.Task[None]] = set()
        # Why a running turn is being stopped: the first reason stands (`turn_ended.reason`).
        self.stops: dict[str, str] = {}
        self.price_of: Callable[[str], Awaitable[ModelPrice | None]] = no_price
        # Where a late report of a stopped request asks: the served providers and their keys.
        self.registry = ProviderRegistry({}, None)
        self.provider_keys: Mapping[str, Mapping[str, str]] = {}
        self.reported: set[str] = set()  # sessions whose unsettled requests were taken up
        self.repositories = RepositoryForwarder()

    def stop(self, turn_id: str, reason: str) -> None:
        """End a turn from outside its task, or from inside it when the caller raises."""
        self.stops.setdefault(turn_id, reason)
        owner = self.tasks.get(turn_id)
        if owner is not None and owner is not asyncio.current_task() and not owner.done():
            owner.cancel()

    def over_budget(self, request: TurnRequest, price: ModelPrice | None) -> bool:
        """The turn's cost, every thread, has reached its limit (`budget.spent`)."""
        limit = request.limits.max_cost_usd
        if limit is None:
            return False
        usages, unmeasured = self.journal.usages(request), self.journal.unmeasured(request)
        # An unpriced model whose provider sent no cost, an estimate included, leaves the limit
        # blind: stop there. A refused or unsent request's zero usage carries its cost, "0".
        blind = price is None and any(
            not isinstance(usage.get("cost_usd"), str) for usage in usages
        )
        return blind or spent(usages, price, unmeasured) >= Decimal(limit)

    def attach_durability(self) -> None:
        if self.checkpoints is not None:
            self.journal.reserve = self.reserve_sequences
            self.journal.commit_inventory = self.commit_inventory

    def reserve_sequences(self, session_id: str, high_water: int) -> None:
        assert self.checkpoints is not None
        self.reservation_worker.submit(
            self.checkpoints.reserve_sequences, session_id, high_water
        ).result(timeout=15)

    def commit_inventory(self, request: TurnRequest) -> None:
        assert self.checkpoints is not None
        record = self.checkpoints.write_ahead(self.journal, request)
        try:
            self.wal_worker.submit(
                self.checkpoints.upload_write_ahead, request.session_id, request.turn_id, record
            ).result(timeout=15)
        except Exception:
            raise HarnessError("durability_unavailable", "Usage inventory is unavailable") from None

    async def io(self, operation: Callable[..., T], *args: object) -> T:
        # One worker owns all SQLite operations, including ordered event commits.
        future = asyncio.get_running_loop().run_in_executor(self.worker, lambda: operation(*args))
        return await asyncio.shield(future)

    def schedule_checkpoint(self, session_id: str, snapshot: Snapshot | None = None) -> None:
        if self.checkpoints is None:
            return
        self.checkpoint_dirty = session_id
        if self.pending_snapshot is not None:
            self.pending_snapshot.close()
        self.pending_snapshot = snapshot
        if self.checkpoint_task is None or self.checkpoint_task.done():
            self.checkpoint_task = asyncio.create_task(self.checkpoint_loop())

    def retry_pending_checkpoint(self, session_id: str) -> None:
        if self.checkpoint_pending == session_id and (
            self.checkpoint_task is None or self.checkpoint_task.done()
        ):
            self.schedule_checkpoint(session_id)

    async def checkpoint(self, session_id: str) -> None:
        self.schedule_checkpoint(session_id)
        await self.flush_checkpoints()

    async def flush_checkpoints(self) -> None:
        if self.checkpoint_task is not None:
            await asyncio.shield(self.checkpoint_task)

    def checkpoint_result(self, session_id: str, report: dict[str, object] | None) -> None:
        marker = self.journal.root / "checkpoint.pending"
        if report is None:
            self.checkpoint_pending = session_id
            with marker.open("w") as output:
                output.write(session_id)
                output.flush()
                os.fsync(output.fileno())
            self.checkpoint_notice(session_id)
        else:
            self.checkpoint_pending = None
            marker.unlink(missing_ok=True)
            if report.get("degraded"):
                self.checkpoint_notice(session_id)
        sync_directory(self.journal.root)

    async def checkpoint_loop(self) -> None:
        assert self.checkpoints is not None
        while self.checkpoint_dirty is not None:
            session_id, self.checkpoint_dirty = self.checkpoint_dirty, None
            try:
                snapshot, self.pending_snapshot = self.pending_snapshot, None
                if snapshot is None:
                    snapshot = await self.io(self.checkpoints.capture, self.journal, session_id)
                future = asyncio.get_running_loop().run_in_executor(
                    self.storage_worker, self.checkpoints.upload, snapshot
                )
                try:
                    report = await asyncio.wait_for(asyncio.shield(future), timeout=120)
                except TimeoutError:
                    audit_logger.warning("checkpoint_failed stage=upload reason=TimeoutError")
                    await self.io(self.checkpoint_result, session_id, None)
                    # One bounded in-flight attempt: coalesce newer snapshots while
                    # the timed-out operation unwinds, never queue work behind it.
                    await asyncio.shield(future)
                    continue
                await self.io(self.checkpoint_result, session_id, report)
            except Exception as exc:
                audit_logger.warning("checkpoint_failed stage=save reason=%s", type(exc).__name__)
                await self.io(self.checkpoint_result, session_id, None)

    def checkpoint_notice(self, session_id: str) -> None:
        if not self.checkpoint_warned and not told(self.journal, session_id):
            # Uploads can finish after the completed turn's reader has closed.
            # Keep the notice durable until a new turn can display it.
            marker = self.journal.root / "checkpoint.notice"
            with marker.open("w") as output:
                output.write(session_id)
                output.flush()
                os.fsync(output.fileno())
            sync_directory(self.journal.root)

    def deliver_checkpoint_notice(self, request: TurnRequest) -> None:
        marker = self.journal.root / "checkpoint.notice"
        if not marker.exists():
            return
        if marker.read_text() != request.session_id:
            raise ConflictError("session_bound")
        if not any(
            event.type == "checkpoint_warning" and event.turn_id == request.turn_id
            for event in self.journal.events(request.session_id)
        ):
            self.journal.append(
                request,
                "checkpoint_warning",
                {"message": "Recent messages and files may be lost after a restart."},
            )
        self.checkpoint_warned = True
        marker.unlink()
        sync_directory(self.journal.root)

    def durable_append(
        self,
        request: TurnRequest,
        kind: EventType,
        data: dict[str, JsonValue],
        thread_id: str | None = None,
    ) -> Snapshot | None:
        self.journal.append(request, kind, data, thread_id)
        if self.checkpoints is not None and kind == "turn_ended":
            try:
                return self.checkpoints.capture(self.journal, request.session_id)
            except Exception as exc:
                audit_logger.warning(
                    "checkpoint_failed stage=capture reason=%s", type(exc).__name__
                )
                self.checkpoint_result(request.session_id, None)
        return None

    def start_cleanup(self, turn_id: str) -> None:
        if turn_id not in self.contexts or turn_id in self.cleanup_verified:
            return
        if turn_id not in self.cleanups or self.cleanups[turn_id].done():
            self.cleanup_sessions[turn_id] = self.contexts[turn_id].request.session_id
            if turn_id not in self.cleanup_results:
                result = asyncio.get_running_loop().create_future()
                # The watchdog can start cleanup before the owner awaits it.
                result.add_done_callback(
                    lambda done: None if done.cancelled() else done.exception()
                )
                self.cleanup_results[turn_id] = result
            cleanup = asyncio.create_task(self.retry_cleanup(turn_id))
            self.cleanups[turn_id] = cleanup
            cleanup.add_done_callback(lambda _: self.retire_cleanup(turn_id))
            owner = self.tasks.get(turn_id)
            if owner is not None:
                owner.add_done_callback(lambda _: self.retire_cleanup(turn_id))

    def retire_cleanup(self, turn_id: str) -> None:
        owner = self.tasks.get(turn_id)
        cleanup = self.cleanups.get(turn_id)
        if (
            cleanup is None
            or not cleanup.done()
            or (owner is not None and not owner.done())
            or turn_id in self.contexts
        ):
            return
        self.cleanups.pop(turn_id, None)
        self.cleanup_results.pop(turn_id, None)
        self.cleanup_sessions.pop(turn_id, None)
        self.cleanup_failures.pop(turn_id, None)
        self.cleanup_verified.discard(turn_id)
        self.owner_stalled.discard(turn_id)
        if self.session_mode == "single":
            self.refresh_unhealthy()
        # Successful tasks carry no traceback and remain available to existing
        # waiters until submit's normal pruning. Failed tasks retain finalizer
        # frames, so retire those with the cleanup result.
        if owner is not None and (owner.cancelled() or owner.exception() is not None):
            self.tasks.pop(turn_id, None)

    def notify(self) -> None:
        """Wake every reader waiting on the `changed` it took before it looked."""
        self.changed.set()
        self.changed = asyncio.Event()

    def busy(self) -> bool:
        """A turn is running; one parked on an approval or host call is not. Nor is a stopped
        request's cost still being looked up: a stop leaves it to the next start."""
        return any(
            not task.done() and not (turn_id in self.contexts and self.contexts[turn_id].pending)
            for turn_id, task in self.tasks.items()
        ) or any(not cleanup.done() for cleanup in self.cleanups.values())

    async def report_unsettled(self, session_id: str | None = None) -> None:
        """Take up again each request the journal shows closed as `usage_unavailable` and not
        yet reported, as a stop, restart or eviction left it (`relay.report`), and each one
        billed by its estimate whose record may still appear, asked at once (`keep_looking`)."""
        now = datetime.now(UTC)
        for request, usage in await self.io(self.journal.estimated, session_id):
            age = (now - usage.at).total_seconds()
            self.keep_looking(request, usage.data, usage.thread_id, age)
        for request, error, model in await self.io(self.journal.unsettled, session_id):
            request_id = str(error.data.get("request_id"))
            estimate = recorded_estimate(error.data)
            if request_id in lookups or estimate is None:
                continue

            async def emit(
                kind: EventType,
                data: dict[str, JsonValue],
                request: TurnRequest = request,
                thread_id: str | None = error.thread_id,
            ) -> None:
                await self.io(self.durable_append, request, kind, data, thread_id)
                self.notify()
                if kind == "usage":
                    self.keep_looking(request, data, thread_id)

            try:
                provider = self.registry.resolve(model).provider
            except UnknownModelError:  # a provider no longer served: the estimate stands
                await emit("usage", usage_record(request_id, model, estimate))
                continue
            keys = self.provider_keys.get(provider.id, {})
            report(provider, keys, emit, request_id, model, estimate)

    def keep_looking(
        self,
        request: TurnRequest,
        usage: dict[str, JsonValue],
        thread_id: str | None,
        age: float | None = None,
    ) -> None:
        """Ask on, for about a day, for the provider's record of a request billed by an
        estimate that names its generation (`relay.keep_looking`)."""
        if usage.get("estimated") is not True or not isinstance(usage.get("generation_id"), str):
            return
        try:
            provider = self.registry.resolve(str(usage.get("model"))).provider
        except UnknownModelError:
            return

        async def emit(kind: EventType, data: dict[str, JsonValue]) -> None:
            await self.io(self.durable_append, request, kind, data, thread_id)
            self.notify()

        keep_looking(provider, self.provider_keys.get(provider.id, {}), emit, usage, age)

    def refresh_unhealthy(self) -> None:
        self.unhealthy = any(
            count >= CLEANUP_FAILURE_LIMIT
            and (key not in self.cleanup_verified or key in self.owner_stalled)
            for key, count in self.cleanup_failures.items()
        )

    async def exhaust_cleanup(self, context: TurnContext, failures: int) -> None:
        audit_logger.critical(
            json.dumps(
                {
                    "event": "harness.cleanup_exhausted",
                    "session_id": context.request.session_id,
                    "turn_id": context.request.turn_id,
                    "mode": self.session_mode,
                    "failures": failures,
                }
            )
        )
        if self.session_mode == "single":
            self.unhealthy = True
            asyncio.get_running_loop().call_later(1.0, self.exit_unhealthy)
        else:
            # Seal first: a failed error append must not leave the session open
            # or end this coordinator before the turn's terminal is committed.
            self.sealed_sessions.add(context.request.session_id)
            try:
                await self.io(self.journal.append, context.request, "error", self.cleanup_error())
            except Exception as exc:
                audit_logger.error(
                    json.dumps(
                        {
                            "event": "harness.cleanup_error_unrecorded",
                            "session_id": context.request.session_id,
                            "turn_id": context.request.turn_id,
                            "reason": type(exc).__name__,
                        }
                    )
                )
        self.notify()

    def turn_timeout(self, request: TurnRequest) -> asyncio.Timeout:
        return asyncio.timeout(request.limits.deadline_s)

    async def watchdog_delay(self, request: TurnRequest) -> None:
        await asyncio.sleep(request.limits.deadline_s)
        pending = await self.io(self.journal.pending_requests, request)
        await asyncio.sleep(owner_tail_bound(len(pending)))

    async def watch_turn(self, request: TurnRequest) -> None:
        await self.watchdog_delay(request)
        owner = self.tasks.get(request.turn_id)
        if owner is not None and not owner.done():
            self.stop(request.turn_id, "deadline")
            self.start_cleanup(request.turn_id)

    def cleanup_error(self) -> dict[str, JsonValue]:
        return {
            "kind": CLEANUP_EXHAUSTED,
            "message": CLEANUP_EXHAUSTED_MESSAGE,
            "retryable": False,
        }

    async def retry_cleanup(self, turn_id: str) -> None:
        # Exactly one coordinator owns all rounds for this turn. Finalization
        # awaits its first result; subsequent failures remain background work.
        context = self.contexts[turn_id]
        owner = self.tasks.get(turn_id)
        result = self.cleanup_results[turn_id]
        while True:
            try:
                # No new round can race a verifier abandoned by a timed-out
                # async caller, including bash's own finalization.
                async with asyncio.timeout(CLEANUP_TIMEOUT):
                    await context.join_verifiers()
                    await context.stop_workers()
                    await context.join_verifiers()
                    pending = await self.io(self.journal.pending_requests, context.request)
            except Exception as exc:
                if not result.done():
                    result.set_exception(exc)
                failures = self.cleanup_failures.get(turn_id, 0) + 1
                self.cleanup_failures[turn_id] = failures
                audit_logger.error(
                    json.dumps(
                        {
                            "event": "harness.cleanup_failed",
                            "session_id": context.request.session_id,
                            "turn_id": turn_id,
                            "failures": failures,
                            "reason": type(exc).__name__,
                        }
                    )
                )
                if (
                    failures >= CLEANUP_FAILURE_LIMIT
                    and not self.unhealthy
                    and context.request.session_id not in self.sealed_sessions
                ):
                    await self.exhaust_cleanup(context, failures)
                backoff = min(
                    CLEANUP_BACKOFF_CAP,
                    CLEANUP_RETRY_DELAY * 2 ** min(max(0, failures - CLEANUP_FAILURE_LIMIT), 5),
                )
                await asyncio.sleep(backoff)
            else:
                self.cleanup_verified.add(turn_id)
                if not result.done():
                    # Release owner finalization, but keep supervising its tail.
                    self.cleanup_failures.pop(turn_id, None)
                    result.set_result(None)
                    self.notify()
                # Worker verification success is never an owner-tail failure.
                # The owner can still have several bounded durable commits.
                if owner is not None:
                    await asyncio.wait(
                        {owner},
                        timeout=owner_tail_bound(len(pending)),
                    )
                    if not owner.done():
                        # Supervise cancellation-resistant adapters even when no
                        # registered worker remains. Never join without a bound.
                        self.owner_stalled.add(turn_id)
                        self.cleanup_failures[turn_id] = CLEANUP_FAILURE_LIMIT
                        if (
                            not self.unhealthy
                            and context.request.session_id not in self.sealed_sessions
                        ):
                            await self.exhaust_cleanup(context, CLEANUP_FAILURE_LIMIT)
                        if self.session_mode == "single":
                            return
                    elif not owner.cancelled():
                        owner.exception()
                await context.join_verifiers()
                if (owner is None or owner.done()) and (
                    result.exception() is None
                    or context.request.session_id not in self.sealed_sessions
                ):
                    # Once the owner and verifiers finish, an unsealed turn no
                    # longer needs a UID lease, even if its first cleanup failed.
                    # Let prepare_session reconcile remote WAL before recover:
                    # recover alone refuses divergence and would hold this lease
                    # forever, hiding measured usage behind workers_active.
                    self.contexts.pop(turn_id, None)
                    self.cleanup_failures.pop(turn_id, None)
                    if self.session_mode == "single":
                        self.refresh_unhealthy()
                    self.notify()
                    return
                # Retain the lease and retry journal finalization too. A failed
                # terminal write must not strand a sealed conversation forever.
                while True:
                    try:
                        if not await self.io(self.journal.ended, turn_id):
                            if context.request.session_id in self.sealed_sessions:
                                await self.io(self.finish_exhausted, context.request)
                            else:
                                self.contexts.pop(turn_id, None)
                                await self.io(self.recover, False, context.request.session_id)
                    except Exception as exc:
                        self.contexts[turn_id] = context
                        audit_logger.warning(
                            "cleanup_finalization_failed reason=%s", type(exc).__name__
                        )
                        await asyncio.sleep(CLEANUP_RETRY_DELAY)
                    else:
                        break
                if owner is None or owner.done():
                    self.contexts.pop(turn_id, None)
                    self.owner_stalled.discard(turn_id)
                self.cleanup_failures.pop(turn_id, None)
                if self.session_mode == "single":
                    self.refresh_unhealthy()
                self.notify()
                return

    def close_unseen(self, request: TurnRequest, message: str, *, later: bool = False) -> None:
        """Close each model request of the turn that nobody saw end (`relay.unseen_ending`)."""
        for started in self.journal.pending_starts(request).values():
            for kind, data in unseen_ending(started.data, message, later=later):
                self.journal.append(request, kind, data, started.thread_id)

    def finish_exhausted(self, request: TurnRequest) -> None:
        self.close_unseen(request, "Model request ended without usage")
        self.journal.append(
            request, "turn_ended", {"outcome": "errored", "error": self.cleanup_error()}
        )

    def exit_unhealthy(self) -> None:
        if self.unhealthy and any(
            turn_id in self.contexts
            and (turn_id not in self.cleanup_verified or turn_id in self.owner_stalled)
            and failures >= CLEANUP_FAILURE_LIMIT
            for turn_id, failures in self.cleanup_failures.items()
        ):
            os._exit(1)

    async def cleanup_failed_turns(
        self, session_id: str | None = None, *, admission: bool = True
    ) -> None:
        if self.unhealthy:
            raise HarnessError("workers_active", REPLACEMENT_REQUIRED)
        if session_id in self.sealed_sessions:
            raise HarnessError(CLEANUP_EXHAUSTED, CLEANUP_EXHAUSTED_MESSAGE)
        # A terminal or removed context never releases an in-flight coordinator.
        for turn_id, cleanup in list(self.cleanups.items()):
            owner = self.tasks.get(turn_id)
            if (session_id is None or self.cleanup_sessions.get(turn_id) == session_id) and (
                owner is not None
                and owner.done()
                and turn_id in self.cleanup_verified
                and not cleanup.done()
                and not self.cleanup_failures.get(turn_id)
            ):
                # Let the healthy coordinator release its lease after the owner
                # wakes its waiters; still require actual coordinator completion.
                await asyncio.wait({cleanup}, timeout=CLEANUP_TIMEOUT)
            if (
                not admission
                and not self.cleanup_failures.get(turn_id)
                and owner is not None
                and not owner.done()
            ):
                # Reads cannot reuse the UID; keep polling available during a
                # healthy drain while admission still honors the whole lease.
                continue
            if not cleanup.done() and (
                session_id is None or self.cleanup_sessions[turn_id] == session_id
            ):
                raise HarnessError("workers_active", "Tool cleanup pending; session sealed")
        for turn_id, context in list(self.contexts.items()):
            if session_id is not None and context.request.session_id != session_id:
                continue
            task = self.tasks.get(turn_id)
            if task is not None and not task.done():
                continue
            self.start_cleanup(turn_id)
            raise HarnessError("workers_active", "Tool cleanup incomplete; session sealed")

    def reopen_journal(self) -> None:
        if self.reopen_pending:
            diverged = self.journal.diverged
            self.journal = Journal(self.home)
            self.journal.diverged = diverged
            self.attach_durability()
            self.reopen_pending = False

    def prepare_session(self, session_id: str, after_seq: int = 0) -> None:
        try:
            self.reopen_journal()
        except (sqlite3.Error, OSError):
            raise HarnessError("durability_unavailable", "Local journal is unavailable") from None
        if self.journal.diverged:
            self.restored = False
        try:
            if self.session_mode == "single":
                self.journal.bind_session(session_id)
            after_seq = self.journal.record_cursor(session_id, after_seq)
        except sqlite3.Error:
            raise HarnessError("durability_unavailable", "Local journal is unavailable") from None
        if self.checkpoints is not None and not self.restored:
            try:
                self.journal = self.checkpoints.restore(self.journal, session_id, after_seq)
                self.attach_durability()
                # Clear the seal only after all original remote events and the
                # reservation fence have committed locally. A failed merge keeps it.
                self.journal.diverged = False
                self.journal.flush_inventory(session_id)
                self.journal.bind_session(session_id)
                cursor_file = self.journal.root / "restore.cursor"
                if cursor_file.exists():
                    saved = json.loads(cursor_file.read_bytes())
                    if saved["session_id"] != session_id:
                        raise ConflictError("session_bound")
                    self.journal.record_cursor(session_id, max(after_seq, saved["after_seq"]))
                # WAL reconciliation is complete. If repair fails, retry it
                # against this incarnation instead of abandoning its new block.
                self.restored = True
                self.recover(sandbox_lost=cursor_file.exists(), session_id=session_id)
            except ConflictError:
                raise
            except Exception as exc:
                audit_logger.warning(
                    "checkpoint_failed stage=restore reason=%s", type(exc).__name__
                )
                self.reopen_pending = True
                self.journal.close()
                try:
                    self.reopen_journal()
                    self.journal.record_cursor(session_id, after_seq)
                except (sqlite3.Error, OSError):
                    raise HarnessError(
                        "durability_unavailable", "Local journal is unavailable"
                    ) from None
                if isinstance(exc, HarnessError):
                    raise exc
                if isinstance(exc, ValidationError) and any(
                    error["type"] in ("extra_forbidden", "literal_error", "enum")
                    for error in exc.errors()
                ):
                    # A whole record with fields or values this version does not know.
                    raise newer_version() from None
                raise HTTPException(status_code=503, detail="Session restore unavailable") from None
            self.restored = True
        self.journal.flush_inventory(session_id)
        if any(
            not self.journal.ended(request.turn_id)
            and (request.turn_id not in self.tasks or self.tasks[request.turn_id].done())
            for request in self.journal.turns(session_id)
        ):
            self.recover(
                sandbox_lost=(self.journal.root / "restore.cursor").exists(), session_id=session_id
            )
        self.journal.announce_gap(session_id)

    async def ensure_session(self, session_id: str, after_seq: int = 0) -> None:
        identifier(session_id)
        await self.cleanup_failed_turns(session_id, admission=False)
        async with self.submissions:
            try:
                await self.cleanup_failed_turns(session_id, admission=False)
                await self.io(self.prepare_session, session_id, after_seq)
                self.retry_pending_checkpoint(session_id)
                if session_id not in self.reported:
                    self.reported.add(session_id)
                    await self.report_unsettled(session_id)
            except ConflictError:
                raise HTTPException(status_code=409, detail="session_bound") from None
            except ValueError:
                raise HTTPException(status_code=422, detail="Invalid client cursor") from None

    def recover(self, sandbox_lost: bool = False, session_id: str | None = None) -> None:
        self.journal.require_converged()
        if (self.journal.root / "restore.pending").exists() or (
            (self.journal.root / "restore.cursor").exists() and not sandbox_lost
        ):
            # Partial publication must be restored before repairing turn state.
            return
        cursor_file = self.journal.root / "restore.cursor"
        sandbox_lost = sandbox_lost or cursor_file.exists()
        # A claimed turn can have executed tools. Never retry it after a process crash.
        for request in self.journal.turns(session_id):
            if not self.journal.ended(request.turn_id):
                task = self.tasks.get(request.turn_id)
                if task is not None and not task.done():
                    continue
                if request.turn_id in self.contexts:
                    # Task completion is not proof of worker termination (I5).
                    raise HarnessError("workers_active", "Tool cleanup incomplete; session sealed")
                self.parked.pop(request.turn_id, None)
                if not sandbox_lost and (parked := self.resumable(request)) is not None:
                    started, _, _ = self.journal.progress(request)
                    if remaining(request, started) > 0:
                        # An undecided approval waits on: the decision continues the turn.
                        clips = kept_clips(self.state_dir(request.session_id), request.turn_id)
                        self.parked[request.turn_id] = Waiting(request, parked, videos=clips)
                    else:
                        data: dict[str, JsonValue] = {
                            "outcome": "interrupted",
                            "reason": "deadline",
                        }
                        self.journal.append(request, "turn_ended", data)
                        keep_clips(self.state_dir(request.session_id), request.turn_id, {})
                    continue
                if not any(
                    event.turn_id == request.turn_id
                    and event.type == "error"
                    and event.data.get("kind") in {"sandbox_lost", "process_interrupted"}
                    for event in self.journal.events(request.session_id, include_pending=True)
                ):
                    self.journal.append(
                        request,
                        "error",
                        {
                            "kind": "sandbox_lost" if sandbox_lost else "process_interrupted",
                            "message": "Harness restarted during the turn",
                            "retryable": False,
                        },
                    )
                # A request whose generation is known is looked up, as a cut one is.
                self.close_unseen(request, "Restart left model usage uncertain", later=True)
                self.reported.discard(request.session_id)
                keep_clips(self.state_dir(request.session_id), request.turn_id, {})
                self.journal.append(
                    request,
                    "turn_ended",
                    {
                        "outcome": "interrupted",
                        "reason": "restart",
                        "error": {
                            "kind": "sandbox_lost" if sandbox_lost else "process_interrupted",
                            "message": "Harness restarted during the turn",
                        },
                    },
                )

        cursor_file.unlink(missing_ok=True)
        sync_directory(self.journal.root)

    def state_dir(self, session_id: str) -> Path:
        """The service's own directory of a session, which tools never reach."""
        return self.journal.root / "sessions" / session_id

    def resumable(self, request: TurnRequest) -> Parked | None:
        """The approval a pi turn with no process still waits on."""
        return self.journal.waiting(request) if isinstance(self.adapter, PiModelAdapter) else None

    async def resume(
        self, turn_id: str, action: ActionRequest, mcp_authorization: str | None
    ) -> bool:
        """Decide a parked turn: durably first, then continue it in a new run. False when its
        deadline passed and it ended instead."""
        async with self.submissions:
            waiting = self.parked.get(turn_id)
            if waiting is None or waiting.parked.action_id != action.action_id:
                raise LookupError(turn_id)
            if waiting.decision is not None:
                if not waiting.decision.decides_as(action):
                    raise ConflictError("Action already decided differently")
                return True
            request = waiting.request
            started, _, _ = await self.io(self.journal.progress, request)
            if (left := remaining(request, started)) <= 0:
                await self.end_parked(waiting, "deadline")
                return False
            credentials = turn_credentials(
                request, mcp_authorization, self.operator_credentials, self.credential_bindings
            )
            await self.io(self.journal.decide, request, action.action_id, action.decision)
            waiting.decision = action
            # The rest of the deadline bounds the timeout, the watchdog and the tools.
            limits = request.limits.model_copy(update={"deadline_s": left})
            resumed = request.model_copy(update={"limits": limits})
            self.tasks[turn_id] = asyncio.create_task(self.run(resumed, credentials, waiting))
            return True

    async def cancel_parked(self, turn_id: str) -> bool:
        """End an undecided parked turn interrupted; False when none waits."""
        async with self.submissions:
            waiting = self.parked.get(turn_id)
            if waiting is None or waiting.decision is not None:
                return False
            await self.end_parked(waiting, "cancelled")
            return True

    async def end_parked(self, waiting: Waiting, reason: str) -> None:
        self.parked.pop(waiting.request.turn_id, None)
        request = waiting.request
        await self.io(keep_clips, self.state_dir(request.session_id), request.turn_id, {})
        data: dict[str, JsonValue] = {"outcome": "interrupted", "reason": reason}
        snapshot = await self.io(self.durable_append, request, "turn_ended", data)
        self.schedule_checkpoint(request.session_id, snapshot)
        self.notify()

    async def write_ahead(self, request: TurnRequest) -> None:
        if self.checkpoints is None:
            return
        try:
            record = await self.io(self.checkpoints.write_ahead, self.journal, request)
            async with asyncio.timeout(15):
                await asyncio.get_running_loop().run_in_executor(
                    self.wal_worker,
                    self.checkpoints.upload_write_ahead,
                    request.session_id,
                    request.turn_id,
                    record,
                )
        except Exception:
            raise HarnessError(
                "durability_unavailable", "Remote write-ahead is unavailable"
            ) from None

    async def run(
        self, request: TurnRequest, credentials: dict[str, str], resume: Waiting | None = None
    ) -> None:
        """Run a turn, or with `resume` continue a parked one from its snapshot."""
        watchdog: asyncio.Task[None] | None = None
        credentials = self.secrets | credentials | secret_values(request.secrets)
        usage_count = 0
        failure: dict[str, JsonValue] | None = None

        async def emit(kind: EventType, data: dict[str, JsonValue]) -> None:
            nonlocal usage_count, failure
            if kind in OPEN_EVENT_TYPES and not request.open_events:
                return
            if kind == "usage":
                usage_count += 1
            if kind == "model_request_started" and await self.io(self.over_budget, request, price):
                # Nothing is recorded or sent: the request never starts.
                self.stop(request.turn_id, "budget")
                raise HarnessError("budget_exceeded", "The turn's cost limit is reached")
            if kind == "error" and data.get("kind") != "checkpoint_warning":
                failure = {"kind": data["kind"], "message": data["message"]}
            data = cast(dict[str, JsonValue], redact(data, credentials))
            thread_id = current_thread.get()
            snapshot = await self.io(self.durable_append, request, kind, data, thread_id)
            if kind == "usage":
                self.keep_looking(request, data, thread_id)
            if kind == "turn_ended":
                self.schedule_checkpoint(request.session_id, snapshot)
            self.notify()

        async def deliver(input_id: str) -> None:
            await self.io(self.journal.deliver_input, request, input_id, request.open_events)
            self.notify()

        async def park(history: list[JsonValue], parked: Parked) -> None:
            redacted = cast(list[JsonValue], redact(history, credentials))
            arguments = cast(dict[str, JsonValue], redact(parked.arguments, credentials))
            await self.io(
                self.journal.park, request, redacted, replace(parked, arguments=arguments)
            )
            if context is not None:  # a restart before the decision keeps the turn's clips
                await self.io(keep_clips, state_dir, request.turn_id, context.videos)

        async def named(request_id: str, generation_id: str) -> None:
            await self.io(self.journal.name_generation, request, request_id, generation_id)

        outcome = "completed"
        context: TurnContext | None = None
        state_dir = self.state_dir(request.session_id)
        workers_stopped = False
        price: ModelPrice | None = None
        previous: list[JsonValue] = []
        try:
            if request.limits.max_cost_usd is not None:
                price = await self.price_of(request.model)
            if resume is None:
                await self.write_ahead(request)
                await self.io(self.deliver_checkpoint_notice, request)
            sandbox, uid = await self.io(self.journal.sandbox, request.session_id)
            context = TurnContext(
                request,
                sandbox,
                emit,
                credentials=credentials,
                credential_bindings=self.credential_bindings,
                tool_uid=uid,
                state_dir=state_dir,
                deliver=deliver,
                park=park,
                named=named,
            )
            if resume is not None:
                # The parked snapshot is the history; counters go on from the journal's.
                _, usage_count, context.tool_calls = await self.io(self.journal.progress, request)
                assert resume.decision is not None
                context.resume[resume.parked.call_id] = resume.decision
                context.resumed = resume.parked
                context.decisions[resume.parked.action_id] = resume.decision
                context.videos = resume.videos
                async with self.steering:
                    held = await self.io(self.journal.queued_inputs, request)
                    self.contexts[request.turn_id] = context
                    self.parked.pop(request.turn_id, None)
                    for steer in held:
                        context.inputs.put_nowait(PendingInput(steer.input_id, steer.input))
                previous = await self.io(self.journal.history, request.session_id)
            else:
                self.contexts[request.turn_id] = context
                await emit("status_running", {})
                previous = await self.io(self.journal.history, request.session_id)
                # A loop that owns its history format writes the placeholder in it.
                stored = stored_request(request)
                interrupted = (
                    self.adapter.placeholder(previous, stored)
                    if isinstance(self.adapter, PiModelAdapter)
                    else placeholder(previous, stored)
                )
                await self.io(
                    self.journal.save_history,
                    request.session_id,
                    cast(list[JsonValue], redact(interrupted, credentials)),
                )
            watchdog = asyncio.create_task(self.watch_turn(request))
            self.watchdogs.add(watchdog)
            watchdog.add_done_callback(self.watchdogs.discard)
            async with self.turn_timeout(request):
                if resume is None:
                    context.request = await prepare_workspace(context, self.repositories)
                else:
                    credentials.update(await resume_workspace(context, self.repositories))
                history = await self.adapter.run(context, previous)
            if not usage_count:
                raise HarnessError("usage_missing", "Turn completed without measured usage")
            await self.io(
                self.journal.save_history,
                request.session_id,
                cast(list[JsonValue], redact(history, credentials)),
            )
            if context.cut_short:
                raise HarnessError(MODEL_INCOMPLETE, "The model reached its output limit")
        except (asyncio.CancelledError, TimeoutError) as exc:
            outcome = "interrupted"
            if isinstance(exc, TimeoutError):
                self.stops.setdefault(request.turn_id, "deadline")
        except Exception as exc:
            # A stop that was asked for wins over the failure it caused.
            outcome = "interrupted" if request.turn_id in self.stops else "errored"
            # SDK exception messages can include credentials and request bodies.
            kind = exc.kind if isinstance(exc, HarnessError) else type(exc).__name__
            if isinstance(exc, HarnessError):
                failure = {"kind": kind, "message": str(exc)}
            if kind == THREAD_TOO_LONG and context is not None and not context.tool_calls:
                # The message itself was too long: kept, it would fail every later one too.
                await self.io(self.journal.save_history, request.session_id, previous)
            if failure is None and outcome == "errored":
                await emit(
                    "error",
                    {
                        "kind": kind,
                        "message": "Harness turn failed",
                        "retryable": kind == "durability_unavailable",
                    },
                )
        finally:
            if watchdog is not None:
                watchdog.cancel()

            async def finalize() -> None:
                nonlocal failure, workers_stopped
                if context is not None:
                    self.start_cleanup(request.turn_id)
                    if request.turn_id not in self.cleanup_verified:
                        await asyncio.shield(self.cleanup_results[request.turn_id])
                    await context.join_verifiers()
                    workers_stopped = True
                    if context.suspended is not None:
                        # A shutdown while parked: the turn waits on after the restart.
                        self.stops.pop(request.turn_id, None)
                        return
                await self.io(keep_clips, state_dir, request.turn_id, {})
                original_failure = failure
                pending = await self.io(self.journal.pending_starts, request)
                for started in pending.values():
                    for kind, data in unseen_ending(
                        started.data, "Model request ended without usage"
                    ):
                        await thread_emit(emit, started.thread_id)(kind, data)
                if original_failure is not None:
                    failure = original_failure
                if request.session_id in self.sealed_sessions:
                    outcome_for_terminal = "errored"
                    failure = self.cleanup_error()
                else:
                    outcome_for_terminal = outcome
                data: dict[str, JsonValue] = {"outcome": outcome_for_terminal}
                if outcome_for_terminal == "interrupted":
                    data["reason"] = self.stops.get(request.turn_id, "cancelled")
                if outcome_for_terminal == "errored":
                    error = failure or {"kind": "harness", "message": "Harness turn failed"}
                    if error.get("kind") == "durability_unavailable":
                        error["retryable"] = True
                    data["error"] = error
                try:
                    await emit("turn_ended", data)
                finally:
                    self.stops.pop(request.turn_id, None)
                    credentials.clear()
                    self.notify()

            finalization = asyncio.create_task(finalize())
            try:
                while not finalization.done():
                    try:
                        await asyncio.shield(finalization)
                    except asyncio.CancelledError:
                        outcome = "interrupted"
                await finalization
            finally:
                credentials.clear()
                self.repositories.revoke(request.turn_id)
                # Retain the context until worker cleanup succeeds (I5).
                if workers_stopped:
                    self.contexts.pop(request.turn_id, None)
                elif context is not None:
                    asyncio.get_running_loop().call_soon(self.start_cleanup, request.turn_id)
                self.notify()

    async def submit(
        self, request: TurnRequest, mcp_authorization: str | None = None, after_seq: int = 0
    ) -> None:
        for part in request.input:
            if isinstance(part, FilePart):
                part.decoded()  # A part that does not decode is refused before any state.
        await self.cleanup_failed_turns(request.session_id)
        async with self.submissions:
            await self.cleanup_failed_turns(request.session_id)
            await self.io(self.prepare_session, request.session_id, after_seq)
            self.retry_pending_checkpoint(request.session_id)
            if self.session_mode == "single":
                await self.io(self.journal.bind_session, request.session_id)
            if await self.io(self.journal.is_replay, request):
                return
            if any(isinstance(skill, URLSkill) for skill in request.skills):
                raise ValueError("URL skills are not supported; send an inline bundle")
            credentials = turn_credentials(
                request, mcp_authorization, self.operator_credentials, self.credential_bindings
            )
            self.tasks = {key: task for key, task in self.tasks.items() if not task.done()}
            await self.io(self.journal.sandbox, request.session_id)
            if await self.io(self.journal.claim, request):
                self.tasks[request.turn_id] = asyncio.create_task(self.run(request, credentials))

    async def steer(self, turn_id: str, steer: SteerRequest) -> str:
        """Queue a steer input for a running or parked turn, durably before answering;
        idempotent by id. A parked turn takes it when it continues.

        Its files are saved as a turn's are; the journal keeps the saved-path note instead.
        """
        for part in steer.input:
            if isinstance(part, FilePart):
                part.decoded()  # A part that does not decode is refused before any state.
        request = await self.io(self.journal.find, turn_id)
        if request is None:
            raise LookupError(turn_id)
        body = input_body(steer)
        digest = hashlib.sha256(body.encode()).hexdigest()
        async with self.steering:
            known = await self.io(self.journal.input_state, request, steer.input_id, digest)
            if known is not None:
                return known
            context = self.contexts.get(turn_id)
            if (
                (context is None and turn_id not in self.parked)
                or (context is not None and context.stopping)
                or await self.io(self.journal.ended, turn_id)
            ):
                raise ConflictError("turn_not_running")
            if context is None:
                sandbox, uid = await self.io(self.journal.sandbox, request.session_id)
                saver = TurnContext(
                    request,
                    sandbox,
                    discard_event,
                    tool_uid=uid,
                    credentials=self.secrets,
                    videos=self.parked[turn_id].videos,
                )
            else:
                saver = context
            parts = await save_input_files(saver, steer.input)
            if context is None or context.parked_call is not None:  # a parked turn's clips
                await self.io(keep_clips, self.state_dir(request.session_id), turn_id, saver.videos)
            taken = steer.model_copy(update={"input": parts})  # as the loop takes it
            stored = json.dumps(redact(taken.model_dump(mode="json"), saver.credentials))
            state = await self.io(self.journal.queue_input, request, steer.input_id, digest, stored)
            if context is not None:
                context.inputs.put_nowait(PendingInput(steer.input_id, parts))
            return state

    async def stream(self, request: TurnRequest) -> AsyncIterator[str]:
        after = 0
        while True:
            changed = self.changed
            try:
                await self.ensure_session(request.session_id)
            except HarnessError as exc:
                if exc.kind == CLEANUP_EXHAUSTED:
                    events = await self.io(self.journal.events, request.session_id, after)
                    for event in events:
                        if event.turn_id == request.turn_id:
                            yield (
                                f"id: {event.seq}\nevent: {event.type}\n"
                                f"data: {event.model_dump_json()}\n\n"
                            )
                    return
                if exc.kind != "workers_active":
                    raise
                # An SSE response cannot change its HTTP status after headers.
                # Keep it open while cleanup retries; replacement closes it.
                yield ": cleanup pending; retryable\n\n"
                await asyncio.sleep(0.1)
                continue
            complete = await self.io(self.journal.ended, request.turn_id)
            events = await self.io(self.journal.events, request.session_id, after)
            if not events and not complete:
                try:
                    await asyncio.wait_for(changed.wait(), timeout=15)
                except TimeoutError:
                    yield ": keepalive\n\n"
                continue
            for event in events:
                after = event.seq
                if event.turn_id == request.turn_id:
                    yield (
                        f"id: {event.seq}\nevent: {event.type}\ndata: {event.model_dump_json()}\n\n"
                    )
            if complete:
                return

    async def close(self) -> None:
        self.repositories.close()
        # A pending late report is left to the next start (`report_unsettled`).
        asking = [*lookups.values(), *settling.values()]
        for lookup in asking:
            lookup.cancel()
        await asyncio.gather(*asking, return_exceptions=True)
        for context in self.contexts.values():
            context.suspend()  # a turn parked on its approval waits on after the restart
        for turn_id, task in self.tasks.items():
            if not task.done() and not task.cancelling():
                self.stops.setdefault(turn_id, "restart")
                task.cancel()
        if self.tasks:
            done, _ = await asyncio.wait(set(self.tasks.values()), timeout=CLEANUP_TIMEOUT)
            for task in done:
                if not task.cancelled():
                    task.exception()
        for watchdog in self.watchdogs:
            watchdog.cancel()
        for cleanup in self.cleanups.values():
            cleanup.cancel()
        if self.cleanups:
            await asyncio.wait(set(self.cleanups.values()), timeout=CLEANUP_TIMEOUT)

        def close_resources() -> None:
            if self.checkpoints is not None:
                self.checkpoints.close()
            if isinstance(self.adapter, AzureModelAdapter) and self.adapter.identity is not None:
                self.adapter.identity.close()

        close_submitted = False
        try:
            async with asyncio.timeout(CHECKPOINT_SHUTDOWN_TIMEOUT):
                await self.flush_checkpoints()
                if not self.wal_worker.busy and not self.reservation_worker.busy:
                    closing = asyncio.get_running_loop().run_in_executor(
                        self.storage_worker, close_resources
                    )
                    close_submitted = True
                    await closing
        except Exception as exc:
            audit_logger.warning("checkpoint_failed stage=shutdown reason=%s", type(exc).__name__)
            if self.checkpoint_task is not None:
                self.checkpoint_task.cancel()
                await asyncio.gather(self.checkpoint_task, return_exceptions=True)
        if self.pending_snapshot is not None:
            self.pending_snapshot.close()
            self.pending_snapshot = None
        await self.io(self.journal.close)
        self.wal_worker.shutdown(wait=False, cancel_futures=True)
        self.reservation_worker.shutdown(wait=False, cancel_futures=True)
        self.storage_worker.shutdown(wait=False, cancel_futures=True)
        self.worker.shutdown(wait=True)

        def release_storage() -> None:
            # Keep redaction active while an abandoned SDK call can still log.
            # Cleanup is also daemonized: closing a broken network client must
            # not become a second unbounded shutdown wait.
            for worker in (self.storage_worker, self.wal_worker, self.reservation_worker):
                if worker.active is not None:
                    with suppress(BaseException):
                        worker.active.result()
            try:
                if not close_submitted:
                    close_resources()
            except Exception as exc:
                audit_logger.warning(
                    "checkpoint_failed stage=resource_close reason=%s", type(exc).__name__
                )
            finally:
                self.log_redaction.__exit__(None, None, None)
                self.secrets.clear()

        if (
            self.storage_worker.busy
            or self.wal_worker.busy
            or (self.checkpoints is not None and not close_submitted)
        ):
            threading.Thread(
                target=release_storage, name="harness-storage-close", daemon=True
            ).start()
        else:
            release_storage()


def create_app(
    *,
    home: Path | None = None,
    token: str | None = None,
    adapter: ModelAdapter | None = None,
    checkpoints: Checkpoints | None = None,
    models_client: httpx.AsyncClient | None = None,
    complete_client: httpx.AsyncClient | None = None,
) -> FastAPI:
    """One worker per session sandbox; the HOME lease rejects accidental replicas."""
    root = home or Path.home()
    validate_credential_sources()
    test_mode = os.environ.get("HARNESS_TEST_MODE") == "1"
    if test_mode:
        forbidden = {
            name
            for name in os.environ
            if (
                name
                in {
                    "HARNESS_TOKEN",
                    "AZURE_OPENAI_API_KEY",
                    "OPENAI_API_KEY",
                    "AZURE_CLIENT_SECRET",
                    "AZURE_CLIENT_CERTIFICATE_PATH",
                    "IDENTITY_HEADER",
                    "MSI_SECRET",
                }
                or (name.startswith("HARNESS_MCP_CRED_") and name != "HARNESS_MCP_CRED_BINDINGS")
            )
            and os.environ.get(name)
        }
        if adapter is None or isinstance(adapter, AzureModelAdapter) or forbidden:
            raise RuntimeError("test mode requires a fake adapter and no configured credentials")
    elif not can_switch_uid():
        raise RuntimeError("production requires separate service and tool UIDs")
    if not test_mode:
        validate_credential_files(home=root)
    auth = Authenticator(token)
    session_mode = validate_session_mode()
    loop = os.environ.get("HARNESS_LOOP", "agents_sdk")
    if loop not in LOOPS:
        raise RuntimeError("HARNESS_LOOP must be agents_sdk, codex or pi")
    try:
        registry = load_registry(os.environ)
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    served = served_registry(loop, registry)
    offered = capabilities(loop, registry)
    pi_binary = os.environ.get("HARNESS_PI_BINARY", "pi")
    # Provider keys are read here, before `protect_process` clears the environment.
    selected = adapter or loop_adapter(loop, served, os.environ, pi_binary, root)
    provider = "registry" if loop == "pi" else "azure"
    audit_logger.info(
        json.dumps(
            {
                "event": "harness.model_provider",
                "loop": loop,
                "provider": "openai_probe" if getattr(selected, "live_probe", "") else provider,
            }
        )
    )
    if (
        checkpoints is None
        and test_mode
        and any(
            os.environ.get(name)
            for name in ("HARNESS_CHECKPOINT_ACCOUNT_URL", "HARNESS_CHECKPOINT_CONTAINER")
        )
    ):
        raise RuntimeError("test mode requires an injected checkpoint store")
    configured = checkpoints or configured_checkpoints(
        selected.identity
        if isinstance(selected, AzureModelAdapter) and not selected.live_probe
        else None
    )
    supervisor = Supervisor(root, selected, session_mode, auth.token, configured)
    # `/v0/models` lists only what the running loop can reach.
    catalog = Catalog(
        served,
        supervisor.journal.root / "models-cache.json",
        models_client or httpx.AsyncClient(timeout=MODELS_TIMEOUT_S),
        ttl_s=float(os.environ.get("HARNESS_MODELS_TTL_S", "3600")),
    )
    if isinstance(selected, PiModelAdapter):
        selected.catalog = catalog

    async def price_of(model: str) -> ModelPrice | None:
        """The model's listed price, for a turn that has a cost limit."""
        try:
            qualified = served.resolve(model).qualified_id
        except UnknownModelError:
            return None
        with suppress(ModelsUnavailableError):
            return next(
                (entry.price for entry in (await catalog.get()).models if entry.id == qualified),
                None,
            )
        return None

    supervisor.price_of = price_of
    # Key values are read here, before `protect_process` clears the environment.
    supervisor.registry, supervisor.provider_keys = served, provider_auth(served, os.environ)
    completions = Completions(
        supervisor.journal.root,
        served,
        complete_client or httpx.AsyncClient(timeout=COMPLETE_TIMEOUT),
        supervisor.provider_keys,
        offered,
        quiet_effort=catalog.quiet_effort,
    )
    if not test_mode:
        prepare_service(root)
        protect_process()
    audit_logger.info(json.dumps({"event": "harness.session_mode", "mode": session_mode}))

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        with (supervisor.journal.root / "process.lock").open("a") as lease:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if not test_mode:
                sweep = asyncio.to_thread(
                    subprocess.run,
                    [sys.executable, "-I", str(Path(__file__).with_name("startup_sweep.py"))],
                    user=0,
                    group=0,
                    extra_groups=[60002],
                    env={},
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=10,
                    check=True,
                )
                # The sweep leaves the service's own user alone, so both run at once.
                await asyncio.gather(
                    sweep, *([check_pi_version(pi_binary)] if loop == "pi" else [])
                )
            completions.recover()
            if supervisor.checkpoints is None:
                await supervisor.io(supervisor.recover)
                await supervisor.report_unsettled()
            egress_socket = os.environ.get("HARNESS_EGRESS_SOCKET")
            forwarder = (
                await forward_loopback(EGRESS_PORT, Path(egress_socket)) if egress_socket else None
            )
            try:
                yield
            finally:
                if forwarder is not None:
                    forwarder.close()
                await catalog.close()
                await completions.close()
                await supervisor.close()
                fcntl.flock(lease, fcntl.LOCK_UN)

    async def authenticate(
        authorization: Annotated[str | None, Header()] = None,
        x_agent_user_id: Annotated[str | None, Header()] = None,
        x_agent_foundry_call_id: Annotated[str | None, Header()] = None,
    ) -> str:
        return await auth.verify(authorization, x_agent_user_id, x_agent_foundry_call_id)

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    secured = [Depends(authenticate)]
    app.state.supervisor = supervisor

    async def health() -> HealthResponse:
        if supervisor.unhealthy:
            raise HarnessError("workers_active", REPLACEMENT_REQUIRED)
        return HealthResponse(
            version=os.environ.get("HARNESS_VERSION", "development"),
            capabilities=sorted(offered),
        )

    async def models() -> ModelsResponse:
        if "providers" not in offered:
            raise HTTPException(status_code=404, detail="unsupported_capability")
        try:
            return await catalog.get()
        except ModelsUnavailableError:
            raise HTTPException(status_code=503, detail="models_unavailable") from None

    async def complete(request: CompleteRequest) -> CompleteResponse:
        try:
            return await completions.complete(request)
        except CompleteRefused as exc:
            raise HTTPException(status_code=exc.status, detail=exc.detail) from None

    async def complete_state(
        request_id: Annotated[str, PathParam(pattern=r"^[A-Za-z0-9_-]{1,128}$")],
    ) -> CompleteResponse:
        if (known := completions.lookup(request_id)) is None:
            raise HTTPException(status_code=404, detail="unknown_request")
        return known

    def refused(turn: str, reason: str) -> HTTPException:
        """The 422 for a turn, its reason logged here and, from the answer, in Daimon's log;
        `reason` holds nothing the caller wrote."""
        event = {"event": "harness.turn_refused", "turn_id": turn, "reason": reason}
        audit_logger.warning(json.dumps(event))
        return HTTPException(status_code=422, detail=reason)

    async def turns(
        request: TurnRequest,
        caller: str = Depends(authenticate),
        accept: Annotated[str | None, Header()] = None,
        x_daimon_mcp_authorization: Annotated[str | None, Header()] = None,
        session_id: Annotated[str | None, Query()] = None,
        after_seq: int = Query(default=0, ge=0, le=MAX_CURSOR),
    ) -> Response:
        if session_id is not None and session_id != request.session_id:
            raise HTTPException(status_code=409, detail="session_mismatch")
        if missing := required_capabilities(request) - offered:
            audit_logger.info(
                json.dumps({"event": "harness.capability_refused", "missing": sorted(missing)})
            )
            raise HTTPException(status_code=422, detail="unsupported_capability")
        # A bare id keeps its old meaning on the other loops: their Azure deployment.
        if "/" in request.model or loop == "pi":
            try:
                resolved = served.resolve(request.model)
            except UnknownModelError:
                raise refused(request.turn_id, "unknown_model") from None
            try:
                check_extras(resolved.provider, request.web_search, request.hosts)
            except HarnessError as exc:
                raise refused(request.turn_id, exc.kind) from None
            if (
                request.limits.max_cost_usd is not None
                and resolved.provider.price == "table"
                and await price_of(request.model) is None
            ):
                # A limit nothing can measure would never stop the turn.
                raise refused(request.turn_id, "unpriced_model")
        audit_logger.info(
            json.dumps(
                {
                    "event": "harness.turn_authorized",
                    "caller": caller,
                    "session_id": request.session_id,
                    "turn_id": request.turn_id,
                }
            )
        )
        try:
            await supervisor.submit(request, x_daimon_mcp_authorization, after_seq)
        except ValueError as exc:
            raise refused(request.turn_id, reason_of(exc)) from exc
        except ConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if accept and "application/json" in accept and "text/event-stream" not in accept:
            return JSONResponse(TurnAccepted(turn_id=request.turn_id).model_dump(), status_code=202)
        return StreamingResponse(
            supervisor.stream(request),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    async def durability_error(_request: Request, exc: Exception) -> JSONResponse:
        assert isinstance(exc, HarnessError)
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "kind": exc.kind,
                    "message": str(exc),
                    "retryable": exc.kind != CLEANUP_EXHAUSTED,
                }
            },
        )

    async def invalid_request(_request: Request, exc: Exception) -> JSONResponse:
        # The default answer echoes the input, which can hold a keys file or a token.
        assert isinstance(exc, RequestValidationError)
        # Logged by the field's own name alone: deeper ones can be a caller's keys.
        fields = [f"{'.'.join(map(str, e['loc'][:2]))}: {e['type']}" for e in exc.errors()]
        audit_logger.warning(json.dumps({"event": "harness.request_refused", "fields": fields}))
        return JSONResponse(
            status_code=422,
            content={
                "detail": [
                    {"loc": list(error["loc"]), "msg": error["msg"], "type": error["type"]}
                    for error in exc.errors()
                ]
            },
        )

    app.add_exception_handler(HarnessError, durability_error)
    app.add_exception_handler(RequestValidationError, invalid_request)

    async def restore_for_turn(
        turn_id: str, session_id: str | None, after_seq: int, *, allow_cleanup: bool = False
    ) -> None:
        if supervisor.checkpoints is not None and session_id is None:
            raise HTTPException(status_code=422, detail="session_id query parameter is required")
        if session_id is None:
            request = await supervisor.io(supervisor.journal.find, turn_id)
            if request is not None:
                session_id = request.session_id
        if session_id is not None:
            try:
                try:
                    await supervisor.ensure_session(session_id, after_seq)
                except HarnessError as exc:
                    context = supervisor.contexts.get(turn_id)
                    if not (
                        allow_cleanup
                        and exc.kind == "workers_active"
                        and not supervisor.unhealthy
                        and context is not None
                        and context.request.session_id == session_id
                    ):
                        raise
                    await supervisor.io(supervisor.journal.record_cursor, session_id, after_seq)
            except ValueError:
                raise HTTPException(status_code=422, detail="Invalid session identifier") from None
            request = await supervisor.io(supervisor.journal.find, turn_id)
            if request is not None and request.session_id != session_id:
                raise HTTPException(status_code=409, detail="session_mismatch")

    async def actions(
        turn_id: str,
        action: ActionRequest,
        session_id: Annotated[str | None, Query()] = None,
        after_seq: int = Query(default=0, ge=0, le=MAX_CURSOR),
        x_daimon_mcp_authorization: Annotated[str | None, Header()] = None,
    ) -> dict[str, bool]:
        await restore_for_turn(turn_id, session_id, after_seq)
        context = supervisor.contexts.get(turn_id)
        if context is None:
            # A turn parked across a restart continues with its MCP servers.
            try:
                accepted = await supervisor.resume(turn_id, action, x_daimon_mcp_authorization)
            except LookupError:
                raise HTTPException(status_code=404, detail="No active turn") from None
            except ConflictError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from None
            except ValueError as exc:
                raise refused(turn_id, reason_of(exc)) from None
            return {"accepted": accepted}
        prior = context.decisions.get(action.action_id)
        if prior is not None:
            if not prior.decides_as(action):
                raise HTTPException(status_code=409, detail="Action already decided differently")
            return {"accepted": True}
        future = context.pending.get(action.action_id)
        if future is None or future.done():
            raise HTTPException(status_code=404, detail="No pending action")
        context.decisions[action.action_id] = action
        try:
            # Durable before the call goes on: after a crash the turn ends, never asks again.
            await supervisor.io(
                supervisor.journal.decide, context.request, action.action_id, action.decision
            )
        except BaseException:
            context.decisions.pop(action.action_id, None)
            raise
        if not future.done():
            future.set_result(action)
        return {"accepted": True}

    async def inputs(
        turn_id: str,
        steer: SteerRequest,
        session_id: Annotated[str | None, Query()] = None,
        after_seq: int = Query(default=0, ge=0, le=MAX_CURSOR),
    ) -> JSONResponse:
        if required_capabilities(steer) - offered:
            raise refused(turn_id, "unsupported_capability")
        await restore_for_turn(turn_id, session_id, after_seq)
        try:
            state = await supervisor.steer(turn_id, steer)
        except LookupError:
            raise HTTPException(status_code=404, detail="unknown_turn") from None
        except ConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from None
        except ValueError as exc:
            raise refused(turn_id, reason_of(exc)) from None
        response = SteerResponse.model_validate({"input_id": steer.input_id, "state": state})
        return JSONResponse(response.model_dump(), status_code=202)

    async def cancel(
        turn_id: str,
        session_id: Annotated[str | None, Query()] = None,
        after_seq: int = Query(default=0, ge=0, le=MAX_CURSOR),
    ) -> CancelResponse:
        await restore_for_turn(turn_id, session_id, after_seq, allow_cleanup=True)
        if await supervisor.cancel_parked(turn_id):
            return CancelResponse(cancelled=True)
        task = supervisor.tasks.get(turn_id)
        if task is None or task.done():
            return CancelResponse(cancelled=False)
        # Ensure a newly submitted task reaches its finally block before cancellation.
        await asyncio.sleep(0)
        if task.done():
            return CancelResponse(cancelled=False)
        if not task.cancelling():
            supervisor.stops.setdefault(turn_id, "cancelled")
            task.cancel()
        done, _ = await asyncio.wait({task}, timeout=CANCEL_JOIN_TIMEOUT)
        if not done:
            supervisor.start_cleanup(turn_id)
            raise HarnessError("workers_active", "Tool cleanup pending; retry cancellation")
        if not task.cancelled():
            task.exception()
        if not await supervisor.io(supervisor.journal.ended, turn_id):
            raise HarnessError("workers_active", "Tool cleanup incomplete; session sealed")
        terminal = await supervisor.io(supervisor.journal.terminal_outcome, turn_id)
        return CancelResponse(cancelled=terminal == "interrupted")

    async def events(
        session_id: str,
        after_seq: int = Query(default=0, ge=0, le=MAX_CURSOR),
        context_session_id: Annotated[str | None, Query(alias="session_id")] = None,
        replay_after_seq: Annotated[int | None, Query(ge=0, le=MAX_CURSOR)] = None,
        wait_s: Annotated[float, Query(ge=0, le=EVENTS_WAIT_S)] = 0,
    ) -> EventsResponse:
        """The events after a cursor. With `wait_s`, while a turn runs and has written none yet,
        the answer waits that long for the next one."""
        if context_session_id is not None and context_session_id != session_id:
            raise HTTPException(status_code=409, detail="session_mismatch")
        try:
            identifier(session_id)
            try:
                await supervisor.ensure_session(session_id, after_seq)
            except HarnessError as exc:
                if exc.kind != CLEANUP_EXHAUSTED:
                    raise
                # Replay the terminal session error without repairing the live
                # claim or accepting further work for this sealed session.
                await supervisor.io(supervisor.journal.record_cursor, session_id, after_seq)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="Invalid session identifier") from exc
        if supervisor.session_mode == "single":
            try:
                await supervisor.io(supervisor.journal.bind_session, session_id)
            except ConflictError as exc:
                raise HTTPException(status_code=409, detail="session_bound") from exc
        start = after_seq if replay_after_seq is None else min(after_seq, replay_after_seq)
        clock = asyncio.get_running_loop().time
        until = clock() + wait_s
        while True:
            changed = supervisor.changed
            complete = await supervisor.io(supervisor.journal.complete, session_id)
            found = await supervisor.io(supervisor.journal.events, session_id, start)
            left = until - clock()
            if found or complete or left <= 0 or not supervisor.busy():
                return EventsResponse(events=found, complete=complete)
            with suppress(TimeoutError):
                await asyncio.wait_for(changed.wait(), left)

    async def output_sandbox(
        session_id: str, context_session_id: str | None, after_seq: int
    ) -> tuple[Path, int] | None:
        if context_session_id is not None and context_session_id != session_id:
            raise HTTPException(status_code=409, detail="session_mismatch")
        try:
            identifier(session_id)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="Invalid session identifier") from exc
        await supervisor.ensure_session(session_id, after_seq)
        if supervisor.session_mode == "single":
            try:
                await supervisor.io(supervisor.journal.bind_session, session_id)
            except ConflictError as exc:
                raise HTTPException(status_code=409, detail="session_bound") from exc
        return await supervisor.io(supervisor.journal.existing_sandbox, session_id)

    async def output_target(
        session_id: str, output_id: str, context_session_id: str | None, after_seq: int
    ) -> tuple[Path, int, str, str]:
        try:
            path, version = output_route(output_id)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="Invalid output id") from exc
        sandbox = await output_sandbox(session_id, context_session_id, after_seq)
        if sandbox is None:
            raise HTTPException(status_code=404, detail="output_not_found")
        return *sandbox, path, version

    async def outputs(
        session_id: str,
        after_seq: int = Query(default=0, ge=0, le=MAX_CURSOR),
        context_session_id: Annotated[str | None, Query(alias="session_id")] = None,
    ) -> OutputsResponse:
        sandbox = await output_sandbox(session_id, context_session_id, after_seq)
        if sandbox is None:
            return OutputsResponse(outputs=[])
        return listing(await output_operation(*sandbox, "list"))

    async def output(
        session_id: str,
        output_id: str,
        after_seq: int = Query(default=0, ge=0, le=MAX_CURSOR),
        context_session_id: Annotated[str | None, Query(alias="session_id")] = None,
    ) -> OutputContent:
        home, uid, path, version = await output_target(
            session_id, output_id, context_session_id, after_seq
        )
        return content(output_id, await output_operation(home, uid, "read", path, version))

    sent_outputs = asyncio.Lock()  # each delete rewrites its session's record of sent files

    async def delete_output(
        session_id: str,
        output_id: str,
        after_seq: int = Query(default=0, ge=0, le=MAX_CURSOR),
        context_session_id: Annotated[str | None, Query(alias="session_id")] = None,
    ) -> OutputDeleted:
        home, uid, path, version = await output_target(
            session_id, output_id, context_session_id, after_seq
        )
        async with sent_outputs:
            await output_operation(home, uid, "delete", path, version)
        # Checkpoint before answering, so a restart cannot forget a file was delivered and
        # post it twice. A failed upload is retried and announced as for any turn, but
        # this delete is not answered as done: the driver must not treat the file as sent.
        await supervisor.checkpoint(session_id)
        if supervisor.checkpoint_pending == session_id:
            raise HTTPException(status_code=503, detail="Checkpoint unavailable")
        return OutputDeleted(id=output_id)

    def unfinished(session_id: str) -> bool:
        journal = supervisor.journal
        return any(not journal.ended(turn.turn_id) for turn in journal.turns(session_id))

    def fresh_sandbox(session_id: str) -> tuple[Path, int] | None:
        """The sandbox of a session no turn has used yet, else None."""
        if supervisor.journal.turns(session_id):
            return None
        sandbox, uid = supervisor.journal.sandbox(session_id)
        work = sandbox / "work"
        return None if work.is_dir() and any(work.iterdir()) else (sandbox, uid)

    async def workspace(
        session_id: str,
        after_seq: int = Query(default=0, ge=0, le=MAX_CURSOR),
        context_session_id: Annotated[str | None, Query(alias="session_id")] = None,
    ) -> WorkspaceArchive:
        """The session's working files, from its volume (restored from its newest checkpoint
        when the volume is gone), for a new session that continues its conversation."""
        sandbox = await output_sandbox(session_id, context_session_id, after_seq)
        async with supervisor.submissions:  # no turn starts while the files are read
            if await supervisor.io(unfinished, session_id):
                raise HTTPException(status_code=409, detail="turn_running")
            try:
                return await asyncio.to_thread(export_workspace, supervisor.home, sandbox)
            except OverLimit:
                raise HTTPException(status_code=413, detail=WORKSPACE_TOO_LARGE) from None

    async def restore_workspace(
        session_id: str,
        body: WorkspaceRestore,
        after_seq: int = Query(default=0, ge=0, le=MAX_CURSOR),
        context_session_id: Annotated[str | None, Query(alias="session_id")] = None,
    ) -> WorkspaceRestored:
        """Write another session's working files into this one, before its first turn."""
        try:
            data = base64.b64decode(body.content_b64, validate=True)
        except binascii.Error:
            raise HTTPException(status_code=422, detail="invalid_workspace") from None
        if hashlib.sha256(data).hexdigest() != body.sha256:
            raise HTTPException(status_code=422, detail="digest_mismatch")
        await output_sandbox(session_id, context_session_id, after_seq)
        async with supervisor.submissions:  # no turn starts while the files land
            sandbox = await supervisor.io(fresh_sandbox, session_id)
            if sandbox is None:
                raise HTTPException(status_code=409, detail="session_used")
            try:
                await asyncio.to_thread(
                    import_workspace, supervisor.home, sandbox, data, disk_limit()
                )
            except OverLimit:
                raise HTTPException(status_code=413, detail=WORKSPACE_TOO_LARGE) from None
            except ValueError:
                raise HTTPException(status_code=422, detail="invalid_workspace") from None
        return WorkspaceRestored()

    async def invoke(
        envelope: InvocationEnvelope,
        caller: str = Depends(authenticate),
        accept: Annotated[str | None, Header()] = None,
        x_daimon_mcp_authorization: Annotated[str | None, Header()] = None,
        session_id: Annotated[str | None, Query()] = None,
        after_seq: int = Query(default=0, ge=0, le=MAX_CURSOR),
    ) -> Response:
        route = envelope.c3
        method, path = route.method, route.path
        context_id = route.query.get("session_id", session_id)
        if context_id is not None and not isinstance(context_id, str):
            raise HTTPException(status_code=422, detail="Invalid session context")
        if session_id is not None and context_id != session_id:
            raise HTTPException(status_code=409, detail="session_mismatch")
        if set(route.query) - {"session_id", "after_seq"} and not (
            method == "GET" and re.fullmatch(r"/v0/sessions/[^/]+/events", path)
        ):
            raise HTTPException(status_code=422, detail="Unexpected query parameters")
        try:
            raw_cursor = route.query.get("after_seq", after_seq)
            if isinstance(raw_cursor, bool) or not isinstance(raw_cursor, (str, int)):
                raise ValueError("invalid cursor")
            cursor = int(raw_cursor)
            if not 0 <= cursor <= MAX_CURSOR:
                raise ValueError("negative cursor")
        except ValueError:
            raise HTTPException(status_code=422, detail="Invalid cursor") from None
        if method == "GET" and route.body is not None:
            raise HTTPException(status_code=422, detail="GET body must be null")
        try:
            if method == "GET" and path == "/v0/healthz":
                return JSONResponse((await health()).model_dump())
            if method == "GET" and path == "/v0/models":
                return JSONResponse((await models()).model_dump(mode="json"))
            if method == "POST" and path == "/v0/complete":
                body = CompleteRequest.model_validate(route.body)
                return JSONResponse((await complete(body)).model_dump(mode="json"))
            if method == "GET" and (match := re.fullmatch(r"/v0/complete/([^/]+)", path)):
                return JSONResponse((await complete_state(match[1])).model_dump(mode="json"))
            if method == "POST" and path == "/v0/turns":
                return await turns(
                    TurnRequest.model_validate(route.body),
                    caller,
                    accept,
                    x_daimon_mcp_authorization,
                    context_id,
                    cursor,
                )
            if method == "POST" and (
                match := re.fullmatch(r"/v0/turns/([^/]+)/(actions|cancel|input)", path)
            ):
                turn_id, operation = match.groups()
                if operation == "input":
                    body = SteerRequest.model_validate(route.body)
                    return await inputs(turn_id, body, context_id, cursor)
                if operation == "actions":
                    action = ActionRequest.model_validate(route.body)
                    return JSONResponse(
                        await actions(
                            turn_id, action, context_id, cursor, x_daimon_mcp_authorization
                        )
                    )
                if route.body not in (None, {}):
                    raise HTTPException(status_code=422, detail="Cancel body must be empty")
                return JSONResponse((await cancel(turn_id, context_id, cursor)).model_dump())
            if method == "GET" and (match := re.fullmatch(r"/v0/sessions/([^/]+)/events", path)):
                # Answered at once, whatever `wait_s` says.
                if set(route.query) - {"after_seq", "session_id", "replay_after_seq", "wait_s"}:
                    raise HTTPException(status_code=422, detail="Unexpected query parameters")
                raw_after = route.query.get("after_seq", 0)
                if isinstance(raw_after, bool) or not isinstance(raw_after, (str, int)):
                    raise ValueError("invalid cursor")
                after = int(raw_after)
                if not 0 <= after <= MAX_CURSOR:
                    raise ValueError("negative cursor")
                replay = route.query.get("replay_after_seq")
                if replay is not None:
                    if isinstance(replay, bool) or not isinstance(replay, (str, int)):
                        raise ValueError("invalid replay cursor")
                    replay = int(replay)
                    if not 0 <= replay <= MAX_CURSOR:
                        raise ValueError("invalid replay cursor")
                return JSONResponse(
                    (await events(match[1], after, context_id, replay)).model_dump(mode="json")
                )
            if match := re.fullmatch(r"/v0/sessions/([^/]+)/outputs(?:/([^/]+)(/delete)?)?", path):
                session, output_key, deletion = match.groups()
                if method == "POST" and output_key and deletion:
                    if route.body not in (None, {}):
                        raise HTTPException(status_code=422, detail="Delete body must be empty")
                    result = await delete_output(session, output_key, cursor, context_id)
                elif method == "GET" and output_key and not deletion:
                    result = await output(session, output_key, cursor, context_id)
                elif method == "GET" and not output_key:
                    result = await outputs(session, cursor, context_id)
                else:
                    raise HTTPException(status_code=404, detail="Unknown C3 route")
                return JSONResponse(result.model_dump(mode="json"))
            if match := re.fullmatch(r"/v0/sessions/([^/]+)/workspace", path):
                if method == "GET":
                    archive = await workspace(match[1], cursor, context_id)
                    return JSONResponse(archive.model_dump(mode="json"))
                if method == "POST":
                    body = WorkspaceRestore.model_validate(route.body)
                    restored = await restore_workspace(match[1], body, cursor, context_id)
                    return JSONResponse(restored.model_dump(mode="json"))
        except (ValidationError, ValueError) as exc:
            raise HTTPException(status_code=422, detail="Invalid C3 invocation") from exc
        raise HTTPException(status_code=404, detail="Unknown C3 route")

    async def readiness() -> dict[str, bool]:
        if supervisor.unhealthy:
            raise HarnessError("workers_active", REPLACEMENT_REQUIRED)
        return {"ready": True, "busy": supervisor.busy()}

    app.add_api_route("/v0/healthz", health, methods=["GET"], dependencies=secured)
    app.add_api_route("/v0/models", models, methods=["GET"], dependencies=secured)
    app.add_api_route("/v0/complete", complete, methods=["POST"], dependencies=secured)
    app.add_api_route(
        "/v0/complete/{request_id}", complete_state, methods=["GET"], dependencies=secured
    )
    app.add_api_route("/v0/turns", turns, methods=["POST"], dependencies=secured)
    app.add_api_route(
        "/v0/turns/{turn_id}/actions", actions, methods=["POST"], dependencies=secured
    )
    app.add_api_route("/v0/turns/{turn_id}/cancel", cancel, methods=["POST"], dependencies=secured)
    app.add_api_route("/v0/turns/{turn_id}/input", inputs, methods=["POST"], dependencies=secured)
    app.add_api_route(
        "/v0/sessions/{session_id}/events", events, methods=["GET"], dependencies=secured
    )
    app.add_api_route(
        "/v0/sessions/{session_id}/outputs", outputs, methods=["GET"], dependencies=secured
    )
    app.add_api_route(
        "/v0/sessions/{session_id}/outputs/{output_id}",
        output,
        methods=["GET"],
        dependencies=secured,
    )
    app.add_api_route(
        "/v0/sessions/{session_id}/outputs/{output_id}/delete",
        delete_output,
        methods=["POST"],
        dependencies=secured,
    )
    app.add_api_route(
        "/v0/sessions/{session_id}/workspace", workspace, methods=["GET"], dependencies=secured
    )
    app.add_api_route(
        "/v0/sessions/{session_id}/workspace",
        restore_workspace,
        methods=["POST"],
        dependencies=secured,
    )
    app.add_api_route("/invocations", invoke, methods=["POST"], dependencies=secured)
    app.add_api_route("/readiness", readiness, methods=["GET"])
    return app
