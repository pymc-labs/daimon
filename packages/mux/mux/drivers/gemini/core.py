"""Inline configuration and logical sessions over documented Interactions calls."""

import asyncio
import copy
import hashlib
import logging
import posixpath
import random
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Final, NoReturn, Protocol
from uuid import uuid4

from pydantic import JsonValue

from mux.contracts.actions import InputEvent, UserMessage, UserToolResult
from mux.contracts.config import ConfigRevision
from mux.contracts.events import ContentPart, Event, ImagePart, TextPart, VideoPart
from mux.contracts.ids import (
    ModelRef,
    Page,
    PageRequest,
    ResourceRef,
    Revision,
    Scope,
    SkillRef,
    ThreadRef,
)
from mux.contracts.receipts import (
    CancelReceipt,
    DeletionReceipt,
    Operation,
    RestoreReceipt,
    SendReceipt,
    StopObservation,
    UpdateReceipt,
)
from mux.contracts.resources import (
    SESSION_CREATED,
    Agent,
    AgentFilter,
    AgentPatch,
    AgentSpec,
    Continuity,
    Environment,
    EnvironmentFilter,
    EnvironmentPatch,
    EnvironmentSpec,
    ExportRequirements,
    ProjectionSnapshot,
    ProviderBinding,
    Session,
    SessionExport,
    SessionFilter,
    SessionSpec,
    SkillUpload,
    UpdatePlan,
    eval_tools,
    self_hosted_allowed,
)
from mux.drivers.gemini.bundles import (
    UPLOAD_ROOT,
    file_archive,
    inline_files,
    owned_skill,
    skill_archive,
    skill_sources,
    target_path,
    uploaded_pins,
    validate_targets,
)
from mux.drivers.gemini.flash import FLASH_MODELS
from mux.drivers.gemini.mcp_auth import (
    LEGACY_SERVER_NAME,
    MCP_NAME,
    GCSSecretResolver,
    MCPSecretResolver,
    active_mcp_connections,
    authenticated_template,
    compile_mcp,
    model_request,
    narrow_mcp,
    server_names,
    validate_intent,
    validate_network,
)
from mux.drivers.gemini.normalize import OUTCOMES, actions, event, saved_events
from mux.drivers.gemini.packages import package_sources
from mux.drivers.gemini.storage import (
    ACCOUNT,
    Keys,
    Records,
    RowKey,
    SessionRecord,
    Storage,
    UploadedBundle,
    owner,
    session_keys,
    session_refs,
    skill_keys,
)
from mux.drivers.gemini.transport import (
    NO_TOOLS_FUNCTION,
    NO_TOOLS_TOOL,
    UNSAFE_IDENTITY,
    DispatchCheck,
    DispatchCompletion,
    DispatchFacts,
    EnvironmentTransport,
    EnvironmentUse,
    Object,
    OwnedStream,
    ReplyIdentities,
    SelfHostedTransport,
    Transport,
    admitted_id,
    close_iterator,
    dispatch_facts,
    dispatching,
    named_environment,
    object_value,
    relative_path,
    setup_failed,
    string,
)
from mux.drivers.gemini.usage import observation_from_interaction, provider_time
from mux.errors import (
    ContainmentRefused,
    ContinuityLost,
    ExtensionVersionError,
    HistoryNotFound,
    MigrationUnsupported,
    OperationConflict,
    ProviderError,
    ScopeViolation,
    UnsupportedCapability,
)
from mux.profiles import PACKAGE_MANAGERS, network_effect
from mux.profiles.gemini import (
    CONTAINED_TOOLS,
    OPT_IN_MODELS,
    SESSION_NAMESPACE,
    WITHHOLD_BUILTINS,
)
from mux.profiles.gemini import INLINE_REUSE as PROFILE
from mux.state.operations import SendClaimed, request_digest
from mux.state.store import StateStore

BASE_AGENT = "antigravity-preview-09-2026"
#: Earlier base agents. A named agent Google holds on one keeps it; a thread moves on.
PRIOR_BASE_AGENTS = ("antigravity-preview-05-2026",)
INTERACTION_READ_RETRY_DELAYS_S = (0.5, 1.0, 2.0, 4.0, 8.0)
"""Bounded (at most ~15.5s, jittered) backoff for transient 5xx/network failures
on interactions.get.

The interaction was already accepted, so only the read is retried; nothing is
re-created or resent. Callers bound the whole read with their own deadline.
The backoff sleeps outside the storage transaction: holding the per-account
lock for seconds would make sibling sessions on the account fail as busy.
"""

log = logging.getLogger(__name__)


def now() -> datetime:
    return datetime.now(UTC)


def contained_tools(spec: SessionSpec) -> Object | None:
    config = spec.extensions.get(SESSION_NAMESPACE)
    if config is None or CONTAINED_TOOLS not in config.value:
        return None
    value = config.value[CONTAINED_TOOLS]
    if not isinstance(value, dict) or any(
        not name
        or not isinstance(tools, list)
        or any(not isinstance(tool, str) or not MCP_NAME.fullmatch(tool) for tool in tools)
        or len(set(map(str, tools))) != len(tools)
        for name, tools in value.items()
    ):
        raise ValueError("contained_tools must map server names to lists of tool names")
    return value


def stated_model(read: Object) -> ModelRef | None:
    """The model a run's own read says it is on; None when the Flash chain can't name it."""
    config = read.get("agent_config")
    model = config.get("model") if isinstance(config, dict) else None
    return ModelRef(provider="gemini", id=str(model)) if model in FLASH_MODELS else None


class _NeverBegan(Exception):
    """Gemini could not set a run up, and the run's own environment shows that none began."""

    def __init__(self, answer: ProviderError, unused: str) -> None:
        super().__init__(answer.category)
        self.answer, self.unused = answer, unused


class _SettledUnsent(Exception):
    """An earlier send of this input ended as not sent; a second create may have followed it."""


class _MayHaveBegun(Exception):
    """A run may have used the environment since: a second create could be a second run."""


@dataclass(frozen=True)
class Acceptance:
    """All a record keeps of one accepted run, however little of its reply was usable."""

    interaction: str
    root: str
    model: ModelRef | None
    """The model that accepted it, by `_accepting_model`."""
    mount_echo_digests: tuple[str, ...] = ()
    identities: ReplyIdentities | None = None
    """What the request asked for and the reply answered. Set by a dispatch check only: with
    it the record says `running` from the acceptance itself."""
    lookup_error: Exception | None = None
    """The host could not say which model ran: surfaced once the acceptance is saved."""


def transient_read_failure(error: ProviderError) -> bool:
    """Capacity, 5xx and network failures; 4xx and malformed replies stay final."""
    return error.retryable and error.category in ("overloaded", "upstream", "transient_network")


class TransientRead(ProviderError):
    """A transient interactions.get failure, retried by `Base.retrying` after the
    storage transaction has rolled back and released its lock."""

    def __init__(self, error: ProviderError) -> None:
        super().__init__(error.category, retryable=error.retryable, native_code=error.native_code)
        self.error = error


def refuse(*features: str) -> NoReturn:
    raise UnsupportedCapability(features, PROFILE.profile_id)


def page_values[T](values: Sequence[T], page: PageRequest) -> Page[T]:
    ordered = list(values)
    if page.order == "desc":
        ordered.reverse()
    start = int(page.cursor) if page.cursor is not None else 0
    if start < 0 or start > len(ordered):
        raise ValueError("invalid page cursor")
    end = min(start + (page.limit or 100), len(ordered))
    return Page(
        data=tuple(ordered[start:end]),
        has_more=end < len(ordered),
        next_cursor=str(end) if end < len(ordered) else None,
    )


#: Waits between tries of one skill's upload; past them the skill is left out.
UPLOAD_RETRY_DELAYS_S = (1.0, 4.0)


class SkillFiles(Protocol):
    """The host's bytes of an uploaded skill version, read only at session start.

    Raise a `ProviderError`: a retryable one retries the session, any other
    leaves that skill out.
    """

    async def __call__(self, scope: Scope, skill: SkillRef) -> SkillUpload: ...


class Base:
    def __init__(
        self,
        transport: Transport,
        storage: Storage,
        account_scope_id: str,
        *,
        mcp_secrets: MCPSecretResolver | None = None,
        gcs_secrets: GCSSecretResolver | None = None,
        native_agent: Agent | None = None,
        max_output_tokens: int | None = None,
        thinking_level: str | None = None,
        skill_files: SkillFiles | None = None,
    ) -> None:
        self._skill_files = skill_files
        self._max_output_tokens = max_output_tokens
        self._thinking_level = thinking_level
        self._native_agent = native_agent
        self._transport, self._storage, self._account = transport, storage, account_scope_id
        self._mcp_secrets = mcp_secrets
        self._gcs_secrets = gcs_secrets

    def _held_environment(self, record: SessionRecord) -> str | None:
        """The environment this session holds: the one place that says so.

        The recorded one; else, for a check, the one its saved request names. That is a
        self-hosted one, which no reply has named yet.
        """
        if (
            record.environment_id is not None
            or getattr(self._transport, "dispatch_check", None) is None
        ):
            return record.environment_id
        return named_environment(record.request)

    def _dispatch_facts(self, record: SessionRecord, pin: SkillRef | None = None) -> DispatchFacts:
        held = self._held_environment(record)
        return DispatchFacts(record.session.ref.id, held, record.current, pin)

    def _require_check(self, spec: SessionSpec) -> None:
        """Refuse a session of contained tools, even of none, on a transport without a check.

        Asked before anything is made, placed, sent or repeated for one: a stored session may be
        restored by a process that does not know what its tools were held to. Not asked to cancel,
        retrieve, stream, list or download: nothing leaves for the run by these, and stopping or
        reading a contained run must work from any process."""
        if (
            contained_tools(spec) is not None
            and getattr(self._transport, "dispatch_check", None) is None
        ):
            refuse("unchecked_transport")

    def _needs_environment(self, record: SessionRecord) -> bool:
        return record.environment_id is None and contained_tools(record.spec) is not None

    def _mcp_request(
        self, records: Records, scope: Scope, spec: SessionSpec, *, omit: Sequence[str] = ()
    ) -> Object:
        """Rebuild owned intent before authentication; never trust a saved tool list.

        `omit`: skill ids the session goes without (an upload that failed).
        """
        self._check(scope, spec.agent, "agent")
        agent = records.agents.get(spec.agent.id)
        if agent is None or agent.ref != spec.agent:
            raise ScopeViolation(spec.agent.id, "no owned inline agent")
        if agent.revision != spec.agent_revision:
            raise ProviderError("conflict", retryable=False)
        if (
            isinstance(agent.native, dict)
            and agent.native.get("resource_mode") == "gemini.named_agent_catalog@1"
            and self._native_agent != agent
        ):
            refuse("named_agent_session_plan")
        request = compile_agent(
            agent.spec,
            authenticated_mcp=self._mcp_secrets is not None,
            max_output_tokens=self._max_output_tokens,
            thinking_level=self._thinking_level,
        )
        session = spec.extensions.get(SESSION_NAMESPACE)
        contained = contained_tools(spec)
        if contained is not None and self._max_output_tokens is None:
            tools = request["tools"]
            assert isinstance(tools, list)
            kept = narrow_mcp(tools, agent.spec.mcp_servers or (), contained)
            request["tools"] = kept or [copy.deepcopy(NO_TOOLS_TOOL)]
        elif session is not None and session.value.get(WITHHOLD_BUILTINS) is True:
            # Each interaction sends its tools, so a session leaves its agent's out.
            tools = request["tools"]
            kept = [
                t
                for t in (tools if isinstance(tools, list) else [])
                if _tool_type(t) not in BUILTIN_TOOLS
            ]
            request["tools"] = kept or [copy.deepcopy(NO_TOOLS_TOOL)]
        if self._max_output_tokens is not None:
            if (
                self._native_agent is not None
                or contained is not None
                or spec.environment is not None
                or spec.resources
                or spec.skills
            ):
                refuse("model_interaction_resources")
            return request
        if self._native_agent is not None:
            if agent != self._native_agent:
                refuse("named_agent_session_plan")
            request["agent"] = agent.ref.id
        environment: JsonValue = {"type": "remote"}
        if spec.environment is not None:
            self._check(scope, spec.environment, "environment")
            env = records.environments.get(spec.environment.id)
            if env is None or env.ref != spec.environment:
                raise ScopeViolation(spec.environment.id, "no owned inline environment")
            environment = (
                self_hosted_id(env)
                if env.spec.execution == "self_hosted"
                else compile_environment(
                    env.spec, files=inline_files(records, scope, self._account, env.spec.sources)
                )
            )
        if contained is not None and isinstance(environment, str):
            refuse("session_resources")
        # A session's own skills (a template's copies) mount beside the agent's.
        pins = tuple(p for p in (*(agent.spec.skills or ()), *spec.skills) if p.id not in omit)
        mounted = skill_sources(records, scope, self._account, pins)
        if mounted:
            if isinstance(environment, str):
                refuse("self_hosted_skills")  # the eval pod brings the agent's skills
            configuration = object_value(environment)
            sources = configuration.get("sources", [])
            if not isinstance(sources, list):
                raise ValueError("expected inline environment sources")
            validate_targets([*sources, *mounted])
            configuration["sources"] = [*sources, *mounted]
            environment = configuration
        request["environment"] = environment
        return request

    def _ref(self, scope: Scope, id_: str, kind: str) -> ResourceRef:
        return ResourceRef(
            id=id_,
            kind=kind,
            provider="gemini",
            account_scope_id=self._account,
            tenant_id=scope.tenant_id,
            account_id=scope.account_id,
        )

    def _check(self, scope: Scope, ref: ResourceRef, kind: str) -> None:
        if (ref.provider, ref.account_scope_id, ref.kind, ref.tenant_id, ref.account_id) != (
            "gemini",
            self._account,
            kind,
            scope.tenant_id,
            scope.account_id,
        ):
            raise ScopeViolation(ref.id, "reference is outside the authorized provider scope")

    def _record(self, records: Records, scope: Scope, ref: ResourceRef) -> SessionRecord:
        self._check(scope, ref, "session")
        record = records.sessions.get(ref.id)
        if record is None or record.owner != owner(scope) or record.session.ref != ref:
            raise ScopeViolation(ref.id, "no owned logical session record")
        if record.session.state == "terminated":
            raise ContinuityLost(record.session.binding.id, ("logical session was archived",))
        if record.pruned:
            raise ContinuityLost(
                record.session.binding.id,
                ("Gemini conversation pruned after it sat idle; explicitly start a new thread.",),
            )
        if record.workspace_expires_at is not None and now() >= record.workspace_expires_at:
            raise ContinuityLost(
                record.session.binding.id,
                ("Gemini workspace expired after seven days; explicitly start a new thread.",),
            )
        return record

    def _creation(self, records: Records, scope: Scope, key: str, digest: str) -> str | None:
        deleted = records.deletions.get((*owner(scope), key))
        if deleted is not None:
            if deleted[0] != scope.principal_id:
                raise ScopeViolation(key, "operation belongs to another principal")
            raise OperationConflict(key)
        prior = records.creations.get((*owner(scope), key))
        if prior is None:
            return None
        if prior[0] != scope.principal_id:
            raise ScopeViolation(key, "operation belongs to another principal")
        if prior[1] != digest:
            raise OperationConflict(key)
        return prior[2]

    async def retrying[T](self, attempt: Callable[[], Awaitable[T]]) -> T:
        """Run `attempt` (which opens its own transaction) again after a transient read."""
        for delay in INTERACTION_READ_RETRY_DELAYS_S:
            try:
                return await attempt()
            except TransientRead:
                pass
            await asyncio.sleep(random.uniform(delay / 2, delay))
        try:
            return await attempt()
        except TransientRead as exc:
            error = exc.error
            raise ProviderError(
                error.category,
                retryable=error.retryable,
                native_code=f"{error.native_code or error.category}_read_retries_exhausted",
            ) from error

    def _bind_mount_echo(self, record: SessionRecord, interaction: str) -> None:
        """Before reading `interaction`, let the transport clear only its own echo."""
        bind = getattr(self._transport, "bind_mount_echo", None)
        digests = record.mount_echo_digests.get(interaction)
        if bind is not None and digests:
            bind(interaction, frozenset(digests))

    async def _get(self, record: SessionRecord, interaction: str) -> Object:
        """Callers run inside `retrying`, so a transient failure leaves the lock first."""
        self._bind_mount_echo(record, interaction)
        try:
            raw = await self._transport.get(interaction)
        except ProviderError as exc:
            if transient_read_failure(exc):
                raise TransientRead(exc) from exc
            if exc.category == "not_found":
                raise HistoryNotFound(
                    record.session.binding.id,
                    ("Gemini history or workspace is unavailable; cannot continue.",),
                ) from None
            raise
        if string(raw["id"]) != interaction:
            raise ProviderError(
                "upstream", retryable=False, native_code="interaction_identity_mismatch"
            )
        self._same_workspace(record, raw)
        environment = raw.get("environment_id")
        if (
            self._held_environment(record) is None
            and environment is not None
            and getattr(self._transport, "dispatch_check", None) is not None
            and admitted_id(environment) is None
        ):
            # New to this session, so it is admitted as a create's would be.
            raise ProviderError("upstream", retryable=False, native_code="malformed_interaction")
        return raw

    def _same_workspace(self, record: SessionRecord, raw: Object) -> None:
        expected = self._held_environment(record)
        actual = raw.get("environment_id")
        if expected is not None and actual is not None and actual != expected:
            raise ContinuityLost(
                record.session.binding.id, ("Gemini replaced the reused workspace.",)
            )

    async def _reconciled(self, scope: Scope, session: ResourceRef) -> SessionRecord:
        """Read the session's open interactions from the provider, holding no lock, and
        apply them; an unchanged poll writes nothing. Open: unfinished, or the current
        one, whose usage the provider may still correct. Older finished ones are skipped."""
        async with self._storage.read(session_keys(session.id)) as snapshot:
            seen = self._record(snapshot, scope, session)
        fetched: list[tuple[str, str, Object]] = []
        for interaction, root in seen.interactions.items():
            observed = seen.observations.get(interaction)
            if observed is None or not observed.final or interaction == seen.current:
                fetched.append((interaction, root, await self._get(seen, interaction)))
        return await self._applied(
            scope, session, seen, lambda record: self._apply_fetched(record, tuple(fetched))
        )

    async def _applied(
        self,
        scope: Scope,
        session: ResourceRef,
        seen: SessionRecord,
        apply: Callable[[SessionRecord], None],
    ) -> SessionRecord:
        """Apply provider reads to a copy of the read snapshot `seen`, and again to the
        locked row only when that changes it. Returns the record as applied."""
        record = copy.deepcopy(seen)
        apply(record)
        if record == seen:
            return record
        async with self._storage.transaction(session_keys(session.id, lock=True)) as records:
            record = self._record(records, scope, session)
            apply(record)
            return record

    def _apply_fetched(
        self, record: SessionRecord, fetched: tuple[tuple[str, str, Object], ...]
    ) -> None:
        """Apply provider reads to the current record, inside the write transaction.

        A read applies only to the interaction it was made for: one removed or
        replaced since (its root changed) is skipped, never written onto another
        turn. The workspace is checked again against the current record, and
        `_observe` ignores a read older than the one already recorded.
        """
        for interaction, root, raw in fetched:
            if record.interactions.get(interaction) != root:
                continue
            self._same_workspace(record, raw)
            self._observe(record, raw, root)

    def _regresses(self, record: SessionRecord, raw: Object, root: str) -> bool:
        """A read no newer than the recorded one that would undo it.

        Provider reads now run outside the records transaction, so an older read can
        commit after a fresher one. A seconds-precision `updated` (or the `created`
        fallback) can't order two such reads; their content can: a reading never
        un-finalises, never lowers or un-measures a token count, and never re-opens
        a finished turn.
        """
        interaction = string(raw["id"])
        prior = record.observations.get(interaction)
        if prior is not None:
            fresh = observation_from_interaction(
                raw,
                record.session.ref,
                revision=prior.revision,
                observed_at=now(),
                root_turn=root,
                model=record.interaction_models.get(interaction, record.model),
            )
            if prior.final and not fresh.final:
                return True
            for before, after in (
                (prior.input_tokens, fresh.input_tokens),
                (prior.input_cached_tokens, fresh.input_cached_tokens),
                (prior.output_tokens, fresh.output_tokens),
                (prior.output_reasoning_tokens, fresh.output_reasoning_tokens),
            ):
                if before is not None and (after is None or after < before):
                    return True
        return (
            interaction == record.current
            and record.session.state == "idle"
            and string(raw["status"]) not in OUTCOMES
        )

    def _observe(self, record: SessionRecord, raw: Object, root: str) -> None:
        try:
            interaction = string(raw["id"])
            # Provider chronology is independent of meter changes and survives
            # restart. Parse offsets rather than ordering timestamp strings.
            stamp = provider_time(raw)
            if stamp is not None:
                watermark = record.native_updated.get(interaction)
                if watermark is not None and stamp.microsecond == 0:
                    # The create reply can carry microseconds (23:07:10.142775)
                    # while every later read says 23:07:10. Ordered exactly, each
                    # read looks older, is discarded, and the session stays
                    # running forever. Compare a whole-second read in whole seconds.
                    watermark = watermark.replace(microsecond=0)
                if watermark is not None and stamp < watermark:
                    return
                if (
                    watermark is not None
                    and stamp == watermark
                    and self._regresses(record, raw, root)
                ):
                    return
                record.native_updated[interaction] = stamp
            elif self._regresses(record, raw, root):
                return
            env = raw.get("environment_id")
            if env is not None:
                record.environment_id = string(env)
            # Only execution proves activity, not merely fetching old records.
            if stamp is not None and record.environment_id is not None:
                expiry = stamp + timedelta(days=7)
                record.workspace_expires_at = max(record.workspace_expires_at or expiry, expiry)
            prior = record.observations.get(interaction)
            observation = observation_from_interaction(
                raw,
                record.session.ref,
                revision=1 if prior is None else prior.revision,
                observed_at=now(),
                root_turn=root,
                model=record.interaction_models.get(interaction, record.model),
            )
            # A meter change, or the interaction ending, is a new revision: the
            # terminal reading must reach the host even when its meter is unchanged.
            changed = prior is None or (prior.native_meter, prior.final) != (
                observation.native_meter,
                observation.final,
            )
            if prior is not None and changed:
                observation = observation.model_copy(update={"revision": prior.revision + 1})
            if changed:
                record.observations[interaction] = observation
                record.observation_history[(interaction, observation.revision)] = observation
                usage_event = event(
                    record.session.ref,
                    interaction,
                    root,
                    "usage.observed",
                    {
                        "observation_id": observation.id,
                        "revision": observation.revision,
                    },
                    identity=f"usage:{observation.revision}",
                    now=now(),
                )
                self._append(record, (usage_event,))
            normalized = saved_events(
                raw,
                record.session.ref,
                root=root,
                now=now(),
                server_names=record.mcp_server_names,
            )
            # A requires_action interaction and its result continuation share
            # one root. Only a terminal root snapshot completes it.
            self._append(record, normalized)
            state = string(raw["status"])
            if interaction == record.current:
                next_state = (
                    "idle"
                    if state in OUTCOMES
                    else ("requires_action" if state == "requires_action" else "running")
                )
                refs = dict(record.session.binding.native_refs)
                refs["interaction"] = interaction
                if record.environment_id is not None:
                    refs["environment"] = record.environment_id
                binding = record.session.binding.model_copy(update={"native_refs": refs})
                record.session = record.session.model_copy(
                    update={
                        "binding": binding,
                        "state": next_state,
                        "active_root_turn": None if state in OUTCOMES else root,
                        "required_actions": actions(raw),
                        "continuity": record.session.continuity.model_copy(
                            update={
                                "workspace_expires_at": record.workspace_expires_at,
                            }
                        ),
                    }
                )
        except (KeyError, ValueError, TypeError):
            raise ProviderError(
                "upstream", retryable=False, native_code="malformed_interaction"
            ) from None

    def _append(self, record: SessionRecord, incoming: Sequence[Event]) -> None:
        for item in incoming:
            # One terminal outcome per root, even across continuation interactions.
            if item.type == "session.turn_ended" and any(
                e.type == "session.turn_ended" and e.turn_id == item.turn_id
                for e in record.events.values()
            ):
                continue
            if item.id not in record.events:
                record.events[item.id] = item.model_copy(update={"sequence": len(record.events)})


class GeminiAgents(Base):
    async def create(self, scope: Scope, spec: AgentSpec, *, key: str) -> Agent:
        compile_agent(spec, authenticated_mcp=self._mcp_secrets is not None)
        digest = request_digest(
            {
                "kind": "agent",
                "account_scope_id": self._account,
                "spec": spec.model_dump(mode="json"),
            }
        )
        keys = Keys(lock=(ACCOUNT,), read=skill_keys(spec.skills), create=("agent",))
        async with self._storage.transaction(keys) as records:
            skill_sources(records, scope, self._account, spec.skills)
            id_ = self._creation(records, scope, key, digest)
            if id_ is None:
                id_ = str(uuid4())
                record = Agent(
                    ref=self._ref(scope, id_, "agent"),
                    revision=Revision(local=1),
                    spec=spec,
                    created_at=now(),
                )
                records.agents[id_] = record
                records.creations[(*owner(scope), key)] = scope.principal_id, digest, id_
                return record
        async with self._storage.read(Keys(read=(("agent", id_),))) as records:
            return records.agents[id_]

    async def retrieve(self, scope: Scope, ref: ResourceRef) -> Agent:
        self._check(scope, ref, "agent")
        async with self._storage.read(Keys(read=(("agent", ref.id),))) as records:
            result = records.agents.get(ref.id)
            if result is None or result.ref != ref:
                raise ScopeViolation(ref.id, "no owned inline agent configuration")
            return result

    async def list(self, scope: Scope, *, filters: AgentFilter, page: PageRequest) -> Page[Agent]:
        async with self._storage.read(Keys(scan=("agent",))) as records:
            return page_values(
                [
                    a
                    for a in records.agents.values()
                    if (a.ref.tenant_id, a.ref.account_id) == owner(scope)
                    and a.ref.account_scope_id == self._account
                    and (filters.name is None or a.spec.name == filters.name)
                    and (filters.include_archived or a.lifecycle == "active")
                    and (filters.created_after is None or a.created_at > filters.created_after)
                ],
                page,
            )

    async def update(
        self, scope: Scope, ref: ResourceRef, patch: AgentPatch, *, expected: Revision, key: str
    ) -> Agent:
        self._check(scope, ref, "agent")
        refuse("agent_update")

    async def archive(self, scope: Scope, ref: ResourceRef, *, key: str) -> Operation:
        self._check(scope, ref, "agent")
        refuse("agent_archive")

    async def delete(self, scope: Scope, ref: ResourceRef, *, key: str) -> DeletionReceipt:
        self._check(scope, ref, "agent")
        refuse("agent_delete")


BUILTIN_TOOLS: Final = ("code_execution", "google_search", "url_context")
"""Gemini's own tools an agent may name; the rest are functions and MCP servers."""


def _tool_type(tool: JsonValue) -> JsonValue:
    return tool.get("type") if isinstance(tool, dict) else None


def _is_text(value: JsonValue) -> bool:
    return isinstance(value, str)


def _is_count(value: JsonValue) -> bool:
    return type(value) is int


def _is_on(value: JsonValue) -> bool:
    return value is True


type Shapes = Mapping[str, Callable[[JsonValue], bool]]
"""The fields of an object, each with the shape it has."""

AGENT_CONFIG_FIELDS: Final[Shapes] = {"type": _is_text, "model": _is_text}
"""What `compile_agent` writes into `agent_config`."""
GENERATION_FIELDS: Final[Shapes] = {"max_output_tokens": _is_count, "thinking_level": _is_text}
"""What it writes into `generation_config`, for a capped model request."""
INPUT_FIELDS: Final[Mapping[str, Shapes]] = {
    "text": {"type": _is_text, "text": _is_text},
    "image": {"type": _is_text, "data": _is_text, "mime_type": _is_text},
    "video": {"type": _is_text, "data": _is_text, "mime_type": _is_text},
    "function_result": {
        "type": _is_text,
        "name": _is_text,
        "call_id": _is_text,
        "result": _is_text,
        "is_error": _is_on,
    },
}
"""What a send writes into each kind of input block (`_message_content` and a tool's result)."""
OPTIONAL_FIELDS: Final = frozenset({"thinking_level", "is_error"})
"""The ones of these objects that are left out where they say nothing."""


def _is_object(value: JsonValue, fields: Shapes) -> bool:
    """An object with all of these fields that are not optional, and with no other."""
    return (
        isinstance(value, dict)
        and fields.keys() - OPTIONAL_FIELDS <= value.keys() <= fields.keys()
        and all(fields[name](field) for name, field in value.items())
    )


def _is_input(value: JsonValue) -> bool:
    return isinstance(value, list) and all(
        isinstance(block, dict)
        and isinstance(kind := block.get("type"), str)
        and kind in INPUT_FIELDS
        and _is_object(block, INPUT_FIELDS[kind])
        for block in value
    )


REQUEST_FIELDS: Final[Shapes] = {
    "agent": _is_text,
    "model": _is_text,
    "agent_config": lambda value: _is_object(value, AGENT_CONFIG_FIELDS),
    "generation_config": lambda value: _is_object(value, GENERATION_FIELDS),
    "system_instruction": _is_text,
    "input": _is_input,
    "previous_interaction_id": _is_text,
    "background": _is_on,
    "store": _is_on,
    # The check compares these two itself. An environment goes by its id once it is made.
    "tools": lambda value: isinstance(value, list),
    "environment": lambda value: isinstance(value, str | dict),
}
"""Every field this driver writes at the top of a request, each with the shape it writes."""


def require_compiled_fields(request: Mapping[str, JsonValue]) -> None:
    """Refuse a request with a field, or a shape of one, that this driver does not write.

    For a checked request only, as its check would refuse it: a check compares what it knows
    of, and the provider may give a meaning to anything else."""
    if all(
        name in REQUEST_FIELDS and REQUEST_FIELDS[name](value) for name, value in request.items()
    ):
        return
    facts = dispatch_facts.get()
    raise ContainmentRefused(
        "interaction" if facts is None else facts.session_id, "a field the driver does not write"
    )


def compile_agent(
    spec: AgentSpec,
    *,
    authenticated_mcp: bool = False,
    max_output_tokens: int | None = None,
    thinking_level: str | None = None,
) -> Object:
    if spec.model.provider != "gemini" or not spec.model.id or spec.model.options:
        refuse("model")
    if spec.extensions:
        refuse("agent_extensions")
    if max_output_tokens is not None:
        if spec.tools or spec.skills or spec.mcp_servers:
            refuse("model_interaction_resources")
        generation: Object = {"max_output_tokens": max_output_tokens}
        if thinking_level is not None:
            generation["thinking_level"] = thinking_level
        result: Object = {"model": spec.model.id, "generation_config": generation, "tools": []}
        if spec.system is not None:
            result["system_instruction"] = spec.system
        model_request(result)
        return result
    if thinking_level is not None:
        # The API rejects it ("Unknown parameter 'thinking_level' at 'agent_config'",
        # measured 2026-11-15); generation_config is refused beside `agent`.
        refuse("agent_thinking_level")
    # A run of a named agent may override its model here and nothing else: a token limit gives
    # HTTP 400 there and is taken on the base agent (probe: named agent limits, 1 Jan).
    config: Object = {"type": "antigravity", "model": spec.model.id}
    result = {
        "agent": BASE_AGENT,
        "agent_config": config,
        # Omission would enable provider defaults, including billable web tools.
        "tools": [],  # filled below; never sent empty
    }
    if spec.system is not None:
        result["system_instruction"] = spec.system
    if spec.tools is not None or spec.mcp_servers is not None:
        tools: list[JsonValue] = []
        for tool in eval_tools(spec) or ():
            if tool.permission != "auto":
                refuse("tool_confirmation")
            if tool.kind == "builtin" and tool.name in BUILTIN_TOOLS:
                tools.append({"type": tool.name})
            elif tool.kind == "mcp_toolset" and any(
                connection.name == tool.name for connection in spec.mcp_servers or ()
            ):
                # The neutral toolset selects its declared server. compile_mcp
                # emits the native tool once and applies auth/policy validation.
                continue
            elif tool.kind == "custom":
                if tool.name == NO_TOOLS_FUNCTION:
                    # Reserved: the host answers a call to it as "no tools here".
                    refuse("reserved_tool_name")
                tools.append(
                    {
                        "type": "function",
                        "name": tool.name,
                        "description": tool.description or "",
                        "parameters": dict(tool.input_schema or {}),
                    }
                )
            else:
                refuse("tool")
        tools.extend(compile_mcp(spec.mcp_servers or (), enabled=authenticated_mcp))
        result["tools"] = tools
    if not result["tools"]:
        # An agent's tool list is an allowlist, but an EMPTY one means Gemini's
        # defaults (code_execution, google_search, url_context; measured
        # 2026-10-23). With no tool of its own the agent allows only the inert
        # sentinel, so no built-in (billable search among them) ever runs.
        result["tools"] = [copy.deepcopy(NO_TOOLS_TOOL)]
    return result


class GeminiEnvironments(Base):
    async def create(self, scope: Scope, spec: EnvironmentSpec, *, key: str) -> Environment:
        digest = request_digest(
            {
                "kind": "environment",
                "account_scope_id": self._account,
                "spec": spec.model_dump(mode="json"),
            }
        )
        files: tuple[RowKey, ...] = tuple(
            ("artifact", s.artifact.id) for s in spec.sources or () if s.artifact
        )
        keys = Keys(lock=(ACCOUNT,), read=files, create=("environment",))
        if spec.execution == "self_hosted":
            return await self._self_hosted(scope, spec, key, digest, keys)
        async with self._storage.transaction(keys) as records:
            compile_environment(
                spec, files=inline_files(records, scope, self._account, spec.sources)
            )
            id_ = self._creation(records, scope, key, digest)
            if id_ is None:
                id_ = str(uuid4())
                result = Environment(
                    ref=self._ref(scope, id_, "environment"),
                    revision=Revision(local=1),
                    spec=spec,
                    created_at=now(),
                )
                records.environments[id_] = result
                records.creations[(*owner(scope), key)] = scope.principal_id, digest, id_
                return result
        async with self._storage.read(Keys(read=(("environment", id_),))) as records:
            return records.environments[id_]

    async def _self_hosted(
        self, scope: Scope, spec: EnvironmentSpec, key: str, digest: str, keys: Keys
    ) -> Environment:
        """Made by the provider; its worker key is returned once and never stored."""
        bare = EnvironmentSpec(name=spec.name, execution="self_hosted", purpose=spec.purpose)
        if not self_hosted_allowed(spec) or spec != bare:
            refuse("self_hosted_environment")
        if not isinstance(self._transport, SelfHostedTransport):
            refuse("self_hosted_environment")
        # The provider call holds the account lock, so a retried key never makes a second one.
        async with self._storage.transaction(keys) as records:
            prior = self._creation(records, scope, key, digest)
            if prior is None:
                provider_id, worker_key = await self._transport.create_self_hosted_environment()
                native = {"id": provider_id, "environment_key": worker_key}
                id_ = str(uuid4())
                result = Environment(
                    ref=self._ref(scope, id_, "environment"),
                    revision=Revision(local=1),
                    spec=spec,
                    created_at=now(),
                    native={"id": provider_id},
                )
                records.environments[id_] = result
                records.creations[(*owner(scope), key)] = scope.principal_id, digest, id_
                return result.model_copy(update={"native": native})
        async with self._storage.read(Keys(read=(("environment", prior),))) as records:
            return records.environments[prior]

    async def retrieve(self, scope: Scope, ref: ResourceRef) -> Environment:
        self._check(scope, ref, "environment")
        async with self._storage.read(Keys(read=(("environment", ref.id),))) as records:
            result = records.environments.get(ref.id)
            if result is None or result.ref != ref:
                raise ScopeViolation(ref.id, "no owned inline environment configuration")
            return result

    async def list(
        self, scope: Scope, *, filters: EnvironmentFilter, page: PageRequest
    ) -> Page[Environment]:
        async with self._storage.read(Keys(scan=("environment",))) as records:
            return page_values(
                [
                    e
                    for e in records.environments.values()
                    if (e.ref.tenant_id, e.ref.account_id) == owner(scope)
                    and e.ref.account_scope_id == self._account
                    and (filters.name is None or e.spec.name == filters.name)
                ],
                page,
            )

    async def update(
        self,
        scope: Scope,
        ref: ResourceRef,
        patch: EnvironmentPatch,
        *,
        expected: Revision,
        key: str,
    ) -> Environment:
        self._check(scope, ref, "environment")
        refuse("environment_update")

    async def archive(self, scope: Scope, ref: ResourceRef, *, key: str) -> Operation:
        self._check(scope, ref, "environment")
        refuse("environment_archive")

    async def delete(self, scope: Scope, ref: ResourceRef, *, key: str) -> DeletionReceipt:
        self._check(scope, ref, "environment")
        refuse("environment_delete")


def self_hosted_id(environment: Environment) -> str:
    """The provider's id of a self-hosted environment, which interactions name it by."""
    return string(object_value(environment.native)["id"])


def compile_environment(
    spec: EnvironmentSpec, *, files: dict[str, str] | None = None, model_only: bool = False
) -> Object:
    if model_only:
        if spec != EnvironmentSpec(name=spec.name, execution="none"):
            refuse("model_interaction_resources")
        return {}
    if spec.execution != "hosted" or spec.native_config:
        refuse("environment_configuration")
    network = network_effect(spec.network)
    packages = {k: v for k, v in (spec.packages or {}).items() if v}
    # The install hook fetches from the package registries, so it needs open egress.
    if packages and (network.mode != "unrestricted" or set(packages) - set(PACKAGE_MANAGERS)):
        refuse("environment_packages")
    sources: list[JsonValue] = []
    for source in spec.sources or ():
        target = target_path(source.target_path)
        if source.kind == "file" and source.artifact is not None and files is not None:
            sources.append(
                {"type": "inline", "target": target, "content": files[source.artifact.id]}
            )
            continue
        if source.kind != "repository" or source.credential_ref or source.artifact or source.ref:
            refuse("workspace_source")
        obj: Object = {
            "type": "repository",
            "source": source.repository_url,
            "target": target,
        }
        sources.append(obj)
    sources.extend(package_sources(packages))
    validate_targets(sources)
    result: Object = {"type": "remote", "sources": sources}
    # Omitting the network allows all egress (Environments API reference).
    if network.mode == "none":
        result["network"] = "disabled"
    elif network.mode == "limited":
        result["network"] = {"allowlist": [{"domain": host} for host in network.allowed_hosts]}
    return result


#: Every key a `gemini.session` extension may have.
SESSION_KEYS = ("thread", "binding_id", WITHHOLD_BUILTINS, CONTAINED_TOOLS)


class GeminiSessions(Base):
    async def create(
        self, scope: Scope, spec: SessionSpec, *, key: str, initial: UserMessage | None = None
    ) -> Session:
        self._check(scope, spec.agent, "agent")
        if spec.resources or spec.state_mode != "continue" or initial is not None:
            refuse("session_resources", "initial_input_or_fresh_state")
        ext = spec.extensions.get(SESSION_NAMESPACE)
        if set(spec.extensions) != {SESSION_NAMESPACE} or ext is None:
            refuse("gemini.session")
        if ext.version != 1:
            raise ExtensionVersionError("gemini.session", ext.version, (1,))
        if (
            not {"thread", "binding_id"} <= set(ext.value) <= set(SESSION_KEYS)
            or ext.value.get(WITHHOLD_BUILTINS, True) is not True
        ):
            raise ValueError(
                f"gemini.session accepts {', '.join(SESSION_KEYS[:-1])} and {SESSION_KEYS[-1]}"
            )
        self._require_check(spec)
        thread = ThreadRef.model_validate(ext.value["thread"])
        if thread.channel.tenant_id != scope.tenant_id:
            raise ScopeViolation(thread.thread_id, "thread is outside tenant scope")
        digest = request_digest(
            {
                "kind": "session",
                "account_scope_id": self._account,
                "spec": spec.model_dump(mode="json"),
            }
        )
        refs = await self._session_refs(spec)
        keys = Keys(lock=(ACCOUNT,), read=refs, create=("session",))
        async with self._storage.transaction(keys) as records:
            id_ = self._creation(records, scope, key, digest)
            replay = id_ is not None
            if id_ is None:
                id_ = self._new_session(
                    records, scope, spec, key, digest, thread, string(ext.value["binding_id"]), refs
                )
                check: DispatchCheck | None = getattr(self._transport, "dispatch_check", None)
                if check is not None:
                    await check.session(id_)
        if replay:
            async with self._storage.read(session_keys(id_)) as records:
                prior = self._record(records, scope, self._ref(scope, id_, "session"))
                if not prior.uploading and not self._needs_environment(prior):
                    # The mark says the session is new, so a host tells what it left out
                    # once: a replay of the create is not new.
                    native = prior.session.native
                    kept = (
                        {k: v for k, v in native.items() if k != SESSION_CREATED}
                        if isinstance(native, dict)
                        else native
                    )
                    return prior.session.model_copy(update={"native": kept})
        # Past the transaction: an upload never holds the account's records.
        return await self._prepare(scope, self._ref(scope, id_, "session"))

    async def _session_refs(self, spec: SessionSpec) -> tuple[RowKey, ...]:
        """The rows a new session reads, from its agent and environment read first."""
        env = spec.environment
        named: list[RowKey] = [("agent", spec.agent.id)]
        if env is not None:
            named.append(("environment", env.id))
        async with self._storage.read(Keys(read=tuple(named))) as records:
            agent = records.agents.get(spec.agent.id)
            environment = records.environments.get(env.id) if env else None
        return session_refs(agent, environment, spec) if agent else tuple(named)

    def _new_session(
        self,
        records: Records,
        scope: Scope,
        spec: SessionSpec,
        key: str,
        digest: str,
        thread: ThreadRef,
        binding_id: str,
        refs: tuple[RowKey, ...],
    ) -> str:
        agent = records.agents.get(spec.agent.id)
        if agent is None or agent.ref != spec.agent:
            raise ScopeViolation(spec.agent.id, "no owned inline agent")
        if agent.revision != spec.agent_revision:
            raise ProviderError("conflict", retryable=False)
        request = self._mcp_request(records, scope, spec)
        id_ = str(uuid4())
        session = Session(
            ref=self._ref(scope, id_, "session"),
            binding=ProviderBinding(
                id=binding_id,
                thread=thread,
                provider="gemini",
                profile=PROFILE.profile_id,
                native_refs={"session": id_, "agent": spec.agent.id},
                generation=1,
                config_revision=spec.config_revision,
            ),
            continuity=Continuity(
                conversation="interaction_chain",
                workspace="native_reuse" if self._max_output_tokens is None else "none",
                processes="unknown" if self._max_output_tokens is None else "none",
                retention_known=True,
            ),
            requested_revision=spec.agent_revision,
            effective_revision=spec.agent_revision,
            state="idle",
            native={SESSION_CREATED: True},
        )
        pins = (*(agent.spec.skills or ()), *spec.skills)
        records.sessions[id_] = SessionRecord(
            owner(scope),
            session,
            spec,
            agent.spec.model,
            request,
            mcp_server_names=server_names(agent.spec.mcp_servers or ()),
            uploading=tuple(p.id for p in uploaded_pins(records, scope, self._account, pins)),
            refs=refs,
        )
        records.creations[(*owner(scope), key)] = scope.principal_id, digest, id_
        return id_

    async def _facts_now(
        self, scope: Scope, ref: ResourceRef, seen: DispatchFacts
    ) -> DispatchFacts | None:
        """`seen` read again under the lock, for a check, after a wait that let another
        create or turn in. None: the session has moved to another environment."""
        if getattr(self._transport, "dispatch_check", None) is None:
            return seen
        async with self._storage.transaction(session_keys(ref.id, lock=True)) as records:
            fresh = self._dispatch_facts(self._record(records, scope, ref), seen.pin)
        return fresh if fresh.environment_id == seen.environment_id else None

    async def _prepare(self, scope: Scope, ref: ResourceRef) -> Session:
        """Make the environment and upload each large skill into it before any turn.

        The id is saved before the uploads, so a retried create resumes. A skill that
        will not upload is left out, and leaving one out drops the saved environment:
        its inline SKILL.md would name missing files. Two creates of one key may run
        this at once, so every write back acts only on the environment it worked in.
        """
        environments = (
            self._transport if isinstance(self._transport, EnvironmentTransport) else None
        )
        replaced = 0
        while True:
            stale: str | None = None
            pending: tuple[SkillRef, ...] = ()
            manifests: dict[str, UploadedBundle] = {}
            environment_id: str | None = None
            async with self._storage.transaction(
                session_keys(ref.id, lock=True, refs=True)
            ) as records:
                record = self._record(records, scope, ref)
                self._require_check(record.spec)
                needs_environment = self._needs_environment(record)
                if not record.uploading and not needs_environment:
                    return record.session
                config = self._environment_config(record)
                facts = self._dispatch_facts(record)
                if environments is None or (
                    record.uploading and (self._skill_files is None or replaced > 2)
                ):
                    plain = False
                else:
                    plain = self._plain_sources(config) and self._valid_network(config)
                if not plain:
                    if needs_environment and not record.uploading:
                        refuse("session_resources")
                    stale = self._leave_out(records, scope, record, record.uploading)
                else:
                    agent = records.agents[record.spec.agent.id]
                    ids = set(record.uploading)
                    pending = tuple(
                        p for p in (*(agent.spec.skills or ()), *record.spec.skills) if p.id in ids
                    )
                    manifests = {
                        p.id: owned_skill(records, scope, self._account, p.id).uploads[
                            str(p.version)
                        ]
                        for p in pending
                    }
                    environment_id = record.environment_id
                upload_facts = {p.id: self._dispatch_facts(record, p) for p in pending}
            if not plain:
                await self._discard(environments, stale)
                continue
            assert environments is not None, "checked above"
            # Every file is read and packed before the environment exists: a skill the
            # host can't supply is left out up front, not by replacing an environment.
            archives = {p.id: await self._archive(scope, p, manifests[p.id]) for p in pending}
            if unusable := tuple(i for i, archive in archives.items() if archive is None):
                async with self._storage.transaction(
                    session_keys(ref.id, lock=True, refs=True)
                ) as records:
                    record = self._record(records, scope, ref)
                    stale = self._leave_out(
                        records, scope, record, [i for i in unusable if i in record.uploading]
                    )
                await self._discard(environments, stale)
                continue
            if environment_id is None:
                if pending:
                    current = await self._facts_now(scope, ref, facts)
                    if current is None:
                        continue  # another create made it while the files were read
                    facts = current
                try:
                    with dispatching(facts) as completion:
                        made = await environments.create_environment(config)
                except ProviderError as error:
                    if (
                        error.retryable
                        or self._maybe_made(error)
                        or (needs_environment and not pending)
                    ):
                        raise
                    log.warning("gemini_environment_create_refused category=%s", error.category)
                    async with self._storage.transaction(
                        session_keys(ref.id, lock=True, refs=True)
                    ) as records:
                        record = self._record(records, scope, ref)
                        stale = self._leave_out(records, scope, record, record.uploading)
                    await self._discard(environments, stale)
                    continue
                async with self._storage.transaction(
                    session_keys(ref.id, lock=True, refs=True)
                ) as records:
                    record = self._record(records, scope, ref)
                    # Only into a record still waiting for an environment of this very
                    # configuration: another create's, or a skill since left out, wins.
                    saved = (
                        record.environment_id is None
                        and (bool(record.uploading) or self._needs_environment(record))
                        and self._environment_config(record) == config
                    )
                    if saved:
                        record.environment_id = made
                        record.workspace_expires_at = now() + timedelta(days=7)
                        upload_facts = {p.id: self._dispatch_facts(record, p) for p in pending}
                if not saved:
                    await self._discard(environments, made)
                    completion.finish()
                    continue
                completion.finish()
                environment_id = made
            if not pending:
                continue  # The environment id has been saved. There is no upload to settle.
            try:
                failed: list[str] | None = [
                    p.id
                    for p in pending
                    if not await self._upload(
                        scope, ref, upload_facts[p.id], archives[p.id], manifests[p.id]
                    )
                ]
            except ProviderError as error:
                if error.category != "not_found":
                    raise
                failed = None  # the environment is gone: make it again, with every skill
            stale = None
            async with self._storage.transaction(
                session_keys(ref.id, lock=True, refs=True)
            ) as records:
                record = self._record(records, scope, ref)
                if record.environment_id != environment_id or not record.uploading:
                    continue  # another create moved the record on; start from what it holds
                if failed == []:
                    record.uploading = ()
                    record.session = record.session.model_copy(
                        update={
                            "native": {
                                "skills_left_out": list(record.left_out),
                                SESSION_CREATED: True,
                            }
                        }
                    )
                    return record.session
                if failed:
                    stale = self._leave_out(records, scope, record, failed)
                else:
                    record.environment_id = record.workspace_expires_at = None
            replaced += 1
            await self._discard(environments, stale)

    def _maybe_made(self, error: ProviderError) -> bool:
        """A checked create whose reply can't be used is not a refused configuration."""
        return error.native_code == UNSAFE_IDENTITY or (
            error.native_code == "malformed_environment"
            and getattr(self._transport, "dispatch_check", None) is not None
        )

    @staticmethod
    def _environment_config(record: SessionRecord) -> Object:
        return {k: v for k, v in object_value(record.request["environment"]).items() if k != "type"}

    @staticmethod
    def _plain_sources(config: Object) -> bool:
        """Whether every source is one the pre-created environment can carry."""
        sources = config.get("sources")
        return all(
            not isinstance(source, dict) or source.get("type") in ("inline", "repository")
            for source in (sources if isinstance(sources, list) else ())
        )

    @staticmethod
    def _valid_network(config: Object) -> bool:
        try:
            validate_network({"environment": config})
        except ValueError:
            return False
        return True

    @staticmethod
    async def _discard(
        environments: EnvironmentTransport | None, environment_id: str | None
    ) -> None:
        """Delete an environment nobody keeps; a failure only leaves it to expire."""
        if environments is None or environment_id is None:
            return
        try:
            await environments.delete_environment(environment_id)
        except ProviderError as error:
            if error.category != "not_found":
                log.warning("gemini_environment_delete_failed category=%s", error.category)

    def _leave_out(
        self, records: Records, scope: Scope, record: SessionRecord, ids: Sequence[str]
    ) -> str | None:
        """Go without these skills; returns the environment dropped, which the caller deletes.

        The saved environment mounts their SKILL.md, so it can't stay.
        """
        if not ids:
            return None
        stale = record.environment_id
        record.environment_id = record.workspace_expires_at = None
        record.left_out = tuple(dict.fromkeys((*record.left_out, *ids)))
        record.uploading = tuple(i for i in record.uploading if i not in record.left_out)
        record.request = self._mcp_request(records, scope, record.spec, omit=record.left_out)
        if not record.uploading:
            record.session = record.session.model_copy(
                update={"native": {"skills_left_out": list(record.left_out), SESSION_CREATED: True}}
            )
        return stale

    async def _archive(self, scope: Scope, pin: SkillRef, uploaded: UploadedBundle) -> bytes | None:
        """One skill's files packed and checked against its manifest; None: unusable."""
        assert self._skill_files is not None, "checked by _prepare"
        try:
            return skill_archive(uploaded, await self._skill_files(scope, pin))
        except ProviderError as error:
            if error.retryable:
                raise
            log.warning("gemini_skill_files_unread category=%s", error.category)
            return None

    async def _upload(
        self,
        scope: Scope,
        ref: ResourceRef,
        facts: DispatchFacts,
        archive: bytes | None,
        uploaded: UploadedBundle,
    ) -> bool:
        """Place one skill's files in its own environment, then check their sizes."""
        assert isinstance(self._transport, EnvironmentTransport), "checked by _prepare"
        assert archive is not None, "checked by _prepare"
        environment_id, pin = facts.environment_id, facts.pin
        assert environment_id is not None and pin is not None, "captured for the skill upload"
        path = f"{UPLOAD_ROOT}/{pin.id}"
        expected = {file: size for file, size, _ in uploaded.files}
        for delay in (*UPLOAD_RETRY_DELAYS_S, None):
            try:
                # The environment was made for this session, so a conflict is only ever
                # an earlier try of ours: replace it.
                current = await self._facts_now(scope, ref, facts)
                if current is None:
                    raise ProviderError("not_found", retryable=False)
                with dispatching(current):
                    await self._transport.upload_archive(
                        environment_id, path, archive, overwrite=True
                    )
                listed = (await self._transport.list_files(environment_id, path)).sizes
                if all(listed.get(file) == size for file, size in expected.items()):
                    return True
            except ProviderError as error:
                if error.category == "not_found":
                    raise
                if not error.retryable:
                    log.warning("gemini_skill_upload_refused category=%s", error.category)
                    return False
            if delay is not None:
                await asyncio.sleep(random.uniform(delay / 2, delay))
        return False

    async def place_file(
        self, scope: Scope, ref: ResourceRef, path: str, content: bytes | None
    ) -> bool:
        """Put a private file at this workspace path before the next send; False: not there.

        Never in the environment config, which interactions echo and the record keeps;
        only its hash is recorded, so an unchanged file is not sent again. A first
        turn's environment is made here, as `_prepare` makes one, where its sources
        allow. `None` empties a file placed before. Snapshots never offer it as an output.
        """
        environments = (
            self._transport if isinstance(self._transport, EnvironmentTransport) else None
        )
        if environments is None or self._max_output_tokens is not None:
            return False
        path = relative_path(path)
        directory, name = posixpath.split(path)
        async with self._storage.transaction(session_keys(ref.id, lock=True)) as records:
            record = self._record(records, scope, ref)
            self._require_check(record.spec)
            if isinstance(record.request["environment"], str):
                return False  # a self-hosted environment is the worker's, not a workspace
            environment_id, placed = record.environment_id, record.placed.get(path)
            config, fresh = self._environment_config(record), record.current is None
            facts = self._dispatch_facts(record)
        if content is None and (placed is None or environment_id is None):
            return False
        mark = f"{environment_id}:{hashlib.sha256(content or b'').hexdigest()}"
        if placed == mark:
            return content is not None
        if environment_id is None:
            if not fresh or not (self._plain_sources(config) and self._valid_network(config)):
                return False
            try:
                with dispatching(facts) as completion:
                    made = await environments.create_environment(config)
            except ProviderError as error:
                if error.retryable or self._maybe_made(error):
                    raise
                log.warning("gemini_environment_create_refused category=%s", error.category)
                return False
            async with self._storage.transaction(session_keys(ref.id, lock=True)) as records:
                record = self._record(records, scope, ref)
                saved = (
                    record.environment_id is None
                    and record.current is None
                    and self._environment_config(record) == config
                )
                if saved:
                    record.environment_id = made
                    record.workspace_expires_at = now() + timedelta(days=7)
                environment_id = record.environment_id
            if not saved:
                await self._discard(environments, made)
            completion.finish()
            if environment_id is None:
                return False
            return await self.place_file(scope, ref, path, content)
        archive = file_archive({name: content or b""}, mode=0o600)
        if placed is None:
            # Before the upload: a listing that ends meanwhile may already see the file.
            async with self._storage.transaction(session_keys(ref.id, lock=True)) as records:
                record = self._record(records, scope, ref)
                if record.environment_id != environment_id:
                    return False
                record.placed.setdefault(path, "")
                facts = self._dispatch_facts(record)
        with dispatching(facts):
            await environments.upload_archive(environment_id, directory, archive, overwrite=True)
        async with self._storage.transaction(session_keys(ref.id, lock=True)) as records:
            record = self._record(records, scope, ref)
            if record.environment_id != environment_id:
                return False
            record.placed[path] = mark
        return content is not None

    async def retrieve(self, scope: Scope, ref: ResourceRef, *, for_reuse: bool = False) -> Session:
        return await self.retrying(lambda: self._retrieve(scope, ref, for_reuse=for_reuse))

    async def _retrieve(self, scope: Scope, ref: ResourceRef, *, for_reuse: bool) -> Session:
        async with self._storage.read(session_keys(ref.id)) as records:
            seen = self._record(records, scope, ref)
        if for_reuse and seen.unknown_delivery:
            refuse("unreconciled_delivery")
        if (current := seen.current) is None:
            return seen.session
        root, raw = seen.interactions[current], await self._get(seen, current)

        def apply(record: SessionRecord) -> None:
            if record.interactions.get(current) == root:
                self._observe(record, raw, root)

        return (await self._applied(scope, ref, seen, apply)).session

    async def list(
        self, scope: Scope, *, filters: SessionFilter, page: PageRequest
    ) -> Page[Session]:
        if filters.created_after is not None or filters.include_archived:
            refuse("session_list_filter")
        if filters.agent is not None:
            self._check(scope, filters.agent, "agent")
        async with self._storage.read(Keys(scan=("session",))) as records:
            return page_values(
                [
                    r.session
                    for r in records.sessions.values()
                    if r.owner == owner(scope)
                    and r.session.state != "terminated"
                    and (filters.agent is None or r.spec.agent == filters.agent)
                ],
                page,
            )

    async def plan_update(self, scope: Scope, ref: ResourceRef, desired: SessionSpec) -> UpdatePlan:
        async with self._storage.read(session_keys(ref.id)) as records:
            record = self._record(records, scope, ref)
            return UpdatePlan(
                session=ref,
                expected_revision=record.session.effective_revision,
                action="reuse" if desired == record.spec else "refuse",
                unmet=() if desired == record.spec else ("session_update",),
            )

    async def apply_update(
        self, scope: Scope, plan: UpdatePlan, *, expected: Revision, key: str
    ) -> UpdateReceipt:
        self._check(scope, plan.session, "session")
        refuse("session_update")

    async def archive(self, scope: Scope, ref: ResourceRef, *, key: str) -> Operation:
        self._check(scope, ref, "session")
        refuse("session_archive")

    async def delete(self, scope: Scope, ref: ResourceRef, *, key: str) -> DeletionReceipt:
        self._check(scope, ref, "session")
        refuse("session_delete")

    async def export(
        self, scope: Scope, ref: ResourceRef, *, requested: ExportRequirements, key: str
    ) -> SessionExport:
        self._check(scope, ref, "session")
        refuse("workspace_export_import")

    async def restore(
        self,
        scope: Scope,
        export: SessionExport,
        target: SessionSpec,
        *,
        accept_losses: frozenset[str],
        key: str,
    ) -> RestoreReceipt:
        self._check(scope, export.source, "session")
        refuse("workspace_export_import")

    async def migrate(
        self, scope: Scope, ref: ResourceRef, target: ConfigRevision, *, expected: int, key: str
    ) -> Session:
        self._check(scope, ref, "session")
        raise MigrationUnsupported(ref.id)


class GeminiEvents(Base):
    def __init__(
        self,
        transport: Transport,
        storage: Storage,
        account_scope_id: str,
        *,
        state_store: StateStore,
        model_for_interaction: Callable[[str], ModelRef | None] | None = None,
        mcp_secrets: MCPSecretResolver | None = None,
        gcs_secrets: GCSSecretResolver | None = None,
        native_agent: Agent | None = None,
        max_output_tokens: int | None = None,
        thinking_level: str | None = None,
    ) -> None:
        super().__init__(
            transport,
            storage,
            account_scope_id,
            mcp_secrets=mcp_secrets,
            gcs_secrets=gcs_secrets,
            native_agent=native_agent,
            max_output_tokens=max_output_tokens,
            thinking_level=thinking_level,
        )
        self._state_store = state_store
        self._model_for_interaction = model_for_interaction

    def _selected_model(self, record: SessionRecord, interaction: str) -> ModelRef | None:
        """Ask the host which model ran; None when it was given no lookup."""
        if self._model_for_interaction is None:
            return None
        selected = record.interaction_models.get(interaction) or self._model_for_interaction(
            interaction
        )
        if selected is None or selected.provider != "gemini":
            raise ProviderError("upstream", retryable=False, native_code="unknown_selected_model")
        return selected

    def _accepting_model(
        self,
        record: SessionRecord,
        interaction: str,
        identities: ReplyIdentities | None,
        read: Object | None = None,
    ) -> tuple[ModelRef | None, Exception | None]:
        """Which model accepted this run, and the host lookup's failure if it had one.

        What `_remember` saved when it was accepted. Else the host's answer; else the model
        the accepted request named, which a recovery no longer has; else the transport's
        memory; else the session's own model, where no attempt can name another; else, on
        the Flash chain, what a recovery's `read` says. Without a check, the saved model or
        the host's answer alone.
        """
        saved = record.interaction_models.get(interaction)
        if saved is not None:
            return saved, None
        model, failed = None, None
        try:
            model = self._selected_model(record, interaction)
        except Exception as error:
            failed = error
        if identities is None:
            return model, failed
        model = model or identities.model
        lookup = getattr(self._transport, "model_for_interaction", None)
        if model is None and lookup is not None:
            model = lookup(interaction)
        if model is None and (self._native_agent is not None or record.model.id in OPT_IN_MODELS):
            model = record.model
        if model is None and read is not None:
            model = stated_model(read)
        return model, failed

    def _acceptance(
        self,
        record: SessionRecord,
        interaction: str,
        root: str,
        identities: ReplyIdentities | None,
        read: Object | None = None,
    ) -> Acceptance:
        """The one way to build an acceptance: every fact is gathered here, checked or not."""
        model, failed = self._accepting_model(record, interaction, identities, read)
        return Acceptance(
            interaction, root, model, self._sent_digests(interaction), identities, failed
        )

    def _recovered(
        self,
        record: SessionRecord,
        interaction: str,
        root: str,
        identities: ReplyIdentities | None,
        read: Object,
    ) -> Acceptance:
        """The acceptance a saved receipt names, once `read` confirmed its run."""
        accepted = self._acceptance(record, interaction, root, identities, read)
        failed = accepted.lookup_error
        if identities is None:
            return accepted
        if accepted.model is None:
            # Never a guess: usage would be priced on the model the session asks for first.
            raise failed or ProviderError(
                "upstream", retryable=False, native_code="unknown_selected_model"
            )
        if failed is not None:
            # Another source answered, so nothing is wrong with the run.
            log.warning("gemini_model_lookup_failed error=%s", type(failed).__name__)
        return replace(accepted, lookup_error=None)

    def _keep(
        self,
        records: Records,
        record: SessionRecord,
        accepted: Acceptance,
        raw: Object | None,
        events: Sequence[InputEvent],
    ) -> Exception | None:
        """Write one acceptance, then observe its reply; None when only its id was usable.

        A checked reply is observed on a copy, so a defect found halfway leaves exactly the
        acceptance. The defect is returned, for the caller to raise once that is saved.
        """
        if accepted.identities is None and accepted.lookup_error is not None:
            raise accepted.lookup_error
        self._accept(record, accepted, events)
        if accepted.identities is None:
            if raw is not None:
                self._observe(record, raw, accepted.root)
            return None
        if accepted.lookup_error is not None or raw is None:
            return accepted.lookup_error
        observed = copy.deepcopy(record)
        try:
            self._observe(observed, raw, accepted.root)
        except Exception as error:
            return error
        records.sessions[record.session.ref.id] = observed
        return None

    def _sent_digests(self, interaction: str) -> tuple[str, ...]:
        """Of the mount and MCP headers sent for it, so a later worker can clear their echo."""
        dispatched = getattr(self._transport, "mount_echo_digests", None)
        return () if dispatched is None else tuple(sorted(dispatched(interaction)))

    @staticmethod
    def _remember(record: SessionRecord, accepted: Acceptance) -> None:
        """The one writer of what only the accepting process knows of a run."""
        if accepted.model is not None:
            record.interaction_models[accepted.interaction] = accepted.model
        if accepted.mount_echo_digests:
            record.mount_echo_digests[accepted.interaction] = list(accepted.mount_echo_digests)

    async def _remember_first(
        self, scope: Scope, session: ResourceRef, accepted: Acceptance
    ) -> None:
        """Save those facts before the receipt, so a recovery that finds it finds them too.

        Not inside it: the operation's result is read as a closed `SendReceipt`, which the
        previous release would refuse with another field. These session fields it knows.
        """
        if accepted.model is None and not accepted.mount_echo_digests:
            return
        try:
            async with self._storage.transaction(
                session_keys(session.id, lock=True), after_dispatch=True
            ) as records:
                self._remember(self._record(records, scope, session), accepted)
        except Exception as error:
            # The receipt matters more: without it the run could never be recovered.
            log.warning("gemini_acceptance_facts_not_saved error=%s", type(error).__name__)

    def _accept(
        self, record: SessionRecord, accepted: Acceptance, events: Sequence[InputEvent]
    ) -> None:
        """The one writer of an acceptance, for `_keep` alone."""
        interaction, root = accepted.interaction, accepted.root
        self._remember(record, accepted)
        record.current, record.root = interaction, root
        record.interactions[interaction] = root
        for index, input_ in enumerate(events):
            if isinstance(input_, UserMessage):
                self._append(
                    record,
                    (
                        event(
                            record.session.ref,
                            interaction,
                            root,
                            "user.message",
                            {
                                "input_id": f"{interaction}:input:{index}",
                                "content": [_recorded(p) for p in input_.content],
                            },
                            identity=f"input:{index}",
                            now=now(),
                        ),
                    ),
                )
        record.unknown_delivery = False
        if accepted.identities is None:
            return
        if record.environment_id is None:
            # Until a reply names it, the next read is compared with what was asked for.
            record.environment_id = accepted.identities.requested_environment
        session = record.session
        refs = {**session.binding.native_refs, "interaction": interaction}
        if record.environment_id is not None:
            refs["environment"] = record.environment_id
        # The run is live until an observation says otherwise, and before the first one:
        # an idle session would take that one for a finished turn reopened.
        record.session = session.model_copy(
            update={
                "binding": session.binding.model_copy(update={"native_refs": refs}),
                "state": "running",
                "active_root_turn": root,
                "required_actions": (),
            }
        )

    async def send(
        self,
        scope: Scope,
        session: ResourceRef,
        events: Sequence[InputEvent],
        *,
        key: str,
        expected_turn: str | None = None,
    ) -> SendReceipt:
        # Every history read precedes begin_operation, so a retried attempt
        # starts from a rolled-back transaction and can never dispatch twice.
        def attempt(key: str, unused: str | None = None) -> Awaitable[SendReceipt]:
            return self.retrying(
                lambda: self._send(
                    scope, session, events, key=key, expected_turn=expected_turn, unused=unused
                )
            )

        # The second create is its own operation, found by this name alone: the first one is
        # settled as not sent.
        second = f"{key}:again"
        try:
            return await attempt(key)
        except _SettledUnsent:
            offered = await self._state_store.get_operation(scope, second)
            if offered is None or offered.operation.status == "pending":
                return SendReceipt(operation_id=key, status="outcome_unknown", input_ids=())
            return await attempt(second)  # begun already, so it only answers, and never creates
        except _NeverBegan as first:
            log.warning("gemini_create_offered_again session_id=%s", session.id)
            unused = first.unused
        try:
            return await attempt(second, unused)
        except _NeverBegan as error:
            raise error.answer from None

    async def _last_used(self, environment_id: str) -> str | None:
        """When a run last used this environment; None when that cannot be read."""
        if not isinstance(self._transport, EnvironmentUse):
            return None
        try:
            return await self._transport.environment_last_used(environment_id)
        except ProviderError:
            return None

    async def _send(
        self,
        scope: Scope,
        session: ResourceRef,
        events: Sequence[InputEvent],
        *,
        key: str,
        expected_turn: str | None,
        unused: str | None = None,
    ) -> SendReceipt:
        """`unused`: the time its environment was last used before an earlier create of this
        input, so that no run between the two goes unseen."""
        self._check(scope, session, "session")
        if not events:
            raise ValueError("empty input")
        digest = request_digest(
            {
                "session": session.model_dump(mode="json"),
                "events": [e.model_dump(mode="json") for e in events],
                "expected_turn": expected_turn,
            }
        )
        restored = DispatchCompletion()
        async with (
            restored.surfacing(),
            self._storage.transaction(session_keys(session.id, lock=True, refs=True)) as records,
        ):
            record = self._record(records, scope, session)
            self._require_check(record.spec)
            if record.uploading or self._needs_environment(record):
                # Its large skills are still uploading: create the session again first.
                raise ProviderError("conflict", retryable=True, native_code="skill_upload_pending")
            expected = self._mcp_request(records, scope, record.spec, omit=record.left_out)
            agent = records.agents[record.spec.agent.id]
            contained = contained_tools(record.spec)
            if record.current is None and record.environment_id is None:
                # Their SKILL.md would mount with none of their files beside it.
                mounted = uploaded_pins(
                    records,
                    scope,
                    self._account,
                    tuple(
                        p
                        for p in (*(agent.spec.skills or ()), *record.spec.skills)
                        if p.id not in record.left_out
                    ),
                )
                if mounted:
                    raise ProviderError(
                        "conflict", retryable=False, native_code="skill_environment_missing"
                    )
            connections = agent.spec.mcp_servers or ()
            try:
                validate_intent(
                    record.request,
                    expected,
                    connections,
                    enabled=self._mcp_secrets is not None,
                    contained=contained,
                )
            except UnsupportedCapability as exc:
                if exc.missing != (LEGACY_SERVER_NAME,):
                    raise
                raise ContinuityLost(
                    record.session.binding.id,
                    (
                        "This Gemini conversation was saved with an MCP server name Gemini "
                        "no longer accepts (mcp_server_name); start a new thread.",
                    ),
                ) from None
            prior = record.sends.get(key)
            if prior is not None:
                if prior[0] != scope.principal_id:
                    raise ScopeViolation(key, "operation belongs to another principal")
                if prior[1] != digest:
                    raise OperationConflict(key)
                if prior[2].status == "outcome_unknown":
                    operation = await self._state_store.get_operation(scope, key)
                    if (
                        operation is not None
                        and operation.operation.status in ("accepted", "processed")
                        and operation.result
                    ):
                        receipt = SendReceipt.model_validate(operation.result)
                        if (
                            operation.operation.resource != session
                            or not receipt.input_ids
                            or receipt.turn_id is None
                        ):
                            raise ProviderError(
                                "upstream", retryable=False, native_code="invalid_acknowledgement"
                            )
                        # A restored acknowledgement still reads native history.
                        # Recheck scoped admission before that I/O, without a POST.
                        await authenticated_template(
                            scope,
                            record.request,
                            expected,
                            connections,
                            self._mcp_secrets,
                            overrides={},
                            gcs_secrets=self._gcs_secrets,
                            contained=contained,
                        )
                        interaction, identities = receipt.input_ids[0], None
                        if getattr(self._transport, "dispatch_check", None) is not None:
                            identities = ReplyIdentities(
                                interaction=interaction,
                                requested_environment=self._held_environment(record),
                            )
                        raw = await self._get(record, interaction)
                        accepted = self._recovered(
                            record, interaction, receipt.turn_id, identities, raw
                        )
                        record.sends[key] = scope.principal_id, digest, receipt
                        restored.error = self._keep(records, record, accepted, raw, events)
                        return receipt
                    if (
                        # Only a contained session is ever offered a second create.
                        contained is not None
                        and operation is not None
                        and operation.operation.status == "failed"
                        and not key.endswith(":again")
                    ):
                        raise _SettledUnsent
                return prior[2]
            if record.unknown_delivery:
                refuse("unreconciled_delivery")
            if self._max_output_tokens is not None and any(
                not isinstance(event, UserMessage) for event in events
            ):
                refuse("model_interaction_resources")
            if expected_turn is not None and expected_turn != record.session.active_root_turn:
                raise ProviderError("conflict", retryable=False)
            overrides: Object = {}
            inputs: list[JsonValue] = []
            is_result = all(isinstance(e, UserToolResult) for e in events)
            if record.session.state == "running":
                refuse("steer")
            if record.session.state == "requires_action" and not is_result:
                refuse("required_action_pending")
            if is_result:
                for input_ in events:
                    if not isinstance(input_, UserToolResult):
                        refuse("function_result")
                    action = next(
                        (a for a in record.session.required_actions if a.id == input_.action_id),
                        None,
                    )
                    if action is None or action.kind != "function_result":
                        refuse("unknown_function_action")
                    result_input: Object = {
                        "type": "function_result",
                        "name": action.payload["name"],
                        "call_id": action.call_id,
                        "result": _text(input_.content),
                    }
                    if input_.is_error:
                        result_input["is_error"] = True
                    inputs.append(result_input)
            else:
                for input_ in events:
                    if not isinstance(input_, UserMessage) or input_.mode != "new_turn":
                        refuse("native_input_or_confirmation_or_steer")
                    inputs.extend(_message_content(input_.content))
            overrides.update({"input": inputs, "background": True, "store": True})
            authenticated = any(
                c.credential_ref is not None
                for c in active_mcp_connections(expected, connections, contained=contained)
            )
            held = self._held_environment(record)
            if record.current is not None:
                if not authenticated:
                    await self._get(record, record.current)
                if self._max_output_tokens is None and held is None:
                    raise ContinuityLost(
                        record.session.binding.id,
                        ("Gemini did not provide a reusable environment ID.",),
                    )
                overrides["previous_interaction_id"] = record.current
                if self._max_output_tokens is None:
                    overrides["environment"] = held
            elif held is not None and self._max_output_tokens is None:
                # Made before this first turn, with its large skills uploaded into it.
                overrides["environment"] = held
            request = await authenticated_template(
                scope,
                record.request,
                expected,
                connections,
                self._mcp_secrets,
                overrides=overrides,
                gcs_secrets=self._gcs_secrets,
                contained=contained,
            )
            if record.current is not None and authenticated:
                # Admission/authentication precedes this native history read.
                await self._get(record, record.current)
            root = record.root if is_result else str(uuid4())
            if root is None:
                refuse("unknown_function_action")
            begun = await self._state_store.begin_operation(
                scope,
                key=key,
                request_digest=digest,
                operation_id=key,
                now=now(),
            )
            if begun.record.operation.status != "pending":
                if begun.record.result:
                    return SendReceipt.model_validate(begun.record.result)
                return SendReceipt(operation_id=key, status="outcome_unknown", input_ids=())
            try:
                await self._state_store.claim_send(scope, key, now=now(), fence=None)
            except SendClaimed:
                return SendReceipt(operation_id=key, status="outcome_unknown", input_ids=())
            # Commit uncertainty before I/O. A crash or rollback cannot turn
            # an accepted POST into a fresh request, even under a different key.
            unknown = SendReceipt(operation_id=key, status="outcome_unknown", input_ids=())
            record.unknown_delivery = True
            record.sends[key] = scope.principal_id, digest, unknown
            facts = self._dispatch_facts(record)
            # A contained run's first request alone runs in an environment nothing else uses.
            own = held if contained is not None and record.current is None else None
        again = unused is not None
        if own is None:
            unused = None
        elif unused is None:
            unused = await self._last_used(own)

        async def still_unused() -> bool:
            return own is not None and unused is not None and await self._last_used(own) == unused

        async def began_nothing(error: ProviderError) -> bool:
            return setup_failed(error) and await still_unused()

        async def before_post() -> None:
            if not await still_unused():
                raise _MayHaveBegun

        never_began = False
        completion: DispatchCompletion | None = None
        try:
            with dispatching(facts) as completion:
                completion.began_nothing = began_nothing
                completion.before_post = before_post if again else None
                raw = await self._transport.create(request)
        except (ContainmentRefused, ProviderError, _MayHaveBegun) as exc:
            unclear = isinstance(exc, _MayHaveBegun)
            if isinstance(exc, ProviderError):
                never_began = completion is not None and await completion.never_began(exc)
                unclear = not never_began and exc.category in (
                    "transient_network",
                    "upstream",
                    "overloaded",
                )
            if unclear:
                await self._state_store.advance_operation(
                    scope, key, "outcome_unknown", now=now(), fence=None
                )
                return unknown
            # Definite refusal permits a new operation, but never retries this key.
            await self._state_store.advance_operation(scope, key, "failed", now=now(), fence=None)
            async with self._storage.transaction(
                session_keys(session.id, lock=True), after_dispatch=True
            ) as records:
                record = self._record(records, scope, session)
                record.unknown_delivery = False
            if never_began and isinstance(exc, ProviderError) and unused is not None:
                raise _NeverBegan(exc, unused) from None
            if (
                isinstance(exc, ProviderError)
                and exc.category == "not_found"
                and (
                    request.get("previous_interaction_id") is not None
                    or isinstance(request.get("environment"), str)
                )
            ):
                raise ContinuityLost(
                    record.session.binding.id,
                    ("Gemini reused environment expired or history was lost.",),
                ) from None
            raise
        observe = not completion.identity_only
        try:
            string(raw["id"])
            if observe:
                string(raw["status"])
        except (KeyError, ValueError, TypeError):
            raise ProviderError(
                "upstream", retryable=False, native_code="malformed_interaction"
            ) from None
        interaction = string(raw["id"])
        if not is_result:
            root = interaction
        # The host's lookup is asked once.
        accepted = self._acceptance(record, interaction, root, completion.identities)
        await self._remember_first(scope, session, accepted)
        async with self._storage.transaction(
            session_keys(session.id, lock=True), after_dispatch=True
        ) as records:
            record = self._record(records, scope, session)
            # Another call can have saved an environment while the create was out.
            held = self._held_environment(record)
            if completion.identities is not None:
                replaced = observe and completion.identities.replaces(held)
            else:
                replaced = held is not None and raw.get("environment_id") not in (None, held)
            if replaced:
                raise ContinuityLost(
                    record.session.binding.id, ("Gemini silently changed the reused environment.",)
                )
            receipt = SendReceipt(
                operation_id=key, status="queued", input_ids=(interaction,), turn_id=root
            )
            await self._state_store.advance_operation(
                scope,
                key,
                "accepted",
                now=now(),
                fence=None,
                resource=session,
                result=receipt.model_dump(mode="json"),
            )
            # A checked run was accepted and reported: whatever fails from here on, keep the
            # acceptance, then surface the defect.
            record.sends[key] = scope.principal_id, digest, receipt
            defect = self._keep(records, record, accepted, raw if observe else None, events)
            if defect is not None:
                completion.defer(defect)
        completion.finish()
        return receipt

    async def open_stream(
        self,
        scope: Scope,
        session: ResourceRef,
        *,
        after: str | None = None,
        previews: bool = False,
    ) -> AsyncIterator[Event]:
        async with self._storage.read(session_keys(session.id)) as records:
            record = self._record(records, scope, session)
            interaction, root = record.current, record.root
            if interaction is not None:
                self._bind_mount_echo(record, interaction)
        if interaction is None or root is None:

            async def empty() -> AsyncIterator[Event]:
                if False:
                    yield  # pragma: no cover

            return empty()
        source = await self._transport.open_stream(interaction, after=after)

        async def normalized() -> AsyncIterator[Event]:
            preview_sequence = 0
            delivered: set[str] = set()
            try:
                async for raw in source:
                    kind = raw.get("event_type")
                    if kind == "step.delta" and previews:
                        delta = object_value(raw["delta"])
                        if delta.get("type") == "text":
                            yield event(
                                session,
                                interaction,
                                root,
                                "agent.message.delta",
                                {
                                    "item_id": f"step:{raw.get('index', 0)}",
                                    "content_index": 0,
                                    "text": string(delta["text"]),
                                    "preview_sequence": preview_sequence,
                                },
                                identity=str(raw.get("event_id") or f"preview:{preview_sequence}"),
                                now=now(),
                                preview=True,
                                native_type="step.delta",
                            )
                            preview_sequence += 1
                    elif kind == "interaction.completed" or (
                        kind == "interaction.status_update"
                        and raw.get("status") in (None, "requires_action", *OUTCOMES)
                    ):
                        # Status events alone have no saved final content. Fetch
                        # canonical steps; EOF or a child/native event is never an end.
                        # A plain progress update changes nothing a reconcile would see.
                        current = await self.retrying(lambda: self._reconciled(scope, session))
                        batch = tuple(e for e in current.events.values() if e.turn_id == root)
                        for item in batch:
                            if item.id not in delivered:
                                delivered.add(item.id)
                                yield item
                    elif kind == "error":
                        gap = event(
                            session,
                            interaction,
                            root,
                            "session.history_gap",
                            {
                                "domain": interaction,
                                "after": after,
                                # Saved steps recover final content, but cannot
                                # prove lossless replay of the interrupted SSE domain.
                                "recoverable": False,
                            },
                            identity=str(raw.get("event_id") or "stream_error"),
                            now=now(),
                            native_type="error",
                        )
                        async with self._storage.transaction(
                            session_keys(session.id, lock=True)
                        ) as records:
                            current = self._record(records, scope, session)
                            self._append(current, (gap,))
                            gap = current.events[gap.id]
                        if gap.id not in delivered:
                            delivered.add(gap.id)
                            yield gap
            finally:
                close = getattr(source, "aclose", None)
                if close is not None:
                    await close()

        async def close_source() -> None:
            await close_iterator(source)

        return OwnedStream(normalized(), close_source)

    async def stream(
        self,
        scope: Scope,
        session: ResourceRef,
        *,
        after: str | None = None,
        previews: bool = False,
    ) -> AsyncIterator[Event]:
        source = await self.open_stream(scope, session, after=after, previews=previews)
        try:
            async for item in source:
                yield item
        finally:
            close = getattr(source, "aclose", None)
            if close is not None:
                await close()

    async def list(self, scope: Scope, session: ResourceRef, *, page: PageRequest) -> Page[Event]:
        async with self._storage.read(session_keys(session.id)) as records:
            return page_values(tuple(self._record(records, scope, session).events.values()), page)

    async def reconcile(self, scope: Scope, session: ResourceRef) -> ProjectionSnapshot:
        return await self.retrying(lambda: self._reconcile(scope, session))

    async def _reconcile(self, scope: Scope, session: ResourceRef) -> ProjectionSnapshot:
        record = await self._reconciled(scope, session)
        s = record.session
        return ProjectionSnapshot(
            session=session,
            cursor=str(len(record.events)),
            state=s.state if s.state != "provisioning" else "running",
            active_root_turn=s.active_root_turn,
            required_actions=s.required_actions,
            gaps=tuple(e.id for e in record.events.values() if e.type == "session.history_gap"),
            taken_at=now(),
        )

    async def cancel(
        self, scope: Scope, session: ResourceRef, *, turn_id: str, key: str
    ) -> CancelReceipt:
        async with self._storage.transaction(session_keys(session.id, lock=True)) as records:
            record = self._record(records, scope, session)
            if record.root != turn_id or record.current is None:
                raise ProviderError("conflict", retryable=False)
            status = "already_stopped" if record.session.state == "idle" else "requested"
            digest = request_digest(
                {"kind": "cancel", "session": session.model_dump(mode="json"), "turn_id": turn_id}
            )
            begun = await self._state_store.begin_operation(
                scope, key=key, request_digest=digest, operation_id=key, now=now()
            )
            if begun.record.operation.status != "pending":
                if begun.record.result:
                    return CancelReceipt.model_validate(begun.record.result)
                return CancelReceipt(
                    operation_id=key,
                    session=session,
                    turn_id=turn_id,
                    status="outcome_unknown",
                    requested_at=begun.record.operation.created_at,
                )
            await self._state_store.claim_send(scope, key, now=now(), fence=None)
            if status == "requested":
                try:
                    self._bind_mount_echo(record, record.current)
                    await self._transport.cancel(record.current)
                except ProviderError as exc:
                    if exc.category != "transient_network":
                        raise
                    status = "outcome_unknown"
            receipt = CancelReceipt(
                operation_id=key,
                session=session,
                turn_id=turn_id,
                status=status,
                requested_at=now(),
            )
            await self._state_store.advance_operation(
                scope,
                key,
                "outcome_unknown" if status == "outcome_unknown" else "processed",
                now=now(),
                fence=None,
                result=receipt.model_dump(mode="json"),
            )
            return receipt

    async def wait_stopped(
        self, scope: Scope, receipt: CancelReceipt, *, deadline: datetime
    ) -> StopObservation:
        self._check(scope, receipt.session, "session")
        if now() >= deadline:
            return StopObservation(
                receipt_operation_id=receipt.operation_id, stopped=False, observed_at=now()
            )
        try:
            async with asyncio.timeout(max(0, (deadline - now()).total_seconds())):
                return await self.retrying(lambda: self._observe_stop(scope, receipt))
        except TimeoutError:
            return StopObservation(
                receipt_operation_id=receipt.operation_id, stopped=False, observed_at=now()
            )

    async def _observe_stop(self, scope: Scope, receipt: CancelReceipt) -> StopObservation:
        # The provider read runs holding no lock (a stop waits on it repeatedly), then a
        # short transaction applies it to the same turn's same interaction only.
        async with self._storage.read(session_keys(receipt.session.id)) as snapshot:
            seen = self._record(snapshot, scope, receipt.session)
            if seen.root != receipt.turn_id or seen.current is None:
                raise ProviderError("conflict", retryable=False)
            interaction = seen.current
        raw = await self._get(seen, interaction)

        def apply(record: SessionRecord) -> None:
            if record.root != receipt.turn_id or record.current != interaction:
                raise ProviderError("conflict", retryable=False)
            self._same_workspace(record, raw)
            self._observe(record, raw, receipt.turn_id)

        await self._applied(scope, receipt.session, seen, apply)
        outcome = OUTCOMES.get(string(raw["status"]))
        return StopObservation(
            receipt_operation_id=receipt.operation_id,
            stopped=outcome is not None,
            outcome=outcome,
            observed_at=now(),
        )


_IMAGE_TYPES = frozenset(
    {
        "image/png",
        "image/jpeg",
        "image/webp",
        "image/heic",
        "image/heif",
        "image/gif",
        "image/bmp",
        "image/tiff",
    }
)
"""The image types the Interactions API accepts inline."""


_VIDEO_TYPES = frozenset({"video/mp4", "video/mpeg", "video/webm", "video/3gpp", "video/quicktime"})
"""Video types sent inline. mp4 and quicktime are live-checked (2026-11-29)."""

MAX_INLINE_VIDEO_BYTES = 14_000_000
"""Decoded bytes of inline video one message may carry; past it, the input is refused.
A 14.5 MB mp4 inline (19 MB of base64) was accepted live; this stays under it."""


def _video_bytes(data_base64: str) -> int:
    return len(data_base64) * 3 // 4 - data_base64[-2:].count("=")


def _message_content(parts: Sequence[object]) -> list[JsonValue]:
    """A user message as Interactions input blocks: its text, then its inline images and
    videos. Live-checked shape (2026-11-29): `{"type": "video", "data", "mime_type"}`."""
    images: list[JsonValue] = []
    video_bytes = 0
    for part in parts:
        if isinstance(part, ImagePart) and part.data_base64 and part.media_type in _IMAGE_TYPES:
            images.append({"type": "image", "data": part.data_base64, "mime_type": part.media_type})
        elif isinstance(part, VideoPart) and part.media_type in _VIDEO_TYPES:
            video_bytes += _video_bytes(part.data_base64)
            if video_bytes > MAX_INLINE_VIDEO_BYTES:
                refuse("input_modality")
            images.append({"type": "video", "data": part.data_base64, "mime_type": part.media_type})
        elif not isinstance(part, TextPart):
            refuse("input_modality")
    text = _text([part for part in parts if isinstance(part, TextPart)])
    return [{"type": "text", "text": text}, *images] if text or not images else images


def _recorded(part: ContentPart) -> JsonValue:
    """A sent part as the session record keeps it. A video's bytes are Gemini's to keep
    (the interaction is stored); the record names it, so every read stays small."""
    if isinstance(part, VideoPart):
        size = _video_bytes(part.data_base64)
        return TextPart(text=f"[video {part.media_type}, {size} bytes]").model_dump(mode="json")
    return part.model_dump(mode="json")


def _text(parts: Sequence[object]) -> str:
    if any(not isinstance(p, TextPart) for p in parts):
        refuse("input_modality")
    return "".join(p.text for p in parts if isinstance(p, TextPart))
