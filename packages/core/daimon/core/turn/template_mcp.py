"""The per-turn Daimon MCP credential of an agent-template turn (OpenAI and Gemini).

A template row with `template_capabilities: "mcp"` keeps the source agent's Daimon
MCP toolset without any operator credential. Each turn mints one registered caller
credential in memory: the requesting person's account with the agent's
chat-execution authority (an admin acts as themselves, as on a native chat
turn; roles are re-read live by the server), surface `provider_turn` (the server
refuses it gated and publishing tools), living at most the turn's remaining time
plus 60 seconds. It is checked against the consented catalogue before use, and `finalize`
revokes it and reads that back.

An operator-pinned credential file cannot carry a turn's own flags, so a held or
Slack DM context turn on such a row mints the same per-turn credential once the
file is proven (`mint`). It carries the flags as MA's chat credential does: the
hold (held label, channel-bound row, signed claim; the server then lists only
the held allowlist), the Slack turn context, and the origin's read-only stamp.
"""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine
from datetime import timedelta
from typing import TYPE_CHECKING, Any, NoReturn, cast
from uuid import UUID

from daimon.core.execution_grant import WorkflowExecution, current_execution, current_routine_fire
from daimon.core.own_tools import ROOM_WINDOW_TOOLS, ROUTINE_RUN_TOOLS
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn.ceiling import PROVIDER_TURN_TOKEN_MAX_TTL_S
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn_origin import current_execution_origin_id
from mux.errors import ScopeViolation

if TYPE_CHECKING:
    from anthropic.types.beta import BetaManagedAgentsAgent
    from daimon.core.stores.domain import BackendAgent
    from daimon.core.turn.admission import Admission
    from daimon.core.turn.contained_check import ContainedHold, VerifiedGrant
    from daimon.core.turn.prepare import ProviderPreparationRequest
    from mux.contracts.ids import Provider, Scope
    from mux.contracts.resources import AgentSpec
    from pydantic import JsonValue


RENEW_INTERVAL_S = 30
RENEW_TTL = timedelta(seconds=150)


def needs_turn_credential(admission: Admission) -> bool:
    """Whether the turn's flags must travel on a credential minted for this turn."""
    return (
        admission.hold is not None
        or admission.slack_turn_context_id is not None
        or bool(admission.origin_seal_ids)
        or admission.shared_owner is not None
    )


def host_builtins_allowed() -> bool:
    """Whether this turn's policy lets host built-ins run (outside a turn: no)."""
    from daimon.core.turn_origin import current_execution_flags

    flags = current_execution_flags.get()
    return flags is not None and flags.host_builtins


def current_workflow_step() -> WorkflowExecution | None:
    """The agent step this turn runs, so its credential names the run and lane grant."""
    step = current_execution.get()
    return step if isinstance(step, WorkflowExecution) else None


def unattended_turn() -> bool:
    """An unattended turn: its own minted credential says whether built-ins may run."""
    from daimon.core.turn.mutation_gate import unattended_execution

    return unattended_execution.get()


def origin_read_only(admission: Admission) -> bool:
    """The memory posture a turn's credential stamps on its origin, as a Claude turn's grant
    does (`turn.run`): read-only when sealed or read-only, else writable."""
    return admission.memory_read_only or admission.source_sealed


def template_mcp_kept(target: AgentSpec | None) -> bool:
    """The consented target carries the represented MCP (a dropped or absent one: none)."""
    return target is not None and bool(target.mcp_servers) and "mcp" not in target.declared_drops


def consented_catalogue(source: BackendAgent, target: AgentSpec | None) -> frozenset[str]:
    """The Daimon MCP catalogue the switch consented to: allowed plus named-unavailable."""
    from daimon.core.turn.runtime_manifest import represented_source

    represented = represented_source(source, target)
    if represented is None:
        raise AdmissionDenied(reason="backend_unsupported")
    # Relayed connectors sit beside Daimon's server; the catalogue is Daimon's own.
    servers = [s for s in represented.target.mcp_servers or () if s.name == DAIMON_SERVER_NAME]
    if len(servers) != 1:
        raise AdmissionDenied(reason="backend_unsupported")
    connection = servers[0]
    allowed = connection.tool_policy.get("allowed_tools")
    if not isinstance(allowed, list):
        raise AdmissionDenied(reason="backend_unsupported")
    prefix = f"mcp_tool:{connection.name}:"
    return frozenset(
        [str(name) for name in cast("list[JsonValue]", allowed)]
        + [
            item.removeprefix(prefix)
            for item in represented.unavailable_mcp_tools
            if item.startswith(prefix)
        ]
    )


class TemplateMCPCredential:
    """One turn's caller credential for the template's Daimon MCP server.

    The host sets `catalogue` once the counterpart is verified (`consented_catalogue`)
    and clears it whenever verification restarts; nothing resolves without it.
    `label` is the host's own for a template, and another for a pinned deployment.
    `scope` is the asker's; `session_scope`, a shared thread's owner's, keys the session.
    """

    def __init__(
        self,
        request: ProviderPreparationRequest,
        scope: Scope,
        *,
        label: str,
        session_scope: Scope | None = None,
        contained: ContainedHold | None = None,
    ) -> None:
        self._request, self._scope, self._label = request, scope, label
        self._session_scope = session_scope or scope
        self._contained = contained
        self.catalogue: frozenset[str] | None = None
        self._minted: tuple[str, UUID] | None = None
        # A contained run's alone: each mint is a task (`_act`) that holds the lock until its
        # cleanup is done, and each credential that is signed and not in use (not checked yet,
        # or withdrawn) is owed its revocation. Once the turn has ended, none is given any more.
        self._closed = False
        self._minting = asyncio.Lock()
        self._acts: set[asyncio.Task[str]] = set()
        self._cleaning: asyncio.Task[str] | None = None
        self._owed: set[UUID] = set()
        self._renewal: asyncio.Task[None] | None = None
        self._running = False
        self._unattended = False
        self._bound = False

    def start_turn(self, unattended: bool) -> None:
        """Start renewal only inside the runner's finalizer-guarded block."""
        self._running = True
        self._unattended = unattended
        self._start_renewal()

    def _start_renewal(self) -> None:
        if self._running and self._minted is not None and self._renewal is None:
            self._renewal = asyncio.create_task(
                self._renew(self._minted[1]), name="provider_turn.credential_renew"
            )

    async def resolve(self, authorized: Scope, reference: str, destination: str) -> str:
        from daimon.core.ma_identity import derive_agent_uuid

        request, scope = self._request, self._session_scope
        agent_id = derive_agent_uuid(
            tenant_id=request.tenant_id, ma_agent_id=request.admission.agent.id
        )
        if (
            authorized != scope
            or reference != f"caller-mcp:{scope.tenant_id}:{scope.account_id}:{agent_id}"
        ):
            raise ScopeViolation("mcp-credential", "MCP credential has no verified source binding")
        return await self.mint(destination, agent_id=agent_id)

    async def mint(self, destination: str, *, agent_id: UUID) -> str:
        """Mint (once) and check this turn's credential for `agent_id`'s Daimon MCP.

        A contained run's is made in a task of its own (`_act`), so that whoever is cancelled
        here leaves at once, and what was begun is still ended before another mint begins."""
        if self._contained is None:
            return await self._mint(destination, agent_id=agent_id)
        act = asyncio.create_task(
            self._act(self._contained, destination, agent_id=agent_id),
            name="provider_turn.credential_mint",
        )
        self._acts.add(act)
        act.add_done_callback(self._acted)
        try:
            return await asyncio.shield(act)
        except asyncio.CancelledError:
            caller = asyncio.current_task()
            if act.cancelled() and self._closed and not (caller and caller.cancelling()):
                # `finalize` stopped the act; nobody cancelled this caller.
                raise ScopeViolation(
                    "mcp-credential", "the turn of this MCP credential ended"
                ) from None
            self._stop(act)
            raise

    def _acted(self, act: asyncio.Task[str]) -> None:
        self._acts.discard(act)
        if not act.cancelled():
            act.exception()  # read, also where its caller is gone

    def _stop(self, act: asyncio.Task[str]) -> None:
        """Cancel a mint once, unless it is ending what it made: that is never cut short."""
        if act is not self._cleaning and not act.cancelling():
            act.cancel()

    async def _act(self, contained: ContainedHold, destination: str, *, agent_id: UUID) -> str:
        """One mint of a contained run's credential, alone from its start to its cleanup's end.

        The credential is private until every check has passed (`_give`), and however this ends,
        one it did not give is revoked. One that was given is compared first: it is good only for
        the verified grant it was signed from. While any is owed its revocation none is in use,
        and no other is made."""
        async with self._minting:
            if self._closed:
                raise ScopeViolation("mcp-credential", "the turn of this MCP credential ended")
            try:
                if self._minted is not None and contained.signed_from is not contained.verified:
                    await self._discard()
                if self._minted is None and self._owed:
                    # An earlier mint's, given or not: its revocation did not finish.
                    await self._revoke_owed()
                return await self._mint(destination, agent_id=agent_id)
            except BaseException:
                if self._owed:
                    self._cleaning = act = asyncio.current_task()
                    while act is not None and act.cancelling():
                        act.uncancel()  # that cancel has arrived: `_discard` asks for a new one
                    try:
                        await self._discard()
                    except Exception as error:
                        # Still owed, for the next mint or the turn's end. What ended this
                        # mint is what its caller is told.
                        import structlog

                        structlog.get_logger(__name__).warning(
                            "template_mcp.revocation_owed", error_type=type(error).__name__
                        )
                    finally:
                        self._cleaning = None
                raise

    async def _to_its_end(self, signing: Coroutine[Any, Any, tuple[str, UUID]]) -> tuple[str, UUID]:
        """The signed credential once its row is written or is not, also for a mint that is
        cancelled meanwhile: a commit that went on alone would leave a row nobody revokes."""
        signed = asyncio.create_task(signing)
        try:
            return await asyncio.shield(signed)
        except asyncio.CancelledError:
            await asyncio.wait({signed})  # a mint is cancelled once (`_stop`)
            if not signed.cancelled():
                signed.exception()
            raise

    async def _mint(self, destination: str, *, agent_id: UUID) -> str:
        from daimon.core.connector_relay import daimon_destination
        from daimon.core.features.snapshot import deployment_on
        from daimon.core.mcp_auth import (
            TEMPLATE_TURN_LABELS,
            TEMPLATE_TURN_PROVIDERS,
            mint_agent_mcp_token,
            token_jti,
            validate_agent_mcp_token,
        )
        from daimon.core.mcp_hold import held_catalogue, step_tools_for
        from daimon.core.mcp_oauth.discovery import list_mcp_tools
        from daimon.core.stores.accounts import get_account_with_tenant
        from daimon.core.turn.origin_now import credential_hold
        from daimon.core.turn.prepare import hosted_dm_fire_receiver, session_kind

        request, scope = self._request, self._scope
        admission = request.admission
        public_url = request.deps.mcp.public_url
        # A relay URL authenticates this same credential: mint and check it for Daimon's.
        own = None if public_url is None else daimon_destination(destination, str(public_url))
        if (
            self.catalogue is None
            or scope.is_platform
            or scope.is_legacy_host_authorized
            or own is None
            or request.deps.mcp.jwt_secret is None
        ):
            raise ScopeViolation("mcp-credential", "MCP credential has no verified source binding")
        contained = self._contained
        if self._minted is not None:
            if self._bound or current_execution_origin_id.get() is None:
                return self._minted[0]
            # Minted while preparing, before the turn ran: bind it to the turn now.
            try:
                if contained is not None:
                    # What was listed to it before is not what the bound one opens.
                    (token, jti), held = self._minted, contained.current()
                    self._withdraw(contained)
                    return await self._give(contained, held, token, jti, own, agent_id=agent_id)
                return await self._bind(self._minted[0], agent_id=agent_id)
            except (OSError, ValueError):
                if contained is None:
                    await self._discard()
                raise ScopeViolation("mcp-credential", "invalid scoped MCP credential") from None
        # Refuses while no grant is verified; one with no tool signs no credential.
        held = None if contained is None else contained.current()
        grant = None if held is None else held.grant
        step = current_workflow_step()
        # A held credential lists only the held allowlist (`daimon.core.mcp_hold`).
        expected = self.catalogue if admission.hold is None else held_catalogue(self.catalogue)
        # A step's credential also lists its step tools by name (`search_transform`).
        if step is not None:
            expected = expected | step_tools_for(admission.hold)
        toolset = admission.toolset
        # The server lists a tool Off here (`_lists_everything`); the allowlist leaves it out.
        hidden = toolset.hidden_daimon_tools
        fire = current_routine_fire()
        provider = TEMPLATE_TURN_PROVIDERS.get(self._label)
        hosted_dm_fire = (
            fire is not None
            and provider is not None
            and admission.hold is None
            and request.platform == "discord"
            and hosted_dm_fire_receiver(
                admission, request.thread_id, provider=provider, settings=request.deps.settings
            )
        )
        relay = admission.dm_routine_relay
        if (
            fire is not None
            and provider is not None
            and admission.hold is None
            and deployment_on(request.deps.settings, "provider_dm_signing", "*")
            and relay is not None
            and relay.routine_id is not None
            and relay.channel is not None
            and not hosted_dm_fire
        ):
            raise ValueError("DM relay is outside the hosted owner-DM fire")
        private_kind = (
            hosted_dm_fire
            and provider is not None
            and session_kind(
                request.deps,
                admission,
                tenant_id=request.tenant_id,
                platform=request.platform,
                provider=provider,
            )
            == "private"
        )
        if fire is not None:
            # A run is listed a few tools no chat is; the catalogue was read as a chat's.
            hidden = hidden | ROUTINE_RUN_TOOLS | ROOM_WINDOW_TOOLS
        if not toolset.daimon_tools:
            # An isolated agent's allowlist holds these alone, whatever the server lists.
            expected = expected & toolset.isolated_tools
        now = request.now()
        ttl_s = min(
            int(max((request.deadline - now).total_seconds(), 0.0)) + 60,
            PROVIDER_TURN_TOKEN_MAX_TTL_S,
        )
        secret = request.deps.mcp.jwt_secret.get_secret_value().encode()
        tenant, account = UUID(scope.tenant_id), UUID(scope.account_id)

        async def sign() -> tuple[str, UUID]:
            async with request.deps.sessionmaker.begin() as db:
                identity = await get_account_with_tenant(db, account_id=account)
                if identity is None or identity.tenant_id != tenant:
                    raise ScopeViolation(
                        "mcp-credential", "MCP caller is outside the admitted tenant"
                    )
                token = await mint_agent_mcp_token(
                    db,
                    account_id=account,
                    tenant_id=tenant,
                    agent_id=agent_id,
                    label=self._label,
                    secret=secret,
                    now=now,
                    ttl_days=ttl_s / 86400,  # pyright: ignore[reportArgumentType]
                    chat_execution=True,
                    surface="provider_turn",
                    hold=credential_hold(admission),
                    slack_turn_context_id=admission.slack_turn_context_id,
                    seal_ids=admission.origin_seal_ids,
                    host_builtins=grant is None and host_builtins_allowed(),
                    # An agent step's run and lane, so its decider and claims apply.
                    workflow_execution=step,
                    isolated=not toolset.daimon_tools,
                    # A routine's fire, so the server knows the run for one.
                    routine_fire=fire,
                    template_turn=self._label in TEMPLATE_TURN_LABELS,
                    settings=request.deps.settings,
                    dm_routine_relay=relay if hosted_dm_fire else None,
                    dm_owner=(
                        admission.grant.subject.platform_user_id
                        if admission.grant is not None
                        else None
                    ),
                    private_kind=private_kind,
                    contained_grant=grant,
                    contained_id=None if contained is None else contained.run.id,
                    # The signed grant names the run's place, as a hold's own label does.
                    platform=None
                    if contained is None or admission.hold
                    else contained.run.platform,
                    channel_id=None
                    if contained is None or admission.hold
                    else contained.run.channel_id,
                )
                jti = token_jti(token)
                if contained is not None:
                    self._owed.add(jti)
            return token, jti

        token, jti = await (sign() if contained is None else self._to_its_end(sign()))
        if contained is None:
            self._minted = token, jti
            self._start_renewal()
        try:
            await validate_agent_mcp_token(
                request.deps.sessionmaker,
                settings=request.deps.settings,
                token=token,
                secret=secret,
                scope=scope,
                agent_id=agent_id,
                now=now,
                max_ttl_s=ttl_s,
                chat_execution=True,
            )
            if contained is not None and held is not None:
                return await self._give(contained, held, token, jti, own, agent_id=agent_id)
            listed = await list_mcp_tools(own, token) - hidden
            if not toolset.daimon_tools:
                listed = listed & toolset.isolated_tools
            extra, missing = listed - expected, expected - hidden - listed
            if extra or missing:
                _mismatched(extra=sorted(extra), missing=sorted(missing))
            token = await self._bind(token, agent_id=agent_id)
        except (OSError, ValueError):
            if contained is None:
                await self._discard()
            raise ScopeViolation("mcp-credential", "invalid scoped MCP credential") from None
        return token

    async def _renew(self, jti: UUID) -> None:
        """Renew only while this turn owns the credential; a missed write retries next tick. It
        renews the one in use at its first step, or `jti` where a contained run's is withdrawn
        by then."""
        import structlog
        from daimon.core.stores.mcp_tokens import renew_provider_turn_token

        if self._minted is not None:
            jti = self._minted[1]
        while True:
            await asyncio.sleep(RENEW_INTERVAL_S)
            try:
                async with self._request.deps.sessionmaker.begin() as db:
                    await renew_provider_turn_token(
                        db,
                        jti=jti,
                        now=self._request.now(),
                        ttl=RENEW_TTL,
                        unattended=self._unattended,
                    )
                # A roster replacement can briefly omit a member whose join
                # event is still being replayed. Keep trying until finalize;
                # the conditional UPDATE cannot revive a revoked row.
            except Exception as error:
                structlog.get_logger(__name__).warning(
                    "template_mcp.renew_failed", error_type=type(error).__name__
                )

    async def _give(
        self,
        contained: ContainedHold,
        held: VerifiedGrant,
        token: str,
        jti: UUID,
        own: str,
        *,
        agent_id: UUID,
    ) -> str:
        """The one act that makes a contained run's credential usable, signed from `held`.

        It is judged in the form it is given in: bound to the turn first, because the server
        opens more to a bound one, and then listed. The authority's is the last answer. Once its
        database session is left, nothing waits any more: the grant and the turn are compared as
        they are then, and the credential is given."""
        from daimon.core.contained_run import (
            LISTING_UNDECIDED,
            UNDECIDED,
            authority,
            outside_grant,
        )
        from daimon.core.mcp_oauth.discovery import list_mcp_tools_and_meta

        deps = self._request.deps
        token, session_id = await self._bound_to_turn(token, agent_id=agent_id)
        # An empty list alone is an answer: rules close every granted tool. The server says when
        # it could not decide, and the authority is asked here too.
        listed, said = await list_mcp_tools_and_meta(own, token)
        if (reason := said.get(LISTING_UNDECIDED)) is not None:
            import structlog

            structlog.get_logger(__name__).warning(
                "template_mcp.listing_undecided",
                reason=reason if isinstance(reason, str) and reason in UNDECIDED else "unknown",
            )
            raise ValueError("the server could not decide the run's tools")
        # A granted tool that a live rule closes is not listed, and a call to it is refused; one
        # outside the grant is never offered. No log names a tool.
        if extra := outside_grant(held.grant, DAIMON_SERVER_NAME, listed):
            _mismatched(extra=len(extra))
        async with deps.sessionmaker() as db:
            # Of the conversation it is bound to, as the server asks for each of its requests.
            stands = await authority(db, deps.settings, contained.run, session_id=session_id)
        if not stands:
            raise ValueError("the run's authority ended")
        if contained.verified is not held:
            raise ValueError("the run's grant changed")
        if self._closed:
            raise ValueError("the turn ended")
        self._owed.discard(jti)
        self._minted, self._bound = (token, jti), session_id is not None
        contained.listed, contained.signed_from = listed, held
        self._start_renewal()
        return token

    def _withdraw(self, contained: ContainedHold) -> None:
        """Take a contained run's credential out of use at once; its revocation is owed."""
        if self._minted is not None:
            self._owed.add(self._minted[1])
        self._minted, contained.listed, contained.signed_from = None, None, None

    async def _bind(self, token: str, *, agent_id: UUID) -> str:
        """Bind this turn's credential as `_bound_to_turn` does, and keep it so."""
        assert self._minted is not None
        token, session_id = await self._bound_to_turn(token, agent_id=agent_id)
        self._minted, self._bound = (token, self._minted[1]), session_id is not None
        return token

    async def _bound_to_turn(self, token: str, *, agent_id: UUID) -> tuple[str, str | None]:
        """`token` bound to the executing turn, and the `chat_session_id` it then names; while
        none runs, unchanged and None."""
        from daimon.core.mcp_auth import bind_execution_session

        request, admission = self._request, self._request.admission
        assert request.deps.mcp.jwt_secret is not None
        origin_id = current_execution_origin_id.get()
        # The host call gate finds the turn's origin through this claim, and
        # the server reads a sealed or read-only turn's memory posture from it.
        token = await bind_execution_session(
            request.deps.sessionmaker,
            token=token,
            secret=request.deps.mcp.jwt_secret.get_secret_value().encode(),
            scope=self._scope,
            agent_id=agent_id,
            now=request.now(),
            memory_read_only=origin_read_only(admission),
            # A shared thread's credential names its asker: the relay then
            # hides personal sign-ins, as MA's `hide_personal_for` does.
            requester_account_id=(
                admission.account_id if admission.shared_owner is not None else None
            ),
        )
        return token, None if origin_id is None else str(origin_id)

    async def finalize(self) -> None:
        """The turn ended: discard its credential and renew no other. A contained run's end is
        final, and is so before anything here waits. It waits for no check of a credential:
        a mint is stopped, and the lock is free once what it made is ended."""
        self._running = False
        if self._contained is None:
            await self._discard()
            return
        self._closed = True
        for act in tuple(self._acts):
            self._stop(act)
        async with self._minting:
            await self._discard()

    async def _discard(self) -> None:
        """Revoke this turn's MCP credential and close what the relay opened under it.

        A mint that failed ends here too; a later one in the same turn is renewed. A
        revocation that did not finish stays owed, and the turn's end tries it again."""
        if self._contained is not None:
            self._withdraw(self._contained)
        if self._renewal is not None:
            self._renewal.cancel()
            try:
                await self._renewal
            except asyncio.CancelledError:
                caller = asyncio.current_task()
                if caller is not None and caller.cancelling():
                    raise
            except Exception as error:
                # Whatever ended it, what is owed below is still revoked.
                import structlog

                structlog.get_logger(__name__).warning(
                    "template_mcp.renewal_ended", error_type=type(error).__name__
                )
            self._renewal = None
        await self._revoke_owed()
        if self._minted is None:
            return
        await end_turn_credential(self._request, self._minted[1])
        self._minted = None

    async def _revoke_owed(self) -> None:
        for jti in tuple(self._owed):
            await end_turn_credential(self._request, jti)
            self._owed.discard(jti)


def _mismatched(**shown: object) -> NoReturn:
    """The server lists a credential something else than it may have."""
    import structlog

    structlog.get_logger(__name__).warning("template_mcp.catalogue_mismatched", **shown)
    raise ValueError("target MCP catalogue differs from captured source")


async def end_turn_credential(request: ProviderPreparationRequest, jti: UUID) -> None:
    """End a relayed turn's credential: revoke it, read that back, close its GitHub router.

    The router record closes first, so a failed GitHub revoke leaves only tokens
    that nobody outside Daimon holds and that lapse within the hour.
    """
    import httpx
    import structlog
    from daimon.core.github_turn_router import close_turn_router
    from daimon.core.stores.mcp_tokens import get_mcp_token, revoke_mcp_token

    async with request.deps.sessionmaker.begin() as db:
        await revoke_mcp_token(db, jti=jti, now=request.now())
    async with request.deps.sessionmaker() as db:
        row = await get_mcp_token(db, jti=jti)
    if row is not None and row.revoked_at is None:
        raise ScopeViolation("mcp-credential", "MCP credential revocation readback failed")
    if request.deps.fernet is None:
        return
    try:
        async with httpx.AsyncClient() as client:
            await close_turn_router(
                request.deps.sessionmaker, client, turn_jti=jti, fernet=request.deps.fernet
            )
    except (httpx.HTTPError, OSError) as error:
        structlog.get_logger(__name__).warning(
            "template_mcp.github_router_close_failed", error_type=type(error).__name__
        )


def lost_tools(agent: BetaManagedAgentsAgent, provider: Provider) -> tuple[str, ...]:
    """The connections of `agent` a turn on `provider` goes without, by name, then its
    Daimon tools that ask first (a template lane has no card for them), then "its skills"
    if it loses them: what a switch preview lists before its capture
    (`compatibility_missing`, `runtime_manifest`'s `unavailable_mcp_tools`)."""
    from anthropic.types.beta import BetaManagedAgentsMCPToolset
    from daimon.core.channel_backend import compatibility_missing, spec_compatibility_items
    from mux.contracts.config import DEFAULT_BACKEND
    from mux.profiles import backend_profile, get_profile

    profile = get_profile(backend_profile(provider))
    skills, mcps = spec_compatibility_items(agent)
    lost = [i.name for i in mcps if compatibility_missing(i, provider, profile)]
    if provider != DEFAULT_BACKEND:
        lost += [
            config.name
            for tool in agent.tools
            if isinstance(tool, BetaManagedAgentsMCPToolset)
            and tool.mcp_server_name == DAIMON_SERVER_NAME
            for config in tool.configs
            if config.enabled and config.permission_policy.type == "always_ask"
        ]
    if any(compatibility_missing(i, provider, profile) for i in skills):
        lost.append("its skills")
    return tuple(dict.fromkeys(lost))
