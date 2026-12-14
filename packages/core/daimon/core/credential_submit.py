"""Shared credential form transitions. Adapters supply live platform facts and receipts.

The policy lock stays inside consume_form_unless_pinned's transaction. The
key-set lock covers the second related-name read and every conditional write.
Discord's savepoint and Slack/Teams' rollback-and-consume sequence are retained.

Where a key form's keys go is read once per submission (`form_keys`): Off and Report only,
by agent, as before; Spaces On, into the Space of the place the form was posted
(`daimon.core.key_saves`, `call_place.of_form`), or the one of theirs the person chose in
the form ("Who can use this key", `form_ask`). A Spaces switch with no value saves
nothing, and the form stays usable.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime

import structlog
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from cryptography.fernet import MultiFernet
from daimon.core import key_saves, space_reads
from daimon.core.agent_pins import consume_form_unless_pinned
from daimon.core.call_place import of_form
from daimon.core.continuity.continuation import record_input_continuation
from daimon.core.continuity.messages import (
    YOU_CHOOSE,
    ConfigurationChange,
    render_change_confirmation,
)
from daimon.core.credential_requests import CredentialRequestOutcome
from daimon.core.env_file import (
    MEMBER_SECRET_SUFFIX_HINT,
    EnvEntry,
    env_alias_shadowed,
    env_import_collisions,
    env_related_held,
)
from daimon.core.github_credentials import encrypt_token
from daimon.core.mcp_attach import McpConnectDecision
from daimon.core.mcp_oauth import begin_mcp_oauth_flow
from daimon.core.mcp_token_connect import connect_mcp_server_with_token
from daimon.core.posted_controls import CardState
from daimon.core.stores import credential_requests
from daimon.core.stores.agent_files import (
    list_agent_files,
    lock_agent_keys,
    put_agent_file_if_unchanged,
)
from daimon.core.stores.domain import (
    ChatPlatform,
    CredentialRequestRow,
    McpOAuthFlowRow,
    RepoAccessProof,
)
from daimon.core.stores.watch_credentials import save_watch_credential
from daimon.core.turn_keys import list_turn_key_names
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def env_name_refusal(name: str, problem: str) -> str:
    """The identical key-name refusal used by all three adapters."""
    if problem == "bad_name":
        return f"{name} is not a valid key name (letters, digits, underscores; not leading digit)."
    if problem == "reserved_name":
        return f"{name} is reserved: it changes how the agent's tools run, so it cannot be a key."
    return (
        f"{name} is not a secret name a member can add. Use a name ending in "
        f"{MEMBER_SECRET_SUFFIX_HINT}. An admin can add identity, account, region "
        "and URL names."
    )


@dataclass
class FormKeys:
    """Where one submission's keys go: the Spaces switch, read once for the submission;
    whether the submitter is a workspace admin; and the Space they chose in the form, if
    any. Decided once (`_form_target`), when first needed."""

    switch: space_reads.Switch
    admin: bool
    chosen: uuid.UUID | None = None
    found: tuple[key_saves.Here, uuid.UUID] | None = None


def form_keys(
    session_factory: async_sessionmaker[AsyncSession],
    row: CredentialRequestRow,
    *,
    admin: bool,
    chosen: uuid.UUID | None = None,
) -> FormKeys:
    """The Spaces switch for one key form submission, read once (`space_reads.Switch`)."""
    return FormKeys(_switch(session_factory, row), admin, chosen)


def _switch(
    session_factory: async_sessionmaker[AsyncSession], row: CredentialRequestRow
) -> space_reads.Switch:
    platform = None if row.platform in (None, "web") else row.platform
    return space_reads.Switch.read(
        session_factory, None, tenant_id=row.tenant_id, platform=platform
    )


async def _form_target(
    session_factory: async_sessionmaker[AsyncSession],
    row: CredentialRequestRow,
    keys: FormKeys,
) -> tuple[key_saves.Here, uuid.UUID] | None:
    """None Off and Report only (by agent); Spaces On, where the person is and the Space the
    key goes into. Raises `key_saves.KeySaveRefused` for a key that would go nowhere or
    that this person may not save there, and `key_saves.SwitchUnread` for no value."""
    mode = await space_reads.key_mode(keys.switch)
    if mode == "by agent":
        return None
    if mode == "none":
        raise key_saves.SwitchUnread
    if keys.found is None:
        here = await key_saves.form_here(session_factory, of_form(row), admin=keys.admin)
        keys.found = (here, here.target(keys.chosen))
    return keys.found


@dataclass(frozen=True)
class FormAsk:
    """What a key form shows besides the value. Spaces On: "Who can use this key", one
    choice per Space, and who can use the key, in the words of that choice (`YOU_CHOOSE`
    before the choice). Off and Report only, nothing: the form reads as before."""

    choices: tuple[key_saves.Choice, ...] = ()
    audience: str | None = None


async def form_ask(
    session_factory: async_sessionmaker[AsyncSession],
    row: CredentialRequestRow,
    *,
    admin: Callable[[], Awaitable[bool]] | None = None,
) -> FormAsk:
    """What a key form asks besides the value (`FormAsk`): a choice only where the form is
    private and its person is in two or more Spaces. Raises `key_saves.KeySaveRefused`
    when the form would save nowhere (an unreadable switch, a place outside every Space)
    or, given `admin` (the opener's live role, read only then), when its person is not in
    the room's Space, so the form says so before anything is typed."""
    mode = await space_reads.key_mode(_switch(session_factory, row))
    if mode == "by agent":
        return FormAsk()
    if mode == "none":
        raise key_saves.SwitchUnread
    here = await key_saves.form_here(session_factory, of_form(row), admin=False)
    if here.in_room:
        space = here.room_space
        if space is None or not here.decided:
            return FormAsk((), here.label(here.target(None)))
        if space not in here.order and admin is not None and not await admin():
            here.target(None)
        return FormAsk((), here.label(space))
    if len(here.choices) > 1:
        return FormAsk(here.choices, YOU_CHOOSE)
    return FormAsk((), here.label(here.target(None)))


def form_audience(keys: FormKeys) -> str | None:
    """Spaces On, who can use the key a submission saved, as "Who can use this key" names
    the Space it went into; None by agent."""
    if keys.found is None:
        return None
    here, space = keys.found
    return here.label(space)


def chosen_space(value: str | None) -> uuid.UUID | None:
    """The Space a form's "Who can use this key" answer names, or None."""
    try:
        return uuid.UUID(value) if value else None
    except ValueError:
        return None


async def form_refusal(
    session_factory: async_sessionmaker[AsyncSession],
    row: CredentialRequestRow,
    keys: FormKeys,
) -> key_saves.KeySaveRefused | None:
    """Why a key form's key cannot be saved where it would go, or None; decided before the
    form is spent, so the person can use it again. Spaces On only: a place outside every
    Space, a Space this person may not save in, no Space chosen of two, a key only an admin
    changes, and a form that adds a name its Space already holds."""
    try:
        found = await _form_target(session_factory, row, keys)
        if found is not None and row.kind == "env":
            here, space = found
            async with session_factory() as session:
                was = (await key_saves.held_in(session, here, space)).get(row.target)
            key_saves.may_change(here, was)
            if row.replaces_updated_at is None:
                key_saves.adds_only(here, space, was, step=_ask_to_replace(row))
    except key_saves.KeySaveRefused as refused:
        return refused
    return None


def _ask_to_replace(row: CredentialRequestRow) -> str:
    """Where a key form whose name is already saved sends the person: a new form, from the
    agent, that replaces the copy as it stands."""
    return f"To change it, ask {row.target_name or 'the agent'} to replace it."


@dataclass(frozen=True)
class EnvSubmitPlan:
    related_before: frozenset[str]
    shadowed: str | None
    refuse_replacement: bool
    keys: FormKeys
    #: Spaces On: why the key cannot be saved where the form is, before anything is spent.
    refused: key_saves.KeySaveRefused | None = None


async def prepare_env_submit(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    row: CredentialRequestRow,
    replacement_refused: Callable[[], Awaitable[bool]],
    keys: FormKeys,
) -> EnvSubmitPlan:
    """Snapshot aliases/family, then re-decide a replacement before taking locks.

    The callback reads the submitter's live platform role and fresh target
    facts. It runs only when the card or an alias requires the replace gate.
    Adapters retain their existing order relative to the key-name role read.
    Spaces On, the names are the target Space's, and a key that cannot go there is a
    refusal in the plan (`refused`), decided before the form is spent.
    """
    refused = await form_refusal(session_factory, row, keys)
    if refused is not None:
        return EnvSubmitPlan(frozenset(), None, False, keys, refused)
    found = await _form_target(session_factory, row, keys)
    if found is None:
        async with session_factory() as session:
            held: Sequence[str] = await list_turn_key_names(
                session, tenant_id=row.tenant_id, agent_id=row.agent_id
            )
        replacing = row.replaces_updated_at is not None
    else:
        here, space = found
        async with session_factory() as session:
            spaced = await key_saves.held_in(session, here, space)
        held = list(spaced)
        # A form asked of several Spaces replaces only where the chosen one holds the key.
        replacing = key_saves.replaces(spaced.get(row.target), row.replaces_updated_at)
    related_before = env_related_held(row.target, held)
    shadowed = None if replacing else env_alias_shadowed(row.target, held)
    refuse = (replacing or shadowed is not None) and (await replacement_refused())
    return EnvSubmitPlan(related_before, shadowed, refuse, keys)


@dataclass(frozen=True)
class EnvSubmitResult:
    consumed: CredentialRequestRow | None
    state: CardState = "applied"
    outcome: CredentialRequestOutcome = "applied"
    queued: bool = False


async def apply_env_submit(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    row: CredentialRequestRow,
    agent: BetaManagedAgentsAgent,
    platform: ChatPlatform | None,
    value: str,
    plan: EnvSubmitPlan,
    now: datetime,
    location_verified: bool = False,
) -> EnvSubmitResult:
    """Consume, lock, recheck, conditionally write, settle and queue atomically.

    `platform` None queues nothing: the web chat runs its follow-up itself. Spaces On,
    the key goes into the plan's Space, over the copy the form was asked for only.
    """
    if plan.refused is not None:
        raise plan.refused
    found = await _form_target(session_factory, row, plan.keys)
    state: CardState = "applied"
    outcome: CredentialRequestOutcome = "applied"
    queued = False
    async with session_factory() as session, session.begin():
        # Spaces On: the decision is checked against the policy, under its lock, before
        # the form is spent; an outdated one rolls back with nothing spent.
        spaced = None if found is None else await key_saves.held_in(session, *found, lock=True)
        consumed = await consume_form_unless_pinned(
            session, row=row, agent=agent, now=now, location_verified=location_verified
        )
        if consumed is None:
            return EnvSubmitResult(None)
        if spaced is None:
            await lock_agent_keys(session, tenant_id=consumed.tenant_id, agent_id=consumed.agent_id)
            held: Sequence[str] = await list_turn_key_names(
                session, tenant_id=consumed.tenant_id, agent_id=consumed.agent_id
            )
        else:
            held = list(spaced)
        appeared = env_related_held(consumed.target, held) != plan.related_before
        if plan.refuse_replacement:
            state, outcome = "refused", "write_failed"
        elif appeared:
            state, outcome = "superseded", "stale_replacement"
        else:
            if found is None:
                written = await put_agent_file_if_unchanged(
                    session,
                    tenant_id=consumed.tenant_id,
                    agent_id=consumed.agent_id,
                    key=consumed.target,
                    content=value,
                    set_by_account_id=consumed.account_id,
                    expected_updated_at=consumed.replaces_updated_at,
                )
            else:
                written, state, outcome = await _save_in_space(session, consumed, value, found)
            if written is None:
                if state == "applied":
                    state, outcome = "superseded", "stale_replacement"
            elif platform == "discord":
                queued = await record_input_continuation(session, consumed, platform=platform)
        await credential_requests.set_credential_request_outcome(
            session, token=consumed.token, outcome=outcome
        )
        if platform is not None and platform != "discord" and state == "applied":
            queued = await record_input_continuation(session, consumed, platform=platform)
    return EnvSubmitResult(consumed, state, outcome, queued)


async def _save_in_space(
    session: AsyncSession,
    consumed: CredentialRequestRow,
    value: str,
    found: tuple[key_saves.Here, uuid.UUID],
) -> tuple[object | None, CardState, CredentialRequestOutcome]:
    """Spaces On: write the form's key into its Space, over exactly the copy the form was
    asked for (`key_saves.replaces`), or as a new name there. A key only an admin changes
    is refused; any other copy is a newer one, and is left alone."""
    here, space = found
    try:
        written = await key_saves.save_in(
            session,
            here,
            target=space,
            key=consumed.target,
            content=value,
            set_by=consumed.account_id,
            version=None,
            allowed=lambda _replaces: None,
            asked=consumed.replaces_updated_at,
            step=_ask_to_replace(consumed),
        )
    except key_saves.KeySaveRefused as refused:
        if refused.kind == "forbidden":
            return None, "refused", "write_failed"
        return None, "superseded", "stale_replacement"
    return written, "applied", "applied"


class _KeyAppearedMidWrite(Exception):
    def __init__(self, entry: EnvEntry) -> None:
        super().__init__(entry.name)
        self.entry = entry


async def _write_entries(
    session: AsyncSession,
    consumed: CredentialRequestRow,
    entries: Sequence[EnvEntry],
    found: tuple[key_saves.Here, uuid.UUID] | None,
) -> None:
    """Add every entry as a new name: by agent, or (`found`, Spaces On) into its Space."""
    for entry in entries:
        if found is None:
            written = (
                await put_agent_file_if_unchanged(
                    session,
                    tenant_id=consumed.tenant_id,
                    agent_id=consumed.agent_id,
                    key=entry.name,
                    content=entry.value,
                    set_by_account_id=consumed.account_id,
                    expected_updated_at=None,
                )
                is not None
            )
        else:
            written = await key_saves.add_in(
                session,
                found[0],
                target=found[1],
                key=entry.name,
                content=entry.value,
                set_by=consumed.account_id,
            )
        if not written:
            raise _KeyAppearedMidWrite(entry)


async def apply_env_file_submit(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    row: CredentialRequestRow,
    agent: BetaManagedAgentsAgent,
    platform: ChatPlatform,
    entries: Sequence[EnvEntry],
    now: datetime,
    keys: FormKeys,
    location_verified: bool = False,
) -> tuple[CredentialRequestRow | None, tuple[EnvEntry, ...], bool, frozenset[str]]:
    """Whole-file import; collisions spend the request and store no entries.

    Preserve the existing per-platform late-collision rollback boundaries.
    Exceptions propagate to the adapter's existing error/audit boundary. Spaces On, the
    keys go into the form's Space, checked against the keys that Space holds; a key that
    cannot go there raises `key_saves.KeySaveRefused` before the form is spent.
    """
    found = await _form_target(session_factory, row, keys)
    try:
        async with session_factory() as session, session.begin():
            # As `apply_env_submit`: an outdated Spaces decision rolls back unspent.
            spaced = None if found is None else await key_saves.held_in(session, *found, lock=True)
            consumed = await consume_form_unless_pinned(
                session, row=row, agent=agent, now=now, location_verified=location_verified
            )
            if consumed is None:
                return None, (), False, frozenset()
            if spaced is None:
                await lock_agent_keys(
                    session, tenant_id=consumed.tenant_id, agent_id=consumed.agent_id
                )
                held = frozenset(
                    file.key
                    for file in await list_agent_files(
                        session, tenant_id=consumed.tenant_id, agent_id=consumed.agent_id
                    )
                )
            else:
                held = frozenset(spaced)
            collisions = env_import_collisions(entries, held)
            if not collisions:
                if platform == "discord":
                    try:
                        async with session.begin_nested():
                            await _write_entries(session, consumed, entries, found)
                    except _KeyAppearedMidWrite as err:
                        collisions = (err.entry,)
                        held = held | {err.entry.name}
                else:
                    await _write_entries(session, consumed, entries, found)
            queued = False
            if not collisions and platform == "discord":
                queued = await record_input_continuation(session, consumed, platform=platform)
            await credential_requests.set_credential_request_outcome(
                session,
                token=consumed.token,
                outcome="stale_replacement" if collisions else "applied",
            )
            if not collisions and platform != "discord":
                queued = await record_input_continuation(session, consumed, platform=platform)
            return consumed, collisions, queued, held if collisions else frozenset()
    except _KeyAppearedMidWrite as err:
        # Slack/Teams rolled back the first consume along with the file writes.
        async with session_factory() as session, session.begin():
            consumed = await consume_form_unless_pinned(
                session, row=row, agent=agent, now=now, location_verified=location_verified
            )
            if consumed is None:
                return None, (), False, frozenset()
            await credential_requests.set_credential_request_outcome(
                session, token=row.token, outcome="stale_replacement"
            )
            return consumed, (err.entry,), False, frozenset({err.entry.name})


async def consume_credential_submit(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    row: CredentialRequestRow,
    agent: BetaManagedAgentsAgent | None,
    now: datetime,
    location_verified: bool = False,
) -> CredentialRequestRow | None:
    """Spend an external-write form, holding the policy lock through commit."""
    async with session_factory() as session, session.begin():
        return await consume_form_unless_pinned(
            session, row=row, agent=agent, now=now, location_verified=location_verified
        )


async def settle_credential_submit(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    row: CredentialRequestRow,
    platform: ChatPlatform,
    outcome: CredentialRequestOutcome,
    carries_work: bool = True,
    record: Callable[..., Awaitable[bool]] = record_input_continuation,
) -> bool:
    """Commit the external write's outcome and continuation in one transaction."""
    async with session_factory() as session, session.begin():
        await credential_requests.set_credential_request_outcome(
            session, token=row.token, outcome=outcome
        )
        attempt = _ACTIVE_SAVE_ATTEMPT.get()
        if (
            not carries_work
            and attempt is not None
            and attempt.active
            and attempt.token == row.token
            and attempt.retry_allowed
        ):
            # The failure outcome is the audit. A save-only continuation would
            # occupy the retry's idempotency key without resuming its work.
            return False
        return await record(session, row, platform=platform, carries_work=carries_work)


async def apply_watch_credential_submit(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    row: CredentialRequestRow,
    fernet: MultiFernet,
    value: str,
    now: datetime,
) -> CredentialRequestRow | None:
    """Spend the form and store the requester's own watch key in one transaction.

    The key is keyed by the row's tenant, its requester's account and its
    exact server URL, never by anything the submitter typed. It changes no
    agent, so no agent pin applies. None when the form is no longer usable.
    """
    if row.kind != "watch_credential" or row.mcp_server_url is None:
        raise ValueError("Not a watch key form")
    async with session_factory() as session, session.begin():
        consumed = await credential_requests.consume_credential_request(
            session, token=row.token, now=now
        )
        if consumed is None:
            return None
        await save_watch_credential(
            session,
            tenant_id=consumed.tenant_id,
            owner_account_id=consumed.account_id,
            server_url=str(consumed.mcp_server_url),
            token_encrypted=encrypt_token(fernet, value),
            now=now,
        )
        await credential_requests.set_credential_request_outcome(
            session, token=consumed.token, outcome="applied"
        )
        return consumed


async def begin_oauth_submit(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    row: CredentialRequestRow,
    agent: BetaManagedAgentsAgent | None,
    app_root_url: str,
    now: datetime,
    location_verified: bool = False,
) -> tuple[CredentialRequestRow | None, McpOAuthFlowRow | None]:
    """Consume and mint atomically; completion's vault/MCP pin checks stay there."""
    async with session_factory() as session, session.begin():
        consumed = await consume_form_unless_pinned(
            session, row=row, agent=agent, now=now, location_verified=location_verified
        )
        flow = (
            await begin_mcp_oauth_flow(
                session, request=consumed, app_root_url=app_root_url, now=now
            )
            if consumed is not None
            else None
        )
        return consumed, flow


async def write_mcp_submit(
    client: AsyncAnthropic,
    *,
    session_factory: async_sessionmaker[AsyncSession],
    row: CredentialRequestRow,
    fernet: MultiFernet | None,
    value: str,
    replace_allowed: bool,
    jwt_secret: bytes,
    public_url: str,
    now: datetime,
    connect: Callable[..., Awaitable[None]] = connect_mcp_server_with_token,
) -> None:
    """Attach, publish, then vault-write after the adapter's token probe.

    The connector retains its lock and fresh replacement checks; exceptions
    reach the same platform audit/receipt boundary. The callback retains the
    adapter's connector port.
    """
    assert row.mcp_server_url is not None
    await connect(
        client,
        sessionmaker=session_factory,
        fernet=fernet,
        tenant_id=row.tenant_id,
        agent_id=row.agent_id,
        account_id=row.account_id,
        server_name=row.target,
        mcp_server_url=row.mcp_server_url,
        token=value,
        replace_allowed=replace_allowed,
        jwt_secret=jwt_secret,
        public_url=public_url,
        now=now,
    )


async def write_repo_submit(
    session: AsyncSession,
    *,
    row: CredentialRequestRow,
    ma_secret_ref: str,
    proof: RepoAccessProof,
) -> None:
    raise ValueError("GitHub repository access requires a GitHub App grant.")


async def write_skill_repo_submit(
    session: AsyncSession,
    *,
    row: CredentialRequestRow,
    ma_secret_ref: str,
    proof: RepoAccessProof,
) -> frozenset[str]:
    raise ValueError("GitHub repository access requires a GitHub App grant.")


async def prepare_mcp_submit(
    *,
    decide: Callable[[], Awaitable[McpConnectDecision]],
    clock: Callable[[], datetime],
) -> tuple[McpConnectDecision, datetime]:
    """Snapshot the live platform replacement decision before opening the consume.

    Adapters inject their decision helper unchanged. A refused replacement
    still spends the form and receives the platform's existing receipt.
    """
    decision = await decide()
    return decision, clock()


CREDENTIAL_CARD_DEADLINE_SECONDS = 90.0
STILL_SAVING_NOTICE = "Still saving; we'll update this card when it finishes."


@dataclass
class CredentialSaveAttempt:
    """A policy refusal remains terminal even inside a guarded external save."""

    token: str
    active: bool = True
    retry_allowed: bool = True
    failure_reason: str | None = None
    card_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    notice_task: asyncio.Task[None] | None = None


_ACTIVE_SAVE_ATTEMPT: ContextVar[CredentialSaveAttempt | None] = ContextVar(
    "credential_save_attempt", default=None
)


@asynccontextmanager
async def credential_card_edit(row: CredentialRequestRow, state: CardState) -> AsyncIterator[None]:
    """Serialize deadline notices with receipts; a final receipt stops the notice."""
    attempt = _ACTIVE_SAVE_ATTEMPT.get()
    if attempt is None or not attempt.active or attempt.token != row.token:
        yield
        return
    async with attempt.card_lock:
        if state != "received" and attempt.notice_task is not None:
            attempt.notice_task.cancel()
        yield


def note_credential_save_failure(
    row: CredentialRequestRow, outcome: ConfigurationChange | None
) -> None:
    """Keep the adapter's safe partial-progress receipt on its retry card."""
    attempt = _ACTIVE_SAVE_ATTEMPT.get()
    if (
        attempt is not None
        and attempt.active
        and attempt.token == row.token
        and outcome is not None
    ):
        attempt.failure_reason = (
            f"{render_change_confirmation(outcome)}\nTry again using the same form."
        )


@asynccontextmanager
async def guard_credential_save(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    row: CredentialRequestRow,
    edit_retry: Callable[[CredentialRequestRow, str], Awaitable[None]],
    edit_pending: Callable[[CredentialRequestRow, str], Awaitable[None]],
    deadline_seconds: float | None = None,
) -> AsyncIterator[CredentialSaveAttempt]:
    """Replace the saving placeholder at the deadline without cancelling work.

    Keep the form consumed while the save continues; only a finished failure
    releases it. Slow skill imports can complete after the notice. Adapters
    serialize notices with final receipts via credential_card_edit. Public
    reasons are fixed strings; exceptions can contain submitted secrets.
    """
    attempt = CredentialSaveAttempt(token=row.token)
    active_token = _ACTIVE_SAVE_ATTEMPT.set(attempt)
    reason = "Saving did not finish; some changes may have been saved. Try again."
    cancelled = False

    async def notice() -> None:
        await asyncio.sleep(
            CREDENTIAL_CARD_DEADLINE_SECONDS if deadline_seconds is None else deadline_seconds
        )
        try:
            await edit_pending(row, STILL_SAVING_NOTICE)
        except Exception as err:
            structlog.get_logger().warning(
                "credential_submit.notice_failed", kind=row.kind, err_type=type(err).__name__
            )

    attempt.notice_task = asyncio.create_task(notice())
    try:
        yield attempt
    except asyncio.CancelledError:
        cancelled = True
    except Exception as err:
        structlog.get_logger().warning(
            "credential_submit.save_failed", kind=row.kind, err_type=type(err).__name__
        )
    finally:
        attempt.notice_task.cancel()
        with suppress(asyncio.CancelledError):
            await attempt.notice_task
        attempt.active = False
        _ACTIVE_SAVE_ATTEMPT.reset(active_token)
        retry = None
        try:
            async with session_factory() as session, session.begin():
                current = await credential_requests.peek_credential_request(
                    session, token=row.token
                )
                if current is not None and (attempt.retry_allowed or current.outcome is None):
                    outcome = current.outcome
                    if outcome in (None, "token_rejected", "write_failed"):
                        reason = attempt.failure_reason or reason
                        if outcome == "token_rejected":
                            target = (
                                "read the requested repo"
                                if row.kind in ("repo", "skill_repo")
                                else "access the requested service"
                            )
                            reason = f"That token was rejected: it cannot {target}. Try again."
                        retry = await credential_requests.release_failed_credential_request(
                            session, row=row, outcome=outcome or "write_failed"
                        )
        except Exception as err:
            retry = None
            structlog.get_logger().warning(
                "credential_submit.finalize_failed", kind=row.kind, err_type=type(err).__name__
            )
            await edit_pending(row, "Saving could not be confirmed. Ask Daimon for a new form.")
        if retry is not None:
            await edit_retry(retry, reason)
    if cancelled:
        raise asyncio.CancelledError
