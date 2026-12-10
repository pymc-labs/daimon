"""An add-on's live read: fetched from the outside tool, decided after the fetch, recorded,
and only then let out.

The caller has already chosen the binding (``LiveRead.binding``): the family's connection
and namespace from the workspace's file and the operator's settings for them. It learns who
asks at that tool from the asker's facts (``asker_at``), which also refuse, before anything is
fetched, a binding whose namespace or label groups cannot be written as holder keys.
``live_call`` then:

1. builds the adapter and fetches into a buffer nothing can see, within ``seconds``. A
   result of more than ``MAX_FETCHED_ITEMS`` is refused whole;
2. keeps each item whose shape keeps to the interface (``checked``) and drops the rest,
   counted;
3. in one short transaction, opens the audience's read context through the store's one read
   entry (``read_for``), which reads the facts of everyone it decides for in one statement
   and reads no stored record here. When the family's binding or the asker's account at the
   tool changed during
   the fetch, the items came from elsewhere or are someone else's: all are dropped
   (``discarded``). Otherwise each item is decided by the one predicate under those facts
   (``readable``), so a group or reader line changed meanwhile is simply applied, and only
   then are ``MAX_ITEMS`` and ``MAX_RESULT_BYTES`` applied, to what may be shown. Once the
   read entry's last check has passed, the receipt is written and committed in that
   transaction;
4. returns what it let out (``Shown``). Nothing fetched is returned before the commit.

The add-on receives the call's arguments, the asker's account at the tool, whether the room is
a direct chat and the binding's settings before the read opens: the release holds back what
comes in, and is no barrier on what the agent itself sends out.

``add_on_code`` is the one boundary around everything that runs an add-on's code or steps
over what it returned: its settings and argument models (their validators are its code), the
fetch, the shape check, counting, building keys and deciding. A failure inside it, whatever it
raises, lets nothing out: it is logged by the family, the tool and the exception's type,
never its message, which may carry what the outside tool returned, and raised as
``AddonFailed``, which the caller answers with its one failure line and a ``failed``
receipt. Cancellation passes through as it is.
"""

from __future__ import annotations

from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Literal

import anyio
from daimon.core.audience import (
    NOBODY_EXPR,
    AccessExpr,
    AudienceContext,
    FamilyBinding,
    IdentityFacts,
    decide,
    load_identity_facts,
    person_holder,
    scope,
    valid_holder,
)
from daimon.core.data_store.failures import log_failure
from daimon.core.extend import (
    CALL_SECONDS,
    MAX_FETCHED_ITEMS,
    BaseModel,
    Binding,
    FamilyDecl,
    Item,
    ReadCall,
)
from daimon.core.extend.conformance import check_items, shown_count
from daimon.core.ids import AccountId, HolderKey, IdentityRef, InvalidId
from daimon.data.store import (
    CallReceipt,
    ReceiptItem,
    commit_with_receipt,
    read_for,
    stale_reads,
    write_read_receipt,
)
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.stdlib import BoundLogger, get_logger

__all__ = [
    "AddonFailed",
    "Asker",
    "LiveRead",
    "Shown",
    "add_on_code",
    "asker_at",
    "checked",
    "live_call",
    "readable",
]

log: BoundLogger = get_logger(__name__)


class AddonFailed(Exception):
    """A call into an add-on's code, or a step over what it returned, failed. It carries
    nothing of the failure: ``add_on_code`` logged its kind."""


class _TooMany(Exception):
    """A result of more than ``MAX_FETCHED_ITEMS``: refused whole, never cut short."""


@contextmanager
def add_on_code(family: FamilyDecl, tool: str) -> Generator[None]:
    """The boundary around one step of a call of ``family``'s ``tool`` that runs the add-on's
    code or reads what it returned. Any ``Exception`` inside is logged as
    ``addon_read_failed`` by the family, the tool and the exception's type (`log_failure`), and
    raised as ``AddonFailed`` with no message and its context suppressed, so no traceback prints
    the original. A ``BaseException`` (cancellation) is not caught."""
    try:
        yield
    except Exception as error:
        log_failure(log, "addon_read_failed", error, level="warning", family=family.key, tool=tool)
        raise AddonFailed from None


@dataclass(frozen=True, slots=True)
class Asker:
    """Who asks, as the facts give them: their account in the workspace and their own
    account's subject at one outside tool (None: not resolved, or not linked there)."""

    account_id: AccountId | None
    subject: str | None


async def asker_at(
    engine: AsyncEngine, audience: AudienceContext, family: FamilyDecl, binding: Binding
) -> Asker | None:
    """The asker of ``audience`` at the provider and namespace of ``binding``, from their
    facts now; a person holds at most one account there. None when no decision on the
    family's items could be written here (``_keyable``): nothing is fetched then."""
    async with engine.connect() as conn, conn.begin():
        await scope(conn, audience.tenant_id)
        facts = await load_identity_facts(conn, audience.tenant_id, [audience.asker])
    return _asker(facts, audience, binding) if _keyable(facts, family, binding) else None


def _keyable(facts: IdentityFacts, family: FamilyDecl, binding: Binding) -> bool:
    """Whether an owner at the binding's provider and namespace, and each group the file names
    for the family's labels, can be written as a holder key. The file does not limit a
    namespace or a group's name, and a key that fails later would fail on an outside record."""
    try:
        owner = person_holder(IdentityRef(binding.provider, binding.namespace, "owner"))
    except InvalidId:
        return False
    groups = (group for label in family.labels for group in facts.readers_of(family.key, label))
    return all(valid_holder(key) for key in (owner, *groups))


def _asker(facts: IdentityFacts, audience: AudienceContext, binding: Binding) -> Asker:
    link = facts.account_at(audience.asker, binding.provider, binding.namespace)
    return Asker(facts.accounts.get(audience.asker), None if link is None else link.subject)


@dataclass(frozen=True, slots=True)
class LiveRead:
    """One call of an add-on's read tool, with everything the product chose before it."""

    audience: AudienceContext
    family: FamilyDecl
    tool: str
    args: BaseModel
    """The call's arguments, validated with the tool's model."""
    binding: Binding
    """The binding the product chose for the verified workspace."""
    asker: Asker
    """Who asked, when the binding was chosen (``asker_at``)."""
    receipt: CallReceipt
    seconds: float = CALL_SECONDS
    """How long building the adapter and reading may take."""


@dataclass(frozen=True, slots=True)
class Shown:
    """What one live read let out, once its receipt committed: ``released`` with its items,
    ``nothing``, or ``discarded`` (the binding or who asks changed during the fetch)."""

    outcome: Literal["released", "nothing", "discarded"]
    items: tuple[Item, ...] = ()


async def live_call(engine: AsyncEngine, request: LiveRead) -> Shown:
    """Fetch, check, decide, record and commit one live read, in that order. Raises
    ``AddonFailed`` when a step inside ``add_on_code`` fails (nothing is recorded: the
    caller's wrapper writes ``failed``), ``StaleRead`` when the directory, main's facts or the
    per-room rule moved past the audience (nothing is recorded), and ``ReceiptNotWritten``
    when the receipt or its commit fails (nothing is let out)."""
    with add_on_code(request.family, request.tool):
        kept = await _kept(request)
    audience, call = request.audience, request.receipt
    async with stale_reads(), engine.connect() as conn:
        async with read_for(conn, audience, clock=audience.use_time) as opened:
            with add_on_code(request.family, request.tool):
                outcome, released = _decided(request, kept, opened.facts)
        await write_read_receipt(
            conn,
            call,
            outcome=outcome,
            items=[why for _, why in released],
            epochs=opened.epochs,
            file_revision=opened.facts.revision,
        )
        await commit_with_receipt(conn, call)
    return Shown(outcome, tuple(item for item, _ in released))


async def _kept(request: LiveRead) -> tuple[Item, ...]:
    """The fetched items whose shape keeps to the interface. Raises when the outside tool
    raises or runs out of time, and ``_TooMany`` past ``MAX_FETCHED_ITEMS``."""
    family = request.family
    call = ReadCall(request.args, request.asker.subject, request.audience.in_dm)
    with anyio.fail_after(request.seconds):
        adapter = family.make_adapter(request.binding)
        fetched = tuple(await adapter.read(request.tool, call))
    if len(fetched) > MAX_FETCHED_ITEMS:
        raise _TooMany
    kept, dropped = checked(family, fetched)
    if dropped:
        log.info("addon_items_dropped", family=family.key, tool=request.tool, dropped=dropped)
    return kept


def checked(family: FamilyDecl, fetched: Sequence[object]) -> tuple[tuple[Item, ...], int]:
    """The items whose own shape keeps to the interface (``check_items``), in order, and how
    many were dropped. The limits on what is shown apply after the access check."""
    kept = tuple(
        item for item in fetched if isinstance(item, Item) and not check_items(family, [item])
    )
    return kept, len(fetched) - len(kept)


type _Decided = tuple[Literal["released", "nothing", "discarded"], list[tuple[Item, ReceiptItem]]]


def _decided(request: LiveRead, kept: Sequence[Item], facts: IdentityFacts) -> _Decided:
    """The outcome and what is let out under ``facts``, within the limits on what is shown."""
    if _moved(request, facts):
        return "discarded", []
    found = readable(kept, request.family, request.binding, facts, request.audience)
    shown = found[: shown_count([item for item, _ in found])]
    return ("released" if shown else "nothing"), shown


def readable(
    items: Sequence[Item],
    family: FamilyDecl,
    binding: Binding,
    facts: IdentityFacts,
    audience: AudienceContext,
) -> list[tuple[Item, ReceiptItem]]:
    """The items everyone ``audience`` reaches may read under ``facts``, each with why, by
    the one predicate. An owned item is held by its owner's account at the binding's provider
    and namespace, never another provider's; a shared one by the groups the file names for
    its label, or by nobody when it names none."""
    whole = facts.widened(audience)
    if whole.room_readers is None:
        return []
    readers = [reader.held for reader in whole.room_readers]
    found: list[tuple[Item, ReceiptItem]] = []
    for item in items:
        expr, why = _held_by(item, family, binding, facts)
        if decide(expr, whole.held, readers):
            found.append((item, why))
    return found


def _held_by(
    item: Item, family: FamilyDecl, binding: Binding, facts: IdentityFacts
) -> tuple[AccessExpr, ReceiptItem]:
    if item.owner is not None:
        owner = person_holder(IdentityRef(binding.provider, binding.namespace, item.owner))
        why = ReceiptItem(item.ref, "owner", owner_account_id=_account_holding(facts, owner))
        return AccessExpr.of([owner]), why
    label = item.shared or ""
    groups = facts.readers_of(family.key, label)
    expr = AccessExpr.of(sorted(groups)) if groups else NOBODY_EXPR
    return expr, ReceiptItem(item.ref, "label", label=label)


def _account_holding(facts: IdentityFacts, holder: HolderKey) -> AccountId | None:
    """The account of the person these facts give ``holder``, if any."""
    holders = (who for who, held in facts.keys.items() if holder in held)
    return next((facts.accounts[who] for who in holders if who in facts.accounts), None)


def _moved(request: LiveRead, facts: IdentityFacts) -> bool:
    """Whether the family's binding, or who asks here or at the tool, is not what the binding
    was chosen with."""
    binding = request.binding
    where = FamilyBinding(binding.connection, binding.namespace)
    return (
        facts.families.get(request.family.key) != where
        or _asker(facts, request.audience, binding) != request.asker
    )
