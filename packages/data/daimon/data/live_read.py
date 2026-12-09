"""An add-on's live read: fetched from the outside tool, decided after the fetch, recorded,
and only then let out.

The caller has already chosen the binding (``LiveRead.binding``): the family's connection
and namespace from the workspace's file and the operator's settings for them. It learns who
asks at that tool from the asker's facts (``asker_at``). ``live_call`` then:

1. builds the adapter and fetches into a buffer nothing can see, within ``seconds``. An
   adapter that raises or runs out of time lets nothing out; it is logged by the family, the
   tool and the error's kind, never its message or content;
2. keeps each item that keeps to the interface (``checked``) and drops the rest, counted;
3. in one short transaction, opens the audience's read context with no stored record
   (``open_for``), which reads the facts of everyone it decides for in one statement, and
   checks it. When the family's binding or the asker's account at the tool changed during
   the fetch, the items came from elsewhere or are someone else's: all are dropped
   (``discarded``). Otherwise each item is decided by the one predicate under those facts
   (``readable``), so a group or reader line changed meanwhile is simply applied. The
   receipt is written and committed in that transaction;
4. returns what it let out (``Shown``). Nothing fetched is returned before the commit.
"""

from __future__ import annotations

from collections.abc import Sequence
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
)
from daimon.core.extend import (
    CALL_SECONDS,
    MAX_ITEMS,
    BaseModel,
    Binding,
    FamilyDecl,
    Item,
    ReadCall,
)
from daimon.core.extend.conformance import check_items
from daimon.core.ids import AccountId, HolderKey, IdentityRef
from daimon.data.store import (
    CallReceipt,
    ReceiptItem,
    check_read_context,
    commit_with_receipt,
    open_for,
    stale_reads,
    write_read_receipt,
)
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.stdlib import BoundLogger, get_logger

__all__ = ["Asker", "LiveRead", "Shown", "asker_at", "checked", "live_call", "readable"]

log: BoundLogger = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class Asker:
    """Who asks, as the facts give them: their account in the workspace and their own
    account's subject at one outside tool (None: not resolved, or not linked there)."""

    account_id: AccountId | None
    subject: str | None


async def asker_at(engine: AsyncEngine, audience: AudienceContext, binding: Binding) -> Asker:
    """The asker of ``audience`` at the provider and namespace of ``binding``, from their
    facts now. A person holds at most one account there."""
    async with engine.connect() as conn, conn.begin():
        await scope(conn, audience.tenant_id)
        facts = await load_identity_facts(conn, audience.tenant_id, [audience.asker])
    return _asker(facts, audience, binding)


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
    ``nothing``, or ``discarded`` (the binding or who asks changed during the fetch). A
    ``failed`` read (the outside tool raised or ran out of time) wrote no receipt: the
    caller's wrapper writes it."""

    outcome: Literal["released", "nothing", "discarded", "failed"]
    items: tuple[Item, ...] = ()


async def live_call(engine: AsyncEngine, request: LiveRead) -> Shown:
    """Fetch, check, decide, record and commit one live read, in that order. Raises
    ``StaleRead`` when the audience expired or the directory moved past it (nothing is
    recorded), and ``ReceiptNotWritten`` when the receipt or its commit fails (nothing is
    let out)."""
    fetched = await _fetched(request)
    if fetched is None:
        return Shown("failed")
    kept, dropped = checked(request.family, fetched)
    if dropped:
        log.info(
            "addon_items_dropped", family=request.family.key, tool=request.tool, dropped=dropped
        )
    audience, call = request.audience, request.receipt
    async with stale_reads(), engine.connect() as conn:
        facts, epochs = await open_for(conn, audience, now=audience.use_time(), records=False)
        await check_read_context(conn)
        if _moved(request, facts):
            outcome, released = "discarded", []
        else:
            released = readable(kept, request.family, request.binding, facts, audience)
            outcome = "released" if released else "nothing"
        await write_read_receipt(
            conn,
            call,
            outcome=outcome,
            items=[why for _, why in released],
            epochs=epochs,
            file_revision=facts.revision,
        )
        await commit_with_receipt(conn, call)
    return Shown(outcome, tuple(item for item, _ in released))


async def _fetched(request: LiveRead) -> tuple[object, ...] | None:
    """What the outside tool returned, frozen, or None when it failed or ran out of time."""
    family = request.family
    call = ReadCall(request.args, request.asker.subject, request.audience.in_dm)
    try:
        with anyio.fail_after(request.seconds):
            adapter = family.make_adapter(request.binding)
            return tuple(await adapter.read(request.tool, call))
    # An add-on is code Daimon does not own: whatever it raises fails this call alone. Its
    # message may carry what it read, so only its kind is logged.
    except Exception as error:
        log.warning(
            "addon_read_failed", family=family.key, tool=request.tool, error=type(error).__name__
        )
        return None


def checked(family: FamilyDecl, fetched: Sequence[object]) -> tuple[tuple[Item, ...], int]:
    """The items that keep to the interface, in order, and how many were dropped: each item
    ``check_items`` refuses, alone or beside those kept before it (past a limit)."""
    kept: list[Item] = []
    for item in fetched:
        if (
            isinstance(item, Item)
            and len(kept) < MAX_ITEMS
            and not check_items(family, [*kept, item])
        ):
            kept.append(item)
    return tuple(kept), len(fetched) - len(kept)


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
