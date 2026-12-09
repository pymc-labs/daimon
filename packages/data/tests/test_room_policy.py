"""Main's access policy is one decision, whoever reads its rows: main's loader (its ORM, its own
login) and the store's (its login, main's workspace views, in the read's transaction) give
equal policies, or both refuse with the same words, over a grid of the stored policy (with
backend lists of every shape), the audience mode at each of its tiers, and the room facts,
and on a second load in main's transaction after a change to a row it reads on every load.

What this proves is that the store's path equals main's path. What main's path decides for
each row is proven in main's own tests (`packages/core/tests/stores/test_access_policy.py`,
`test_automatic_channel_rules.py`)."""

from __future__ import annotations

import contextlib
import itertools
import json
import re
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from daimon.core.access_policy import AccessPolicyUnreadable, TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.channel_audience import mode_from_rows
from daimon.core.features.deployment import env_features
from daimon.core.ids import TenantId
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.data.store import load_room_policy
from daimon.testing.data_world import DataDb
from pydantic import JsonValue
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

#: Valid JSON nested 300 deep, as a column may hold it.
DEEP_TEXT = "[" * 300 + "0" + "]" * 300
DEEP: JsonValue = json.loads(DEEP_TEXT)
#: Each stored policy row (its payload, its backend list as stored, and whether an admin chose
#: it): none, rules, roles, other backends, rows that cannot be used, a backend list of each
#: shape, chosen or not, and a key the policy ignores holding JSON nested deep.
STORED: dict[str, tuple[str, JsonValue, bool] | None] = {
    "none": None,
    "rules": ('{"channel_rules": {"202": {"readers": "inside"}}}', ["anthropic"], False),
    "roles": ('{"invoker_role_ids": ["901"]}', ["anthropic"], False),
    "backends": ("{}", ["anthropic", "openai"], True),
    "bad field": ('{"typo_ids": []}', ["anthropic"], False),
    "backends in the policy": ('{"enabled_backends": ["openai"]}', ["anthropic"], False),
    "json null": ("null", ["anthropic"], False),
    "chosen object": ("{}", {"anthropic": True}, True),
    "chosen null": ("{}", None, True),
    "unchosen null": ("{}", None, False),
    "unchosen object": ("{}", {"anthropic": True}, False),
    "chosen unknown": ("{}", ["nope"], True),
    "chosen string": ("{}", "anthropic", True),
    "chosen deep": ("{}", DEEP, True),
    "unchosen deep": ("{}", DEEP, False),
    "ignored deep": (f'{{"member_guest_ids": {DEEP_TEXT}}}', ["anthropic"], False),
}
#: The audience mode at each tier: the deployment's (the environment), the workspace's row,
#: and a row of another tier, which neither reads.
MODES: dict[str, tuple[str | None, str | None, str | None]] = {
    "unset": (None, None, None),
    "off": (None, "off", None),
    "shadow": (None, "shadow", None),
    "on": (None, "on", None),
    "deployment on": ("on", None, None),
    "deployment shadow, workspace on": ("shadow", "on", None),
    "deployment locked off, workspace on": ("off:locked", "on", None),
    "an agent's row on": (None, None, "on"),
}
FACTS = ("missing", "expired", "fresh")


@dataclass(frozen=True, slots=True)
class Cell:
    stored: str
    mode: str
    facts: str
    platform: str


#: Rows decided by their backend list alone, before any mode or fact is read: two modes do.
SHAPES = frozenset(s for s in STORED if s.startswith(("chosen", "unchosen")))
#: Rows refused for the stored payload alone, before any mode, fact or platform is read: one
#: cell does.
REFUSED_AS_STORED = frozenset({"bad field", "backends in the policy", "json null"})


def grid() -> Iterator[Cell]:
    """Every cell on a Discord server (a backend list's shape with the hold off and on, a row
    refused as stored with the hold on), and each other stored row on a Slack workspace with
    the hold on and fresh facts (roles and the hold apply only on Discord)."""
    for stored, mode, facts in itertools.product(STORED, MODES, FACTS):
        if stored in REFUSED_AS_STORED:
            if (mode, facts) == ("on", "fresh"):
                yield Cell(stored, mode, facts, "discord")
        elif stored not in SHAPES or (mode in ("off", "on") and facts == "fresh"):
            yield Cell(stored, mode, facts, "discord")
    for stored in STORED:
        if stored not in REFUSED_AS_STORED:
            yield Cell(stored, "on", "fresh", "slack")


def _cell_id(cell: Cell) -> str:
    return re.sub(r"[^a-z0-9]+", "_", f"{cell.stored} {cell.mode} {cell.facts} {cell.platform}")


#: One cell of each kind of answer, so an equal pair is never two empty ones.
KINDS: dict[Cell, str] = {
    Cell("bad field", "on", "fresh", "discord"): "refused",
    Cell("none", "off", "fresh", "discord"): "open",
    Cell("rules", "off", "fresh", "discord"): "stored rules",
    Cell("none", "on", "fresh", "discord"): "automatic rules",
    Cell("none", "on", "missing", "discord"): "facts missing",
}


async def _workspace(owner: AsyncEngine, cell: Cell) -> TenantId:
    """A workspace with ``cell``'s rows, written by main's own login."""
    tenant_id = TenantId(uuid.uuid4())
    now = datetime.now(UTC)
    _, workspace, agent = MODES[cell.mode]
    async with AsyncSession(owner) as main, main.begin():
        await main.execute(
            text("INSERT INTO tenants (id, platform, external_id) VALUES (:i, :p, :e)"),
            {"i": tenant_id, "p": cell.platform, "e": str(tenant_id)},
        )
        stored = STORED[cell.stored]
        if stored is not None:
            policy, backends, explicit = stored
            await main.execute(
                text(
                    "INSERT INTO tenant_access_policies (tenant_id, policy, enabled_backends, "
                    "enabled_backends_explicit) VALUES (:t, CAST(:p AS jsonb), "
                    "CAST(:b AS jsonb), :x)"
                ),
                {"t": tenant_id, "p": policy, "b": json.dumps(backends), "x": explicit},
            )
        for target, value in ((FeatureTarget("workspace"), workspace),
                              (FeatureTarget("agent", agent_id="agt"), agent)):  # fmt: skip
            if value is not None:
                await set_feature_value(
                    main, tenant_id=tenant_id, target=target, key="audience_hold",
                    value=value, set_by=None, surface="chat",
                )  # fmt: skip
        if cell.facts != "missing":
            until = now + (timedelta(hours=1) if cell.facts == "fresh" else -timedelta(minutes=1))
            rooms = {
                "201": StoredRoom(RoomFacts(contained=True, narrow=True)),
                "202": StoredRoom(RoomFacts(contained=False, narrow=False)),
                "301": StoredRoom(RoomFacts(contained=True, narrow=False), parent_id="201"),
            }
            await publish_facts(
                main, tenant_id=tenant_id, rooms=rooms, now=now - timedelta(hours=2),
                fresh_until=until,
            )  # fmt: skip
    return tenant_id


type Outcome = tuple[str, TenantAccessPolicy | str, object]


def _policy(policy: TenantAccessPolicy) -> Outcome:
    """The policy whole: its `==` leaves out the rules computed from room facts, so they are
    compared here too."""
    computed = (
        policy.automatic_channel_rules,
        policy.automatic_unknown_narrow,
        policy.automatic_facts_missing,
    )
    return ("policy", policy, (policy.model_dump(), computed))


async def _by_main(owner: AsyncEngine, tenant_id: TenantId) -> Outcome:
    try:
        async with AsyncSession(owner) as main, main.begin():
            return _policy(await load_access_policy(main, tenant_id=tenant_id))
    except AccessPolicyUnreadable as exc:
        return ("refused", str(exc), None)


async def _by_store(store: AsyncEngine, tenant_id: TenantId) -> Outcome:
    try:
        async with store.begin() as conn:
            now = datetime.now(UTC)
            policy = await load_room_policy(conn, tenant_id, now=now, resolve_mode=mode_from_rows)
            return _policy(policy)
    except AccessPolicyUnreadable as exc:
        return ("refused", str(exc), None)


#: A change, in main's transaction between two of its loads, to a row main reads on every load:
#: the second load sees it, as a store read after it commits does.
AGAIN: dict[str, str] = {
    "the server's id is the role": "UPDATE tenants SET external_id = '901' WHERE id = :t",
    "the policy names a role": (
        'UPDATE tenant_access_policies SET policy = \'{"invoker_role_ids": ["901"]}\'::jsonb '
        "WHERE tenant_id = :t"
    ),
    "the chosen backends are an object": (
        "UPDATE tenant_access_policies SET enabled_backends = '{\"anthropic\": true}'::jsonb, "
        "enabled_backends_explicit = true WHERE tenant_id = :t"
    ),
    "backends nobody chose nest deep": (
        f"UPDATE tenant_access_policies SET enabled_backends = '{DEEP_TEXT}'::jsonb, "
        "enabled_backends_explicit = false WHERE tenant_id = :t"
    ),
    "the policy is removed": "DELETE FROM tenant_access_policies WHERE tenant_id = :t",
}


async def _by_main_again(owner: AsyncEngine, tenant_id: TenantId, change: str) -> Outcome:
    """Main's second load in one transaction, after ``change``, which then commits."""
    async with AsyncSession(owner) as main, main.begin():
        with contextlib.suppress(AccessPolicyUnreadable):
            await load_access_policy(main, tenant_id=tenant_id)
        await main.execute(text(AGAIN[change]), {"t": tenant_id})
        main.expire_all()
        try:
            return _policy(await load_access_policy(main, tenant_id=tenant_id))
        except AccessPolicyUnreadable as exc:
            return ("refused", str(exc), None)


async def test_a_second_load_after_a_change_is_the_stores_read_of_it(data_db: DataDb) -> None:
    """Main's second load in a transaction, after a change to the stored row or to the
    workspace its roles are checked against, gives what the store reads once that change
    commits: neither is answered from what the first load read."""
    owner = data_db.engine(data_db.template.migrate_role, connections=1)
    store = data_db.engine(connections=1)
    differ: list[tuple[Cell, str, Outcome, Outcome]] = []
    try:
        for stored, mode, change in itertools.product(
            ("none", "rules", "roles", "chosen object"), ("off", "on"), AGAIN
        ):
            cell = Cell(stored, mode, "fresh", "discord")
            tenant_id = await _workspace(owner, cell)
            by_main = await _by_main_again(owner, tenant_id, change)
            by_store = await _by_store(store, tenant_id)
            if by_main[0::2] != by_store[0::2] or by_main[1] != by_store[1]:
                differ.append((cell, change, by_main, by_store))
            async with owner.begin() as conn:  # the next workspace may take the role's id
                restore = "UPDATE tenants SET external_id = CAST(id AS text) WHERE id = :t"
                await conn.execute(text(restore), {"t": tenant_id})
    finally:
        await owner.dispose()
        await store.dispose()
    assert differ == [], differ[:3]


def test_the_grid_holds_a_cell_of_each_kind_of_answer() -> None:
    assert set(KINDS) <= set(grid())
    assert set(KINDS.values()) == {
        "refused",
        "open",
        "stored rules",
        "automatic rules",
        "facts missing",
    }


@pytest_asyncio.fixture(scope="module")
async def logins(data_db: DataDb) -> AsyncIterator[tuple[AsyncEngine, AsyncEngine]]:
    """Main's own login and the store's, shared by every cell of the grid."""
    owner = data_db.engine(data_db.template.migrate_role, connections=1)
    store = data_db.engine(connections=1)
    try:
        yield owner, store
    finally:
        await owner.dispose()
        await store.dispose()


@pytest.mark.parametrize("cell", [pytest.param(c, id=_cell_id(c)) for c in grid()])
async def test_main_and_the_store_load_one_policy(
    logins: tuple[AsyncEngine, AsyncEngine], monkeypatch: pytest.MonkeyPatch, cell: Cell
) -> None:
    """Main and the store give the cell the same policy, or the same refusal; a cell of
    `KINDS` gives its kind of answer."""
    deployment = MODES[cell.mode][0]
    if deployment is None:
        monkeypatch.delenv("DAIMON_FEATURES__AUDIENCE_HOLD", raising=False)
    else:
        monkeypatch.setenv("DAIMON_FEATURES__AUDIENCE_HOLD", deployment)
    env_features.cache_clear()
    owner, store = logins
    try:
        tenant_id = await _workspace(owner, cell)
        by_main, by_store = await _by_main(owner, tenant_id), await _by_store(store, tenant_id)
    finally:
        env_features.cache_clear()
    assert by_main[0::2] == by_store[0::2] and by_main[1] == by_store[1], (by_main, by_store)
    if cell in KINDS:
        assert (by_main[0] if by_main[0] == "refused" else _kind(by_main[1])) == KINDS[cell]


def _kind(policy: TenantAccessPolicy | str) -> str:
    assert isinstance(policy, TenantAccessPolicy)
    if policy.automatic_facts_missing:
        return "facts missing"
    if policy.automatic_unknown_narrow:
        return "automatic rules"
    return "stored rules" if policy.channel_rules else "open"
