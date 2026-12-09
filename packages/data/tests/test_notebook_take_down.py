"""A published notebook's take-down in the change journal: the rows it writes and the one claim.

Real here: Postgres with the journal's migration and its row rule, and the data store's login.
"""

from __future__ import annotations

import uuid
from dataclasses import replace

from daimon.core.ids import ChangeId, IdentityRef
from daimon.core.notebooks import take_down as td
from daimon.testing.data_world import World
from daimon.testing.sources.chat_world import NOW, person
from sqlalchemy import text

MAKER = person("alice")
PLACE = td.Place(
    platform="discord", parent_channel_id="1", thread_id="2", account_id=uuid.uuid4(),
    user_id="3", agent_ma_id="agent_1", agent_name="Dan",
)  # fmt: skip


async def publish(world: World, link: str = "jti-1", slug: str = "q3") -> ChangeId:
    return await td.record_publication(world.engine, world.tenant_id, MAKER, slug, link, NOW)


async def own(world: World, pub: ChangeId, maker: IdentityRef = MAKER) -> td.Publication | None:
    async with world.engine.begin() as conn:
        return await td.own_publication(conn, world.tenant_id, pub, maker)


async def test_publication_row_and_claim_row_write_the_columns_the_page_names(world: World) -> None:
    pub = await publish(world)
    found = await own(world, pub)
    assert found is not None and found.claim is None
    async with world.engine.begin() as conn:
        ask = td.Ask(world.tenant_id, pub, MAKER, PLACE)
        first = await td.claim_undo(conn, ask, found, now=NOW, lease_until=NOW)
        second = await td.claim_undo(
            conn, replace(ask, place=None), found, now=NOW, lease_until=NOW
        )
        assert first is not None and second is None, "one claim at a time"
        rows = (
            await conn.execute(
                text(
                    "SELECT op, state, undo_how, target, undoes IS NOT NULL, settled_at IS NOT "
                    "NULL, after, outside - 'lease' - 'place', outside ? 'place', before IS NULL "
                    "FROM public.change_journal ORDER BY undoes IS NOT NULL"
                )
            )
        ).all()
    made = {"service": "notebook_host", "slug": "q3", "link": "jti-1"}
    assert [tuple(r) for r in rows] == [
        ("publish", "confirmed", "take_down", "q3", False, True, {"link": "jti-1"}, made, False,
         True),
        ("take_down", "intended", "none", "q3", True, False, None, made, True, True),
    ]  # fmt: skip
    claimed = await own(world, pub)
    assert claimed is not None and claimed.claim == td.Claim(first, "intended", None, PLACE)


async def test_another_person_or_workspace_finds_no_publication(world: World) -> None:
    pub = await publish(world)
    other = await world.other_workspace()
    async with world.engine.begin() as conn:
        assert await td.own_publication(conn, other, pub, MAKER) is None
        assert await td.tool_of(conn, other, pub, MAKER) is None
        assert await td.tool_of(conn, world.tenant_id, pub, person("bob")) is None
        assert await td.tool_of(conn, world.tenant_id, pub, MAKER) == td.TOOL
    assert await own(world, pub, person("bob")) is None
    assert await own(world, ChangeId(uuid.uuid4())) is None
    assert await own(world, pub) is not None
