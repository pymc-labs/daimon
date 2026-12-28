"""What a signed server lists for one person only is on no page of another's, an admin's too."""

from __future__ import annotations

import uuid

from daimon.core.connections import calls
from daimon.core.connections.model import Person
from daimon.core.stores.accounts import get_account
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_platform_principal
from daimon.testing.shared_connections import PeopleServer, share_people_server, tool
from daimon.testing.shared_helpers import settings as make_settings
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import OWN, agent_client, agent_people, make_admin, sign_in_token

BASE = "/api/integrations/connections"


async def test_no_page_shows_one_persons_tools_to_another(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    factory = db_session_factory
    agents, admin, member = await agent_people(db_session)
    people: dict[uuid.UUID, Person] = {}
    async with factory.begin() as session:
        tenant = await get_tenant(session, admin.tenant_id)
        for who, user in ((admin, "u-admin"), (member, "u-member")):
            await make_platform_principal(
                session, platform=tenant.platform, external_id=user, tenant=tenant,
                account=await get_account(session, who.account_id),
            )  # fmt: skip
            people[who.account_id] = Person(
                tenant.id, who.account_id, tenant.platform, user, tenant.external_id
            )
    await make_admin(factory, admin)
    server = PeopleServer(
        [tool("find_page", reads=True), tool("read_pay", reads=True)],
        only={"read_pay": "u-member"},
    )
    records = await share_people_server(
        factory, make_settings(), tenant_id=tenant.id, server=server
    )
    await calls.record(
        factory, people[member.account_id], connection_key="records",
        connection_id=records.conn.id, tool="read_pay", reason="ran",
    )  # fmt: skip
    extra = {"settings": records.deps.settings, "connections": records.deps}
    pages = (
        f"{BASE}/{records.conn.id}", f"{BASE}/calls", "/api/agents/ag_w/tool-rules",
        "/api/workflows/catalog", "/api/admin/audit",
    )  # fmt: skip
    tokens = [await sign_in_token(factory, who) for who in (admin, member)]
    async with (
        agent_client(agents, tenant.id, factory, tokens[0], **extra) as a,
        agent_client(agents, tenant.id, factory, tokens[1], **extra) as m,
    ):
        refused = await a.put(
            f"{BASE}/{records.conn.id}/tools", json={"levels": {"read_pay": "none"}}, headers=OWN
        )
        done = await a.put(
            f"{BASE}/{records.conn.id}/tools", json={"levels": {"find_page": "none"}}, headers=OWN
        )
        for down in (False, True):
            server.down = down
            read = {page: await a.get(page) for page in pages}
            hers = {page: (await m.get(page)).text for page in (pages[0], pages[3])}
            assert all(got.status_code == 200 for got in read.values()), read
            for secret in ("read_pay", "instructions for u-member"):
                assert not [p for p, got in read.items() if secret in got.text], "not his to read"
            assert [p for p, text in hers.items() if "read_pay" in text] == (
                [] if down else list(hers)
            ), "her own tools are hers to read, while the server can say so"
    assert refused.status_code == 422, refused.text
    assert done.status_code == 200, done.text
