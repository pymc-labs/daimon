"""What a signed server lists for one person only is on no page of another's, an admin's too."""

from __future__ import annotations

import uuid

import httpx
from daimon.core.authz import Subject
from daimon.core.connections import calls
from daimon.core.connections.model import Person
from daimon.core.platform_names import ChannelSighting
from daimon.core.stores import agent_tool_rules, connections, web_audit
from daimon.core.stores.accounts import get_account
from daimon.core.stores.platform_names import upsert_channel_names
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_platform_principal
from daimon.testing.shared_connections import PeopleServer, share_people_server, tool
from daimon.testing.shared_helpers import settings as make_settings
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import NOW, OWN, agent_client, agent_people, make_admin, sign_in_token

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
    for who in (admin, member):
        await make_admin(factory, who)
    server = PeopleServer(
        [tool(name, reads=True) for name in ("find_page", "read_pay", "list_pay")],
        only={"read_pay": "u-member", "list_pay": "u-member"},
    )
    records = await share_people_server(
        factory, make_settings(), tenant_id=tenant.id, server=server
    )
    await calls.record(
        factory, people[member.account_id], connection_key="records",
        connection_id=records.conn.id, tool="read_pay", reason="ran",
    )  # fmt: skip
    async with factory.begin() as session:
        for channel, key in ((None, "records/read_pay"), ("c1", "pay/read_pay")):
            await agent_tool_rules.set_rule(
                session, tenant_id=tenant.id, agent_id="ag_w", agent_name="helper",
                tool_key=key, channel_id=channel, server_url=records.conn.url,
                rule="deny", set_by="admin", actor=Subject(is_admin=True),
            )  # fmt: skip
        await web_audit.record(
            session, tenant_id=tenant.id, actor_account_id=member.account_id,
            action="Changed tool rule", target="helper", detail="records/read_pay", at=NOW,
        )  # fmt: skip
        await upsert_channel_names(
            session, tenant_id=tenant.id, platform=tenant.platform,
            names={"c1": ChannelSighting("general")},
        )  # fmt: skip
    spec = {
        "schema": "daimon.workflow/v1", "name": "Pay", "start": "a",
        "defaults": {"agent": "helper"},
        "nodes": {
            "a": {"kind": "action", "tool": "records/list_pay", "next": "f"},
            "f": {"kind": "finish"},
        },
    }  # fmt: skip
    extra = {"settings": records.deps.settings, "connections": records.deps}
    pages = (
        f"{BASE}/{records.conn.id}", f"{BASE}/calls", "/api/agents/ag_w/tool-rules",
        "/api/workflows/catalog", "/api/admin/audit", "/api/channels/c1/settings",
        "/api/channels/c1/history",
    )  # fmt: skip

    async def wrong_with_a_step(who: httpx.AsyncClient) -> list[str]:
        blank = {"from": "blank", "name": "Pay"}
        made = (await who.post("/api/workflows", json=blank, headers=OWN)).json()
        found = await who.post(
            f"/api/workflows/{made['id']}/validate", json={"spec": spec}, headers=OWN
        )
        return [error["code"] for error in found.json()["errors"]]

    tokens = [await sign_in_token(factory, who) for who in (admin, member)]
    async with (
        agent_client(agents, tenant.id, factory, tokens[0], with_turns=True, **extra) as a,
        agent_client(agents, tenant.id, factory, tokens[1], **extra) as m,
    ):
        refused = await a.put(
            f"{BASE}/{records.conn.id}/tools", json={"levels": {"read_pay": "none"}}, headers=OWN
        )
        done = await a.put(
            f"{BASE}/{records.conn.id}/tools", json={"levels": {"find_page": "none"}}, headers=OWN
        )
        checks = [await wrong_with_a_step(who) for who in (a, m)]
        for down in (False, True):
            server.down = down
            read = {page: await a.get(page) for page in pages}
            hers = {page: await m.get(page) for page in pages[:4]}
            assert all(got.status_code == 200 for got in read.values()), read
            masked = {page for page, got in read.items() if "tool not shown" in got.text}
            assert masked == {f"{BASE}/calls", *pages[2:3], *pages[4:]}, "each still lists its rows"
            for secret in ("read_pay", "list_pay", "instructions for u-member"):
                assert not [p for p, got in read.items() if secret in got.text], "not his to read"
            assert [p for p, got in hers.items() if "read_pay" in got.text] == (
                [] if down else list(hers)
            ), "her own tools are hers to read, while the server can say so"
            (hers_there,) = hers[pages[2]].json()["rules"]
            assert (hers_there["tool"] == "records/read_pay") is not down, "a rule on one too"
        rules = "/api/agents/ag_w/tool-rules"
        (rule,) = read[rules].json()["rules"]
        cleared = await a.put(
            rules, headers=OWN,
            json={"tool": rule["tool"], "rule": None, "expected_revision": rule["revision"]},
        )  # fmt: skip
        after = (await a.get(rules)).json()["rules"]
        (rule_there,) = read[pages[-2]].json()["tool_rules"]["rules"]
        there = await a.put(
            "/api/channels/c1/tool-rules", headers=OWN,
            json={
                "agent": rule_there["agent"], "tool": rule_there["tool"], "rule": None,
                "expected_revision": rule_there["revision"],
            },
        )  # fmt: skip
        trail = (await a.get("/api/admin/audit")).text
        # A handle that no rule here has: of another place, and one never given out.
        number = rule_there["tool"].rpartition(" ")[2]
        for where in (rules, "/api/channels/c1/tool-rules"):
            for handle in (f"records/tool not shown {number}0", "records/tool not shown"):
                gone = await a.put(
                    where, headers=OWN,
                    json={"agent": "helper", "tool": handle, "rule": "deny", "expected_revision": 0},
                )  # fmt: skip
                assert gone.status_code == 404 and "rule is not here" in gone.text, gone.text
        async with factory.begin() as session:
            await connections.withdraw_signed(session, declared=[])
        removed = await a.delete(f"{BASE}/{records.conn.id}", headers=OWN)
        left = {page: (await a.get(page)).text for page in pages}
    async with agent_client(
        agents, tenant.id, factory, tokens[0], settings=records.deps.settings, anthropic=None
    ) as alone:
        uses = await alone.get(f"{BASE}/calls")
    assert checks == [["not_connected"], []], "a workflow is checked with its maker's own tools"
    assert cleared.status_code == 200, cleared.text
    assert there.status_code == 200 and "read_pay" not in there.text, there.text
    assert [(r["tool"], r["rule"]) for r in after] == [(rule["tool"], None)], "the masked rule"
    assert "records/tool not shown" in trail and "read_pay" not in trail
    assert uses.status_code == 200 and "tool not shown" in uses.text, "with no way to ask it"
    assert "read_pay" not in uses.text
    assert refused.status_code == 422, refused.text
    assert removed.status_code == 422 and "stays here, turned off" in removed.text, removed.text
    assert '"remove":false' in left[pages[0]], "so nobody is offered it"
    assert [p for p in (pages[1], pages[4], pages[6]) if "tool not shown" not in left[p]] == []
    assert not [p for p, text in left.items() if "read_pay" in text], left
    assert done.status_code == 200, done.text
