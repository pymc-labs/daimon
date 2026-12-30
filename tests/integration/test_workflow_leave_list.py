"""The whole of an admin's leave feed, with no agent and no money: the workflow lists the team's
linked work emails, reads who is on leave from the company data server, and saves the list."""

from __future__ import annotations

import json
import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
from aiohttp import web
from daimon.adapters.scheduler.daimon_actions import DaimonActionsClient
from daimon.adapters.scheduler.workflows import WorkflowEngine, run_once
from daimon.core.away import AwayKind
from daimon.core.company_emails import company_email_handlers
from daimon.core.stores import away, external_ids, workflow_runs
from daimon.core.stores.tenants import get_tenant
from daimon.core.workflows.action_step import ActionStepExecutor
from daimon.testing.asgi import asgi_lifespan
from daimon.testing.factories import make_account, make_ledger_entry, make_platform_principal
from daimon.testing.sim.discord import DiscordAPI
from sqlalchemy import text as sql

from packages.core.tests.test_signed_evidence import OTHER, OWNER

from .test_signed_read import ASKER, World, relay
from .test_signed_read import db_committing_engine as db_committing_engine
from .test_signed_read import db_committing_pool as db_committing_pool
from .test_signed_read import wire as wire
from .test_signed_read import world as world
from .test_workflow_action_data import _action, _node  # pyright: ignore[reportPrivateUsage]

NOW = datetime.now(UTC)
BY_HAND = "730000000000000009"
EMAILS = {ASKER: "asker@example.com", OTHER: "other@example.com"}
#: The people the first step lists, and the statuses the save step builds from the read.
PEOPLE = "steps.a.output.result.people"
STATUSES = (
    f"${{{{ steps.leave.output.result.rows.filter(r, r.email in {PEOPLE}).map(r, "
    f'{{"platform_user_id": {PEOPLE}[r.email], "kind": r.kind, '
    '"starts_at": r.starts, "ends_at": r.ends}) }}'
)
NODES: dict[str, Any] = {
    "a": {"kind": "action", "tool": "daimon-actions/company_emails", "next": "leave"},
    "leave": _node("tools/read", next="save"),
    "save": {
        "kind": "action",
        "tool": "daimon-mcp/replace_away_statuses",
        "args": {"source": "leave-feed", "statuses": STATUSES},
        "next": "end",
    },
    "end": {"kind": "finish"},
}


def _answer(*emails: str) -> web.Response:
    """What the data server says of who is away: these emails for the next two days."""
    rows = [
        {
            "email": email,
            "kind": "away",
            "starts": (NOW - timedelta(days=1)).isoformat(),
            "ends": (NOW + timedelta(days=2)).isoformat(),
        }
        for email in emails
    ]
    reply = {
        "jsonrpc": "2.0",
        "id": 9,
        "result": {
            "content": [{"type": "text", "text": "leave"}],
            "structuredContent": {"rows": rows},
        },
    }
    return relay._json_reply(json.dumps(reply).encode())


async def _team(world: World) -> None:
    """Both people have a work email linked; the admin who publishes is no one on the list."""
    async with world.sessions.begin() as db:
        tenant = await get_tenant(db, world.room.tenant_id)
        assert tenant is not None, "the workspace exists"
        other = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, tenant=tenant, account=other, platform="discord", external_id=OTHER
        )
        for account_id, user in ((world.admission.account_id, ASKER), (other.id, OTHER)):
            await external_ids.link(
                db,
                tenant_id=tenant.id,
                account_id=account_id,
                tie=external_ids.ExternalId(
                    external_ids.EMAIL,
                    EMAILS[user],
                    external_ids.IMPORTED,
                    platform="discord",
                    platform_user_id=user,
                ),
            )
        await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal("-200"))
        await away.set_own(
            db,
            tenant_id=tenant.id,
            platform="discord",
            platform_user_id=BY_HAND,
            kind=AwayKind.AWAY,
            starts_at=NOW - timedelta(hours=1),
            ends_at=NOW + timedelta(days=5),
            now=NOW,
        )


async def _saved(world: World) -> dict[str, str]:
    async with world.sessions() as db:
        found = await away.away_at(
            db,
            tenant_id=world.room.tenant_id,
            platform="discord",
            user_ids=[ASKER, OTHER, BY_HAND, "730000000000000007"],
            now=datetime.now(UTC),
        )
    return {user: kind.value for user, kind in found.items()}


async def _run(flow: Any, *replies: web.Response) -> list[tuple[str, str]]:
    flow.world.wire.replies.extend(replies)
    async with asgi_lifespan(flow.world.app):
        await flow.start()
        for _ in (*NODES, *replies):  # a pass runs one step, or tries it again
            await run_once(flow.engine)
            async with flow.world.sessions.begin() as db:  # The wait before a retry is over.
                await db.execute(
                    sql("UPDATE workflow_steps SET ready_at = :at WHERE status = 'ready'"),
                    {"at": datetime.now(UTC)},
                )
    async with flow.world.sessions() as db:
        steps = await workflow_runs.list_steps(db, flow.run_id)
    return [(s.node_id, s.status) for s in steps]


async def _leave_feed(world: World) -> Any:
    flow = await _action(world, nodes=NODES, author=OWNER)
    guild = world.discord.server
    discord = DiscordAPI(guild=guild.guild_id, owner=guild.owner_id)

    async def one_member(request: httpx.Request) -> httpx.Response | None:
        asked = re.search(r"/members/[0-9]+$|/roles$", request.url.path)
        return await discord.handle(request) if asked else None

    world.discord.before = one_member
    await _team(world)
    settings = world.deps.settings
    tools = DaimonActionsClient(flow.tools, company_email_handlers(world.sessions, settings))
    executor = ActionStepExecutor(world.sessions, settings, tools)
    return replace(
        flow, engine=WorkflowEngine(world.sessions, settings, {"action": executor}, owner="w1")
    )


async def test_an_admins_workflow_saves_who_is_away_and_never_loses_a_list_it_could_not_read(
    world: World,
) -> None:
    flow = await _leave_feed(world)
    done = [("a", "succeeded"), ("leave", "succeeded"), ("save", "succeeded")]

    stranger = "stranger@example.com"
    ran = await _run(flow, _answer(EMAILS[ASKER], EMAILS[OTHER], stranger))
    assert ran[:3] == done, f"the three steps ran with no balance: {ran}"
    assert await _saved(world) == {ASKER: "away", OTHER: "away", BY_HAND: "away"}, (
        "each linked person on the answer is saved, nobody for an email no one linked, "
        "and the status a person set by hand stays"
    )

    await _run(flow, _answer(EMAILS[ASKER]))
    assert await _saved(world) == {ASKER: "away", BY_HAND: "away"}, (
        "a person the answer no longer holds is removed, the one set by hand is not"
    )

    ran = await _run(flow, web.Response(status=500), web.Response(status=500))
    assert ran == [("a", "succeeded"), ("leave", "failed")], (
        f"once the read has no try left the run ends there, before the save: {ran}"
    )
    assert await _saved(world) == {ASKER: "away", BY_HAND: "away"}, "the list is as it was"
