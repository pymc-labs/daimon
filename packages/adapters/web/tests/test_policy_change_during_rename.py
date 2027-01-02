"""A web change of the access policy that meets an agent's rename is refused and keeps it."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from daimon.core.access_policy import ChannelRule
from daimon.core.permissions import with_channel_rule
from daimon.core.platform_names import ChannelSighting
from daimon.core.stores.access_policy import load_access_policy, policy_write_transaction
from daimon.core.stores.platform_names import upsert_channel_names
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.db import statements
from daimon.testing.hang_limit import hang_limit
from daimon.testing.policy_races import ASSISTANT, change_during_rename, stored_policy
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .conftest import WebClientFactory
from .test_admin_routes import _seed_selfhosted  # pyright: ignore[reportPrivateUsage]
from .test_channels_routes import _channels  # pyright: ignore[reportPrivateUsage]

BUSY = "Settings are being changed. Try again."
MOVED_ON = (
    "The access settings changed since you opened them. Open them again and make your change "
    "there. Nothing was changed."
)


@pytest.mark.parametrize(
    ("method", "path", "body", "words"),
    [
        ("PATCH", "/api/admin/settings", {"invokers": {"people": ["{member}"]}}, BUSY),
        ("PATCH", "/api/admin/settings", {"selfhosted_models": ["gw/a"]}, BUSY),
        (
            "POST",
            "/api/channels/c1/threads/clear",
            {"thread_id": "t1", "kind": "thread_rule"},
            MOVED_ON,
        ),
    ],
    ids=["who may use the agents", "self-hosted models", "thread rule"],
)
async def test_a_web_change_that_starts_during_a_rename_is_refused_and_keeps_it(
    web_client: WebClientFactory,
    db_clean: None,
    db_committing_engine: AsyncEngine,
    tmp_path: Path,
    method: str,
    path: str,
    body: dict[str, Any],
    words: str,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with _channels(web_client, sessions, tmp_path) as admin:
        tenant_id = admin.ws.tenant_id
        await _seed_selfhosted(sessions, tenant_id, "gw/a")
        async with sessions.begin() as db:
            thread = {"t1": ChannelSighting("planning", parent_id="c1")}
            await upsert_channel_names(db, tenant_id=tenant_id, platform="discord", names=thread)
            policy = await load_access_policy(db, tenant_id=tenant_id)
            ruled = with_channel_rule(policy, "t1", ChannelRule(readers="inside"))
            await seed_access_policy(db, tenant_id=tenant_id, policy=ruled)
        before, rev = await stored_policy(sessions, tenant_id)
        if "invokers" in body:
            body = {"invokers": {"people": [str(admin.member.id)]}}

        async def change() -> Any:
            shown = {}
            if path == "/api/admin/settings":  # the page read its settings before the rename ended
                shown = {"revision": (await admin.client.get(path)).json()["revision"]}
            return await admin.client.request(method, path, json=body | shown)

        got: Any = await change_during_rename(sessions, tenant_id, change)

    kept = before.model_copy(update={"agent_rules": ASSISTANT})
    now = await stored_policy(sessions, tenant_id)
    assert now == (kept, rev + 2), "helper's rule and its rename, nothing of the refused change"
    assert (got.status_code, got.json()) == (409, {"detail": words})


async def test_a_save_of_the_models_that_waits_for_another_change_is_refused(
    web_client: WebClientFactory,
    db_clean: None,
    db_committing_engine: AsyncEngine,
    tmp_path: Path,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    url = "/api/admin/settings"
    async with _channels(web_client, sessions, tmp_path) as admin:
        tenant_id = admin.ws.tenant_id
        await _seed_selfhosted(sessions, tenant_id, "gw/a")
        shown = (await admin.client.get(url)).json()["revision"]
        with statements(db_committing_engine) as sent:
            async with policy_write_transaction(sessions, tenant_id=tenant_id) as other:
                sent.clear()
                body = {"revision": shown, "selfhosted_models": ["gw/a"]}
                saving = asyncio.ensure_future(admin.client.patch(url, json=body))
                async with hang_limit("the save to ask for the policy's lock"):
                    while not any("pg_try_advisory_xact_lock" in statement for statement in sent):
                        assert not saving.done(), saving.result()
                        await asyncio.sleep(0)
                policy = await load_access_policy(other, tenant_id=tenant_id)
                ruled = with_channel_rule(policy, "c1", ChannelRule(readers="inside"))
                await seed_access_policy(other, tenant_id=tenant_id, policy=ruled)
            got = await saving
        after = (await admin.client.get(url)).json()

    assert (got.status_code, got.json()) == (409, {"detail": BUSY})
    assert after["selfhosted_models"]["allowed"] is None
