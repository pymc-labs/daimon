"""An agent may use connections until whoever may change it turns that off (`agent_connections`)."""

from __future__ import annotations

import uuid
from typing import get_args

import pytest
from daimon.core.admin_actions import DelegatedAction
from daimon.core.channel_changes import ChannelChangeRefused
from daimon.core.features.registry import DEFAULT
from daimon.core.features.service import FeatureActor, change_feature, change_refusal
from daimon.core.features.snapshot import FeaturePlace, feature_in
from daimon.core.stores.domain import ChangeSurface, FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_tenant
from daimon.testing.shared_helpers import settings as _settings
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

KEY = "agent_connections"


def _actor(who: str, tenant_id: uuid.UUID, surface: ChangeSurface) -> FeatureActor:
    async def admin_for(action: DelegatedAction | None) -> bool:
        return who in ("server admin", "agent key") or (
            who == "daimon admin" and action is not None
        )

    async def owns(_: str) -> bool:
        return who == "owner"

    return FeatureActor(
        tenant_id, None, surface, None, admin_for,
        owns_agent=owns, via_agent_key=who == "agent key",
    )  # fmt: skip


@pytest.mark.parametrize("surface", get_args(ChangeSurface))
@pytest.mark.parametrize(
    ("who", "may"),
    [
        ("server admin", True),
        ("daimon admin", True),
        ("owner", True),
        ("agent key", False),
        ("member", False),
    ],
)
async def test_who_may_turn_it_on_and_off(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    surface: ChangeSurface,
    who: str,
    may: bool,
) -> None:
    tenant = await make_tenant(db_session)
    await set_feature_value(
        db_session, tenant_id=tenant.id, target=FeatureTarget("workspace"), key="connections",
        value="on", set_by=None, surface="cli",
    )  # fmt: skip
    await db_session.commit()
    settings, actor = _settings(), _actor(who, tenant.id, surface)
    place = FeaturePlace(tenant.id, "discord", agent_id="agent_1")
    found = await feature_in(db_session, settings, place, KEY)
    assert (found.value, found.on) == ("on", True), "until it is changed"

    for value in ("off", "on", DEFAULT):
        change = {"key": KEY, "tier": "agent", "value": value, "place": place}
        early = await change_refusal(db_session_factory, settings, actor, **change)  # type: ignore[arg-type]
        assert (early is None) is may, f"{who} told early about {value}"
        if may:
            await change_feature(db_session_factory, settings, actor, **change)  # type: ignore[arg-type]
            wanted = "on" if value == DEFAULT else value
            assert (await feature_in(db_session, settings, place, KEY)).value == wanted
            continue
        with pytest.raises(ChannelChangeRefused, match="Ask ") as refused:
            await change_feature(db_session_factory, settings, actor, **change)  # type: ignore[arg-type]
        assert refused.value.reason == "admin_required"
