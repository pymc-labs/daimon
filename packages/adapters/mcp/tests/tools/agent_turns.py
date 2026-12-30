"""An agent's running turns over a real database: the turn records Daimon writes and the
credentials it signs for each kind of run."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import host_confirmed_call
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.artifact_pages.access import PageChange
from daimon.core.config import ArtifactPagesSettings, Settings
from daimon.core.host_calls import ASKED_AT
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import artifact_pages, web_chat
from daimon.core.stores.domain import (
    AccountRow,
    FeatureTarget,
    Platform,
    Role,
    TenantRow,
    TurnOriginRow,
)
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.host_call_cards import claim, create_card
from daimon.core.stores.turn_origins import create_origin
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    make_web_person,
)
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_helpers import settings as make_settings
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

AGENT = "agent_analyst"
GRANT = "grant-1"
#: Ana's private chat with the agent, as Daimon records one.
DM = "dm:ana"


@dataclass
class Turns:
    """A workspace with one agent and two people, `ana` ("u-ana") and `ben` ("u-ben")."""

    runtime: McpRuntime
    tenant: TenantRow
    ana: AccountRow
    ben: AccountRow
    router: MARouter = field(repr=False)
    platform: str = "discord"

    @property
    def agent_id(self) -> uuid.UUID:
        return derive_agent_uuid(tenant_id=self.tenant.id, ma_agent_id=AGENT)

    def auth(self, account_id: uuid.UUID | None = None, **fields: Any) -> AuthIdentity:
        """The agent's session credential for `account_id`, by default Ana's."""
        given: dict[str, Any] = {
            "account_id": account_id or self.ana.id,
            "tenant_id": self.tenant.id,
            "role": Role.USER,
            "platform": self.platform,
            "external_id": self.tenant.external_id,
            "platform_user_id": "u-ana",
            "chat_agent_id": self.agent_id,
            "chat_session_id": GRANT,
        }
        return AuthIdentity(**(given | fields))

    async def turn(
        self, asker: AccountRow | None = None, *, dm: bool = True, **fields: Any
    ) -> TurnOriginRow:
        """A running turn, by default one Ana's own message began in a private chat."""
        now = datetime.now(UTC)
        room = "D1" if dm else "C1"
        given: dict[str, Any] = {
            "tenant_id": self.tenant.id,
            "account_id": (asker or self.ana).id,
            "platform": self.platform,
            "parent_channel_id": room,
            "thread_id": DM if dm else "T1",
            "responder_ma_agent_id": AGENT,
            "responder_name": "Analyst",
            "configuration_target_ma_agent_id": None,
            "configuration_target_name": None,
            "role": Role.USER,
            "expires_at": now + timedelta(hours=1),
            "now": now,
            "sender_foreign": False,
            "shared_channel": False,
            "chat_session_id": GRANT,
            "platform_channel_id": None if dm else "T1",
            "platform_message_id": "m-1",
        }
        # A real turn records this once its session is bound.
        human = fields.pop("human_invocation", fields.get("attended", True))
        async with self.runtime.session_factory.begin() as session:
            made = await create_origin(session, **(given | fields))
            # Not the store's own bind, which would end another live turn of the session.
            await session.execute(
                text("UPDATE turn_origins SET human_invocation = :human WHERE id = :id"),
                {"human": human, "id": made.id},
            )
        return made.model_copy(update={"human_invocation": human})

    async def pressed(self, auth: AuthIdentity, origin: TurnOriginRow) -> AuthIdentity:
        """`auth` for the one call its person approved on a real card of `origin`'s turn, asked
        just now. The call's context is the test's own: set again by each press."""
        async with self.runtime.session_factory.begin() as session:
            # On the database's clock, as what the card is about was recorded.
            now = (await session.execute(select(func.now()))).scalar_one()
            made = await create_card(
                session,
                tenant_id=self.tenant.id,
                origin_id=origin.id,
                requester_account_id=origin.account_id,
                requester_platform_user_id=auth.platform_user_id or "",
                platform=origin.platform,
                channel_id=origin.parent_channel_id,
                thread_id=origin.thread_id,
                executing_agent_id=self.agent_id,
                executing_ma_agent_id=AGENT,
                agent_name="Analyst",
                tool_name="make_change",
                args_digest=uuid.uuid4().hex,
                reference={ASKED_AT: now.isoformat()},
                expires_at=now + timedelta(hours=1),
            )
            assert made is not None, "the turn holds few open cards"
            approved = await claim(
                session, tenant_id=self.tenant.id, card_id=made.row.id, to="approved", now=now
            )
            assert approved is not None, "the card was just made"
        host_confirmed_call.set(made.row.id)
        return replace(auth, confirmed_call_id=made.row.id, no_confirmation_surface=True)

    async def page_chat(self, access: Literal["workspace", "public"]) -> str:
        """The thread of Ana's chat about a page of Ben's."""
        ids: dict[str, Any] = {"tenant_id": self.tenant.id, "agent_id": AGENT}
        async with self.runtime.session_factory.begin() as session:
            page = await artifact_pages.publish(
                session, account_id=self.ben.id, is_admin=False, slug="report", title="Report",
                html="<p>r</p>", change=PageChange(access=access), origin=None, new_link=False,
                now=datetime.now(UTC), limits=ArtifactPagesSettings(), **ids,
            )  # fmt: skip
            thread = await web_chat.create_thread(
                session, person_id=(await make_web_person(session, account=self.ana)).id,
                agent_name="Analyst", title="Ask", artifact_id=page.id, **ids,
            )  # fmt: skip
        return f"web:{thread.id}"

    async def feature(self, key: str, value: str) -> None:
        agent = key == "agent_connections"
        async with self.runtime.session_factory.begin() as session:
            await set_feature_value(
                session,
                tenant_id=self.tenant.id,
                target=FeatureTarget("agent", agent_id=AGENT)
                if agent
                else FeatureTarget("workspace"),
                key=key,
                value=value,
                set_by=None,
                surface="cli",
            )


async def agent_turns(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings | None = None,
    platform: Platform = "discord",
) -> Turns:
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform=platform)
        people: list[AccountRow] = []
        for user in ("u-ana", "u-ben"):
            account = await make_account(session, tenant=tenant)
            await make_platform_principal(
                session, platform=platform, external_id=user, tenant=tenant, account=account
            )
            people.append(account)
    agent = ma_agent(id=AGENT, name="Analyst", tenant_id=tenant.id)
    router = MARouter()
    router.add_agent_list(agent)
    router.add_agent(agent)
    runtime = McpRuntime(
        session_factory=sessions,
        client=build_fake_anthropic(router.dispatch),
        settings=settings or make_settings(),
        deployment_default=DeploymentDefault(),
    )
    return Turns(runtime, tenant, people[0], people[1], router, platform)
