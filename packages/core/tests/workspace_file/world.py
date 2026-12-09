"""The test world's workspace as main holds it, and its file as a person writes it."""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import yaml
from daimon.core.ids import AccountId, TenantId
from daimon.core.stores import workspace_file_revisions as revisions
from daimon.core.stores.domain import WorkspaceFileRevisionRow
from daimon.core.stores.platform_names import KnownName, upsert_user_names
from daimon.core.workspace_file import Plan, Refused, apply_file, export_file, plan_file
from daimon.testing.world import WORLD, JsonValue, world_file
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_SECOND_SENTENCE = re.compile(r"[.!?]\s+[A-Z]")


def one_sentence_each[T: (Plan | Refused)](result: T) -> T:
    """`result`, after checking that each refusal in it is one sentence on one line."""
    if isinstance(result, Refused):
        for said in result.sentences:
            assert "\n" not in said and said.endswith("."), said
            assert not _SECOND_SENTENCE.search(said), f"more than one sentence: {said!r}"
    return result


#: The lines this piece's file holds; the world's file also writes lines it refuses.
KEPT = ("workspace", "parent", "revision", "groups", "tool_families")


def _plain(value: JsonValue) -> object:
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    if isinstance(value, Mapping):
        return {k: _plain(v) for k, v in value.items()}
    return [_plain(v) for v in value]


def written(revision: int = 1, parent: int | None = None, **over: JsonValue) -> str:
    """The world's file with `over`, as YAML, keeping only the lines this file holds."""
    lines = world_file(revision, parent, **over)
    return yaml.safe_dump({k: _plain(v) for k, v in lines.items() if k in KEPT}, sort_keys=False)


def whole(revision: int = 1, parent: int | None = None, **over: JsonValue) -> str:
    """The world's whole file with `over`, refused lines and all."""
    return yaml.safe_dump(_plain(world_file(revision, parent, **over)), sort_keys=False)


def groups(**people: Sequence[str]) -> dict[str, JsonValue]:
    return {name: {"people": list(held)} for name, held in people.items()}


async def _sql(session: AsyncSession, sql: str, **params: object) -> None:
    await session.execute(text(sql), params)


async def seed_world(
    sessions: async_sessionmaker[AsyncSession], guild: str = WORLD.guild
) -> tuple[uuid.UUID, dict[str, uuid.UUID]]:
    """The world's server as a workspace (or another server `guild` with the same people):
    each of its people with an account, a Discord principal and their login as their
    username."""
    tenant_id = uuid.uuid4()
    accounts: dict[str, uuid.UUID] = {}
    async with sessions() as session, session.begin():
        await _sql(
            session,
            "INSERT INTO tenants (id, platform, external_id) VALUES (:t, 'discord', :g)",
            t=tenant_id,
            g=guild,
        )
        for login in WORLD.with_person:
            accounts[login] = await _person(session, tenant_id, WORLD.people[login].discord_id)
        await upsert_user_names(
            session,
            tenant_id=tenant_id,
            platform="discord",
            names={WORLD.people[login].discord_id: KnownName(handle=login) for login in accounts},
        )
    return tenant_id, accounts


async def _person(session: AsyncSession, tenant_id: uuid.UUID, user: str) -> uuid.UUID:
    account = uuid.uuid4()
    await _sql(
        session, "INSERT INTO accounts (id, tenant_id) VALUES (:a, :t)", a=account, t=tenant_id
    )
    await _sql(
        session,
        "INSERT INTO platform_principals (tenant_id, platform, external_id, account_id) "
        "VALUES (:t, 'discord', :u, :a)",
        t=tenant_id,
        u=user,
        a=account,
    )
    return account


@dataclass
class Main:
    """Main's side of one test: its workspace, its people's accounts, and the service."""

    sessions: async_sessionmaker[AsyncSession]
    tenant_id: TenantId
    accounts: dict[str, AccountId]

    async def plan(self, file: str) -> Plan | Refused:
        async with self.sessions() as session:
            return one_sentence_each(await plan_file(session, file))

    async def apply(self, file: str, confirm: str | None = None) -> Plan | Refused:
        async with self.sessions() as session, session.begin():
            done = await apply_file(session, file, confirm=confirm, applied_by="operator")
            return one_sentence_each(done)

    async def planned(self, file: str) -> Plan:
        plan = await self.plan(file)
        assert isinstance(plan, Plan), plan
        return plan

    async def applied(self, file: str) -> Plan:
        plan = await self.planned(file)
        done = await self.apply(file, plan.digest)
        assert isinstance(done, Plan), done
        return done

    async def head(self) -> WorkspaceFileRevisionRow | None:
        async with self.sessions() as session:
            return await revisions.head(session, tenant_id=self.tenant_id)

    async def export(self) -> str:
        async with self.sessions() as session:
            return await export_file(session, self.tenant_id)

    async def name(self, user: str, handle: str) -> None:
        """The platform now gives `user` the username `handle`."""
        async with self.sessions() as session, session.begin():
            await upsert_user_names(
                session,
                tenant_id=self.tenant_id,
                platform="discord",
                names={user: KnownName(handle=handle)},
            )

    async def newcomer(self, user: str, handle: str) -> AccountId:
        """Someone new joins with an account, the Discord id `user` and the username `handle`."""
        async with self.sessions() as session, session.begin():
            account = await _person(session, self.tenant_id, user)
            await upsert_user_names(
                session,
                tenant_id=self.tenant_id,
                platform="discord",
                names={user: KnownName(handle=handle)},
            )
        return AccountId(account)

    async def seen_only(self, user: str, handle: str) -> None:
        """Someone seen with a username but with no account here (a name stored with no
        principal is dropped, so this writes the row as an older build could have)."""
        async with self.sessions() as session, session.begin():
            await _sql(
                session,
                "INSERT INTO platform_user_names (tenant_id, platform, platform_user_id, handle) "
                "VALUES (:t, 'discord', :u, :h)",
                t=self.tenant_id,
                u=user,
                h=handle,
            )

    async def forget(self) -> None:
        """Delete the test's workspace, as uninstalling does."""
        async with self.sessions() as session, session.begin():
            await _sql(
                session, "DELETE FROM platform_user_names WHERE tenant_id = :t", t=self.tenant_id
            )
            await _sql(
                session, "DELETE FROM platform_principals WHERE tenant_id = :t", t=self.tenant_id
            )
            await _sql(session, "DELETE FROM tenants WHERE id = :t", t=self.tenant_id)


def key_of(login: str) -> str:
    """A world person's platform id, as the file writes it."""
    return f"discord:{WORLD.people[login].discord_id}"
