"""Authorized alternate-backend catalog, without pretending native mutation exists.

The host creates an immutable native agent before publishing its next catalog
revision. Old revisions retain their native refs; a stale CAS cannot change the
catalog. The caller owns cleanup of an uncommitted native replacement. Checked
skill bundles retain upload ownership before attachment.

No default Anthropic path calls this store. Policy checks and native operations
remain the host edge's responsibility; Scope must come from that authorization.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, cast

from daimon.core._models import (
    Account,
    ChannelSkill,
    NeutralAgentRevision,
    NeutralSkillVersion,
    SelfHostedAgentRecord,
)
from daimon.core.skills.ingest import SkillBundle, SkillPreview, bundle_from_upload
from mux.contracts.ids import Provider, Scope, SkillRef
from mux.contracts.resources import Agent
from mux.errors import ScopeViolation
from mux.profiles import neutral_catalog_profile_for
from mux.state.lease import Slot
from sqlalchemy import ColumnElement, CursorResult, delete, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

# The `agent_name` of a library row. Not an agent name: `put_skill` refuses it.
LIBRARY_AGENT_NAME = "*library*"


def library_owner(tenant_id: uuid.UUID) -> uuid.UUID:
    """The account key of a team's library rows: never a person's, so erasing one keeps them."""
    return uuid.uuid5(tenant_id, "skill-library")


class CatalogConflict(ValueError):
    """A stale agent revision or a conflicting immutable skill/ownership write."""


@dataclass(frozen=True)
class AgentRevision:
    catalog_id: str
    local_revision: int
    agent: Agent
    principal_id: str


@dataclass(frozen=True)
class SkillVersion:
    skill_id: str
    version: str
    agent_name: str
    principal_id: str
    display_title: str
    bundle: SkillBundle
    created_at: datetime | None = field(default=None, compare=False)


@dataclass(frozen=True)
class TenantSkill:
    """One stored skill version of a workspace, without its bytes."""

    skill_id: str
    version: str
    agent_name: str
    display_title: str
    size: int  # decoded bytes, as the bundle's preview counts them
    created_at: datetime | None  # None: stored before versions recorded a time


type CatalogTable = type[NeutralAgentRevision] | type[NeutralSkillVersion]


class PostgresNeutralCatalog:
    """One provider workspace; tenant/account Scope is required on every method."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        provider: Provider,
        account_scope_id: str,
        shared_slot: Slot | None = None,
    ) -> None:
        """`shared_slot` names a shared thread whose owner, not a person, holds the rows."""
        # Selfhosted retains local bundles without advertising native catalog APIs.
        if (
            provider != "selfhosted" and neutral_catalog_profile_for(provider) is None
        ) or not account_scope_id.strip():
            raise ValueError("an alternate provider and a nonblank workspace are required")
        self._sessions = sessions
        self._provider: Provider = provider
        self._workspace = account_scope_id
        self._shared_slot = shared_slot

    def with_records(self, sessions: async_sessionmaker[AsyncSession]) -> PostgresNeutralCatalog:
        return PostgresNeutralCatalog(
            sessions,
            provider=self._provider,
            account_scope_id=self._workspace,
            shared_slot=self._shared_slot,
        )

    def _key(self, scope: Scope, *, library: bool = False) -> dict[str, Any]:
        """The row key of `scope`'s own rows, or with `library` of its team's library rows."""
        if (
            scope.is_platform
            or scope.is_legacy_host_authorized
            or not scope.authorization_id.strip()
            or not scope.principal_id.strip()
        ):
            raise ScopeViolation("catalog", "explicit tenant/account authorization required")
        if library and (self._provider != "selfhosted" or self._workspace != scope.tenant_id):
            raise ScopeViolation("catalog", "the library is a self-hosted team's")
        try:
            tenant = uuid.UUID(scope.tenant_id)
            account = library_owner(tenant) if library else uuid.UUID(scope.account_id)
        except ValueError:
            raise ScopeViolation("catalog", "Daimon tenant/account UUIDs required") from None
        return {
            "tenant_id": tenant,
            "account_id": account,
            "provider": self._provider,
            "account_scope_id": self._workspace,
        }

    def _where(self, table: CatalogTable, scope: Scope) -> list[ColumnElement[bool]]:
        key = self._key(scope)
        return [
            table.tenant_id == key["tenant_id"],
            table.account_id == key["account_id"],
            table.provider == self._provider,
            table.account_scope_id == self._workspace,
        ]

    async def _authorize(self, session: AsyncSession, scope: Scope) -> None:
        key = self._key(scope)
        slot = self._shared_slot
        if slot is not None:
            from daimon.core.shared_threads import shared_owner

            # A shared thread's owner has no account row: its slot stands in.
            if slot.thread.channel.tenant_id != scope.tenant_id or str(shared_owner(slot)) != str(
                key["account_id"]
            ):
                raise ScopeViolation("catalog", "shared owner differs from its thread")
            return
        account = await session.scalar(
            select(Account.id).where(
                Account.id == key["account_id"], Account.tenant_id == key["tenant_id"]
            )
        )
        if account is None:
            raise ScopeViolation("catalog", "account is outside the authorized tenant")

    async def _lock(
        self, session: AsyncSession, scope: Scope, kind: str, id_: str, *, library: bool = False
    ) -> None:
        # Full routing tuple, stable across processes; collisions only serialize.
        key = self._key(scope, library=library)
        body = json.dumps([str(v) for v in key.values()] + [kind, id_])
        key = int.from_bytes(hashlib.sha256(body.encode()).digest()[:8], signed=True)
        await session.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": key})

    @staticmethod
    def _agent(row: NeutralAgentRevision) -> AgentRevision:
        return AgentRevision(
            row.catalog_id, row.local_revision, Agent.model_validate(row.agent), row.principal_id
        )

    @staticmethod
    def _skill(row: NeutralSkillVersion) -> SkillVersion:
        return SkillVersion(
            row.skill_id,
            row.version,
            row.agent_name,
            row.principal_id,
            row.display_title,
            SkillBundle(SkillPreview.model_validate(row.preview), row.zip_bytes),
            row.created_at,
        )

    async def get_agent(
        self, scope: Scope, catalog_id: str, *, local_revision: int | None = None
    ) -> AgentRevision | None:
        self._key(scope)
        query = select(NeutralAgentRevision).where(
            *self._where(NeutralAgentRevision, scope), NeutralAgentRevision.catalog_id == catalog_id
        )
        if local_revision is not None:
            query = query.where(NeutralAgentRevision.local_revision == local_revision)
        async with self._sessions() as session:
            await self._authorize(session, scope)
            row = await session.scalar(query.order_by(NeutralAgentRevision.local_revision.desc()))
            return None if row is None else self._agent(row)

    async def list_agents(self, scope: Scope) -> tuple[AgentRevision, ...]:
        self._key(scope)
        async with self._sessions() as session:
            await self._authorize(session, scope)
            rows = await session.scalars(
                select(NeutralAgentRevision)
                .where(*self._where(NeutralAgentRevision, scope))
                .distinct(NeutralAgentRevision.catalog_id)
                .order_by(
                    NeutralAgentRevision.catalog_id, NeutralAgentRevision.local_revision.desc()
                )
            )
            return tuple(self._agent(row) for row in rows)

    async def put_agent(
        self, scope: Scope, catalog_id: str, agent: Agent, *, expected_revision: int
    ) -> AgentRevision:
        key = self._key(scope)
        if not catalog_id.strip() or expected_revision < 0:
            raise ValueError("catalog id and nonnegative expected revision required")
        if (
            agent.ref.provider != self._provider
            or agent.spec.model.provider != self._provider
            or agent.ref.account_scope_id != self._workspace
            or agent.ref.tenant_id != scope.tenant_id
            or agent.ref.account_id != scope.account_id
            or agent.ref.kind != "agent"
        ):
            raise ScopeViolation(agent.ref.id, "agent is outside the authorized catalog scope")
        async with self._sessions() as session, session.begin():
            await self._authorize(session, scope)
            await self._lock(session, scope, "agent", catalog_id)
            latest = await session.scalar(
                select(NeutralAgentRevision.local_revision)
                .where(
                    *self._where(NeutralAgentRevision, scope),
                    NeutralAgentRevision.catalog_id == catalog_id,
                )
                .order_by(NeutralAgentRevision.local_revision.desc())
                .limit(1)
            )
            actual = latest or 0
            if expected_revision != actual:
                raise CatalogConflict(
                    f"expected agent revision {expected_revision}, found {actual}"
                )
            row = NeutralAgentRevision(
                **key,
                catalog_id=catalog_id,
                local_revision=actual + 1,
                principal_id=scope.principal_id,
                agent=agent.model_dump(mode="json"),
            )
            session.add(row)
            await session.flush()
            return self._agent(row)

    async def put_skill(
        self,
        scope: Scope,
        *,
        skill_id: str,
        version: str,
        agent_name: str,
        display_title: str,
        bundle: SkillBundle,
    ) -> SkillVersion:
        key = self._key(scope)
        if (
            any(not value.strip() for value in (skill_id, version, agent_name, display_title))
            or version == "latest"
            or agent_name == LIBRARY_AGENT_NAME
        ):
            raise ValueError("owned skill, agent name and concrete version required")
        checked = bundle_from_upload(bundle.zip_bytes, filename="bundle.zip")
        if checked != bundle:
            raise ValueError("bundle bytes and preview must be the checked canonical bundle")
        async with self._sessions() as session, session.begin():
            await self._authorize(session, scope)
            await self._lock(session, scope, "skill", skill_id)
            versions = tuple(
                await session.scalars(
                    select(NeutralSkillVersion).where(
                        *self._where(NeutralSkillVersion, scope),
                        NeutralSkillVersion.skill_id == skill_id,
                    )
                )
            )
            for old in versions:
                if old.principal_id != scope.principal_id or old.agent_name != agent_name:
                    raise ScopeViolation(skill_id, "skill belongs to another principal or agent")
                if old.version == version:
                    if self._skill(old) != SkillVersion(
                        skill_id, version, agent_name, scope.principal_id, display_title, bundle
                    ):
                        raise CatalogConflict("immutable skill version differs")
                    return self._skill(old)
            row = NeutralSkillVersion(
                **key,
                skill_id=skill_id,
                version=version,
                agent_name=agent_name,
                principal_id=scope.principal_id,
                display_title=display_title,
                preview=bundle.preview.model_dump(mode="json"),
                zip_bytes=bundle.zip_bytes,
            )
            session.add(row)
            await session.flush()
            return self._skill(row)

    async def put_library_skill(
        self, scope: Scope, *, skill_id: str, bundle: SkillBundle, version: str | None = None
    ) -> SkillVersion:
        """Store `bundle` as the team's library skill `skill_id`, at `version` or the next number.

        Library rows are the team's (`library_owner`): any editor adds versions, any agent of
        the team pins them, and the host edge decides who may write. A version already
        stored is returned when its bytes match and conflicts otherwise.
        """
        # Imported here: the defaults package imports the stores.
        from daimon.core.defaults.metadata import tenant_scoped_display_title

        key = self._key(scope, library=True)
        if not skill_id.strip() or (version is not None and version.strip() in ("", "latest")):
            raise ValueError("library skill id and concrete version required")
        if bundle_from_upload(bundle.zip_bytes, filename="bundle.zip") != bundle:
            raise ValueError("bundle bytes and preview must be the checked canonical bundle")
        async with self._sessions() as session, session.begin():
            await self._lock(session, scope, "skill", skill_id, library=True)
            held = {
                row.version: row
                for row in await session.scalars(
                    select(NeutralSkillVersion).where(
                        *self._library_where(scope), NeutralSkillVersion.skill_id == skill_id
                    )
                )
            }
            if version is None:
                version = str(max((int(v) for v in held if v.isdigit()), default=0) + 1)
            old = held.get(version)
            if old is not None:
                if old.zip_bytes != bundle.zip_bytes:
                    raise CatalogConflict("immutable skill version differs")
                return self._skill(old)
            row = NeutralSkillVersion(
                **key,
                skill_id=skill_id,
                version=version,
                agent_name=LIBRARY_AGENT_NAME,
                principal_id=scope.principal_id,
                display_title=tenant_scoped_display_title(
                    tenant_id=key["tenant_id"], name=bundle.preview.name
                ),
                preview=bundle.preview.model_dump(mode="json"),
                zip_bytes=bundle.zip_bytes,
            )
            session.add(row)
            await session.flush()
            return self._skill(row)

    def _library_where(self, scope: Scope) -> list[ColumnElement[bool]]:
        key = self._key(scope, library=True)
        return [
            NeutralSkillVersion.tenant_id == key["tenant_id"],
            NeutralSkillVersion.account_id == key["account_id"],
            NeutralSkillVersion.provider == self._provider,
            NeutralSkillVersion.account_scope_id == self._workspace,
            NeutralSkillVersion.agent_name == LIBRARY_AGENT_NAME,
        ]

    async def get_library_skill(
        self, scope: Scope, skill_id: str, version: str
    ) -> SkillVersion | None:
        """One version of the team's library skill, whoever stored it."""
        async with self._sessions() as session:
            row = await session.scalar(
                select(NeutralSkillVersion).where(
                    *self._library_where(scope),
                    NeutralSkillVersion.skill_id == skill_id,
                    NeutralSkillVersion.version == version,
                )
            )
            return None if row is None else self._skill(row)

    async def library_versions(self, scope: Scope, skill_id: str) -> tuple[SkillVersion, ...]:
        """Every version of the team's library skill, oldest first."""
        async with self._sessions() as session:
            rows = await session.scalars(
                select(NeutralSkillVersion).where(
                    *self._library_where(scope), NeutralSkillVersion.skill_id == skill_id
                )
            )
            found = [self._skill(row) for row in rows]
        return tuple(sorted(found, key=lambda row: (len(row.version), row.version)))

    async def get_skill(self, scope: Scope, skill_id: str, version: str) -> SkillVersion | None:
        self._key(scope)
        async with self._sessions() as session:
            await self._authorize(session, scope)
            row = await session.scalar(
                select(NeutralSkillVersion).where(
                    *self._where(NeutralSkillVersion, scope),
                    NeutralSkillVersion.skill_id == skill_id,
                    NeutralSkillVersion.version == version,
                )
            )
            return None if row is None else self._skill(row)

    async def get_agent_skill(
        self, scope: Scope, agent: Agent, ref: SkillRef
    ) -> SkillVersion | None:
        """Load only an exact pin on the admitted agent through its stored uploader."""
        key = self._key(scope)
        if (
            self._provider != "selfhosted"
            or self._workspace != scope.tenant_id
            or agent.ref.provider != self._provider
            or agent.ref.kind != "agent"
            or agent.ref.tenant_id != scope.tenant_id
            or agent.ref.account_scope_id != self._workspace
        ):
            raise ScopeViolation(agent.ref.id, "agent differs from the admitted skill catalog")
        async with self._sessions() as session:
            await self._authorize(session, scope)
            attached = await session.scalar(
                select(SelfHostedAgentRecord).where(
                    SelfHostedAgentRecord.tenant_id == key["tenant_id"],
                    SelfHostedAgentRecord.id == agent.ref.id,
                    SelfHostedAgentRecord.archived_at.is_(None),
                )
            )
            if attached is None or attached.revision != agent.revision.local:
                raise ScopeViolation(agent.ref.id, "agent attachment revision changed")
            if ref not in (agent.spec.skills or ()) or ref.model_dump(mode="json") not in (
                attached.spec.get("skills") or []
            ):
                return None
            owner = next(
                (
                    item
                    for item in attached.skill_attachments
                    if (item["skill_id"], item["version"]) == (ref.id, ref.version)
                ),
                None,
            )
            if owner is None:
                return None
            row = await session.scalar(
                select(NeutralSkillVersion).where(
                    NeutralSkillVersion.tenant_id == key["tenant_id"],
                    NeutralSkillVersion.provider == self._provider,
                    NeutralSkillVersion.account_scope_id == self._workspace,
                    NeutralSkillVersion.account_id == uuid.UUID(owner["account_id"]),
                    NeutralSkillVersion.principal_id == owner["principal_id"],
                    NeutralSkillVersion.skill_id == ref.id,
                    NeutralSkillVersion.version == ref.version,
                )
            )
            return None if row is None else self._skill(row)

    async def get_channel_skill(
        self,
        scope: Scope,
        skill_id: str,
        version: str,
        *,
        platform: str,
        channel_id: str,
        agent_names: tuple[str, ...],
    ) -> SkillVersion | None:
        """Read an exact persisted channel grant for an admitted channel member.

        Unlike personal catalog reads, this can cross uploader accounts inside
        the tenant/workspace. The channel rule must still pin this version and
        permit the answering agent. Admission owns the caller's channel access.
        Conflicting retained copies are ambiguous and fail closed.
        """
        key = self._key(scope)
        async with self._sessions() as session:
            await self._authorize(session, scope)
            grant = await session.scalar(
                select(ChannelSkill).where(
                    ChannelSkill.tenant_id == key["tenant_id"],
                    ChannelSkill.platform == platform,
                    ChannelSkill.channel_id == channel_id,
                    ChannelSkill.skill_id == skill_id,
                    ChannelSkill.version == version,
                )
            )
            if grant is None or (
                grant.owner_agent_name is not None and grant.owner_agent_name not in agent_names
            ):
                return None
            rows = tuple(
                await session.scalars(
                    select(NeutralSkillVersion).where(
                        NeutralSkillVersion.tenant_id == key["tenant_id"],
                        NeutralSkillVersion.provider == self._provider,
                        NeutralSkillVersion.account_scope_id == self._workspace,
                        NeutralSkillVersion.skill_id == skill_id,
                        NeutralSkillVersion.version == version,
                    )
                )
            )
            if not rows:
                return None
            versions = tuple(self._skill(row) for row in rows)
            if any(row.bundle != versions[0].bundle for row in versions[1:]):
                raise ScopeViolation(skill_id, "channel skill has ambiguous retained content")
            return versions[0]

    async def list_skills(self, scope: Scope) -> tuple[SkillVersion, ...]:
        self._key(scope)
        async with self._sessions() as session:
            await self._authorize(session, scope)
            rows = await session.scalars(
                select(NeutralSkillVersion)
                .where(*self._where(NeutralSkillVersion, scope))
                .order_by(NeutralSkillVersion.skill_id, NeutralSkillVersion.version)
            )
            return tuple(self._skill(row) for row in rows)


async def list_tenant_skills(
    session: AsyncSession, *, tenant_id: uuid.UUID, provider: str
) -> tuple[TenantSkill, ...]:
    """Every skill version the workspace's accounts stored, once each (the library's view)."""
    rows = await session.execute(
        select(
            NeutralSkillVersion.skill_id,
            NeutralSkillVersion.version,
            NeutralSkillVersion.agent_name,
            NeutralSkillVersion.display_title,
            NeutralSkillVersion.preview["total_bytes"].as_integer(),
            NeutralSkillVersion.created_at,
        ).where(
            NeutralSkillVersion.tenant_id == tenant_id,
            NeutralSkillVersion.provider == provider,
            NeutralSkillVersion.account_scope_id == str(tenant_id),
        )
    )
    unique = {(r[0], r[1]): TenantSkill(*r) for r in rows}
    return tuple(unique.values())


async def version_created_at(
    session: AsyncSession, *, tenant_id: uuid.UUID, skill_id: str, version: str
) -> datetime | None:
    """When the team's catalog stored one skill version, whoever stored it; None if unknown."""
    return await session.scalar(
        select(func.min(NeutralSkillVersion.created_at)).where(
            NeutralSkillVersion.tenant_id == tenant_id,
            NeutralSkillVersion.provider == "selfhosted",
            NeutralSkillVersion.account_scope_id == str(tenant_id),
            NeutralSkillVersion.skill_id == skill_id,
            NeutralSkillVersion.version == version,
        )
    )


async def delete_skill_rows(session: AsyncSession, *, tenant_id: uuid.UUID, skill_id: str) -> int:
    """Delete every stored version of one skill of the team's catalog, whoever stored it."""
    result = await session.execute(
        delete(NeutralSkillVersion).where(
            NeutralSkillVersion.tenant_id == tenant_id,
            NeutralSkillVersion.provider == "selfhosted",
            NeutralSkillVersion.account_scope_id == str(tenant_id),
            NeutralSkillVersion.skill_id == skill_id,
        )
    )
    return cast(CursorResult[Any], result).rowcount


async def delete_account_rows(session: AsyncSession, *, account_id: uuid.UUID) -> None:
    """Delete one account's catalog rows (no account key cascades them, 0204)."""
    for table in (NeutralAgentRevision, NeutralSkillVersion):
        await session.execute(delete(table).where(table.account_id == account_id))


async def delete_owner_rows(
    session: AsyncSession, *, tenant_id: uuid.UUID, owner_id: uuid.UUID
) -> None:
    """Delete the catalog rows of one owner, such as a shared thread's (see `shared_owner`)."""
    for table in (NeutralAgentRevision, NeutralSkillVersion):
        await session.execute(
            delete(table).where(table.tenant_id == tenant_id, table.account_id == owner_id)
        )


async def delete_shared_agent_copies(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> None:
    """Delete the copies of one agent that shared threads hold, and those owners' skills.

    A shared thread's owner has no account row, so only such owners are touched;
    a person's own copies go with the person. An owner left with no agent copy
    loses its skill copies too.
    """
    people = select(Account.id).where(Account.tenant_id == tenant_id)
    owners = tuple(
        await session.scalars(
            delete(NeutralAgentRevision)
            .where(
                NeutralAgentRevision.tenant_id == tenant_id,
                NeutralAgentRevision.catalog_id.startswith(f"root:{agent_id}:"),
                NeutralAgentRevision.account_id.not_in(people),
            )
            .returning(NeutralAgentRevision.account_id)
            .execution_options(synchronize_session=False)  # As in `retention._delete_batch`.
        )
    )
    for owner in set(owners):
        kept = await session.scalar(
            select(NeutralAgentRevision.account_id)
            .where(
                NeutralAgentRevision.tenant_id == tenant_id,
                NeutralAgentRevision.account_id == owner,
            )
            .limit(1)
        )
        if kept is None:
            await session.execute(
                delete(NeutralSkillVersion).where(
                    NeutralSkillVersion.tenant_id == tenant_id,
                    NeutralSkillVersion.account_id == owner,
                )
            )
