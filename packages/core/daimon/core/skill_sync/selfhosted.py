"""A self-hosted agent's repo skills: stored in Daimon's catalog, pinned on its record.

The sync's ledger and rules are the orchestrator's. This holds what differs when the agent
is a Daimon record: a version goes to the catalog under one person's account (the one the
ledger already names, else the caller's), and the pins are one update of the record.
Nothing here calls a model provider.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Sequence

from daimon.core.constants import AGENT_SKILL_CAP
from daimon.core.defaults.metadata import tenant_scoped_display_title
from daimon.core.errors import DaimonError, DefaultsError
from daimon.core.mux_backend import resource_scope
from daimon.core.skills.ingest import SkillIngestError, bundle_from_stored, bundle_from_upload
from daimon.core.skills.selfhosted import SelfHostedSkillHost, stored_version
from daimon.core.stores.domain import UserSkillRow
from mux.contracts.ids import SkillRef
from mux.errors import ProviderError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def sync_writer(rows: Sequence[UserSkillRow], account_id: uuid.UUID | None) -> uuid.UUID:
    """The account a self-hosted agent's synced skills are written as.

    Versions of one skill live under one account, so the account the agent's synced rows
    already name stays the writer, whoever triggers a later sync.
    """
    for row in rows:
        if row.source == "repo" and row.added_by_account_id is not None:
            return row.added_by_account_id
    if account_id is None:
        raise DaimonError("Syncing this agent's skills needs a person's account to write them as.")
    return account_id


class SelfHostedSkillSync:
    """The catalog and record of one self-hosted agent, for one sync run."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        tenant_id: uuid.UUID,
        record_id: str,
        agent_name: str,
        writer: uuid.UUID,
    ) -> None:
        self.tenant_id = tenant_id
        self.record_id = record_id
        self.agent_name = agent_name
        self.writer = writer
        self.host = SelfHostedSkillHost(
            sessions,
            scope=resource_scope(tenant_id=str(tenant_id), account_id=str(writer)),
            operation_key=f"skill-sync:{uuid.uuid4()}",
        )

    async def holds(self, row: UserSkillRow | None) -> bool:
        """Whether the writer's catalog, or the team library, still has the row's version."""
        return (
            row is not None
            and row.anthropic_id is not None
            and row.anthropic_latest_version is not None
            and await stored_version(
                self.host.catalog, self.host.scope, row.anthropic_id, row.anthropic_latest_version
            )
            is not None
        )

    async def store(
        self, existing: UserSkillRow | None, *, name: str, zip_bytes: bytes
    ) -> tuple[str, str, bool]:
        """Keep the skill's bytes as its next version: (skill id, version, whether new)."""
        skill_id = (
            existing.anthropic_id if existing is not None and await self.holds(existing) else None
        )
        # A skill held already keeps its name, whatever the rule for a new one.
        bundle = (
            bundle_from_upload(zip_bytes, filename="SKILL.zip")
            if skill_id is None
            else bundle_from_stored(zip_bytes)
        )
        await self._refuse_mount_clash(bundle.preview.name, skill_id)
        if skill_id is None:
            uploaded = await self.host.create_skill(bundle)
        else:
            uploaded = await self.host.publish_skill(skill_id, bundle)
        assert uploaded.version is not None
        catalog, scope = self.host.catalog, self.host.scope
        if (
            existing is not None
            and skill_id is not None
            and await catalog.get_library_skill(
                scope, skill_id, existing.anthropic_latest_version or ""
            )
        ):
            # A team library copy (a convert with no person made it) stays the library's.
            await catalog.put_library_skill(
                scope, skill_id=skill_id, bundle=bundle, version=uploaded.version
            )
            return uploaded.id, uploaded.version, False
        await catalog.put_skill(
            scope,
            skill_id=uploaded.id,
            version=uploaded.version,
            agent_name=self.agent_name,
            display_title=tenant_scoped_display_title(
                tenant_id=self.tenant_id, name=name, agent_name=self.agent_name
            ),
            bundle=bundle,
        )
        return uploaded.id, uploaded.version, skill_id is None

    async def _refuse_mount_clash(self, name: str, own_id: str | None) -> None:
        agent = (await self.host.read(self.record_id)).agent
        for pin in agent.spec.skills or ():
            if pin.id != own_id and name in await self.host.mount_names(agent, pin):
                raise DefaultsError(
                    f"skill name {name!r} is already taken by another skill of this agent, and "
                    f"the two would load at the same path. Rename the skill (e.g. {name}-2) and "
                    "re-sync."
                )

    async def pin(self, add: Sequence[SkillRef], drop: Collection[str]) -> None:
        """Pin `add` at their versions and unpin `drop`; other pins stay. One record update."""
        for attempt in (1, 2):
            row = await self.host.read(self.record_id)
            pins = row.agent.spec.skills or ()
            moved = {ref.id: ref for ref in add}
            wanted = tuple(moved.get(pin.id, pin) for pin in pins if pin.id not in drop)
            wanted += tuple(ref for ref in add if ref.id not in {pin.id for pin in pins})
            if wanted == pins:
                return
            if len(wanted) > AGENT_SKILL_CAP:
                raise SkillIngestError(
                    f"This agent would hold more than {AGENT_SKILL_CAP} skills, the most one "
                    "agent can have. Remove a skill repo or a skill, then sync again."
                )
            try:
                await self.host.publish(
                    self.record_id,
                    row.agent.spec.model_copy(update={"skills": wanted}),
                    expected_revision=row.local_revision,
                    key=f"{self.host.operation_key}:{attempt}",
                )
            except ProviderError as err:
                # Someone else changed the agent between the read and the write: once more.
                if err.category != "conflict" or attempt == 2:
                    raise
            else:
                return
