"""Consume committed room evidence through independent caller-owned transactions."""

from __future__ import annotations

import asyncio
import json
import ssl
from collections.abc import AsyncIterator, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, fields, replace
from datetime import UTC, datetime, timedelta
from secrets import randbits
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from daimon.core import place_decision, signed_evidence
from daimon.core._models import DiscordAudienceState, Space, TenantAccessPolicyRecord
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.audience_facts import AudienceChannel, AudienceMember, compute_room_facts
from daimon.core.call_place import CallPlace
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
    DiscordOverwrite,
)
from daimon.core.db import read_only_snapshot
from daimon.core.discord_admission import LiveGuild
from daimon.core.discord_rest import GuildSnapshot
from daimon.core.member_reloads import MemberState
from daimon.core.permissions import ChannelPermissions
from daimon.core.place_decision import (
    History,
    Incomplete,
    Operation,
    Placed,
    Restriction,
    decide_operation,
)
from daimon.core.room_space import room_space_binding
from daimon.core.signed_contents import (
    ScanFacts,
    preview_features,
)
from daimon.core.signed_evidence import (
    EvidenceCandidate,
    EvidenceRefused,
    SignedEvidence,
    SignedViewer,
    confirm_signed_evidence,
    confirmed_history,
    signed_evidence_in,
)
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores.access_policy import load_access_policy_and_revision, set_access_policy
from daimon.core.stores.audience_facts import (
    StoredChannelFact,
    StoredRoom,
    publish_facts,
    stored_rooms,
)
from daimon.core.stores.discord_gateway_lease import DISCORD_GATEWAY_LOCK_KEY
from daimon.core.stores.discord_raw_facts import (
    MEMBER,
    Channel,
    Member,
    Overwrite,
    RawFacts,
    replace_raw_facts,
)
from daimon.core.stores.external_ids import ExternalId, link
from daimon.core.stores.spaces import named_space_id, put_named_spaces, workspace_space_id
from daimon.core.stores.workspace_members import replace_members
from daimon.core.tool_safety import DAIMON_SERVER_NAME, RENAMED_DAIMON_TOOLS, ToolSafetyPolicy
from daimon.testing.db import statements
from daimon.testing.factories import make_account, make_tenant
from daimon_door import Document, Person
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .stores.test_discord_raw_facts import CATEGORY, FACTS, GENERAL, GUILD, SMALL, TEAM, THREAD, VR
from .test_place_decision import _rule, _switch

_NOW = datetime(2026, 1, 1, tzinfo=UTC)

EVIDENCE_CLOCK = text("""
    SELECT set_config('search_path', current_schema() || ', pg_catalog, public', true),
           set_config('test.evidence_clock', :now, true)
""")


def _at(seconds: int) -> datetime:
    return _NOW + timedelta(seconds=seconds)


async def _clock(session: AsyncSession, seconds: int) -> None:
    await session.execute(EVIDENCE_CLOCK, {"now": _at(seconds).isoformat()})


@pytest.fixture
async def sessions(
    db_clean: None, db_committing_engine: AsyncEngine
) -> async_sessionmaker[AsyncSession]:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as session:
        await session.execute(
            text("""
            CREATE OR REPLACE FUNCTION clock_timestamp() RETURNS timestamptz LANGUAGE sql
            AS $$ SELECT current_setting('test.evidence_clock')::timestamptz $$
        """)
        )
    return sessions


ASKER = "730000000000000001"
OTHER = "730000000000000002"
BOT = "730000000000000003"
SECOND_BOT = "730000000000000004"
NONVIEWER = "730000000000000005"
OWNER = FACTS.owner_id
AGENT = "agent_example"
OPERATION = Operation(AGENT, "tools", "https://app.example/mcp-identity/tools", "read")
SCAN_FACTS = ScanFacts({GENERAL: CATEGORY, SMALL: CATEGORY}, ())
Sessions = async_sessionmaker[AsyncSession]


def _publication() -> RawFacts:
    category, general, small, thread = FACTS.channels
    return replace(
        FACTS,
        channels=(
            category,
            general,
            replace(small, overwrites=(*small.overwrites, Overwrite(MEMBER, BOT, VR, 0))),
            replace(thread, parent_id=GENERAL),
        ),
        members=(
            FACTS.members[0],
            FACTS.members[1],
            replace(FACTS.members[2], role_ids=(TEAM,)),
            Member(SECOND_BOT, (), is_bot=True),
            Member(NONVIEWER, ()),
            Member(OWNER, (TEAM,)),
        ),
    )


def _ordinary(raw: RawFacts, *, team_rooms: tuple[str, ...] = ()) -> dict[str, StoredRoom]:
    channels = [
        AudienceChannel(
            channel.id,
            channel.type,
            channel.name,
            channel.parent_id,
            tuple(
                DiscordOverwrite(o.target_id, o.target_type, o.allow, o.deny)
                for o in channel.overwrites
            ),
        )
        for channel in raw.channels
    ]
    rooms = compute_room_facts(
        guild_id=raw.guild_id,
        members=[
            AudienceMember(m.id, frozenset(m.role_ids), m.is_bot, m.id == raw.owner_id)
            for m in raw.members
        ],
        role_permissions=raw.roles,
        channels=channels,
        internal_role_ids=(TEAM,),
        team_role_ids=(TEAM,),
        team_room_ids=team_rooms,
    )
    return stored_rooms(rooms, channels)


@dataclass(frozen=True, slots=True, repr=False)
class _FixtureGuild(LiveGuild):
    room_rows: Mapping[str, StoredRoom] | None = None

    def rooms(self, policy: TenantAccessPolicy, checked_at: datetime) -> dict[str, StoredRoom]:
        if self.room_rows is not None:
            return dict(self.room_rows)
        return LiveGuild.rooms(self, policy, checked_at)


def _live_guild(
    raw: RawFacts,
    *,
    rows: Mapping[str, StoredRoom] | None = None,
    scan: ScanFacts = SCAN_FACTS,
    bot: str = BOT,
    ready_by: float | None = None,
) -> LiveGuild:
    snapshot = GuildSnapshot(
        raw.guild_id,
        raw.owner_id,
        raw.roles,
        tuple(
            AudienceChannel(
                channel.id,
                channel.type,
                channel.name,
                channel.parent_id,
                tuple(
                    DiscordOverwrite(o.target_id, o.target_type, o.allow, o.deny)
                    for o in channel.overwrites
                ),
            )
            for channel in raw.channels
        ),
        tuple(
            AudienceMember(m.id, frozenset(m.role_ids), m.is_bot, m.id == raw.owner_id)
            for m in raw.members
        ),
        1,
        {m.id: m.timed_out_until for m in raw.members if m.timed_out_until is not None},
    )
    if ready_by is None:
        ready_by = signed_evidence._monotonic() + 20
    return _FixtureGuild(snapshot, raw, scan, bot, ready_by, room_rows=rows)


@dataclass(frozen=True)
class CertifiedRoom:
    sessions: Sessions
    caller: CallPlace
    owner_key: int
    raw: RawFacts
    rows: dict[str, StoredRoom]
    generation: int
    revision: int
    gateway: AsyncSession | None = None
    scan: ScanFacts = SCAN_FACTS
    bot: str = BOT

    @property
    def tenant_id(self) -> UUID:
        return self.caller.tenant_id

    async def write(self, sql: str, **params: object) -> None:
        async with self.sessions.begin() as writer:
            await writer.execute(text(sql), {"tenant": self.tenant_id, **params})

    async def publish(
        self, raw: RawFacts, rows: Mapping[str, StoredRoom], *, fresh: float = 181
    ) -> int:
        async with self.sessions.begin() as writer:
            generation = await publish_facts(
                writer, tenant_id=self.tenant_id, rooms=rows, now=_at(1), fresh_until=_at(fresh)
            )
            await replace_raw_facts(
                writer, tenant_id=self.tenant_id, facts=raw, generation=generation, now=_at(1)
            )
        return generation

    async def republish(
        self,
        raw: RawFacts,
        rows: Mapping[str, StoredRoom],
        *,
        scan_facts: ScanFacts = SCAN_FACTS,
        bot: str = BOT,
    ) -> CertifiedRoom:
        generation = await self.publish(raw, rows)
        return replace(
            self, raw=raw, rows=dict(rows), scan=scan_facts, bot=bot, generation=generation
        )

    def live(self, *, ready_by: float | None = None) -> LiveGuild:
        return _live_guild(
            self.raw, rows=self.rows, scan=self.scan, bot=self.bot, ready_by=ready_by
        )

    async def candidate(self) -> EvidenceCandidate:
        result = await self.read()
        assert isinstance(result, EvidenceCandidate), result
        return result

    @asynccontextmanager
    async def snapshot(self, seconds: float = 3) -> AsyncIterator[AsyncSession]:
        async with self.sessions.kw["bind"].connect() as connection:
            bound = async_sessionmaker(connection, autoflush=False, expire_on_commit=False)
            async with read_only_snapshot(bound) as reader:
                await _clock(reader, seconds)
                yield reader

    @asynccontextmanager
    async def outer(self, seconds: float = 3) -> AsyncIterator[AsyncSession]:
        async with (
            self.sessions(autoflush=False) as outer,
            outer.begin(),
        ):
            await _clock(outer, seconds)
            yield outer

    async def read(
        self,
        *,
        caller: CallPlace | None = None,
        operation: Operation = OPERATION,
        seconds: float = 3,
    ) -> EvidenceCandidate | EvidenceRefused:
        async with self.snapshot(seconds) as reader:
            return await signed_evidence_in(
                reader,
                caller=caller or self.caller,
                operation=operation,
                live=self.live(),
            )


async def _policy(
    session: AsyncSession,
    tenant: UUID,
    rooms: tuple[str, ...] = (GENERAL, SMALL),
    *,
    attached: tuple[str, ...] = ("tools",),
    internal: tuple[str, ...] = (TEAM,),
    **overrides: object,
) -> int:
    authored = from_yaml_spaces(
        {"north": {"member_roles": [TEAM], "rooms": list(rooms), "mcp_servers": list(attached)}}
    )
    revision = await set_access_policy(
        session,
        tenant_id=tenant,
        policy=TenantAccessPolicy.model_validate(
            {**authored, "internal_role_ids": internal, **overrides}
        ),
    )
    await put_named_spaces(session, tenant_id=tenant, rooms={"north": rooms})
    return revision


async def _set_spaces(room: CertifiedRoom, spaces: dict, **overrides: object) -> int:
    async with room.sessions.begin() as writer:
        revision = await set_access_policy(
            writer,
            tenant_id=room.tenant_id,
            policy=TenantAccessPolicy.model_validate(
                {**from_yaml_spaces(spaces), "internal_role_ids": (TEAM,), **overrides}
            ),
        )
        await put_named_spaces(
            writer,
            tenant_id=room.tenant_id,
            rooms={name: tuple(spec.get("rooms", ())) for name, spec in spaces.items()},
        )
    return revision


async def _tie_address(
    room: CertifiedRoom, *, account_id: UUID | None = None, **changes: object
) -> None:
    """Tie an address to the room's asker as the operator's import does, except for `changes`."""
    fields = {
        "kind": "email",
        "value": "reader@example.test",
        "how": "imported",
        "platform": "discord",
        "platform_user_id": ASKER,
    }
    async with room.sessions.begin() as writer:
        await link(
            writer,
            tenant_id=room.tenant_id,
            account_id=account_id or room.caller.person,
            tie=ExternalId(**(fields | changes)),
        )


async def _install(sessions: Sessions, owner_key: int, raw: RawFacts) -> CertifiedRoom:
    async with sessions.begin() as writer:
        tenant = await make_tenant(writer, workspace_id=raw.guild_id)
        account = await make_account(writer, tenant=tenant)
        workspace = workspace_space_id(tenant.id)
        writer.add(Space(id=workspace, tenant_id=tenant.id, kind="workspace", label="workspace"))
        await _switch(writer, tenant.id, "on")
        revision = await _policy(writer, tenant.id)
        await replace_members(
            writer,
            tenant_id=tenant.id,
            workspace_name="example",
            now=_at(1),
            members={
                ASKER: MemberState(False, (TEAM,)),
                OTHER: MemberState(False, (TEAM,)),
                NONVIEWER: MemberState(False, ()),
                OWNER: MemberState(False, (TEAM,)),
            },
        )
    caller = CallPlace(
        tenant.id,
        "turn",
        "discord",
        "channel",
        account.id,
        ASKER,
        GENERAL,
        THREAD,
        public_thread=True,
        attended=True,
    )
    room = CertifiedRoom(sessions, caller, owner_key, raw, _ordinary(raw), 0, revision)
    return replace(room, generation=await room.publish(raw, room.rows))


@pytest.fixture
async def certified_room(
    sessions: Sessions, room_admission_db_budget: None
) -> AsyncIterator[CertifiedRoom]:
    owner_key = randbits(62)
    async with sessions.begin() as writer:
        await writer.execute(
            text("""
            INSERT INTO discord_gateway_lease (id, holder_owner_key, acquired_at)
            VALUES (1, :owner, :acquired)
            """),
            {"owner": owner_key, "acquired": _at(-1)},
        )
    room = await _install(sessions, owner_key, _publication())
    async with sessions.begin() as gateway:
        await gateway.execute(
            text("SELECT pg_advisory_xact_lock(:gateway), pg_advisory_xact_lock(:owner)"),
            {"gateway": DISCORD_GATEWAY_LOCK_KEY, "owner": owner_key},
        )
        yield replace(room, gateway=gateway)


async def test_room_space_binding_follows_the_fitting_space(certified_room: CertifiedRoom) -> None:
    room = certified_room

    async def current() -> str | None:
        return await room_space_binding(room.sessions, room.caller, clock=lambda: _at(3))

    assert await current() == "north"
    await _set_spaces(
        room,
        {"south": {"member_roles": [TEAM], "rooms": [GENERAL, SMALL], "mcp_servers": ["tools"]}},
    )
    assert await current() == "south"
    await _set_spaces(room, {})
    assert await current() == ""


async def test_room_space_binding_belongs_to_the_room_for_staff_and_guest(
    certified_room: CertifiedRoom,
) -> None:
    from daimon.core.session_compat import ReuseAsIs
    from daimon.core.turn.replace_binding import BindingFacts, binding_decision

    room = certified_room
    raw = replace(
        room.raw,
        roles={**room.raw.roles, "91": VR},
        members=tuple(
            replace(member, role_ids=("91",)) if member.id == OTHER else member
            for member in room.raw.members
        ),
    )
    room = await room.republish(raw, _ordinary(raw, team_rooms=(GENERAL,)))
    await _set_spaces(
        room,
        {"north": {"member_roles": [TEAM], "guest_roles": ["91"], "rooms": [GENERAL, SMALL]}},
    )
    staff = await room_space_binding(room.sessions, room.caller, clock=lambda: _at(3))
    guest = await room_space_binding(
        room.sessions, replace(room.caller, asker_user_id=OTHER), clock=lambda: _at(3)
    )
    assert (staff, guest) == ("north", "north")
    same_session = BindingFacts(
        "openai.persistent_workspace",
        "openai",
        1,
        "agent",
        "scope",
        "model",
        "plan",
        space_binding=staff,
    )
    assert binding_decision(same_session, replace(same_session, space_binding=guest)) == ReuseAsIs()


async def test_stale_room_facts_do_not_change_its_space_binding(
    certified_room: CertifiedRoom,
) -> None:
    room = certified_room
    assert await room_space_binding(room.sessions, room.caller, clock=lambda: _at(3)) == "north"
    assert await room_space_binding(room.sessions, room.caller, clock=lambda: _at(200)) is None
    assert await room_space_binding(room.sessions, room.caller, clock=lambda: _at(3)) == "north"


async def test_missing_or_unreadable_room_facts_do_not_set_a_space_binding(
    certified_room: CertifiedRoom,
) -> None:
    room = certified_room
    absent = replace(
        room.raw,
        channels=tuple(
            channel for channel in room.raw.channels if channel.id not in (GENERAL, THREAD)
        ),
    )
    await room.publish(absent, _ordinary(absent))
    assert await room_space_binding(room.sessions, room.caller, clock=lambda: _at(3)) is None

    class UnreadableSessions:
        kw: dict[str, object] = {}

        def __call__(self, *args: object, **kwargs: object) -> object:
            raise ConnectionError("room facts unavailable")

    assert (
        await room_space_binding(
            UnreadableSessions(),
            room.caller,
            clock=lambda: _at(3),  # type: ignore[arg-type]
        )
        is None
    )


async def test_room_loses_its_space_when_an_outside_reader_has_no_guest_role(
    certified_room: CertifiedRoom,
) -> None:
    room = certified_room
    raw = replace(
        room.raw,
        roles={**room.raw.roles, "91": VR},
        members=tuple(
            replace(member, role_ids=("91",)) if member.id == OTHER else member
            for member in room.raw.members
        ),
    )
    room = await room.republish(raw, _ordinary(raw, team_rooms=(GENERAL,)))
    assert await room_space_binding(room.sessions, room.caller, clock=lambda: _at(3)) == ""


@pytest.mark.parametrize("unpinned", [False, True])
async def test_ordinary_placement_does_not_establish_a_signed_audience(
    certified_room: CertifiedRoom, unpinned: bool
) -> None:
    room = certified_room
    if unpinned:
        async with room.sessions.begin() as writer:
            await _policy(writer, room.tenant_id, ())
    else:
        raw = replace(room.raw, channels=room.raw.channels[:-1])
        await room.publish(raw, _ordinary(raw))
    result = await decide_operation(room.sessions, room.caller, OPERATION, clock=lambda: _at(3))
    assert isinstance(result, Placed), "ordinary placement still opens the Space"
    assert result.classification == "space" and result.fits
    assert result.thread_confirmed is unpinned
    assert result.all_readers_internal is unpinned
    assert isinstance(result.readers, Incomplete), "ordinary placement does not list room viewers"


def inject_certificate_failure(monkeypatch, site, tenant_id):
    from daimon.core._models import Tenant
    from daimon.core.stores import access_policy

    error = ssl.SSLCertVerificationError("private /private/ca.pem 192.0.2.1")
    failed_read = AsyncMock(side_effect=error)

    if site == "roles":
        roles_supported = access_policy._roles_supported

        async def check_roles(session, actual_tenant, policy):
            assert actual_tenant == tenant_id
            with monkeypatch.context() as patch:
                patch.setattr(session, "get", failed_read)
                return await roles_supported(session, actual_tenant, policy)

        monkeypatch.setattr(access_policy, "_roles_supported", check_roles)

        def assert_injected():
            failed_read.assert_awaited_once_with(Tenant, tenant_id)

    else:
        assert site == "spaces"
        monkeypatch.setattr(place_decision, "space_ids", failed_read)

        def assert_injected():
            failed_read.assert_awaited_once()
            assert failed_read.await_args.kwargs["tenant_id"] == tenant_id

    return error, assert_injected


@pytest.mark.parametrize("site", ["roles", "spaces"])
async def test_evidence_preserves_certificate_failure(certified_room, monkeypatch, site):
    room = certified_room
    error, assert_injected = inject_certificate_failure(monkeypatch, site, room.tenant_id)

    with pytest.raises(ssl.SSLCertVerificationError) as caught:
        await room.read()

    assert caught.value is error
    assert_injected()


async def test_committed_room_is_independently_consumable(
    certified_room: CertifiedRoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    room = certified_room
    monkeypatch.setattr(signed_evidence, "_monotonic", lambda: 100.0)
    await _set_tool(room, "tools/write", "deny")
    async with room.sessions() as reader:
        policy, base = await load_access_policy_and_revision(reader, tenant_id=room.tenant_id)
    async with room.snapshot() as reader:
        evidence_base = await signed_evidence.evidence_base_in(
            reader, tenant_id=room.tenant_id, live=room.live()
        )
        assert isinstance(evidence_base, signed_evidence.EvidenceBase)
        assert evidence_base.checked_at == _at(3)
    async with room.outer(5) as outer:
        candidate = await room.candidate()
        result = await confirm_signed_evidence(outer, candidate=candidate)
        assert outer.in_transaction(), "confirmation leaves the outer transaction open"
    assert isinstance(result, SignedEvidence), "the observation is still valid"
    assert {field.name: getattr(result, field.name) for field in fields(result)} == {
        "tenant_id": room.tenant_id,
        "guild_id": GUILD,
        "thread_id": THREAD,
        "thread_type": 11,
        "parent_id": GENERAL,
        "category_id": CATEGORY,
        "receiver": "tools",
        "asker_id": ASKER,
        "person": Person(str(room.caller.person)),
        "asker_standing": "member",
        "asker_platform_admin": False,
        "space_name": "north",
        "settings_json": "{}",
        "room_claim": "team",
        "all_readers_internal": True,
        "viewers": (
            SignedViewer(ASKER, (TEAM,)),
            SignedViewer(OTHER, (TEAM,)),
            SignedViewer(OWNER, (TEAM,)),
        ),
        "history": History((f"discord:{GUILD}:{GENERAL}",), (), (f"discord:{GUILD}:{THREAD}",)),
        "room": ChannelPermissions(THREAD, GENERAL),
        "restrictions": (Restriction("tools/write", "deny", "chat"),),
        "policy": policy,
        "policy_rev": room.revision,
        "policy_digest": base.digest,
        "checked_at": _at(3),
        "valid_until": _at(23),
        "deadline": 120.0,
    }
    assert candidate.proof.scan == SCAN_FACTS
    assert (result.policy.automatic_channel_rules, result.policy.automatic_public_threads) == (
        {GENERAL: ChannelRule(), SMALL: ChannelRule()},
        {THREAD: GENERAL},
    )
    assert result.policy.automatic_unknown_narrow and not result.policy.automatic_facts_missing


@pytest.mark.parametrize("rule", ["ask", "deny"])
async def test_room_read_rejects_a_restricted_tool(
    certified_room: CertifiedRoom, monkeypatch: pytest.MonkeyPatch, rule: str
) -> None:
    room = certified_room
    op_a = replace(OPERATION, tool="read_a")
    op_b = replace(OPERATION, tool="read_b")

    candidate_b = await room.read(operation=op_b)
    assert isinstance(candidate_b, EvidenceCandidate)
    async with room.outer(5) as outer:
        original = await confirm_signed_evidence(outer, candidate=candidate_b)
    assert isinstance(original, SignedEvidence)

    await _set_tool(room, "tools/read_b", rule)
    candidate_a = await room.read(operation=op_a)
    assert isinstance(candidate_a, EvidenceCandidate)
    async with room.outer(5) as outer:
        current = await confirm_signed_evidence(outer, candidate=candidate_a)
    assert isinstance(current, SignedEvidence)
    assert (current.policy_rev, current.policy_digest) == (
        original.policy_rev,
        original.policy_digest,
    )
    assert Restriction("tools/read_b", rule, "chat") in current.restrictions
    assert await room.read(operation=op_b) == EvidenceRefused("policy_denied")


@pytest.mark.parametrize(
    ("asker", "role_bits", "overwrite_bits", "expected"),
    [
        (ASKER, 0, 0, False),
        (OWNER, 0, 0, True),
        (ASKER, 8, 0, True),
        (ASKER, 32, 0, True),
        (ASKER, 1, 0, False),
        (ASKER, 0, 32, False),
    ],
)
async def test_certified_asker_platform_admin_uses_guild_permissions(
    certified_room: CertifiedRoom,
    asker: str,
    role_bits: int,
    overwrite_bits: int,
    expected: bool,
) -> None:
    room = certified_room
    raw = room.raw
    parent = raw.channels[1]
    raw = replace(
        raw,
        roles={**raw.roles, TEAM: VR | role_bits},
        channels=(
            raw.channels[0],
            replace(
                parent, overwrites=(*parent.overwrites, Overwrite(MEMBER, ASKER, overwrite_bits, 0))
            ),
            *raw.channels[2:],
        ),
    )
    room = await room.republish(raw, _ordinary(raw))
    candidate = await room.read(caller=replace(room.caller, asker_user_id=asker))
    assert isinstance(candidate, EvidenceCandidate), candidate
    async with room.outer(5) as outer:
        confirmed = await confirm_signed_evidence(outer, candidate=candidate)
    assert isinstance(confirmed, SignedEvidence), confirmed
    assert candidate.facts.asker_platform_admin is expected
    assert confirmed.asker_platform_admin is expected


@pytest.mark.parametrize(
    ("case", "changes"),
    [
        pytest.param(case, changes, id=case)
        for case, changes in (
            ("default-view", {}),
            ("default-denied", {}),
            ("discovery", {"preview_features": ("DISCOVERABLE",)}),
            ("preview", {"preview_features": ("PREVIEW_ENABLED",)}),
            ("both-features", {"preview_features": ("DISCOVERABLE", "PREVIEW_ENABLED")}),
        )
    ],
)
async def test_signed_destination_requires_certified_preview(certified_room, case, changes):
    room = certified_room
    await room.candidate()
    raw = room.raw
    if case == "default-view":
        raw = replace(raw, roles={**raw.roles, GUILD: VR})
        raw = _channel(raw, GENERAL, overwrites=(Overwrite(MEMBER, NONVIEWER, 0, VR),))
        raw = _channel(raw, SMALL, overwrites=(Overwrite(MEMBER, NONVIEWER, 0, VR),))
    if "preview_features" in changes:
        changes = {
            **changes,
            "preview_features": preview_features(list(changes["preview_features"])),
        }
    room = await room.republish(raw, _ordinary(raw), scan_facts=replace(SCAN_FACTS, **changes))
    found = await room.read()
    if case in {"default-view", "default-denied"}:
        assert isinstance(found, EvidenceCandidate), found
        assert tuple(viewer.discord_id for viewer in found.facts.viewers) == (
            ASKER,
            OTHER,
            OWNER,
        ), "the roleless nonviewer remains outside either destination"
    else:
        assert found == EvidenceRefused("policy_denied"), (
            "the certified condition closes the destination"
        )


def test_confirmed_history_only_closes_threads_it_was_given():
    raw = replace(
        _publication(),
        channels=(
            *_publication().channels,
            Channel("91", 11, SMALL),
            Channel("92", 12, SMALL),
            Channel("93", 11, GENERAL),
            Channel("94", 11, GENERAL),
            Channel("95", 11, SMALL),
        ),
    )
    rows = (
        StoredChannelFact(GENERAL, None, False, False),
        StoredChannelFact(SMALL, None, False, False),
        StoredChannelFact(THREAD, GENERAL, False, False, public_thread=True),
        StoredChannelFact("91", SMALL, False, False, public_thread=True),
        StoredChannelFact("92", SMALL, False, False, public_thread=True),
        StoredChannelFact("93", SMALL, False, False, public_thread=True),
        StoredChannelFact("94", GENERAL, False, False, public_thread=True),
        StoredChannelFact("95", SMALL, False, False, public_thread=True),
    )
    room, other, dest, public, private, mismatch, unseen, closed = (
        f"discord:{GUILD}:{i}" for i in (GENERAL, SMALL, THREAD, "91", "92", "93", "94", "95")
    )
    foreign = "discord:10:91"
    for history, expected in (
        (
            History(
                (other, room, room),
                (closed,),
                (public, mismatch, dest, dest, private, foreign, THREAD, closed),
            ),
            History((room, other), (THREAD, foreign, private, mismatch, closed), (dest, public)),
        ),
        (
            History((other,), (dest, dest), (dest, private, public)),
            History((other,), (dest, private), (public,)),
        ),
    ):
        result = confirmed_history(history, raw=raw, rows=rows)
        assert result == expected
        assert unseen not in result.closed_threads
        assert confirmed_history(result, raw=raw, rows=rows) == result


@pytest.mark.parametrize(
    "change",
    [
        "missing tenant",
        "archive",
        "platform",
        "external guild",
        "derived tenant",
        "raw guild",
        "account",
        "dm",
        "routine",
        "unknown",
        "routine id",
        "non discord",
        "handshake",
        "listing",
        "held away",
        "public false",
        "unattended",
        "reach",
        "same destination",
        "missing asker",
        "bad parent",
        "bad thread",
        "agent",
        "server",
        "server_url",
        "tool",
        "blank agent",
        "blank server",
        "blank server_url",
        "blank tool",
    ],
)
async def test_installation_and_input_are_bound(certified_room: CertifiedRoom, change: str) -> None:
    room = certified_room
    caller, operation = room.caller, OPERATION
    if change == "missing tenant":
        caller = replace(caller, tenant_id=uuid4())
    elif change == "archive":
        await room.write("UPDATE tenants SET archived_at=:now WHERE id=:tenant", now=_at(1))
    elif change == "platform":
        await room.write("UPDATE tenants SET platform='cli' WHERE id=:tenant")
    elif change == "external guild":
        await room.write("UPDATE tenants SET external_id='01' WHERE id=:tenant")
    elif change == "derived tenant":
        await room.write("UPDATE tenants SET external_id='10' WHERE id=:tenant")
    elif change == "raw guild":
        room = replace(room, raw=replace(room.raw, guild_id="10"))
    elif change in ("handshake", "listing"):
        operation = replace(operation, tool=None, listing=change == "listing")
    elif change.removeprefix("blank ") in ("agent", "server", "server_url", "tool"):
        field = change.removeprefix("blank ")
        operation = replace(
            operation, **{field: " " if field != change else f" {getattr(operation, field)} "}
        )
    else:
        updates = {
            "account": {"person": "user-1"},
            "dm": {"kind": "dm"},
            "routine": {"entry": "routine"},
            "unknown": {"entry": "unknown"},
            "routine id": {"routine_id": uuid4()},
            "non discord": {"platform": "cli"},
            "held away": {"held": SMALL},
            "public false": {"public_thread": False},
            "unattended": {"attended": False},
            "reach": {"reach": True},
            "same destination": {"thread_id": GENERAL},
            "missing asker": {"asker_user_id": None},
            "bad parent": {"room_id": "01"},
            "bad thread": {"thread_id": " 10"},
        }
        caller = replace(caller, **updates[change])
    reason = "not_public" if change == "public false" else "invalid"
    assert await room.read(caller=caller, operation=operation) == EvidenceRefused(reason)


async def test_two_guilds_do_not_share_evidence(certified_room: CertifiedRoom) -> None:
    room = certified_room
    guild = "10"
    raw = replace(
        room.raw,
        guild_id=guild,
        roles={guild: 0, TEAM: VR},
        members=(replace(room.raw.members[0], role_ids=(guild, TEAM)), *room.raw.members[1:]),
    )
    other = await _install(room.sessions, room.owner_key, raw)
    first, second = await room.candidate(), await other.candidate()
    assert first.facts.guild_id == GUILD and second.facts.guild_id == guild
    async with room.snapshot() as reader:
        assert await signed_evidence_in(
            reader, caller=room.caller, operation=OPERATION, live=other.live()
        ) == EvidenceRefused("invalid")


async def _stored_change(room: CertifiedRoom, **changes: object) -> None:
    await room.write(
        "UPDATE tenant_access_policies SET policy=policy || CAST(:fields AS jsonb) WHERE tenant_id=:tenant",
        fields=json.dumps(changes),
    )


async def _set_tool(installation: CertifiedRoom, key: str, value: str | None, **options) -> None:
    async with installation.sessions.begin() as writer:
        row = _rule(
            installation.tenant_id,
            options.pop("space", None),
            key,
            value,
            url=options.pop("url", OPERATION.server_url),
            agent=options.pop("agent", AGENT),
            **options,
        )
        writer.add(row)


@pytest.mark.parametrize("case", ["both", "raw only", "ordinary only"])
async def test_missing_thread_never_uses_parent_authority(certified_room: CertifiedRoom, case: str):
    room = certified_room
    raw = room.raw if case == "raw only" else replace(room.raw, channels=room.raw.channels[:-1])
    rows = (
        room.rows
        if case == "ordinary only"
        else {k: v for k, v in room.rows.items() if k != THREAD}
    )
    missing = replace(room, raw=raw, rows=rows)
    assert await missing.read() == EvidenceRefused("not_public")


def _channel(raw: RawFacts, channel_id: str, **updates: object) -> RawFacts:
    return replace(
        raw,
        channels=tuple(replace(c, **updates) if c.id == channel_id else c for c in raw.channels),
    )


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("text", None),
        ("announcement", None),
        ("forum", None),
        ("media", None),
        ("private", "not_public"),
        ("incompatible", "not_public"),
        ("different raw parent", "not_public"),
        ("different ordinary parent", "not_public"),
        ("public false", "not_public"),
        ("contained", "not_internal"),
        ("mark", None),
        ("parent contained", "not_internal"),
        ("parent mark", None),
        ("narrow", "invalid"),
        ("ordinary parent absent", "not_public"),
        ("raw parent absent", "not_public"),
        ("both parents absent", "not_public"),
        ("ordinary parent public", "not_public"),
    ],
)
async def test_exact_public_destination(
    certified_room: CertifiedRoom, case: str, reason: str | None
) -> None:
    room = certified_room
    await room.candidate()
    raw, rows = room.raw, dict(room.rows)
    facts = SCAN_FACTS
    parent_type = {"text": 0, "announcement": 5, "forum": 15, "media": 16}.get(case)
    if parent_type is not None:
        raw = _channel(raw, GENERAL, type=parent_type)
        raw = _channel(raw, THREAD, type=10 if case == "announcement" else 11)
        rows = _ordinary(raw)
    elif case == "private":
        raw = _channel(raw, THREAD, type=12)
    elif case == "incompatible":
        raw = _channel(raw, THREAD, type=10)
    elif case == "different raw parent":
        raw = _channel(raw, THREAD, parent_id=SMALL)
    elif case == "different ordinary parent":
        rows[THREAD] = replace(rows[THREAD], parent_id=SMALL)
    elif case == "public false":
        rows[THREAD] = replace(rows[THREAD], public_thread=False)
    elif case in ("contained", "mark", "narrow", "parent contained", "parent mark"):
        target = GENERAL if case in ("parent contained", "parent mark") else THREAD
        flag = {
            "contained": "contained",
            "mark": "team_by_mark",
            "narrow": "narrow",
            "parent contained": "contained",
            "parent mark": "team_by_mark",
        }[case]
        rows[target] = replace(rows[target], facts=replace(rows[target].facts, **{flag: True}))
    elif case == "ordinary parent public":
        rows[GENERAL] = replace(rows[GENERAL], public_thread=True)
    else:
        if case in ("raw parent absent", "both parents absent"):
            raw = replace(
                raw, channels=tuple(c for c in raw.channels if c.id not in (GENERAL, THREAD))
            )
        facts = replace(facts, categories={SMALL: CATEGORY})
        if case in ("ordinary parent absent", "both parents absent"):
            del rows[GENERAL]
    room = await room.republish(raw, rows, scan_facts=facts)
    result = await room.read()
    if reason is None:
        assert isinstance(result, EvidenceCandidate), result
        assert result.facts.thread_type == (10 if case == "announcement" else 11)
    else:
        assert result == EvidenceRefused(reason)


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("no category", "uncategorized"),
        ("raw parent absent", None),
        ("raw parent unrelated", None),
        ("writer ban", "policy_denied"),
    ],
)
async def test_category_is_certified(
    certified_room: CertifiedRoom, case: str, reason: str | None
) -> None:
    room = certified_room
    await room.candidate()
    if case == "no category":
        room = await room.republish(
            room.raw, room.rows, scan_facts=replace(SCAN_FACTS, categories={SMALL: CATEGORY})
        )
    elif case.startswith("raw parent"):
        room = replace(
            room,
            raw=_channel(
                room.raw, GENERAL, parent_id=None if case == "raw parent absent" else SMALL
            ),
        )
    else:
        await _stored_change(room, category_rules={CATEGORY: {"writers": "none"}})
    result = await room.read()
    if reason is None:
        assert isinstance(result, EvidenceCandidate), result
        assert result.facts.category_id == CATEGORY
    else:
        assert result == EvidenceRefused(reason)


@pytest.mark.parametrize(
    "case",
    [
        "off",
        "shadow",
        "on",
        "inside",
        "own",
        "excluded thread",
        "excluded parent",
        "no thread writers",
        "no parent writers",
    ],
)
async def test_strict_policy_ignores_ordinary_hold_mode(
    certified_room: CertifiedRoom, case: str
) -> None:
    room = certified_room
    if case in ("off", "shadow", "on"):
        async with room.sessions.begin() as writer:
            await _switch(writer, room.tenant_id, case, key="audience_hold")
        raw = _channel(room.raw, SMALL, overwrites=())
        rows = _ordinary(raw)
        for channel in (GENERAL, SMALL, THREAD):
            rows[channel] = replace(rows[channel], facts=replace(rows[channel].facts, narrow=True))
        room = await room.republish(raw, rows)
        result = await room.candidate()
        policy = result.facts.policy
        assert policy.automatic_channel_rules[GENERAL] == ChannelRule(readers="inside")
        assert THREAD not in policy.automatic_channel_rules
        assert policy.automatic_public_threads == {THREAD: GENERAL}
        assert policy.automatic_unknown_narrow and not policy.automatic_facts_missing
        assert result.facts.room.readers == "inside"
        assert result.facts.history == History(
            (f"discord:{GUILD}:{GENERAL}",), (), (f"discord:{GUILD}:{THREAD}",)
        )
        return
    if case in ("inside", "own"):
        await _stored_change(
            room,
            channel_rules={
                GENERAL: {"readers": case, "writers": "own" if case == "own" else "any"}
            },
        )
        result = await room.candidate()
        assert result.facts.room.readers == case
        assert result.facts.room.writers == ("own" if case == "own" else "any")
        assert result.facts.room.home == (GENERAL if case == "own" else None)
        return
    if case == "excluded parent":
        async with room.sessions.begin() as writer:
            await _policy(writer, room.tenant_id, (SMALL,), excluded_room_ids=[GENERAL])
        room = await room.republish(room.raw, room.rows)
    elif case == "excluded thread":
        await _stored_change(room, excluded_room_ids=[THREAD])
    else:
        await _stored_change(
            room,
            channel_rules={THREAD if case == "no thread writers" else GENERAL: {"writers": "none"}},
        )
    assert await room.read() == EvidenceRefused("policy_denied")


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("off", "space_denied"),
        ("shadow", "space_denied"),
        ("implicit", "space_denied"),
        ("ambiguous", "space_denied"),
        ("unique unpinned", None),
        ("unpinned guest viewer", "space_denied"),
        ("unpinned non-internal member", "space_denied"),
        ("pinned elsewhere", "space_denied"),
        ("stale named pin", "space_denied"),
        ("removed named pin", "space_denied"),
        ("room-set pin", None),
        ("pinned guest viewer", None),
        ("team room outsider", "space_denied"),
        ("non-internal asker", "space_denied"),
        ("missing pin", "space_denied"),
        ("wrong pin", "space_denied"),
        ("unattached", "space_denied"),
        ("guest asker", "space_denied"),
        ("outsider", "space_denied"),
        ("empty internal", "not_internal"),
        ("internal guest viewer", None),
    ],
)
async def test_spaces_switch_and_attachment(
    certified_room: CertifiedRoom, case: str, reason: str | None
) -> None:
    room = certified_room
    if case in ("off", "shadow"):
        await room.write(
            "UPDATE feature_values SET value=:value WHERE tenant_id=:tenant AND key='spaces'",
            value=case,
        )
    elif case in ("missing pin", "wrong pin"):
        if case == "missing pin":
            await room.write(
                "DELETE FROM space_rooms WHERE tenant_id=:tenant AND channel_id=:room", room=GENERAL
            )
        else:
            await room.write(
                "UPDATE space_rooms SET space_id=:space WHERE tenant_id=:tenant AND channel_id=:room",
                room=GENERAL,
                space=workspace_space_id(room.tenant_id),
            )
    elif case == "empty internal":
        await _stored_change(room, internal_role_ids=[], team_role_ids=[])
    else:
        north = {"member_roles": [TEAM], "rooms": [GENERAL, SMALL], "mcp_servers": ["tools"]}
        authored = {"north": north}
        if case == "implicit":
            authored.clear()
        outside = case in (
            "unpinned guest viewer",
            "unpinned non-internal member",
            "pinned guest viewer",
            "team room outsider",
            "non-internal asker",
        )
        if case in (
            "unique unpinned",
            "ambiguous",
            "unpinned guest viewer",
            "unpinned non-internal member",
            "stale named pin",
            "removed named pin",
            "room-set pin",
            "pinned elsewhere",
        ):
            north["rooms"] = []
            if case == "ambiguous":
                authored["south"] = {"member_roles": [TEAM]}
        if case == "pinned elsewhere":
            authored["south"] = {"member_roles": ["91"], "rooms": [GENERAL]}
        if outside and case != "team room outsider":
            roles_key = (
                "member_roles"
                if case in ("unpinned non-internal member", "non-internal asker")
                else "guest_roles"
            )
            north.setdefault(roles_key, []).append("91")
        if case == "unattached":
            north["mcp_servers"] = []
        if case == "guest asker":
            north.update(member_roles=["91"], guest_roles=[TEAM])
        if case in ("outsider", "internal guest viewer"):
            north["member_roles"] = ["91"]
            if case == "internal guest viewer":
                north["guest_roles"] = [TEAM]
        async with room.sessions.begin() as writer:
            await set_access_policy(
                writer,
                tenant_id=room.tenant_id,
                policy=TenantAccessPolicy.model_validate(
                    {**from_yaml_spaces(authored), "internal_role_ids": [TEAM]}
                ),
            )
            await put_named_spaces(
                writer,
                tenant_id=room.tenant_id,
                rooms={name: tuple(spec.get("rooms", ())) for name, spec in authored.items()},
            )
        if case == "stale named pin":
            await room.write(
                "INSERT INTO space_rooms (tenant_id, channel_id, space_id) VALUES (:tenant, :room, :space)",
                room=GENERAL,
                space=named_space_id(room.tenant_id, "north"),
            )
        if case in ("removed named pin", "room-set pin"):
            space = uuid4()
            await room.write(
                "INSERT INTO spaces (id, tenant_id, kind, label) VALUES (:space, :tenant, :kind, 'retired')",
                space=space,
                kind="space" if case == "removed named pin" else "room_set",
            )
            await room.write(
                "INSERT INTO space_rooms (tenant_id, channel_id, space_id) VALUES (:tenant, :room, :space)",
                room=GENERAL,
                space=space,
            )
        raw = room.raw
        if outside:
            target = ASKER if case == "non-internal asker" else OTHER
            raw = replace(
                raw,
                roles={**raw.roles, "91": VR},
                members=tuple(
                    replace(member, role_ids=("91",)) if member.id == target else member
                    for member in raw.members
                ),
            )
            if target == ASKER:
                await room.write(
                    "UPDATE workspace_members SET role_ids=:roles WHERE tenant_id=:tenant AND platform_user_id=:asker",
                    roles=["91"],
                    asker=ASKER,
                )
        if case in ("outsider", "internal guest viewer"):
            raw = replace(
                raw,
                roles={**raw.roles, "91": 0},
                members=(replace(raw.members[0], role_ids=(TEAM, "91")), *raw.members[1:]),
            )
            await room.write(
                "UPDATE workspace_members SET role_ids=:roles WHERE tenant_id=:tenant AND platform_user_id=:asker",
                roles=[TEAM, "91"],
                asker=ASKER,
            )
        rows = _ordinary(raw, team_rooms=(GENERAL,)) if outside else room.rows
        if outside:
            assert rows[GENERAL].facts.team_by_mark
        room = await room.republish(raw, rows)
    result = await room.read()
    if reason is None:
        assert isinstance(result, EvidenceCandidate), result
        outside_guest = case == "pinned guest viewer"
        assert result.facts.all_readers_internal is not outside_guest
        assert SignedViewer(OTHER, ("91",) if outside_guest else (TEAM,)) in result.facts.viewers
    else:
        assert result == EvidenceRefused(reason)


@pytest.mark.parametrize("case", ["permissions", "absent asker", "bot asker"])
async def test_every_viewer_is_counted(certified_room: CertifiedRoom, case: str) -> None:
    room = certified_room
    if case != "permissions":
        caller = replace(room.caller, asker_user_id=BOT if case == "bot asker" else NONVIEWER)
        assert await room.read(caller=caller) == EvidenceRefused("not_internal")
        return

    administrator = "91"
    raw = replace(
        room.raw,
        roles={**room.raw.roles, administrator: DISCORD_ADMINISTRATOR},
        members=tuple(
            replace(member, role_ids=(TEAM, administrator)) if member.id == NONVIEWER else member
            for member in room.raw.members
        ),
    )
    raw = _channel(
        raw,
        GENERAL,
        overwrites=(Overwrite(MEMBER, OTHER, DISCORD_VIEW_CHANNEL, VR ^ DISCORD_VIEW_CHANNEL),),
    )
    await room.write(
        "UPDATE workspace_members SET role_ids=:roles WHERE tenant_id=:tenant AND platform_user_id=:user",
        user=NONVIEWER,
        roles=[TEAM, administrator],
    )
    room = await room.republish(raw, _ordinary(raw))
    result = await room.candidate()
    assert result.facts.viewers == (
        SignedViewer(ASKER, (TEAM,)),
        SignedViewer(OTHER, (TEAM,)),
        SignedViewer(NONVIEWER, (TEAM, administrator)),
        SignedViewer(OWNER, (TEAM,)),
    )
    assert f"discord:{GUILD}:{GENERAL}" not in result.facts.history.rooms


@pytest.mark.parametrize(
    "case",
    [
        "complete",
        "ordinary missing",
        "excluded thread",
        "excluded room",
        "denied history",
        "voice",
        "stage",
        "uncategorized-source",
    ],
)
async def test_history_can_only_shrink(certified_room: CertifiedRoom, case: str) -> None:
    room = certified_room
    await room.candidate()
    public, private, missing = "91", "92", "93"
    voice, stage = "95", "96"
    raw = _channel(room.raw, SMALL, overwrites=())
    raw = replace(
        raw,
        channels=(
            *raw.channels,
            Channel(public, 11, SMALL),
            Channel(private, 12, SMALL),
            Channel(missing, 11, GENERAL),
        ),
    )
    facts = SCAN_FACTS
    attached_rooms = (GENERAL, SMALL)
    if case in {"voice", "stage"}:
        channel = Channel(voice, 2) if case == "voice" else Channel(stage, 13)
        raw = replace(raw, channels=(*raw.channels, channel))
        attached_rooms += (channel.id,)
    if case == "uncategorized-source":
        facts = replace(facts, categories={GENERAL: CATEGORY})
    if case in {"voice", "stage"}:
        async with room.sessions.begin() as writer:
            await _policy(writer, room.tenant_id, attached_rooms)
    rows = _ordinary(raw)
    del rows[missing]
    if case == "ordinary missing":
        del rows[SMALL]
    if case == "excluded thread":
        await _stored_change(room, excluded_room_ids=[public])
    if case == "excluded room":
        async with room.sessions.begin() as writer:
            await _policy(writer, room.tenant_id, (GENERAL,), excluded_room_ids=[SMALL])
    if case == "denied history":
        await _stored_change(room, channel_rules={SMALL: {"readers": "inside"}})
    room = await room.republish(raw, rows, scan_facts=facts)
    if case in {"voice", "stage", "uncategorized-source"}:
        ordinary = await decide_operation(
            room.sessions, room.caller, OPERATION, clock=lambda: _at(3)
        )
        assert isinstance(ordinary, Placed), ordinary
        assert {f"discord:{GUILD}:{key}" for key in attached_rooms[1:]} <= set(
            ordinary.history.rooms
        ), "the ordinary calculation includes each source"
        assert f"discord:{GUILD}:{public}" in ordinary.history.open_threads, (
            "the ordinary calculation includes the public source thread"
        )
    result = await room.candidate()
    general, small, main, other, hidden, unconfirmed = (
        f"discord:{GUILD}:{item}" for item in (GENERAL, SMALL, THREAD, public, private, missing)
    )
    expected = {
        "complete": History((general, small), (hidden, unconfirmed), (main, other)),
        "ordinary missing": History((general,), (other, hidden, unconfirmed), (main,)),
        "excluded thread": History((general, small), (other, hidden, unconfirmed), (main,)),
        "excluded room": History((general,), (other, hidden, unconfirmed), (main,)),
        "denied history": History((general,), (other, hidden, unconfirmed), (main,)),
        "voice": History((general, small), (hidden, unconfirmed), (main, other)),
        "stage": History((general, small), (hidden, unconfirmed), (main, other)),
        "uncategorized-source": History((general, small), (hidden, unconfirmed), (main, other)),
    }
    assert result.facts.history == expected[case]
    if case == "complete":
        ordinary_rows = tuple(
            StoredChannelFact(
                key,
                value.parent_id,
                value.facts.contained,
                value.facts.narrow,
                value.facts.team_by_mark,
                value.public_thread or key == private,
            )
            for key, value in rows.items()
        )
        contradictory_history = History((general, small), (unconfirmed,), (hidden, main, other))
        assert (
            confirmed_history(
                contradictory_history,
                raw=raw,
                rows=ordinary_rows,
            )
            == expected[case]
        ), "an ordinary public flag cannot open a certified private thread"


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("swap bots", "policy_denied"),
        ("administrator", None),
        ("parent overwrite", "policy_denied"),
        ("parent history only", "policy_denied"),
        ("other history", "policy_denied"),
    ],
)
async def test_only_the_certified_bot_counts(
    certified_room: CertifiedRoom, case: str, reason: str | None
) -> None:
    room = certified_room
    if case == "swap bots":
        room = await room.republish(room.raw, room.rows, bot=SECOND_BOT)
    else:
        target = SMALL if case == "other history" else GENERAL
        denied = DISCORD_READ_HISTORY if case == "parent history only" else VR
        raw = _channel(room.raw, target, overwrites=(Overwrite(MEMBER, BOT, 0, denied),))
        if case == "administrator":
            raw = replace(
                raw,
                roles={**raw.roles, "91": DISCORD_ADMINISTRATOR},
                members=tuple(
                    replace(m, role_ids=("91",)) if m.id == BOT else m for m in raw.members
                ),
            )
        room = await room.republish(raw, _ordinary(raw))
    result = await room.read()
    if reason is None:
        assert isinstance(result, EvidenceCandidate), result
    else:
        assert result == EvidenceRefused(reason)


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("alias", "policy_denied"),
        ("different URL", None),
        ("different agent", None),
        ("room", "policy_denied"),
        ("other room", None),
        ("other tool", None),
        ("ask", "policy_denied"),
        ("allow", None),
        ("receiver ask", "policy_denied"),
        ("receiver deny", "policy_denied"),
        ("receiver ask with exact allow", "policy_denied"),
        ("receiver deny with exact allow", "policy_denied"),
        ("receiver allow", None),
        ("renamed", "policy_denied"),
        ("cleared rename", None),
        ("chat and routines", "policy_denied"),
    ],
)
async def test_exact_receiver_restrictions(
    certified_room: CertifiedRoom, case: str, reason: str | None
) -> None:

    room = certified_room
    space = named_space_id(room.tenant_id, "north")
    operation = OPERATION
    if case in ("renamed", "cleared rename"):
        old, new = next(iter(RENAMED_DAIMON_TOOLS.items()))
        operation = replace(operation, tool=new)
        # Renames are keyed to the built-in server, even when mounted under an alias.
        await _set_tool(room, f"{DAIMON_SERVER_NAME}/{old}", "deny", space=space)
        if case == "cleared rename":
            await _set_tool(room, f"{DAIMON_SERVER_NAME}/{new}", None, space=space)
    elif case == "chat and routines":
        async with room.sessions.begin() as writer:
            row = _rule(room.tenant_id, space, "tools/read", "deny", url=OPERATION.server_url)
            row.scope = "chat_and_routines"
            writer.add(row)
    else:
        key, value, options = {
            "alias": ("alias/read", "deny", {}),
            "different URL": ("tools/read", "deny", {"url": "https://other.example/mcp"}),
            "different agent": ("tools/read", "deny", {"agent": "agent_other"}),
            "room": ("tools/read", "deny", {"space": space, "room": GENERAL}),
            "other room": ("tools/read", "deny", {"space": space, "room": SMALL}),
            "other tool": ("tools/write", "deny", {}),
            "ask": ("tools/read", "ask", {}),
            "allow": ("tools/read", "allow", {"space": space}),
            "receiver ask": ("tools/*", "ask", {"space": space}),
            "receiver deny": ("tools/*", "deny", {"space": space}),
            "receiver ask with exact allow": ("tools/*", "ask", {"space": space}),
            "receiver deny with exact allow": ("tools/*", "deny", {"space": space}),
            "receiver allow": ("tools/*", "allow", {"space": space}),
        }[case]
        await _set_tool(room, key, value, **options)
        if case in ("receiver ask with exact allow", "receiver deny with exact allow"):
            await _set_tool(room, "tools/read", "allow", space=space)
    result = await room.read(operation=operation)
    if reason is not None:
        assert result == EvidenceRefused(reason)
    else:
        assert isinstance(result, EvidenceCandidate), result
        expected = {
            "other tool": (Restriction("tools/write", "deny", "chat"),),
            "allow": (Restriction("tools/read", "allow", "chat"),),
            "receiver allow": (Restriction("tools/*", "allow", "chat"),),
        }
        assert result.facts.restrictions == expected.get(case, ())


def _attended_write(**changes):
    """An attended write beside a read, with a matching registration and call."""
    from daimon.core.door_registration import eligible_door_registrations

    from .test_door_selection import REVISE, _settings

    settings = _settings(
        reports={
            "name": "tools",
            "audience": "tools",
            "workspaces": [f"discord:{GUILD}"],
            "door": {
                "tools": [["read", "read"], ["revise", "write"], ["send_mail", "write"]],
                "cards": {"revise": REVISE},
            },
            **changes,
        }
    )
    (registration,) = eligible_door_registrations(settings)
    return (
        settings,
        registration,
        replace(OPERATION, server_url=registration.local_url, tool="revise"),
    )


async def _write_evidence(room: CertifiedRoom, installed, **changes):
    settings, registration, operation = installed
    request = dict(
        caller=room.caller,
        operation=operation,
        settings=settings,
        registration=registration,
        agent_name="reader",
        policy=ToolSafetyPolicy(),
        live=room.live(),
    )
    async with room.snapshot() as reader:
        return await signed_evidence.signed_write_evidence_in(reader, **(request | changes))


@pytest.mark.parametrize(
    ("exact", "wildcard", "expected"),
    [
        ("ask", "allow", "ask"),
        ("allow", "ask", "ask"),
        ("deny", "ask", "deny"),
        ("ask", "deny", "deny"),
        ("allow", "allow", None),
    ],
)
async def test_write_evidence_keeps_the_human_requirement(
    certified_room: CertifiedRoom, exact: str, wildcard: str, expected: str | None
) -> None:
    room = certified_room
    installed = _attended_write()
    _, registration, operation = installed
    space = named_space_id(room.tenant_id, "north")
    for tool, rule in (("revise", exact), ("*", wildcard)):
        await _set_tool(room, f"tools/{tool}", rule, space=space, url=registration.local_url)

    ordinary = await room.read(operation=operation)
    if expected is None:
        assert isinstance(ordinary, EvidenceCandidate)
    else:
        assert ordinary == EvidenceRefused("policy_denied"), "a read still refuses ask and deny"

    candidate = await _write_evidence(room, installed)
    if expected == "deny":
        assert candidate == EvidenceRefused("policy_denied")
        return
    assert isinstance(candidate, EvidenceCandidate), candidate
    async with room.outer(5) as outer:
        confirmed = await confirm_signed_evidence(outer, candidate=candidate)
    assert isinstance(confirmed, SignedEvidence)
    assert {(r.tool_key, r.rule) for r in confirmed.restrictions} == {
        ("tools/revise", exact),
        ("tools/*", wildcard),
    }


async def test_write_evidence_needs_the_declared_attended_operation(
    certified_room: CertifiedRoom,
) -> None:
    room = certified_room
    installed = _attended_write()
    _, registration, operation = installed
    assert isinstance(await _write_evidence(room, installed), EvidenceCandidate)
    denied = EvidenceRefused("policy_denied")
    for change in (
        {"operation": replace(operation, tool="read")},
        {"operation": replace(operation, tool="send_mail")},
        {"operation": replace(operation, tool=None)},
        {"operation": replace(operation, server_url="https://other.example/mcp")},
        {"operation": replace(operation, server="other")},
        {"registration": replace(registration, digest="stale")},
        {"agent_name": "other"},
        {"caller": replace(room.caller, held=GENERAL)},
        {"policy": ToolSafetyPolicy(denied=("tools/revise",))},
    ):
        assert await _write_evidence(room, installed, **change) == denied, change
    for changed in ({"workspaces": ["discord:400"]}, {"channel_scoped": True}):
        assert await _write_evidence(room, _attended_write(**changed)) == denied, changed


async def test_stored_policy_identity_and_detachment(certified_room: CertifiedRoom) -> None:
    room = certified_room
    async with room.sessions() as reader:
        policy, base = await load_access_policy_and_revision(reader, tenant_id=room.tenant_id)
    first = await room.candidate()
    assert (first.facts.policy_rev, first.facts.policy_digest) == (base.rev, base.digest)
    assert first.facts.policy.spaces == policy.spaces
    await _stored_change(room, channel_rules={GENERAL: {"readers": "own", "writers": "own"}})
    second = await room.candidate()
    assert second.facts.policy_rev == first.facts.policy_rev
    assert second.facts.policy_digest != first.facts.policy_digest
    assert second.facts.room.writers == "own" and first.facts.room.writers == "any"
    second.facts.policy.spaces["north"]["rooms"].clear()
    assert first.facts.policy.spaces["north"]["rooms"] == [GENERAL, SMALL]
    assert (await room.candidate()).facts.policy.spaces["north"]["rooms"] == [GENERAL, SMALL]


async def test_settings_and_address_are_the_decisions_own(certified_room: CertifiedRoom) -> None:
    """Both come from the snapshot the permission came from, and nothing changes them after."""
    from daimon.core.door_comparison import read_document_for

    room = certified_room

    async def change(name: str) -> None:
        north = {
            "member_roles": [TEAM],
            "rooms": [GENERAL, SMALL],
            "mcp_servers": {"tools": {"folders": [name]}},
        }
        await _set_spaces(room, {"north": north})
        await _tie_address(room, value=f"{name}@example.test")

    def shown(document: Document) -> tuple[object, ...]:
        (space,) = document.place.spaces
        person = document.caller.person
        return space.name, space.standing, space.settings, person.email, person.email_how

    await change("before")
    async with room.snapshot() as reader:
        await reader.execute(text("SELECT id FROM tenants"))
        await change("after")
        decided = await signed_evidence_in(
            reader, caller=room.caller, operation=OPERATION, live=room.live()
        )
    assert isinstance(decided, EvidenceCandidate), decided
    decided.facts.policy.spaces["north"]["mcp_servers"]["tools"]["folders"].append("added")
    async with room.outer() as outer:
        evidence = await confirm_signed_evidence(outer, candidate=decided)
    assert isinstance(evidence, SignedEvidence), evidence
    before = ("north", "member", {"folders": ["before"]}, "before@example.test", "imported")
    document = read_document_for(evidence)
    assert shown(document) == before
    document.place.spaces[0].settings["folders"].append("added")
    assert shown(read_document_for(evidence)) == before
    assert "before" not in repr((decided, evidence, document))

    fresh = await room.candidate()
    async with room.outer() as outer:
        evidence = await confirm_signed_evidence(outer, candidate=fresh)
    assert isinstance(evidence, SignedEvidence), evidence
    after = ("north", "member", {"folders": ["after"]}, "after@example.test", "imported")
    assert shown(read_document_for(evidence)) == after


async def test_consumer_uses_only_the_supplied_transactions(certified_room: CertifiedRoom) -> None:
    room = certified_room
    engine = room.sessions.kw["bind"]
    events: list[str] = []

    def checkout(*_args):
        events.append("checkout")

    def completion(*_args):
        events.append("transaction completion")

    def flush(*_args):
        events.append("flush")

    async with room.outer() as outer:
        outer_backend = await outer.scalar(text("SELECT pg_backend_pid()"))
        assert await outer.scalar(text("SHOW transaction_isolation")) == "read committed"
        async with room.snapshot() as reader:
            inner_backend = await reader.scalar(text("SELECT pg_backend_pid()"))
            assert inner_backend != outer_backend
            assert await reader.scalar(text("SHOW transaction_isolation")) == "repeatable read"
            assert await reader.scalar(text("SHOW transaction_read_only")) == "on"
            listeners = (
                (engine.sync_engine, "checkout", checkout),
                (engine.sync_engine, "commit", completion),
                (engine.sync_engine, "rollback", completion),
                (reader.sync_session, "before_flush", flush),
                (outer.sync_session, "before_flush", flush),
            )
            for target, name, listener in listeners:
                event.listen(target, name, listener)
            try:
                candidate = await signed_evidence_in(
                    reader, caller=room.caller, operation=OPERATION, live=room.live()
                )
                assert isinstance(candidate, EvidenceCandidate), candidate
                assert reader.in_transaction()
                assert events == []
            finally:
                for target, name, listener in listeners:
                    event.remove(target, name, listener)
        assert not reader.in_transaction()
        for target, name, listener in listeners:
            event.listen(target, name, listener)
        try:
            assert isinstance(
                await confirm_signed_evidence(outer, candidate=candidate), SignedEvidence
            )
            assert outer.in_transaction() and events == []
        finally:
            for target, name, listener in listeners:
                event.remove(target, name, listener)


@pytest.mark.parametrize(
    "case",
    ["inactive", "writable", "read committed", "new", "dirty", "deleted"],
)
async def test_snapshot_requires_the_right_transaction(
    certified_room: CertifiedRoom, case: str
) -> None:
    room = certified_room
    async with AsyncExitStack() as stack:
        if case in ("inactive", "writable", "read committed"):
            reader = await stack.enter_async_context(room.sessions(autoflush=False))
            if case != "inactive":
                mode = (
                    "REPEATABLE READ, READ WRITE"
                    if case == "writable"
                    else "READ COMMITTED, READ ONLY"
                )
                await reader.execute(text(f"SET TRANSACTION ISOLATION LEVEL {mode}"))
                await _clock(reader, 3)
        else:
            reader = await stack.enter_async_context(room.snapshot())
            if case == "new":
                reader.add(Space(tenant_id=room.tenant_id, kind="space", label="example"))
            else:
                stored = await reader.get(TenantAccessPolicyRecord, room.tenant_id)
                assert stored is not None
                if case == "dirty":
                    stored.policy = {}
                else:
                    await reader.delete(stored)
        with statements(room.sessions.kw["bind"]) as sql:
            refusal = await signed_evidence_in(
                reader, caller=room.caller, operation=OPERATION, live=room.live()
            )
        assert refusal == EvidenceRefused("invalid")
        if case in ("inactive", "new", "dirty", "deleted"):
            assert sql == []
            if case == "inactive":
                assert not reader.in_transaction()


async def test_stale_preliminary_objects_cannot_authorize(
    certified_room: CertifiedRoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.core.features.deployment import env_features

    room = certified_room
    with monkeypatch.context() as patch:
        patch.setenv("DAIMON_FEATURES__AUDIENCE_HOLD", "off")
        env_features.cache_clear()
        try:
            async with room.sessions() as previous:
                stale_policy = await previous.get(TenantAccessPolicyRecord, room.tenant_id)
                stale_state = await previous.get(DiscordAudienceState, room.tenant_id)
                assert stale_policy is not None and stale_state is not None
                assert await place_decision.audience_mode(previous, room.tenant_id) == "off"
                before = stale_state.generation
                await _stored_change(
                    room, channel_rules={GENERAL: {"readers": "own", "writers": "own"}}
                )
                room = await room.republish(room.raw, room.rows)
                async with room.snapshot() as reader:
                    assert reader is not previous
                    result = await signed_evidence_in(
                        reader, caller=room.caller, operation=OPERATION, live=room.live()
                    )
                assert isinstance(result, EvidenceCandidate), result
                assert (
                    stale_policy.policy.get("channel_rules", {}) == {}
                    and stale_state.generation == before
                )
                assert result.facts.room.writers == "own"
                assert result.facts.policy.automatic_public_threads == {THREAD: GENERAL}
        finally:
            env_features.cache_clear()
    env_features.cache_clear()


@pytest.mark.parametrize(
    "boundary",
    [
        "get_tenant",
        "spaces_on",
        "load_access_policy_and_revision",
        "calculate_place_in",
        "restrictions_in",
    ],
)
async def test_cancelled_evidence_releases_the_snapshot(certified_room, monkeypatch, boundary):
    room = certified_room
    reached = asyncio.Event()
    used = []

    async def pause(*args, **kwargs):
        reached.set()
        await asyncio.Future()

    async def attempt():
        async with room.snapshot() as reader:
            used.append(reader)
            await signed_evidence_in(
                reader, caller=room.caller, operation=OPERATION, live=room.live()
            )

    target = place_decision.PlaceCalculation if boundary == "restrictions_in" else signed_evidence
    with monkeypatch.context() as patch:
        patch.setattr(target, boundary, pause)
        task = asyncio.create_task(attempt())
        try:
            async with asyncio.timeout(3):
                await reached.wait()
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
    assert len(used) == 1 and not used[0].in_transaction()
    await room.candidate()


async def test_live_evidence_rejects_corrupt_policy_without_logging(certified_room):
    room = certified_room
    await room.write(
        "UPDATE tenant_access_policies SET policy=CAST(:policy AS jsonb) WHERE tenant_id=:tenant",
        policy=json.dumps({"spaces": "not a map"}),
    )

    with capture_logs() as logs:
        assert await room.read() == EvidenceRefused("invalid")
    assert logs == []


async def test_live_evidence_propagates_database_errors(certified_room, monkeypatch):
    room = certified_room

    async def broken_sql(session, **_):
        await session.execute(text("SELECT * FROM example_missing_relation"))

    monkeypatch.setattr(signed_evidence, "load_access_policy_and_revision", broken_sql)
    with capture_logs() as logs, pytest.raises(DBAPIError, match="example_missing_relation"):
        await room.read()
    assert logs == []


async def test_live_evidence_expires_while_calculating_rooms(certified_room, monkeypatch):
    room = certified_room
    live = _live_guild(room.raw, ready_by=120.0)
    now = 100.0
    original_rooms = type(live).rooms

    def rooms(observation, policy, checked_at):
        nonlocal now
        result = original_rooms(observation, policy, checked_at)
        now = live.ready_by
        return result

    monkeypatch.setattr(signed_evidence, "_monotonic", lambda: now)
    monkeypatch.setattr(type(live), "rooms", rooms)
    async with room.snapshot() as reader:
        assert await signed_evidence_in(
            reader, caller=room.caller, operation=OPERATION, live=live
        ) == EvidenceRefused("unavailable")
    assert now == live.ready_by


async def test_no_duplicate_reads_or_secondary_placement(
    certified_room: CertifiedRoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    room = certified_room
    expected = ("calculate_place_in", "load_access_policy_and_revision")
    calls = []

    def watch(name, function):
        async def read(*args, **kwargs):
            calls.append(name)
            return await function(*args, **kwargs)

        return read

    def unexpected(*_args, **_kwargs):
        pytest.fail("strict evidence must not enter ordinary own-DM comparison")

    for name in expected:
        monkeypatch.setattr(signed_evidence, name, watch(name, getattr(signed_evidence, name)))
    monkeypatch.setattr(place_decision, "_own", unexpected)
    with statements(room.sessions.kw["bind"]) as sql:
        await room.candidate()
    assert sorted(calls) == sorted(expected)
    assert not any("discord_signed_evidence" in statement for statement in sql)
