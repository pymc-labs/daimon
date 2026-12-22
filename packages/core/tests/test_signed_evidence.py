"""Consume committed room evidence through independent caller-owned transactions."""

from __future__ import annotations

import asyncio
import json
import ssl
from collections.abc import AsyncIterator, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, fields, replace
from hashlib import sha256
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
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_release import release_disposition, release_for_read, release_still_matches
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
from daimon.core.signed_contents import (
    ScanFacts,
    decode_scan_facts,
    preview_features,
    signed_contents,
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
from daimon.core.stores import discord_signed_evidence
from daimon.core.stores.access_policy import load_access_policy_and_revision, set_access_policy
from daimon.core.stores.audience_facts import (
    StoredChannelFact,
    StoredRoom,
    close_rooms,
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
from daimon.core.stores.discord_signed_evidence import (
    ProofConfirmation,
    ProofReadRefusal,
)
from daimon.core.stores.external_ids import ExternalId, link
from daimon.core.stores.spaces import named_space_id, put_named_spaces, workspace_space_id
from daimon.core.stores.workspace_members import replace_members
from daimon.core.tool_safety import DAIMON_SERVER_NAME, RENAMED_DAIMON_TOOLS, ToolSafetyPolicy
from daimon.testing.db import statements
from daimon.testing.factories import make_account, make_tenant
from daimon_door import Document, Person, digest
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .stores.test_discord_raw_facts import CATEGORY, FACTS, GENERAL, GUILD, SMALL, TEAM, THREAD, VR
from .stores.test_discord_signed_evidence import (
    _at,
    _clock,
    renew_certificate,
    store_certificate,
    stored_scan_facts,
    withdraw_certificate,
)
from .stores.test_discord_signed_evidence import sessions as sessions
from .test_place_decision import _rule, _switch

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


def _ordinary(raw: RawFacts) -> dict[str, StoredRoom]:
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
    )
    return stored_rooms(rooms, channels)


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

    async def certify(
        self,
        raw: RawFacts,
        rows: Mapping[str, StoredRoom],
        generation: int,
        *,
        scan_facts: ScanFacts = SCAN_FACTS,
        bot: str = BOT,
        started: int = 0,
        confirmed: int = 2,
    ) -> None:
        digest = sha256(signed_contents(raw, rows, bot_user_id=bot, scan_facts=scan_facts)).digest()
        async with self.sessions.begin() as writer:
            await store_certificate(
                writer,
                tenant_id=self.tenant_id,
                generation=generation,
                owner_key=self.owner_key,
                bot_user_id=bot,
                contents_sha256=digest,
                scan_facts=scan_facts,
                started=started,
                confirmed=confirmed,
            )

    async def republish(
        self,
        raw: RawFacts,
        rows: Mapping[str, StoredRoom],
        *,
        scan_facts: ScanFacts = SCAN_FACTS,
        bot: str = BOT,
        fresh: float = 181,
        confirmed: int = 2,
    ) -> None:
        generation = await self.publish(raw, rows, fresh=fresh)
        await self.certify(
            raw, rows, generation, scan_facts=scan_facts, bot=bot, confirmed=confirmed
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
        expected_viewers: frozenset[str] | None = None,
        seconds: float = 3,
    ) -> EvidenceCandidate | EvidenceRefused:
        async with self.snapshot(seconds) as reader:
            return await signed_evidence_in(
                reader,
                caller=caller or self.caller,
                operation=operation,
                expected_viewers=expected_viewers,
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
async def certified_room(sessions: Sessions) -> AsyncIterator[CertifiedRoom]:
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
        await room.certify(room.raw, room.rows, room.generation)
        yield replace(room, gateway=gateway)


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
    assert result.classification == "space" and not result.all_readers_internal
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


def _advancing_evidence_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    now = 100.0

    def store_sample() -> float:
        nonlocal now
        now = 101.0
        return now

    monkeypatch.setattr(signed_evidence, "_monotonic", lambda: now)
    monkeypatch.setattr(discord_signed_evidence, "_monotonic", store_sample)


async def test_committed_room_is_independently_consumable(
    certified_room: CertifiedRoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    room = certified_room
    _advancing_evidence_clock(monkeypatch)
    await _set_tool(room, "tools/write", "deny")
    async with room.sessions() as reader:
        policy, base = await load_access_policy_and_revision(reader, tenant_id=room.tenant_id)
        certification = await reader.scalar(
            text("SELECT certification FROM discord_signed_evidence WHERE tenant_id=:tenant"),
            {"tenant": room.tenant_id},
        )
    async with room.outer(5) as outer:
        candidate = await room.candidate()
        result = await confirm_signed_evidence(outer, candidate=candidate)
        assert outer.in_transaction(), "confirmation leaves the outer transaction open"
    assert isinstance(result, SignedEvidence), "the owner confirmed the same proof"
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
        "generation": room.generation,
        "certification": certification,
        "checked_at": _at(5),
        "valid_until": _at(22),
        "deadline": 118.0,
    }
    assert candidate.checked_at == _at(3) and candidate.valid_until == _at(22)
    assert candidate.deadline == 119.0
    assert (
        decode_scan_facts(json.loads(candidate.proof.scan_facts_json), raw=room.raw) == SCAN_FACTS
    ), "the snapshot carries the complete certified object"
    assert (result.policy.automatic_channel_rules, result.policy.automatic_public_threads) == (
        {GENERAL: ChannelRule(), SMALL: ChannelRule()},
        {THREAD: GENERAL},
    )
    assert result.policy.automatic_unknown_narrow and not result.policy.automatic_facts_missing

    registration = DoorRegistration(
        name="tools",
        digest=digest("registration"),
        local_url=OPERATION.server_url,
        upstream_url="https://receiver.example/mcp",
    )
    released = release_for_read(result, registration=registration, operation=OPERATION)
    assert released[0] == room.revision
    value = released[1].model_dump(mode="json")
    assert value == {
        "v": 1,
        "thread_type": 11,
        "category_id": CATEGORY,
        "viewer_ids": sorted([ASKER, OTHER, OWNER]),
        "policy_digest": base.digest,
        "receivers": [
            {
                "name": "tools",
                "registration_digest": digest("registration"),
                "space_name": "north",
                "operation_agent": "agent_example",
                "tool_key": "tools/read",
                "rooms": [f"discord:{GUILD}:{GENERAL}"],
                "open_threads": [f"discord:{GUILD}:{THREAD}"],
            }
        ],
    }
    assert release_disposition((room.revision, json.dumps(value))) == released
    assert (
        release_still_matches(
            released,
            receiver=released[1].receivers[0],
            evidence=result,
            registration=registration,
            operation=OPERATION,
        )
        is True
    )


@pytest.mark.parametrize("rule", ["ask", "deny"])
async def test_confirmed_room_cannot_release_a_restricted_tool_from_other_tool_evidence(
    certified_room: CertifiedRoom, monkeypatch: pytest.MonkeyPatch, rule: str
) -> None:
    room = certified_room
    _advancing_evidence_clock(monkeypatch)
    registration = DoorRegistration(
        name="tools",
        digest=digest("registration"),
        local_url=OPERATION.server_url,
        upstream_url="https://receiver.example/mcp",
    )
    op_a = replace(OPERATION, tool="read_a")
    op_b = replace(OPERATION, tool="read_b")

    candidate_b = await room.read(operation=op_b)
    assert isinstance(candidate_b, EvidenceCandidate)
    async with room.outer(5) as outer:
        original = await confirm_signed_evidence(outer, candidate=candidate_b)
    assert isinstance(original, SignedEvidence)
    released_b = release_for_read(original, registration=registration, operation=op_b)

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
    released_a = release_for_read(current, registration=registration, operation=op_a)
    assert released_a[1].receivers[0].tool_key == "tools/read_a"
    with pytest.raises(ValueError, match="^invalid receiver release$"):
        release_for_read(current, registration=registration, operation=op_b)
    assert (
        release_still_matches(
            released_b,
            receiver=released_b[1].receivers[0],
            evidence=current,
            registration=registration,
            operation=op_b,
        )
        is False
    )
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
    await room.republish(raw, _ordinary(raw))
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
    await room.republish(raw, _ordinary(raw), scan_facts=replace(SCAN_FACTS, **changes))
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


@pytest.mark.parametrize("version", [1, 2])
async def test_legacy_or_fabricated_scan_facts_never_qualify(certified_room, version):
    room = certified_room
    candidate = await room.candidate()
    current = stored_scan_facts(SCAN_FACTS)
    if version == 1:
        old = dict(SCAN_FACTS.categories)
        old_digest = bytes.fromhex(
            "7c41483b1102911e69265695ad40d73b208724b018537aa68185f059f1e969ba"
        )
    else:
        old = {
            "v": 2,
            "categories": {GENERAL: CATEGORY, SMALL: CATEGORY},
            "category_nsfw": {CATEGORY: False},
            "room_nsfw": {GENERAL: False, SMALL: False},
            "unknown_threads": [],
            "nsfw_level": 0,
            "preview_features": [],
        }
        old_digest = bytes.fromhex(
            "861ebb3f3af5f223b16765d9fb560861efdba584f96ba091adf9d0b13b9bdd3c"
        )

    async def install(facts, digest):
        await room.write(
            "UPDATE discord_signed_evidence SET scan_facts=CAST(:facts AS jsonb), "
            "contents_sha256=:digest WHERE tenant_id=:tenant",
            facts=json.dumps(facts),
            digest=digest,
        )

    if version == 2:
        relabeled = {**old, "v": 3}
        projected = ScanFacts(relabeled["categories"], tuple(relabeled["preview_features"]))
        canonical = signed_contents(room.raw, room.rows, bot_user_id=BOT, scan_facts=projected)
        v3_digest = sha256(canonical).digest()
        assert v3_digest == candidate.proof.contents_sha256
        await install(relabeled, v3_digest)
        async with room.outer(4) as outer:
            result = await confirm_signed_evidence(outer, candidate=candidate)
        assert result == EvidenceRefused("synchronizing")
        assert await room.read() == EvidenceRefused("invalid")

    await install(old, old_digest)
    assert await room.read() == EvidenceRefused("invalid")
    async with room.sessions.begin() as writer:
        await _clock(writer, 4)
        await renew_certificate(writer, room.tenant_id, 4)
    assert await room.read(seconds=5) == EvidenceRefused("invalid")
    if version == 2:
        await install({**old, "v": 3}, old_digest)
        assert await room.read(seconds=5) == EvidenceRefused("invalid")
    await install(current, old_digest)
    assert await room.read(seconds=5) == EvidenceRefused("invalid")
    await room.republish(room.raw, room.rows, confirmed=5)
    async with room.snapshot(6) as reader:
        refreshed = await signed_evidence_in(reader, caller=room.caller, operation=OPERATION)
    assert isinstance(refreshed, EvidenceCandidate), refreshed
    assert refreshed.proof.certification > candidate.proof.certification
    assert json.loads(refreshed.proof.scan_facts_json) == current
    assert refreshed.proof.contents_sha256.hex() == (
        "5e0979acbcdb75ceb39b1068d1e19e9e29b6278af36e77015b68d2f75fc0ff7b"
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
    ("case", "reason"),
    [
        ("missing", "synchronizing"),
        ("withdrawn", "synchronizing"),
        ("expired prior", "synchronizing"),
        ("raw missing", "unavailable"),
        ("state missing", "unavailable"),
        ("raw ahead", "unavailable"),
        ("stale raw", "unavailable"),
        ("proof ahead", "invalid"),
        ("positive zero", "invalid"),
        ("withdrawn zero", "invalid"),
        ("no proof with writer ban", "policy_denied"),
        ("no proof with malformed roles", "invalid"),
    ],
)
async def test_publication_gap_never_borrows_a_proof(
    certified_room: CertifiedRoom, case: str, reason: str
) -> None:
    room = certified_room
    checked = 3
    if case in ("missing", "no proof with writer ban", "no proof with malformed roles"):
        await room.write("DELETE FROM discord_signed_evidence WHERE tenant_id=:tenant")
        if case == "no proof with writer ban":
            await _stored_change(room, channel_rules={THREAD: {"writers": "none"}})
        elif case == "no proof with malformed roles":
            await room.write(
                "UPDATE discord_member_facts SET role_ids=array_append(role_ids, NULL) "
                "WHERE tenant_id=:tenant AND user_id=:asker",
                asker=ASKER,
            )
    elif case in ("withdrawn", "withdrawn zero"):
        await room.candidate()
        async with room.sessions.begin() as writer:
            await withdraw_certificate(writer, room.tenant_id)
        if case == "withdrawn zero":
            await room.write(
                "UPDATE discord_signed_evidence SET certification=0 WHERE tenant_id=:tenant"
            )
    elif case == "expired prior":
        await room.publish(room.raw, room.rows)
        checked = 24
    else:
        changes = {
            "raw missing": "DELETE FROM discord_guild_facts",
            "state missing": "DELETE FROM discord_audience_state",
            "raw ahead": "UPDATE discord_guild_facts SET generation=2",
            "stale raw": "UPDATE discord_guild_facts SET generation=0",
            "proof ahead": "UPDATE discord_signed_evidence SET generation=2",
            "positive zero": "UPDATE discord_signed_evidence SET certification=0",
        }
        await room.write(changes[case] + " WHERE tenant_id=:tenant")
    assert await room.read(seconds=checked) == EvidenceRefused(reason)


async def test_publication_and_grant_are_separate(certified_room: CertifiedRoom) -> None:
    room = certified_room
    before = await room.candidate()
    async with room.snapshot() as reader:
        # Establish B's snapshot before the writer publishes and commits a replacement.
        assert await reader.scalar(text("SELECT count(*) FROM discord_signed_evidence")) == 1
        generation = await room.publish(room.raw, room.rows)
        candidate = await signed_evidence_in(reader, caller=room.caller, operation=OPERATION)
    assert isinstance(candidate, EvidenceCandidate) and candidate.proof == before.proof
    assert await room.read() == EvidenceRefused("synchronizing")
    await room.certify(room.raw, room.rows, generation)
    assert (await room.candidate()).facts.generation == generation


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
        "whitespace viewers",
        "mutable viewers",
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
    caller, operation, expected = room.caller, OPERATION, None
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
        await room.write("UPDATE discord_guild_facts SET guild_id='10' WHERE tenant_id=:tenant")
    elif change in ("handshake", "listing"):
        operation = replace(operation, tool=None, listing=change == "listing")
    elif change in ("whitespace viewers", "mutable viewers"):
        expected = frozenset({"01"}) if change == "whitespace viewers" else {ASKER}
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
    assert await room.read(
        caller=caller, operation=operation, expected_viewers=expected
    ) == EvidenceRefused(reason)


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
    await other.certify(raw, other.rows, other.generation)
    first, second = await room.candidate(), await other.candidate()
    assert first.facts.guild_id == GUILD and second.facts.guild_id == guild
    await room.write(
        "UPDATE discord_role_facts SET permissions=0 WHERE tenant_id=:tenant AND role_id=:role",
        role=TEAM,
    )
    assert await room.read() == EvidenceRefused("invalid")
    assert (await other.candidate()).proof == second.proof


@pytest.mark.parametrize(
    "change",
    [
        "bot bit",
        "role",
        "manage server",
        "remove manage server",
        "overwrite",
        "category",
        "categories",
        "preview_features",
        "thread parent",
        "extra raw channel",
        "extra raw member",
        "ordinary flag",
    ],
)
async def test_complete_digest_detects_independent_changes(
    certified_room: CertifiedRoom, change: str
) -> None:
    room = certified_room
    if change == "remove manage server":
        raw = replace(room.raw, roles={**room.raw.roles, TEAM: VR | 32})
        await room.republish(raw, room.rows)
    await room.candidate()
    supplementary = {
        "category": {},
        "categories": {SMALL: CATEGORY},
        "preview_features": ["PREVIEW_ENABLED"],
    }
    if change in supplementary:
        await room.write(
            "UPDATE discord_signed_evidence SET scan_facts=jsonb_set("
            "scan_facts, ARRAY[CAST(:key AS text)], CAST(:value AS jsonb)) WHERE tenant_id=:tenant",
            key="categories" if change == "category" else change,
            value=json.dumps(supplementary[change]),
        )
    elif change == "extra raw channel":
        await room.write(
            "INSERT INTO discord_channel_facts (tenant_id, channel_id, type) VALUES (:tenant, '91', 0)"
        )
    elif change == "extra raw member":
        await room.write(
            "INSERT INTO discord_member_facts (tenant_id, user_id, role_ids) VALUES (:tenant, '92', '{}')"
        )
    else:
        updates = {
            "bot bit": ("discord_member_facts SET is_bot=true", "user_id", NONVIEWER),
            "role": ("discord_role_facts SET permissions=0", "role_id", TEAM),
            "manage server": (
                "discord_role_facts SET permissions=permissions | 32",
                "role_id",
                TEAM,
            ),
            "remove manage server": (
                "discord_role_facts SET permissions=:view_history",
                "role_id",
                TEAM,
            ),
            "overwrite": ("discord_overwrite_facts SET deny=0", "channel_id", SMALL),
            "thread parent": ("discord_channel_facts SET parent_id=:small", "channel_id", THREAD),
            "ordinary flag": ("discord_channel_audience SET narrow=true", "channel_id", GENERAL),
        }
        assignment, key, value = updates[change]
        await room.write(
            f"UPDATE {assignment} WHERE tenant_id=:tenant AND {key}=:value",
            value=value,
            small=SMALL,
            view_history=VR,
        )
    assert await room.read() == EvidenceRefused("invalid")


@pytest.mark.parametrize(
    "change", ["rewrite", "timeout", "rename", "unused bit", "ordering", "guild role"]
)
async def test_identical_permission_rewrites_remain_usable(
    certified_room: CertifiedRoom, change: str
) -> None:
    room = certified_room
    raw = room.raw
    if change == "timeout":
        raw = replace(
            raw, members=(replace(raw.members[0], timed_out_until=_at(100)), *raw.members[1:])
        )
    elif change == "rename":
        raw = replace(
            raw,
            channels=(
                raw.channels[0],
                replace(raw.channels[1], name="example-room"),
                *raw.channels[2:],
            ),
        )
    elif change == "unused bit":
        raw = replace(raw, roles={**raw.roles, TEAM: VR | 1})
    elif change == "ordering":
        raw = replace(raw, channels=raw.channels[::-1], members=raw.members[::-1])
    elif change == "guild role":
        raw = replace(raw, members=(replace(raw.members[0], role_ids=(TEAM,)), *raw.members[1:]))
    before = await room.candidate()
    async with room.sessions.begin() as writer:
        await replace_raw_facts(
            writer, tenant_id=room.tenant_id, facts=raw, generation=room.generation, now=_at(1)
        )
    assert (await room.candidate()).proof.contents_sha256 == before.proof.contents_sha256


@pytest.mark.parametrize("ordinary_first", [True, False])
async def test_other_room_closure_and_raw_update_in_either_order(
    certified_room: CertifiedRoom, ordinary_first: bool
) -> None:
    room = certified_room

    async def close() -> None:
        async with room.sessions.begin() as writer:
            assert await close_rooms(
                writer,
                tenant_id=room.tenant_id,
                generation=room.generation,
                now=_at(4),
                rows={SMALL: (True, True, False)},
                removed=(),
            ), "a closure commits without advancing generation"

    async def edit_raw() -> None:
        await room.write(
            "UPDATE discord_channel_facts SET name='client-example' WHERE tenant_id=:tenant AND channel_id=:room",
            room=SMALL,
        )

    for change in (close, edit_raw) if ordinary_first else (edit_raw, close):
        await change()
        assert await room.read() == EvidenceRefused("invalid")


async def test_delayed_extra_raw_insert_is_detected(certified_room: CertifiedRoom) -> None:
    room = certified_room
    deleted, resume = asyncio.Event(), asyncio.Event()

    class PausingWriter(AsyncSession):
        async def execute(self, statement, params=None, **kwargs):
            result = await super().execute(statement, params, **kwargs)
            if str(statement).startswith("DELETE FROM discord_role_facts"):
                deleted.set()
                await resume.wait()
            return result

    async def replace_projection() -> None:
        async with PausingWriter(bind=room.sessions.kw["bind"]) as writer, writer.begin():
            await replace_raw_facts(
                writer,
                tenant_id=room.tenant_id,
                facts=room.raw,
                generation=room.generation,
                now=_at(4),
            )

    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        tasks.create_task(replace_projection())
        await deleted.wait()
        await room.write(
            "INSERT INTO discord_channel_facts (tenant_id, channel_id, type) VALUES (:tenant,'91',0)"
        )
        resume.set()
    await room.certify(room.raw, room.rows, room.generation)
    assert await room.read() == EvidenceRefused("invalid")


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


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("marker", "synchronizing"),
        ("marker with incomplete mirror", "synchronizing"),
        ("marker with deny", "policy_denied"),
        ("missing nonviewer", "audience_changed"),
        ("extra nonviewer", "audience_changed"),
        ("null", "audience_changed"),
        ("role loss", "audience_changed"),
        ("duplicates", None),
        ("reordered", None),
        ("guild role", "audience_changed"),
        ("bot", "audience_changed"),
    ],
)
async def test_mirror_compares_every_human(
    certified_room: CertifiedRoom, case: str, reason: str | None
) -> None:
    room = certified_room
    if case.startswith("marker"):
        await room.write("DELETE FROM workspace_member_syncs WHERE tenant_id=:tenant")
        if case == "marker with deny":
            await _set_tool(room, "tools/read", "deny")
        elif case == "marker with incomplete mirror":
            await room.write(
                "DELETE FROM workspace_members WHERE tenant_id=:tenant AND platform_user_id=:user",
                user=NONVIEWER,
            )
    elif case == "missing nonviewer":
        await room.write(
            "DELETE FROM workspace_members WHERE tenant_id=:tenant AND platform_user_id=:user",
            user=NONVIEWER,
        )
    elif case in ("extra nonviewer", "bot"):
        await room.write(
            "INSERT INTO workspace_members (tenant_id, platform_user_id, is_admin, role_ids) "
            "VALUES (:tenant, :user, false, '{}')",
            user=BOT if case == "bot" else "91",
        )
    else:
        user, roles = {
            "null": (NONVIEWER, None),
            "role loss": (OTHER, []),
            "duplicates": (ASKER, [TEAM, TEAM]),
            "reordered": (ASKER, ["91", TEAM]),
            "guild role": (ASKER, [TEAM, GUILD]),
        }[case]
        if case == "reordered":
            raw = replace(
                room.raw,
                roles={**room.raw.roles, "91": 0},
                members=(
                    replace(room.raw.members[0], role_ids=(TEAM, "91")),
                    *room.raw.members[1:],
                ),
            )
            await room.republish(raw, room.rows)
        await room.write(
            "UPDATE workspace_members SET role_ids=:roles WHERE tenant_id=:tenant AND platform_user_id=:user",
            user=user,
            roles=roles,
        )
    result = await room.read()
    if reason is None:
        assert isinstance(result, EvidenceCandidate), result
    else:
        assert result == EvidenceRefused(reason)


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("both", "synchronizing"),
        ("digest", "invalid"),
        ("parent", "policy_denied"),
        ("raw only", "not_public"),
        ("ordinary only", "not_public"),
    ],
)
async def test_missing_thread_never_uses_parent_authority(
    certified_room: CertifiedRoom, case: str, reason: str
) -> None:
    room = certified_room
    raw = room.raw if case == "raw only" else replace(room.raw, channels=room.raw.channels[:-1])
    rows = (
        room.rows
        if case == "ordinary only"
        else {k: v for k, v in room.rows.items() if k != THREAD}
    )
    await room.republish(raw, rows)
    if case == "digest":
        await room.write(
            "UPDATE discord_signed_evidence SET contents_sha256=:digest WHERE tenant_id=:tenant",
            digest=bytes(32),
        )
    if case == "parent":
        await _stored_change(room, channel_rules={GENERAL: {"writers": "none"}})
    assert await room.read() == EvidenceRefused(reason)
    if case == "both":
        await room.republish(room.raw, room.rows)
        assert (await room.candidate()).facts.thread_id == THREAD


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
        ("incompatible", "invalid"),
        ("different raw parent", "not_public"),
        ("different ordinary parent", "not_public"),
        ("public false", "not_public"),
        ("contained", "not_internal"),
        ("mark", "not_internal"),
        ("parent contained", "not_internal"),
        ("parent mark", "not_internal"),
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
        await room.write(
            "UPDATE discord_channel_facts SET type=10 WHERE tenant_id=:tenant AND channel_id=:thread",
            thread=THREAD,
        )
        assert await room.read() == EvidenceRefused(reason), (
            "incompatible raw facts cannot be certified"
        )
        await room.publish(_channel(raw, THREAD, type=10), rows)
        assert await room.read() == EvidenceRefused("not_public")
        return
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
    await room.republish(raw, rows, scan_facts=facts)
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
        ("channel deleted", "invalid"),
        ("wrong type", "invalid"),
        ("map move", "invalid"),
        ("malformed", "invalid"),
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
        await room.republish(
            room.raw, room.rows, scan_facts=replace(SCAN_FACTS, categories={SMALL: CATEGORY})
        )
    elif case == "channel deleted":
        await room.write(
            "DELETE FROM discord_channel_facts WHERE tenant_id=:tenant AND channel_id=:category",
            category=CATEGORY,
        )
    elif case == "wrong type":
        await room.write(
            "UPDATE discord_channel_facts SET type=0 WHERE tenant_id=:tenant AND channel_id=:category",
            category=CATEGORY,
        )
    elif case in ("map move", "malformed"):
        await room.write(
            "UPDATE discord_signed_evidence SET scan_facts=jsonb_set("
            "scan_facts, '{categories}', CAST(:map AS jsonb)) WHERE tenant_id=:tenant",
            map=json.dumps({GENERAL: SMALL if case == "map move" else 3}),
        )
    elif case.startswith("raw parent"):
        await room.write(
            "UPDATE discord_channel_facts SET parent_id=:category WHERE tenant_id=:tenant AND channel_id=:room",
            room=GENERAL,
            category=None if case == "raw parent absent" else SMALL,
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
        await room.republish(raw, rows)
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
        await room.write(
            "UPDATE discord_channel_audience SET narrow=false WHERE tenant_id=:tenant AND channel_id=:room",
            room=GENERAL,
        )
        assert await room.read() == EvidenceRefused("invalid"), (
            "each hold mode verifies the ordinary rows"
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
        await room.republish(room.raw, room.rows)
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
        ("unique unpinned", "space_denied"),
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
        if case in ("unique unpinned", "ambiguous"):
            north["rooms"] = []
            if case == "ambiguous":
                authored["south"] = {"member_roles": [TEAM]}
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
        raw = room.raw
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
        await room.republish(raw, room.rows)
    result = await room.read()
    if reason is None:
        assert isinstance(result, EvidenceCandidate), result
        assert SignedViewer(OTHER, (TEAM,)) in result.facts.viewers
        await _stored_change(room, internal_role_ids=["91"])
        assert await room.read() == EvidenceRefused("not_internal")
    else:
        assert result == EvidenceRefused(reason)


@pytest.mark.parametrize(
    "case", ["permissions", "absent asker", "bot asker", "missing owner", "unknown role"]
)
async def test_every_viewer_is_counted(certified_room: CertifiedRoom, case: str) -> None:
    room = certified_room
    if case == "missing owner":
        await room.write(
            "DELETE FROM discord_member_facts WHERE tenant_id=:tenant AND user_id=:owner",
            owner=OWNER,
        )
        assert await room.read() == EvidenceRefused("invalid")
        return
    if case == "unknown role":
        await room.write(
            "UPDATE discord_member_facts SET role_ids=ARRAY['99'] "
            "WHERE tenant_id=:tenant AND user_id=:asker",
            asker=ASKER,
        )
        assert await room.read() == EvidenceRefused("invalid")
        return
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
    await room.republish(raw, _ordinary(raw))
    result = await room.candidate()
    assert result.facts.viewers == (
        SignedViewer(ASKER, (TEAM,)),
        SignedViewer(OTHER, (TEAM,)),
        SignedViewer(NONVIEWER, (TEAM, administrator)),
        SignedViewer(OWNER, (TEAM,)),
    )
    assert f"discord:{GUILD}:{GENERAL}" not in result.facts.history.rooms


@pytest.mark.parametrize(
    ("viewers", "allowed"),
    [
        (frozenset({ASKER, OTHER, OWNER}), True),
        (frozenset({ASKER, OWNER}), False),
        (frozenset({ASKER, OTHER, OWNER, NONVIEWER}), False),
        (frozenset(), False),
    ],
)
async def test_expected_viewer_equality(
    certified_room: CertifiedRoom, viewers: frozenset[str], allowed: bool
) -> None:
    room = certified_room
    result = await room.read(expected_viewers=viewers)
    if not allowed:
        assert result == EvidenceRefused("audience_changed")
        return
    assert isinstance(result, EvidenceCandidate), result
    raw = replace(
        room.raw,
        roles={**room.raw.roles, "91": 0},
        members=(replace(room.raw.members[0], role_ids=(TEAM, "91")), *room.raw.members[1:]),
    )
    await room.write(
        "UPDATE workspace_members SET role_ids=:roles WHERE tenant_id=:tenant AND platform_user_id=:asker",
        asker=ASKER,
        roles=[TEAM, "91"],
    )
    await room.republish(raw, room.rows)
    changed = await room.read(expected_viewers=viewers)
    assert isinstance(changed, EvidenceCandidate), changed
    assert changed.facts.viewers[0] == SignedViewer(ASKER, (TEAM, "91"))
    raw = _channel(raw, GENERAL, overwrites=(Overwrite(MEMBER, OTHER, 0, VR),))
    await room.republish(raw, _ordinary(raw))
    assert await room.read(expected_viewers=viewers) == EvidenceRefused("audience_changed")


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
    await room.republish(raw, rows, scan_facts=facts)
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
        ("missing bot", "invalid"),
        ("human bit", "invalid"),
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
    if case == "missing bot":
        await room.write(
            "DELETE FROM discord_member_facts WHERE tenant_id=:tenant AND user_id=:bot", bot=BOT
        )
    elif case == "human bit":
        await room.write(
            "UPDATE discord_member_facts SET is_bot=false WHERE tenant_id=:tenant AND user_id=:bot",
            bot=BOT,
        )
    elif case == "swap bots":
        await room.republish(room.raw, room.rows, bot=SECOND_BOT)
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
        await room.republish(raw, _ordinary(raw))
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
    if expected == "ask":
        with pytest.raises(ValueError, match="^invalid receiver release$"):
            release_for_read(confirmed, registration=registration, operation=operation)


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
        decided = await signed_evidence_in(reader, caller=room.caller, operation=OPERATION)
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


async def _lock(session: AsyncSession, key: int, *, shared: bool = False) -> None:
    statement = "pg_advisory_xact_lock_shared" if shared else "pg_advisory_xact_lock"
    await session.execute(text(f"SELECT {statement}(:key)"), {"key": key})


async def _release_gateway(room: CertifiedRoom) -> None:
    assert room.gateway is not None, "the fixture holds the gateway locks"
    await room.gateway.rollback()


async def _advance_lease(room: CertifiedRoom, seconds: int) -> None:
    await room.write(
        "UPDATE discord_gateway_lease SET acquired_at=:acquired WHERE id=1", acquired=_at(seconds)
    )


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
                    reader, caller=room.caller, operation=OPERATION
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
    ["inactive", "writable", "read committed", "new", "dirty", "deleted", "outer repeatable read"],
)
async def test_snapshot_requires_the_right_transaction(
    certified_room: CertifiedRoom, case: str
) -> None:
    room = certified_room
    if case == "outer repeatable read":
        candidate = await room.candidate()
        async with room.snapshot() as outer:
            with statements(room.sessions.kw["bind"]) as sql:
                assert await confirm_signed_evidence(outer, candidate=candidate) == EvidenceRefused(
                    "unavailable"
                )
            assert len(sql) == 1 and "pg_locks" in sql[0]
        return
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
            refusal = await signed_evidence_in(reader, caller=room.caller, operation=OPERATION)
        assert refusal == EvidenceRefused("invalid")
        if case in ("inactive", "new", "dirty", "deleted"):
            assert sql == []
            if case == "inactive":
                assert not reader.in_transaction()


@pytest.mark.parametrize(
    "case",
    ["no gateway", "no owner", "split", "shared", "released", "different owner", "equal", "later"],
)
async def test_final_confirmation_requires_live_owner(
    certified_room: CertifiedRoom, case: str
) -> None:
    room = certified_room
    candidate = await room.candidate()
    async with AsyncExitStack() as stack:
        if case in ("no gateway", "no owner", "split", "shared"):
            await _release_gateway(room)
            first = await stack.enter_async_context(room.sessions.begin())
            if case != "no gateway":
                await _lock(first, DISCORD_GATEWAY_LOCK_KEY, shared=case == "shared")
            if case != "no owner":
                second = (
                    await stack.enter_async_context(room.sessions.begin())
                    if case == "split"
                    else first
                )
                await _lock(second, room.owner_key)
        elif case == "released":
            await room.write(
                "UPDATE discord_gateway_lease SET released_at=:at WHERE id=1", at=_at(1)
            )
        elif case == "different owner":
            await room.write(
                "UPDATE discord_gateway_lease SET holder_owner_key=:owner WHERE id=1",
                owner=room.owner_key + 1,
            )
        else:
            await _advance_lease(room, 0 if case == "equal" else 1)
        async with room.outer() as outer:
            assert await confirm_signed_evidence(outer, candidate=candidate) == EvidenceRefused(
                "unavailable"
            )


class _PausingConfirmation(AsyncSession):
    """Expose the completed lock observation while a separate transaction commits."""

    def __init__(self, *, observed: asyncio.Event, resume: asyncio.Event, **kwargs):
        super().__init__(**kwargs)
        self.observed = observed
        self.resume = resume

    async def _after_statement(self, statement):
        if "pg_locks" in str(statement):
            self.observed.set()
            await self.resume.wait()

    async def scalar(self, statement, params=None, **kwargs):
        result = await super().scalar(statement, params, **kwargs)
        await self._after_statement(statement)
        return result

    async def execute(self, statement, params=None, **kwargs):
        result = await super().execute(statement, params, **kwargs)
        await self._after_statement(statement)
        return result


@pytest.mark.parametrize("when", ["after B", "between statements", "before retaking locks"])
async def test_reconnect_around_each_confirmation_boundary(
    certified_room: CertifiedRoom, when: str
) -> None:
    room = certified_room
    candidate = await room.candidate()
    if when == "between statements":
        observed, resume = asyncio.Event(), asyncio.Event()

        async def confirm():
            async with (
                _PausingConfirmation(
                    bind=room.sessions.kw["bind"],
                    autoflush=False,
                    observed=observed,
                    resume=resume,
                ) as outer,
                outer.begin(),
            ):
                await _clock(outer, 4)
                return await confirm_signed_evidence(outer, candidate=candidate)

        async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
            checking = tasks.create_task(confirm())
            await observed.wait()
            await _advance_lease(room, 3)
            resume.set()
        result = checking.result()
    else:
        if when == "before retaking locks":
            await _release_gateway(room)
        await _advance_lease(room, 3)
        async with AsyncExitStack() as stack:
            if when == "before retaking locks":
                gateway = await stack.enter_async_context(room.sessions.begin())
                await _lock(gateway, DISCORD_GATEWAY_LOCK_KEY)
                await _lock(gateway, room.owner_key)
            outer = await stack.enter_async_context(room.outer(4))
            result = await confirm_signed_evidence(outer, candidate=candidate)
    assert result == EvidenceRefused("unavailable")


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("withdraw", "synchronizing"),
        ("renew", "synchronizing"),
        ("certification", "synchronizing"),
        ("digest", "synchronizing"),
        ("scan-facts", "synchronizing"),
        ("preview-features", "synchronizing"),
        ("version", "synchronizing"),
        ("version-decimal", "synchronizing"),
        ("bot", "synchronizing"),
        ("generation", "synchronizing"),
        ("publication generation", "unavailable"),
        ("retire state", "unavailable"),
    ],
)
async def test_exact_proof_survives_no_replacement(
    certified_room: CertifiedRoom, case: str, reason: str
) -> None:
    room = certified_room
    candidate = await room.candidate()
    if case == "withdraw":
        async with room.sessions.begin() as writer:
            await withdraw_certificate(writer, room.tenant_id)
    elif case == "renew":
        async with room.sessions.begin() as writer:
            await _clock(writer, 4)
            await renew_certificate(writer, room.tenant_id, 4)
    elif case == "publication generation":
        await room.publish(room.raw, room.rows)
    elif case == "retire state":
        await room.write("UPDATE discord_audience_state SET complete=false WHERE tenant_id=:tenant")
    elif case in {
        "scan-facts",
        "preview-features",
        "version",
        "version-decimal",
    }:
        key, value = {
            "scan-facts": ("categories", {SMALL: CATEGORY}),
            "preview-features": ("preview_features", ["DISCOVERABLE"]),
            "version": ("v", 1),
            "version-decimal": ("v", 3.0),
        }[case]
        await room.write(
            "UPDATE discord_signed_evidence SET scan_facts=jsonb_set("
            "scan_facts, ARRAY[CAST(:key AS text)], CAST(:value AS jsonb)) WHERE tenant_id=:tenant",
            key=key,
            value=json.dumps(value),
        )
    else:
        assignment = {
            "certification": "certification=certification+1",
            "digest": "contents_sha256=:digest",
            "bot": "bot_user_id=:bot",
            "generation": "generation=generation+1",
        }[case]
        await room.write(
            f"UPDATE discord_signed_evidence SET {assignment} WHERE tenant_id=:tenant",
            digest=bytes(32),
            bot=SECOND_BOT,
        )
    async with room.outer(4) as outer:
        assert await confirm_signed_evidence(outer, candidate=candidate) == EvidenceRefused(reason)


@pytest.mark.parametrize(
    ("case", "seconds", "expected"),
    [
        ("proof", 21.999999, None),
        ("proof", 22, "unavailable"),
        ("scan", 359.999999, None),
        ("scan", 360, "unavailable"),
        ("scan", 370, "unavailable"),
        ("ordinary", 9.999999, None),
        ("ordinary", 10, "unavailable"),
        ("future confirmation", 1, "invalid"),
        ("calculation CPU", 3, "unavailable"),
    ],
)
async def test_snapshot_expiry_uses_strict_bounds(
    certified_room: CertifiedRoom,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    seconds: float,
    expected: str | None,
) -> None:
    room = certified_room
    if case == "scan":
        await room.republish(room.raw, room.rows, fresh=500, confirmed=350)
    if case == "ordinary":
        await room.republish(room.raw, room.rows, fresh=10)
    monkeypatch.setattr(signed_evidence, "_monotonic", lambda: 0.0)
    if case == "calculation CPU":
        now = 0.0
        real_digest = signed_evidence._contents_digest

        def spend_budget(*args):
            nonlocal now
            digest = real_digest(*args)
            now = 19.0
            return digest

        monkeypatch.setattr(signed_evidence, "_monotonic", lambda: now)
        monkeypatch.setattr(signed_evidence, "_contents_digest", spend_budget)
    outcome = await room.read(seconds=seconds)
    if expected is None:
        assert isinstance(outcome, EvidenceCandidate), outcome
        assert outcome.valid_until == _at({"proof": 22, "scan": 360, "ordinary": 10}[case])
    else:
        assert outcome == EvidenceRefused(expected)


@pytest.mark.parametrize(
    ("case", "at", "store_outcome", "reason", "observations"),
    [
        ("budget and locks", 3, None, "unavailable", ()),
        ("lock and withdrawal", 3, ProofReadRefusal.OWNER, "unavailable", ("owner",)),
        ("advance and withdrawal", 3, ProofReadRefusal.OWNER, "unavailable", ("owner", "proof")),
        (
            "withdrawal and incomplete",
            3,
            ProofReadRefusal.REPLACED,
            "synchronizing",
            ("owner", "proof"),
        ),
        ("incomplete and clock", 1, ProofReadRefusal.EXPIRED, "unavailable", ("owner", "proof")),
        ("unchanged", 1, ProofReadRefusal.INVALID, "invalid", ("owner", "proof")),
        ("unchanged", 2, ProofConfirmation, "invalid", ("owner", "proof")),
        ("unchanged", 3, ProofConfirmation, None, ("owner", "proof")),
        ("unchanged", 21.999999, ProofConfirmation, None, ("owner", "proof")),
        ("unchanged", 22, ProofReadRefusal.EXPIRED, "unavailable", ("owner", "proof")),
        ("final SQL budget", 3, ProofConfirmation, "unavailable", ("owner", "proof")),
        ("shorter freshness", 3, ProofConfirmation, None, ("owner", "proof")),
        ("longer freshness", 3, ProofConfirmation, None, ("owner", "proof")),
    ],
)
async def test_strict_expiry_and_clock_pair(
    certified_room: CertifiedRoom,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    at: float,
    store_outcome,
    reason: str | None,
    observations: tuple[str, ...],
) -> None:
    room = certified_room
    now = 100.0
    monkeypatch.setattr(signed_evidence, "_monotonic", lambda: now)
    monkeypatch.setattr(discord_signed_evidence, "_monotonic", lambda: now)
    if case == "longer freshness":
        await room.republish(room.raw, room.rows, fresh=7)
    candidate = await room.candidate()
    if case in ("budget and locks", "lock and withdrawal"):
        await _release_gateway(room)
    if "withdrawal" in case:
        async with room.sessions.begin() as writer:
            await withdraw_certificate(writer, room.tenant_id)
    if case == "advance and withdrawal":
        await _advance_lease(room, 3)
    if "incomplete" in case:
        await room.write("UPDATE discord_audience_state SET complete=false WHERE tenant_id=:tenant")
    if case in ("shorter freshness", "longer freshness"):
        await room.write(
            "UPDATE discord_audience_state SET fresh_until=:at WHERE tenant_id=:tenant",
            at=_at(7 if case == "shorter freshness" else 181),
        )
    if case == "budget and locks":
        now = 119.0

    store_results = []
    real_confirm = signed_evidence.confirm_proof_in

    async def observe_store(*args, **kwargs):
        result = await real_confirm(*args, **kwargs)
        store_results.append(result)
        return result

    monkeypatch.setattr(signed_evidence, "confirm_proof_in", observe_store)
    async with room.outer(at) as outer:

        def charge_sql(_conn, _cursor, statement, *_args):
            nonlocal now
            if "same_acquisition" in statement:
                now = 119.0

        engine = room.sessions.kw["bind"]
        if case == "final SQL budget":
            event.listen(engine.sync_engine, "after_cursor_execute", charge_sql)
        try:
            with statements(engine) as sql:
                outcome = await confirm_signed_evidence(outer, candidate=candidate)
        finally:
            if case == "final SQL budget":
                event.remove(engine.sync_engine, "after_cursor_execute", charge_sql)
    assert (
        tuple("owner" if "pg_locks" in statement else "proof" for statement in sql) == observations
    )
    if store_outcome is ProofConfirmation:
        assert len(store_results) == 1 and isinstance(store_results[0], ProofConfirmation)
        assert store_results[0].checked_at == _at(at)
        if case == "final SQL budget":
            assert store_results[0].sampled_at == 100
    else:
        assert store_results == ([] if store_outcome is None else [store_outcome])
    if reason is None:
        assert isinstance(outcome, SignedEvidence), outcome
        if case.endswith("freshness"):
            assert outcome.valid_until == _at(7) and outcome.deadline == 104
        else:
            assert outcome.valid_until == _at(22)
            assert outcome.deadline == pytest.approx({3: 119, 21.999999: 100.000001}[at])
    else:
        assert outcome == EvidenceRefused(reason)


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
                await room.republish(room.raw, room.rows)
                async with room.snapshot() as reader:
                    assert reader is not previous
                    result = await signed_evidence_in(
                        reader, caller=room.caller, operation=OPERATION
                    )
                assert isinstance(result, EvidenceCandidate), result
                assert (
                    stale_policy.policy.get("channel_rules", {}) == {}
                    and stale_state.generation == before
                )
                assert result.facts.generation == before + 1 and result.facts.room.writers == "own"
                assert result.facts.policy.automatic_public_threads == {THREAD: GENERAL}
        finally:
            env_features.cache_clear()
    env_features.cache_clear()


@pytest.mark.parametrize(
    "boundary",
    [
        "read_proof_in",
        "get_tenant",
        "spaces_on",
        "load_access_policy_and_revision",
        "raw_facts_in",
        "list_channel_facts",
        "mirror_matches",
        "list_synced",
        "calculate_place_in",
        "restrictions_in",
        "digest",
        "observe owner",
        "final SQL",
        "database error",
        "corrupt policy",
    ],
)
async def test_refusal_and_cancellation_have_no_side_effects(
    certified_room: CertifiedRoom, monkeypatch: pytest.MonkeyPatch, boundary: str
) -> None:
    import threading

    from structlog.testing import capture_logs

    room = certified_room
    candidate = await room.candidate()
    if boundary == "corrupt policy":
        await room.write(
            "UPDATE tenant_access_policies SET policy=CAST(:policy AS jsonb) WHERE tenant_id=:tenant",
            policy=json.dumps({"spaces": "not a map"}),
        )
        with capture_logs() as logs:
            assert await room.read() == EvidenceRefused("invalid")
        assert logs == []
        return
    if boundary == "database error":

        async def broken_sql(session, **_kwargs):
            await session.execute(text("SELECT * FROM example_missing_relation"))

        with monkeypatch.context() as patch, capture_logs() as logs:
            patch.setattr(signed_evidence, "read_proof_in", broken_sql)
            with pytest.raises(DBAPIError):
                await room.read()
        assert logs == []
    else:
        reached = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()

        async def pause(*_args, **_kwargs):
            reached.set()
            await asyncio.Future()

        def pause_digest(*_args):
            loop.call_soon_threadsafe(reached.set)
            assert release.wait(3), "test must release the digest thread"

        class PausingFinalSQL(AsyncSession):
            async def execute(self, statement, params=None, **kwargs):
                if "same_acquisition" in str(statement):
                    await pause()
                return await super().execute(statement, params, **kwargs)

        used: list[AsyncSession] = []

        async def attempt():
            if boundary in ("observe owner", "final SQL"):
                async with (
                    PausingFinalSQL(bind=room.sessions.kw["bind"], autoflush=False) as outer,
                    outer.begin(),
                ):
                    used.append(outer)
                    await _clock(outer, 3)
                    await confirm_signed_evidence(outer, candidate=candidate)
            else:
                async with room.snapshot() as reader:
                    used.append(reader)
                    await signed_evidence_in(reader, caller=room.caller, operation=OPERATION)

        if boundary == "list_synced":
            await room.write("DELETE FROM workspace_member_syncs WHERE tenant_id=:tenant")
        with monkeypatch.context() as patch, capture_logs() as logs:
            if boundary == "digest":
                patch.setattr(signed_evidence, "_contents_digest", pause_digest)
            elif boundary == "observe owner":
                patch.setattr(discord_signed_evidence, "_observe_owner", pause)
            elif boundary == "restrictions_in":
                patch.setattr(place_decision.PlaceCalculation, boundary, pause)
            elif boundary != "final SQL":
                patch.setattr(signed_evidence, boundary, pause)
            task = asyncio.create_task(attempt())
            try:
                async with asyncio.timeout(3):
                    await reached.wait()
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
            finally:
                release.set()
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
        assert logs == []
        assert len(used) == 1 and not used[0].in_transaction()
    if boundary == "list_synced":
        assert await room.read() == EvidenceRefused("synchronizing")
    else:
        assert (await room.candidate()).proof == candidate.proof


async def test_no_duplicate_reads_or_secondary_placement(
    certified_room: CertifiedRoom, monkeypatch: pytest.MonkeyPatch
) -> None:
    room = certified_room
    expected = (
        "raw_facts_in",
        "list_channel_facts",
        "mirror_matches",
        "calculate_place_in",
        "load_access_policy_and_revision",
        "_contents_digest",
        "decode_scan_facts",
    )
    calls = []

    def watch(name, function):
        if name in {"_contents_digest", "decode_scan_facts"}:

            def digest(*args, **kwargs):
                calls.append(name)
                return function(*args, **kwargs)

            return digest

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
    assert sum("FROM discord_member_facts " in statement for statement in sql) == 1
    assert sum("FROM workspace_member_syncs " in statement for statement in sql) == 1


async def test_freeze_and_least_privilege(certified_room: CertifiedRoom) -> None:
    room = certified_room
    engine = room.sessions.kw["bind"]
    await _release_gateway(room)
    reader_role, gateway_role = (f"test_evidence_{uuid4().hex}" for _ in range(2))
    tables = (
        "tenants",
        "feature_values",
        "tenant_access_policies",
        "access_policy_revisions",
        "selfhosted_setups",
        "discord_signed_evidence",
        "discord_gateway_lease",
        "discord_audience_state",
        "discord_guild_facts",
        "discord_role_facts",
        "discord_member_facts",
        "discord_channel_facts",
        "discord_overwrite_facts",
        "discord_channel_audience",
        "workspace_member_syncs",
        "workspace_members",
        "spaces",
        "space_rooms",
        "agent_tool_rules",
        "account_external_ids",
    )
    created = False
    try:
        try:
            async with engine.begin() as connection:
                schema = await connection.scalar(text("SELECT current_schema()"))
                assert schema.startswith("test_")
                for role in (reader_role, gateway_role):
                    await connection.execute(
                        text(f'CREATE ROLE "{role}" NOLOGIN NOSUPERUSER NOBYPASSRLS')
                    )
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) == "42501":
                pytest.skip("local test database does not permit disposable role creation")
            raise
        created = True
        async with engine.begin() as connection:
            await connection.execute(text(f'GRANT USAGE ON SCHEMA "{schema}" TO "{reader_role}"'))
            for table in tables:
                await connection.execute(
                    text(f'GRANT SELECT ON "{schema}".{table} TO "{reader_role}"')
                )
            lease_oid = await connection.scalar(
                text("SELECT 'discord_gateway_lease'::regclass::oid")
            )
        async with engine.connect() as connection:
            outside_transaction = await connection.execution_options(isolation_level="AUTOCOMMIT")
            for table in (
                "discord_signed_evidence",
                "discord_gateway_lease",
                "discord_audience_state",
            ):
                await outside_transaction.execute(text(f'VACUUM FREEZE "{schema}".{table}'))
        async with room.sessions.begin() as gateway:
            await gateway.execute(text(f'SET LOCAL ROLE "{gateway_role}"'))
            can_read = await gateway.scalar(
                text("SELECT has_table_privilege(current_user, CAST(:table AS oid), 'SELECT')"),
                {"table": lease_oid},
            )
            assert can_read is False
            await _lock(gateway, DISCORD_GATEWAY_LOCK_KEY)
            owner_lock = await gateway.begin_nested()
            await _lock(gateway, room.owner_key)
            async with room.outer() as outer:
                await outer.execute(text(f'SET LOCAL ROLE "{reader_role}"'))
                async with room.snapshot() as reader:
                    await reader.execute(text(f'SET LOCAL ROLE "{reader_role}"'))
                    candidate = await signed_evidence_in(
                        reader, caller=room.caller, operation=OPERATION
                    )
                assert isinstance(candidate, EvidenceCandidate), candidate
                assert isinstance(
                    await confirm_signed_evidence(outer, candidate=candidate), SignedEvidence
                )
                await owner_lock.rollback()
                assert await confirm_signed_evidence(outer, candidate=candidate) == EvidenceRefused(
                    "unavailable"
                )
    finally:
        if created:
            async with engine.begin() as connection:
                for role in (reader_role, gateway_role):
                    await connection.execute(text(f'DROP OWNED BY "{role}"'))
                    await connection.execute(text(f'DROP ROLE "{role}"'))
