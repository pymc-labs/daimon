"""Caller classification from the credential's verified execution evidence."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest
from daimon.core import caller
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.call_place import of_personal
from daimon.core.caller_proof import (
    REFUSE_DISCORD_ACCESS_UNAVAILABLE,
    REFUSE_NO_ELIGIBLE_SPACE,
    REFUSE_PERSONAL_GOOGLE_IN_ROOM,
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    REFUSE_UNVERIFIED_PRIVATE_CHAT,
    REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
    CallerProof,
    CallerRefused,
    RoutineEvidence,
    TurnEvidence,
    classify_caller,
)
from daimon.core.config import DoorSettings, SignedIdentityServer
from daimon.core.door_comparison import read_document_for
from daimon.core.door_selection import PERSONAL_GOOGLE_TOOLS, run_may_read
from daimon.core.door_selection import personal_google as is_personal_google
from daimon.core.fire.subject import Subject
from daimon.core.mcp_identity import RelayBinding
from daimon.core.permissions import ChannelPermissions
from daimon.core.place_decision import History, Off, Operation
from daimon.core.private_job_words import SHARED_JOB_HINT
from daimon.core.signed_evidence import SignedEvidence
from daimon.core.stores.domain import Role, TurnOriginRow
from daimon_door import LiveCaller, Person, Placed

NOW = datetime(2026, 12, 22, tzinfo=UTC)
TENANT = UUID(int=1)
ACCOUNT = UUID(int=2)
OTHER = UUID(int=3)
ROUTINE_ID = UUID(int=4)
EXECUTION = UUID(int=5)
USER = "110"
ROOM = "210"
THREAD = "310"
DM = "410"
SCOPE = "dm:scope"
COMPANY = "company_read"
GOOGLE = "google_mail_find"
REFUSAL_CODES = {
    REFUSE_DISCORD_ACCESS_UNAVAILABLE: "routine_revision_unavailable",
    REFUSE_NO_ELIGIBLE_SPACE: "no_eligible_space",
    REFUSE_PERSONAL_GOOGLE_IN_ROOM: "personal_google_in_room",
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE: "unsupported_run_personal_google",
    REFUSE_UNVERIFIED_PRIVATE_CHAT: "unverified_private_chat",
    REFUSE_UNVERIFIED_ROUTINE_DESTINATION: "unverified_routine_destination",
    SHARED_JOB_HINT: "unsupported_run_personal_google",
}


def _origin(**changes: object) -> TurnOriginRow:
    return TurnOriginRow(
        id=UUID(int=6),
        tenant_id=TENANT,
        account_id=ACCOUNT,
        platform="discord",
        parent_channel_id=ROOM,
        thread_id=THREAD,
        responder_ma_agent_id="agent_example",
        responder_name="example",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        created_at=NOW - timedelta(seconds=1),
        expires_at=NOW + timedelta(seconds=30),
        attended=True,
        human_invocation=True,
        platform_channel_id=THREAD,
        platform_message_id="510",
        direct_mention_message_id="510",
        public_thread=True,
    ).model_copy(update=changes)


LIVE_ROOM = TurnEvidence(caller.SessionTurn(_origin(), granted=True), ACCOUNT, USER, ROOM, False)
LIVE_CHANNEL = replace(
    LIVE_ROOM,
    turn=caller.SessionTurn(
        _origin(thread_id=ROOM, platform_channel_id=ROOM, public_thread=False), granted=True
    ),
)
LIVE_DM = replace(
    LIVE_ROOM,
    turn=caller.SessionTurn(
        _origin(
            parent_channel_id=DM,
            thread_id=SCOPE,
            platform_channel_id=DM,
            own_dm_reach=True,
            public_thread=False,
            direct_mention_message_id=None,
        ),
        granted=True,
    ),
    held=None,
)
DM_FIRE_ORIGIN = _origin(
    parent_channel_id=SCOPE,
    thread_id=SCOPE,
    platform_channel_id=None,
    platform_message_id=None,
    direct_mention_message_id=None,
    own_dm_reach=True,
    public_thread=False,
    human_invocation=False,
    attended=False,
)
DM_SUBJECT = Subject(
    ROUTINE_ID,
    TENANT,
    USER,
    "agent_example",
    "example",
    "0 9 * * *",
    "UTC",
    "summarize",
    destination_kind="dm",
    destination_id=USER,
)
ROUTINE_DM = RoutineEvidence(
    DM_SUBJECT,
    (ROUTINE_ID, EXECUTION),
    "discord",
    ACCOUNT,
    ACCOUNT,
    DM_FIRE_ORIGIN,
    True,
    True,
    None,
    None,
)
ROUTINE_THREAD_SUBJECT = replace(
    DM_SUBJECT, destination_kind="thread", destination_id=THREAD, channel_id=ROOM
)
ROUTINE_THREAD = replace(
    ROUTINE_DM,
    routine=ROUTINE_THREAD_SUBJECT,
    origin=None,
    thread_parent=ROOM,
)
ROUTINE_CHANNEL_SUBJECT = replace(
    ROUTINE_THREAD_SUBJECT, destination_kind="channel", destination_id=ROOM
)
ROUTINE_CHANNEL = replace(ROUTINE_THREAD, routine=ROUTINE_CHANNEL_SUBJECT, thread_parent=None)


def _with_origin(evidence: TurnEvidence, **changes: object) -> TurnEvidence:
    assert evidence.turn.origin is not None
    return replace(
        evidence,
        turn=replace(evidence.turn, origin=evidence.turn.origin.model_copy(update=changes)),
    )


def _refused(
    evidence: TurnEvidence | RoutineEvidence | None,
    message: str,
    *,
    tool: str = COMPANY,
) -> None:
    result = classify_caller(evidence, tool_name=tool, now=NOW)
    assert isinstance(result, CallerRefused)
    assert result.person is None
    assert (result.code, result.message) == (REFUSAL_CODES[message], message)


@pytest.mark.parametrize(
    ("evidence", "kind", "place", "person", "room", "thread", "public_thread"),
    [
        (LIVE_DM, "live", "private", ACCOUNT, None, None, False),
        (LIVE_CHANNEL, "live", "space", ACCOUNT, ROOM, None, False),
        (LIVE_ROOM, "live", "space", ACCOUNT, ROOM, THREAD, True),
        (replace(LIVE_ROOM, held=THREAD), "live", "space", ACCOUNT, ROOM, THREAD, True),
        (replace(LIVE_ROOM, held=None), "live", "space", ACCOUNT, ROOM, THREAD, True),
        (ROUTINE_DM, "routine", "private", ACCOUNT, None, None, False),
        (ROUTINE_CHANNEL, "routine", "space", None, ROOM, None, False),
        (
            replace(ROUTINE_CHANNEL, routine=replace(ROUTINE_CHANNEL_SUBJECT, channel_id=None)),
            "routine",
            "space",
            None,
            ROOM,
            None,
            False,
        ),
        (ROUTINE_THREAD, "routine", "space", None, ROOM, THREAD, True),
    ],
)
def test_supported_callers(evidence, kind, place, person, room, thread, public_thread):
    proof = classify_caller(evidence, tool_name=COMPANY, now=NOW)
    assert isinstance(proof, CallerProof)
    assert (proof.caller_kind, proof.attended, proof.person) == (kind, kind == "live", person)
    assert (proof.place, proof.room_id, proof.thread_id, proof.own) == (
        place,
        room,
        thread,
        place == "private",
    )
    assert proof.call_place.entry == ("turn" if kind == "live" else "routine")
    assert proof.call_place.person == person
    assert proof.call_place.public_thread is public_thread


@pytest.mark.parametrize("evidence", [LIVE_DM, LIVE_ROOM])
@pytest.mark.parametrize(
    "change",
    [
        {"human_invocation": None},
        {"human_invocation": False},
        {"platform_message_id": None},
        {"helper_of": OTHER},
        {"expires_at": NOW},
        {"attended": False},
        {"sender_foreign": True},
        {"shared_channel": True},
        {"account_id": OTHER},
        {"is_setup": True},
    ],
)
def test_live_origin_must_prove_the_caller(evidence, change):
    expected = REFUSE_UNVERIFIED_PRIVATE_CHAT if evidence == LIVE_DM else REFUSE_NO_ELIGIBLE_SPACE
    _refused(_with_origin(evidence, **change), expected)


@pytest.mark.parametrize("evidence", [LIVE_DM, LIVE_ROOM])
@pytest.mark.parametrize(
    "change",
    [{"granted": False}, {"pending": True}],
)
def test_turn_must_come_from_its_own_grant(evidence, change):
    expected = REFUSE_UNVERIFIED_PRIVATE_CHAT if evidence == LIVE_DM else REFUSE_NO_ELIGIBLE_SPACE
    _refused(replace(evidence, turn=replace(evidence.turn, **change)), expected)


@pytest.mark.parametrize("evidence", [LIVE_DM, LIVE_ROOM])
@pytest.mark.parametrize(
    "change", [{"foreign_home": True}, {"asker_user_id": None}, {"asker_user_id": ""}]
)
def test_live_credential_must_name_a_local_asker(evidence, change):
    expected = REFUSE_UNVERIFIED_PRIVATE_CHAT if evidence == LIVE_DM else REFUSE_NO_ELIGIBLE_SPACE
    _refused(replace(evidence, **change), expected)


@pytest.mark.parametrize(
    "evidence",
    [
        _with_origin(LIVE_DM, own_dm_reach=False),
        _with_origin(LIVE_DM, platform_channel_id=None),
        _with_origin(LIVE_DM, platform_channel_id=ROOM),
        _with_origin(LIVE_DM, public_thread=True),
        replace(LIVE_DM, held=ROOM),
    ],
)
@pytest.mark.parametrize("tool", [COMPANY, GOOGLE])
def test_live_dm_requires_its_real_unheld_private_channel(evidence, tool):
    _refused(evidence, REFUSE_UNVERIFIED_PRIVATE_CHAT, tool=tool)


@pytest.mark.parametrize(
    "evidence",
    [
        _with_origin(LIVE_ROOM, parent_channel_id=""),
        _with_origin(LIVE_ROOM, thread_id=""),
        _with_origin(LIVE_ROOM, public_thread=False),
        _with_origin(LIVE_ROOM, own_dm_reach=True),
        _with_origin(LIVE_CHANNEL, own_dm_reach=True),
        replace(LIVE_ROOM, held="211"),
    ],
)
def test_live_room_requires_a_room_and_matching_hold(evidence):
    _refused(evidence, REFUSE_NO_ELIGIBLE_SPACE)


@pytest.mark.parametrize("evidence", [ROUTINE_DM, ROUTINE_THREAD])
@pytest.mark.parametrize(
    "change",
    [
        {"execution": (OTHER, EXECUTION)},
        {"execution_active": False},
        {"unedited": False},
        {"platform": "slack"},
        {"owner": None},
        {"run_account": OTHER},
    ],
    ids=["other-routine", "inactive", "edited", "platform", "missing-owner", "admin-run-now"],
)
def test_routine_requires_its_current_owner_and_execution(evidence, change):
    _refused(replace(evidence, **change), REFUSE_UNVERIFIED_ROUTINE_DESTINATION)


@pytest.mark.parametrize("evidence", [ROUTINE_DM, ROUTINE_THREAD])
def test_missing_routine_revision_asks_to_retry_only_for_a_verified_destination(evidence):
    unavailable = replace(evidence, unedited=None)
    _refused(unavailable, REFUSE_DISCORD_ACCESS_UNAVAILABLE)
    _refused(
        replace(unavailable, routine=replace(evidence.routine, destination_id="")),
        REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
    )


@pytest.mark.parametrize("evidence", [ROUTINE_DM, ROUTINE_THREAD])
@pytest.mark.parametrize(
    "change",
    [
        {"tenant_id": OTHER},
        {"account_id": OTHER},
        {"helper_of": OTHER},
        {"human_invocation": True},
        {"human_invocation": None},
        {"attended": True},
        {"expires_at": NOW},
        {"platform": "slack"},
    ],
)
def test_routine_origin_when_present_must_belong_to_the_unattended_run(evidence, change):
    _refused(
        replace(evidence, origin=DM_FIRE_ORIGIN.model_copy(update=change)),
        REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
    )


@pytest.mark.parametrize(
    "change",
    [
        {"own_dm_reach": False},
        {"thread_id": DM},
        {"parent_channel_id": DM},
        {"platform_channel_id": DM},
        {"platform_message_id": "510"},
    ],
)
def test_dm_routine_requires_the_same_origin_as_the_relay(change):
    _refused(
        replace(ROUTINE_DM, origin=DM_FIRE_ORIGIN.model_copy(update=change)),
        REFUSE_UNVERIFIED_ROUTINE_DESTINATION,
    )


@pytest.mark.parametrize(
    "evidence",
    [
        replace(ROUTINE_DM, origin=None),
        replace(ROUTINE_DM, routine=replace(DM_SUBJECT, created_by_user_id=None)),
        replace(ROUTINE_DM, routine=replace(DM_SUBJECT, destination_id=None)),
        replace(ROUTINE_DM, routine=replace(DM_SUBJECT, destination_id="111")),
        replace(ROUTINE_DM, routine=replace(DM_SUBJECT, destination_kind=None)),
        replace(ROUTINE_CHANNEL, routine=replace(ROUTINE_CHANNEL_SUBJECT, destination_id=None)),
        replace(ROUTINE_CHANNEL, routine=replace(ROUTINE_CHANNEL_SUBJECT, channel_id=THREAD)),
        replace(ROUTINE_THREAD, routine=replace(ROUTINE_THREAD_SUBJECT, channel_id=None)),
        replace(ROUTINE_THREAD, routine=replace(ROUTINE_THREAD_SUBJECT, destination_id=None)),
        replace(ROUTINE_THREAD, routine=replace(ROUTINE_THREAD_SUBJECT, destination_id=ROOM)),
        replace(ROUTINE_THREAD, thread_parent=None),
        replace(ROUTINE_THREAD, thread_parent="211"),
    ],
)
def test_routine_requires_a_verified_destination(evidence):
    _refused(evidence, REFUSE_UNVERIFIED_ROUTINE_DESTINATION)


@pytest.mark.parametrize("tool", sorted(PERSONAL_GOOGLE_TOOLS))
def test_a_live_dm_may_use_personal_google_and_a_room_or_an_unproven_run_may_not(tool):
    proof = classify_caller(LIVE_DM, tool_name=tool, now=NOW)
    assert isinstance(proof, CallerProof)
    assert proof.person == ACCOUNT
    _refused(LIVE_ROOM, REFUSE_PERSONAL_GOOGLE_IN_ROOM, tool=tool)
    _refused(LIVE_CHANNEL, REFUSE_PERSONAL_GOOGLE_IN_ROOM, tool=tool)
    _refused(
        ROUTINE_DM,
        SHARED_JOB_HINT if tool in RUN_MAY_READ else REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
        tool=tool,
    )
    for routine in (ROUTINE_THREAD, ROUTINE_CHANNEL):
        _refused(routine, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE, tool=tool)


#: What a private job's run may be signed for of its owner's own things. The receiving server
#: keeps its own table, so a name added here is a change to agree on first.
RUN_MAY_READ = {
    "google_calendar_event",
    "google_calendar_events",
    "google_calendar_free_busy",
    "google_doc_outline",
    "google_mail_find",
    "google_mail_labels",
    "google_mail_read",
    "google_mail_settings",
    "google_sheet_read",
    "google_slides_outline",
    "google_tasks_read",
}


@pytest.mark.parametrize("tool", sorted(PERSONAL_GOOGLE_TOOLS))
def test_a_proven_private_run_reads_only_the_listed_personal_tools(tool):
    proven = replace(ROUTINE_DM, routine=replace(DM_SUBJECT, private=True), private_run=True)
    if tool in RUN_MAY_READ:
        proof = classify_caller(proven, tool_name=tool, now=NOW)
        assert isinstance(proof, CallerProof)
        assert (proof.caller_kind, proof.place, proof.person) == ("routine", "private", ACCOUNT)
    else:
        _refused(proven, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE, tool=tool)
    held = replace(proven, held=ROOM)
    _refused(held, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE, tool=tool)


@pytest.mark.parametrize("tool", sorted(RUN_MAY_READ))
@pytest.mark.parametrize(
    "evidence",
    [
        ROUTINE_CHANNEL,
        ROUTINE_THREAD,
        replace(ROUTINE_CHANNEL, routine=replace(ROUTINE_CHANNEL_SUBJECT, private=True)),
        replace(ROUTINE_THREAD, routine=replace(ROUTINE_THREAD_SUBJECT, private=True)),
        ROUTINE_DM,
        replace(ROUTINE_DM, routine=replace(DM_SUBJECT, private=True, destination_id="111")),
    ],
    ids=["room", "thread", "private room", "private thread", "shared", "another person's chat"],
)
def test_a_claimed_proof_opens_nothing_for_a_job_that_is_not_its_owners_own(evidence, tool):
    claimed = replace(evidence, private_run=True)
    _refused(claimed, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE, tool=tool)


def test_of_the_known_personal_tools_a_run_may_be_signed_for_exactly_these():
    """Also when the server declares every named personal tool, and a new file read, as a read.
    A personal tool that is neither named nor a file is not known as personal here."""
    names = (*sorted(PERSONAL_GOOGLE_TOOLS), "new_file_read")
    door = DoorSettings.model_validate(
        {
            "tools": [[name, "read"] for name in names],
            "from_apps": {"new_file_read": "file"},
            "personal_claims": True,
        }
    )
    assert all(is_personal_google(door, name) for name in names)
    assert {name for name in names if run_may_read(door, name)} == RUN_MAY_READ


@pytest.mark.parametrize("platform", ["slack", "teams", "web"])
def test_other_chat_platforms_are_deferred(platform):
    evidence = _with_origin(LIVE_ROOM, platform=platform)
    _refused(evidence, REFUSE_NO_ELIGIBLE_SPACE)
    _refused(evidence, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE, tool=GOOGLE)


@pytest.mark.parametrize(
    "surface",
    ["watch", "timer", "helper"],
)
def test_unattended_turns_and_helpers_inside_a_dm_do_not_inherit_the_person(surface):
    evidence = (
        _with_origin(LIVE_DM, helper_of=OTHER)
        if surface == "helper"
        else replace(
            LIVE_DM,
            turn=replace(
                LIVE_DM.turn,
                origin=DM_FIRE_ORIGIN.model_copy(
                    update={
                        "id": UUID(int=7 if surface == "watch" else 8),
                        "own_dm_reach": False,
                        "attended": True,
                    }
                ),
            ),
        )
    )
    _refused(evidence, REFUSE_UNVERIFIED_PRIVATE_CHAT)
    _refused(evidence, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE, tool=GOOGLE)


@pytest.mark.parametrize(
    "evidence",
    [
        None,
        replace(LIVE_ROOM, turn=caller.SessionTurn()),
        caller.WorkflowStep(Mock()),
        of_personal(TENANT, person=ACCOUNT),
    ],
    ids=["none", "missing-origin", "workflow", "coding-client"],
)
def test_missing_or_unknown_entry_evidence_is_refused(evidence: object):
    evidence = cast("TurnEvidence | RoutineEvidence | None", evidence)
    _refused(evidence, REFUSE_NO_ELIGIBLE_SPACE)
    _refused(evidence, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE, tool=GOOGLE)


async def test_room_mention_preserves_the_existing_audience_fields(monkeypatch):
    proof = classify_caller(LIVE_ROOM, tool_name=COMPANY, now=NOW)
    assert isinstance(proof, CallerProof)
    origin = LIVE_ROOM.turn.origin
    assert origin is not None
    operation = Operation("agent_example", "tools", "https://example.com/mcp", COMPANY)
    decide = AsyncMock(side_effect=lambda _, place, operation, **__: Off(place, operation))
    monkeypatch.setattr(caller, "decide_operation", decide)
    monkeypatch.setattr(caller, "turn_room", AsyncMock(return_value="team"))
    source = caller.AuthenticatedSource(
        tenant_id=TENANT,
        account_id=ACCOUNT,
        agent_id=OTHER,
        binding=RelayBinding("example", session_key=OTHER, grant="grant"),
        platform="discord",
        workspace="100",
        person=USER,
        foreign_home=False,
        held_channel=lambda: ROOM,
    )
    reads = caller.EvidenceReader(
        sessions=Mock(),
        clock=lambda: NOW,
        turn=AsyncMock(return_value=LIVE_ROOM.turn),
        chat_session=AsyncMock(),
        wait=AsyncMock(),
        turn_awaited=Mock(),
        operation=lambda _: operation,
        poll_message=Mock(),
    )
    entry = SignedIdentityServer(
        name="tools", url=operation.server_url, issuer="relay", audience="tools"
    )
    await caller.verify(
        source, reads, entry, public_url=None, post=True, listing=False, unreadable=False
    )
    decide.assert_awaited_once()
    legacy = decide.await_args.args[1]
    assert proof.call_place.spaces_call(USER) == legacy.spaces_call(USER)
    document = read_document_for(
        SignedEvidence(
            tenant_id=TENANT,
            guild_id="100",
            thread_id=THREAD,
            thread_type=11,
            parent_id=ROOM,
            category_id="200",
            receiver="tools",
            asker_id=USER,
            person=Person(str(ACCOUNT)),
            asker_standing="member",
            asker_platform_admin=False,
            space_name="team",
            settings_json="{}",
            room_claim="team",
            all_readers_internal=True,
            viewers=(),
            history=History((), (), ()),
            room=ChannelPermissions(THREAD, ROOM),
            restrictions=(),
            policy=TenantAccessPolicy(),
            policy_rev=1,
            policy_digest="0123456789abcdef" * 4,
            checked_at=NOW,
            valid_until=NOW + timedelta(seconds=10),
            deadline=10.0,
        )
    )
    assert isinstance(document.caller, LiveCaller)
    assert isinstance(document.place, Placed)
    assert (str(proof.person), proof.room_id, proof.thread_id) == (
        document.caller.person.account,
        document.place.room,
        document.place.thread,
    )


@pytest.mark.parametrize(
    ("evidence", "change"),
    [
        (LIVE_DM, {"person": None}),
        (LIVE_DM, {"own": False}),
        (LIVE_DM, {"room_id": ROOM}),
        (LIVE_DM, {"thread_id": THREAD}),
        (LIVE_ROOM, {"person": None}),
        (ROUTINE_THREAD, {"person": ACCOUNT}),
    ],
)
def test_proof_constructor_rejects_inconsistent_person_and_place(evidence, change):
    proof = classify_caller(evidence, tool_name=COMPANY, now=NOW)
    assert isinstance(proof, CallerProof)
    with pytest.raises(ValueError):
        replace(proof, **change)
