"""Release storage and continuing permission through the detached value boundary."""

import json
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.door_registration import DoorRegistration
from daimon.core.door_release import (
    DoorRelease,
    release_disposition,
    release_for_read,
    release_still_matches,
)
from daimon.core.permissions import ChannelPermissions
from daimon.core.place_decision import History, Operation, Restriction
from daimon.core.signed_evidence import (
    EvidenceCandidate,
    EvidenceRefused,
    SignedEvidence,
    SignedViewer,
)
from daimon.core.stores.discord_signed_evidence import StoredProof
from daimon_door import digest

ROOM = "discord:100:210"
THREAD = "discord:100:310"
CLOSED = "discord:100:410"
OTHER_ROOM = "discord:100:211"
OTHER_THREAD = "discord:100:311"
NOW = datetime(2026, 12, 19, tzinfo=UTC)
REGISTRATION = DoorRegistration(
    "tools", digest("registration"), "https://app.example/tools", "https://service.example/mcp"
)
OPERATION = Operation("agent_example", "tools", REGISTRATION.local_url, "read")
POLICY_DIGEST = "0123456789abcdef" * 4
INVALID = "^invalid receiver release$"
VIEWERS = (SignedViewer("10", ("101",)), SignedViewer("2", ("101",)))


@pytest.fixture
def evidence():
    return SignedEvidence(
        tenant_id=UUID(int=1),
        guild_id="100",
        thread_id="310",
        thread_type=11,
        parent_id="210",
        category_id="200",
        receiver="tools",
        asker_id="2",
        asker_standing="member",
        asker_platform_admin=False,
        space_name="north",
        room_claim="team",
        viewers=VIEWERS,
        history=History(rooms=(ROOM,), open_threads=(THREAD,), closed_threads=(CLOSED,)),
        room=ChannelPermissions("310", "210"),
        restrictions=(),
        policy=TenantAccessPolicy(),
        policy_rev=1,
        policy_digest=POLICY_DIGEST,
        generation=2,
        certification=3,
        checked_at=NOW,
        valid_until=NOW + timedelta(seconds=10),
        deadline=10.0,
    )


@pytest.fixture
def document():
    return {
        "v": 1,
        "thread_type": 11,
        "category_id": "200",
        "viewer_ids": ["10", "2"],
        "policy_digest": POLICY_DIGEST,
        "receivers": [
            {
                "name": "tools",
                "registration_digest": digest("registration"),
                "space_name": "north",
                "operation_agent": "agent_example",
                "tool_key": "tools/read",
                "rooms": ["discord:100:210"],
                "open_threads": ["discord:100:310"],
            }
        ],
    }


@pytest.fixture
def released(document):
    return 1, DoorRelease.model_validate(document)


def _for_read(evidence, *, operation=OPERATION, registration=REGISTRATION):
    return release_for_read(evidence, registration=registration, operation=operation)


def _matches(released, evidence, *, receiver=None, registration=REGISTRATION, operation=OPERATION):
    return release_still_matches(
        released,
        receiver=released[1].receivers[0] if receiver is None else receiver,
        evidence=evidence,
        registration=registration,
        operation=operation,
    )


def test_intact_unreleased_row():
    assert release_disposition((None, None)) is None


@pytest.mark.parametrize(
    "row",
    [
        None,
        (),
        (None,),
        (None, None, None),
        [None, None],
        pytest.param((None, "{}"), id="missing-revision"),
        pytest.param((1, None), id="missing-value"),
        pytest.param((1, "null"), id="json-null"),
        (1, "{}"),
        (1, "3"),
        (1, "[]"),
        (1, '{"v":1,"v":1}'),
        (1, '{"v":'),
        (1, b"{}"),
    ],
)
def test_bad_storage_pair_is_never_an_unreleased_row(row):
    with pytest.raises(ValueError, match=INVALID) as error:
        release_disposition(row)
    assert error.value.__cause__ is None


@pytest.mark.parametrize("revision", [True, False, -1, 2147483648, 1.0, "1"])
def test_storage_requires_an_actual_revision(document, revision):
    with pytest.raises(ValueError, match=INVALID):
        release_disposition((revision, json.dumps(document)))


@pytest.mark.parametrize("revision", [0, 1, 2147483647])
def test_valid_revision_round_trips(document, evidence, revision):
    evidence = replace(evidence, policy_rev=revision)
    written = _for_read(evidence)
    assert written[0] == revision
    assert written[1].model_dump(mode="json") == document
    assert release_disposition((revision, json.dumps(document))) == written
    assert _matches(written, evidence) is True


@pytest.mark.parametrize(
    ("field", "value"),
    [
        *[("v", value) for value in (True, 1.0, "1", 2)],
        *[("thread_type", value) for value in (True, 10.0, "11", 12)],
        ("viewer_ids", []),
        ("receivers", []),
        ("viewer_ids", ["2", "10"]),
        ("viewer_ids", ["10", "10"]),
        ("viewer_ids", [""]),
        ("viewer_ids", ["01"]),
        ("viewer_ids", [1]),
        ("category_id", "01"),
        ("category_id", "200\n"),
        *[(field, value) for field in ("viewer_ids", "receivers") for value in ("bad", {}, None)],
        ("policy_digest", "A" * 64),
        ("policy_digest", "a" * 63),
        ("policy_digest", "g" * 64),
        ("unexpected", True),
    ],
)
def test_malformed_release_document_is_refused(document, field, value):
    document[field] = value
    with pytest.raises(ValueError, match=INVALID):
        release_disposition((1, json.dumps(document)))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("name", "Tools"),
        ("name", "tools\n"),
        ("space_name", ""),
        ("space_name", " north"),
        ("operation_agent", "example "),
        ("tool_key", "other/read"),
        ("tool_key", "tools/"),
        ("tool_key", "tools/ read"),
        ("registration_digest", "short"),
        ("registration_digest", "+" + "A" * 42),
        ("registration_digest", "A" * 42 + "="),
        ("registration_digest", "A" * 42 + "B"),
        ("rooms", [OTHER_ROOM, ROOM]),
        ("rooms", [ROOM, ROOM]),
        ("open_threads", [OTHER_THREAD, THREAD]),
        ("open_threads", [THREAD, THREAD]),
        ("rooms", ["discord:0100:210"]),
        ("rooms", ["discord:101:210"]),
        ("open_threads", [ROOM]),
        ("open_threads", [THREAD + "\n"]),
        *[(field, value) for field in ("rooms", "open_threads") for value in ("bad", {}, None)],
        ("unexpected", True),
    ],
)
def test_malformed_receiver_entry_is_refused(document, field, value):
    document["receivers"][0][field] = value
    with pytest.raises(ValueError, match=INVALID):
        release_disposition((1, json.dumps(document)))


@pytest.mark.parametrize(
    ("top", "field"),
    [
        *[
            (True, field)
            for field in (
                "v",
                "thread_type",
                "category_id",
                "viewer_ids",
                "policy_digest",
                "receivers",
            )
        ],
        *[
            (False, field)
            for field in (
                "name",
                "registration_digest",
                "space_name",
                "operation_agent",
                "tool_key",
                "rooms",
                "open_threads",
            )
        ],
    ],
)
def test_release_requires_all_members(document, top, field):
    target = document if top else document["receivers"][0]
    del target[field]
    with pytest.raises(ValueError, match=INVALID):
        release_disposition((1, json.dumps(document)))


@pytest.mark.parametrize(
    "changes",
    [
        {"tool_key": "tools/read"},
        {"registration_digest": digest("another")},
        {"space_name": "other"},
        {"operation_agent": "agent_other"},
        {"name": "other", "tool_key": "other/read", "rooms": [THREAD], "open_threads": []},
        {
            "name": "other",
            "tool_key": "other/read",
            "rooms": ["discord:101:210"],
            "open_threads": [],
        },
    ],
)
def test_receiver_entries_must_be_consistent_across_release(document, changes):
    first = document["receivers"][0]
    document["receivers"].append(first | {"tool_key": "tools/other"} | changes)
    with pytest.raises(ValueError, match=INVALID):
        release_disposition((1, json.dumps(document)))


def test_two_consistent_tools_and_empty_history_can_round_trip(document):
    first = document["receivers"][0]
    document["policy_digest"] = "none"
    document["receivers"].insert(
        0, first | {"tool_key": "tools/other", "rooms": [], "open_threads": []}
    )
    model = DoorRelease.model_validate(document)
    original = deepcopy(document)
    assert release_disposition((1, json.dumps(document))) == (1, model)
    document["receivers"][0]["rooms"].append(THREAD)
    document["viewer_ids"].clear()
    assert model.model_dump(mode="json") == original
    assert tuple(entry.tool_key for entry in model.receivers) == ("tools/other", "tools/read")


@pytest.mark.parametrize(("boolean", "revision"), [(True, 1), (False, 0)])
def test_comparison_requires_an_actual_stored_revision(released, evidence, boolean, revision):
    assert _matches((boolean, released[1]), replace(evidence, policy_rev=revision)) is False


@pytest.mark.parametrize(("boolean", "revision"), [(True, 1), (False, 0)])
def test_comparison_and_construction_require_an_actual_evidence_revision(
    released, evidence, boolean, revision
):
    bad = replace(evidence, policy_rev=boolean)
    assert _matches((revision, released[1]), bad) is False
    with pytest.raises(ValueError, match=INVALID):
        _for_read(bad)


@pytest.mark.parametrize("revision", [-1, 2147483648])
def test_out_of_range_revision_cannot_match_or_be_written(released, evidence, revision):
    bad = replace(evidence, policy_rev=revision)
    assert _matches((revision, released[1]), bad) is False
    with pytest.raises(ValueError, match=INVALID):
        _for_read(bad)


def test_comparison_revalidates_models_and_requires_complete_entry(released, evidence):
    rev, release = released
    (entry,) = release.receivers
    bad_entry = entry.model_copy(update={"open_threads": ["foreign"]})
    for invalid in (
        None,
        [rev, release],
        (rev,),
        (rev, object()),
        (rev, release.model_copy(update={"v": True})),
        (rev, release.model_copy(update={"receivers": (bad_entry,)})),
    ):
        assert _matches(invalid, evidence, receiver=entry) is False
    assert _matches(released, evidence, receiver=object()) is False
    assert _matches(released, evidence, receiver=bad_entry) is False
    assert _matches(released, evidence, receiver=entry.model_copy(update={"rooms": ()})) is False


def test_candidate_is_not_confirmed_evidence(released, evidence):
    proof = StoredProof(
        tenant_id=evidence.tenant_id,
        certification=3,
        generation=2,
        holder_owner_key=1,
        bot_user_id="20",
        contents_sha256=bytes(32),
        scan_facts_json=(
            '{"v":2,"categories":{"210":"200"},"category_nsfw":{"200":false},'
            '"room_nsfw":{"210":false},"unknown_threads":[],"nsfw_level":0,"preview_features":[]}'
        ),
        scan_started_at=NOW,
        confirmed_at=NOW,
    )
    candidate = EvidenceCandidate(evidence, proof, NOW, evidence.valid_until, 10.0)
    for unconfirmed in (candidate, EvidenceRefused("policy_denied"), None, object()):
        assert _matches(released, unconfirmed) is False
        with pytest.raises(ValueError, match=INVALID):
            _for_read(unconfirmed)


@pytest.mark.parametrize(
    "changes",
    [
        {"viewers": (*VIEWERS, SignedViewer("3", ("101",)))},
        {"viewers": VIEWERS[1:]},
        {"category_id": "201"},
        {"thread_type": 10},
        {"space_name": "south"},
        {"policy_rev": 2},
        {"policy_digest": "none"},
        {"history": History(rooms=(), open_threads=(THREAD,), closed_threads=(CLOSED,))},
        {"history": History(rooms=(ROOM,), open_threads=(), closed_threads=(THREAD, CLOSED))},
        {"history": History(rooms=(ROOM,), open_threads=(), closed_threads=(CLOSED,))},
    ],
)
def test_loss_or_change_of_released_permissions_refuses_comparison(released, evidence, changes):
    assert _matches(released, replace(evidence, **changes)) is False


@pytest.mark.parametrize(
    "changes",
    [
        pytest.param({"viewers": (*VIEWERS, VIEWERS[0])}, id="duplicate-viewer"),
        {"viewers": ()},
        {"viewers": list(VIEWERS)},
        {"viewers": (SignedViewer("02", ()), VIEWERS[0])},
        {"viewers": ("10", "2")},
        {"asker_id": "3"},
        {"asker_id": "02"},
        {"guild_id": "0100"},
        {"receiver": "other"},
        {"category_id": "0200"},
        {"space_name": " north"},
        {"policy_digest": "A" * 64},
        {"thread_type": True},
        {"history": History((ROOM,), (CLOSED,), (THREAD, CLOSED))},
        {"history": History((ROOM,), (CLOSED,), (ROOM, THREAD))},
        {"history": History((ROOM, ROOM), (CLOSED,), (THREAD,))},
        {"history": History((ROOM,), ("discord:200:410",), (THREAD,))},
        {"history": History((ROOM,), (CLOSED, CLOSED), (THREAD,))},
        {"history": History((ROOM,), (CLOSED,), [THREAD])},
        {"history": None},
        {"restrictions": [Restriction("tools/read", "allow", "chat")]},
        {"restrictions": (Restriction("tools/read", "invalid", "chat"),)},
        {"restrictions": (Restriction("tools/read", "allow", "invalid"),)},
        {"restrictions": (Restriction("tools/", "allow", "chat"),)},
        {
            "restrictions": (
                Restriction("tools/other", "allow", "chat"),
                Restriction("tools/other", "deny", "chat"),
            )
        },
    ],
)
def test_invalid_confirmed_values_cannot_match_or_be_written(released, evidence, changes):
    malformed = replace(evidence, **changes)
    assert _matches(released, malformed) is False
    with pytest.raises(ValueError, match=INVALID):
        _for_read(malformed)


@pytest.mark.parametrize("compare", [False, True], ids=["construction", "comparison"])
def test_open_thread_cannot_also_be_closed(released, evidence, compare):
    contradictory = replace(evidence, history=History((ROOM,), (THREAD,), (THREAD,)))
    if compare:
        assert _matches(released, contradictory) is False
    else:
        with pytest.raises(ValueError, match=INVALID):
            _for_read(contradictory)


@pytest.mark.parametrize(
    ("registration", "operation", "can_write"),
    [
        pytest.param(
            replace(REGISTRATION, digest=digest("new")), OPERATION, True, id="registration-digest"
        ),
        (replace(REGISTRATION, digest="bad"), OPERATION, False),
        (replace(REGISTRATION, name="other"), OPERATION, False),
        (REGISTRATION, replace(OPERATION, agent="agent_other"), True),
        (REGISTRATION, replace(OPERATION, agent=" agent_example"), False),
        (REGISTRATION, replace(OPERATION, tool="other"), True),
        (REGISTRATION, replace(OPERATION, tool=None), False),
        (REGISTRATION, replace(OPERATION, tool=None, listing=True), False),
        (REGISTRATION, replace(OPERATION, tool=" read"), False),
        (REGISTRATION, replace(OPERATION, server_url=REGISTRATION.local_url + "/"), False),
        (object(), OPERATION, False),
        (REGISTRATION, object(), False),
    ],
)
def test_comparison_binds_the_registration_and_operation(
    released, evidence, registration, operation, can_write
):
    assert _matches(released, evidence, registration=registration, operation=operation) is False
    if not can_write:
        with pytest.raises(ValueError, match=INVALID):
            _for_read(evidence, registration=registration, operation=operation)


@pytest.mark.parametrize(
    "changes",
    [
        {"viewers": VIEWERS[::-1]},
        pytest.param(
            {"history": History((OTHER_ROOM, ROOM), (CLOSED,), (OTHER_THREAD, THREAD))},
            id="extra-positive-history",
        ),
        {"history": History((ROOM,), ("discord:100:411", CLOSED), (THREAD,))},
        {
            "certification": 7,
            "generation": 8,
            "checked_at": NOW + timedelta(seconds=1),
            "valid_until": NOW + timedelta(seconds=11),
            "deadline": 11.0,
            "viewers": (SignedViewer("10", ("102",)), SignedViewer("2", ())),
        },
    ],
)
def test_continuing_access_ignores_renewal_and_new_unrelated_permissions(
    released, evidence, changes
):
    assert _matches(released, replace(evidence, **changes)) is True


def test_construction_sorts_distinct_current_viewers_and_positive_history(evidence):
    current = replace(
        evidence,
        viewers=VIEWERS[::-1],
        history=History((OTHER_ROOM, ROOM), (CLOSED,), (OTHER_THREAD, THREAD)),
    )
    _, release = _for_read(current)
    assert release.viewer_ids == ("10", "2")
    assert release.receivers[0].rooms == ("discord:100:210", "discord:100:211")
    assert release.receivers[0].open_threads == ("discord:100:310", "discord:100:311")


@pytest.mark.parametrize("scope", ["chat", "chat_and_routines"])
@pytest.mark.parametrize(
    ("key", "rule", "also_allow"),
    [
        ("tools/read", "ask", False),
        ("tools/read", "deny", False),
        ("tools/*", "ask", False),
        ("tools/*", "deny", False),
        ("tools/*", "ask", True),
        pytest.param("tools/*", "deny", True, id="wildcard-deny-with-exact-allow"),
    ],
)
def test_applicable_restrictions_refuse_both_release_boundaries(
    released, evidence, scope, key, rule, also_allow
):
    restrictions = (Restriction(key, rule, scope),)
    if also_allow:
        restrictions += (Restriction("tools/read", "allow", scope),)
    current = replace(evidence, restrictions=restrictions)
    assert _matches(released, current) is False
    with pytest.raises(ValueError, match=INVALID):
        _for_read(current)


@pytest.mark.parametrize(
    "restriction",
    [
        Restriction("tools/read", "allow", "chat"),
        Restriction("tools/*", "allow", "chat_and_routines"),
        Restriction("tools/other", "deny", "chat"),
    ],
)
def test_unrelated_or_allow_rules_do_not_remove_permission(released, evidence, restriction):
    current = replace(evidence, restrictions=(restriction,))
    assert _matches(released, current) is True
    assert _for_read(current) == released


def test_each_entry_keeps_its_own_permission(document, evidence):
    first = document["receivers"][0]
    document["receivers"].append(first | {"tool_key": "tools/other"})
    released = release_disposition((1, json.dumps(document)))
    current = replace(evidence, restrictions=(Restriction("tools/other", "deny", "chat"),))
    entry_a, entry_b = released[1].receivers
    assert _matches(released, current, receiver=entry_a) is True
    assert (
        _matches(released, current, receiver=entry_b, operation=replace(OPERATION, tool="other"))
        is False
    )
