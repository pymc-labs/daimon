"""One permission for one file: who may carry it, on which tool, and for how long."""

import hashlib
import json
from dataclasses import replace

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon_door import (
    AgentCaller,
    CardWrite,
    Document,
    Door,
    FileFacts,
    FileGrantWrite,
    GateOff,
    Identity,
    LiveCaller,
    MemorySpentIds,
    ObserverCaller,
    Off,
    Person,
    PersonalCaller,
    Placed,
    Read,
    Refused,
    UnattendedCaller,
    digest,
    document_text,
    read_document,
    read_file_facts,
)

NOW = 1_800_000_000
PERSON = Person("00000000-0000-4000-8000-0000000000a2")
PRIVATE = Placed("private", None, None, 1)
TEXT = '{"file":"1AbC","text":"x"}'
TOOLS = (("look", "read"), ("change", "write"), ("share", "needs_a_person"), ("edit", "file_edit"))


def grant(tool="edit", text=TEXT, file="1AbC", until=NOW + 1800):
    return FileGrantWrite("sit-1", digest(f"s\n{tool}\n{text}"), file, until)


def call(operation, tool="edit", *, caller=None, text=TEXT, clock=NOW, personal=("edit",)):
    door = Door(
        "s",
        [Ed25519PrivateKey.from_private_bytes(hashlib.sha256(b"x").digest()).public_key()],
        workspace="chat:w",
        spent=MemorySpentIds(),
        tools=TOOLS,
        clock=lambda: clock,
        personal_writes=frozenset(personal),
    )
    place = replace(PRIVATE, private_coverage="checked") if operation == Read() else PRIVATE
    signed = document_text(Document("s", caller or LiveCaller(PERSON), operation, place))
    meta = {"daimon/audience": signed, "daimon/arguments": text}
    found = door.call(
        Identity("t", "daimon", clock + 60, digest(signed)),
        {"name": tool, "arguments": {}, "_meta": meta},
    )
    return door.recheck(found, tool)


@pytest.mark.parametrize("caller", [LiveCaller(PERSON), PersonalCaller(PERSON)])
def test_both_people_edit_the_file_they_allowed(caller):
    assert call(grant(), caller=caller).arguments == {"file": "1AbC", "text": "x"}


@pytest.mark.parametrize("tool", [name for name, _ in TOOLS])
def test_each_kind_takes_only_its_own_operation(tool):
    op = digest(f"s\n{tool}\n{TEXT}")
    allowed = {
        "look": {"Read"},
        "change": {"CardWrite", "GateOff"},
        "share": {"CardWrite"},
        "edit": {"FileGrantWrite"},
    }
    for operation in (Read(), CardWrite("c", op), GateOff("rule", op), grant(tool)):
        if type(operation).__name__ in allowed[tool]:
            call(operation, tool)
            continue
        with pytest.raises(Refused) as refused:
            call(operation, tool)
        assert refused.value.code in ("needs_a_card", "wrong_operation")


@pytest.mark.parametrize(
    ("until", "code"),
    [
        (NOW - 5, None),
        (NOW - 6, "grant_ended"),
        (NOW + 1805, None),
        (NOW + 1806, "grant_ended"),
    ],
)
def test_the_permission_ends(until, code):
    if code is None:
        call(grant(until=until))
        return
    with pytest.raises(Refused) as refused:
        call(grant(until=until))
    assert refused.value.code == code


@pytest.mark.parametrize(
    ("operation", "text", "code"),
    [
        (grant(file="2"), TEXT, "other_file"),
        (grant(text='{"text":"x"}'), '{"text":"x"}', "other_file"),
        (grant(text='{"file":["1AbC"]}'), '{"file":["1AbC"]}', "other_file"),
        (grant(), TEXT.replace("x", "y"), "different_call"),
    ],
)
def test_only_that_file_and_those_arguments(operation, text, code):
    with pytest.raises(Refused) as refused:
        call(operation, text=text)
    assert refused.value.code == code


def test_a_persons_own_client_needs_the_server_to_opt_in():
    with pytest.raises(Refused) as refused:
        call(grant(), caller=PersonalCaller(PERSON), personal=())
    assert refused.value.code == "needs_a_card"


@pytest.mark.parametrize(
    ("caller", "place"),
    [
        (LiveCaller(PERSON), Placed("outside", "room", None, 1)),
        (LiveCaller(PERSON), Off()),
        (PersonalCaller(PERSON), Off()),
        (UnattendedCaller("routine", PERSON), PRIVATE),
        (ObserverCaller("run", PERSON), PRIVATE),
        (AgentCaller(), PRIVATE),
    ],
)
def test_nobody_else_and_nowhere_else(caller, place):
    with pytest.raises(ValueError):
        Document("s", caller, grant(), place)


@pytest.mark.parametrize(
    "change",
    [{"file": "a b"}, {"file": ""}, {"file": "a" * 129}, {"file": "a/b"}, {"until": 0}]
    + [{"until": True}, {"until": 1.0}, {"file": 1}],
)
def test_a_malformed_permission_is_neither_made_nor_read(change):
    with pytest.raises(ValueError):
        replace(grant(), **change)
    wire = json.loads(document_text(Document("s", LiveCaller(PERSON), grant(), PRIVATE)))
    wire["operation"].update(change)
    with pytest.raises(Refused) as refused:
        read_document(json.dumps(wire))
    assert refused.value.code == "document_unreadable"


def test_file_facts_are_read_back_or_not_at_all():
    facts = FileFacts("1AbC", "document", "Q4 plan", True, "ana@example.test")
    assert read_file_facts(facts.meta()) == facts
    (value,) = facts.meta().values()
    for change in (
        {"v": 2},
        {"id": "a b"},
        {"kind": "x"},
        {"can_edit": 1},
        {"owner": False},
        {"owner": 0},
        {"more": 1},
    ):
        assert read_file_facts({"daimon/file": {**value, **change}}) is None
    unnamed = replace(facts, owner=None)
    assert read_file_facts(unnamed.meta()) == unnamed
    assert read_file_facts(None) is None and read_file_facts({}) is None
