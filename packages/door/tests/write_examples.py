"""Writes the contract's hand-written version-2 examples (CONTRACT section 9) into the examples
folder, one file per request a receiver can be sent:

    python packages/door/tests/write_examples.py

Every document, token and expected outcome is written out by hand below, from the contract's
words. This file imports nothing from `daimon_door`, so replaying the examples
(`test_examples.py`) tests the package against the contract, never against itself, and a
receiver in another language can replay the same files.

The examples are for a made-up server `acme-records` in the chat workspace `chat:workspace-1`.
Its one read is `records_search` and its one write `records_add`.

THE KEY BELOW IS FOR TESTS ONLY. It is derived from a public phrase, the same one the erasure
examples were signed with, so anyone can sign with it. It must never be trusted by a real server.
"""

from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
from typing import Any

import jwt
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

FOLDER = Path(__file__).parents[2] / "testing" / "daimon" / "testing" / "door_fixtures"
TEST_ONLY_KEY = Ed25519PrivateKey.from_private_bytes(
    hashlib.sha256(b"daimon door examples: signing key").digest()
)
"""For tests only: anyone can derive it from its phrase."""
TEST_ONLY_OTHER_KEY = Ed25519PrivateKey.from_private_bytes(
    hashlib.sha256(b"daimon door examples: a key the server does not hold").digest()
)
"""For tests only: a key the example server does not hold."""
PUBLIC_KEY_PEM = (
    TEST_ONLY_KEY.public_key()
    .public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo)
    .decode()
)

ISSUER = "daimon-examples"
SERVER = "acme-records"
WORKSPACE = "chat:workspace-1"
READS = ["records_search"]
WRITES = ["records_add"]
ISSUED_AT = 1797206400
VERIFY_AT = ISSUED_AT + 1
ACCOUNT = "00000000-0000-4000-8000-0000000000a2"
NO_EMAIL = {"account": ACCOUNT, "email": None, "email_how": None}
"""A person Daimon has no verified company email for: both email fields null."""
IMPORTED = {"account": ACCOUNT, "email": "ana@example.test", "email_how": "imported"}
"""A person whose company email Daimon's identity import tied to their account."""
ALPHA = {"name": "alpha", "settings": {"folders": ["folder-a"]}}
BETA = {"name": "beta", "settings": {"folders": ["folder-b"], "label": "Beta"}}
ROOM = {
    "outcome": "placed",
    "kind": "space",
    "room": "room-1",
    "thread": None,
    "spaces": [ALPHA],
    "history": {"rooms": ["chat:workspace-1:room-1"], "closed_threads": [], "open_threads": []},
    "all_readers_internal": False,
    "reader_emails": None,
}
"""A room of the Space `alpha`, which opens `alpha` and the room's own history. Not every reader
is staff, and Daimon sends no reader's email."""
SEARCH = {"query": "launch"}
APPROVED = '{"table":"launches","values":[{"column":"Name","new":"Beta"}]}'
"""The arguments a person approved on a card, as the string Daimon signs."""


def b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def digest(text: str) -> str:
    """base64url, no padding, of the SHA-256 of `text`'s UTF-8 bytes (CONTRACT sections 2 and 5)."""
    return b64(hashlib.sha256(text.encode("utf-8")).digest())


def key_id(key: Ed25519PrivateKey) -> str:
    """CONTRACT section 2: the first 16 characters of the base64url SHA-256 of the raw key."""
    raw = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    return b64(hashlib.sha256(raw).digest())[:16]


def text(document: dict[str, Any]) -> str:
    return json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def document(person: dict[str, Any] = NO_EMAIL, **change: Any) -> dict[str, Any]:
    """A version-2 read in `ROOM` by `person` in a live chat; `change` replaces members."""
    return {
        "v": 2,
        "server": SERVER,
        "caller": {"kind": "live", "person": person},
        "operation": {"kind": "read"},
        "place": ROOM,
        **change,
    }


def card(arguments: str = APPROVED, tool: str = "records_add") -> dict[str, Any]:
    """A card write approved for `arguments` on `tool` (CONTRACT section 5)."""
    return {"kind": "card_write", "id": "card-1", "op": digest(f"{SERVER}\n{tool}\n{arguments}")}


def reading(
    place: dict[str, Any],
    operation: dict[str, Any] | None = None,
    person: dict[str, Any] = NO_EMAIL,
) -> dict[str, Any]:
    """What a receiver reads from a document, flat: the expectation of a call that runs."""
    operation = operation or {"kind": "read"}
    read: dict[str, Any] = {
        "server": SERVER,
        "account": person["account"],
        "email": person["email"],
        "email_how": person["email_how"],
        "operation": operation["kind"],
        "card": {"id": operation["id"], "op": operation["op"]} if "id" in operation else None,
        "place": place["outcome"],
    }
    if place["outcome"] == "placed":
        read |= {
            "kind": place["kind"],
            "room": place["room"],
            "thread": place["thread"],
            "spaces": {space["name"]: space["settings"] for space in place["spaces"]},
            **place["history"],
            "all_readers_internal": place["all_readers_internal"],
            "reader_emails": place["reader_emails"],
        }
    elif place["outcome"] == "unplaced":
        read["evidence"] = place["evidence"]
    return read


def ran(tool: str, arguments: dict[str, Any], read: dict[str, Any]) -> dict[str, Any]:
    return {"outcome": "ran", "tools_run": 1, "tool": tool, "arguments": arguments, "reading": read}


def refused(stage: str, code: str, *, retryable: bool = False) -> dict[str, Any]:
    return {
        "outcome": "refused",
        "tools_run": 0,
        "stage": stage,
        "code": code,
        "retryable": retryable,
    }


def example(
    number: int,
    name: str,
    why: str,
    expected: dict[str, Any],
    *,
    signed: str | dict[str, Any] | None,
    sent: Any = None,
    tool: str = "records_search",
    arguments: dict[str, Any] | None = None,
    approved: str | None = None,
    key: Ed25519PrivateKey = TEST_ONLY_KEY,
    claims: dict[str, Any] | None = None,
    params_change: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """One `tools/call` to `/mcp`. `signed` is the document whose hash the token signs (a dict
    is written as its text); `sent` the `daimon/audience` sent, when it is not that text;
    `params_change` replaces members of the call's `params`."""
    signed_text = text(signed) if isinstance(signed, dict) else signed
    payload: dict[str, Any] = {
        "iss": ISSUER,
        "aud": SERVER,
        "iat": ISSUED_AT,
        "exp": ISSUED_AT + 120,
        "jti": f"example-v2-{number:03d}",
        "ws": WORKSPACE,
    }
    if signed_text is not None:
        payload["aud_sha"] = digest(signed_text)
    payload |= claims or {}
    meta: dict[str, Any] = {"daimon/audience": signed_text if sent is None else sent}
    if approved is not None:
        meta["daimon/arguments"] = approved
    params = {"name": tool, "arguments": SEARCH if arguments is None else arguments, "_meta": meta}
    params |= params_change or {}
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params}
    return {
        "name": name,
        "why": why,
        "path": "/mcp",
        "public_key_pem": PUBLIC_KEY_PEM,
        "issuer": ISSUER,
        "server_name": SERVER,
        "workspace": WORKSPACE,
        "reads": READS,
        "writes": WRITES,
        "verify_at": VERIFY_AT,
        "claims": payload,
        "document": signed_text,
        "token": sign(payload, key),
        "request_body": json.dumps(request, separators=(",", ":"), ensure_ascii=False),
        "expected": expected,
    }


def erasure(
    number: int, name: str, why: str, expected: dict[str, Any], *, body: str, signed_body: str
) -> dict[str, Any]:
    """One erasure request (CONTRACT section 8): `body` sent, its token signing `signed_body`."""
    request = json.loads(signed_body)
    payload = {
        "iss": ISSUER,
        "aud": SERVER,
        "iat": ISSUED_AT,
        "exp": ISSUED_AT + 120,
        "jti": f"example-v2-{number:03d}",
        "purpose": "erasure",
        "op": request["op"],
        "body_sha": b64(hashlib.sha256(signed_body.encode()).digest()),
    }
    return {
        "name": name,
        "why": why,
        "path": "/daimon/v1/erasure",
        "public_key_pem": PUBLIC_KEY_PEM,
        "issuer": ISSUER,
        "server_name": SERVER,
        "verify_at": VERIFY_AT,
        "claims": payload,
        "token": sign(payload),
        "request_body": body,
        "expected": expected,
    }


def sign(payload: dict[str, Any], key: Ed25519PrivateKey = TEST_ONLY_KEY) -> str:
    """The token: header `alg` EdDSA, `typ` JWT and `kid` (CONTRACT section 2)."""
    return jwt.PyJWS().encode(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode(),
        key,
        algorithm="EdDSA",
        headers={"kid": key_id(key)},
    )


THREAD = {
    "outcome": "placed",
    "kind": "space",
    "room": "room-1",
    "thread": "thread-1",
    "spaces": [ALPHA, BETA],
    "history": {
        "rooms": ["chat:workspace-1:room-1"],
        "closed_threads": ["chat:workspace-1:thread-0"],
        "open_threads": ["chat:workspace-1:thread-1"],
    },
    "all_readers_internal": False,
    "reader_emails": None,
}
DM = {
    "outcome": "placed",
    "kind": "private",
    "room": None,
    "thread": None,
    "spaces": [],
    "history": {"rooms": [], "closed_threads": [], "open_threads": []},
    "all_readers_internal": False,
    "reader_emails": None,
}
NO_SPACE = {**ROOM, "room": "room-2", "spaces": [], "history": {**ROOM["history"], "rooms": []}}
OUTSIDE = {
    **ROOM,
    "kind": "outside",
    "room": "room-3",
    "spaces": [],
    "history": {"rooms": ["chat:workspace-1:room-3"], "closed_threads": [], "open_threads": []},
}
OFF = {"outcome": "off"}
FACTS_MISSING = {"outcome": "unplaced", "evidence": "missing"}
NO_PLACE = {"outcome": "unplaced", "evidence": "established"}
ROUTINE = {"kind": "routine", "person": NO_EMAIL}
"""A routine as the caller: not a caller of version 2."""
UNREADABLE = {"outcome": "unreadable", "retryable": True}
OTHER_ARGUMENTS = '{"table":"launches","values":[{"column":"Name","new":"Gamma"}]}'
VERSION_1 = {
    "v": 1, "server": SERVER, "entry": "turn", "attended": True, "place": "space",
    "room": "room-1", "thread": None, "policy_rev": 1, "facts_generation": 1,
    "person": {"account": ACCOUNT, "sub": "chat:user-1", "email": "ana@example.test",
               "email_how": "imported"},
    "spaces": [{"name": "alpha", "settings": {"folders": ["folder-a"]}, "standing": "member"}],
    "chat_rooms": ["chat:workspace-1:room-1"], "closed_threads": [], "open_threads": None,
    "unlisted_threads": "open", "readers": ["user-1"], "proof": {"kind": "none"},
    "reason": "every viewer holds this Space's roles",
}  # fmt: skip
"""The room search's complete, valid version-1 document, as the version-1 examples had it: only
its version decides its refusal."""
ERASE = (
    '{"op":"erase","person":{"account_id":"00000000-0000-4000-8000-0000000000a2",'
    '"chat_users":[{"platform":"chat","user_id":"user-1"}],"emails":[],"github_ids":[]},'
    '"request_id":"d5b0ce24-cade-5be5-affc-3214b68d4473","v":1}'
)
"""A valid erasure request body."""
REPEATED_ROOM = text(document()).replace('"room":"room-1"', '"room":"room-1","room":"room-9"')
STAFF_ROOM = {**ROOM, "all_readers_internal": True}
"""A room of the Space `alpha` where Daimon established that every reader is staff."""
READERS = {**ROOM, "reader_emails": ["ana@example.test", "ben@example.test"]}
"""A room of the Space `alpha` with the reserved list of every reader's email: Daimon's sender
at this version never sends one, so this example is made up."""

EXAMPLES = [
    example(1, "room-search", "a read in a room of a Space where not every reader is staff, by "
        "a person whose company email Daimon imported", ran("records_search", SEARCH,
        reading(ROOM, person=IMPORTED)), signed=document(IMPORTED)),
    example(2, "thread-search", "a read in a thread, with the thread history Daimon opened",
        ran("records_search", SEARCH, reading(THREAD)), signed=document(place=THREAD)),
    example(3, "dm-search", "a read in a direct message: private, no room and no Space. Daimon "
        "has no verified email for the person, so both email fields are null",
        ran("records_search", SEARCH, reading(DM)), signed=document(place=DM)),
    example(4, "space-room-without-a-space", "a Space's room that opens no Space to this caller",
        ran("records_search", SEARCH, reading(NO_SPACE)), signed=document(place=NO_SPACE)),
    example(5, "outside-room", "a read in a room outside every Space: no Space opens",
        ran("records_search", SEARCH, reading(OUTSIDE)), signed=document(place=OUTSIDE)),
    example(6, "spaces-off", "Spaces are off: the call runs and nothing is granted",
        ran("records_search", SEARCH, reading(OFF)), signed=document(place=OFF)),
    example(7, "live-caller-facts-missing", "a person asking now, where the facts that would "
        "place the call are missing for now: unplaced, nothing that depends on a place",
        ran("records_search", SEARCH, reading(FACTS_MISSING)),
        signed=document(place=FACTS_MISSING)),
    example(8, "write-card", "a write a person approved on a card: it runs on the approved "
        "arguments string, never on the call's own arguments. The person's company email was "
        "imported", ran("records_add", json.loads(APPROVED), reading(ROOM, card(), IMPORTED)),
        signed=document(IMPORTED, operation=card()), tool="records_add",
        arguments=json.loads(OTHER_ARGUMENTS), approved=APPROVED),
    example(9, "place-unreadable", "Daimon could not read where the answer goes: refused, and "
        "worth trying again", refused("document", "place_unreadable", retryable=True),
        signed=document(place=UNREADABLE)),
    example(10, "version-1", "a version-1 document is no longer read",
        refused("document", "unknown_version"), signed=VERSION_1),
    example(11, "another-server-name", "a document for another server",
        refused("document", "other_server"), signed=document(server="another-server")),
    example(12, "document-as-object", "the document sent as a JSON object, not its string",
        refused("document", "document_not_string"), signed=document(), sent=document()),
    example(13, "tampered-document", "the document changed after it was signed",
        refused("document", "document_not_signed"), signed=document(),
        sent=text(document()).replace("room-1", "room-9")),
    example(14, "no-document-hash", "a tool call whose token signs no document",
        refused("document", "no_document"), signed=None, sent=text(document())),
    example(15, "another-workspace", "a token for another chat workspace",
        refused("door", "other_workspace"), signed=document(),
        claims={"ws": "chat:workspace-2"}),
    example(16, "token-lives-too-long", "a token that lives longer than Daimon's 120 seconds",
        refused("door", "lives_too_long"), signed=document(),
        claims={"exp": ISSUED_AT + 3600}),
    example(17, "wrong-key-id", "a token signed with a key the server does not hold",
        refused("door", "unknown_key"), signed=document(), key=TEST_ONLY_OTHER_KEY),
    example(18, "replayed-token-id", "the room search's request sent twice: the second is refused",
        {**refused("door", "already_used"), "sent_twice": True}, signed=document()),
    example(19, "write-without-a-card", "a write tool called with a read",
        refused("approval", "needs_a_card"), signed=document(), tool="records_add",
        approved=APPROVED),
    example(20, "card-on-a-read", "a card write sent to a read tool",
        refused("document", "wrong_operation"), signed=document(operation=card(tool=
        "records_search")), approved=APPROVED),
    example(21, "write-card-other-arguments", "a card approved for other arguments",
        refused("approval", "different_call"), signed=document(operation=card(OTHER_ARGUMENTS)),
        tool="records_add", approved=APPROVED),
    example(22, "unknown-tool", "a tool the server did not register as a read or a write",
        refused("document", "unknown_tool"), signed=document(), tool="records_drop"),
    example(23, "repeated-key", "a document with one key twice, which has no single meaning",
        refused("document", "document_unreadable"), signed=REPEATED_ROOM),
    example(24, "workspace-as-a-space", "a Space named `*`: the whole workspace is never sent "
        "as a Space", refused("document", "document_unreadable"),
        signed=document(place={**ROOM, "spaces": [{"name": "*", "settings": {}}]})),
    example(25, "unknown-authority-field", "a document with a field version 2 does not define",
        refused("document", "document_unreadable"), signed=document(readers=["user-1"])),
    example(26, "null-history", "a history list that is null instead of empty",
        refused("document", "document_unreadable"), signed=document(place={**ROOM,
        "history": {**ROOM["history"], "open_threads": None}})),
    example(27, "private-with-a-room", "a private place that names a room: impossible",
        refused("document", "document_unreadable"), signed=document(place={**DM,
        "room": "room-1"})),
    example(28, "grants-when-off", "Spaces off, yet the place lists a Space: impossible",
        refused("document", "document_unreadable"), signed=document(place={**OFF,
        "spaces": [ALPHA]})),
    example(29, "live-caller-no-place", "a person asking now, where Daimon established that "
        "the call has no place: unplaced, nothing that depends on a place",
        ran("records_search", SEARCH, reading(NO_PLACE)), signed=document(place=NO_PLACE)),
    example(30, "routine-without-a-destination", "a routine with no destination: version 2 has "
        "no routine caller, so it is refused, never read as a person or as private",
        refused("document", "document_unreadable"),
        signed=document(caller=ROUTINE, place=NO_PLACE)),
    example(31, "token-with-a-version-1-claim", "a token with a claim outside its route's set",
        refused("door", "bad_token"), signed=document(), claims={"sub": "chat:user-1"}),
    example(32, "token-expired", "a token whose time ended an hour before the call",
        refused("door", "expired"), signed=document(),
        claims={"iat": ISSUED_AT - 3600, "exp": ISSUED_AT - 3480}),
    example(33, "erasure-token-on-a-call", "a token made for the erasure route, on a tool call",
        refused("door", "other_route"), signed=document(), claims={"purpose": "erasure"}),
    example(34, "null-meta", "a call whose _meta is null instead of an object",
        refused("document", "bad_call"), signed=document(), params_change={"_meta": None}),
    erasure(35, "erasure-body-differs", "an erasure request whose body is not the one signed",
        refused("door", "erasure_body_differs"), body=ERASE.replace("user-1", "user-2"),
        signed_body=ERASE),
    erasure(36, "erasure-malformed", "an erasure request without its request id",
        refused("door", "erasure_malformed"),
        body=ERASE.replace(',"request_id":"d5b0ce24-cade-5be5-affc-3214b68d4473"', ""),
        signed_body=ERASE.replace(',"request_id":"d5b0ce24-cade-5be5-affc-3214b68d4473"', "")),
    example(37, "staff-room-search", "a read in a room of a Space where every reader is staff, by "
        "a person whose company email Daimon imported", ran("records_search", SEARCH,
        reading(STAFF_ROOM, person=IMPORTED)), signed=document(IMPORTED, place=STAFF_ROOM)),
    example(38, "reader-emails-reserved", "the reserved list of every reader's verified email, "
        "read as given: it grants nothing, and Daimon's sender at this version always sends null",
        ran("records_search", SEARCH, reading(READERS)), signed=document(place=READERS)),
    example(39, "email-without-its-evidence", "an email with no evidence that ties it to the "
        "account: both email fields are given or both are null", refused("document",
        "document_unreadable"), signed=document({**IMPORTED, "email_how": None})),
    example(40, "email-not-imported", "an email tied by something other than Daimon's identity "
        "import", refused("document", "document_unreadable"),
        signed=document({**IMPORTED, "email_how": "google_sign_in"})),
    example(41, "email-not-as-stored", "an email not in the one lowercase spelling Daimon stores: "
        "it is never repaired", refused("document", "document_unreadable"),
        signed=document({**IMPORTED, "email": "Ana@Example.test"})),
    example(42, "staff-room-without-a-space", "every reader called staff in a room of a Space "
        "that attaches no server: impossible", refused("document", "document_unreadable"),
        signed=document(place={**NO_SPACE, "all_readers_internal": True})),
    example(43, "staff-in-a-direct-message", "every reader called staff in a direct message: "
        "impossible", refused("document", "document_unreadable"),
        signed=document(place={**DM, "all_readers_internal": True})),
    example(44, "staff-fact-missing", "a placed place without all_readers_internal: a missing key "
        "is never read as false", refused("document", "document_unreadable"),
        signed=document(place={k: v for k, v in ROOM.items() if k != "all_readers_internal"})),
    example(45, "reader-emails-unsorted", "a reader list out of order: the one list is sorted",
        refused("document", "document_unreadable"), signed=document(place={**READERS,
        "reader_emails": ["ben@example.test", "ana@example.test"]})),
    example(46, "reader-fields-when-off", "Spaces off, yet the place carries reader facts: only "
        "a placed place has them", refused("document", "document_unreadable"),
        signed=document(place={**OFF, "all_readers_internal": False, "reader_emails": None})),
]  # fmt: skip


def written() -> dict[str, str]:
    """Each example's file name and its exact text."""
    return {
        f"{each['name']}.json": json.dumps(each, indent=2, sort_keys=True, ensure_ascii=False)
        + "\n"
        for each in EXAMPLES
    }


if __name__ == "__main__":
    for name, content in written().items():
        (FOLDER / name).write_text(content, encoding="utf-8")
    print(f"wrote {len(EXAMPLES)} examples to {FOLDER}")
