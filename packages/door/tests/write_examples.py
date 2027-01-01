"""Writes the contract's hand-written version-2 examples (CONTRACT section 9) into the examples
folder, one file per request a receiver can be sent:

    python packages/door/tests/write_examples.py

Every document, token and expected outcome is written out by hand below, from the contract's
words. This file imports nothing from `daimon_door`, so replaying the examples
(`test_examples.py`) tests the package against the contract, never against itself, and a
receiver in another language can replay the same files.

The examples are for a made-up server `acme-records` in the chat workspace `chat:workspace-1`.
Its one read is `records_search`; its writes are `records_add` and `records_share`, which needs a
person: only a person asking in chat can approve it, on a card. The examples of one permission for
one file add `records_edit`, a `file_edit`.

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
WRITES = ["records_add", "records_share"]
NEEDS_A_PERSON = ["records_share"]
FILE_EDITS = ["records_edit"]
ISSUED_AT = 1797206400
VERIFY_AT = ISSUED_AT + 1
ACCOUNT = "00000000-0000-4000-8000-0000000000a2"
NO_EMAIL = {"account": ACCOUNT, "email": None, "email_how": None, "github_id": None}
"""A person Daimon has no verified company email for: both email fields null."""
IMPORTED = {**NO_EMAIL, "email": "ana@example.test", "email_how": "imported"}
"""A person whose company email Daimon's identity import tied to their account."""
ALPHA = {"name": "alpha", "standing": "member", "settings": {"folders": ["folder-a"]}}
BETA = {
    "name": "beta",
    "standing": "member",
    "settings": {"folders": ["folder-b"], "label": "Beta"},
}
NO_CHAT = {"rooms": [], "closed_threads": [], "open_threads": [], "unlisted_threads": "closed"}
ROOM = {
    "outcome": "placed",
    "kind": "space",
    "room": "room-1",
    "thread": None,
    "policy_rev": 7,
    "spaces": [ALPHA],
    "history": {**NO_CHAT, "rooms": ["chat:workspace-1:room-1"]},
    "all_readers_internal": False,
    "reader_emails": None,
    "own": None,
    "private_coverage": None,
}
"""A room of the Space `alpha`, whose member the asker is, by revision 7 of the Spaces policy:
it opens `alpha` and the room's own history. Not every reader is staff, and Daimon sends no
reader's email."""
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


DERIVED = {"live": ("turn", True), "personal": ("handle", False), "agent": ("unknown", False)}
"""How each caller came in and whether a person is there, where the caller does not say it
(CONTRACT section 3): an unattended run and an observer send their `entry`, never attended."""


def reading(signed: dict[str, Any]) -> dict[str, Any]:
    """What a receiver reads from the signed document: all of it but `v`, in the same shape, with
    the caller's derived `entry` and `attended` added."""
    read = json.loads(json.dumps(signed))
    del read["v"]
    caller = read["caller"]
    entry, attended = DERIVED.get(caller["kind"], (caller.get("entry"), False))
    caller |= {"entry": entry, "attended": attended}
    return read


def ran(tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
    """A call that runs `tool` once on `arguments`; `example` adds what the receiver reads."""
    return {"outcome": "ran", "tools_run": 1, "tool": tool, "arguments": arguments}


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
    personal_writes: list[str] | None = None,
    step_tools: dict[str, str] | None = None,
) -> dict[str, Any]:
    """One `tools/call` to `/mcp`. `signed` is the document whose hash the token signs (a dict
    is written as its text); `sent` the `daimon/audience` sent, when it is not that text;
    `params_change` replaces members of the call's `params`; `personal_writes` are the changes
    this server lets a person's own client make, `step_tools` the tools only its contained steps
    may call, with their kinds (CONTRACT section 11); none when either is absent."""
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
    if expected["outcome"] == "ran":
        assert isinstance(signed, dict), name
        read = tool in READS or (step_tools or {}).get(tool) == "read"
        signed_arguments = None if read else approved
        expected = {**expected, "signed_arguments": signed_arguments, "reading": reading(signed)}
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
        "needs_a_person": NEEDS_A_PERSON,
        **({"file_edits": FILE_EDITS} if tool in FILE_EDITS else {}),
        **({} if personal_writes is None else {"personal_writes": personal_writes}),
        **({} if step_tools is None else {"step_tools": step_tools}),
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


def question(
    number: int, name: str, why: str, expected: dict[str, Any], *, body: str, signed_body: str
) -> dict[str, Any]:
    """One question about a step's outcome (CONTRACT section 11): `body` sent, `signed_body`
    signed."""
    payload = {
        "iss": ISSUER,
        "aud": SERVER,
        "iat": ISSUED_AT,
        "exp": ISSUED_AT + 120,
        "jti": f"example-v2-{number:03d}",
        "ws": WORKSPACE,
        "purpose": "step_outcome",
        "body_sha": digest(signed_body),
    }
    return {
        "name": name,
        "why": why,
        "path": "/daimon/v1/step-outcome",
        "public_key_pem": PUBLIC_KEY_PEM,
        "issuer": ISSUER,
        "server_name": SERVER,
        "workspace": WORKSPACE,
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
    "policy_rev": 7,
    "spaces": [ALPHA, BETA],
    "history": {
        "rooms": ["chat:workspace-1:room-1"],
        "closed_threads": ["chat:workspace-1:thread-0"],
        "open_threads": ["chat:workspace-1:thread-1"],
        "unlisted_threads": "public_only",
    },
    "all_readers_internal": False,
    "reader_emails": None,
    "own": None,
    "private_coverage": None,
}
DM = {
    **ROOM,
    "kind": "private",
    "room": None,
    "spaces": [],
    "history": NO_CHAT,
    "private_coverage": "checked",
}
"""The person's direct message with Daimon: private, no room and no Space, their private chat
history checked (and nothing in it opened here)."""
NO_SPACE = {**ROOM, "room": "room-2", "spaces": [], "history": {**ROOM["history"], "rooms": []}}
OUTSIDE = {
    **ROOM,
    "kind": "outside",
    "room": "room-3",
    "spaces": [],
    "history": {**NO_CHAT, "rooms": ["chat:workspace-1:room-3"]},
}
OFF = {"outcome": "off"}
FACTS_MISSING = {"outcome": "unplaced", "evidence": "missing"}
NO_PLACE = {"outcome": "unplaced", "evidence": "established"}
PERSONAL = {"kind": "personal", "person": NO_EMAIL}
"""A person's own client, signed in with their own key."""
AGENT = {"kind": "agent"}
"""An origin Daimon cannot verify."""


def unattended(entry: str, person: dict[str, Any] | None = None) -> dict[str, Any]:
    """A run that may act with nobody there: a `routine`, a timer or continuation (`turn`), or a
    workflow's action (`run`)."""
    return {"kind": "unattended", "entry": entry, "person": person}


def observer(entry: str) -> dict[str, Any]:
    """A caller that only reads, naming nobody: a reporting watch (`turn`), a credential held to
    a room (`handle`), or a workflow's poll or test (`run`)."""
    return {"kind": "observer", "entry": entry, "person": None}


def gate_off(by: str, arguments: str = APPROVED, tool: str = "records_add") -> dict[str, Any]:
    """A write Daimon let run without asking anyone, `by` saying why (CONTRACT section 5)."""
    return {"kind": "gate_off", "by": by, "op": digest(f"{SERVER}\n{tool}\n{arguments}")}


def step_document(**change: Any) -> dict[str, Any]:
    """A version-3 read by the contained workflow step `STEP`."""
    return {**document(caller=unattended("run")), "v": 3, "step": STEP, **change}


PRIVATE = {**DM, "private_coverage": None}
"""The same place on a write: only a read says what was searched."""
EDIT = '{"file":"1AbCdEf","revision":"r1","text":"Beta"}'
"""The arguments of one edit, as the string Daimon signs. No person read them."""


def file_grant(
    arguments: str = EDIT, file: str = "1AbCdEf", until: int = VERIFY_AT + 1800
) -> dict[str, Any]:
    """One edit under the permission a person gave for `file` (CONTRACT section 5)."""
    op = digest(f"{SERVER}\nrecords_edit\n{arguments}")
    return {"kind": "file_grant", "id": "grant-1", "op": op, "file": file, "until": until}


SHARED = '{"record":"launch-plan","to":"partner@example.test"}'
"""The arguments of sharing a record outside, as the string Daimon signs."""
OWN_EMPTY = {"spaces": [], "history": NO_CHAT}
"""The asker's own scope, established and empty: their direct message opens nothing here."""
OWN = {
    "spaces": [ALPHA, BETA],
    "history": {
        **NO_CHAT,
        "rooms": ["chat:workspace-1:room-1", "chat:workspace-1:room-4"],
        "unlisted_threads": "public_only",
    },
}
"""The asker's own scope: what their direct message with Daimon would open, for comparison."""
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
STEP = {
    "workflow": "00000000-0000-4000-8000-0000000000b1", "version": 4,
    "run": "00000000-0000-4000-8000-0000000000b2",
    "step": "00000000-0000-4000-8000-0000000000b3",
    "attempt": "00000000-0000-4000-8000-0000000000b4",
    "generation": 7, "item": "record_41", "profile": "closed",
}  # fmt: skip
"""One contained workflow step (CONTRACT section 11)."""
STEP_TOOLS = {"records_item": "read"}
ASKED = text({"v": 1, "step": STEP})
READERS = {**ROOM, "reader_emails": ["ana@example.test", "ben@example.test"]}
"""A room of the Space `alpha` with the reserved list of every reader's email: Daimon's sender
at this version never sends one, so this example is made up."""

EXAMPLES = [
    example(1, "room-search", "a read in a room of a Space whose member the asker is, where not "
        "every reader is staff, by a person whose company email Daimon imported, with the asker's "
        "own scope established and empty", ran("records_search", SEARCH),
        signed=document(IMPORTED, place={**ROOM, "own": OWN_EMPTY})),
    example(2, "thread-search", "a read in a thread, with the thread history Daimon opened and "
        "closed, and public threads it does not list left to the server's own record",
        ran("records_search", SEARCH), signed=document(place=THREAD)),
    example(3, "dm-search", "a read in a direct message: private, no room and no Space, its "
        "private chat history checked. Daimon has no verified email for the person, so both "
        "email fields are null",
        ran("records_search", SEARCH), signed=document(place=DM)),
    example(4, "space-room-without-a-space", "a Space's room that opens no Space to this caller",
        ran("records_search", SEARCH), signed=document(place=NO_SPACE)),
    example(5, "outside-room", "a read in a room outside every Space: no Space opens",
        ran("records_search", SEARCH), signed=document(place=OUTSIDE)),
    example(6, "spaces-off", "Spaces are off: the call runs and nothing is granted",
        ran("records_search", SEARCH), signed=document(place=OFF)),
    example(7, "live-caller-facts-missing", "a person asking now, where the facts that would "
        "place the call are missing for now: unplaced, nothing that depends on a place",
        ran("records_search", SEARCH),
        signed=document(place=FACTS_MISSING)),
    example(8, "write-card", "a write a person approved on a card: it runs on the approved "
        "arguments string, never on the call's own arguments. The person's company email was "
        "imported", ran("records_add", json.loads(APPROVED)),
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
        signed=document(place={**ROOM, "spaces": [{**ALPHA, "name": "*"}]})),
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
        ran("records_search", SEARCH), signed=document(place=NO_PLACE)),
    example(30, "routine-without-a-destination", "a routine's read with no destination: it names "
        "nobody, and is unplaced with nothing that depends on a place, never private",
        ran("records_search", SEARCH), signed=document(caller=unattended("routine"),
        place=NO_PLACE)),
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
        "a person whose company email Daimon imported", ran("records_search", SEARCH), signed=document(IMPORTED, place=STAFF_ROOM)),
    example(38, "reader-emails-reserved", "the reserved list of every reader's verified email, "
        "read as given: it grants nothing, and Daimon's sender at this version always sends null",
        ran("records_search", SEARCH), signed=document(place=READERS)),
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
    example(47, "write-by-operator", "a person's write that runs without a card under the "
        "operator's bypass: on the signed arguments, never the call's own",
        ran("records_add", json.loads(APPROVED)), signed=document(operation=gate_off("operator")),
        tool="records_add", arguments=json.loads(OTHER_ARGUMENTS), approved=APPROVED),
    example(48, "write-by-rule", "a person's write that runs without a card under a saved allow",
        ran("records_add", json.loads(APPROVED)), signed=document(operation=gate_off("rule")),
        tool="records_add", approved=APPROVED),
    example(49, "write-by-admin", "a person's write that runs without a card under the "
        "administrators' approvals switch", ran("records_add", json.loads(APPROVED)),
        signed=document(operation=gate_off("admin")), tool="records_add", approved=APPROVED),
    example(50, "routine-write", "a routine's write in its room, naming nobody",
        ran("records_add", json.loads(APPROVED)), signed=document(caller=unattended("routine"),
        operation=gate_off("routine")), tool="records_add", approved=APPROVED),
    example(51, "workflow-write", "a workflow action's write, as a routine's: naming nobody",
        ran("records_add", json.loads(APPROVED)), signed=document(caller=unattended("run"),
        operation=gate_off("routine")), tool="records_add", approved=APPROVED),
    example(52, "continuation-write", "a timer's or continuation's write with nobody there",
        ran("records_add", json.loads(APPROVED)), signed=document(caller=unattended("turn"),
        operation=gate_off("routine")), tool="records_add", approved=APPROVED),
    example(53, "restricted-card", "a write that needs a person, approved on a card",
        ran("records_share", json.loads(SHARED)), signed=document(operation=card(SHARED,
        "records_share")), tool="records_share", arguments={}, approved=SHARED),
    example(54, "restricted-automatic", "a write that needs a person, under a saved allow: only "
        "a card approves it", refused("approval", "needs_a_card"),
        signed=document(operation=gate_off("rule", SHARED, "records_share")),
        tool="records_share", approved=SHARED),
    example(55, "restricted-routine", "a routine's write that needs a person, with no arguments "
        "string: the person it needs decides before the string is read",
        refused("approval", "needs_a_card"), signed=document(caller=unattended("routine"),
        operation=gate_off("routine", SHARED, "records_share")), tool="records_share"),
    example(56, "automatic-other-arguments", "a write without a card approved for other "
        "arguments", refused("approval", "different_call"),
        signed=document(operation=gate_off("rule", OTHER_ARGUMENTS)), tool="records_add",
        approved=APPROVED),
    example(57, "automatic-missing-arguments", "a write without a card sent without its "
        "arguments string", refused("approval", "different_call"),
        signed=document(operation=gate_off("rule")), tool="records_add"),
    example(58, "automatic-on-read", "a write without a card sent to a read tool",
        refused("document", "wrong_operation"), signed=document(operation=gate_off("rule",
        tool="records_search")), approved=APPROVED),
    example(59, "routine-card", "a routine carrying a card: only a person asking now presses one",
        refused("document", "document_unreadable"), signed=document(caller=unattended("routine"),
        operation=card()), tool="records_add", approved=APPROVED),
    example(60, "live-by-routine", "a person asking now, approved as a routine",
        refused("document", "document_unreadable"), signed=document(operation=gate_off(
        "routine")), tool="records_add", approved=APPROVED),
    example(61, "unplaced-routine-write", "a routine's write with no destination: an unattended "
        "write needs a place Daimon decided", refused("document", "document_unreadable"),
        signed=document(caller=unattended("routine"), operation=gate_off("routine"),
        place=NO_PLACE), tool="records_add", approved=APPROVED),
    example(62, "room-routine-owner", "a routine's read in a room that names its owner: a run "
        "names a person only in their private place", refused("document", "document_unreadable"),
        signed=document(caller=unattended("routine", NO_EMAIL))),
    example(63, "routine-private-read", "a routine's read in its owner's direct message, naming "
        "them", ran("records_search", SEARCH), signed=document(caller=unattended("routine",
        IMPORTED), place=DM)),
    example(64, "personal-read", "a read from the person's own client, in their private place",
        ran("records_search", SEARCH), signed=document(caller=PERSONAL, place=DM)),
    example(65, "personal-write", "a change from a person's own client to a server that lets "
        "them make none", refused("approval", "needs_a_card"), signed=document(caller=PERSONAL,
        place=PRIVATE, operation=card()), tool="records_add", approved=APPROVED),
    example(66, "observer-read", "a workflow's poll reading in a room, naming nobody",
        ran("records_search", SEARCH), signed=document(caller=observer("run"))),
    example(67, "observer-write", "an observer carrying a routine's write: it only reads",
        refused("document", "document_unreadable"), signed=document(caller=observer("run"),
        operation=gate_off("routine")), tool="records_add", approved=APPROVED),
    example(68, "agent-closed", "a read from an origin Daimon cannot verify: no person and no "
        "place", ran("records_search", SEARCH), signed=document(caller=AGENT, place=NO_PLACE)),
    example(69, "history-public-only", "a room whose unlisted threads may show when the server's "
        "own record says Discord made them public under the room", ran("records_search", SEARCH),
        signed=document(place={**ROOM, "history": {**ROOM["history"],
        "unlisted_threads": "public_only"}})),
    example(70, "history-closed", "a room with a thread Daimon shut and every unlisted thread "
        "closed", ran("records_search", SEARCH), signed=document(place={**ROOM, "history": {
        **ROOM["history"], "closed_threads": ["chat:workspace-1:thread-0"]}})),
    example(71, "history-open-invalid", "unlisted threads left open: not a value of version 2",
        refused("document", "document_unreadable"), signed=document(place={**ROOM, "history": {
        **ROOM["history"], "unlisted_threads": "open"}})),
    example(72, "room-with-own", "a read in a room with the asker's own scope beside it, for "
        "comparison only", ran("records_search", SEARCH), signed=document(place={**ROOM,
        "own": OWN})),
    example(73, "outside-with-own", "a read in a room outside every Space with the asker's own "
        "scope beside it", ran("records_search", SEARCH), signed=document(place={**OUTSIDE,
        "own": OWN})),
    example(74, "private-with-own", "an own scope in a direct message, which is already the "
        "person's own", refused("document", "document_unreadable"), signed=document(place={**DM,
        "own": OWN_EMPTY})),
    example(75, "write-with-own", "an own scope on a write: only a read compares",
        refused("document", "document_unreadable"), signed=document(place={**ROOM,
        "own": OWN_EMPTY}, operation=card()), tool="records_add", approved=APPROVED),
    example(76, "private-unsupported", "a private read from a place with no chat history",
        ran("records_search", SEARCH), signed=document(place={**DM,
        "private_coverage": "unsupported"})),
    example(77, "private-unlinked", "a private read by a person whose account has no chat link",
        ran("records_search", SEARCH), signed=document(place={**DM,
        "private_coverage": "unlinked"})),
    example(78, "private-stale", "a private read while Daimon's chat facts are unavailable",
        ran("records_search", SEARCH), signed=document(place={**DM,
        "private_coverage": "stale"})),
    example(79, "private-coverage-conflict", "chat history that could not be checked, yet a room "
        "opened", refused("document", "document_unreadable"), signed=document(place={**DM,
        "private_coverage": "unlinked", "history": {**NO_CHAT,
        "rooms": ["chat:workspace-1:room-1"]}})),
    example(80, "guest-space", "a read in a room of a Space where the asker is a guest",
        ran("records_search", SEARCH), signed=document(place={**ROOM, "spaces": [{**ALPHA,
        "standing": "guest"}]})),
    example(81, "invalid-standing", "a Space with a standing version 2 does not define",
        refused("document", "document_unreadable"), signed=document(place={**ROOM, "spaces": [{
        **ALPHA, "standing": "owner"}]})),
    example(82, "invalid-policy-revision", "a policy revision written as a string",
        refused("document", "document_unreadable"), signed=document(place={**ROOM,
        "policy_rev": "7"})),
    example(83, "github-id", "a read by a person with their GitHub account number, reserved: it "
        "grants nothing", ran("records_search", SEARCH), signed=document({**NO_EMAIL,
        "github_id": "456"})),
    example(84, "invalid-github-id", "a GitHub account number written as a JSON number",
        refused("document", "document_unreadable"), signed=document({**NO_EMAIL,
        "github_id": 456})),
    example(85, "personal-write-allowed", "a change a person's own client sent, on a "
        "server that lets them make this one", ran("records_add", json.loads(APPROVED)),
        signed=document(caller=PERSONAL, place=PRIVATE, operation=card()), tool="records_add",
        approved=APPROVED, personal_writes=["records_add"]),
    example(86, "personal-write-unplaced", "a change from a person's own client with no place",
        refused("document", "document_unreadable"), signed=document(caller=PERSONAL,
        place=NO_PLACE, operation=card()), tool="records_add", approved=APPROVED,
        personal_writes=["records_add"]),
    example(87, "file-edit", "an edit of the one file a person allowed, from their private chat",
        ran("records_edit", json.loads(EDIT)), signed=document(IMPORTED, place=PRIVATE,
        operation=file_grant()), tool="records_edit", approved=EDIT),
    example(88, "file-edit-personal", "the same edit from the person's own client",
        ran("records_edit", json.loads(EDIT)), signed=document(caller={**PERSONAL,
        "person": IMPORTED}, place=PRIVATE, operation=file_grant()), tool="records_edit",
        approved=EDIT, personal_writes=["records_edit"]),
    example(89, "file-edit-other-file", "an edit of a file the person did not allow",
        refused("approval", "other_file"), signed=document(place=PRIVATE,
        operation=file_grant(file="2XyZ")), tool="records_edit", approved=EDIT),
    example(90, "file-edit-ended", "an edit after the permission ended",
        refused("approval", "grant_ended"), signed=document(place=PRIVATE,
        operation=file_grant(until=VERIFY_AT - 6)), tool="records_edit", approved=EDIT),
    example(91, "file-edit-too-long", "a permission that lasts longer than 30 minutes",
        refused("approval", "grant_ended"), signed=document(place=PRIVATE,
        operation=file_grant(until=VERIFY_AT + 1806)), tool="records_edit", approved=EDIT),
    example(92, "file-edit-in-a-room", "an edit under a permission, from a room",
        refused("document", "document_unreadable"), signed=document(operation=file_grant()),
        tool="records_edit", approved=EDIT),
    example(93, "file-edit-on-a-card", "an edit tool carrying a card: it takes only a file "
        "permission", refused("approval", "needs_a_card"), signed=document(place=PRIVATE,
        operation=card(EDIT, "records_edit")), tool="records_edit", approved=EDIT),
    example(94, "file-permission-on-a-write", "a file permission on another kind of tool",
        refused("document", "wrong_operation"), signed=document(place=PRIVATE,
        operation=file_grant()), tool="records_add", approved=EDIT),
    example(95, "owner-read", "a routine reads for its person in their private place",
        ran("records_search", SEARCH), signed=document(caller={"kind": "unattended",
        "entry": "routine", "person": IMPORTED}, place=DM,
        operation={"kind": "owner_read"})),
    example(96, "unknown-read-operation", "an older receiver refuses an operation it does not know",
        refused("document", "document_unreadable"), signed=document(caller={"kind": "unattended",
        "entry": "routine", "person": IMPORTED}, place=DM,
        operation={"kind": "other_read"})),
    example(97, "owner-read-live", "a live caller cannot carry a routine's owner read",
        refused("document", "document_unreadable"), signed=document(place=DM,
        operation={"kind": "owner_read"})),
    example(98, "owner-read-continuation", "a timer or continuation cannot carry a routine's owner read",
        refused("document", "document_unreadable"), signed=document(caller={"kind": "unattended",
        "entry": "turn", "person": IMPORTED}, place=DM, operation={"kind": "owner_read"})),
    example(99, "owner-read-without-person", "an owner read needs its person",
        refused("document", "document_unreadable"), signed=document(caller={"kind": "unattended",
        "entry": "routine", "person": None}, place=DM, operation={"kind": "owner_read"})),
    example(100, "owner-read-in-room", "an owner read cannot report to a room",
        refused("document", "document_unreadable"), signed=document(caller={"kind": "unattended",
        "entry": "routine", "person": IMPORTED}, operation={"kind": "owner_read"})),
    example(101, "owner-read-on-write", "an owner read runs only a read tool",
        refused("approval", "needs_a_card"), signed=document(caller={"kind": "unattended",
        "entry": "routine", "person": IMPORTED}, place=DM, operation={"kind": "owner_read"}),
        tool="records_add"),
    example(102, "step-read", "a contained workflow step reads with a tool declared for it",
        ran("records_item", SEARCH), signed=step_document(), tool="records_item",
        step_tools=STEP_TOOLS),
    example(103, "step-on-an-ordinary-tool", "a contained step calls a tool that is not one of "
        "a step's", refused("document", "not_for_steps"), signed=step_document()),
    example(104, "step-tool-without-a-step", "the same run, naming no step, calls a step's tool",
        refused("document", "needs_step"), signed=document(caller=unattended("run")),
        tool="records_item", step_tools=STEP_TOOLS),
    example(105, "step-by-a-person", "a live person never names a step",
        refused("document", "document_unreadable"), signed=step_document(caller={"kind": "live",
        "person": NO_EMAIL}), tool="records_item", step_tools=STEP_TOOLS),
    question(106, "step-question", "how one attempt of a contained step ended",
        {"outcome": "asked", "step": STEP}, body=ASKED, signed_body=ASKED),
    question(107, "step-question-changed", "a question whose body is not the one signed",
        refused("door", "question_malformed"), body=ASKED.replace(":7", ":8"), signed_body=ASKED),
    example(108, "step-write", "a contained workflow step records its outcome with a tool declared "
        "for it", ran("records_finish", json.loads(APPROVED)), signed=step_document(
        operation=gate_off("routine", tool="records_finish")), tool="records_finish", approved=APPROVED,
        step_tools=STEP_TOOLS | {"records_finish": "write"}),
]  # fmt: skip


def written() -> dict[str, str]:
    """Each example's file name and its exact text."""
    return {
        f"{each['name']}.json": json.dumps(each, indent=2, sort_keys=True, ensure_ascii=False)
        + "\n"
        for each in EXAMPLES
    }


def written_sums() -> str:
    """Revise the contract hash; preserve the independent freezes of cards and erasure."""
    lines = (FOLDER / "SHA256SUMS").read_text(encoding="utf-8").splitlines()
    contract = f"{hashlib.sha256((FOLDER / 'CONTRACT.md').read_bytes()).hexdigest()}  CONTRACT.md"
    return "\n".join(contract if line.endswith("  CONTRACT.md") else line for line in lines) + "\n"


if __name__ == "__main__":
    for name, content in written().items():
        (FOLDER / name).write_text(content, encoding="utf-8")
    (FOLDER / "SHA256SUMS").write_text(written_sums(), encoding="utf-8")
    print(f"wrote {len(EXAMPLES)} examples to {FOLDER}")
