"""daimon-door: the receiving side of Daimon's door, for a server Daimon calls with a signed token
and an audience document.

It makes the checks that are the same for every server, and nothing that is a server's own
(what a Space opens, what a tool does)::

    door = Door("acme-records", public_key_text, spent=your_spent_ids,
                writes={"records_add", "records_publish"}, needs_a_person={"records_publish"})
    identity = await door.token(request.headers["authorization"])   # every request
    call = door.call(identity, params)                                # every tools/call
    result = run(call.tool, call.audience, call.arguments)

Each raises `Refused`, whose `code` says why and whose `stage` says how to answer. The contract is
`CONTRACT.md` beside Daimon's recorded examples (`daimon/testing/door_fixtures/` in the Daimon
repository); this package is its reference receiver.
"""

from importlib.metadata import version

from daimon_door._audience import Audience, JsonValue, Own, Private, Proof
from daimon_door._document import (
    VERSION,
    Caller,
    CardWrite,
    Document,
    Evidence,
    History,
    LiveCaller,
    Off,
    Operation,
    Person,
    Place,
    Placed,
    PlaceKind,
    Read,
    Space,
    Unplaced,
    Unreadable,
    document_text,
    read_document,
)
from daimon_door._door import (
    UNCONFIRMED,
    Call,
    Door,
    Erasure,
    Identity,
    MemorySpentIds,
    SpentIds,
    VerifiedAudience,
    key_id,
    write_result,
)
from daimon_door._refused import Code, ProofKind, Refused, Stage, accepts

__version__ = version("daimon-door")

__all__ = [
    "Audience",
    "Call",
    "Caller",
    "CardWrite",
    "Code",
    "Document",
    "Door",
    "Erasure",
    "Evidence",
    "History",
    "Identity",
    "JsonValue",
    "LiveCaller",
    "MemorySpentIds",
    "Off",
    "Operation",
    "Own",
    "Person",
    "Place",
    "PlaceKind",
    "Placed",
    "Private",
    "Proof",
    "ProofKind",
    "Read",
    "Refused",
    "Space",
    "SpentIds",
    "Stage",
    "UNCONFIRMED",
    "Unplaced",
    "Unreadable",
    "VERSION",
    "VerifiedAudience",
    "__version__",
    "accepts",
    "document_text",
    "key_id",
    "read_document",
    "write_result",
]
