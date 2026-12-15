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

from daimon_door._audience import Audience, JsonValue, Own, Person, Private, Proof, Space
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
    "UNCONFIRMED",
    "Audience",
    "Call",
    "Code",
    "Door",
    "Erasure",
    "Identity",
    "JsonValue",
    "MemorySpentIds",
    "Own",
    "Person",
    "Private",
    "Proof",
    "ProofKind",
    "Refused",
    "Space",
    "SpentIds",
    "Stage",
    "VerifiedAudience",
    "__version__",
    "accepts",
    "key_id",
    "write_result",
]
