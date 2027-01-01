"""daimon-door: the receiving side of Daimon's door, for a server Daimon calls with a signed token
and an audience document, and the one model of that document both sides use.

It makes the checks that are the same for every server, and nothing that is a server's own
(what a Space's settings open, what a tool does)::

    door = Door("acme-records", public_key_text, workspace="discord:<guild id>",
                spent=your_spent_ids,
                tools=(("records_search", "read"), ("records_add", "write"),
                       ("records_share", "needs_a_person")))

    # On the MCP route
    identity = await door.token(authorization, method)
    if method == "tools/call":
        call = door.call(identity, params)
        result = run(call.tool, call.document, call.arguments)

    # In the separate erasure handler
    erasure = await door.erasure(authorization, body)

The HTTP route decides the check. `door.token` runs on every MCP request, with the request's
JSON-RPC method as a plain string (`""` when the body names none; `request_method` reads it from
the body); `door.call` takes the identity it returned for that same request. `door.erasure` runs
alone on an erasure request. A server whose tool runs apart from where it called `door.call`
checks again with `door.recheck(call, tool)` right before the tool runs.

Each raises `Refused`, whose `code` says why and whose `stage` says how to answer. The contract is
`CONTRACT.md` beside its examples (`daimon/testing/door_fixtures/` in the Daimon repository).
"""

from importlib.metadata import version

from daimon_door._document import (
    FILE_ID,
    STEP_ITEM,
    STEP_VERSION,
    VERSION,
    AgentCaller,
    Caller,
    CardWrite,
    Document,
    Entry,
    Evidence,
    FileGrantWrite,
    GateOff,
    History,
    LiveCaller,
    ObserverCaller,
    Off,
    Operation,
    Own,
    OwnerRead,
    Person,
    PersonalCaller,
    Place,
    Placed,
    PlaceKind,
    PrivateCoverage,
    Read,
    Space,
    Step,
    StepDocument,
    StepProfile,
    UnattendedCaller,
    Unplaced,
    Unreadable,
    document_text,
    read_document,
    step_wire,
)
from daimon_door._door import (
    EFFECT,
    STEP_OUTCOME,
    UNCONFIRMED,
    Call,
    Door,
    Effect,
    Erasure,
    Identity,
    MemorySpentIds,
    SpentIds,
    StepOutcome,
    ToolKind,
    digest,
    is_write,
    key_id,
    may_run_under_sitting,
    needs_exact_card,
    request_method,
    validate_tools,
    write_result,
)
from daimon_door._file import FILE_KEY, FileFacts, read_file_facts
from daimon_door._json import JsonValue, strict_json
from daimon_door._refused import Code, Refused, Stage

__version__ = version("daimon-door")

__all__ = [
    "STEP_ITEM",
    "STEP_OUTCOME",
    "STEP_VERSION",
    "Step",
    "StepDocument",
    "StepOutcome",
    "StepProfile",
    "step_wire",
    "EFFECT",
    "Effect",
    "FILE_ID",
    "FILE_KEY",
    "FileFacts",
    "FileGrantWrite",
    "is_write",
    "may_run_under_sitting",
    "needs_exact_card",
    "read_file_facts",
    "UNCONFIRMED",
    "ToolKind",
    "VERSION",
    "AgentCaller",
    "Call",
    "Caller",
    "CardWrite",
    "Code",
    "Document",
    "Door",
    "Entry",
    "Erasure",
    "Evidence",
    "GateOff",
    "History",
    "Identity",
    "JsonValue",
    "LiveCaller",
    "MemorySpentIds",
    "ObserverCaller",
    "Off",
    "Operation",
    "OwnerRead",
    "Own",
    "Person",
    "PersonalCaller",
    "Place",
    "PlaceKind",
    "Placed",
    "PrivateCoverage",
    "Read",
    "Refused",
    "Space",
    "SpentIds",
    "Stage",
    "UnattendedCaller",
    "Unplaced",
    "Unreadable",
    "__version__",
    "document_text",
    "digest",
    "key_id",
    "read_document",
    "request_method",
    "strict_json",
    "validate_tools",
    "write_result",
]
