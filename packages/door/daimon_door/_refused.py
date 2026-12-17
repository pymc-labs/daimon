"""A refusal with its stable code, and the proof table (CONTRACT section 10) that decides
whether a write runs on the approval it came with."""

from __future__ import annotations

from typing import Literal, assert_never

Stage = Literal["door", "document", "approval"]
"""Where a refusal happens, and so how a server answers it: `door` is HTTP 401 before anything
runs; `document` and `approval` are an error result of the call, and the tool does not run."""

Code = Literal[
    # stage `door`: the token, or the erasure request
    "unknown_key",
    "bad_token",
    "expired",
    "lives_too_long",
    "other_route",
    "already_used",
    "erasure_body_differs",
    "erasure_malformed",
    # stage `document`: the call, or its signed audience document
    "bad_call",
    "document_not_string",
    "document_not_signed",
    "document_unreadable",
    "unknown_version",
    "other_server",
    "other_person",
    "other_spaces",
    "other_policy_rev",
    # stage `approval`: a write without a proof the table accepts for exactly this call
    "needs_a_card",
    "needs_a_person",
    "different_call",
]
"""Why a request is refused. A code never changes meaning: key your own answers by it."""

ProofKind = Literal["card", "gate_off", "none"]
"""What approved a write (CONTRACT section 5)."""

_APPROVERS = frozenset({"operator", "rule", "admin"})
"""The `by` of a `gate_off` that names who switched the card off, besides `admin:<id>`."""


def _said(code: Code) -> tuple[Stage, str]:
    """The stage of each code, and the sentence it says unless a detail replaces it."""
    match code:
        case "unknown_key":
            return "door", "the token names a key this server does not hold"
        case "bad_token":
            return "door", "the token is not one this server accepts"
        case "expired":
            return "door", "the token has expired or is not valid yet"
        case "lives_too_long":
            return "door", "the token lives too long"
        case "other_route":
            return "door", "the token was made for another route"
        case "already_used":
            return "door", "the token was already used"
        case "erasure_body_differs":
            return "door", "the erasure body is not the one that was signed"
        case "erasure_malformed":
            return "door", "the erasure request is not well formed"
        case "bad_call":
            return "document", "the call is not a tool name with an arguments object"
        case "document_not_string":
            return "document", "the audience document must be one string"
        case "document_not_signed":
            return "document", "the audience document is not the one that was signed"
        case "document_unreadable":
            return "document", "the audience document does not fit its version"
        case "unknown_version":
            return "document", "the audience document is of a version this server does not read"
        case "other_server":
            return "document", "the audience document was made for another server"
        case "other_person":
            return "document", "the token and the document name different people"
        case "other_spaces":
            return "document", "the token and the document name different Spaces"
        case "other_policy_rev":
            return "document", "the token and the document name different policy revisions"
        case "needs_a_card":
            return "approval", "nobody approved this change: it needs a card"
        case "needs_a_person":
            return "approval", "this change needs a person: only their press on a card runs it"
        case "different_call":
            return "approval", "the approval that came with this was given for a different call"
        case _:
            assert_never(code)


def accepts(
    kind: ProofKind, by: str | None, *, attended: bool, placed: bool, needs_a_person: bool
) -> bool:
    """CONTRACT section 10: whether a write runs on this proof.

    `card` always. `gate_off` never for a tool that needs a person; otherwise by `operator`,
    `rule`, `admin` or `admin:<id>`, or by `routine` only with nobody there (`attended` false) in
    a place the document names. Any other `by`, a missing one, `none` and any other kind never:
    a caller without a type checker may pass any string, and the table's last row refuses it."""
    match kind:
        case "card":
            return True
        case "gate_off":
            if needs_a_person or by is None:
                return False
            if by == "routine":
                return placed and not attended
            return by in _APPROVERS or (by.startswith("admin:") and by != "admin:")
        case _:
            return False


class Refused(Exception):
    """The request is refused. `code` says why and never changes; `stage` says where, and so how
    to answer (`door`: HTTP 401; `document` and `approval`: an error result, the tool does not
    run and nothing changes). `reason` is a sentence for the log; a server may pass it on."""

    def __init__(self, code: Code, detail: str | None = None) -> None:
        stage, said = _said(code)
        self.code: Code = code
        self.stage: Stage = stage
        self.reason: str = detail or said
        super().__init__(self.reason)

    @classmethod
    def of_proof(
        cls,
        kind: ProofKind,
        by: str | None,
        *,
        attended: bool,
        placed: bool,
        needs_a_person: bool,
    ) -> Refused | None:
        """The refusal a write earns on its proof alone, or None when section 10 accepts it.

        A run that tried to make a change that needs a person by itself (a `gate_off` with
        nobody there, or by `routine`) is told a person must make it (`needs_a_person`); every
        other refusal says the change needs a card (`needs_a_card`)."""
        if accepts(kind, by, attended=attended, placed=placed, needs_a_person=needs_a_person):
            return None
        alone = kind == "gate_off" and (not attended or by == "routine")
        return cls("needs_a_person" if needs_a_person and alone else "needs_a_card")
