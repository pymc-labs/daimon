"""A refusal with its stable code and the stage it happens at (CONTRACT section 4)."""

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
    "other_workspace",
    "already_used",
    "erasure_body_differs",
    "erasure_malformed",
    "question_malformed",
    # stage `document`: the call, its signed document, and whether the tool may run it
    "bad_call",
    "no_document",
    "document_not_string",
    "document_not_signed",
    "unknown_version",
    "document_unreadable",
    "other_server",
    "place_unreadable",
    "unknown_tool",
    "wrong_operation",
    "needs_step",
    "not_for_steps",
    # stage `approval`: a write without an approval for exactly this call
    "needs_a_card",
    "different_call",
    "other_file",
    "grant_ended",
]
"""Why a request is refused. A code never changes meaning: key your own answers by it."""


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
        case "other_workspace":
            return "door", "the token was made for another workspace"
        case "already_used":
            return "door", "the token was already used"
        case "erasure_body_differs":
            return "door", "the erasure body is not the one that was signed"
        case "erasure_malformed":
            return "door", "the erasure request is not well formed"
        case "question_malformed":
            return "door", "the question about a step's outcome is not well formed"
        case "bad_call":
            return "document", "the call is not a tool name with an arguments object"
        case "no_document":
            return "document", "the token signs no audience document, and a tool call needs one"
        case "document_not_string":
            return "document", "the audience document must be one string"
        case "document_not_signed":
            return "document", "the audience document is not the one that was signed"
        case "unknown_version":
            return "document", "the audience document is of a version this server does not read"
        case "document_unreadable":
            return "document", "the audience document does not fit its version"
        case "other_server":
            return "document", "the audience document was made for another server"
        case "place_unreadable":
            return "document", "Daimon could not read where this answer goes"
        case "unknown_tool":
            return "document", "this server has no tool of that name"
        case "wrong_operation":
            return "document", "the call was approved as a change, and the tool only reads"
        case "needs_step":
            return "document", "this tool is only for a contained workflow step"
        case "not_for_steps":
            return "document", "no contained workflow step may call this tool"
        case "needs_a_card":
            return "approval", "nobody approved this change: it needs a card"
        case "different_call":
            return "approval", "the approval that came with this was given for a different call"
        case "other_file":
            return "approval", "the permission was given for another file"
        case "grant_ended":
            return "approval", "the permission to edit this file is over, or lasts too long"
        case _:
            assert_never(code)


class Refused(Exception):
    """The request is refused. `code` says why and never changes; `stage` says where, and so how
    to answer (`door`: HTTP 401; `document` and `approval`: an error result, the tool does not
    run and nothing changes). `retryable` is true only when the same call may work later (an
    unreadable place Daimon may read next time). `reason` is a sentence for the log; a server
    may pass it on."""

    def __init__(self, code: Code, detail: str | None = None, *, retryable: bool = False) -> None:
        stage, said = _said(code)
        self.code: Code = code
        self.stage: Stage = stage
        self.retryable = retryable
        self.reason: str = detail or said
        super().__init__(self.reason)
