"""The SDK-independent HTTP/JSON contract for ``daimon-harness/0``.

Wire parts intentionally differ from mux content parts: images are always inline.
An event validates its data against its type before entering a durable journal.
Every C3 request carries the nonsecret ``session_id`` query parameter, including
turn actions and cancellation, so an empty sandbox can restore before handling it.
The parameter must match the turn body or events path and the sandbox binding.

This module is public: import it as `mux.drivers.selfhosted.wire`. The host, the
harness and the conformance kit share it; its `__all__` is the protocol surface.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation
from typing import Annotated, Literal, cast, get_args

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    SerializerFunctionWrapHandler,
    ValidationError,
    ValidatorFunctionWrapHandler,
    WrapValidator,
    field_validator,
    model_serializer,
    model_validator,
)

__all__ = [
    "ACTION_NOT_PENDING",
    "BUILTIN_TOOLS",
    "CALL_META",
    "CAPABILITIES",
    "CLEANUP_EXHAUSTED",
    "DAIMON_UNREACHABLE",
    "DATA_MODELS",
    "FILE_PARTS_MAX_BYTES",
    "FILE_PART_MAX_BYTES",
    "HISTORY_UNREADABLE",
    "MODEL_FORBIDDEN",
    "MODEL_INCOMPLETE",
    "MODEL_KEY_REFUSED",
    "MODEL_NO_CREDIT",
    "MODEL_OVERLOADED",
    "MODEL_RATE_LIMITED",
    "OPEN_EVENT_TYPES",
    "OUTPUT_DIRECTORY",
    "OUTPUT_FILES_MAX",
    "OUTPUT_FILE_MAX_BYTES",
    "PROTOCOL",
    "SANDBOX_LOST",
    "THREAD_TOO_LONG",
    "SKILL_MAX_BYTES",
    "TURN_SKILLS_MAX_BYTES",
    "WORKSPACE_MAX_BYTES",
    "WORKSPACE_TOO_LARGE",
    "ActionRequest",
    "AgentMessageData",
    "AgentMessageDeltaData",
    "CallRef",
    "CancelResponse",
    "CheckpointWarningData",
    "CompleteRequest",
    "CompleteResponse",
    "DecimalString",
    "ErrorData",
    "Event",
    "EventData",
    "EventType",
    "EventsResponse",
    "FilePart",
    "HealthResponse",
    "HistoryGapData",
    "HostTool",
    "ImagePart",
    "InlineSkill",
    "InvocationEnvelope",
    "InvocationRequest",
    "Limits",
    "LongContextPrice",
    "MCPServer",
    "MessagePart",
    "ModelEntry",
    "ModelPrice",
    "ModelRequestStartedData",
    "ModelsResponse",
    "OutputContent",
    "OutputDeleted",
    "OutputFile",
    "OutputsResponse",
    "Part",
    "Repository",
    "RequiresActionData",
    "ResponseModel",
    "Skill",
    "StatusRunningData",
    "SteerRequest",
    "SteerResponse",
    "TextPart",
    "ThreadEndedData",
    "ThreadStartedData",
    "ToolResultData",
    "ToolUseData",
    "TurnAccepted",
    "TurnEndedData",
    "TurnError",
    "TurnRequest",
    "TurnSecrets",
    "URLSkill",
    "UsageData",
    "UserInputData",
    "WireModel",
    "Workers",
    "WorkspaceArchive",
    "WorkspaceRestore",
    "WorkspaceRestored",
    "daimon_relayed",
    "output_id",
    "output_route",
    "required_capabilities",
    "skill_sha256",
    "validate_skill_path",
    "wire_id",
]

PROTOCOL = "daimon-harness/0"
# Error kind for a conversation sealed because its tools could not be stopped.
# It is never retryable; the person starts a new conversation.
CLEANUP_EXHAUSTED = "cleanup_exhausted"
# How the harness refuses a conversation whose history it cannot read: its local journal, or its
# saved records. Failing storage gives the same answers. Other refusals of one conversation clear
# by themselves, or with the harness that wrote its newer checkpoint.
HISTORY_UNREADABLE = frozenset({"durability_unavailable", "Session restore unavailable"})
# Error kind for a turn the harness ended because the conversation's working files are gone
# (its volume was lost): the turn cannot continue, and the next message starts fresh.
SANDBOX_LOST = "sandbox_lost"
# Error kinds for a turn whose model request the provider refused: too many requests just now,
# no credit left on the account, a key it does not accept, a key not allowed this request, or
# a service that is down or overloaded.
MODEL_RATE_LIMITED = "model_rate_limited"
MODEL_NO_CREDIT = "model_no_credit"
MODEL_KEY_REFUSED = "model_key_refused"
MODEL_FORBIDDEN = "model_forbidden"
MODEL_OVERLOADED = "model_overloaded"
# Error kind for a turn whose conversation or message is longer than its model can read.
THREAD_TOO_LONG = "thread_too_long"
# Error kind for a turn whose answer the model's output limit cut short: what it wrote stays in
# the conversation, so the next message can carry on from it.
MODEL_INCOMPLETE = "model_incomplete"
# Error kind for a turn that ended because Daimon's own MCP server did not answer.
DAIMON_UNREACHABLE = "daimon_unreachable"
# The pool manager's refusal of a request while every container it may run is mid-reply.
POOL_FULL = "pool_full"
# The query key, `true`, of an events read nobody waits for: the pool manager runs one at a time,
# in a slot no person needs, else refuses it with `POOL_FULL`. A lone harness ignores it.
IF_ROOM = "if_room"
# The capability of answering an events read with `wait_s` at the running turn's next event, or
# after that many seconds. A harness without it ignores the query and answers at once.
EVENTS_WAIT = "events_wait"
EVENTS_WAIT_S = 5
# The driver's code for a decision on an approval the conversation holds no request for (a
# stale or old card): the working files are intact, but nothing waits for that decision.
ACTION_NOT_PENDING = "action_not_pending"


class WireModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ResponseModel(WireModel):
    """Readers tolerate fields added by newer harness versions, and values too where a
    field reads as `unknown_as(...)`."""

    model_config = ConfigDict(extra="ignore")


def unknown_as(fallback: object) -> WrapValidator:
    """A value this reader cannot validate, such as one a newer harness added, reads as
    `fallback`: a harness image deploys apart from Daimon, and one event that fails to
    read would fail every later read of its session."""

    def read(value: object, handler: ValidatorFunctionWrapHandler) -> object:
        try:
            return handler(value)
        except ValidationError:
            return handler(fallback)

    return WrapValidator(read)


class TextPart(WireModel):
    type: Literal["text"] = "text"
    text: str


class ImagePart(WireModel):
    type: Literal["image"] = "image"
    media_type: str
    data_b64: str


# Largest base64 text for the decoded limits below.
FILE_PART_MAX_BYTES = 32 * 1024 * 1024
FILE_PARTS_MAX_BYTES = 64 * 1024 * 1024


def base64_length(decoded_bytes: int) -> int:
    return (decoded_bytes + 2) // 3 * 4


class FilePart(WireModel):
    """A document or media file; the harness saves it for the agent.

    The base64 text is checked when it is decoded, not here: a journaled request
    may carry a digest in its place.
    """

    type: Literal["file"] = "file"
    media_type: str
    filename: str = Field(pattern=r"^[A-Za-z0-9_ -][A-Za-z0-9._ -]{0,127}$")
    data_b64: str = Field(max_length=base64_length(FILE_PART_MAX_BYTES))
    # A video, saved like any file and also shown to the model with this message (`video`
    # capability); it travels once. Left out while unset, so other parts keep their bytes.
    watch: bool = Field(default=False, exclude_if=lambda v: not v)

    def decoded(self) -> bytes:
        try:
            data = base64.b64decode(self.data_b64, validate=True)
        except (ValueError, binascii.Error):
            raise ValueError("file part requires valid base64") from None
        if len(data) > FILE_PART_MAX_BYTES:
            raise ValueError("file part exceeds 32 MiB decoded bytes")
        return data


Part = Annotated[TextPart | ImagePart | FilePart, Field(discriminator="type")]
# What an agent message can hold: files only travel toward the agent.
MessagePart = Annotated[TextPart | ImagePart, Field(discriminator="type")]


def validate_file_parts(parts: Sequence[TextPart | ImagePart | FilePart]) -> None:
    total = sum(len(part.data_b64) for part in parts if isinstance(part, FilePart))
    if total > base64_length(FILE_PARTS_MAX_BYTES):
        raise ValueError("file parts exceed 64 MiB decoded bytes")


class MCPServer(WireModel):
    name: str
    url: str
    headers_env: dict[str, str] = Field(default_factory=dict)


def daimon_relayed(server: MCPServer, servers: Sequence[MCPServer]) -> bool:
    """Whether `server` is a connector Daimon relays: its address is the turn's own Daimon
    server's, then `/connectors/` and its name. Only such a server may carry that one's
    credential, which it then sends to the same place."""
    return re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", server.name) is not None and any(
        own.name == "daimon-mcp" and server.url == f"{own.url.rstrip('/')}/connectors/{server.name}"
        for own in servers
    )


# Decoded bytes: one skill, and all of a reply's skills. Every size check counts the same unit.
SKILL_MAX_BYTES = 28 * 1024 * 1024
TURN_SKILLS_MAX_BYTES = 56 * 1024 * 1024


def skill_sha256(name: str, files: Mapping[str, bytes]) -> str:
    """Hash UTF-8 compact sorted JSON {name, files: {path: canonical base64}}."""
    canonical = json.dumps(
        {
            "name": name,
            "files": {path: base64.b64encode(data).decode("ascii") for path, data in files.items()},
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def validate_skill_path(path: str) -> None:
    if (
        not path
        or "\\" in path
        or "\x00" in path
        or any(part in ("", ".", "..") for part in path.split("/"))
    ):
        raise ValueError("skill files require canonical relative POSIX paths")


class InlineSkill(WireModel):
    name: str
    files: dict[str, str]
    binary_files: dict[str, str] = Field(default_factory=dict)
    sha256: str = ""

    def decoded_files(self) -> dict[str, bytes]:
        if self.files.keys() & self.binary_files.keys():
            raise ValueError("skill path occurs in both text and binary files")
        decoded = {path: text.encode("utf-8") for path, text in self.files.items()}
        for path, data in self.binary_files.items():
            if len(data) > ((SKILL_MAX_BYTES + 2) // 3) * 4:
                raise ValueError(f"skill exceeds {SKILL_MAX_BYTES // 2**20} MiB decoded bytes")
            try:
                decoded[path] = base64.b64decode(data, validate=True)
            except (ValueError, binascii.Error):
                raise ValueError("skill binary file requires valid base64") from None
        if sum(map(len, decoded.values())) > SKILL_MAX_BYTES:
            raise ValueError(f"skill exceeds {SKILL_MAX_BYTES // 2**20} MiB decoded bytes")
        for path in decoded:
            validate_skill_path(path)
            parts = path.split("/")
            if any("/".join(parts[:i]) in decoded for i in range(1, len(parts))):
                raise ValueError("skill path is both a file and a directory")
        return decoded

    @model_validator(mode="after")
    def validate_bundle(self) -> InlineSkill:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,200}", self.name):
            raise ValueError("invalid skill name")
        digest = skill_sha256(self.name, self.decoded_files())
        if "sha256" in self.model_fields_set and self.sha256 != digest:
            raise ValueError("skill sha256 does not match content")
        self.sha256 = digest
        return self


class URLSkill(WireModel):
    name: str
    url: str


Skill = InlineSkill | URLSkill


def check_decimal(value: str) -> str:
    try:
        amount = Decimal(value)
    except InvalidOperation:
        raise ValueError("expected a decimal string") from None
    if value != value.strip() or not amount.is_finite() or amount < 0:
        raise ValueError("expected a finite decimal string of at least zero")
    return value


# USD amounts travel as decimal strings, never floats.
DecimalString = Annotated[str, AfterValidator(check_decimal)]


def not_set(value: object) -> bool:
    return value is None


class Limits(WireModel):
    max_tool_calls: int = Field(ge=0)
    deadline_s: float = Field(gt=0, allow_inf_nan=False)
    # Left out while unset, so request bytes stay as an older harness reads them.
    max_cost_usd: DecimalString | None = Field(default=None, exclude_if=not_set)
    # The longest one command may run; unset is 300 seconds. Never past the deadline.
    command_s: float | None = Field(default=None, gt=0, allow_inf_nan=False, exclude_if=not_set)


# Names a host tool may not take: the harness's own tools.
BUILTIN_TOOLS = frozenset({"bash", "read", "write", "edit", "glob", "grep", "delegate"})
REPOSITORY_URL = re.compile(r"https://[A-Za-z0-9.-]+(?::[0-9]{1,5})?(?:/[A-Za-z0-9._-]+){2,}")
REPOSITORIES_MAX = 10
KEYS_FILE_MAX_BYTES = 64 * 1024


class Repository(WireModel):
    """A git checkout the harness clones into the agent's home when it is absent."""

    url: str  # https only: host[:port]/owner/name[.git]
    path: str  # relative to the tools' home
    ref: str | None = Field(
        default=None, pattern=r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,254}$", exclude_if=not_set
    )

    @field_validator("url")
    @classmethod
    def validate_url(cls, url: str) -> str:
        if not REPOSITORY_URL.fullmatch(url) or any(
            part in (".", "..") for part in url.split("/")[3:]
        ):
            raise ValueError("repository url must be https://host/owner/name")
        return url

    @field_validator("path")
    @classmethod
    def validate_path(cls, path: str) -> str:
        try:
            validate_skill_path(path)
        except ValueError:
            raise ValueError("repository path must be canonical, relative and POSIX") from None
        return path

    @field_validator("ref")
    @classmethod
    def validate_ref(cls, ref: str | None) -> str | None:
        if ref is not None and ".." in ref:
            raise ValueError("invalid repository ref")
        return ref


class TurnSecrets(WireModel):
    """Per-turn secret values; they are neither journaled nor compared on replay."""

    keys_file: str | None = Field(default=None, repr=False)  # dotenv text
    repository_tokens: dict[str, str] = Field(default_factory=dict[str, str], repr=False)

    @field_validator("keys_file")
    @classmethod
    def validate_keys_file(cls, text: str | None) -> str | None:
        if text is not None and len(text.encode("utf-8")) > KEYS_FILE_MAX_BYTES:
            raise ValueError("keys file exceeds 64 KiB")
        return text


class Workers(WireModel):
    """Parallel sub-agents on the turn's model, deadline, tool-call budget and cost."""

    max_parallel: int = Field(ge=1, le=8)


class HostTool(WireModel):
    """A function the host runs: the harness pauses on each call for the host's result."""

    name: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$")
    description: str = ""
    input_schema: dict[str, JsonValue] = Field(default_factory=dict[str, JsonValue])


class HostRule(WireModel):
    """Who may run the model behind a gateway: the request goes to these hosts or fails."""

    only: list[Annotated[str, Field(pattern=r"^[A-Za-z0-9._-]{1,100}$")]] = Field(min_length=1)
    no_retention: bool = False  # only where the gateway says the host keeps no data
    # What these hosts take, where that is less than the model's listing says.
    context_window: int | None = Field(default=None, gt=0)
    max_output_tokens: int | None = Field(default=None, gt=0)


class TurnRequest(WireModel):
    session_id: str
    turn_id: str
    idempotency_key: str
    model: str
    instructions: str
    input: list[Part]
    mcp_servers: list[MCPServer]
    skills: list[Skill]
    limits: Limits
    tool_policy: dict[str, Literal["auto", "ask", "deny"]] = Field(default_factory=dict)
    # Left out while empty, so a harness predating host tools reads every other turn.
    host_tools: list[HostTool] = Field(default_factory=list[HostTool], exclude_if=lambda v: not v)
    # Everything below is left out at its default, and each needs a harness capability
    # (`required_capabilities`).
    effort: Literal["low", "medium", "high"] | None = Field(default=None, exclude_if=not_set)
    repositories: list[Repository] = Field(
        default_factory=list[Repository], max_length=REPOSITORIES_MAX, exclude_if=lambda v: not v
    )
    secrets: TurnSecrets | None = Field(default=None, repr=False, exclude_if=not_set)
    web_search: bool = Field(default=False, exclude_if=lambda v: not v)
    workers: Workers | None = Field(default=None, exclude_if=not_set)
    open_events: bool = Field(default=False, exclude_if=lambda v: not v)
    hosts: HostRule | None = Field(default=None, exclude_if=not_set)

    @field_validator("tool_policy")
    @classmethod
    def validate_tool_policy(
        cls, policy: dict[str, Literal["auto", "ask", "deny"]]
    ) -> dict[str, Literal["auto", "ask", "deny"]]:
        """Exact tools override server/*; unspecified tools default to auto."""
        for name in policy:
            if name not in BUILTIN_TOOLS and not re.fullmatch(
                r"[A-Za-z0-9_.-]+/(?:[A-Za-z0-9_.-]+|\*)", name
            ):
                raise ValueError("tool policy keys must be built-ins, server/tool, or server/*")
        return policy

    @model_validator(mode="after")
    def validate_skills(self) -> TurnRequest:
        if len({skill.name for skill in self.skills}) != len(self.skills):
            raise ValueError("duplicate skill names")
        size = sum(
            sum(map(len, skill.decoded_files().values()))
            for skill in self.skills
            if isinstance(skill, InlineSkill)
        )
        if size > TURN_SKILLS_MAX_BYTES:
            raise ValueError(
                f"turn skills exceed {TURN_SKILLS_MAX_BYTES // 2**20} MiB decoded bytes"
            )
        return self

    @model_validator(mode="after")
    def validate_host_tools(self) -> TurnRequest:
        names = [tool.name for tool in self.host_tools]
        if len(set(names)) != len(names) or BUILTIN_TOOLS & set(names):
            raise ValueError("host tool names must be unique and not built-ins")
        return self

    @model_validator(mode="after")
    def validate_input_and_repositories(self) -> TurnRequest:
        validate_file_parts(self.input)
        urls = [repository.url for repository in self.repositories]
        if len({repository.path for repository in self.repositories}) != len(urls):
            raise ValueError("duplicate repository paths")
        tokens = self.secrets.repository_tokens if self.secrets else {}
        if not tokens.keys() <= set(urls):
            raise ValueError("repository token for a url that is not listed")
        return self


class SteerRequest(WireModel):
    """Extra input for a running turn; `input_id` makes a retry idempotent."""

    input_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,128}$")
    input: list[Part] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_files(self) -> SteerRequest:
        validate_file_parts(self.input)
        return self


class SteerResponse(ResponseModel):
    input_id: str
    state: Literal["queued", "delivered", "undelivered"]


class ActionRequest(WireModel):
    action_id: str
    decision: Literal["allow", "deny", "result"]
    result: JsonValue = None
    #: Why a denied call did not run, in the words the model reads as its result.
    message: str | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def validate_decision(self) -> ActionRequest:
        has_result = "result" in self.model_fields_set
        if (self.decision == "result") != has_result:
            raise ValueError("result must be present exactly when decision is result")
        if self.message is not None and self.decision != "deny":
            raise ValueError("message goes with a deny decision only")
        return self

    def decides_as(self, other: ActionRequest) -> bool:
        """The same decision, whatever words a denial carries."""
        return (self.decision, self.result) == (other.decision, other.result)

    @model_serializer(mode="wrap")
    def serialize_decision(self, handler: SerializerFunctionWrapHandler) -> dict[str, JsonValue]:
        data = cast(dict[str, JsonValue], handler(self))
        if self.decision != "result":
            data.pop("result", None)
        if self.message is None:  # a harness without `deny_message` refuses the field
            data.pop("message", None)
        return data


class CancelResponse(ResponseModel):
    cancelled: bool


# What a harness can list in `HealthResponse.capabilities`. A harness lists one only
# once it works for the loop it runs; a reader ignores names it does not know.
CAPABILITIES = (
    "command_limit",
    "complete",
    "cost_limit",
    "deny_message",
    "effort",
    "file_parts",
    "hosts",
    "keys_file",
    "open_events",
    "providers",
    "repositories",
    "search_tools",
    "steer",
    "video",
    "web_search",
    "workers",
    "workspace",
)


class HealthResponse(ResponseModel):
    ok: Literal[True] = True
    protocol: Literal["daimon-harness/0"] = PROTOCOL
    version: str
    capabilities: list[str] = Field(default_factory=list[str])  # sorted


class StatusRunningData(ResponseModel):
    pass


class AgentMessageDeltaData(ResponseModel):
    message_id: str
    text: str


class AgentMessageData(ResponseModel):
    message_id: str
    parts: list[MessagePart]


#: The `_meta` entry of each MCP `tools/call` a harness sends: the call it is (`CallRef`).
CALL_META = "daimon/call"


class CallRef(WireModel):
    """The turn's call an MCP request is made for, as its `tool_use` event names it: the
    harness's own `call_id`, unique within the turn, and the worker's `thread_id` (None for
    the main thread). The harness sets it; nothing the model sends does."""

    call_id: str = Field(min_length=1)
    thread_id: str | None = None


def wire_id(value: str) -> str:
    """A harness call or thread id with `%` and `/` escaped: `thread/call` names one call."""
    return value.replace("%", "%25").replace("/", "%2F")


class ToolUseData(ResponseModel):
    call_id: str
    name: str
    input: JsonValue
    executor: Annotated[Literal["agent", "mcp", "host"], unknown_as("agent")]


class ToolResultData(ResponseModel):
    call_id: str
    output: JsonValue
    is_error: bool


class RequiresActionData(ResponseModel):
    action_id: str
    #: `function_result`: a host tool's call, answered only by a `result` decision.
    kind: Annotated[
        Literal["tool_confirmation", "function_result"], unknown_as("tool_confirmation")
    ] = "tool_confirmation"
    call_id: str
    name: str
    input: JsonValue


class ModelRequestStartedData(ResponseModel):
    request_id: str
    model: str


class UsageData(ResponseModel):
    """`model` is the id as requested. The fields after `reasoning_tokens` are
    left out by harnesses that do not report them."""

    request_id: str
    model: str
    input_tokens: int = Field(ge=0)
    cached_input_tokens: int = Field(ge=0)
    output_tokens: int = Field(ge=0)
    reasoning_tokens: int = Field(ge=0)
    cache_write_tokens: int | None = Field(default=None, ge=0)  # subset of input; None: unknown
    web_searches: int = Field(default=0, ge=0)
    cost_usd: DecimalString | None = None  # as the provider reported it; "0" when free
    upstream_provider: str | None = None  # who served the request, not the registry id
    generation_id: str | None = None
    #: The harness's estimate of a request the gateway never reported: no `cost_usd`.
    estimated: bool = False


class TurnError(ResponseModel):
    kind: str
    message: str


TurnOutcome = Literal["completed", "interrupted", "errored"]


class TurnEndedData(ResponseModel):
    outcome: TurnOutcome
    error: TurnError | None = None
    reason: str | None = None  # deadline, budget, cancelled or restart
    undelivered_inputs: list[str] = Field(default_factory=list[str])

    @model_validator(mode="before")
    @classmethod
    def read_new_outcome(cls, data: object) -> object:
        """An outcome a newer harness adds reads as errored, with that outcome as its kind."""
        if not isinstance(data, dict):
            return data
        fields = cast(dict[str, object], data)
        outcome = fields.get("outcome")
        if isinstance(outcome, str) and outcome not in get_args(TurnOutcome):
            error = fields.get("error") or {"kind": outcome, "message": outcome}
            return {**fields, "outcome": "errored", "error": error}
        return fields

    @model_validator(mode="after")
    def require_error(self) -> TurnEndedData:
        if self.outcome == "errored" and self.error is None:
            raise ValueError("errored turn requires error details")
        return self


class ErrorData(TurnError):
    retryable: bool
    request_id: str | None = None


class CheckpointWarningData(ResponseModel):
    message: str


class HistoryGapData(ResponseModel):
    """Recovery boundary; after_seq fences restore, replay_after_seq selects replay.

    Both travel alongside session_id in the query; replay_after_seq is optional
    on event reads and never lowers the restore fence.
    """

    from_seq: int = Field(ge=0)
    to_seq: int = Field(ge=0)
    reason: str  # sandbox_restored


class UserInputData(ResponseModel):
    """The loop took a steer input (`SteerRequest.input_id`) into the conversation."""

    input_id: str


class ThreadStartedData(ResponseModel):
    thread_id: str
    parent_thread_id: str | None = None  # None: the main thread
    title: str


class ThreadEndedData(ResponseModel):
    thread_id: str
    outcome: Annotated[TurnOutcome, unknown_as("errored")]


# Event types an older reader cannot validate: sent only to a turn that asked for
# them with `open_events`.
OPEN_EVENT_TYPES = frozenset({"user_input", "thread_started", "thread_ended"})

EventType = Literal[
    "history_gap",
    "checkpoint_warning",
    "status_running",
    "model_request_started",
    "agent_message_delta",
    "agent_message",
    "tool_use",
    "tool_result",
    "requires_action",
    "usage",
    "turn_ended",
    "error",
    "user_input",
    "thread_started",
    "thread_ended",
]
EventData = (
    CheckpointWarningData
    | HistoryGapData
    | StatusRunningData
    | AgentMessageDeltaData
    | AgentMessageData
    | ToolUseData
    | ToolResultData
    | RequiresActionData
    | ModelRequestStartedData
    | UsageData
    | TurnEndedData
    | ErrorData
    | UserInputData
    | ThreadStartedData
    | ThreadEndedData
)
DATA_MODELS: dict[str, type[WireModel]] = {
    "history_gap": HistoryGapData,
    "checkpoint_warning": CheckpointWarningData,
    "status_running": StatusRunningData,
    "agent_message_delta": AgentMessageDeltaData,
    "agent_message": AgentMessageData,
    "tool_use": ToolUseData,
    "tool_result": ToolResultData,
    "requires_action": RequiresActionData,
    "model_request_started": ModelRequestStartedData,
    "usage": UsageData,
    "turn_ended": TurnEndedData,
    "error": ErrorData,
    "user_input": UserInputData,
    "thread_started": ThreadStartedData,
    "thread_ended": ThreadEndedData,
}


class Event(ResponseModel):
    """`type` reads as any string: a newer harness may send types this reader does
    not know. Known types still validate their data."""

    seq: int = Field(ge=0)
    session_id: str
    turn_id: str
    at: AwareDatetime
    type: str
    data: dict[str, JsonValue]
    thread_id: str | None = Field(default=None, exclude_if=not_set)  # set on a worker's events

    @model_validator(mode="after")
    def validate_data(self) -> Event:
        if model := DATA_MODELS.get(self.type):
            model.model_validate(self.data)
        return self

    def typed_data(self) -> WireModel:
        return DATA_MODELS[self.type].model_validate(self.data)


class EventsResponse(ResponseModel):
    events: list[Event]
    complete: bool


def check_multiplier(value: str) -> str:
    if check_decimal(value) and Decimal(value) < 1:
        raise ValueError("expected a decimal string of at least one")
    return value


class LongContextPrice(ResponseModel):
    """A size tier: input above `above_input_tokens` costs the base rate times these."""

    above_input_tokens: int = Field(gt=0)
    input_multiplier: Annotated[str, AfterValidator(check_multiplier)]
    output_multiplier: Annotated[str, AfterValidator(check_multiplier)]


class ModelPrice(ResponseModel):
    """USD decimal strings: per 1M tokens, per search or per request."""

    input: DecimalString | None = None
    output: DecimalString | None = None
    cache_read: DecimalString | None = None
    cache_write: DecimalString | None = None
    web_search: DecimalString | None = None
    request: DecimalString | None = None
    long_context: LongContextPrice | None = None
    source: Literal["reported", "table", "free"]
    as_of: AwareDatetime  # fetch time when discovered, the table's date when listed


class ModelHost(ResponseModel):
    """One company that runs a gateway's model. The multipliers are its dearest rate over the
    model's listed one, at least one."""

    slug: str
    name: str
    no_retention: bool = False  # the gateway says this host keeps no data of this model
    input_multiplier: Annotated[str, AfterValidator(check_multiplier)] = "1"
    output_multiplier: Annotated[str, AfterValidator(check_multiplier)] = "1"
    context_window: int | None = None
    max_output_tokens: int | None = None


class ModelEntry(ResponseModel):
    id: str  # qualified: <provider id>/<upstream model id>
    provider: str
    name: str
    context_window: int | None = None
    max_output_tokens: int | None = None
    input: list[str] = ["text"]  # text, image, file, audio, video; open set
    supports: list[str] = []  # tools, effort, web_search, ...; open set
    # None when unknown or dynamic, or unreadable: that model alone is not offered.
    price: Annotated[ModelPrice | None, unknown_as(None)] = None
    # Who runs it, where the harness can hold a request to chosen hosts; None where it cannot.
    hosts: Annotated[list[ModelHost] | None, unknown_as(None)] = None


class ModelsResponse(ResponseModel):
    models: list[ModelEntry]
    fetched_at: AwareDatetime
    stale: bool  # the last refresh failed and this is the cache
    # Who runs some models is still being read: their `hosts` are None for now, not for good.
    hosts_pending: bool = False


class CompleteRequest(WireModel):
    """One tool-less, metered model request outside any turn."""

    request_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,128}$")  # idempotency key
    model: str
    system: str = ""
    prompt: str
    max_tokens: int = Field(gt=0, le=32768)
    effort: Literal["none", "low", "medium", "high"] = "none"
    hosts: HostRule | None = Field(default=None, exclude_if=not_set)


class CompleteResponse(ResponseModel):
    request_id: str
    state: Annotated[Literal["completed", "running", "lost"], unknown_as("running")]
    text: str = ""
    refused: bool = False  # content filter or a refusal item
    usage: UsageData | None = None  # exactly one per request id; None when lost


def required_capabilities(request: TurnRequest | SteerRequest | CompleteRequest) -> frozenset[str]:
    """The capabilities a harness must list to accept this request.

    The driver refuses before sending and the harness answers 422, both by this
    function, so the two sides cannot disagree about what a request needs.
    """
    needed: set[str] = set()
    match request:
        case SteerRequest():
            needed.update(("open_events", "steer"))
        case CompleteRequest():
            needed.add("complete")
            if request.effort != "none":
                needed.add("effort")
        case TurnRequest():
            if request.effort is not None:
                needed.add("effort")
            if request.repositories or (request.secrets and request.secrets.repository_tokens):
                needed.add("repositories")
            if request.secrets and request.secrets.keys_file is not None:
                needed.add("keys_file")
            if request.web_search:
                needed.add("web_search")
            if request.workers is not None or "delegate" in request.tool_policy:
                needed.add("workers")
            if request.open_events:
                needed.add("open_events")
            if request.limits.max_cost_usd is not None:
                needed.add("cost_limit")
            if request.limits.command_s is not None:
                needed.add("command_limit")
            if {"glob", "grep"} & request.tool_policy.keys():
                needed.add("search_tools")
    if not isinstance(request, CompleteRequest) and any(
        isinstance(part, FilePart) for part in request.input
    ):
        needed.add("file_parts")
        if any(isinstance(part, FilePart) and part.watch for part in request.input):
            needed.add("video")
    if not isinstance(request, SteerRequest):
        if "/" in request.model:
            needed.add("providers")
        if request.hosts is not None:
            needed.add("hosts")
    return frozenset(needed)


class InvocationRequest(WireModel):
    method: Literal["GET", "POST"]
    path: str
    query: dict[str, JsonValue] = Field(default_factory=dict)
    body: dict[str, JsonValue] | None = None


class InvocationEnvelope(WireModel):
    c3: InvocationRequest


class TurnAccepted(ResponseModel):
    accepted: Literal[True] = True
    turn_id: str


# Files the agent saves under `$HOME/outputs` are listed, read and deleted by id.
OUTPUT_DIRECTORY = "outputs"
OUTPUT_FILE_MAX_BYTES = 32 * 1024 * 1024
OUTPUT_FILES_MAX = 500


def output_id(path: str, version: str) -> str:
    """Encode a relative output path and its version as one URL path segment."""
    raw = json.dumps([path, version], separators=(",", ":"), ensure_ascii=False)
    return base64.urlsafe_b64encode(raw.encode("utf-8")).decode("ascii").rstrip("=")


def output_route(identifier: str) -> tuple[str, str]:
    """Decode an output id; reject non-canonical ids and unsafe paths."""
    try:
        padded = identifier + "=" * (-len(identifier) % 4)
        decoded = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
    except (ValueError, UnicodeError, binascii.Error):
        raise ValueError("invalid output id") from None
    if (
        not isinstance(decoded, list)
        or len(cast(list[object], decoded)) != 2
        or not all(isinstance(item, str) for item in cast(list[object], decoded))
    ):
        raise ValueError("invalid output id")
    path, version = cast(list[str], decoded)
    validate_skill_path(path)
    if output_id(path, version) != identifier:
        raise ValueError("invalid output id")
    return path, version


class OutputFile(ResponseModel):
    id: str
    path: str
    size_bytes: int = Field(ge=0)
    modified_at: AwareDatetime


class OutputsResponse(ResponseModel):
    outputs: list[OutputFile]
    truncated: bool = False


class OutputContent(ResponseModel):
    id: str
    size_bytes: int = Field(ge=0)
    content_b64: str


class OutputDeleted(ResponseModel):
    deleted: Literal[True] = True
    id: str


# A session's working files (`workspace`): a gzipped tar of its work directory, read before
# its conversation moves to a new session and written into that one before its first turn.
WORKSPACE_MAX_BYTES = 20 * 1024 * 1024  # compressed, as a Claude conversation's own carry
WORKSPACE_TOO_LARGE = "workspace_too_large"  # the 413 detail over that size or the disk limit


class WorkspaceArchive(ResponseModel):
    """`left_out` names at most 100 of the `left_out_count` files that were not archived."""

    content_b64: str
    sha256: str
    left_out: list[str] = Field(default_factory=list[str])
    left_out_count: int = Field(default=0, ge=0)


class WorkspaceRestore(WireModel):
    content_b64: str = Field(max_length=-(-WORKSPACE_MAX_BYTES // 3) * 4)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class WorkspaceRestored(ResponseModel):
    restored: Literal[True] = True
