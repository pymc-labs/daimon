"""Signed caller identity for remote MCP servers that opt in.

An opted-in server is attached to an agent at Daimon's relay URL
(`<app root>/mcp-identity/<name>`). Each session reaches it with a credential of
its own, from a vault only that session mounts, whose signed `RELAY_CLAIM`
names the session's `thread_sessions` row (none for a routine or any other
session no person's turn is bound to); a watch's poll mints one naming its watch.
The relay verifies it, then forwards each request to the server with a compact
EdDSA JWS naming the agent, the workspace and, when that very session is running
a person's turn, who asked and where.
The server can then apply that person's own permissions.

The Ed25519 key lives only in the process serving the relay: the model runtime
and its sandbox see the relay URL and Daimon's own per-turn credential, never
the key or a token signed with it. Everything here is pure except the clock a
caller passes in.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import re
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Final, Literal, cast, get_args

import jwt as pyjwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon.core.door_operation import is_read_operation
from daimon.core.erasure_wire import erasure_body
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_server_url import ascii_mcp_url, canonical_mcp_url, same_ascii_mcp_url
from daimon.core.stores.domain import ContinuationReason, TurnOriginRow
from daimon.core.token_exchange import SUBJECT_TOKEN_TTL
from daimon.core.turn_origin import origin_place
from daimon_door import (
    CardWrite,
    Document,
    FileGrantWrite,
    GateOff,
    LiveCaller,
    PersonalCaller,
    Placed,
    UnattendedCaller,
    digest,
    document_text,
    key_id,
    may_run_under_sitting,
    strict_json,
)

if TYPE_CHECKING:
    from daimon.core.config import DoorServer, McpIdentitySettings, Settings
    from daimon.core.fire.subject import RoutineFacts
    from daimon.core.signed_room import SignedRoom
    from daimon.core.stores.domain import WatchRow
    from daimon.core.stores.erasure_work import ErasureWorkRow

type SessionKind = Literal["private", "room"]

SESSION_KIND_CLAIM: Final = "session_kind"
RECEIVER_SESSION_CLAIM: Final = "daimon_session_receiver"
PRIVATE_DRAFT: Final = "google_mail_draft"


def session_kind_for_thread(thread_id: str) -> SessionKind:
    return "private" if thread_id.startswith("dm:") else "room"


def parse_session_kind(value: object) -> SessionKind | None:
    if value == "private":
        return "private"
    if value == "room":
        return "room"
    return None


#: Relay path under the app root; the server's configured name follows it.
RELAY_PATH: Final = "/mcp-identity"
#: Signed chat-credential claim binding a relay credential to one session.
RELAY_CLAIM: Final = "daimon_relay"
DOOR_CLAIM: Final = "daimon_door"
#: The longest `routine` claim a server accepts.
ROUTINE_CLAIM_MAX: Final = 80
#: Why a call runs without a fresh message, as the `wake` claim says: `turn`, a person's
#: turn still running, or the reason a queued continuation woke (`ContinuationReason`).
WakeReason = Literal["turn"] | ContinuationReason
WAKE_REASONS: Final[frozenset[str]] = frozenset({"turn", *get_args(ContinuationReason)})
#: Servers accept at most 300 s between iat and exp; 120 s leaves room for skew.
TOKEN_TTL: Final = timedelta(seconds=120)
_SEED_BYTES: Final = 32

SigningKey = Ed25519PrivateKey


class SigningKeyError(ValueError):
    """The configured key is not an Ed25519 PEM or a 32-byte base64url seed."""


def load_signing_key(value: str) -> Ed25519PrivateKey:
    """Read an unencrypted Ed25519 PKCS#8 PEM or a raw base64url seed.

    Error messages never quote the value: it is a secret.
    """
    text = value.strip()
    if text.startswith("-----BEGIN"):
        try:
            key = serialization.load_pem_private_key(text.encode(), password=None)
        except (ValueError, TypeError) as err:
            raise SigningKeyError("signing key PEM could not be read") from err
        if not isinstance(key, Ed25519PrivateKey):
            raise SigningKeyError("signing key PEM is not an Ed25519 key")
        return key
    try:
        seed = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    except (binascii.Error, ValueError) as err:
        raise SigningKeyError("signing key is neither a PEM nor a base64url seed") from err
    if len(seed) != _SEED_BYTES:
        raise SigningKeyError("signing key seed must decode to 32 bytes")
    return Ed25519PrivateKey.from_private_bytes(seed)


def generate_signing_key() -> Ed25519PrivateKey:
    return Ed25519PrivateKey.generate()


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def encode_seed(key: Ed25519PrivateKey) -> str:
    """The key as the base64url seed `load_signing_key` reads back."""
    return _b64url(
        key.private_bytes(
            serialization.Encoding.Raw,
            serialization.PrivateFormat.Raw,
            serialization.NoEncryption(),
        )
    )


def public_jwk(key: Ed25519PrivateKey) -> dict[str, str]:
    """The public half as an RFC 8037 JWK, for registering with a server."""
    raw = key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    return {"kty": "OKP", "crv": "Ed25519", "x": _b64url(raw)}


def public_pem(key: Ed25519PrivateKey) -> str:
    return (
        key.public_key()
        .public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
        .decode()
    )


def relay_base(public_url: str) -> str:
    """`<app root>/mcp-identity/` for the MCP endpoint URL `public_url` (`…/mcp`)."""
    root = public_url.rstrip("/").removesuffix("/mcp").rstrip("/")
    return canonical_mcp_url(root + RELAY_PATH) + "/"


def relay_url(public_url: str, name: str) -> str:
    return relay_base(public_url) + name


_RELAY_NAME: Final = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")


def parse_session_receiver(value: object) -> str | None:
    return value if isinstance(value, str) and _RELAY_NAME.fullmatch(value) else None


def relay_server_name(url: str, public_url: str) -> str | None:
    """The server name when `url` is exactly `relay_url(public_url, name)` (this host, one
    path segment, no dot segments or query), else None."""
    name = ascii_mcp_url(url).rpartition("/")[2]
    if _RELAY_NAME.fullmatch(name) and same_ascii_mcp_url(url, relay_url(public_url, name)):
        return name
    return None


def identity_relay_urls(server_urls: Iterable[str], *, public_url: str) -> tuple[str, ...]:
    """The attached URLs that are this deployment's relay, which need its credential.

    Kept exactly as attached: the managed runtime matches a credential to a server
    by its URL string, so a canonical form could miss. One per canonical URL, as a
    vault holds one credential per server.
    """
    base = relay_base(public_url)
    by_server: dict[str, str] = {}
    for url in sorted(server_urls):
        if (canonical := canonical_mcp_url(url)).startswith(base):
            by_server.setdefault(canonical, url)
    return tuple(sorted(by_server.values()))


@dataclass(frozen=True)
class RelayBinding:
    """What a session's relay credential signs: the agent's name and, for a
    session that serves a person's turns, its `thread_sessions` row id."""

    agent_name: str
    session_key: uuid.UUID | None = None
    #: The routine a scheduled run belongs to; with `session_key` only for a routine
    #: posting to its owner's DM, with every `dm_channel` field below.
    routine_id: uuid.UUID | None = None
    #: The routine's or watch's owner at minting; the relay stamps the run only
    #: while the row still names this user, so a later ownership change credits nobody.
    owner: str | None = None
    #: The watch a poll reads for; at most one of `session_key`, `routine_id` and this.
    watch_id: uuid.UUID | None = None
    #: The session's execution grant (`chat_session_id`), only with `session_key`. The
    #: turn holding it (`bind_origin_session`) is the one making the call, so the relay
    #: names that turn even beside a queued one or after the session row was replaced.
    grant: str | None = None
    #: The agent-chat session (its Managed Agents id) this credential is mounted in; set
    #: alone. The relay names a person only while that session's driver is one signed in
    #: to the hub (`daimon.core.agent_chat_requester`).
    agent_chat: str | None = None
    #: The grant of an agent-chat session being created (`chat_session_id`), set alone, in
    #: the credential the session is created with: its id is not known yet, and the
    #: provider lists its tools at once. The relay finds the session by it once its driver
    #: is recorded (`find_agent_chat_session`); the first refresh names `agent_chat` instead.
    chat_grant: str | None = None
    #: Where a routine's run posts, as `routine_destination_key` named it when the run
    #: started; only with `routine_id`. The relay signs routine claims only while the
    #: routine still posts there.
    destination: str | None = None
    #: The fire a routine's run belongs to (`routine_execution`). A channel or thread
    #: routine's run (`routine_id`, `owner`, `destination`, no `session_key`) carries it
    #: alone, and the relay signs routine claims only while that fire is live
    #: (`caller.routine_run`). A routine posting to its owner's DM, in the
    #: owner's DM turn (`session_key`, `grant`, `routine_id`, `owner`, destination
    #: `dm::`), carries it with the routine's `updated_at` when the fire began, as ISO
    #: 8601, and the owner's DM channel: all three or none; the relay signs only while
    #: that fire is live and the routine enabled and unedited (`caller.dm_routine_run`).
    execution: uuid.UUID | None = None
    revision: str | None = None
    dm_channel: str | None = None
    #: The workflow run an agent step's session serves, with its lane's grant as `execution`
    #: (the step running in that lane is the one bound), its run-as person as `owner` and,
    #: for a private step on Discord, their DM as `dm_channel`; never beside a routine.
    workflow_run_id: uuid.UUID | None = None

    def claim(self) -> dict[str, str]:
        value = {"agent_name": self.agent_name}
        if self.session_key is not None:
            value["session"] = str(self.session_key)
        if self.grant is not None:
            value["grant"] = self.grant
        if self.routine_id is not None:
            value["routine"] = str(self.routine_id)
        if self.watch_id is not None:
            value["watch"] = str(self.watch_id)
        if self.workflow_run_id is not None:
            value["workflow_run"] = str(self.workflow_run_id)
        if self.owner is not None:
            value["owner"] = self.owner
        if self.agent_chat is not None:
            value["agent_chat"] = self.agent_chat
        if self.chat_grant is not None:
            value["chat_grant"] = self.chat_grant
        if self.destination is not None:
            value["destination"] = self.destination
        if self.execution is not None:
            value["execution"] = str(self.execution)
        if self.revision is not None:
            value["revision"] = self.revision
        if self.dm_channel is not None:
            value["dm_channel"] = self.dm_channel
        return value


@dataclass(frozen=True)
class DmRoutineRelay:
    """What a fire of a routine posting to its owner's DM binds into its turn's relay
    credential (`RelayBinding`): the routine, its owner, the fire's execution, the
    routine's `updated_at` when the fire began (ISO 8601) and, once opened, the DM. A
    watch report to its owner's DM binds only the DM (`watch_report`)."""

    routine_id: uuid.UUID | None
    owner: str
    execution: uuid.UUID | None
    revision: str | None
    channel: str | None = None
    receiver: bool = True
    """Whether a server here may be sent this binding. Without one, only a run that must be
    bound to its owner (a private job on another provider) opens the DM."""

    @classmethod
    def watch_report(cls, owner: str) -> DmRoutineRelay:
        """A watch report to its owner's DM: no routine, only the DM once opened. The
        relay finds the report's live wake from the turn itself (`wake_turn`)."""
        return cls(routine_id=None, owner=owner, execution=None, revision=None)

    def binding(self, agent_name: str, *, session_key: uuid.UUID, grant: str) -> RelayBinding:
        assert self.channel is not None
        if self.routine_id is None:
            return RelayBinding(
                agent_name=agent_name, session_key=session_key, grant=grant, dm_channel=self.channel
            )
        return RelayBinding(
            agent_name=agent_name,
            session_key=session_key,
            grant=grant,
            routine_id=self.routine_id,
            owner=self.owner,
            destination=DM_ROUTINE_DESTINATION,
            execution=self.execution,
            revision=self.revision,
            dm_channel=self.channel,
        )


def parse_relay_claim(raw: object) -> RelayBinding:
    """The binding a `RELAY_CLAIM` value names. Raises `ValueError` for any other shape."""
    if not isinstance(raw, Mapping):
        raise ValueError("relay claim is not an object")
    claim = cast("Mapping[str, object]", raw)
    name, key, routine = claim.get("agent_name"), claim.get("session"), claim.get("routine")
    owner, watch, grant = claim.get("owner"), claim.get("watch"), claim.get("grant")
    agent_chat, destination = claim.get("agent_chat"), claim.get("destination")
    chat_grant = claim.get("chat_grant")
    execution, revision, dm_channel = (
        claim.get("execution"),
        claim.get("revision"),
        claim.get("dm_channel"),
    )
    run = claim.get("workflow_run")
    unattended = routine is not None or watch is not None or run is not None
    # A routine in its owner's DM turn: the session, its grant and the routine together,
    # with every field the relay checks it by; any of them alone is a wrong shape.
    # A watch report in its owner's DM turn: the session, its grant and the DM alone.
    report = (
        dm_channel is not None
        and routine is None
        and set(claim)
        <= {
            "agent_name",
            "session",
            "grant",
            "dm_channel",
        }
    )
    dm = (
        run is None
        and not report
        and (
            revision is not None
            or dm_channel is not None
            or (execution is not None and key is not None)
        )
    )
    # A channel or thread routine's run: its fire alone beside the routine and its room.
    fire = run is None and execution is not None and not dm
    if (
        not set(claim)
        <= {
            "agent_name",
            "session",
            "routine",
            "watch",
            "owner",
            "grant",
            "agent_chat",
            "chat_grant",
            "destination",
            "execution",
            "revision",
            "dm_channel",
            "workflow_run",
        }
        or (dm and not _dm_routine_shape(claim))
        or (run is not None and not _workflow_run_shape(claim))
        or (report and not _dm_report_shape(claim))
        or (fire and not _routine_fire_shape(claim))
        or not (destination is None or (isinstance(destination, str) and routine is not None))
        or not (owner is None or (isinstance(owner, str) and owner and unattended))
        or not (grant is None or (isinstance(grant, str) and grant and key is not None))
        or not isinstance(name, str)
        or not name
        or not (key is None or isinstance(key, str))
        or not (routine is None or isinstance(routine, str))
        or not (watch is None or isinstance(watch, str))
        or (sum(value is not None for value in (key, routine, watch, run)) > 1 and not dm)
        or not (
            agent_chat is None
            or (
                isinstance(agent_chat, str)
                and agent_chat
                and set(claim) == {"agent_name", "agent_chat"}
            )
        )
        or not (
            chat_grant is None
            or (
                isinstance(chat_grant, str)
                and chat_grant
                and set(claim) == {"agent_name", "chat_grant"}
            )
        )
    ):
        raise ValueError("relay claim has the wrong shape")
    return RelayBinding(
        agent_name=name,
        session_key=None if key is None else uuid.UUID(key),
        routine_id=None if routine is None else uuid.UUID(routine),
        owner=owner,
        watch_id=None if watch is None else uuid.UUID(watch),
        grant=grant,
        agent_chat=agent_chat,
        chat_grant=chat_grant,
        destination=destination,
        execution=None if execution is None else uuid.UUID(cast("str", execution)),
        revision=cast("str | None", revision),
        dm_channel=cast("str | None", dm_channel),
        workflow_run_id=None if run is None else uuid.UUID(cast("str", run)),
    )


def parse_door_binding(raw: object) -> RelayBinding:
    if not isinstance(raw, Mapping):
        raise ValueError("invalid personal relay binding")
    claim = cast("Mapping[str, object]", raw)
    if set(claim) != {"agent_name", "session", "grant"}:
        raise ValueError("invalid personal relay binding")
    try:
        binding = parse_relay_claim(claim)
        if binding.grant is None or str(uuid.UUID(binding.grant)) != binding.grant:
            raise ValueError
    except ValueError:
        raise ValueError("invalid personal relay binding") from None
    if binding.session_key is None or binding.claim() != claim:
        raise ValueError("invalid personal relay binding")
    return binding


def _workflow_run_shape(claim: Mapping[str, object]) -> bool:
    """Whether a relay claim is whole as an agent step's: the run, its lane's grant
    (`lane_grant`), its run-as person and, only beside them, a Discord DM channel id."""
    run, owner, channel = claim.get("workflow_run"), claim.get("owner"), claim.get("dm_channel")
    if not (isinstance(run, str) and isinstance(owner, str) and owner):
        return False
    if not set(claim) <= {"agent_name", "workflow_run", "execution", "owner", "dm_channel"}:
        return False
    try:
        uuid.UUID(run)
        uuid.UUID(cast("str", claim.get("execution")))
    except (TypeError, ValueError):
        return False
    return channel is None or (
        isinstance(channel, str) and channel.isascii() and channel.isdecimal()
    )


def _dm_routine_shape(claim: Mapping[str, object]) -> bool:
    """Whether a relay claim is whole as a DM routine's: session, grant, routine, owner,
    the unopened-DM destination, execution, a timezone-aware revision and a channel id."""
    values = [claim.get(k) for k in ("session", "grant", "owner")]
    if not all(isinstance(v, str) and v for v in values) or "watch" in claim:
        return False
    if claim.get("destination") != DM_ROUTINE_DESTINATION or "agent_chat" in claim:
        return False
    if not routine_fire_ids_shape(claim.get("routine"), claim.get("execution")):
        return False
    return dm_routine_facts_shape(
        {
            "owner": claim.get("owner"),
            "channel": claim.get("dm_channel"),
            "revision": claim.get("revision"),
        }
    )


def dm_routine_facts_shape(raw: object) -> bool:
    """The owner, decimal DM channel and aware ISO revision shared by DM relays and credentials."""
    if not isinstance(raw, Mapping):
        return False
    claim = cast("Mapping[str, object]", raw)
    if set(claim) != {"owner", "channel", "revision"}:
        return False
    owner, channel, revision = claim["owner"], claim["channel"], claim["revision"]
    if not (isinstance(owner, str) and owner):
        return False
    if not (isinstance(channel, str) and channel.isascii() and channel.isdecimal()):
        return False
    try:
        at = datetime.fromisoformat(cast("str", revision))
    except (TypeError, ValueError):
        return False
    return at.tzinfo is not None


def provider_dm_routine_binding(
    agent_name: str,
    routine_id: uuid.UUID,
    execution: uuid.UUID,
    facts: object,
    *,
    provider_turn: bool,
) -> RelayBinding | None:
    """The signed-server binding of a provider fire with whole DM facts."""
    if not provider_dm_routine_facts_shape(provider_turn, str(routine_id), str(execution), facts):
        return None
    assert isinstance(facts, Mapping)
    return RelayBinding(
        agent_name,
        routine_id=routine_id,
        owner=cast("str", facts["owner"]),
        destination=DM_ROUTINE_DESTINATION,
        execution=execution,
        revision=cast("str", facts["revision"]),
        dm_channel=cast("str", facts["channel"]),
    )


def routine_fire_ids_shape(routine: object, execution: object) -> bool:
    """A whole routine fire has two UUID strings, on relays and provider credentials."""
    if not isinstance(routine, str) or not isinstance(execution, str):
        return False
    try:
        uuid.UUID(routine)
        uuid.UUID(execution)
    except ValueError:
        return False
    return True


def provider_dm_routine_facts_shape(
    provider_turn: bool, routine: object, execution: object, facts: object
) -> bool:
    """Only a registered provider turn's whole fire and DM facts may be relayed."""
    return (
        provider_turn
        and routine_fire_ids_shape(routine, execution)
        and dm_routine_facts_shape(facts)
    )


def _dm_report_shape(claim: Mapping[str, object]) -> bool:
    """Whether a relay claim is whole as a DM watch report's: session, grant, a channel id."""
    channel = claim.get("dm_channel")
    if not all(isinstance(claim.get(k), str) and claim.get(k) for k in ("session", "grant")):
        return False
    return isinstance(channel, str) and channel.isascii() and channel.isdecimal()


def _routine_fire_shape(claim: Mapping[str, object]) -> bool:
    """Whether a relay claim is whole as a channel or thread routine's run bound to its
    fire: the routine, its owner, its destination and the fire's execution, no session."""
    if not isinstance(claim.get("owner"), str) or not claim.get("owner"):
        return False
    if not isinstance(claim.get("destination"), str) or {"session", "grant", "watch"} & set(claim):
        return False
    return routine_fire_ids_shape(claim.get("routine"), claim.get("execution"))


@dataclass(frozen=True)
class TurnPlace:
    """Where a person's turn came from, as the platform's own API names it.

    `channel_id` is the channel, thread or DM that `message_id` can be read in.
    """

    channel_id: str | None
    message_id: str | None


@dataclass(frozen=True)
class IdentityClaims:
    """Every claim but `iat`, `exp` and `jti`; a value of None is left out of the token."""

    iss: str
    aud: str
    agent: str
    agent_name: str | None = None
    sub: str | None = None
    ws: str | None = None
    channel: str | None = None
    msg: str | None = None
    #: What kind of place the answer goes to (`daimon.core.signed_room`); only with `channel`.
    room: str | None = None
    #: `mark` when `room` is `team` because an admin marked the room, not by its roles.
    room_by: str | None = None
    #: The routine a run posts for, with its `channel` and `room` and never a `msg`; with
    #: `sub` only when it posts to its owner's DM (`room` `dm`), naming that owner.
    routine: str | None = None
    #: Why the call runs (`WakeReason`): `turn` with `sub` and `msg`, any other reason with
    #: `channel` and `room` and no `msg`, and with `sub` only for a watch report in its
    #: owner's DM (`room` `dm`), naming that owner. Never with `routine`.
    wake: str | None = None
    #: With `routine` only: what a server's approval of the routine is bound to
    #: (`routine_revision`), and its name, for the server's own pages.
    rev: str | None = None
    routine_name: str | None = None
    #: An agent step's workflow, signed as `routine` is, with its revision and name.
    workflow: str | None = None
    workflow_rev: str | None = None
    workflow_name: str | None = None
    #: With a channel or thread `routine` only: its owner, `<platform>:<user id>`. Not
    #: `sub`: it names who receives what the run makes for its owner, and reads nothing.
    owner: str | None = None
    #: `agent` for an agent-chat turn its signed-in person drives: with `sub` and `ws` and
    #: no `channel`, `msg`, `room`, `routine` or `wake`.
    chat: str | None = None

    def payload(self, *, now: datetime, ttl: timedelta = TOKEN_TTL) -> dict[str, str | int]:
        issued = int(now.timestamp())
        claims: dict[str, str | int] = {
            "iss": self.iss,
            "aud": self.aud,
            "iat": issued,
            "exp": issued + int(ttl.total_seconds()),
            "agent": self.agent,
        }
        for name, value in (
            ("agent_name", self.agent_name),
            ("sub", self.sub),
            ("ws", self.ws),
            ("channel", self.channel),
            ("msg", self.msg),
            ("room", self.room),
            ("room_by", self.room_by),
            ("routine", self.routine),
            ("wake", self.wake),
            ("rev", self.rev),
            ("routine_name", self.routine_name),
            ("workflow", self.workflow),
            ("workflow_rev", self.workflow_rev),
            ("workflow_name", self.workflow_name),
            ("owner", self.owner),
            ("chat", self.chat),
        ):
            if value:
                claims[name] = value
        return claims


def caller_claims(
    *,
    issuer: str,
    audience: str,
    agent_id: str,
    platform: str,
    workspace_id: str | None,
    platform_user_id: str | None,
    agent_name: str,
    place: TurnPlace | None,
    room: SignedRoom | None = None,
    routine: str | None = None,
    wake: WakeReason | None = None,
    rev: str | None = None,
    routine_name: str | None = None,
    workflow: str | None = None,
    workflow_rev: str | None = None,
    workflow_name: str | None = None,
    routine_owner: str | None = None,
    agent_chat: bool = False,
) -> IdentityClaims:
    """Claims for one relayed request: the one place a caller becomes its claims.

    Every token names the agent, and its name and workspace where known. The rest depends
    on the caller alone, the same for every signed server. The relay
    (`daimon.adapters.mcp.identity_relay`) signs a call by the first row whose checks pass:

    | Caller | Also signed |
    | --- | --- |
    | a routine's live fire posting to a channel or thread | `routine`, `channel`, `room`, `owner` |
    | a routine's live fire posting to its owner's DM | `routine`, `sub`, `channel`, `room: dm` |
    | a workflow's agent step posting to a room | `workflow`, `channel`, `room`, `owner` |
    | a private workflow step in its person's DM | `workflow`, `sub`, `channel`, `room: dm` |
    | a workflow's call to a connection that posts nowhere itself | `workflow`, `sub` |
    | a person's live turn, with its grant | `sub`, `channel`, `msg`, `room`, `wake: turn` |
    | a watch report in its owner's DM | `wake: watch_report`, `sub`, `channel`, `room: dm` |
    | a watch firing in the watch's own thread | `wake: watch_fired`, `channel`, `room` |
    | a watch report in the new thread its firing opened | `wake: watch_report`, `channel`, `room` |
    | another queued turn in its own thread | `wake: <reason>`, `channel`, `room` |
    | an agent chat a signed-in person drives, with no channel | `sub`, `chat: agent` |
    | any other turn the session runs, with a message (fallback) | `sub`, `channel`, `msg`, `room` |
    | the same, with no message, with a recorded channel (fallback) | `sub`, `channel`, `room` |
    | the same, with no message and no recorded channel (fallback) | `sub` |
    | anything else | nothing more |

    The table is Discord's. Elsewhere no call signs `room`, and only a person's live turn
    and the fallback rows apply. A person's live turn is one their own message started,
    still running; with the session's grant it signs `wake: turn` from its first call, and
    without the grant it is a fallback row. The fallback rows sign a turn the session is
    found running from that turn's own record when no row above passes: a helper's turn,
    or a run, report or queued turn whose fire, lease or check ended or failed while its
    turn runs. A helper's turn records the asking turn's channel without its message, so a
    helper answering in a DM signs `sub`, `channel` and `room: dm`. A routine or watch
    report that Daimon runs in its owner's DM records no channel, so one that fails its
    checks names only the owner as `sub`. Anything else is a routine's run whose fire
    ended, a sender from another organisation, an agent chat with a channel or driven by a
    key, or a session whose turn is not found.

    `routine` comes with its `routine_name` when it has one, and its `rev` while enabled
    (`routine_revision`); `workflow` with `workflow_name`, and `workflow_rev` while the
    workflow is active and the run is not a test run. `place` is
    the turn the calling session runs, the room a run posts to or the DM it opened; None
    when nobody can be named without a guess. `room` is that place's kind
    (`daimon.core.signed_room`), signed only with its channel; a room that is team by an
    admin's mark is `team` with `room_by` `mark`. `owner` receives what a run makes for its
    owner and is never the person asking. The caller passes `agent_chat` only for a driver
    Daimon established itself. Any other mix is refused or left out: `msg` is only the
    calling turn's own message, and `sub` beside a `routine` or a queued turn's reason is
    only the owner in their DM. Beside a `workflow` with no `channel` it is whom the run is for,
    and others may read what the call returns: on the run's page, or where a later step posts it.
    """
    if agent_chat and not (
        platform_user_id
        and workspace_id
        and place is None
        and room is None
        and routine is None
        and workflow is None
        and wake is None
        and routine_owner is None
    ):
        raise ValueError("an agent chat names its person and workspace, and nothing else")
    if routine is not None and workflow is not None:
        raise ValueError("a run posts for a routine or a workflow, never both")
    if workflow is None and (workflow_rev is not None or workflow_name is not None):
        raise ValueError("a workflow's revision and name come only with its workflow")
    if workflow_rev is not None and not re.fullmatch(r"[0-9a-f]{64}", workflow_rev):
        raise ValueError("a workflow's revision is a SHA-256 hex digest")
    if workflow is not None:
        rev, routine_name, routine = workflow_rev, workflow_name, workflow
    # A routine or a watch report posting to its owner's DM: the owner is the person.
    owned = (routine is not None or wake not in (None, "turn")) and room == "dm"
    # A workflow's call that posts nowhere itself: whom the run is for is the person.
    unplaced = (
        workflow is not None
        and place == TurnPlace(None, None)
        and room is None
        and bool(platform_user_id)
    )
    if routine is None and (rev is not None or routine_name is not None):
        raise ValueError("a routine's revision and name come only with its routine")
    if routine_owner is not None and (routine is None or owned or unplaced or not routine_owner):
        raise ValueError("an owner claim comes only with a channel or thread routine")
    if rev is not None and not re.fullmatch(r"[0-9a-f]{64}", rev):
        raise ValueError("a routine's revision is a SHA-256 hex digest")
    if routine is not None and not (
        0 < len(routine) <= ROUTINE_CLAIM_MAX
        and (
            unplaced
            or (
                place is not None
                and place.channel_id
                and room is not None
                and (room != "dm" or (not place.message_id and bool(platform_user_id)))
            )
        )
    ):
        raise ValueError("a routine claim needs the room the routine posts to, and its kind")
    if wake is not None:
        if wake not in WAKE_REASONS or routine is not None:
            raise ValueError("a wake claim is one known reason and never with a routine")
        if wake == "turn" and not (place is not None and place.message_id and platform_user_id):
            raise ValueError("a turn wake needs the person and their message")
        if wake != "turn" and not (
            place is not None
            and place.channel_id
            and not place.message_id
            and room is not None
            and (room != "dm" or (wake == "watch_report" and bool(platform_user_id)))
        ):
            raise ValueError("a continuation wake needs its room and its kind, and no message")
    person = (
        owned
        or unplaced
        or agent_chat
        or (
            routine is None
            and wake in (None, "turn")
            and place is not None
            and bool(platform_user_id)
        )
    )
    channel = place.channel_id if place is not None else None
    return IdentityClaims(
        iss=issuer,
        aud=audience,
        agent=agent_id,
        agent_name=agent_name,
        sub=f"{platform}:{platform_user_id}" if person else None,
        ws=f"{platform}:{workspace_id}" if workspace_id else None,
        channel=channel,
        msg=place.message_id if person and place is not None else None,
        room=("team" if room == "team_by_mark" else room) if channel else None,
        room_by="mark" if channel and room == "team_by_mark" else None,
        wake=wake,
        **(
            {
                "workflow": workflow,
                "workflow_rev": workflow_rev,
                "workflow_name": workflow_name[:ROUTINE_CLAIM_MAX] if workflow_name else None,
            }
            if workflow is not None
            else {
                "routine": routine,
                "rev": rev,
                "routine_name": routine_name[:ROUTINE_CLAIM_MAX] if routine_name else None,
            }
        ),
        owner=f"{platform}:{routine_owner}" if routine_owner else None,
        chat="agent" if agent_chat else None,
    )


#: The layout `routine_revision` hashes; a new layout takes a new number.
ROUTINE_REVISION_VERSION: Final = 1


def routine_revision(row: RoutineFacts, *, workspace: str | None) -> str:
    """What a server's approval of a routine is bound to, signed as `rev`.

    The SHA-256 hex of a fixed, versioned text: the tenant, the workspace as signed in
    `ws`, the routine's id and owner, and what an admin approves (`stores.routines.
    _SANDBOX_MATERIAL`) with the agent's name in place of its id, so healing a stale
    agent id keeps it. A pause, a resume, a new schedule or name keep it too; a new
    prompt, agent, owner or destination change it, and so does making it private or shared.
    A shared routine's text says nothing of that, so its revision and approvals stay.
    """
    text = json.dumps(
        {
            **({"private": True} if row.private else {}),
            "v": ROUTINE_REVISION_VERSION,
            "tenant": str(row.tenant_id),
            "ws": workspace or "",
            "routine": str(row.id),
            "owner": row.created_by_user_id or "",
            "agent": row.agent_name,
            "prompt": row.trigger_message,
            "destination_kind": row.destination_kind or "",
            "destination_id": row.destination_id or "",
            "channel_id": row.channel_id or "",
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(text.encode()).hexdigest()


def workflow_revision(
    tenant_id: uuid.UUID, workflow_id: uuid.UUID, version: int, *, workspace: str | None
) -> str:
    """What a server's approval of a workflow is bound to, signed as `workflow_rev`: the
    SHA-256 hex of the tenant, the workspace as signed in `ws`, the workflow and its
    published version. Every step and every person running it sign the same; a new
    version changes it."""
    text = json.dumps(
        {"v": 1, "tenant": str(tenant_id), "ws": workspace or "", "workflow": str(workflow_id),
         "version": version},
        sort_keys=True, separators=(",", ":"),
    )  # fmt: skip
    return hashlib.sha256(text.encode()).hexdigest()


@dataclass(frozen=True, slots=True)
class SignedEdit:
    """One edit whose attempt is recorded: what is signed, and which way its permission came."""

    tool: str
    arguments: str
    origin: Literal["chat", "app"]


@dataclass(frozen=True, slots=True)
class SignedRunWrite:
    """One write a workflow step's publishing approved, which goes out with nobody asked."""

    tool: str
    arguments: str


class ReservedAudience(ValueError):
    """The configured identity key cannot issue for this receiver name."""


class IdentitySigner:
    """Signs ordinary identity and exchange tokens for one validated identity."""

    def __init__(
        self,
        key: Ed25519PrivateKey,
        *,
        door_names: frozenset[str],
        doors: tuple[DoorServer, ...] = (),
        ttl: timedelta = TOKEN_TTL,
    ) -> None:
        def encode(payload: dict[str, str | int]) -> str:
            if payload["aud"] in door_names:
                raise ReservedAudience("reserved identity audience")
            return pyjwt.encode(payload, key, algorithm="EdDSA", headers={"typ": "JWT"})

        def encode_door(
            server: DoorServer,
            workspace: str,
            now: datetime,
            document: Document | None,
            *,
            draft_arguments: str | None = None,
            edit: SignedEdit | None = None,
            run_write: SignedRunWrite | None = None,
        ) -> tuple[str, str | None, str]:
            if run_write is not None:
                if (
                    draft_arguments is not None
                    or edit is not None
                    or not writes_for_run(server, document, run_write)
                ):
                    raise ReservedAudience("receiver registration differs")
                return encode_document(server, workspace, now, document)
            if edit is not None:
                if draft_arguments is not None or not edits(server, now, document, edit):
                    raise ReservedAudience("receiver registration differs")
                return encode_document(server, workspace, now, document)
            draft = (
                draft_arguments is not None
                and document is not None
                and isinstance(document.operation, GateOff)
                and document.operation.by == "rule"
                and isinstance(document.caller, LiveCaller)
                and document.caller.person.email_how == "imported"
                and isinstance(document.place, Placed)
                and document.place.kind == "private"
                and dict(server.door.tools).get(PRIVATE_DRAFT) == "write"
                and document.operation.op
                == digest(f"{server.name}\n{PRIVATE_DRAFT}\n{draft_arguments}")
            )
            if (draft_arguments is not None and not draft) or (
                document is not None and not (is_read_operation(document.operation) or draft)
            ):
                raise ReservedAudience("receiver registration differs")
            return encode_document(server, workspace, now, document)

        def writes_for_run(
            server: DoorServer, document: Document | None, write: SignedRunWrite
        ) -> bool:
            """A live workflow run writes in one Space's room or in its person's private place,
            naming nobody."""
            from daimon.core.door_selection import tool_fit

            return (
                document is not None
                and document.caller == UnattendedCaller("run", None)
                and isinstance(document.place, Placed)
                and document.place.kind in ("space", "private")
                and dict(server.door.tools).get(write.tool) != "read"
                and tool_fit(server.door, write.tool, "step") == "runs"
                and document.operation
                == GateOff("routine", digest(f"{server.name}\n{write.tool}\n{write.arguments}"))
            )

        def edits(
            server: DoorServer, now: datetime, document: Document | None, edit: SignedEdit
        ) -> bool:
            """A permission opened by a chat's card serves that chat's live person alone, and one
            opened in the person's own app serves that person's app alone."""
            if edit.origin not in ("chat", "app"):
                return False
            try:
                arguments = strict_json(edit.arguments)
                op = digest(f"{server.name}\n{edit.tool}\n{edit.arguments}")
            except ValueError:
                return False
            carried = LiveCaller if edit.origin == "chat" else PersonalCaller
            return (
                document is not None
                and isinstance(document.operation, FileGrantWrite)
                and isinstance(document.caller, carried)
                and document.caller.person.email_how == "imported"
                and isinstance(document.place, Placed)
                and document.place.kind == "private"
                and may_run_under_sitting(dict(server.door.tools).get(edit.tool))
                and document.operation.op == op
                and isinstance(arguments, dict)
                and arguments.get("file") == document.operation.file
                and now.timestamp() < document.operation.until <= now.timestamp() + 1800
            )

        def encode_approved_write(
            server: DoorServer, workspace: str, now: datetime, document: Document
        ) -> tuple[str, str | None, str]:
            allowed = document.operation
            if not isinstance(allowed, CardWrite) and not (
                # An admin's full access, for a person asking now.
                isinstance(allowed, GateOff)
                and allowed.by == "rule"
                and isinstance(document.caller, LiveCaller)
            ):
                raise ReservedAudience("approved write required")
            return encode_document(server, workspace, now, document)

        def encode_document(
            server: DoorServer, workspace: str, now: datetime, document: Document | None
        ) -> tuple[str, str | None, str]:
            """Bind the audience bytes and return only a digest for call correlation."""
            if (
                server not in doors
                or server.workspaces is None
                or workspace not in server.workspaces
                or (document is not None and document.server != server.name)
            ):
                raise ReservedAudience("receiver registration differs")
            issued = int(now.timestamp())
            jti = uuid.uuid4().hex
            payload: dict[str, str | int] = {
                "iss": server.issuer,
                "aud": server.audience,
                "ws": workspace,
                "iat": issued,
                "exp": issued + int(TOKEN_TTL.total_seconds()),
                "jti": jti,
            }
            text = None if document is None else document_text(document)
            if text is not None:
                payload["aud_sha"] = digest(text)
            return (
                pyjwt.encode(
                    payload,
                    key,
                    algorithm="EdDSA",
                    headers={"kid": key_id(key.public_key()), "typ": "JWT"},
                ),
                text,
                digest(jti),
            )

        def encode_erasure(
            *, settings: Settings, work: ErasureWorkRow, now: datetime
        ) -> tuple[str, str | None, str, bytes]:
            from daimon.core.door_registration import erasure_destination

            destination = erasure_destination(settings, work=work)
            if not isinstance(destination, tuple):
                raise ReservedAudience(destination) from None
            door, target = destination
            if (
                door.name not in door_names
                # The same name can be attached to a replacement declaration.
                or door not in doors
            ):
                raise ReservedAudience("registration_conflict")
            body = erasure_body(
                work.op,
                account_id=work.account_id,
                workspace=work.workspace,
                server=work.server,
                issuer=work.issuer,
                origin=work.origin,
            )
            issued = int(now.timestamp())
            payload: dict[str, str | int] = {
                "iss": door.issuer,
                "aud": door.audience,
                "iat": issued,
                "exp": issued + int(TOKEN_TTL.total_seconds()),
                "jti": uuid.uuid4().hex,
                "purpose": "erasure",
                "op": work.op,
                "body_sha": digest(body.decode("utf-8")),
            }
            token = pyjwt.encode(
                payload,
                key,
                algorithm="EdDSA",
                headers={"kid": key_id(key.public_key()), "typ": "JWT"},
            )
            return target, door.ca_certificate, token, body

        self.door_token = encode_door
        self.approved_write_token = encode_approved_write
        self.erasure_request = encode_erasure
        self._encode = encode
        self._door_names = door_names
        self._ttl = ttl

    @property
    def door_names(self) -> frozenset[str]:
        return self._door_names

    def token(self, claims: IdentityClaims, *, now: datetime, jti: str | None = None) -> str:
        payload: dict[str, str | int] = {
            **claims.payload(now=now, ttl=self._ttl),
            "jti": jti or uuid.uuid4().hex,
        }
        return self._encode(payload)

    def subject_token(
        self,
        *,
        issuer: str,
        audience: str,
        subject: str,
        workspace: str,
        now: datetime,
        jti: str,
    ) -> str:
        issued = int(now.timestamp())
        payload = {
            "iss": issuer,
            "aud": audience,
            "iat": issued,
            "exp": issued + int(SUBJECT_TOKEN_TTL.total_seconds()),
            "jti": jti,
            "sub": subject,
            "ws": workspace,
        }
        return self._encode(payload)


def identity_signer(identity: McpIdentitySettings) -> IdentitySigner | None:
    """The sole issuing signer for a validated identity configuration."""
    _ = identity.ordinary_servers
    key = identity.signing_key
    if key is None:
        return None
    return IdentitySigner(
        load_signing_key(key.get_secret_value()),
        door_names=identity.door_names,
        doors=identity.doors,
    )


def matching_turn(
    origins: Iterable[TurnOriginRow], *, tenant_id: uuid.UUID, agent_id: uuid.UUID, thread_id: str
) -> TurnOriginRow | None:
    """The one running turn of this caller with this agent in the calling session's
    thread, or None.

    Two such turns at once (a message queued behind another) cannot be told
    apart, so neither is named.
    """
    found = [
        origin
        for origin in origins
        if origin.session_thread_id == thread_id
        and derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=origin.responder_ma_agent_id)
        == agent_id
    ]
    return found[0] if len(found) == 1 else None


def origin_turn_place(origin: TurnOriginRow) -> TurnPlace:
    return TurnPlace(channel_id=origin.platform_channel_id, message_id=origin.platform_message_id)


#: `params._meta` keys a requester-aware server reads. Only the relay writes them.
REQUESTER_META_KEY: Final = "requester_platform_user_id"
CONVERSATION_META_KEY: Final = "requester_conversation"
KIND_META_KEY: Final = "requester_kind"
#: A one-time callback watch link for a `wake_tools` call; only the relay writes it.
WAKE_META_KEY: Final = "wake_url"
#: Who a stamped call is for: a person's live turn, a routine run on its owner's behalf,
#: or an agent-chat turn a person signed in to the hub started (it has no place).
RequesterKind = Literal["person", "routine", "agent_chat"]
#: Platforms whose user and channel ids the requester fields may carry.
REQUESTER_PLATFORMS: Final = frozenset({"discord"})


class RequesterBodyError(ValueError):
    """A relayed request body that cannot be stamped safely; the relay answers 400."""


#: A DM whose channel is not opened yet: an unattended run can DM only its owner.
UNOPENED_DM_PLACE: Final[Mapping[str, str | None]] = {
    "place_type": "dm",
    "channel_id": None,
    "parent_channel_id": None,
}


def requester_conversation(
    origin: TurnOriginRow, *, unattended: bool = False
) -> dict[str, str | None] | None:
    """Where the person's live turn runs, as `requester_conversation`; None when unknown.

    `channel_id` names the channel, thread or DM the conversation lives in;
    `parent_channel_id` names a thread's channel and is None otherwise. Read from
    the origin the platform adapter recorded, never from the caller's request. An
    `unattended` run in a DM with no recorded channel is still a DM (its owner's).
    """
    if origin_place(origin) == "dm":
        if not origin.platform_channel_id:
            return dict(UNOPENED_DM_PLACE) if unattended else None
        return {
            "place_type": "dm",
            "channel_id": origin.platform_channel_id,
            "parent_channel_id": None,
        }
    if not origin.thread_id or not origin.parent_channel_id:
        return None
    if origin.thread_id != origin.parent_channel_id:
        return {
            "place_type": "thread",
            "channel_id": origin.thread_id,
            "parent_channel_id": origin.parent_channel_id,
        }
    return {"place_type": "channel", "channel_id": origin.thread_id, "parent_channel_id": None}


def routine_conversation(row: RoutineFacts) -> dict[str, str | None] | None:
    """Where a routine delivers, as `requester_conversation`; None when it has no
    destination or the destination's place is not recorded.

    A DM destination has no channel id until the DM is opened at delivery, so it is
    a DM with a null channel. A thread saved before its parent channel was recorded
    has no parent and cannot be named: None.
    """
    if row.destination_kind == "dm":
        # A routine can DM only its owner; the DM channel is opened at delivery.
        return dict(UNOPENED_DM_PLACE)
    if row.destination_id is None:
        return None
    if row.destination_kind == "channel":
        return {
            "place_type": "channel",
            "channel_id": row.destination_id,
            "parent_channel_id": None,
        }
    if row.destination_kind == "thread" and row.channel_id and row.channel_id != row.destination_id:
        return {
            "place_type": "thread",
            "channel_id": row.destination_id,
            "parent_channel_id": row.channel_id,
        }
    return None


#: `routine_destination_key` of every routine posting to its owner's DM (not yet opened).
DM_ROUTINE_DESTINATION: Final = "dm::"


def routine_destination_key(row: RoutineFacts) -> str:
    """Where a routine posts, as one string a run's credential keeps (`RelayBinding`):
    `routine_conversation`'s place type, channel and parent, or `none`."""
    conversation = routine_conversation(row)
    if conversation is None:
        return "none"
    return ":".join(
        conversation.get(key) or "" for key in ("place_type", "channel_id", "parent_channel_id")
    )


def watch_conversation(row: WatchRow) -> dict[str, str | None]:
    """Where a watch reports, as `requester_conversation`: its thread, the channel a
    new thread per report opens in, or the owner's DM (opened at delivery)."""
    if row.delivery == "dm":
        return dict(UNOPENED_DM_PLACE)
    if row.delivery == "new_thread" or row.thread_id == row.parent_channel_id:
        return {
            "place_type": "channel",
            "channel_id": row.parent_channel_id,
            "parent_channel_id": None,
        }
    return {
        "place_type": "thread",
        "channel_id": row.thread_id,
        "parent_channel_id": row.parent_channel_id,
    }


def _no_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """A duplicated key is read first by some parsers and last by others."""
    found: dict[str, object] = {}
    for key, value in pairs:
        if key in found:
            raise RequesterBodyError("duplicate key in request body")
        found[key] = value
    return found


def _refuse_constant(name: str) -> object:
    raise RequesterBodyError(f"{name} is not valid JSON")


def _stamp_message(
    message: object,
    *,
    person: str | None,
    conversation: Mapping[str, str | None] | None,
    kind: RequesterKind | None,
    wake_url: str | None,
) -> dict[str, object]:
    if not isinstance(message, dict):
        raise RequesterBodyError("a request body must be an object or an array of objects")
    fields = cast("dict[str, object]", message)
    method = fields.get("method")
    params = fields.get("params")
    is_call = isinstance(method, str) and method.strip().casefold() == "tools/call"
    if not is_call and not isinstance(params, dict):
        return fields
    if is_call and not isinstance(params, dict):
        raise RequesterBodyError("a tool call needs params")
    call = cast("dict[str, object]", params)
    # `meta` is the field's name without its alias: drop it so no parser reads it.
    call.pop("meta", None)
    existing = call.get("_meta")
    meta: dict[str, object] = (
        {k: v for k, v in cast("dict[str, object]", existing).items()}
        if isinstance(existing, dict)
        else {}
    )
    meta.pop(REQUESTER_META_KEY, None)
    meta.pop(CONVERSATION_META_KEY, None)
    meta.pop(KIND_META_KEY, None)
    meta.pop(WAKE_META_KEY, None)
    # Only a tool call is stamped; any other method just loses what a caller put there.
    # A live turn is named only with its place; a routine's place may be unrecorded; an
    # agent-chat turn never has one, so none is sent that could pass it off as a DM.
    if (
        is_call
        and person is not None
        and (kind in ("routine", "agent_chat") or (kind == "person" and conversation))
    ):
        meta[REQUESTER_META_KEY] = person
        meta[KIND_META_KEY] = kind
        if conversation and kind != "agent_chat":
            meta[CONVERSATION_META_KEY] = dict(conversation)
    if is_call and wake_url is not None:
        meta[WAKE_META_KEY] = wake_url
    if is_call or existing is not None:
        call["_meta"] = meta
    return fields


def read_request_body(body: bytes) -> object:
    """A relayed body parsed strictly, once, for `called_tool` and `stamp_parsed`: one
    that is not UTF-8 JSON, repeats a key or is an empty batch raises `RequesterBodyError`,
    and so does one Python will not parse (a number past its digit limit, runaway nesting)."""
    try:
        parsed: object = json.loads(
            body.decode("utf-8"),
            object_pairs_hook=_no_duplicate_keys,  # pyright: ignore[reportArgumentType]
            parse_constant=_refuse_constant,
        )
    except RequesterBodyError:
        raise
    except (ValueError, RecursionError) as err:  # a decode and a JSON error are ValueErrors
        raise RequesterBodyError("request body is not valid JSON") from err
    if parsed == []:
        raise RequesterBodyError("a batch must not be empty")
    return parsed


def stamp_requester(
    body: bytes,
    *,
    person: str | None,
    conversation: Mapping[str, str | None] | None,
    kind: RequesterKind | None = "person",
) -> bytes:
    """`stamp_parsed` of the body `read_request_body` parses."""
    return stamp_parsed(
        read_request_body(body), person=person, conversation=conversation, kind=kind
    )


def stamp_parsed(
    parsed: object,
    *,
    person: str | None,
    conversation: Mapping[str, str | None] | None,
    kind: RequesterKind | None = "person",
    wake_url: str | None = None,
) -> bytes:
    """The request body with each `tools/call` stamped with who asked, where and for what.

    Whatever the caller put under `params._meta` for any requester key is
    removed first, so a value present was set here. `kind` is `person` for a live
    turn and `routine` for a routine run, whose `person` is the routine's owner and
    whose `conversation` is its delivery place (left out when it has none). `agent_chat`
    names the hub-signed-in person driving an agent-chat session, never with a place. With no
    `person` or `kind` (a foreign sender, two live turns) the keys are only removed.
    Requester keys are removed under `params._meta` of every method, not only tool calls.
    `wake_url` is set on each tool call when given; a caller's own one is always removed.
    A tool call without object params raises `RequesterBodyError`. Other methods and
    responses pass through, but the whole body is re-serialized so what was checked is
    what is sent. Modifies `parsed`.
    """
    if isinstance(parsed, list):
        out: object = [
            _stamp_message(
                item, person=person, conversation=conversation, kind=kind, wake_url=wake_url
            )
            for item in cast("list[object]", parsed)
        ]
    else:
        out = _stamp_message(
            parsed, person=person, conversation=conversation, kind=kind, wake_url=wake_url
        )
    try:
        return json.dumps(out, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    except (UnicodeEncodeError, RecursionError, ValueError) as err:
        raise RequesterBodyError("request body cannot be re-encoded") from err


def called_tool(parsed: object) -> str | None:
    """The tool a parsed body that is one `tools/call` names; None for a batch or another
    method."""
    if not isinstance(parsed, dict):
        return None
    fields = cast("dict[str, object]", parsed)
    method, params = fields.get("method"), fields.get("params")
    if not (
        isinstance(method, str)
        and method.strip().casefold() == "tools/call"
        and isinstance(params, dict)
    ):
        return None
    name = cast("dict[str, object]", params).get("name")
    return name if isinstance(name, str) else None
