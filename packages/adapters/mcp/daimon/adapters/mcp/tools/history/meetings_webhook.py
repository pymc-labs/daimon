"""The web route the meeting recorder calls when a meeting's transcript or summary is ready,
or the meeting is added to a collection.

The route only records which meeting changed; the copy worker reads the meeting and writes
the copy. A delivery is checked (signature over the raw body, time window, size) before
anything is parsed, and a replayed delivery changes nothing. The recorder sends its webhooks
through Svix, so the check is Svix's: an HMAC-SHA256 of the delivery id, its time and the raw
body, under the signing secret saved with the workspace's recorder sign-in (its copy key
`daimon.core.history_copy.RECORDER_KEY`, value `webhook_secret`, read with
`key_home.copy_key`). The address the admin
gives the recorder names the workspace in its `workspace` query parameter, and the delivery
is checked against that workspace's own secret, so one signed for another workspace is
refused.

A delivery is recorded only for a collection that one of the workspace's Spaces holds. The
collection is the payload's `collectionId` (flat or under `data`) when it names one,
otherwise the one the meeting is stored under.

Answers:

- 404: the workspace is unknown, the history search switch is not On for it, or it has no
  signing secret saved. The route is not there. The switch is read first, before the secret
  and before the body. A secret saved that can't be opened (`space_keys.CopyKeyUnreadable`,
  a wrong encryption key setting) answers the same, so no caller can tell it from none; it
  is logged as an error for the operator. A delivery lost so is found again by the copy's
  own listing once the sign-in can be opened (`meetings_source`).
- 413: the body is over the size cap.
- 401: the signature is missing or wrong, or the time is outside the window.
- 204: every verified delivery, whether it was recorded, ignored, a replay, or not for a
  collection a Space holds.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import time
import uuid
from typing import TYPE_CHECKING, Any, Final, cast

import structlog
from daimon.core.features.staged import switch_on
from daimon.core.history_copy import RECORDER_KEY, RECORDER_SECRET_PREFIX, held_collections
from daimon.core.key_home import SavedKey, copy_key
from daimon.core.stores.history import note_meeting_delivery
from daimon.core.stores.space_keys import CopyKeyUnreadable
from daimon.core.stores.tenants import get_tenant
from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import Response

if TYPE_CHECKING:
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.staged import StagedRoute

log = structlog.get_logger(__name__)

PATH: Final = "/webhooks/meetings"
MAX_BODY: Final = 1 << 20
WINDOW_SECONDS: Final = 5 * 60
SECRET_PREFIX: Final = RECORDER_SECRET_PREFIX
EVENT_TYPES: Final = frozenset(
    {
        "meeting.transcript.created",
        "video.transcript.created",
        "meeting.summary.created",
        "video.summary.created",
        "meeting.collection.added",
        "meeting.video.collection_available",
        "meeting.workspace_collection.added",
        "meeting.video.public_collection_available",
    }
)
"""The events that say a meeting changed."""

_BODY: Final = "meetings_webhook_body"
_DELIVERY: Final = "meetings_webhook_delivery"


def now() -> float:
    return time.time()


def routes(runtime: McpRuntime) -> tuple[StagedRoute, ...]:
    """The meetings route, served only where the history search switch is On."""
    from daimon.adapters.mcp.staged import StagedRoute  # the staged module imports this pack

    async def tenant_of(request: Request) -> uuid.UUID | None:
        return await _verified_workspace(runtime, request)

    async def endpoint(request: Request) -> Response:
        return await _record(runtime, request)

    return (StagedRoute(PATH, endpoint, tenant_of),)


async def _verified_workspace(runtime: McpRuntime, request: Request) -> uuid.UUID | None:
    """The workspace of a genuine delivery; None where the route is not there for the
    request (unknown workspace, no signing secret saved); a 413 or 401 for a body that is too
    big or is not genuine. The secret is read before the body."""
    try:
        workspace = uuid.UUID(request.query_params.get("workspace", ""))
    except ValueError:
        return None
    secret = await _signing_secret(runtime, workspace)
    if secret is None:
        return None
    body = await read_bounded(request)
    delivery_id = request.headers.get("svix-id", "")
    if not _genuine(secret, request, body, delivery_id):
        raise HTTPException(401)
    setattr(request.state, _BODY, body)
    setattr(request.state, _DELIVERY, delivery_id)
    return workspace


async def _signing_secret(runtime: McpRuntime, workspace: uuid.UUID) -> str | None:
    """The workspace's saved signing secret; None for an unknown workspace, one whose
    history search switch is not On (read first), one with no secret saved, or one whose
    saved secret can't be opened (logged as an error, answered as none)."""
    async with runtime.session_factory() as session:
        tenant = await get_tenant(session, workspace)
        if tenant is None or not await switch_on(session, tenant.id, "history_search"):
            return None
        try:
            found = await copy_key(session, tenant.id, RECORDER_KEY)
        except CopyKeyUnreadable:
            log.error("history.meetings_webhook_secret_unreadable", tenant_id=str(tenant.id))
            return None
    if not isinstance(found, SavedKey):
        return None
    secret = found.values.get("webhook_secret")
    return secret if isinstance(secret, str) and secret else None


async def read_bounded(request: Request) -> bytes:
    declared = request.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > MAX_BODY:
        raise HTTPException(413)
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > MAX_BODY:
            raise HTTPException(413)
        chunks.append(chunk)
    return b"".join(chunks)


def _genuine(secret: str, request: Request, body: bytes, delivery_id: str) -> bool:
    stamp = request.headers.get("svix-timestamp", "")
    signatures = request.headers.get("svix-signature", "")
    if not (delivery_id and stamp and signatures):
        return False
    try:
        sent_at = int(stamp)
        key = base64.b64decode(secret.removeprefix(SECRET_PREFIX), validate=True)
    except (ValueError, binascii.Error):
        return False
    if abs(now() - sent_at) > WINDOW_SECONDS:
        return False
    signed = f"{delivery_id}.{stamp}.".encode() + body
    expected = base64.b64encode(hmac.new(key, signed, hashlib.sha256).digest()).decode()
    matched = False
    for entry in signatures.split():
        version, _, value = entry.partition(",")
        if version == "v1" and hmac.compare_digest(value.encode(), expected.encode()):
            matched = True
    return matched


def _meeting_of(payload: object) -> tuple[str, str, str | None] | None:
    """The event type, meeting id and named collection (if any) of an accepted event, else
    None. An identifier that is not text (a boolean, a list, an object) makes the event
    unreadable: it records nothing."""
    if not isinstance(payload, dict):
        return None
    fields = cast("dict[str, Any]", payload)
    kind = fields.get("type")
    if not isinstance(kind, str) or kind not in EVENT_TYPES:
        return None
    data = fields.get("data")
    inner = cast("dict[str, Any]", data) if isinstance(data, dict) else {}
    meeting = fields.get("videoId") or inner.get("videoId")
    if not isinstance(meeting, str) or not meeting:
        return None
    named = fields.get("collectionId")
    if named is None or named == "":
        named = inner.get("collectionId")
    if named is None or named == "":
        return kind, meeting, None
    if isinstance(named, bool) or not isinstance(named, (str, int)):
        return None
    return kind, meeting, str(named)


async def _record(runtime: McpRuntime, request: Request) -> Response:
    """Note the meeting a verified delivery names. Every verified delivery is answered 204,
    so the sender does not retry one that records nothing."""
    try:
        found = _meeting_of(json.loads(getattr(request.state, _BODY)))
    except (ValueError, RecursionError):  # not JSON, or nested past what the parser takes
        found = None
    if found is None:
        return Response(status_code=204)
    kind, meeting, collection = found
    workspace = uuid.UUID(request.query_params["workspace"])
    async with runtime.session_factory() as session:
        held = await held_collections(session, workspace)
        new = False
        if held is not None:
            new = await note_meeting_delivery(
                session,
                tenant_id=workspace,
                delivery_id=getattr(request.state, _DELIVERY),
                meeting_id=meeting,
                collection=collection,
                held=held,
            )
        await session.commit()
    log.info("meetings_webhook.noted", workspace=str(workspace), event_type=kind, new=new)
    return Response(status_code=204)
