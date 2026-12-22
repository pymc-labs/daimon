"""Async store for file_uploads — chat attachments staged by the agent.

Two-step by design. `create_upload` mints an empty row plus a single-use
capability token; the agent's sandbox PUTs the bytes against that token, and
`store_upload_content` fills the row and burns the token. The bytes therefore
never pass through the model's token stream, which is what makes byte-exact
delivery possible at all.

No try/except anywhere in this module — exceptions propagate to the adapter
boundary. Callers own the transaction; every write ends with `await
session.flush()`.
"""

from __future__ import annotations

import secrets
import uuid
from collections.abc import Collection, Sequence
from datetime import datetime, timedelta
from typing import Any, cast

from daimon.core._models import AgentChatConversation, FileUpload, WebMessage, WorkflowRun
from daimon.core.stores.domain import FileUploadRow, UploadedFile
from daimon.core.stores.retention import Position
from sqlalchemy import (
    CursorResult,
    Select,
    Text,
    and_,
    delete,
    func,
    literal_column,
    or_,
    select,
    update,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

# Matches Discord's per-file upload ceiling — a larger row could never be
# delivered, so it is refused at the door rather than after the transfer.
MAX_UPLOAD_BYTES = 24_000_000

# How long a minted upload stays usable. Long enough for a sandbox to render a
# figure and curl it up; short enough that abandoned mints do not accumulate.
UPLOAD_TTL = timedelta(minutes=30)

_HANDLE_BYTES = 8
_TOKEN_BYTES = 24


class UploadTooLargeError(Exception):
    """Raised when a PUT body exceeds `MAX_UPLOAD_BYTES`."""


async def create_upload(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    title: str,
    display_filename: str,
    content_type: str,
    now: datetime,
    person_id: uuid.UUID | None = None,
) -> tuple[FileUploadRow, str]:
    """Mint an empty upload row and return it with its single-use token.

    A web person's file carries `person_id`: only they may attach it, it counts toward
    their quota, and it goes with them.

    The token is returned to the caller once and never read back out of the
    row by anything except `store_upload_content`, which clears it.
    """
    upload_token = secrets.token_urlsafe(_TOKEN_BYTES)
    row = FileUpload(
        id=secrets.token_urlsafe(_HANDLE_BYTES),
        tenant_id=tenant_id,
        person_id=person_id,
        upload_token=upload_token,
        title=title,
        display_filename=display_filename,
        content_type=content_type,
        content=None,
        created_at=now,
    )
    session.add(row)
    await session.flush()
    return FileUploadRow.model_validate(row), upload_token


async def has_usable_upload_token(
    session: AsyncSession, *, upload_token: str, now: datetime
) -> bool:
    """Whether `store_upload_content` would take bytes for the token: known, unburnt, in time.

    Lets a route refuse an unknown caller before it reads their body.
    """
    created_at = await session.scalar(
        select(FileUpload.created_at).where(FileUpload.upload_token == upload_token)
    )
    return created_at is not None and created_at >= now - UPLOAD_TTL


async def store_upload_content(
    session: AsyncSession,
    *,
    upload_token: str,
    data: bytes,
    now: datetime,
) -> FileUploadRow | None:
    """Fill the row the token names and burn the token.

    Returns None when the token matches nothing, is already burnt, or has aged
    past `UPLOAD_TTL` — the caller cannot distinguish those, deliberately, since
    they are all "this token is not usable" to an unauthenticated PUT.
    """
    if len(data) > MAX_UPLOAD_BYTES:
        raise UploadTooLargeError(
            f"upload is {len(data)} bytes, over the {MAX_UPLOAD_BYTES} byte limit"
        )
    row = (
        await session.execute(select(FileUpload).where(FileUpload.upload_token == upload_token))
    ).scalar_one_or_none()
    if row is None or row.created_at < now - UPLOAD_TTL:
        return None
    row.content = data
    row.upload_token = None
    await session.flush()
    return FileUploadRow.model_validate(row)


async def get_upload(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    handle_id: str,
) -> FileUploadRow | None:
    """Read a staged upload by handle, scoped to the tenant that minted it.

    Tenant scoping is the whole authorization story here: a handle id is short
    and guessable enough that it must not be a bearer token across tenants.
    """
    row = (
        await session.execute(
            select(FileUpload).where(
                FileUpload.id == handle_id,
                FileUpload.tenant_id == tenant_id,
            )
        )
    ).scalar_one_or_none()
    return None if row is None else FileUploadRow.model_validate(row)


async def list_landed_uploads(
    session: AsyncSession, *, tenant_id: uuid.UUID, handle_ids: Collection[str]
) -> list[UploadedFile]:
    """The tenant's agent uploads among `handle_ids` whose bytes landed, without the bytes.

    A web person's file (`person_id` set) is private to them and never listed here.
    """
    rows = await session.execute(
        select(FileUpload.id, FileUpload.display_filename, func.octet_length(FileUpload.content))
        .where(
            FileUpload.tenant_id == tenant_id,
            FileUpload.person_id.is_(None),
            FileUpload.id.in_(list(handle_ids)),
            FileUpload.content.is_not(None),
        )
        .order_by(FileUpload.created_at, FileUpload.id)
    )
    return [UploadedFile(id=id_, name=name, size=size) for id_, name, size in rows]


async def get_person_upload(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    person_id: uuid.UUID,
    handle_id: str,
) -> FileUploadRow | None:
    """A landed upload that belongs to the web person, or None (another's, or not filled)."""
    row = (
        await session.execute(
            select(FileUpload).where(
                FileUpload.id == handle_id,
                FileUpload.tenant_id == tenant_id,
                FileUpload.person_id == person_id,
                FileUpload.content.is_not(None),
            )
        )
    ).scalar_one_or_none()
    return None if row is None else FileUploadRow.model_validate(row)


async def get_person_uploads(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    person_id: uuid.UUID,
    handle_ids: Sequence[str],
) -> dict[str, FileUploadRow]:
    """`get_person_upload` for several handles in one read; a missing one is absent."""
    if not handle_ids:
        return {}
    rows = await session.scalars(
        select(FileUpload).where(
            FileUpload.id.in_(list(handle_ids)),
            FileUpload.tenant_id == tenant_id,
            FileUpload.person_id == person_id,
            FileUpload.content.is_not(None),
        )
    )
    return {row.id: FileUploadRow.model_validate(row) for row in rows}


async def person_upload_bytes(session: AsyncSession, *, person_id: uuid.UUID) -> int:
    """The bytes of every file the web person holds."""
    total = await session.scalar(
        select(func.coalesce(func.sum(func.octet_length(FileUpload.content)), 0)).where(
            FileUpload.person_id == person_id
        )
    )
    return int(total or 0)


async def move_person_uploads(
    session: AsyncSession, *, from_person_id: uuid.UUID, to_person_id: uuid.UUID
) -> None:
    await session.execute(
        update(FileUpload)
        .where(FileUpload.person_id == from_person_id)
        .values(person_id=to_person_id)
    )


async def lock_person_uploads(session: AsyncSession, *, person_id: uuid.UUID) -> None:
    """Serialize one person's uploads until the transaction ends, so the quota holds."""
    key = func.hashtextextended(str(person_id), 0)
    await session.execute(select(func.pg_advisory_xact_lock(key)))


def _carrying_message() -> Select[tuple[uuid.UUID]]:
    """The messages that carry the file, as an attachment or as a reply's output."""
    handle = func.jsonb_build_object(literal_column("'id'"), FileUpload.id)
    carried = func.jsonb_build_array(handle)
    # Whole-column containment, so the GIN index on `blocks` answers it.
    return select(WebMessage.id).where(
        or_(
            WebMessage.blocks.op("@>")(
                func.jsonb_build_object(literal_column("'attachments'"), carried)
            ),
            WebMessage.blocks.op("@>")(func.jsonb_build_object(literal_column("'files'"), carried)),
        )
    )


async def delete_unreferenced_web_uploads(
    session: AsyncSession,
    *,
    person_id: uuid.UUID | None = None,
    handle_ids: Collection[str] | None = None,
    created_before: datetime | None = None,
) -> int:
    """Delete web files no message carries; returns how many.

    Narrowed to one person, to some handles, and to files made before a time.
    """
    unreferenced = ~_carrying_message().exists()
    conditions = [FileUpload.person_id.is_not(None), unreferenced]
    if person_id is not None:
        conditions.append(FileUpload.person_id == person_id)
    if handle_ids is not None:
        conditions.append(FileUpload.id.in_(list(handle_ids)))
    if created_before is not None:
        conditions.append(FileUpload.created_at < created_before)
    result = await session.execute(delete(FileUpload).where(and_(*conditions)))
    return cast(CursorResult[Any], result).rowcount


async def delete_stale_unowned_uploads(
    session: AsyncSession,
    *,
    created_before: datetime,
    limit: int,
    cursor: Position | None = None,
) -> int:
    """Delete up to `limit` files with no web person (MCP and tool uploads) made
    before the cutoff and carried by no message; returns how many. Routine outputs
    waiting on delivery keep their own 7-day rule.

    A file a message still carries stays, so with a `cursor` a batch starts after
    the last one deleted instead of reading those again. A workflow step's files live
    as long as their run, and an agent chat reply's charts as long as its conversation
    (retention's `delete_idle_agent_chats` or a person's purge).
    """
    chart_of = select(AgentChatConversation.id).where(
        AgentChatConversation.tenant_id == FileUpload.tenant_id,
        func.concat(AGENT_CHAT_OUTPUT_PREFIX, AgentChatConversation.id.cast(Text))
        == FileUpload.title,
    )
    stale = select(FileUpload.id).where(
        FileUpload.person_id.is_(None),
        FileUpload.created_at < created_before,
        FileUpload.title.is_distinct_from(ROUTINE_OUTPUT_TITLE),
        FileUpload.title.not_like(f"{WORKFLOW_OUTPUT_PREFIX}%"),
        ~chart_of.exists(),
        ~_carrying_message().exists(),
    )
    if cursor is not None and cursor.after is not None:
        stale = stale.where(FileUpload.created_at >= cursor.after)
    oldest = stale.order_by(FileUpload.created_at).limit(limit)
    result = await session.execute(
        delete(FileUpload)
        .where(FileUpload.id.in_(oldest))
        .returning(FileUpload.created_at)
        .execution_options(synchronize_session=False)  # As in `retention._delete_batch`.
    )
    gone = list(result.scalars())
    if cursor is not None and gone:
        cursor.after = max(gone)
    return len(gone)


#: The title of a provider routine's output staged for delivery (`routine_files`).
ROUTINE_OUTPUT_TITLE = "routine-output"
#: A provider workflow step's staged files: the prefix and the run's id, so they live and
#: die with the run (`delete_run_uploads`), not with a delivery.
WORKFLOW_OUTPUT_PREFIX = "workflow-output:"


def workflow_output_title(run_id: uuid.UUID) -> str:
    return f"{WORKFLOW_OUTPUT_PREFIX}{run_id}"


#: The charts of an agent chat conversation's newest reply on a provider other than Claude:
#: the prefix and the conversation's id, replaced by each turn, deleted on archive and swept
#: once the conversation is gone.
AGENT_CHAT_OUTPUT_PREFIX = "agent-chat-output:"


def agent_chat_output_title(conversation_id: uuid.UUID) -> str:
    return f"{AGENT_CHAT_OUTPUT_PREFIX}{conversation_id}"


async def list_titled_uploads(
    session: AsyncSession, *, tenant_id: uuid.UUID, title: str
) -> list[FileUploadRow]:
    """The tenant's agent uploads with `title`, with their bytes, oldest first."""
    rows = await session.scalars(
        select(FileUpload)
        .where(
            FileUpload.tenant_id == tenant_id,
            FileUpload.title == title,
            FileUpload.person_id.is_(None),
        )
        .order_by(FileUpload.created_at, FileUpload.id)
    )
    return [FileUploadRow.model_validate(row) for row in rows]


def is_staged_output(title: str) -> bool:
    return title == ROUTINE_OUTPUT_TITLE or title.startswith(WORKFLOW_OUTPUT_PREFIX)


async def delete_run_uploads(session: AsyncSession, *, runs: ColumnElement[bool]) -> None:
    """Delete the staged files of the workflow runs `runs` selects, before the runs go."""
    titles = select(func.concat(WORKFLOW_OUTPUT_PREFIX, WorkflowRun.id.cast(Text))).where(runs)
    await session.execute(delete(FileUpload).where(FileUpload.title.in_(titles)))


async def stage_upload(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    title: str,
    display_filename: str,
    content_type: str,
    content: bytes,
    now: datetime,
) -> str:
    """Store bytes the host already holds as a landed agent upload; return its handle."""
    if len(content) > MAX_UPLOAD_BYTES:
        raise UploadTooLargeError(
            f"upload is {len(content)} bytes, over the {MAX_UPLOAD_BYTES} byte limit"
        )
    row = FileUpload(
        id=secrets.token_urlsafe(_HANDLE_BYTES),
        tenant_id=tenant_id,
        title=title,
        display_filename=display_filename,
        content_type=content_type,
        content=content,
        created_at=now,
    )
    session.add(row)
    await session.flush()
    return row.id


async def delete_uploads(
    session: AsyncSession,
    *,
    title: str,
    tenant_id: uuid.UUID | None = None,
    handle_ids: Collection[str] | None = None,
    created_before: datetime | None = None,
) -> int:
    """Delete agent uploads with `title`, narrowed to a tenant's handles or an age; how many."""
    conditions = [FileUpload.title == title, FileUpload.person_id.is_(None)]
    if tenant_id is not None:
        conditions.append(FileUpload.tenant_id == tenant_id)
    if handle_ids is not None:
        conditions.append(FileUpload.id.in_(list(handle_ids)))
    if created_before is not None:
        conditions.append(FileUpload.created_at < created_before)
    result = await session.execute(delete(FileUpload).where(and_(*conditions)))
    return cast(CursorResult[Any], result).rowcount
