"""Record a file a platform already delivered, for the count of what lands on readers.

Slack and Teams record each output they deliver and do nothing more: Slack cannot
change the files on a message, and a Teams channel keeps versions in SharePoint. The
record comes after the delivery and can never undo or repeat it, so a failure is
logged and dropped. Discord records under its conversation lock instead, because it
also folds older copies (`daimon.adapters.discord.document_versions`).
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

import structlog
from daimon.core.document_versions import delivered_document_key
from daimon.core.output_delivery import DeliverableFile
from daimon.core.stores.delivered_files import NewDelivery, record_delivery
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

RECORD_TIMEOUT_S = 30.0
"""A record that takes longer is dropped: it must never hold a sweep or a task for long."""


async def record_delivered(
    sessions: async_sessionmaker[AsyncSession] | None,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    session_id: str,
    delivery_batch: uuid.UUID,
    filename: str,
    shown: str,
    content_type: str,
    size_bytes: int,
    requester_id: str | None = None,
    message_id: str | None = None,
    attachment_id: str | None = None,
) -> None:
    """Record one delivered output; never raises, since the file already landed.

    `filename` is the name the agent gave the file and `shown` the name people see;
    the document key reads both (`delivered_document_key`).
    """
    if sessions is None:
        return
    try:
        async with asyncio.timeout(RECORD_TIMEOUT_S), sessions() as session, session.begin():
            await record_delivery(
                session,
                NewDelivery(
                    tenant_id=tenant_id,
                    platform=platform,
                    channel_id=channel_id,
                    session_id=session_id,
                    delivery_batch=delivery_batch,
                    filename=shown,
                    document_key=delivered_document_key(filename, shown),
                    content_type=content_type,
                    size_bytes=size_bytes,
                    delivered_at=datetime.now(UTC),
                    message_id=message_id,
                    attachment_id=attachment_id,
                    requester_id=requester_id,
                ),
            )
    except Exception as exc:  # named boundary: the delivery stands whatever the record does
        log.warning(
            "output_delivery.record_failed",
            platform=platform,
            session_id=session_id,
            error_type=type(exc).__name__,
        )


@dataclass(frozen=True)
class _Landed:
    filename: str
    shown: str
    content_type: str
    size_bytes: int
    message_id: str | None
    attachment_id: str | None


class SweepDeliveries:
    """The files one sweep delivered into one conversation, recorded once it is over.

    `landed` notes a file as it is delivered; `record` writes them all after the sweep
    cleared their listing entries, so a slow or failed write never holds a file listed.
    One instance is one `delivery_batch`.
    """

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession] | None,
        *,
        tenant_id: uuid.UUID,
        platform: str,
        channel_id: str,
        session_id: str,
        requester_id: str | None = None,
    ) -> None:
        self._sessions = sessions
        self._tenant_id = tenant_id
        self._platform = platform
        self._channel_id = channel_id
        self._session_id = session_id
        self._requester_id = requester_id
        self.batch = uuid.uuid4()
        self._landed: list[_Landed] = []

    def landed(
        self,
        file: DeliverableFile,
        shown: str,
        *,
        message_id: str | None = None,
        attachment_id: str | None = None,
    ) -> None:
        self._landed.append(
            _Landed(
                file.filename, shown, file.mime_type, file.size_bytes, message_id, attachment_id
            )
        )

    async def record(self) -> None:
        """Record each delivered file; never raises."""
        landed, self._landed = self._landed, []
        for item in landed:
            await record_delivered(
                self._sessions,
                tenant_id=self._tenant_id,
                platform=self._platform,
                channel_id=self._channel_id,
                session_id=self._session_id,
                delivery_batch=self.batch,
                filename=item.filename,
                shown=item.shown,
                content_type=item.content_type,
                size_bytes=item.size_bytes,
                requester_id=self._requester_id,
                message_id=item.message_id,
                attachment_id=item.attachment_id,
            )
