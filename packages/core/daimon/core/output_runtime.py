"""Where one session's output files live, per provider.

A runtime lists, reads and deletes the files an agent left for the user, on
whatever provider ran the session. The Anthropic runtime keeps the Files API
(the listing doubles as the delivery ledger); the others sit on the neutral
`Artifacts` port, whose Gemini driver keeps the ledger itself.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

import anthropic
import structlog
from anthropic import AsyncAnthropic
from daimon.core.channel_backend import backend_refusal_causes
from daimon.core.output_ports_compat import (
    delete_output_record,
    list_output_records,
    read_output_record,
)
from mux.contracts.ids import PageRequest, ResourceRef, Scope
from mux.contracts.ports import Artifacts, DismissesArtifacts
from mux.contracts.resources import in_outputs_folder
from mux.errors import ProviderError, UnsupportedCapability
from mux.profiles import chat_output_file_limit_for

_log = structlog.get_logger(__name__)

_PAGE_LIMIT = 200
# A listing that never ends is a driver fault; stop rather than spin.
_MAX_PAGES = 50


@dataclass(frozen=True)
class SessionOutput:
    """One downloadable file in a session's outputs."""

    id: str
    filename: str
    mime_type: str
    size_bytes: int
    max_read_bytes: int | None = None
    """The provider's own download limit; a larger file is never read."""
    carried_over: bool = False
    """In a workspace listing: an earlier turn made this file, or may have."""


Previews = Callable[[Mapping[str, str]], Mapping[str, str | None]]
"""From listed files, id to name: each that only pictures another, and that document's id."""


@dataclass(frozen=True)
class NewWork:
    """What one delivery offers, out of all the new files its session lists."""

    files: tuple[SessionOutput, ...]
    skipped: tuple[tuple[str, str], ...]
    held_back: tuple[SessionOutput, ...]
    """Work files beside the outputs folder that this delivery leaves out."""
    held_back_links: tuple[tuple[str, str], ...]
    deciding: frozenset[str]
    """The ids that held the rest back: once one arrives, the rest is not news."""
    pictures: Mapping[str, str | None]
    """Each preview's id, and its document's: it follows that one in `files`."""
    beside: frozenset[str]
    """The ids in `files` that are work files, with no part in the outputs folder."""


def _basename(path: str) -> str:
    return path.rsplit("/", 1)[-1]


def choose_new_work(
    runtime: OutputRuntime,
    listed: Sequence[SessionOutput],
    skipped: Sequence[tuple[str, str]],
    *,
    can_send: Callable[[SessionOutput], bool],
    made_now: Callable[[SessionOutput], bool],
    exclude_prefixes: tuple[str, ...],
    previews: Previews = lambda _: {},
) -> NewWork:
    """The outputs folder comes first where a listing covers the whole workspace.

    `listed` and `skipped` hold only what earlier deliveries did not: chat and steps know
    that in different ways, so the choice is made here and not in the listing. Only a file
    that can be sent decides: a link or an oversize file stays in the folder on every
    later turn, and must not hold back the files those turns make elsewhere.

    `made_now` tells what this delivery's own turns made. Only such a file holds others
    back or is held back: one carried over from an earlier delivery is sent, whatever is new.
    Names with one of `exclude_prefixes` are nobody's to send: they take no part.
    `previews` tells which files are only a picture of another. Beside a document that can
    be sent, such a file decides nothing: it goes or stays with that document.
    """
    kept: list[SessionOutput] = []
    for output in listed:
        if exclude_prefixes and _basename(output.filename).startswith(exclude_prefixes):
            # Left listed on purpose: the owner of this file deletes it.
            _log.info(
                "output_delivery.skipped_excluded",
                session_id=runtime.session_id,
                file_id=output.id,
                filename=output.filename,
            )
            continue
        kept.append(output)
    sendable = {m.id for m in kept if can_send(m)}
    pictured = previews({m.id: m.filename for m in kept if m.size_bytes})
    pictures = {id_: document for id_, document in pictured.items() if id_ in sendable}
    whole = isinstance(runtime, ArtifactOutputRuntime) and runtime.lists_workspace
    deciding = frozenset(
        m.id
        for m in kept
        if whole
        and in_outputs_folder(m.filename)
        and made_now(m)
        and can_send(m)
        and pictures.get(m.id) not in sendable
    )

    def unit(m: SessionOutput) -> str:
        return pictures.get(m.id) or m.id

    shared = {unit(m) for m in kept if in_outputs_folder(m.filename)}
    going = shared | {unit(m) for m in kept if not deciding or not made_now(m)}
    files = [m for m in kept if unit(m) in going]
    place = {m.id: index for index, m in enumerate(files)}
    files.sort(key=lambda m: (place[unit(m)], m.id in pictures))
    return NewWork(
        tuple(files),
        tuple(entry for entry in skipped if not deciding or in_outputs_folder(entry[0])),
        tuple(m for m in kept if unit(m) not in going),
        tuple(entry for entry in skipped if deciding and not in_outputs_folder(entry[0])),
        deciding,
        pictures,
        frozenset(m.id for m in files if unit(m) not in shared),
    )


class OutputRuntime(Protocol):
    """One session's outputs, bound to its provider and the turn's scope."""

    skipped_output_entries: tuple[tuple[str, str], ...] = ()

    @property
    def session_id(self) -> str: ...

    @property
    def settles(self) -> bool:
        """Whether the provider's listing lags a write, so one poll is not final."""
        ...

    async def list_outputs(self) -> tuple[SessionOutput, ...]: ...

    async def read_output(self, output_id: str) -> bytes: ...

    async def delete_output(self, output_id: str) -> None:
        """Remove a delivered entry; a missing one is fine, a failure is logged."""
        ...


class AnthropicOutputRuntime:
    settles = True
    skipped_output_entries: tuple[tuple[str, str], ...] = ()

    def __init__(self, client: AsyncAnthropic, session_id: str, *, scope: Scope) -> None:
        self._client = client
        self._scope = scope
        self.session_id = session_id

    async def list_outputs(self) -> tuple[SessionOutput, ...]:
        records = await list_output_records(
            self._client, self.session_id, all_pages=True, scope=self._scope
        )
        return tuple(
            SessionOutput(meta.id, meta.filename, meta.mime_type, meta.size_bytes)
            for meta in records
            if meta.downloadable is True
        )

    async def read_output(self, output_id: str) -> bytes:
        return await read_output_record(self._client, output_id, scope=self._scope)

    async def delete_output(self, output_id: str) -> None:
        try:
            await delete_output_record(self._client, output_id, scope=self._scope)
        except anthropic.NotFoundError:
            # An entry a concurrent sweep already removed is not an error.
            pass
        except anthropic.APIError as exc:
            _log.warning(
                "output_delivery.delete_failed",
                session_id=self.session_id,
                file_id=output_id,
                error=str(exc)[:300],
                causes=backend_refusal_causes(exc),
            )


class ArtifactOutputRuntime:
    """Any provider's session artifacts through the neutral port."""

    settles = False

    def __init__(
        self,
        artifacts: Artifacts,
        session: ResourceRef,
        *,
        scope: Scope,
        page_limit: int = _PAGE_LIMIT,
        max_pages: int = _MAX_PAGES,
    ) -> None:
        self._artifacts = artifacts
        self._session = session
        self._scope = scope
        self._refs: dict[str, ResourceRef] = {}
        self.session_id = session.id
        self.chat_file_limit = chat_output_file_limit_for(session.provider)
        self.lists_workspace = isinstance(artifacts, DismissesArtifacts)
        self._page_limit, self._max_pages = page_limit, max_pages
        self.listing_limit: int | None = None
        self.skipped_output_entries: tuple[tuple[str, str], ...] = ()

    async def list_outputs(self) -> tuple[SessionOutput, ...]:
        found: list[SessionOutput] = []
        self.skipped_output_entries = ()
        self.listing_limit = None
        cursor: str | None = None
        checked = 0
        started = time.monotonic()
        # Before the provider is asked: if listing ends the process, the log says where.
        _log.info("output_delivery.listing", session_id=self.session_id)
        for index in range(self._max_pages):
            page = await self._artifacts.list(
                self._scope, self._session, page=PageRequest(cursor=cursor, limit=self._page_limit)
            )
            if page.skipped_entries:
                self.skipped_output_entries += tuple(page.skipped_entries)
            if page.stopped_after is not None:
                self.listing_limit = page.stopped_after
            checked += len(page.data)
            for artifact in page.data:
                if artifact.size_bytes is None:
                    # Without a size the cap cannot apply and an empty file cannot be told apart.
                    _log.info("output_delivery.skipped_unsized", session_id=self.session_id)
                    continue
                self._refs[artifact.ref.id] = artifact.ref
                found.append(
                    SessionOutput(
                        artifact.ref.id,
                        artifact.filename,
                        artifact.media_type,
                        artifact.size_bytes,
                        artifact.max_download_bytes,
                        carried_over=self.lists_workspace and artifact.turn_id != page.turn_id,
                    )
                )
            if not page.has_more or page.next_cursor is None:
                break
            if index + 1 == self._max_pages:
                self.listing_limit = checked  # a driver may cap a page below what was asked
                break
            cursor = page.next_cursor
        _log.info(
            "output_delivery.listed",
            session_id=self.session_id,
            files=len(found),
            stopped_at=self.listing_limit,
            seconds=round(time.monotonic() - started, 1),
        )
        # A backlog must not use up a delivery's limit before the newest files.
        return tuple(sorted(found, key=lambda output: output.carried_over))

    async def read_output(self, output_id: str) -> bytes:
        chunks = [
            chunk async for chunk in self._artifacts.download(self._scope, self._ref(output_id))
        ]
        return b"".join(chunks)

    async def delete_output(self, output_id: str) -> None:
        from uuid import uuid4

        try:
            await self._artifacts.delete(self._scope, self._ref(output_id), key=uuid4().hex)
        except ProviderError as exc:
            if exc.category == "not_found":
                return
            self._delete_failed(output_id, exc)
        except UnsupportedCapability as exc:
            self._delete_failed(output_id, exc)

    async def dismiss_outputs(self, output_ids: Sequence[str]) -> None:
        """Leave these files out of later listings; a failure only offers them again."""
        if not output_ids or not isinstance(self._artifacts, DismissesArtifacts):
            return
        try:
            await self._artifacts.dismiss(
                self._scope, self._session, [self._ref(id_) for id_ in output_ids]
            )
        except Exception as exc:
            _log.warning(
                "output_delivery.dismiss_failed",
                session_id=self.session_id,
                count=len(output_ids),
                error=str(exc)[:300],
            )

    def _ref(self, output_id: str) -> ResourceRef:
        return self._refs[output_id]

    def _delete_failed(self, output_id: str, exc: Exception) -> None:
        _log.warning(
            "output_delivery.delete_failed",
            session_id=self.session_id,
            file_id=output_id,
            error=str(exc)[:300],
        )
