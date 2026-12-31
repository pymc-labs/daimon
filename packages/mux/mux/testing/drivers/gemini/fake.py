"""Offline scripted transport and storage, explicitly test-only; never SDK discovery."""

import asyncio
import io
import tarfile
from collections.abc import AsyncIterator, Iterable, Mapping
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import PurePosixPath

from pydantic import JsonValue

from mux.contracts.completions import CompletionEffort, CompletionResult
from mux.contracts.ids import Scope
from mux.drivers.gemini.storage import (
    ALL,
    Keys,
    Records,
    changes,
    records_of,
    rows_of,
    scoped,
    view,
)
from mux.drivers.gemini.transport import (
    MAX_LISTED_FILES,
    PATH_NOT_FOUND,
    EnvironmentEntry,
    EnvironmentListing,
    Object,
    OwnedStream,
    path_segment,
)
from mux.errors import ProviderError


class FakeCompletions:
    """The no-tool generate-content edge, with the exact completion call recorded."""

    def __init__(self, results: list[CompletionResult | ProviderError]) -> None:
        self.results = results
        self.calls: list[tuple[Scope, str, str, str, int, CompletionEffort | None]] = []
        self.entered = asyncio.Event()
        self.release: asyncio.Event | None = None

    async def complete(
        self,
        scope: Scope,
        model: str,
        system: str,
        prompt: str,
        max_tokens: int,
        effort: CompletionEffort | None = None,
    ) -> CompletionResult:
        self.calls.append((scope, model, system, prompt, max_tokens, effort))
        self.entered.set()
        if self.release is not None:
            await self.release.wait()
        result = self.results.pop(0)
        if isinstance(result, ProviderError):
            raise result
        return result


class MemoryStorage:
    """Test-only transactional storage; retained data survives a driver restart.

    One blob, seen through the same strict `view` as row storage, so a driver test
    catches a transaction that touches a row its keys do not name.
    """

    def __init__(self) -> None:
        self._records = Records()
        self._lock = asyncio.Lock()

    @asynccontextmanager
    async def transaction(
        self, keys: Keys = ALL, *, after_dispatch: bool = False
    ) -> AsyncIterator[Records]:
        async with self._lock:
            rows = rows_of(self._records)
            loaded, resolved = scoped(rows, keys)
            records = view(loaded, resolved)
            yield records
            written = changes(records, loaded, resolved)
            for key in written.deletes:
                del rows[key]
            rows.update(written.upserts)
            self._records = records_of(rows)

    @asynccontextmanager
    async def read(self, keys: Keys = ALL) -> AsyncIterator[Records]:
        """The last committed records, without waiting for a writer; never saved."""
        loaded, resolved = scoped(rows_of(deepcopy(self._records)), keys)
        yield view(loaded, resolved, copy_rows=False)


@dataclass(frozen=True)
class FakeFile:
    """A workspace entry: its bytes, only their number, or None for a link, which the API
    lists as a file with neither size nor type (observed)."""

    content: bytes | int | None
    modified: str

    @property
    def size(self) -> int | None:
        return len(self.content) if isinstance(self.content, bytes) else self.content


class FakeTransport:
    def __init__(self) -> None:
        self.requests: list[Object] = []
        self.responses: list[Object | ProviderError] = []
        self.saved: dict[str, Object] = {}
        self.reads: dict[str, list[Object | ProviderError]] = {}
        self.read_requests: list[str] = []
        self.streams: dict[str, list[Object]] = {}
        self.cancelled: list[str] = []
        self.stream_closed = False
        # Runs whose stream stays open after its last event, as while a run works.
        self.held_streams: set[str] = set()
        self.attached: set[str] = set()
        # Each environment's workspace folder as the agent left it, or what reading it raises.
        self.workspaces: dict[str, dict[str, FakeFile] | ProviderError] = {}
        self.listed: list[str] = []
        self.opened: list[str] = []
        self.bytes_read = 0
        self._stamp = datetime(2026, 12, 25, tzinfo=UTC)
        # Environments made before any interaction: config and files (path -> size).
        self.environments: dict[str, Object] = {}
        self.environment_files: dict[str, dict[str, int]] = {}
        self.uploads: list[tuple[str, str, bool]] = []
        self.upload_errors: list[ProviderError] = []
        self.deleted_environments: list[str] = []
        self.deleted_interactions: list[str] = []
        self.delete_errors: dict[tuple[str, str], list[ProviderError]] = {}

    async def create_environment(self, config: Mapping[str, JsonValue]) -> str:
        if "type" in config:  # observed 2026-12-25: only an interaction's inline one has a type
            raise ProviderError("invalid_request", retryable=False, native_error_code="http_400")
        id_ = f"environment-{len(self.environments) + 1}"
        self.environments[id_] = deepcopy(dict(config))
        self.environment_files[id_] = {}
        return id_

    async def create_self_hosted_environment(self) -> tuple[str, str]:
        id_ = await self.create_environment({"mode": "self_hosted"})
        return id_, f"key-{id_}"

    async def upload_archive(
        self, environment_id: str, path: str, archive: bytes, *, overwrite: bool
    ) -> None:
        path_segment(environment_id, "an environment")
        self.uploads.append((environment_id, path, overwrite))
        if self.upload_errors:
            raise self.upload_errors.pop(0)
        files = self.environment_files.get(environment_id)
        if files is None:
            raise ProviderError("not_found", retryable=False)
        with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as tar:
            new = {f"{path}/{m.name}": m.size for m in tar.getmembers() if m.isfile()}
        if not overwrite and set(new) & set(files):
            raise ProviderError("conflict", retryable=False, native_error_code="http_409")
        files.update(new)

    def leave(
        self,
        environment_id: str,
        files: Mapping[str, bytes | int],
        links: Iterable[str] = (),
        *,
        renew_stamps: bool = False,
    ) -> None:
        """The workspace folder now holds exactly these. A file with the bytes it had keeps
        its stamp, as observed after a resume, unless `renew_stamps`.
        A number stands for a file of that many zero bytes."""
        before = self.workspaces.get(environment_id)
        self._stamp += timedelta(seconds=1)
        now = self._stamp.isoformat().replace("+00:00", "Z")
        left: dict[str, FakeFile] = {}
        for path, content in (*files.items(), *((link, None) for link in links)):
            old = before.get(path) if isinstance(before, dict) else None
            kept = old is not None and old.content == content and not renew_stamps
            left[path] = old if old is not None and kept else FakeFile(content, now)
        self.workspaces[environment_id] = left

    async def list_files(self, environment_id: str, path: str) -> EnvironmentListing:
        path_segment(environment_id, "an environment")
        if path.split("/")[0] != "workspace":  # what `upload_archive` placed
            uploaded = self.environment_files.get(environment_id)
            if uploaded is None:
                raise ProviderError("not_found", retryable=False)
            return EnvironmentListing(
                tuple(
                    EnvironmentEntry(k.removeprefix(path + "/"), False, v, "")
                    for k, v in uploaded.items()
                    if k.startswith(path + "/")
                )
            )
        self.listed.append(path)
        prefix = f"{path}/"
        under = {
            f"workspace/{name}".removeprefix(prefix): file
            for name, file in self._workspace(environment_id).items()
            if f"workspace/{name}".startswith(prefix)
        }
        if not under:
            # Observed: an agent that used no tool has no workspace folder.
            raise ProviderError("not_found", retryable=False, native_code=PATH_NOT_FOUND)
        files = [
            EnvironmentEntry(name, False, file.size, file.modified) for name, file in under.items()
        ]
        shown = files[:MAX_LISTED_FILES]
        parents = {str(parent) for file in shown for parent in PurePosixPath(file.path).parents}
        return EnvironmentListing(
            (
                *(EnvironmentEntry(name, True, None, "") for name in sorted(parents - {"."})),
                *shown,
            ),
            stopped=len(files) > MAX_LISTED_FILES,
        )

    async def open_file(self, environment_id: str, path: str) -> AsyncIterator[bytes]:
        path_segment(environment_id, "an environment")
        self.opened.append(path)
        file = self._workspace(environment_id).get(path.removeprefix("workspace/"))
        if file is None or file.size is None:
            raise ProviderError("not_found", retryable=False, native_code=PATH_NOT_FOUND)
        size, content = file.size, file.content

        async def body() -> AsyncIterator[bytes]:
            for start in range(0, size, 65536):
                length = min(65536, size - start)
                self.bytes_read += length
                yield (
                    content[start : start + length] if isinstance(content, bytes) else bytes(length)
                )

        return body()

    def _workspace(self, environment_id: str) -> dict[str, FakeFile]:
        found = self.workspaces.get(environment_id)
        if found is None:
            raise AssertionError("unscripted workspace read")
        if isinstance(found, ProviderError):
            raise found
        return found

    async def see_environment(self, environment_id: str) -> None:
        path_segment(environment_id, "an environment")
        if environment_id not in self.environment_files:
            raise ProviderError("not_found", retryable=False)

    async def delete_environment(self, environment_id: str) -> None:
        path_segment(environment_id, "an environment")
        self.deleted_environments.append(environment_id)
        if errors := self.delete_errors.get(("environment", environment_id)):
            raise errors.pop(0)
        if self.environment_files.pop(environment_id, None) is None:
            raise ProviderError("not_found", retryable=False)

    async def create(self, request: Mapping[str, JsonValue]) -> Object:
        self.requests.append(deepcopy(dict(request)))
        if not self.responses:
            raise AssertionError("unscripted provider mutation")
        response = self.responses.pop(0)
        if isinstance(response, ProviderError):
            raise response
        self.saved[str(response["id"])] = deepcopy(response)
        return deepcopy(response)

    async def get(self, interaction_id: str) -> Object:
        path_segment(interaction_id, "a stored run")
        self.read_requests.append(interaction_id)
        queued = self.reads.get(interaction_id)
        if queued:
            response = queued.pop(0)
            if isinstance(response, ProviderError):
                raise response
            self.saved[interaction_id] = deepcopy(response)
        if interaction_id not in self.saved:
            raise ProviderError("not_found", retryable=False)
        return deepcopy(self.saved[interaction_id])

    async def delete_interaction(self, interaction_id: str) -> None:
        path_segment(interaction_id, "a stored run")
        self.deleted_interactions.append(interaction_id)
        if errors := self.delete_errors.get(("interaction", interaction_id)):
            raise errors.pop(0)
        if self.saved.pop(interaction_id, None) is None:
            raise ProviderError("not_found", retryable=False)

    async def cancel(self, interaction_id: str) -> Object:
        path_segment(interaction_id, "a stored run")
        if interaction_id in self.attached:  # observed 2026-12-25
            raise ProviderError("invalid_request", retryable=False, native_error_code="http_400")
        self.cancelled.append(interaction_id)
        # Observed (probe: cancel and stream shapes, 31 Dec): the whole run, with its status.
        return await self.get(interaction_id)

    async def open_stream(
        self, interaction_id: str, *, after: str | None = None
    ) -> AsyncIterator[Object]:
        path_segment(interaction_id, "a stored run")

        async def events() -> AsyncIterator[Object]:
            try:
                skipping = after is not None
                for raw in self.streams.get(interaction_id, []):
                    if skipping:
                        if raw.get("event_id") == after:
                            skipping = False
                        continue
                    yield deepcopy(raw)
                if interaction_id in self.held_streams:
                    self.attached.add(interaction_id)
                    await asyncio.Event().wait()
            finally:
                self.stream_closed = True
                self.attached.discard(interaction_id)

        async def close() -> None:
            self.stream_closed = True

        return OwnedStream(events(), close)
