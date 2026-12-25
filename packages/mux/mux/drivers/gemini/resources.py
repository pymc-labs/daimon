"""Inline host catalogues and workspace files; no fictional native resources."""

import asyncio
import hashlib
import logging
import time
from collections.abc import AsyncGenerator, AsyncIterator, Iterable, Mapping, Sequence
from contextlib import aclosing
from dataclasses import replace
from uuid import uuid4

from mux.contracts.ids import Page, PageRequest, ResourceRef, Scope, SkillRef
from mux.contracts.receipts import DeletionReceipt
from mux.contracts.resources import (
    Artifact,
    Skill,
    SkillUpload,
    SkillVersion,
    in_outputs_folder,
)
from mux.drivers.gemini.bundles import (
    SKILL_SOURCE,
    fits_inline,
    mounted_files,
    owned_skill,
    upload_manifest,
    validate_bundle,
)
from mux.drivers.gemini.core import Base, now, page_values, refuse
from mux.drivers.gemini.skill_deployment import SkillBundlePublisher, validate_deployment
from mux.drivers.gemini.storage import (
    ACCOUNT,
    ArtifactRecord,
    Keys,
    Records,
    RowKey,
    SessionRecord,
    SkillRecord,
    Storage,
    WorkspaceFile,
    owner,
    session_key,
    session_keys,
)
from mux.drivers.gemini.transport import (
    PATH_NOT_FOUND,
    EnvironmentEntry,
    EnvironmentListing,
    Object,
    Transport,
    close_iterator,
    relative_path,
)
from mux.errors import ContinuityLost, OperationConflict, ProviderError, ScopeViolation
from mux.state.operations import request_digest

MAX_ARTIFACT_BYTES = 16 * 1024 * 1024
#: The environment folder the agent works in. The rest is the machine: its packages alone
#: are hundreds of megabytes.
WORKSPACE = "workspace"
LISTING_DEADLINE_S = 60.0
SLOW_LISTING_S = 10.0
#: What one listing reads to compare files whose stamp moved.
COMPARING_DEADLINE_S = 30.0
MAX_COMPARED_FILES = 20
MAX_COMPARED_BYTES = 32 * 1024 * 1024
log = logging.getLogger(__name__)
_NON_OUTPUT_FOLDERS = frozenset(
    {"node_modules", "__pycache__", "site-packages", "venv", "build", "dist", "target"}
)


def _tool_roots(paths: Iterable[str]) -> set[str]:
    """Cloned repositories and Python environments, by the entry that marks each. The
    workspace root itself is never one."""
    roots: set[str] = set()
    for path in paths:
        parts = path.split("/")
        if ".git" in parts:
            roots.add("/".join(parts[: parts.index(".git")]))
        elif parts[-1] == "pyvenv.cfg":
            roots.add("/".join(parts[:-1]))
    return roots - {""}


def _workspace_path(path: str, roots: set[str]) -> bool:
    """Outputs paths keep their contents but for caches and git's own files; other
    paths exclude hidden files and workspace clutter too."""
    parts = path.split("/")
    if not {"__pycache__", ".git"}.isdisjoint(parts):
        return False
    return in_outputs_folder(path) or not (
        any(part.startswith(".") for part in parts)
        or not _NON_OUTPUT_FOLDERS.isdisjoint(parts[:-1])
        or any(path.startswith(root + "/") for root in roots)
    )


def _earlier_turn_unlisted(record: SessionRecord) -> bool:
    """Whether a turn before this one may have left files no listing has seen: its listing
    failed, or the next message came first. A completed turn with no tool call left none."""
    roots = list(dict.fromkeys(record.interactions.values()))
    if record.root not in roots or record.listed_root == record.root:
        return False
    earlier = roots[: roots.index(record.root)]
    if record.listed_root in earlier:
        earlier = earlier[earlier.index(record.listed_root) + 1 :]
    without_files = {
        event.turn_id
        for event in record.events.values()
        if event.type == "session.turn_ended" and event.payload.get("outcome") == "completed"
    } - {event.turn_id for event in record.events.values() if event.type == "agent.tool_use"}
    return not without_files.issuperset(earlier)


type _Found = tuple[str, int, str]
"""A file a listing may offer: its workspace path, size and `modified` stamp."""


def _offered(
    entries: Iterable[EnvironmentEntry],
) -> tuple[list[_Found], tuple[tuple[str, str], ...]]:
    """The files a listing may offer, and the entries that are no plain files.
    Thousands of entries take a while: run it in a thread."""
    by_path = {entry.path: entry for entry in entries}
    roots = _tool_roots(by_path)
    files: list[_Found] = []
    skipped: list[tuple[str, str]] = []
    # The outputs folder first: a caller that stops early still gets what was put there.
    for path in sorted(by_path, key=lambda path: (not in_outputs_folder(path), path)):
        entry = by_path[path]
        if entry.folder or not _workspace_path(path, roots):
            continue
        if entry.size is not None and _plain(path):
            files.append((path, entry.size, entry.modified))
        else:
            skipped.append((path, "other"))
    return files, tuple(skipped)


def _plain(path: str) -> bool:
    try:
        return relative_path(path) == path
    except ValueError:
        return False


def _file_id(session: str, environment: str, path: str, file: WorkspaceFile) -> str:
    """Not the turn: an unchanged file keeps its id on every later turn."""
    return request_digest(
        {
            "session": session,
            "environment": environment,
            "path": path,
            "size": file.size,
            "modified": file.first,
        }
    )


def _workspace_name(filename: str) -> str:
    """The path of a file an open session listed before: named from the machine's root."""
    return filename.removeprefix(WORKSPACE + "/")


def _known_by_content(
    rows: Iterable[ArtifactRecord], session: ResourceRef
) -> dict[str, WorkspaceFile]:
    """What an open session already dealt with, from artifacts identified by content."""
    return {
        _workspace_name(row.artifact.filename): WorkspaceFile(
            row.artifact.size_bytes or 0, "", "", row.digest
        )
        # The newest last: it is what the file held when it was sent.
        for row in sorted(rows, key=lambda row: row.artifact.created_at)
        if row.artifact.session == session
    }


def delete_replay(records: Records, scope: Scope, key: str, digest: str) -> DeletionReceipt | None:
    operation = (*owner(scope), key)
    prior = records.deletions.get(operation)
    if prior is not None:
        if prior[0] != scope.principal_id:
            raise ScopeViolation(key, "operation belongs to another principal")
        if prior[1] != digest:
            raise OperationConflict(key)
        return prior[2]
    created = records.creations.get(operation)
    if created is not None:
        if created[0] != scope.principal_id:
            raise ScopeViolation(key, "operation belongs to another principal")
        raise OperationConflict(key)
    return None


class GeminiSkills(Base):
    def __init__(
        self,
        transport: Transport,
        storage: Storage,
        account_scope_id: str,
        *,
        publisher: SkillBundlePublisher | None = None,
        uploads: bool = False,
    ) -> None:
        super().__init__(transport, storage, account_scope_id)
        self._publisher = publisher
        # A bundle past the inline limits is uploaded at session start (GeminiSessions).
        self._uploads = uploads and publisher is None

    def _store(self, record: SkillRecord, version: str, bundle: SkillUpload) -> None:
        if self._uploads and not fits_inline(bundle):
            record.uploads[version] = upload_manifest(bundle)
        else:
            record.bundles[version] = bundle

    async def _deploy(
        self, scope: Scope, record: SkillRecord, version: str, bundle: SkillUpload
    ) -> None:
        if self._publisher is None or version in record.deployments:
            return
        deployment = await self._publisher.publish(
            scope, account_scope_id=self._account, version=version, bundle=bundle
        )
        validate_deployment(deployment, scope, self._account, version, bundle)
        record.deployments[version] = deployment

    async def create(self, scope: Scope, bundle: SkillUpload, *, key: str) -> Skill:
        version = validate_bundle(
            bundle, external=self._publisher is not None, upload=self._uploads
        )
        digest = request_digest({"kind": "skill", "account": self._account, "bundle": version})
        keys = Keys(lock=(ACCOUNT,), create=("skill",))
        async with self._storage.transaction(keys) as records:
            prior = self._creation(records, scope, key, digest)
            if prior is None:
                id_ = str(uuid4())
                ref = SkillRef(id=id_, version=version, digest=version, source=SKILL_SOURCE)
                skill = Skill(
                    id=id_,
                    display_title=bundle.display_title,
                    latest_version=ref,
                    source=SKILL_SOURCE,
                    created_at=now(),
                    native={
                        "deployment": "gcs_on_interaction"
                        if self._publisher is not None
                        else "upload_on_session"
                        if self._uploads and not fits_inline(bundle)
                        else "inline_on_interaction",
                        "provider_upload": False,
                    },
                )
                record = SkillRecord(owner(scope), self._account, skill)
                await self._deploy(scope, record, version, bundle)
                self._store(record, version, bundle)
                record.versions[version] = SkillVersion(
                    ref=ref, version=version, created_at=skill.created_at
                )
                records.skills[id_] = record
                records.creations[(*owner(scope), key)] = scope.principal_id, digest, id_
                return skill
        async with self._storage.read(Keys(read=(("skill", prior),))) as records:
            record = owned_skill(records, scope, self._account, prior)
            return record.skill.model_copy(
                update={
                    "latest_version": record.versions[version].ref,
                    "display_title": bundle.display_title,
                    "updated_at": None,
                }
            )

    async def publish_version(
        self, scope: Scope, skill_id: str, bundle: SkillUpload, *, key: str
    ) -> SkillVersion:
        version = validate_bundle(
            bundle, external=self._publisher is not None, upload=self._uploads
        )
        digest = request_digest(
            {
                "kind": "skill_version",
                "account": self._account,
                "skill": skill_id,
                "bundle": version,
            }
        )
        keys = Keys(lock=(ACCOUNT, ("skill", skill_id)))
        async with self._storage.transaction(keys) as records:
            record = owned_skill(records, scope, self._account, skill_id)
            prior = self._creation(records, scope, key, digest)
            if prior is not None:
                return record.versions[prior]
            ref = SkillRef(id=skill_id, version=version, digest=version, source=SKILL_SOURCE)
            item = record.versions.get(version) or SkillVersion(
                ref=ref, version=version, created_at=now()
            )
            await self._deploy(scope, record, version, bundle)
            self._store(record, version, bundle)
            record.versions[version] = item
            record.skill = record.skill.model_copy(
                update={
                    "latest_version": ref,
                    "display_title": bundle.display_title,
                    "updated_at": now(),
                }
            )
            records.creations[(*owner(scope), key)] = scope.principal_id, digest, version
            return item

    async def retrieve(self, scope: Scope, skill_id: str) -> Skill:
        async with self._storage.read(Keys(read=(("skill", skill_id),))) as records:
            return owned_skill(records, scope, self._account, skill_id).skill

    async def list(self, scope: Scope, *, page: PageRequest) -> Page[Skill]:
        async with self._storage.read(Keys(scan=("skill",))) as records:
            return page_values(
                [
                    r.skill
                    for r in records.skills.values()
                    if r.owner == owner(scope) and r.account_scope_id == self._account
                ],
                page,
            )

    async def delete(self, scope: Scope, skill_id: str, *, key: str) -> DeletionReceipt:
        digest = request_digest(
            {"kind": "skill_delete", "account": self._account, "skill": skill_id}
        )
        keys = Keys(lock=(ACCOUNT, ("skill", skill_id)), scan=("agent",))
        async with self._storage.transaction(keys) as records:
            prior = delete_replay(records, scope, key, digest)
            if prior is not None:
                return prior
            owned_skill(records, scope, self._account, skill_id)
            if any(
                a.ref.tenant_id == scope.tenant_id
                and a.ref.account_id == scope.account_id
                and a.ref.account_scope_id == self._account
                and any(pin.id == skill_id for pin in a.spec.skills or ())
                for a in records.agents.values()
            ):
                raise ProviderError("conflict", retryable=False, native_code="skill_in_use")
            del records.skills[skill_id]
            receipt = DeletionReceipt(
                operation_id=key, deleted=(self._ref(scope, skill_id, "skill"),)
            )
            records.deletions[(*owner(scope), key)] = scope.principal_id, digest, receipt
            return receipt


def _remembered(
    before: Mapping[str, WorkspaceFile], files: dict[str, WorkspaceFile], stopped: bool
) -> dict[str, WorkspaceFile]:
    """The files to save: those listed now, and of the others the ones that were read, or
    all when the listing stopped early. Keeps a hash saved since `files` was read, and the
    order of `files`, which is the queue for comparisons."""
    kept = {
        path: old for path, old in before.items() if path not in files and (stopped or old.sha256)
    }
    for path, file in files.items():
        old = before.get(path)
        if file.sha256 is None and old is not None and old[:3] == file[:3]:
            file = old
        kept[path] = file
    return kept


class GeminiArtifacts(Base):
    def _artifact(self, records: Records, scope: Scope, ref: ResourceRef) -> ArtifactRecord:
        self._check(scope, ref, "artifact")
        record = records.artifacts.get(ref.id)
        if record is None or record.artifact.ref != ref:
            raise ScopeViolation(ref.id, "no owned artifact record")
        return record

    async def upload(
        self, scope: Scope, body: AsyncIterator[bytes], *, filename: str, media_type: str, key: str
    ) -> Artifact:
        if not filename or not media_type:
            raise ValueError("artifact filename and media type must be nonempty")
        data = bytearray()
        try:
            async for chunk in body:
                if len(data) + len(chunk) > MAX_ARTIFACT_BYTES:
                    raise ProviderError(
                        "invalid_request", retryable=False, native_code="artifact_too_large"
                    )
                data.extend(chunk)
        finally:
            await close_iterator(body)
        contents = bytes(data)
        sha = hashlib.sha256(contents).hexdigest()
        digest = request_digest(
            {
                "kind": "artifact_upload",
                "account": self._account,
                "filename": filename,
                "media_type": media_type,
                "sha256": sha,
            }
        )
        async with self._storage.transaction(
            Keys(lock=(ACCOUNT,), create=("artifact",))
        ) as records:
            prior = self._creation(records, scope, key, digest)
            if prior is None:
                id_ = str(uuid4())
                artifact = Artifact(
                    ref=self._ref(scope, id_, "artifact"),
                    filename=filename,
                    media_type=media_type,
                    size_bytes=len(contents),
                    created_at=now(),
                    native={"storage": "host_inline"},
                )
                records.artifacts[id_] = ArtifactRecord(artifact, sha, contents)
                records.creations[(*owner(scope), key)] = scope.principal_id, digest, id_
                return artifact
        return await self.retrieve(scope, self._ref(scope, prior, "artifact"))

    async def retrieve(self, scope: Scope, ref: ResourceRef) -> Artifact:
        async with self._storage.read(Keys(read=(("artifact", ref.id),))) as records:
            return self._artifact(records, scope, ref).artifact

    async def _entries(self, environment: str, binding: str) -> tuple[EnvironmentListing, int]:
        """The workspace folder's entries, and how many files were checked."""

        async def under(path: str) -> EnvironmentListing:
            try:
                return await self._transport.list_files(environment, path)
            except ProviderError as exc:
                if exc.category != "not_found":
                    raise
                if exc.native_code == PATH_NOT_FOUND:
                    return EnvironmentListing(())  # no tool made the folder yet
                raise ContinuityLost(binding, ("Gemini workspace is gone.",)) from None

        started = time.monotonic()
        try:
            async with asyncio.timeout(LISTING_DEADLINE_S):
                whole = await under(WORKSPACE)
                checked = len(whole.sizes)
                if whole.stopped:
                    # A notice tells the person to use this folder, so it is always checked.
                    outputs = await under(f"{WORKSPACE}/outputs")
                    whole = EnvironmentListing(
                        (
                            *whole.entries,
                            *(replace(e, path=f"outputs/{e.path}") for e in outputs.entries),
                        ),
                        stopped=True,
                    )
        except TimeoutError:
            raise ProviderError(
                "transient_network", retryable=True, native_code="file_list_timeout"
            ) from None
        seconds = time.monotonic() - started
        if whole.stopped or seconds > SLOW_LISTING_S:
            log.warning(
                "gemini_workspace_listed files=%d stopped=%s seconds=%.1f",
                checked,
                whole.stopped,
                seconds,
            )
        return whole, checked

    async def _file(
        self, environment: str, path: str, size: int, binding: str
    ) -> AsyncGenerator[bytes]:
        """One workspace file as it arrives. Stops once it passes the size it was listed
        with, which a caller has checked against its own limit."""
        try:
            source = await self._transport.open_file(environment, f"{WORKSPACE}/{path}")
        except ProviderError as exc:
            if exc.category != "not_found":
                raise
            if exc.native_code == PATH_NOT_FOUND:
                raise ProviderError(
                    "not_found", retryable=False, native_code="artifact_unavailable"
                ) from None
            raise ContinuityLost(binding, ("Gemini workspace is gone.",)) from None
        received = 0
        try:
            async for chunk in source:
                received += len(chunk)
                if received > size:
                    break
                yield chunk
        finally:
            await close_iterator(source)
        if received != size:
            raise ProviderError("conflict", retryable=False, native_code="artifact_changed")

    async def _digest(
        self, environment: str, path: str, size: int, binding: str, deadline: float
    ) -> str | None:
        """A file's hash, never held whole. None: it could not be read as listed."""
        digest = hashlib.sha256()
        try:
            async with asyncio.timeout_at(deadline):
                async for chunk in self._file(environment, path, size, binding):
                    digest.update(chunk)
        except (ProviderError, TimeoutError) as exc:
            log.warning("gemini_file_not_compared error=%s", type(exc).__name__)
            return None
        return digest.hexdigest()

    async def _same_files(
        self,
        environment: str,
        found: list[_Found],
        known: Mapping[str, WorkspaceFile],
        inputs: Mapping[str, tuple[int, str]],
        binding: str,
        turn: str,
    ) -> tuple[dict[str, WorkspaceFile], set[str]]:
        """Each found file as this session knows it, and the paths that are still the
        mounted input.

        `known` is a queue: the file that waited longest for a comparison is first, then
        the new ones, and what is compared now goes last, so every file's turn comes.

        A size and stamp as before is the same file. Where only the stamp moved, the file
        was rewritten, or the environment renewed every stamp as it resumed: it kept them
        when this was measured (2026-12-25), but Google does not promise it. A file whose
        hash is known is read and compared, within the bounds; what a bound or a failed
        read leaves over waits for the next listing. Any other counts as rewritten only if
        some file did keep its stamp. A missing stamp shows neither.
        """
        stamps_hold = any(
            modified and (old := known.get(path)) is not None and old[:2] == (size, modified)
            for path, size, modified in found
        )
        deadline = asyncio.get_running_loop().time() + COMPARING_DEADLINE_S
        files: dict[str, WorkspaceFile] = {}
        mounted: set[str] = set()
        compared: set[str] = set()
        compared_bytes = waiting = 0
        place = {path: index for index, path in enumerate(known)}
        for path, size, modified in sorted(found, key=lambda file: place.get(file[0], -1)):
            old = known.get(path)
            if old is not None and old.size != size:
                old = None
            if old is not None and modified and old.modified == modified:
                files[path] = old
                continue
            source = inputs.get(path)
            if old is not None:
                expected = old.sha256
            else:
                expected = source[1] if source is not None and source[0] == size else None
            digest = None
            comparable = expected is not None and size <= MAX_COMPARED_BYTES
            if (
                comparable
                and len(compared) < MAX_COMPARED_FILES
                and compared_bytes + size <= MAX_COMPARED_BYTES
                and asyncio.get_running_loop().time() < deadline
            ):
                compared.add(path)
                compared_bytes += size
                digest = await self._digest(environment, path, size, binding, deadline)
            new = WorkspaceFile(size, modified, modified or f"{turn}:{digest or ''}", digest)
            if digest is not None:
                if digest != expected:
                    files[path] = new
                elif old is not None:
                    files[path] = old._replace(modified=modified)
                else:
                    files[path] = new
                    mounted.add(path)
            elif comparable and (old is None or not old.modified or not stamps_hold):
                waiting += 1
                if old is not None:
                    # No stamp: the next listing compares it, whatever other stamps say.
                    files[path] = old._replace(modified="")
            elif old is None or (old.modified and stamps_hold):
                files[path] = new
            else:
                files[path] = old._replace(modified=modified)
        if waiting:
            log.warning("gemini_files_wait_for_comparison files=%d", waiting)
        queue = sorted(files, key=lambda path: (path in compared, path not in known))
        return {path: files[path] for path in queue}, mounted

    async def list(
        self, scope: Scope, session: ResourceRef, *, page: PageRequest, turn_id: str | None = None
    ) -> Page[Artifact]:
        order = page.order or "asc"
        skipped: tuple[tuple[str, str], ...] = ()
        stopped_after: int | None = None
        if page.cursor is None:
            async with self._storage.read(session_keys(session.id)) as records:
                record = self._record(records, scope, session)
                env, root, binding = record.environment_id, record.root, record.session.binding.id
                if env is None and record.current is not None:
                    raise ContinuityLost(
                        binding, ("Gemini did not identify the existing workspace.",)
                    )
                placed, known = frozenset(record.placed), record.files
                mounts = mounted_files(record.request.get("environment"))
                # Thousands of delivered files need no lookup of their own below.
                delivered = frozenset(records.delivered_artifacts)
            if turn_id is not None and turn_id != root:
                refuse("historical_workspace_snapshot")
            by_content = known is None
            if known is None:
                async with self._storage.read(
                    Keys(read=tuple(("artifact", id_) for id_ in delivered))
                ) as records:
                    rows = [records.artifacts.get(id_) for id_ in delivered]
                known = _known_by_content((row for row in rows if row is not None), session)
            listing, checked = (
                (EnvironmentListing(()), 0) if env is None else await self._entries(env, binding)
            )
            stopped_after = checked if listing.stopped else None
            found, skipped = await asyncio.to_thread(_offered, listing.entries)

            def ours(path: str) -> bool:
                return path in placed or mounts.in_folder(path)

            def offered(path: str) -> bool:
                # What marks a clone or a Python environment may lie past the bound.
                return not ours(path) and (not listing.stopped or in_outputs_folder(path))

            found = [file for file in found if offered(file[0])]
            skipped = tuple(e for e in skipped if offered(e[0]) and e[0] not in mounts.inputs)
            files, mounted = await self._same_files(
                env or "", found, known, mounts.inputs, binding, root or ""
            )
            ids_of = await asyncio.to_thread(
                lambda: {p: _file_id(session.id, env or "", p, file) for p, file in files.items()}
            )
            # Already dealt with: an input as it was mounted, and under another id what an
            # open session delivered before.
            settled = {
                ids_of[path]
                for path, file in files.items()
                if path in mounted
                or (
                    by_content
                    and path in known
                    and file == known[path]._replace(modified=file.modified)
                )
            }
            candidates = {
                path: files[path]
                for path, _, _ in found
                if path in files and ids_of[path] not in delivered and ids_of[path] not in settled
            }
            ids: list[str] = []
            keys = Keys(
                lock=(session_key(session.id),),
                read=tuple(("artifact", ids_of[path]) for path in candidates),
                create=("artifact",),
            )
            async with self._storage.transaction(keys) as records:
                current = self._record(records, scope, session)
                if (current.environment_id, current.root) != (env, root):
                    raise ProviderError(
                        "conflict", retryable=False, native_code="snapshot_turn_changed"
                    )
                records.delivered_artifacts.update(dict.fromkeys(settled, session.id))
                # Again, as of now: a private file may have been placed while this ran.
                new = [
                    (path, ids_of[path], file)
                    for path, file in candidates.items()
                    if path not in current.placed
                    and ids_of[path] not in records.delivered_artifacts
                ]
                skipped = tuple(entry for entry in skipped if entry[0] not in current.placed)
                # A file first seen now is this turn's, unless an earlier turn could have left it.
                carried = by_content and current.listed_root is not None
                made_in = None if carried or _earlier_turn_unlisted(current) else root
                if current.session.active_root_turn is None:
                    current.listed_root = root
                current.files = {
                    path: file
                    for path, file in _remembered(
                        current.files or known, files, listing.stopped
                    ).items()
                    if path not in current.placed
                }
                for path, id_, file in new if order == "asc" else reversed(new):
                    artifact = Artifact(
                        ref=self._ref(scope, id_, "artifact"),
                        filename=path,
                        media_type="application/octet-stream",
                        size_bytes=file.size,
                        session=session,
                        turn_id=made_in,
                        created_at=now(),
                        native={"storage": "environment_file", "environment_id": env},
                    )
                    records.artifacts.setdefault(id_, ArtifactRecord(artifact, ""))
                    ids.append(id_)
                query: Object = {
                    "session": session.id,
                    "turn_id": turn_id,
                    "ids": [id_ for id_ in ids],
                    "order": order,
                }
                snapshot = request_digest(query)
                # A listing holds every id, so the session's row keeps only the newest one.
                for old in [k for k, v in records.artifact_pages.items() if v[0] == session.id]:
                    del records.artifact_pages[old]
                records.artifact_pages[snapshot] = session.id, turn_id, order, tuple(ids)
                start = 0
        else:
            try:
                snapshot, offset = page.cursor.split(":", 1)
                start = int(offset)
            except ValueError:
                raise ValueError("invalid snapshot cursor") from None
            async with self._storage.read(session_keys(session.id)) as records:
                root = self._record(records, scope, session).root
                listing = records.artifact_pages.get(snapshot)
            if listing is None or listing[:3] != (session.id, turn_id, order):
                raise ScopeViolation(session.id, "snapshot cursor does not belong to this query")
            ids = list(listing[3])
        if start < 0 or start > len(ids):
            raise ValueError("invalid snapshot cursor offset")
        end = min(start + (page.limit or 100), len(ids))
        async with self._storage.read(
            Keys(read=tuple(("artifact", i) for i in ids[start:end]))
        ) as records:
            return Page(
                data=tuple(records.artifacts[id_].artifact for id_ in ids[start:end]),
                has_more=end < len(ids),
                next_cursor=f"{snapshot}:{end}" if end < len(ids) else None,
                turn_id=root,
                skipped_entries=skipped,
                stopped_after=stopped_after,
            )

    async def download(self, scope: Scope, ref: ResourceRef) -> AsyncIterator[bytes]:
        async with self._storage.read(Keys(read=(("artifact", ref.id),))) as records:
            record = self._artifact(records, scope, ref)
            artifact, body = record.artifact, record.body
        if body is not None:
            for start in range(0, len(body), 65536):
                yield body[start : start + 65536]
            return
        if artifact.session is None:
            raise ProviderError("upstream", retryable=False, native_code="missing_artifact_session")
        if not isinstance(artifact.native, dict) or artifact.size_bytes is None:
            raise ProviderError(
                "upstream", retryable=False, native_code="invalid_artifact_metadata"
            )
        async with self._storage.read(session_keys(artifact.session.id)) as records:
            owned = self._record(records, scope, artifact.session)
            environment, binding = owned.environment_id, owned.session.binding.id
        if environment is None or environment != artifact.native.get("environment_id"):
            raise ContinuityLost(binding, ("Gemini workspace identity changed.",))
        path = artifact.filename
        if artifact.native.get("storage") == "environment_snapshot":
            path = _workspace_name(path)
        digest = hashlib.sha256()
        async with aclosing(self._file(environment, path, artifact.size_bytes, binding)) as source:
            async for chunk in source:
                digest.update(chunk)
                yield chunk
        await self._remember_digest(scope, artifact, environment, digest.hexdigest())

    async def _remember_digest(
        self, scope: Scope, artifact: Artifact, environment: str, digest: str
    ) -> None:
        """Lets a later listing tell a rewritten file from a renewed stamp. The bytes are
        already with the caller: a failure here only costs that comparison."""
        assert artifact.session is not None, "a workspace file has its session"
        id_, path = artifact.session.id, artifact.filename
        try:
            async with self._storage.transaction(session_keys(id_, lock=True)) as records:
                files = self._record(records, scope, artifact.session).files or {}
                file = files.get(path)
                if file and _file_id(id_, environment, path, file) == artifact.ref.id:
                    files[path] = file._replace(sha256=digest)
        except Exception as exc:
            log.warning("gemini_file_hash_not_saved error=%s", type(exc).__name__)

    async def dismiss(
        self, scope: Scope, session: ResourceRef, refs: Sequence[ResourceRef]
    ) -> None:
        """Leave these workspace files out of later listings, all in one write."""
        for ref in refs:
            self._check(scope, ref, "artifact")
        async with self._storage.transaction(Keys(lock=(session_key(session.id),))) as records:
            self._record(records, scope, session)
            records.delivered_artifacts.update({ref.id: session.id for ref in refs})

    async def delete(self, scope: Scope, ref: ResourceRef, *, key: str) -> DeletionReceipt:
        self._check(scope, ref, "artifact")
        digest = request_digest({"kind": "artifact_delete", "ref": ref.model_dump(mode="json")})
        # A workspace file's delivery is saved on its session's row: lock that too.
        async with self._storage.read(Keys(read=(("artifact", ref.id),))) as records:
            seen = records.artifacts.get(ref.id)
        session = seen.artifact.session if seen is not None else None
        locked: list[RowKey] = [ACCOUNT, ("artifact", ref.id)]
        if session is not None:
            locked.append(session_key(session.id))
        async with self._storage.transaction(
            Keys(lock=tuple(locked), scan=("environment",))
        ) as records:
            prior = delete_replay(records, scope, key, digest)
            if prior is not None:
                return prior
            record = self._artifact(records, scope, ref)
            if record.body is None:
                # A workspace file cannot be removed: record it as delivered so
                # later listings leave it out (the host's post-then-delete ledger).
                if record.artifact.session is None:
                    refuse("workspace_artifact_delete")
                records.delivered_artifacts[ref.id] = record.artifact.session.id
                receipt = DeletionReceipt(operation_id=key, deleted=(ref,))
                records.deletions[(*owner(scope), key)] = scope.principal_id, digest, receipt
                return receipt
            if any(
                source.artifact == ref
                for env in records.environments.values()
                for source in env.spec.sources or ()
            ):
                raise ProviderError("conflict", retryable=False, native_code="artifact_in_use")
            del records.artifacts[ref.id]
            receipt = DeletionReceipt(operation_id=key, deleted=(ref,))
            records.deletions[(*owner(scope), key)] = scope.principal_id, digest, receipt
            return receipt
