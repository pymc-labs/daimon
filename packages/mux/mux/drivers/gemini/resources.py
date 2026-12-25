"""Inline host catalogues and binary workspace snapshots; no fictional native resources."""

import asyncio
import gzip
import hashlib
import io
import tarfile
import zlib
from collections.abc import AsyncIterator, Callable, Iterable, Sequence
from dataclasses import dataclass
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
    mounted_skill_ids,
    owned_skill,
    relative_path,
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
    owner,
    session_key,
    session_keys,
)
from mux.drivers.gemini.transport import Object, Transport, close_iterator
from mux.errors import ContinuityLost, OperationConflict, ProviderError, ScopeViolation
from mux.state.operations import request_digest

MAX_SNAPSHOT_BYTES = 64 * 1024 * 1024
MAX_ARTIFACT_BYTES = 16 * 1024 * 1024
# Workspace members may exceed an upload; the expanded snapshot still caps their sum.
MAX_SNAPSHOT_MEMBER_BYTES = MAX_SNAPSHOT_BYTES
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


def parse_snapshot(
    body: bytes, *, skipped: list[tuple[str, str]] | None = None
) -> dict[str, bytes]:
    """Never extract to disk, follow links, or accept incomplete/oversized archives."""
    if len(body) > MAX_SNAPSHOT_BYTES:
        raise ProviderError("upstream", retryable=False, native_code="snapshot_too_large")
    try:
        if body.startswith(b"\x1f\x8b"):
            with gzip.GzipFile(fileobj=io.BytesIO(body)) as compressed:
                body = compressed.read(MAX_SNAPSHOT_BYTES + 1)
            if len(body) > MAX_SNAPSHOT_BYTES:
                raise ProviderError("upstream", retryable=False, native_code="snapshot_too_large")
        files: dict[str, bytes] = {}
        total, members = 0, 0
        seen: set[str] = set()
        with tarfile.open(fileobj=io.BytesIO(body), mode="r:") as archive:
            for member in archive:
                members += 1
                if members > 20000:
                    raise ValueError("too many archive members")
                if member.isdir():
                    if member.size != 0:
                        raise ValueError("directory member carries data")
                    if member.name not in (".", "./"):
                        relative_path(member.name)
                    continue
                path = relative_path(member.name)
                if path in seen or member.size < 0 or member.size > MAX_SNAPSHOT_MEMBER_BYTES:
                    raise ValueError("unsafe archive member")
                seen.add(path)
                if member.islnk():
                    if member.size != 0:
                        raise ValueError("hard link member carries data")
                    try:
                        target = files.get(relative_path(member.linkname))
                    except ValueError:
                        target = None
                    if target is not None:
                        # Tar may write the second of two equal names as a hard link.
                        # Reuse bytes already read from this archive; never follow a path.
                        total += len(target)
                        if total > MAX_SNAPSHOT_BYTES:
                            raise ValueError("unsafe archive member")
                        files[path] = target
                    elif skipped is not None:
                        skipped.append((path, "link"))
                    continue
                if not member.isfile():
                    if member.size != 0:
                        raise ValueError("special member carries data")
                    if skipped is not None:
                        skipped.append(
                            (path, "link" if member.issym() or member.islnk() else "other")
                        )
                    continue
                total += member.size
                if total > MAX_SNAPSHOT_BYTES:
                    raise ValueError("unsafe archive member")
                source = archive.extractfile(member)
                if source is None:
                    raise ValueError("missing archive member body")
                data = bytearray()
                with source:
                    while len(data) < member.size:
                        chunk = source.read(min(65536, member.size - len(data)))
                        if not chunk:
                            raise ValueError("incomplete archive member")
                        data.extend(chunk)
                files[path] = bytes(data)
        return files
    except (tarfile.TarError, OSError, EOFError, ValueError, zlib.error):
        raise ProviderError("upstream", retryable=False, native_code="invalid_snapshot") from None


@dataclass(frozen=True)
class _WorkspaceFile:
    """A listed file by its id, which any change of its bytes changes."""

    id: str
    sha256: str
    size: int


def _read_workspace(
    body: bytes, *, session: str, environment: str
) -> tuple[dict[str, _WorkspaceFile], tuple[tuple[str, str], ...]]:
    """The files and skipped entries a listing may offer. Thousands of files take most of a
    second to unpack and hash: run it in a thread."""
    skipped: list[tuple[str, str]] = []
    files = parse_snapshot(body, skipped=skipped)
    roots = _tool_roots((*files, *(path for path, _ in skipped)))
    kept: dict[str, _WorkspaceFile] = {}
    # The outputs folder first: a caller that stops early still gets what was put there.
    for path in sorted(files, key=lambda path: (not in_outputs_folder(path), path)):
        if _workspace_path(path, roots):
            sha = hashlib.sha256(files[path]).hexdigest()
            # Not the turn: an unchanged file keeps its id on every later turn.
            key: Object = {"session": session, "environment": environment, "path": path, "sha": sha}
            kept[path] = _WorkspaceFile(request_digest(key), sha, len(files[path]))
    return kept, tuple(entry for entry in skipped if _workspace_path(entry[0], roots))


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

    async def _snapshot[T](
        self, scope: Scope, session: ResourceRef, read: Callable[[bytes, str], T]
    ) -> tuple[str | None, str | None, T | None]:
        """The workspace archive as `read` takes it in a thread, given its bytes and its
        environment; None before the first turn made a workspace."""
        async with self._storage.read(session_keys(session.id)) as records:
            record = self._record(records, scope, session)
            env, root, binding = record.environment_id, record.root, record.session.binding.id
            if env is None:
                if record.current is None:
                    return None, None, None
                raise ContinuityLost(binding, ("Gemini did not identify the existing workspace.",))
        try:
            data = await self._transport.download_snapshot(env)
        except ProviderError as exc:
            if exc.category == "not_found":
                raise ContinuityLost(
                    binding, ("Gemini workspace snapshot is unavailable.",)
                ) from None
            raise
        result = await asyncio.to_thread(read, data, env)
        async with self._storage.read(session_keys(session.id)) as records:
            current = self._record(records, scope, session)
            if current.environment_id != env:
                raise ContinuityLost(binding, ("Gemini replaced the snapshot workspace.",))
            if current.root != root:
                raise ProviderError(
                    "conflict", retryable=False, native_code="snapshot_turn_changed"
                )
        return env, root, result

    async def list(
        self, scope: Scope, session: ResourceRef, *, page: PageRequest, turn_id: str | None = None
    ) -> Page[Artifact]:
        order = page.order or "asc"
        skipped: tuple[tuple[str, str], ...] = ()
        if page.cursor is None:
            env, root, workspace = await self._snapshot(
                scope,
                session,
                lambda body, env: _read_workspace(body, session=session.id, environment=env),
            )
            candidates, skipped = workspace or ({}, ())
            if turn_id is not None and turn_id != root:
                refuse("historical_workspace_snapshot")
            ids: list[str] = []
            async with self._storage.read(session_keys(session.id)) as records:
                request = self._record(records, scope, session).request
                # Thousands of delivered files need no lookup of their own below.
                delivered = frozenset(records.delivered_artifacts)
            candidates = {p: file for p, file in candidates.items() if file.id not in delivered}
            keys = Keys(
                lock=(session_key(session.id),),
                read=(
                    *(("artifact", file.id) for file in candidates.values()),
                    *(("skill", id_) for id_ in mounted_skill_ids(request.get("environment"))),
                ),
                create=("artifact",),
            )
            async with self._storage.transaction(keys) as records:
                current = self._record(records, scope, session)
                if (current.environment_id, current.root) != (env, root):
                    raise ProviderError(
                        "conflict", retryable=False, native_code="snapshot_turn_changed"
                    )
                mounted = mounted_files(current.request.get("environment"), records.skills)
                new = [
                    (path, file)
                    for path, file in candidates.items()
                    if path not in current.placed
                    and not mounted.covers(path, file.sha256)
                    and file.id not in records.delivered_artifacts
                ]
                skipped = tuple(
                    (path, kind)
                    for path, kind in skipped
                    if path not in current.placed and not mounted.covers_skipped(path)
                )
                # A file first seen now is this turn's, unless an earlier turn could have left it.
                made_in = None if _earlier_turn_unlisted(current) else root
                if current.session.active_root_turn is None:
                    current.listed_root = root
                for path, file in new if order == "asc" else reversed(new):
                    artifact = Artifact(
                        ref=self._ref(scope, file.id, "artifact"),
                        filename=path,
                        media_type="application/octet-stream",
                        size_bytes=file.size,
                        session=session,
                        turn_id=made_in,
                        created_at=now(),
                        native={
                            "storage": "environment_snapshot",
                            "environment_id": env,
                            "sha256": file.sha256,
                        },
                    )
                    records.artifacts.setdefault(file.id, ArtifactRecord(artifact, file.sha256))
                    ids.append(file.id)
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
                skipped_entries=skipped if start == 0 and page.cursor is None else (),
            )

    async def download(self, scope: Scope, ref: ResourceRef) -> AsyncIterator[bytes]:
        async with self._storage.read(Keys(read=(("artifact", ref.id),))) as records:
            record = self._artifact(records, scope, ref)
            artifact, body, digest = record.artifact, record.body, record.digest
        binding = ""
        if body is None and artifact.session is not None:
            async with self._storage.read(session_keys(artifact.session.id)) as records:
                binding = self._record(records, scope, artifact.session).session.binding.id
        if body is None:
            if artifact.session is None:
                raise ProviderError(
                    "upstream", retryable=False, native_code="missing_artifact_session"
                )
            env, _, files = await self._snapshot(
                scope, artifact.session, lambda body, _: parse_snapshot(body)
            )
            if artifact.native is None or not isinstance(artifact.native, dict):
                raise ProviderError(
                    "upstream", retryable=False, native_code="invalid_artifact_metadata"
                )
            if env != artifact.native.get("environment_id"):
                raise ContinuityLost(binding, ("Snapshot workspace identity changed.",))
            body = (files or {}).get(artifact.filename)
            if body is None:
                raise ProviderError(
                    "not_found", retryable=False, native_code="artifact_unavailable"
                )
            if hashlib.sha256(body).hexdigest() != digest:
                raise ProviderError("conflict", retryable=False, native_code="artifact_changed")
        for start in range(0, len(body), 65536):
            yield body[start : start + 65536]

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
