"""`EvalService`: what every surface (web, MCP, CLI) calls to work with evals.

It checks who may do what (`access`), and keeps every document as
the JSON the bundle format defines.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import tempfile
import time
import uuid
import zipfile
from collections.abc import (
    AsyncIterable,
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from typing import IO, Final, Literal

from anthropic import AsyncAnthropic
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from daimon.core.artifacts.s3 import build_artifact_store
from daimon.core.config import Settings
from daimon.core.evals import bundle as bundles
from daimon.core.evals.access import (
    Action,
    Share,
    Subject,
    SuiteRole,
    allows,
    held_groups,
    suite_role,
)
from daimon.core.evals.agents import AgentLookup, ServerLookup, agent_lookup, server_lookup
from daimon.core.evals.blind import (
    ID_SEP,
    arm_labels,
    arm_names,
    blind_blobs,
    blind_item_view,
    blind_pool,
    case_view,
    is_blind,
    keyed,
    new_run_id,
    opaque_id,
    run_handle,
)
from daimon.core.evals.blobs import ObjectStore, blob_path, blob_refs, object_key
from daimon.core.evals.format import (
    Arm,
    BlobEntry,
    Case,
    ContextProfile,
    EventStream,
    ItemCaseRef,
    JsonObject,
    Manifest,
    Run,
    RunItem,
    RunOrigin,
    SourceInfo,
    Suite,
    SuiteDefaults,
    SuitePin,
    SuiteTarget,
    ToolAlias,
    TranscriptEvent,
    canonical_json,
    case_hash,
    sha256_hex,
    to_document,
)
from daimon.core.evals.validate import (
    MANIFEST_PATH,
    InvalidDocument,
    LoadedRun,
    LoadedSuite,
    ValidationReport,
    case_problems,
    case_warnings,
    schema_problems,
    suite_problems,
    target_profiles,
    validate_bundle,
)
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.stores import eval_target_logins
from daimon.core.stores import evals as store
from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

CaseRef = ItemCaseRef
_SPOOL_BYTES: Final = 8 * 1024 * 1024
_IMPORT_SECONDS: Final = 120.0
_UNFINISHED_RUN: Final = frozenset({"draft", "estimated", "approved", "running"})
_EVENT: Final = TypeAdapter(TranscriptEvent)


class EvalRefused(Exception):
    """A request evals will not carry out; `problems` lists what to fix, when there is a list."""

    def __init__(self, message: str, problems: Sequence[str] = ()) -> None:
        super().__init__(message)
        self.message = message
        self.problems = tuple(problems)


class EvalNotFound(EvalRefused):
    """No such thing, or one the actor may not see."""


class EvalForbidden(EvalRefused):
    """The actor may see it but not do this."""


class _Out(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class BlindKeyItem(_Out):
    item: str
    arm_id: str
    case_id: str
    repeat: int


class BlindKey(_Out):
    """What a blind export withholds: which arm each label is, and which item each opaque id."""

    run: str
    arms: dict[str, str]
    """Neutral label to arm id."""
    items: dict[str, BlindKeyItem]


@dataclass(frozen=True)
class _BlindSet:
    run: store.RunRow
    document: Run
    secret: str
    pool: list[store.ItemIndexRow]
    """The items of the export, in the order the exported file lists them."""
    ids: dict[str, str]
    """Opaque id by item key."""


class SuiteSummary(_Out):
    id: str
    name: str
    version: int
    role: SuiteRole


class CaseSummary(_Out):
    id: str
    revision: int
    hash: str
    title: str
    fidelity: str


class SuiteCasePick(_Out):
    id: str
    revision: int | None = None
    """None: the case's latest revision."""
    weight: float = 1
    split: Literal["dev", "test", "holdout"] = "test"


class SuiteDraft(_Out):
    """A new suite or the next version of one. `cases` None keeps the cases it pins."""

    id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
    name: str
    description: str | None = None
    tags: list[str] | None = None
    tool_aliases: list[ToolAlias] | None = None
    defaults: SuiteDefaults | None = None
    targets: list[SuiteTarget] | None = None
    context_profiles: list[ContextProfile] | None = None
    cases: list[SuiteCasePick] | None = None


class TargetLogin(_Out):
    """Whether a target's profile has a login; the login itself is never returned."""

    target: str
    profile: str
    set: bool


class Page(_Out):
    offset: int = Field(default=0, ge=0)
    limit: int = Field(default=50, ge=1, le=500)


class RunItemSummary(_Out):
    id: str
    key: str
    case_id: str
    case_revision: int
    arm_id: str
    repeat: int
    status: str


class SuitePick(_Out):
    id: str
    version: int | None = None


class ExportRequest(_Out):
    suites: list[SuitePick] = []
    runs: list[str] = []
    title: str | None = None
    include_identities: bool = False
    """Admins only: keep who reviewed and owns instead of neutral labels."""


class CaseCheck(_Out):
    problems: list[str]
    warnings: list[str]


class ImportedSuite(_Out):
    bundle_id: str
    id: str
    version: int
    created: bool


class ImportReport(_Out):
    bundle_id: str
    suites: list[ImportedSuite]
    runs: list[str]
    skipped_runs: list[str]
    blobs: int
    signature: bundles.SignatureState
    warnings: list[str]


def _shares(rows: Iterable[store.ShareRow]) -> list[Share]:
    return [Share(kind=r.who_kind, id=r.who, role=r.role) for r in rows]  # pyright: ignore[reportArgumentType]


def _daimon_version() -> str | None:
    try:
        return version("daimon-core")
    except PackageNotFoundError:
        return None


def _instance(secret: str) -> str:
    """An opaque, stable name for a workspace as a bundle source."""
    return keyed(secret, "instance")[:16]


def _label_people(document: JsonObject, secret: str) -> JsonObject:
    """A copy with every person, group and agent reference replaced by a label, the same in
    every bundle this workspace exports and meaningless without its secret."""

    def walk(node: JsonValue) -> JsonValue:
        if isinstance(node, list):
            return [walk(v) for v in node]
        if not isinstance(node, dict):
            return node
        kind, ref = node.get("kind"), node.get("id")
        is_ref = node.keys() <= {"kind", "id", "display_name"} and isinstance(ref, str)
        if is_ref and kind in ("person", "group", "agent"):
            return {"kind": "label", "id": f"{kind}-{keyed(secret, f'{kind}:{ref}')[:12]}"}
        return {k: walk(v) for k, v in node.items()}

    walked = walk(document)
    assert isinstance(walked, dict)
    return walked


class BlindRun(_Out):
    """A run as a blind reader sees it: arms only as their neutral labels, and nothing that
    names a model, an agent, an arm's kind, a cost or who approved it."""

    id: str
    suite: SuitePin
    arms: list[str]
    case_ids: list[str] | None
    repeats: int
    status: str
    origin: str
    started_at: datetime | None
    finished_at: datetime | None


def blind_run(run: Run, secret: str) -> BlindRun:
    return BlindRun(
        id=run.id, suite=run.suite, arms=sorted(arm_labels(run, secret).values()),
        case_ids=run.case_ids, repeats=run.repeats, status=run.status, origin=run.origin.kind,
        started_at=run.started_at, finished_at=run.finished_at,
    )  # fmt: skip


def blind_item(item: RunItem, run: Run, item_id: str, secret: str) -> RunItem:
    """An item as a blind reader sees it (`blind_item_view`), under the arm's neutral label."""
    label = arm_labels(run, secret).get(item.arm_id, "Arm")
    view = blind_item_view(item, item_id=item_id, label=label, names=arm_names(run))
    return RunItem.model_validate(view)


async def with_transcript(
    item: RunItem, fetch: Callable[[str], Awaitable[bytes | None]]
) -> RunItem:
    """The item with its transcript read from the blob when it is stored there (NDJSON)."""
    stream = item.transcript
    if stream is None or stream.events is not None or stream.blob is None:
        return item
    data = await fetch(stream.blob.sha256)
    if data is None:
        return item
    events = [_EVENT.validate_json(line) for line in data.splitlines() if line.strip()]
    return item.model_copy(update={"transcript": EventStream(events=events, blob=stream.blob)})


@dataclass
class BundleFile:
    """An exported bundle, spooled to a temporary file; `chunks` streams and then closes it."""

    name: str
    media_type: str
    size: int
    sha256: str
    file: IO[bytes]

    async def chunks(self, size: int = 1024 * 1024) -> AsyncIterator[bytes]:
        try:
            await asyncio.to_thread(self.file.seek, 0)
            while chunk := await asyncio.to_thread(self.file.read, size):
                yield chunk
        finally:
            self.file.close()

    async def read(self) -> bytes:
        return b"".join([c async for c in self.chunks()])


class EvalService:
    """`objects` keeps blob bytes (the artifact store); without one they stay in Postgres.
    `agents` checks the agents live arms name; without it such arms are refused. `servers`
    lists the MCP servers a suite's targets may name; without it no target can be set."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        settings: Settings,
        *,
        objects: ObjectStore | None = None,
        agents: AgentLookup | None = None,
        servers: ServerLookup | None = None,
    ) -> None:
        self._sessions = sessions
        self._settings = settings
        self._objects = objects
        self._agents = agents
        self._servers = servers

    # ---------- checks ----------

    async def _check_on(self, actor: Subject) -> None:
        if actor.operator:
            return
        if actor.role == "visitor":
            raise EvalForbidden("Evals are for members. Ask an admin or an owner.")

    async def _role(
        self, session: AsyncSession, actor: Subject, suite: store.SuiteRow
    ) -> SuiteRole | None:
        """The actor's role on a live suite."""
        if suite.archived_at is not None:
            return None
        shares = _shares((await store.shares_of(session, [suite.id])).get(suite.id, []))
        groups = await held_groups(actor, shares)
        role = suite_role(actor, owner_key=suite.owner_key, shares=shares, groups=groups)
        return role

    async def check_on(self, actor: Subject) -> None:
        """Refuse unless `actor` may use evals here at all."""
        await self._check_on(actor)

    async def version_access(
        self,
        session: AsyncSession,
        actor: Subject,
        suite_id: str,
        version: int | None,
        action: Action,
    ) -> tuple[store.SuiteRow, SuiteRole, int]:
        """A suite version the actor may `action`, with their role and the version's number."""
        return await self._version(session, actor, suite_id, version, action)

    async def run_access(
        self, session: AsyncSession, actor: Subject, run_id: str, action: Action
    ) -> tuple[store.RunRow, SuiteRole]:
        """A run of the actor's workspace and their role on its suite; refuses without `action`."""
        found = await store.run_by_key(session, tenant_id=actor.tenant_id, key=run_id)
        return await self._run(session, actor, found, action)

    async def _suite(
        self, session: AsyncSession, actor: Subject, key: str, action: Action, *, lock: bool = False
    ) -> tuple[store.SuiteRow, SuiteRole]:
        suite = await store.suite_by_key(session, tenant_id=actor.tenant_id, key=key, lock=lock)
        role = suite and await self._role(session, actor, suite)
        if suite is None or not role:
            raise EvalNotFound(f"No suite {key} here.")
        if not allows(role, action):
            raise EvalForbidden(f"You can't {action} this suite. Ask its owner.")
        return suite, role

    async def _version(
        self,
        session: AsyncSession,
        actor: Subject,
        key: str,
        version: int | None,
        action: Action = "view",
    ) -> tuple[store.SuiteRow, SuiteRole, int]:
        """A suite version the actor may act on; an older one is checked on its own."""
        suite, role = await self._suite(session, actor, key, action)
        number = version or suite.current_version
        if await store.suite_document(session, suite_id=suite.id, version=number) is None:
            raise EvalNotFound(f"Suite {key} has no version {number}.")
        return suite, role, number

    async def _run(
        self, session: AsyncSession, actor: Subject, run: store.RunRow | None, action: Action
    ) -> tuple[store.RunRow, SuiteRole]:
        suite = run and (await store.suites_by_id(session, [run.suite_id])).get(run.suite_id)
        role = run and suite and await self._role(session, actor, suite)
        if run is None or not role:
            raise EvalNotFound("No such run here.")
        if not allows(role, action):
            raise EvalForbidden(f"You can't {action} this run. Ask its suite's owner.")
        return run, role

    # ---------- blob bytes ----------

    async def _put_blob(
        self, session: AsyncSession, tenant_id: uuid.UUID, row: store.BlobRow, content: bytes
    ) -> None:
        if self._objects is not None:
            key = object_key(tenant_id, row.sha256)
            await self._objects.put(key=key, content=content, content_type=row.media_type)
        kept = None if self._objects is not None else content
        await store.put_blob(session, tenant_id=tenant_id, blob=row, content=kept)

    async def _read_blob(
        self, session: AsyncSession, tenant_id: uuid.UUID, sha256: str
    ) -> bytes | None:
        content = await store.blob_content(session, tenant_id=tenant_id, sha256=sha256)
        if content is None and self._objects is not None:
            content = await self._objects.read(key=object_key(tenant_id, sha256))
        return content

    # ---------- suites and cases ----------

    async def suites(self, actor: Subject) -> list[SuiteSummary]:
        await self._check_on(actor)
        async with self._sessions() as session:
            rows = await store.list_suites(session, tenant_id=actor.tenant_id)
            shares = await store.shares_of(session, [r.id for r in rows])
            groups = await held_groups(actor, _shares(s for rs in shares.values() for s in rs))
        found: list[SuiteSummary] = []
        for row in rows:
            role = suite_role(
                actor,
                owner_key=row.owner_key,
                shares=_shares(shares.get(row.id, [])),
                groups=groups,
            )
            if role is not None:
                found.append(
                    SuiteSummary(id=row.key, name=row.name, version=row.current_version, role=role)
                )
        return found

    async def suite(self, actor: Subject, suite_id: str, version: int | None = None) -> Suite:
        await self._check_on(actor)
        async with self._sessions() as session:
            suite, _, number = await self._version(session, actor, suite_id, version)
            document = await store.suite_document(session, suite_id=suite.id, version=number)
        assert document is not None
        return Suite.model_validate(document)

    async def cases(
        self, actor: Subject, suite_id: str, version: int | None = None
    ) -> list[CaseSummary]:
        await self._check_on(actor)
        async with self._sessions() as session:
            suite, _, number = await self._version(session, actor, suite_id, version)
            rows = await store.version_cases(session, suite_id=suite.id, version=number)
        return [
            CaseSummary(
                id=r.key, revision=r.revision, hash=r.sha256, title=case.title,
                fidelity=case.fidelity.level,
            )
            for r in rows
            for case in [_case_model(r.document)]
        ]  # fmt: skip

    async def case(
        self, actor: Subject, suite_id: str, case_id: str, revision: int | None = None
    ) -> JsonObject:
        await self._check_on(actor)
        async with self._sessions() as session:
            suite, role = await self._suite(session, actor, suite_id, "view")
            row = await store.case_revision(
                session, suite_id=suite.id, key=case_id, revision=revision
            )
        if row is None:
            raise EvalNotFound(f"No case {case_id} in suite {suite_id}.")
        if role == "reviewer":
            return to_document(case_view(_case_model(row.document), ()))
        return row.document

    @staticmethod
    def validate_case(document: JsonObject) -> CaseCheck:
        """Problems and warnings of a case, without storing it; a missing hash is fine."""
        problems = case_problems(document, need_hash=False)
        warnings = [] if problems else case_warnings(_case_model(document), "case")
        return CaseCheck(problems=problems, warnings=warnings)

    async def check_case(self, actor: Subject, document: JsonObject) -> CaseCheck:
        """`validate_case` for someone who may use evals here."""
        await self._check_on(actor)
        return self.validate_case(document)

    async def save_suite(
        self, actor: Subject, draft: SuiteDraft, *, new: bool | None = None
    ) -> Suite:
        """Create the suite or add its next version; `new` True or False insists on one."""
        await self._check_on(actor)
        async with self._sessions() as session, session.begin():
            existing = await store.suite_by_key(
                session, tenant_id=actor.tenant_id, key=draft.id, lock=True
            )
            if new and existing is not None:
                raise EvalRefused(f"A suite {draft.id} already exists. Pick another id.")
            if new is False and existing is None:
                raise EvalNotFound(f"No suite {draft.id} here.")
            if existing is None:
                if draft.cases:
                    raise EvalRefused("A new suite starts with no cases. Add them, then pin them.")
                suite = await store.create_suite(
                    session,
                    tenant_id=actor.tenant_id,
                    key=draft.id,
                    name=draft.name,
                    owner_key=actor.key,
                )
                if suite is None:
                    raise EvalRefused(f"A suite {draft.id} already exists. Pick another id.")
                previous: JsonObject = {}
            else:
                suite, _ = await self._suite(session, actor, draft.id, "edit")
                previous = (
                    await store.suite_document(
                        session, suite_id=suite.id, version=suite.current_version
                    )
                    or {}
                )
            refs = _pins_of(previous)
            if draft.cases is not None:
                refs = await self._picked(session, suite, draft.cases)
            pinned = Suite(
                id=draft.id, version=suite.current_version + 1, name=draft.name,
                description=draft.description, tags=draft.tags, created_at=datetime.now(UTC),
                cases=refs, tool_aliases=draft.tool_aliases, defaults=draft.defaults,  # pyright: ignore[reportArgumentType]
                targets=draft.targets, context_profiles=draft.context_profiles,
            )  # fmt: skip
            if problems := suite_problems(pinned, ()):
                raise EvalRefused("This suite is not valid.", problems)
            document = to_document(pinned)
            await self._store_version(session, suite, document, actor)
        return Suite.model_validate(document)

    async def _picked(
        self, session: AsyncSession, suite: store.SuiteRow, picks: Sequence[SuiteCasePick]
    ) -> list[JsonObject]:
        picked: list[JsonObject] = []
        for pick in picks:
            found = await store.case_revision(
                session, suite_id=suite.id, key=pick.id, revision=pick.revision
            )
            if found is None:
                raise EvalNotFound(f"No case {pick.id} in suite {suite.key}.")
            picked.append(
                {
                    "id": pick.id, "revision": found.revision, "hash": found.sha256,
                    "weight": pick.weight, "split": pick.split,
                }
            )  # fmt: skip
        return picked

    async def _store_version(
        self,
        session: AsyncSession,
        suite: store.SuiteRow,
        document: JsonObject,
        actor: Subject,
        *,
        signature: str | None = None,
    ) -> None:
        """Store a version of the suite."""
        if problems := schema_problems("Suite", document, "suite"):
            raise EvalRefused("This suite is not valid.", problems)
        await self._check_targets(session, suite, document, actor)
        ids = await store.case_ids(session, suite_id=suite.id)
        refs = _pins_of(document)
        if missing := sorted({str(r["id"]) for r in refs} - ids.keys()):
            raise EvalNotFound("This suite pins cases it does not have.", missing)
        pins = [
            store.PinRow(
                case_id=ids[str(r["id"])], revision=int(str(r["revision"])),
                weight=float(str(r.get("weight", 1))), split=str(r.get("split", "test")),
            )
            for r in refs
        ]  # fmt: skip
        await store.add_suite_version(
            session, suite, version=int(str(document["version"])), document=document, pins=pins,
            created_by=actor.key, signature=signature,
        )  # fmt: skip

    async def _check_targets(
        self, session: AsyncSession, suite: store.SuiteRow, document: JsonObject, actor: Subject
    ) -> None:
        """Only admins change a suite's targets, each a server the workspace's agents connect.
        Logins for a URL no target names any more go."""
        before = await store.suite_document(
            session, suite_id=suite.id, version=suite.current_version
        )
        if ((before or {}).get("targets") or None) == (document.get("targets") or None):
            return
        if not actor.is_admin:
            raise EvalForbidden("Ask an admin or an owner to change this suite's live servers.")
        targets = Suite.model_validate(document).targets or []
        connected = await self._servers(actor.tenant_id) if self._servers and targets else []
        if stray := [t.name for t in targets if not any(same_mcp_url(t.url, u) for u in connected)]:
            raise EvalRefused("A live server must be one this workspace's agents connect.", stray)
        await eval_target_logins.delete_other_urls(
            session, suite_id=suite.id, keep=[t.url for t in targets]
        )

    async def target_logins(self, actor: Subject, suite_id: str) -> list[TargetLogin]:
        """Each profile the suite's targets need, with whether it has a login."""
        await self._check_on(actor)
        async with self._sessions() as session:
            suite, _ = await self._suite(session, actor, suite_id, "edit")
            number = suite.current_version
            document = await store.suite_document(session, suite_id=suite.id, version=number)
            rows = await store.version_cases(session, suite_id=suite.id, version=number)
            have = await eval_target_logins.list_set(session, suite_id=suite.id)
        if document is None:
            return []
        pinned = Suite.model_validate(document)
        profiles = target_profiles(pinned, [Case.model_validate(r.document) for r in rows])
        return [
            TargetLogin(target=t.name, profile=p, set=(t.url, p) in have)
            for t in pinned.targets or ()
            for p in profiles[t.name]
        ]

    async def set_target_login(
        self, actor: Subject, suite_id: str, target: str, profile: str, encrypted: bytes | None
    ) -> None:
        """Store a profile's encrypted login for one of the suite's targets; None removes it."""
        await self._check_on(actor)
        if not actor.is_admin:
            raise EvalForbidden("Ask an admin or an owner to set a login.")
        async with self._sessions() as session, session.begin():
            suite, _ = await self._suite(session, actor, suite_id, "edit")
            document = await store.suite_document(
                session, suite_id=suite.id, version=suite.current_version
            )
            targets = Suite.model_validate(document).targets or [] if document else []
            found = next((t for t in targets if t.name == target), None)
            if found is None:
                raise EvalNotFound(f"This suite has no live server {target}.")
            if encrypted is None:
                await eval_target_logins.delete_login(
                    session, suite_id=suite.id, url=found.url, profile=profile
                )
            else:
                await eval_target_logins.upsert_login(
                    session, tenant_id=actor.tenant_id, suite_id=suite.id, url=found.url,
                    profile=profile, encrypted_token=encrypted,
                )  # fmt: skip

    async def put_case(
        self,
        actor: Subject,
        suite_id: str,
        case: JsonObject,
        *,
        blobs: Mapping[BlobEntry, bytes] | None = None,
    ) -> CaseRef:
        """Store `case` as the next revision of its id; `save_suite` pins it. Files it uses
        must already be in the suite, or come in `blobs`."""
        await self._check_on(actor)
        key = str(case.get("id"))
        async with self._sessions() as session, session.begin():
            suite, _ = await self._suite(session, actor, suite_id, "edit", lock=True)
            latest = await store.case_revision(session, suite_id=suite.id, key=key)
            document = {k: v for k, v in case.items() if k != "hash"}
            document["revision"] = latest.revision + 1 if latest else 1
            document["hash"] = case_hash(document)
            if problems := case_problems(document):
                raise EvalRefused("This case is not valid.", problems)
            new = dict(blobs or {})
            if bad := [e.sha256 for e, data in new.items() if not _matches(e, data)]:
                raise EvalRefused("These files do not match their names or sizes.", bad)
            shas = blob_refs(document)
            have = await store.suite_blobs(session, suite_id=suite.id)
            if missing := sorted(shas - have - {e.sha256 for e in new}):
                raise EvalRefused("This case uses files the suite does not have.", missing)
            for entry, data in new.items():
                row = store.BlobRow.model_validate(entry.model_dump())
                await self._put_blob(session, actor.tenant_id, row, data)
            model = _case_model(document)
            await store.add_case_revision(
                session, suite=suite, key=key, revision=model.revision, document=document,
                sha256=str(document["hash"]), fidelity=model.fidelity.level,
                flags=[f.reason for f in model.review_flags or []], blob_shas=shas,
                created_by=actor.key,
            )  # fmt: skip
        return CaseRef(id=key, revision=model.revision, hash=str(document["hash"]))

    async def share(self, actor: Subject, suite_id: str, shares: Sequence[Share]) -> None:
        """Replace who the suite is shared with."""
        await self._check_on(actor)
        if len({(s.kind, s.id) for s in shares}) != len(shares):
            raise EvalRefused("Each person or group can be shared with once.")
        async with self._sessions() as session, session.begin():
            suite, _ = await self._suite(session, actor, suite_id, "share", lock=True)
            rows = [store.ShareRow(who_kind=s.kind, who=s.id, role=s.role) for s in shares]
            await store.set_shares(session, suite, rows)

    # ---------- arms, runs and items ----------

    async def arms(self, actor: Subject) -> list[Arm]:
        """The workspace's arms: for admins and for editors and owners of a suite. Anyone else
        could be reviewing blind, and the list names every arm's agent and model."""
        await self._check_on(actor)
        if not actor.is_admin and not any(
            s.role in ("editor", "owner") for s in await self.suites(actor)
        ):
            raise EvalForbidden("Arms are for editors and owners. Ask an admin or an owner.")
        async with self._sessions() as session:
            rows = await store.list_arms(session, tenant_id=actor.tenant_id)
        return [Arm.model_validate(r.document) for r in rows]

    async def save_arm(self, actor: Subject, arm: Arm) -> Arm:
        """Create an arm, or replace one its creator or an admin owns. A live arm's agent must
        be one the workspace has; `config_hash` is computed here from it and the arm."""
        await self._check_on(actor)
        config_hash = None
        if arm.kind == "live" and arm.live is not None:
            config: JsonValue = None
            if arm.live.agent is not None:
                if self._agents is None:
                    raise EvalRefused("Agents can't be checked here. Ask an admin or an owner.")
                config = await self._agents(actor.tenant_id, arm.live.agent)
                if config is None:
                    raise EvalNotFound(f"No agent {arm.live.agent} here.")
            live = to_document(arm.live)
            config_hash = sha256_hex(canonical_json({"agent": config, "live": live}))
        document = to_document(arm.model_copy(update={"config_hash": config_hash}))
        if problems := schema_problems("Arm", document, "arm"):  # pyright: ignore[reportArgumentType]
            raise EvalRefused("This arm is not valid.", problems)
        async with self._sessions() as session, session.begin():
            existing = await store.arm_by_key(session, tenant_id=actor.tenant_id, key=arm.id)
            if existing and not (actor.is_admin or existing.created_by in actor.ids):
                raise EvalForbidden("Someone else made this arm. Ask an admin or an owner.")
            row = await store.save_arm(
                session, tenant_id=actor.tenant_id, document=document, created_by=actor.key
            )
        return Arm.model_validate(row.document)

    async def run(self, actor: Subject, run_id: str, *, blind: bool = False) -> Run | BlindRun:
        """A run. Reviewers, and `blind`, get the blind view (`blind_run`)."""
        await self._check_on(actor)
        async with self._sessions() as session, session.begin():
            found = await store.run_by_key(session, tenant_id=actor.tenant_id, key=run_id)
            run, role = await self._run(session, actor, found, "view")
            secret = await store.instance_secret(session, tenant_id=actor.tenant_id)
        document = Run.model_validate(run.document)
        return blind_run(document, secret) if is_blind(role, blind) else document

    async def items(
        self, actor: Subject, run_id: str, page: Page, *, blind: bool = False
    ) -> list[RunItemSummary]:
        """A page of a run's items. Reviewers, and `blind`, get only finished items of repeats
        every arm finished, by neutral arm label, opaque id and no repeat index or case
        revision, in an order the workspace secret shuffles."""
        await self._check_on(actor)
        async with self._sessions() as session, session.begin():
            found = await store.run_by_key(session, tenant_id=actor.tenant_id, key=run_id)
            run, role = await self._run(session, actor, found, "view")
            if not is_blind(role, blind):
                rows = await store.items_of_run(
                    session, run_id=run.id, offset=page.offset, limit=page.limit
                )
                return [
                    RunItemSummary(
                        id=str(r.id), key=r.key, case_id=r.case_key,
                        case_revision=r.case_revision, arm_id=r.arm_key, repeat=r.repeat,
                        status=r.status,
                    )
                    for r in rows
                ]  # fmt: skip
            secret = await store.instance_secret(session, tenant_id=actor.tenant_id)
            index = await store.item_index(session, run_id=run.id)
        shown = Run.model_validate(run.document)
        labels = arm_labels(shown, secret)
        ids = {i.key: opaque_id(secret, run.key, "items", i.key) for i in blind_pool(
            index, {a.id for a in shown.arms}
        )}  # fmt: skip
        pool = {i.key: i for i in index}
        wanted = sorted(ids, key=ids.__getitem__)[page.offset : page.offset + page.limit]
        return [
            RunItemSummary(
                id=ids[k], key=ids[k], case_id=pool[k].case_key, case_revision=0,
                arm_id=labels[pool[k].arm_key], repeat=0, status="done",
            )
            for k in wanted
        ]  # fmt: skip

    async def _blind_row(
        self, session: AsyncSession, actor: Subject, item_id: str
    ) -> tuple[store.RunRow, store.ItemRow, str]:
        """The run, row and workspace secret behind an opaque id a blind view gave out. Ids
        can't be made up, so any other id, and any item not finished, reads as missing."""
        parts = item_id.split(ID_SEP)
        if len(parts) != 3:
            raise EvalNotFound("No such item here.")
        wanted, scope, _ = parts
        secret = await store.instance_secret(session, tenant_id=actor.tenant_id)
        keys = await store.run_keys(session, tenant_id=actor.tenant_id)
        run_key = next((k for k in keys if run_handle(secret, k) == wanted), None)
        if run_key is None:
            raise EvalNotFound("No such item here.")
        run, _ = await self.run_access(session, actor, run_key, "view")
        for i in await store.item_index(session, run_id=run.id):
            if i.status == "done" and opaque_id(secret, run.key, scope, i.key) == item_id:
                found = (await store.items_by_key(session, run_id=run.id, keys=[i.key]))[i.key]
                return run, found, secret
        raise EvalNotFound("No such item here.")

    async def item(self, actor: Subject, item_id: str, *, blind: bool = False) -> RunItem:
        """One run item. Reviewers, and `blind`, get the blind view (`blind_item`) and open
        only the opaque ids blind views gave them; others pass a row id."""
        await self._check_on(actor)
        async with self._sessions() as session, session.begin():
            if ID_SEP in item_id:
                run, row, secret = await self._blind_row(session, actor, item_id)
            else:
                try:
                    item_uuid = uuid.UUID(item_id)
                except ValueError:
                    raise EvalNotFound("No such item here.") from None
                found = await store.item_by_id(
                    session, tenant_id=actor.tenant_id, item_id=item_uuid
                )
                if found is None:
                    raise EvalNotFound("No such item here.")
                run, role = await self._run(
                    session, actor, await store.run_by_id(session, found.run_id), "view"
                )
                if is_blind(role, blind):
                    raise EvalNotFound("No such item here.")
                return RunItem.model_validate(found.document)
        item = RunItem.model_validate(row.document)
        item = await with_transcript(item, lambda sha: self.blob_bytes(actor.tenant_id, sha))
        return blind_item(item, Run.model_validate(run.document), item_id, secret)

    async def blob_bytes(self, tenant_id: uuid.UUID, sha256: str) -> bytes | None:
        """A blob's bytes wherever they are kept, for services that checked access already."""
        async with self._sessions() as session:
            return await self._read_blob(session, tenant_id, sha256)

    async def blob(self, actor: Subject, sha256: str) -> tuple[store.BlobRow, bytes]:
        """A blob the actor may read: one a live suite's cases or runs reference, in a suite
        the actor may see."""
        await self._check_on(actor)
        if ID_SEP in sha256:
            return await self._blind_blob(actor, sha256)
        async with self._sessions() as session:
            rows = await store.blob_rows(session, tenant_id=actor.tenant_id, shas=[sha256])
            readable = await self._may_read(session, actor, sha256, rows)
            content = await self._read_blob(session, actor.tenant_id, sha256) if readable else None
        if content is None:
            raise EvalNotFound("No such file here.")
        return rows[sha256], content

    async def _may_read(
        self, session: AsyncSession, actor: Subject, sha256: str, rows: Mapping[str, store.BlobRow]
    ) -> bool:
        """Whether the actor may read a stored blob: admins always, others where a live suite
        they hold uses."""
        if sha256 not in rows:
            return False
        if actor.is_admin:
            return True
        uses = await store.blob_uses(session, tenant_id=actor.tenant_id, sha256=sha256)
        suites = await store.suites_by_id(session, set(uses))
        return any([await self._role(session, actor, suites[sid]) for sid in uses])

    async def _blind_blob(self, actor: Subject, ref: str) -> tuple[store.BlobRow, bytes]:
        """A file of a blind item, by the name its blind view gave it (`item id~out1`)."""
        item_id, _, name = ref.rpartition(ID_SEP)
        async with self._sessions() as session, session.begin():
            _, row, _ = await self._blind_row(session, actor, item_id)
            blob = blind_blobs(RunItem.model_validate(row.document)).get(name)
            if blob is None:
                raise EvalNotFound("No such file here.")
            rows = await store.blob_rows(session, tenant_id=actor.tenant_id, shas=[blob.sha256])
            readable = await self._may_read(session, actor, blob.sha256, rows)
            content = (
                await self._read_blob(session, actor.tenant_id, blob.sha256) if readable else None
            )
        if content is None:
            raise EvalNotFound("No such file here.")
        return rows[blob.sha256], content

    # ---------- blind export ----------

    async def _blind_set(self, actor: Subject, run_id: str) -> _BlindSet:
        """A run's blind pool: owners and admins only, since the key un-blinds every arm."""
        await self._check_on(actor)
        async with self._sessions() as session, session.begin():
            row, role = await self.run_access(session, actor, run_id, "export")
            if role != "owner":
                raise EvalForbidden("Only the owner or an admin can export a run blind.")
            secret = await store.instance_secret(session, tenant_id=actor.tenant_id)
            run = Run.model_validate(row.document)
            index = await store.item_index(session, run_id=row.id)
        pool = blind_pool(index, {a.id for a in run.arms})
        ids = {i.key: opaque_id(secret, row.key, "export", i.key) for i in pool}
        return _BlindSet(row, run, secret, sorted(pool, key=lambda i: ids[i.key]), ids)

    async def blind_key(self, actor: Subject, run_id: str) -> BlindKey:
        """The key to `blind_export`, recomputed from the workspace secret: nothing is stored."""
        found = await self._blind_set(actor, run_id)
        labels = arm_labels(found.document, found.secret)
        return BlindKey(
            run=run_handle(found.secret, found.run.key),
            arms={label: arm for arm, label in labels.items()},
            items={
                found.ids[i.key]: BlindKeyItem(
                    item=i.key, arm_id=i.arm_key, case_id=i.case_key, repeat=i.repeat
                )
                for i in found.pool
            },
        )  # fmt: skip

    async def blind_export(self, actor: Subject, run_id: str) -> BundleFile:
        """A run's finished items stripped as a blind reader sees them (`blind_item_view`) under
        opaque ids and neutral arm labels, with the cases' reader views and the files the
        items hold: `items.jsonl`, `cases.jsonl` and `files/<id>~<name>`. The key is
        `blind_key`, kept apart."""
        found = await self._blind_set(actor, run_id)
        labels = arm_labels(found.document, found.secret)
        names = arm_names(found.document)
        run = found.run
        wanted = {i.case_key for i in found.pool}
        spool = tempfile.SpooledTemporaryFile(max_size=_SPOOL_BYTES)  # noqa: SIM115
        try:
            async with self._sessions() as session:
                cases = await store.version_cases(
                    session, suite_id=run.suite_id, version=run.suite_version
                )
                rows = await store.items_by_key(
                    session, run_id=run.id, keys=[i.key for i in found.pool]
                )
                with zipfile.ZipFile(spool, "w", zipfile.ZIP_DEFLATED) as archive:
                    lines: list[str] = []
                    for entry in found.pool:
                        item = RunItem.model_validate(rows[entry.key].document)
                        item = await with_transcript(
                            item, lambda sha: self.blob_bytes(actor.tenant_id, sha)
                        )
                        item_id = found.ids[entry.key]
                        view = blind_item_view(
                            item, item_id=item_id, label=labels[entry.arm_key], names=names
                        )
                        lines.append(json.dumps(view, separators=(",", ":")))
                        for name, blob in blind_blobs(item).items():
                            data = await self._read_blob(session, actor.tenant_id, blob.sha256)
                            if data is None:
                                raise EvalRefused("Some files of this run are missing.", [name])
                            path = f"files/{item_id}{ID_SEP}{name}"
                            await asyncio.to_thread(bundles.zip_add, archive, path, data)
                    views = [
                        to_document(case_view(c, names))
                        for c in (Case.model_validate(r.document) for r in cases)
                        if c.id in wanted
                    ]
                    cases_text = [json.dumps(v, separators=(",", ":")) for v in views]
                    for path, text in (("items.jsonl", lines), ("cases.jsonl", cases_text)):
                        body = "".join(f"{line}\n" for line in text).encode()
                        await asyncio.to_thread(bundles.zip_add, archive, path, body)
        except BaseException:
            spool.close()
            raise
        size, sha = await asyncio.to_thread(_measure, spool)
        name = f"blind-{run_handle(found.secret, run.key)}.zip"
        return BundleFile(
            name=name, media_type="application/zip", size=size, sha256=sha, file=spool
        )

    # ---------- bundles ----------

    async def export_bundle(
        self, actor: Subject, request: ExportRequest, *, passphrase: str | None = None
    ) -> BundleFile:
        """Write the chosen suites and runs as a bundle, encrypted with `passphrase` if given.
        Nothing is kept but the record that it was exported."""
        await self._check_on(actor)
        if request.include_identities and not actor.is_admin:
            raise EvalForbidden("Only an admin or an owner can export who did what.")
        suites: list[LoadedSuite] = []
        runs: list[LoadedRun] = []
        pinned: list[JsonObject] = []
        async with self._sessions() as session, session.begin():
            secret = await store.instance_secret(session, tenant_id=actor.tenant_id)
            for pick in request.suites:
                suite, _, number = await self._version(
                    session, actor, pick.id, pick.version, "export"
                )
                document = await store.suite_document(session, suite_id=suite.id, version=number)
                assert document is not None
                cases = [c.document for c in await store.version_cases(
                    session, suite_id=suite.id, version=number
                )]  # fmt: skip
                suites.append(LoadedSuite(document, cases))
            for key in request.runs:
                found = await store.run_by_key(session, tenant_id=actor.tenant_id, key=key)
                run, _ = await self._run(session, actor, found, "export")
                pinned += [c.document for c in await store.version_cases(
                    session, suite_id=run.suite_id, version=run.suite_version
                )]  # fmt: skip
                items, scores, reviews = await store.run_parts(session, run_id=run.id)
                runs.append(LoadedRun(run.document, items, scores, reviews))
            if not suites and not runs:
                raise EvalRefused("Pick at least one suite or run to export.")
            documents: list[JsonValue] = [d for s in suites for d in (s.document, *s.cases)]
            documents += [d for r in runs for d in (r.document, *r.items, *r.scores, *r.reviews)]
            blob_rows = await store.blob_rows(
                session, tenant_id=actor.tenant_id, shas=blob_refs(documents)
            )
            if missing := sorted(blob_refs(documents) - blob_rows.keys()):
                raise EvalRefused("Some files these documents use are missing.", missing)
            if not request.include_identities:
                suites, runs = _labelled(suites, runs, pinned, secret)
            entries = [
                BlobEntry(sha256=sha, size=row.size, media_type=row.media_type)
                for sha, row in sorted(blob_rows.items())
            ]
            key = self._settings.evals.signing_key
            header = bundles.BundleHeader(
                id=f"bundle-{uuid.uuid4().hex[:16]}",
                created_at=datetime.now(UTC).replace(microsecond=0),
                title=request.title,
                source=SourceInfo(
                    kind="deployment",
                    label=self._settings.evals.source_label,
                    instance=_instance(secret),
                    daimon_version=_daimon_version(),
                ),  # fmt: skip
                includes_identities=request.include_identities,
            )
            files = bundles.document_files(
                header, suites, runs, entries,
                signing_key=bundles.private_key(key.get_secret_value()) if key else None,
            )  # fmt: skip
            await store.record_bundle(
                session, tenant_id=actor.tenant_id, direction="export",
                manifest=json.loads(files[MANIFEST_PATH]), actor_key=actor.key,
                signature="valid" if key else "unsigned",
            )  # fmt: skip
            spool = await self._zip(session, actor.tenant_id, files, entries)
            limit = self._settings.evals.max_bundle_mb
            if await asyncio.to_thread(_size, spool) > limit * 1024 * 1024:
                spool.close()
                raise EvalRefused(f"The bundle is over {limit} MiB. Export fewer suites or runs.")
        name, media_type = f"{header.id}.daimon-eval.zip", "application/zip"
        if passphrase:
            sealed = await asyncio.to_thread(bundles.encrypt, spool.read(), passphrase)
            spool.close()
            spool = tempfile.SpooledTemporaryFile(max_size=_SPOOL_BYTES)  # noqa: SIM115
            spool.write(sealed)
            name, media_type = f"{header.id}.daimon-eval.enc", "application/octet-stream"
        size, sha = await asyncio.to_thread(_measure, spool)
        return BundleFile(name=name, media_type=media_type, size=size, sha256=sha, file=spool)

    async def _zip(
        self,
        session: AsyncSession,
        tenant_id: uuid.UUID,
        files: Mapping[str, bytes],
        entries: Sequence[BlobEntry],
    ) -> IO[bytes]:
        """The bundle zip in a temporary file, blobs read one at a time; rewound."""
        spool = tempfile.SpooledTemporaryFile(max_size=_SPOOL_BYTES)  # noqa: SIM115
        try:
            with zipfile.ZipFile(spool, "w", zipfile.ZIP_DEFLATED) as archive:
                for path in sorted(files, key=lambda p: (p != MANIFEST_PATH, p)):
                    await asyncio.to_thread(bundles.zip_add, archive, path, files[path])
                for entry in entries:
                    data = await self._read_blob(session, tenant_id, entry.sha256)
                    if data is None:
                        raise EvalRefused(
                            "Some files these documents use are missing.", [entry.sha256]
                        )
                    await asyncio.to_thread(bundles.zip_add, archive, blob_path(entry.sha256), data)
        except BaseException:
            spool.close()
            raise
        spool.seek(0)
        return spool

    async def import_bundle(
        self,
        actor: Subject,
        data: AsyncIterable[bytes],
        *,
        passphrase: str | None = None,
    ) -> ImportReport:
        """Validate a bundle, then store its suites, runs and blobs. The importer owns them."""
        await self._check_on(actor)
        limit = self._settings.evals.max_bundle_mb * 1024 * 1024
        with tempfile.TemporaryFile() as spool:
            size = 0
            async for chunk in data:
                size += len(chunk)
                if size > limit:
                    raise EvalRefused(
                        f"The bundle is over {self._settings.evals.max_bundle_mb} MiB."
                    )
                await asyncio.to_thread(spool.write, chunk)
            await asyncio.to_thread(spool.seek, 0)
            try:
                source, report, raw_manifest, signature = await asyncio.to_thread(
                    self._open, spool, passphrase, limit
                )
            except InvalidDocument as invalid:
                raise EvalRefused("This bundle is not valid.", invalid.problems) from None
            if self._settings.evals.trusted_keys and signature != "valid":
                raise EvalForbidden("Only bundles signed by a trusted key import here.")
            return await self._store_bundle(actor, source, report, raw_manifest, signature)

    def _open(
        self, spool: IO[bytes], passphrase: str | None, limit: int
    ) -> tuple[bundles.ZipSource, ValidationReport, JsonObject, bundles.SignatureState]:
        """Decrypt, open, validate and verify, within `_IMPORT_SECONDS`. Runs in a thread."""
        source = bundles.open_bundle(
            spool, passphrase=passphrase, max_bytes=limit,
            deadline=time.monotonic() + _IMPORT_SECONDS,
        )  # fmt: skip
        report = validate_bundle(source)
        report.raise_for_problems()
        raw_manifest = json.loads(source.read(MANIFEST_PATH))
        signature = bundles.verify(raw_manifest, self._trusted_keys())
        source.deadline = None
        return source, report, raw_manifest, signature

    async def _store_bundle(
        self,
        actor: Subject,
        source: bundles.ZipSource,
        report: ValidationReport,
        raw_manifest: JsonObject,
        signature: bundles.SignatureState,
    ) -> ImportReport:
        manifest = report.manifest
        assert manifest is not None
        async with self._sessions() as session, session.begin():
            own = _instance(await store.instance_secret(session, tenant_id=actor.tenant_id))
            for entry in manifest.blobs:
                row = store.BlobRow.model_validate(entry.model_dump())
                content = await asyncio.to_thread(source.read, blob_path(entry.sha256))
                await self._put_blob(session, actor.tenant_id, row, content)
            imported = [
                await self._import_suite(session, actor, manifest, s, own, signature)
                for s in report.suites
            ]
            renamed = {s.bundle_id: s.id for s in imported}
            done: list[str] = []
            skipped: list[str] = []
            for run in report.runs:
                run_id = str(run.document["id"])
                if await store.imported_run(session, tenant_id=actor.tenant_id, key=run_id):
                    skipped.append(run_id)
                    continue
                try:  # a concurrent import of the same run wins; this one skips it
                    async with session.begin_nested():
                        done.append(
                            await self._import_run(
                                session, actor, manifest, run, renamed, signature
                            )
                        )
                except IntegrityError:
                    skipped.append(run_id)
            await store.record_bundle(
                session, tenant_id=actor.tenant_id, direction="import", manifest=raw_manifest,
                actor_key=actor.key, signature=signature,
            )  # fmt: skip
        return ImportReport(
            bundle_id=manifest.id, suites=imported, runs=done, skipped_runs=skipped,
            blobs=len(manifest.blobs), signature=signature, warnings=report.warnings,
        )  # fmt: skip

    def _trusted_keys(self) -> list[Ed25519PublicKey]:
        keys = [bundles.public_key(k) for k in self._settings.evals.trusted_keys]
        own = self._settings.evals.signing_key
        if own is not None:
            keys.append(bundles.private_key(own.get_secret_value()).public_key())
        return keys

    async def _import_suite(
        self,
        session: AsyncSession,
        actor: Subject,
        manifest: Manifest,
        loaded: LoadedSuite,
        own: str,
        signature: str,
    ) -> ImportedSuite:
        """A suite lands as a new version of the same suite from the same source when the actor
        may edit it and no case revision conflicts; otherwise as a new suite."""
        key, number = str(loaded.document["id"]), int(str(loaded.document["version"]))
        instance = manifest.source.instance
        existing = await store.suite_by_key(session, tenant_id=actor.tenant_id, key=key, lock=True)
        if existing is not None:
            same_source = (existing.source_instance or own) == instance
            hashes = await store.case_hashes(session, suite_id=existing.id)
            clash = any(
                hashes.get((str(c["id"]), int(str(c["revision"]))), c["hash"]) != c["hash"]
                for c in loaded.cases
            )
            stored = await store.suite_document(session, suite_id=existing.id, version=number)
            role = await self._role(session, actor, existing)
            if (
                allows(role, "edit")
                and same_source
                and not clash
                and stored in (None, loaded.document)
            ):
                if stored is None:
                    await self._store_cases(session, actor, existing, loaded, hashes)
                    await self._store_version(
                        session, existing, loaded.document, actor, signature=signature
                    )
                return ImportedSuite(bundle_id=key, id=key, version=number, created=False)
        target, n, suite = key, 1, None
        while suite is None:
            suite = await store.create_suite(
                session, tenant_id=actor.tenant_id, key=target, name=str(loaded.document["name"]),
                owner_key=actor.key, source_instance=instance,
            )  # fmt: skip
            n += 1
            target = suite.key if suite else f"{key[:120]}-{n}"
        await self._store_cases(session, actor, suite, loaded, {})
        document = {**loaded.document, "id": target}
        await self._store_version(session, suite, document, actor, signature=signature)
        return ImportedSuite(bundle_id=key, id=target, version=number, created=True)

    async def _store_cases(
        self,
        session: AsyncSession,
        actor: Subject,
        suite: store.SuiteRow,
        loaded: LoadedSuite,
        stored: dict[tuple[str, int], str],
    ) -> None:
        for case in loaded.cases:
            model = _case_model(case)
            if (model.id, model.revision) in stored:
                continue
            await store.add_case_revision(
                session, suite=suite, key=model.id, revision=model.revision, document=case,
                sha256=str(case["hash"]), fidelity=model.fidelity.level,
                flags=[f.reason for f in model.review_flags or []], blob_shas=blob_refs(case),
                created_by=actor.key,
            )  # fmt: skip

    async def _import_run(
        self,
        session: AsyncSession,
        actor: Subject,
        manifest: Manifest,
        loaded: LoadedRun,
        renamed: dict[str, str],
        signature: str,
    ) -> str:
        """Store a run as a record of work done elsewhere, never as one to carry on here, under
        a new id; the id it had stays in `ext["daimon.imported_id"]`."""
        run = Run.model_validate(loaded.document)
        key = renamed.get(run.suite.id, run.suite.id)
        if key in renamed.values():  # `_import_suite` just stored it for this actor
            suite = await store.suite_by_key(session, tenant_id=actor.tenant_id, key=key)
            assert suite is not None
        else:
            suite, _ = await self._suite(session, actor, key, "edit")
        version = await store.suite_document(session, suite_id=suite.id, version=run.suite.version)
        if version is None:
            raise EvalRefused(f"Run {run.id} needs suite {key} version {run.suite.version}.")
        pins = {(str(c["id"]), c["revision"], c["hash"]) for c in _pins_of(version)}
        items = [RunItem.model_validate(i) for i in loaded.items]
        if stray := sorted(
            {i.case.id for i in items if (i.case.id, i.case.revision, i.case.hash) not in pins}
        ):
            raise EvalRefused(f"Run {run.id} has cases suite {key} does not pin.", stray)
        document = {k: v for k, v in loaded.document.items() if k != "approval"}
        document["suite"] = {"id": key, "version": run.suite.version}
        # The bundle's run id was chosen elsewhere and may name an arm: keep it as a note only.
        document["id"] = run_id = new_run_id()
        document["ext"] = {**(run.ext or {}), "daimon.imported_id": run.id}
        if run.status in _UNFINISHED_RUN:
            document["status"] = "cancelled"
        if run.origin.kind == "local":
            origin = RunOrigin(
                kind="imported", deployment=manifest.source.label,
                daimon_version=manifest.source.daimon_version,
            )  # fmt: skip
            document["origin"] = to_document(origin)
        documents = [
            {**raw, "run_id": run_id}
            | ({"status": "cancelled"} if item.status in ("pending", "running") else {})
            for raw, item in zip(loaded.items, items, strict=True)
        ]
        await store.add_run(
            session, tenant_id=actor.tenant_id, suite_id=suite.id, document=document,
            items=[(i, blob_refs(i)) for i in documents], scores=loaded.scores,
            reviews=loaded.reviews,
            created_by=actor.key, signature=signature,
        )  # fmt: skip
        return run_id


def eval_service(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    anthropic: AsyncAnthropic | None,
) -> EvalService:
    """The service as every surface builds it: blob bytes in the deployment's artifact store
    when it has one, live arms checked against its agents."""
    return EvalService(
        sessions,
        settings,
        objects=build_artifact_store(settings.artifacts) if settings.artifacts else None,
        agents=agent_lookup(sessions, anthropic) if anthropic else None,
        servers=server_lookup(sessions, anthropic) if anthropic else None,
    )


def _matches(entry: BlobEntry, data: bytes) -> bool:
    return sha256_hex(data) == entry.sha256 and len(data) == entry.size


def _measure(spool: IO[bytes]) -> tuple[int, str]:
    spool.seek(0)
    digest, size = hashlib.sha256(), 0
    while chunk := spool.read(1024 * 1024):
        digest.update(chunk)
        size += len(chunk)
    spool.seek(0)
    return size, digest.hexdigest()


def _size(spool: IO[bytes]) -> int:
    return spool.seek(0, 2)


def _pins_of(suite: JsonObject) -> list[JsonObject]:
    cases = suite.get("cases")
    return [dict(c) for c in cases if isinstance(c, dict)] if isinstance(cases, list) else []


def _case_model(document: JsonObject) -> Case:
    return Case.model_validate(document)


def _labelled(
    suites: Sequence[LoadedSuite],
    runs: Sequence[LoadedRun],
    pinned: Sequence[JsonObject],
    secret: str,
) -> tuple[list[LoadedSuite], list[LoadedRun]]:
    """Suites and runs with people as labels. A case changed by that gets a new hash, which
    the suites pinning it and the run items running it follow."""
    rehashed: dict[str, str] = {}

    def case(document: JsonObject) -> JsonObject:
        labelled = _label_people(document, secret)
        labelled["hash"] = case_hash(labelled)
        rehashed[str(document["hash"])] = str(labelled["hash"])
        return labelled

    def pin(ref: JsonValue) -> JsonValue:
        if isinstance(ref, dict) and isinstance(ref.get("hash"), str):
            return {**ref, "hash": rehashed.get(str(ref["hash"]), ref["hash"])}
        return ref

    new_suites: list[LoadedSuite] = []
    for suite in suites:
        cases = [case(c) for c in suite.cases]
        document = _label_people(suite.document, secret)
        document["cases"] = [pin(r) for r in _pins_of(document)]
        new_suites.append(LoadedSuite(document, cases))
    for document in pinned:
        case(document)
    new_runs = [
        LoadedRun(
            _label_people(r.document, secret),
            [{**i, "case": pin(i.get("case"))} for i in r.items],
            [_label_people(s, secret) for s in r.scores],
            [_label_people(v, secret) for v in r.reviews],
        )
        for r in runs
    ]
    return new_suites, new_runs
