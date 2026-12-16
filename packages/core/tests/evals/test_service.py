"""`EvalService` against Postgres: bundle round trips, imports, scrub-gated shares, blobs."""

from __future__ import annotations

import base64
import io
import json
import uuid
import zipfile
from collections.abc import AsyncIterator, Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from daimon.core.config import EvalsSettings
from daimon.core.evals.access import Share, Subject, WorkspaceRole
from daimon.core.evals.bundle import DirSource, ZipSource, sign, to_zip
from daimon.core.evals.draft import Completion
from daimon.core.evals.format import (
    Arm,
    Case,
    ContextProfile,
    JsonObject,
    LiveArm,
    Run,
    Safety,
    Suite,
    SuitePin,
    SuiteTarget,
    TargetReset,
    sha256_hex,
    to_document,
)
from daimon.core.evals.runs import RunDraft, RunService, target_refusal
from daimon.core.evals.scoring.service import ScoringService
from daimon.core.evals.service import (
    BlindRun,
    EvalForbidden,
    EvalNotFound,
    EvalRefused,
    EvalService,
    ExportRequest,
    Page,
    SuiteCasePick,
    SuiteDraft,
    SuitePick,
)
from daimon.core.evals.validate import LoadedRun, ValidationReport, case_problems, validate_bundle
from daimon.core.stores import eval_world
from daimon.core.stores import evals as store
from daimon.testing.eval_world import eval_case
from daimon.testing.factories import make_ledger_entry, make_tenant
from daimon.testing.settings_mock import bare_settings
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

EXAMPLE = DirSource(Path(__file__).parent / "example_bundle")
SUITE, RUN = "support-basics", "baseline-a-2026-01"
CASES = f"suites/{SUITE}/cases.jsonl"


def _files() -> dict[str, bytes]:
    return {name: EXAMPLE.read(name) for name in EXAMPLE.names()}


def _edited(
    edits: dict[str, Callable[[JsonObject], JsonObject]],
    manifest: Callable[[JsonObject], JsonObject] = lambda m: m,
) -> bytes:
    """The example bundle zipped with documents edited and the manifest rehashed."""
    files = _files()
    for path, edit in edits.items():
        if path.endswith(".json"):
            files[path] = json.dumps(edit(json.loads(files[path]))).encode()
            continue
        lines = [json.dumps(edit(json.loads(line))) for line in files[path].splitlines()]
        files[path] = ("\n".join(lines) + "\n").encode()
    document = json.loads(files["bundle.json"])
    for entry in document["files"]:
        data = files[entry["path"]]
        entry.update(sha256=sha256_hex(data), size=len(data))
    files["bundle.json"] = json.dumps(manifest(document)).encode()
    return to_zip(files)


async def _chunks(data: bytes) -> AsyncIterator[bytes]:
    yield data


def _documents(report: ValidationReport) -> list[object]:
    """Suites and runs as stored; each import gives a run a new id, so run ids are left out."""

    def run(r: LoadedRun) -> object:
        document = {k: v for k, v in r.document.items() if k not in ("id", "ext")}
        return document, [{**i, "run_id": None} for i in r.items], r.scores, r.reviews

    return [*((s.document, s.cases) for s in report.suites), *(run(r) for r in report.runs)]


async def _setup(
    db_session: AsyncSession,
    factory: async_sessionmaker[AsyncSession],
    role: WorkspaceRole,
    evals: EvalsSettings | None = None,
) -> tuple[EvalService, Subject, Subject]:
    settings = bare_settings().model_copy(update={"evals": evals} if evals else {})
    a = await make_tenant(db_session, platform="web", workspace_id="team-a")
    b = await make_tenant(db_session, platform="web", workspace_id="team-b")
    return (
        EvalService(factory, settings),
        Subject(tenant_id=a.id, platform="web", key="alex", role=role),
        Subject(tenant_id=b.id, platform="web", key="sam", role=role),
    )


async def test_bundle_when_exported_and_imported_elsewhere_then_documents_are_equal(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    service, alex, sam = await _setup(db_session, db_session_factory, "member")
    first = await service.import_bundle(alex, _chunks(to_zip(_files())))
    assert [s.id for s in first.suites] == [SUITE], "the suite lands under its id"
    request = ExportRequest(suites=[SuitePick(id=SUITE)], runs=first.runs)
    exported = await (await service.export_bundle(alex, request)).read()
    there_report = await service.import_bundle(sam, _chunks(exported))
    request = ExportRequest(suites=[SuitePick(id=SUITE)], runs=there_report.runs)
    again = await (await service.export_bundle(sam, request)).read()
    original, there, back = (
        validate_bundle(s) for s in (EXAMPLE, ZipSource(exported), ZipSource(again))
    )
    assert there.ok and back.ok, f"exports validate: {there.problems} {back.problems}"
    assert _documents(there) == _documents(original), "export keeps every document as imported"
    assert _documents(back) == _documents(there), "import then export changes nothing"


async def test_unscrubbed_bundle_when_imported_then_only_an_accepting_admin_succeeds(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    service, admin, _ = await _setup(db_session, db_session_factory, "admin")
    member = Subject(tenant_id=admin.tenant_id, platform="web", key="kim", role="member")
    data = _edited({}, lambda m: m | {"scrub": {"status": "unscrubbed", "unchecked_blobs": 0}})
    with pytest.raises(EvalForbidden, match="must accept"):
        await service.import_bundle(admin, _chunks(data))
    with pytest.raises(EvalForbidden, match="owner or an admin"):
        await service.import_bundle(member, _chunks(data), accept_unscrubbed=True)
    report = await service.import_bundle(admin, _chunks(data), accept_unscrubbed=True)
    [run_id] = report.runs
    assert run_id != RUN, "an accepting admin imports it, under a new id"
    sam = Subject(tenant_id=admin.tenant_id, platform="web", key="sam", role="member")
    with pytest.raises(EvalForbidden, match="not scrubbed"):
        await service.share(admin, SUITE, [Share(kind="person", id="sam", role="viewer")])
    with pytest.raises(EvalNotFound):
        await service.run(sam, run_id)  # the run came unscrubbed: shares never reach it


async def test_share_when_unscrubbed_case_is_added_then_viewers_lose_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    service, alex, _ = await _setup(db_session, db_session_factory, "member")
    sam = Subject(tenant_id=alex.tenant_id, platform="web", key="sam", role="member")
    await service.import_bundle(alex, _chunks(to_zip(_files())))
    await service.share(alex, SUITE, [Share(kind="person", id="sam", role="viewer")])
    assert [s.id for s in await service.suites(sam)] == [SUITE], "a scrubbed suite is shared"
    case = json.loads(EXAMPLE.read(CASES))
    del case["provenance"]["scrub"]  # no scrub record reads as unscrubbed
    ref = await service.put_case(alex, SUITE, case)
    with pytest.raises(EvalNotFound):
        await service.case(sam, SUITE, case["id"])
    await service.save_suite(
        alex, SuiteDraft(id=SUITE, name="Support", cases=[SuiteCasePick(id=ref.id)])
    )
    assert await service.suites(sam) == [], "a viewer no longer sees it"
    with pytest.raises(EvalNotFound):
        await service.cases(sam, SUITE)
    assert [c.revision for c in await service.cases(alex, SUITE)] == [2], "the owner still does"


async def test_draft_when_viewer_or_unscrubbed_case_then_refused_before_any_model_call(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    service, alex, _ = await _setup(db_session, db_session_factory, "member")
    sam = Subject(tenant_id=alex.tenant_id, platform="web", key="sam", role="member")
    await service.import_bundle(alex, _chunks(to_zip(_files())))
    await service.share(alex, SUITE, [Share(kind="person", id="sam", role="viewer")])
    case = json.loads(EXAMPLE.read(CASES))

    async def paid(*_: object) -> Completion:
        raise AssertionError("no model call")

    with pytest.raises((EvalForbidden, EvalNotFound)):
        await service.draft_expectations(sam, SUITE, [case["id"]], complete=paid, confirm=True)
    del case["provenance"]["scrub"]
    ref = await service.put_case(alex, SUITE, case)
    await service.save_suite(
        alex, SuiteDraft(id=SUITE, name="Support", cases=[SuiteCasePick(id=ref.id)])
    )
    with pytest.raises(EvalRefused, match="only scrubbed"):
        await service.draft_expectations(alex, SUITE, [case["id"]], complete=paid, confirm=True)


async def test_imported_run_when_unfinished_then_stored_as_cancelled_record(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    service, alex, _ = await _setup(db_session, db_session_factory, "member")
    approval = {"by": {"kind": "person", "id": "x"}, "at": "2026-01-05T00:00:00Z", "cap_usd": 99}
    run_path, items_path = f"runs/{RUN}/run.json", f"runs/{RUN}/items.jsonl"
    data = _edited(
        {
            run_path: lambda r: (
                r | {"status": "running", "origin": {"kind": "local"}} | {"approval": approval}
            ),
            items_path: lambda i: i | {"status": "pending"},
        }
    )
    [run_id] = (await service.import_bundle(alex, _chunks(data))).runs
    run = await service.run(alex, run_id)
    assert isinstance(run, Run) and run.id.startswith("run-"), (
        "a new id: the bundle's may name an arm"
    )
    assert run.ext is not None and run.ext["daimon.imported_id"] == RUN, (
        "the bundle's id stays a note"
    )
    assert (run.status, run.origin.kind, run.approval) == ("cancelled", "imported", None), run
    assert run.origin.deployment == "example", "the origin names the source deployment"
    async with db_session_factory() as session:
        found = await store.run_by_key(session, tenant_id=alex.tenant_id, key=run_id)
        assert found is not None and found.origin == "imported", "never queued as local work"
        items, _, _ = await store.run_parts(session, run_id=found.id)
    assert [(i["status"], i["run_id"]) for i in items] == [("cancelled", run_id)], "items follow"


async def test_case_when_it_names_a_blob_from_another_suite_then_refused_like_a_missing_one(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    service, alex, _ = await _setup(db_session, db_session_factory, "member")
    kim = Subject(tenant_id=alex.tenant_id, platform="web", key="kim", role="member")
    await service.import_bundle(alex, _chunks(to_zip(_files())))
    await service.save_suite(kim, SuiteDraft(id="mine", name="Mine"), new=True)
    case = json.loads(EXAMPLE.read(CASES))
    sha = case["turn"]["messages"][0]["attachments"][0]["blob"]["sha256"]
    for key in (sha, "0" * 64):
        with pytest.raises(EvalNotFound, match="No such file here"):
            await service.blob(kim, key)  # the same answer whether or not the file exists
    _, content = await service.blob(alex, sha)
    assert content == EXAMPLE.read(f"blobs/sha256/{sha}"), "the suite's owner reads it"
    with pytest.raises(EvalRefused, match="the suite does not have") as refused:
        await service.put_case(kim, "mine", case)  # last: a refusal rolls the test back
    assert refused.value.problems == (sha,), "the refused hash is listed"


async def test_trusted_keys_when_set_then_only_bundles_they_signed_import(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    key = Ed25519PrivateKey.generate()
    public = base64.b64encode(key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw))
    evals = EvalsSettings(trusted_keys=[public.decode()])
    service, admin, _ = await _setup(db_session, db_session_factory, "admin", evals)
    with pytest.raises(EvalForbidden, match="signed by a trusted key"):
        await service.import_bundle(admin, _chunks(to_zip(_files())))
    report = await service.import_bundle(admin, _chunks(_edited({}, lambda m: sign(m, key))))
    assert report.signature == "valid", "a bundle a trusted key signed imports"


async def test_suite_when_imported_from_an_unscrubbed_bundle_then_its_version_is_unscrubbed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    service, admin, _ = await _setup(db_session, db_session_factory, "admin")
    data = _edited({}, lambda m: m | {"scrub": {"status": "unscrubbed", "unchecked_blobs": 0}})
    await service.import_bundle(admin, _chunks(data), accept_unscrubbed=True)
    async with db_session_factory() as session:
        suite = await store.suite_by_key(session, tenant_id=admin.tenant_id, key=SUITE)
        assert suite is not None
        scrub = await store.version_scrub(session, suite_id=suite.id, version=1)
    assert (scrub, suite.scrub_status) == ("unscrubbed", "unscrubbed"), "the manifest's word holds"


async def test_run_when_a_reviewer_reads_it_then_arms_and_item_ids_are_neutral(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    service, alex, _ = await _setup(db_session, db_session_factory, "member")
    sam = Subject(tenant_id=alex.tenant_id, platform="web", key="sam", role="member")
    [run_id] = (await service.import_bundle(alex, _chunks(to_zip(_files())))).runs
    await service.share(alex, SUITE, [Share(kind="person", id="sam", role="reviewer")])
    run = await service.run(sam, run_id)
    assert isinstance(run, BlindRun) and run.arms == ["Arm 1"], "arms are labelled"
    assert "kind" not in run.model_dump_json(), "no arm kind tells the arm"
    [summary] = await service.items(sam, run_id, Page())
    assert summary.arm_id == "Arm 1" and summary.key == summary.id, "no arm in the item key"
    item = await service.item(sam, summary.id)
    assert (item.id, item.arm_id) == (summary.id, "Arm 1"), "nor in the item id"
    owner = await service.run(alex, run_id)
    assert isinstance(owner, Run) and [a.id for a in owner.arms] == ["baseline-a"], "owner: real"
    assert (await service.run(alex, run_id, blind=True)).model_dump()["arms"] == ["Arm 1"]


_URL = "https://target.example/mcp"


def _target_run(
    *, backend: str = "probe", profile: str = "alex", context: str | None = None,
    declared: bool = True, confirm: str | None = None, reset_as: str | None = None,
) -> tuple[Suite, list[Case], list[Arm]]:  # fmt: skip
    case = eval_case({"targets": [{"name": "records", "personas": {"u1": {"profile": profile}}}]})
    reset = TargetReset.model_validate({"tool": "reset", "as": reset_as}) if reset_as else None
    target = SuiteTarget(name="records", url=_URL, confirm=confirm, reset=reset)
    suite = Suite(id="s", version=1, name="S", cases=[], targets=[target] if declared else None)
    arm = Arm(id="a", label="A", kind="live",
              live=LiveArm(backend=backend, model="m", context_profile=context))  # fmt: skip
    return suite, [case], [arm]


@pytest.mark.parametrize(("kwargs", "safety", "refused"), [
    ({}, "read_only", None),
    ({"confirm": "x"}, "draft_then_cancel", None),
    ({}, "draft_then_cancel", "can't tell a confirm"),
    ({"backend": "anthropic"}, "read_only", "only on CLI or probe arms"),
    ({"profile": "sam"}, "read_only", "no login for sam"),
    ({"reset_as": "admin"}, "read_only", "no login for admin"),
    ({"context": "bare"}, "read_only", "context profile this suite lacks"),
    ({"declared": False}, "read_only", "not declared in the suite"),
])  # fmt: skip
def test_target_refusal_when_run_cannot_reach_its_target_then_says_why(
    kwargs: dict[str, Any], safety: Safety, refused: str | None
) -> None:
    suite, cases, arms = _target_run(**kwargs)
    reason = target_refusal(suite, cases, arms, safety, {(_URL, "alex")})
    assert (reason is None) if refused is None else (reason and refused in reason), reason


async def test_suite_targets_when_saved_then_admins_name_connected_servers_and_set_logins(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="web", workspace_id="team-a")

    async def servers(tenant_id: uuid.UUID) -> list[str]:
        return [_URL + "/"]

    settings = bare_settings()
    evals = EvalService(db_session_factory, settings, servers=servers)
    admin = Subject(tenant_id=tenant.id, platform="web", key="alex", role="admin")
    member = Subject(tenant_id=tenant.id, platform="web", key="sam", role="member")
    case = eval_case({"targets": [{"name": "records", "personas": {"u1": {"profile": "alex"}}}]})
    await evals.save_suite(member, SuiteDraft(id="live", name="Live"), new=True)
    ref = await evals.put_case(member, "live", to_document(case))
    pick = [SuiteCasePick(id=ref.id)]

    def draft(url: str = _URL) -> SuiteDraft:
        return SuiteDraft(id="live", name="Live", cases=pick,
                          targets=[SuiteTarget(name="records", url=url)],
                          context_profiles=[ContextProfile(id="docs", files=[])])  # fmt: skip

    with pytest.raises(EvalForbidden, match="admin or an owner"):
        await evals.save_suite(member, draft())
    with pytest.raises(EvalRefused) as stray:
        await evals.save_suite(admin, draft("https://elsewhere.example/mcp"))
    assert stray.value.problems == ("records",), "a server no agent connects is refused"
    await evals.save_suite(admin, draft())
    await evals.save_suite(member, draft())  # unchanged targets: an owner may save
    with pytest.raises(EvalForbidden):
        await evals.set_target_login(member, "live", "records", "alex", b"x")
    await evals.set_target_login(admin, "live", "records", "alex", b"cipher")
    await evals._pin(member, "live", [])  # pyright: ignore[reportPrivateUsage]
    pinned = await evals.suite(member, "live")
    assert pinned.targets and pinned.context_profiles, "a new version keeps targets and profiles"
    logins = await evals.target_logins(member, "live")
    assert [x.model_dump() for x in logins] == [
        {"target": "records", "profile": "alex", "set": True}
    ], "only whether a login is set comes back"  # fmt: skip
    await evals.set_target_login(admin, "live", "records", "alex", None)
    assert not (await evals.target_logins(admin, "live"))[0].set, "a deleted login is unset"
    await evals.set_target_login(admin, "live", "records", "alex", b"cipher")
    await evals.save_suite(admin, draft(_URL + "/"))
    assert not (await evals.target_logins(admin, "live"))[0].set, (
        "a changed URL drops the old server's logins"
    )


async def test_run_start_when_cases_call_a_target_then_owners_read_and_admins_write(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    # Committing sessions: a refused start rolls back only its own transaction.
    db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform="web", workspace_id="team-a")
        await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("100"))

    async def servers(tenant_id: uuid.UUID) -> list[str]:
        return [_URL]

    settings = bare_settings()
    admin = Subject(tenant_id=tenant.id, platform="web", key="alex", role="admin")
    member = Subject(tenant_id=tenant.id, platform="web", key="sam", role="member")
    other = Subject(tenant_id=tenant.id, platform="web", key="kim", role="member")
    evals = EvalService(db_session_factory, settings, servers=servers)
    scrubbed = {"kind": "authored", "scrub": {"status": "scrubbed", "policy": "default"}}
    personas = {"u1": {"profile": "alex"}}
    case = eval_case({"targets": [{"name": "records", "personas": personas}]}, provenance=scrubbed)
    await evals.save_suite(member, SuiteDraft(id="live", name="Live"), new=True)
    ref = await evals.put_case(member, "live", to_document(case))
    suite = await evals.save_suite(admin, SuiteDraft(
        id="live", name="Live", cases=[SuiteCasePick(id=ref.id)],
        targets=[SuiteTarget(name="records", url=_URL, confirm="confirm")],
    ))  # fmt: skip
    await evals.share(member, "live", [Share(kind="person", id="kim", role="editor")])
    await evals.save_arm(member, Arm(id="probe", label="Probe", kind="live",
                                     live=LiveArm(backend="probe", model="none")))  # fmt: skip
    runs = RunService(db_session_factory, settings, evals)
    read = RunDraft(suite=SuitePin(id="live", version=suite.version), arm_ids=["probe"])
    write = read.model_copy(update={"safety": "draft_then_cancel"})
    with pytest.raises(EvalRefused, match="no login for alex"):
        await runs.start(member, read, cap_usd=1)
    await evals.set_target_login(admin, "live", "records", "alex", b"cipher")
    with pytest.raises(EvalForbidden, match="suite's owner"):
        await runs.start(other, read, cap_usd=1)
    with pytest.raises(EvalForbidden, match="writes against a live target"):
        await runs.start(member, write, cap_usd=1)
    assert (await runs.start(member, read, cap_usd=1)).safety == "read_only"
    assert (await runs.start(admin, write, cap_usd=1)).safety == "draft_then_cancel"


def test_case_problems_when_target_personas_or_probe_are_unmapped_then_listed() -> None:
    targets = [{"name": "records", "personas": {"u9": {"profile": "alex"}}}]
    case = eval_case({"targets": targets}, probe=[{"target": "other", "tool": "t", "as": "u1"}])
    problems = case_problems(to_document(case), need_hash=False)
    assert problems == [
        "case: target records maps u9, who is not a participant",
        "case: target records does not map the requester",
        "case: probe call t as u1 on other is not mapped by the case's targets",
    ], problems


async def test_blind_export_when_owner_exports_then_items_are_neutral_and_key_is_apart(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    service, alex, _ = await _setup(db_session, db_session_factory, "member")
    [run_id] = (await service.import_bundle(alex, _chunks(to_zip(_files())))).runs
    bundle = await service.blind_export(alex, run_id)
    with zipfile.ZipFile(io.BytesIO(await bundle.read())) as archive:
        names = archive.namelist()
        items = [json.loads(x) for x in archive.read("items.jsonl").splitlines()]
        cases = archive.read("cases.jsonl").decode()
    key = await service.blind_key(alex, run_id)
    assert {"items.jsonl", "cases.jsonl"} <= set(names), "items and case views are exported"
    [item] = items
    assert (item["arm_id"], item["id"] in key.items) == ("Arm 1", True), "an opaque id and label"
    assert "baseline-a" not in json.dumps(items) + cases + bundle.name, "no arm name leaks"
    assert key.arms == {"Arm 1": "baseline-a"}, "the key names the arm"
    assert key.items[item["id"]].arm_id == "baseline-a", "and each item's arm"
    sam = Subject(tenant_id=alex.tenant_id, platform="web", key="sam", role="member")
    await service.share(alex, SUITE, [Share(kind="person", id="sam", role="editor")])
    with pytest.raises(EvalForbidden):
        await service.blind_export(sam, run_id)


async def test_summary_when_run_listed_a_target_then_contract_and_arm_extras_are_reported(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    service, alex, _ = await _setup(db_session, db_session_factory, "member")
    [run_id] = (await service.import_bundle(alex, _chunks(to_zip(_files())))).runs

    def listing(seq: int, tool: str, persona: str, is_error: bool = False) -> JsonObject:
        tools = [{"name": tool, "inputSchema": {"type": "object"}}]
        return {"seq": seq, "surface": "mcp", "server": "crm", "tool": "tools/list",
                "origin": "live", "response": {"result": {"tools": tools}, "is_error": is_error},
                "rpc": {"method": "tools/list", "persona": persona}}  # fmt: skip

    calls = [listing(1, "broken", "u1", True), listing(2, "hidden", "u9"), listing(3, "find", "u1")]
    async with db_session_factory() as session, session.begin():
        run = await store.run_by_key(session, tenant_id=alex.tenant_id, key=run_id)
        assert run is not None
        [row] = await store.items_of_run(session, run_id=run.id, offset=0, limit=1)
        for call in calls:
            await eval_world.record_call(
                session, item_id=row.id, tenant_id=alex.tenant_id, document=call
            )  # fmt: skip
        removed = {(row.case_key, "u9")}
        first = await eval_world.first_listings(session, run_id=run.id, removed=removed)
    assert first["crm"]["seq"] == 3, "error replies and removed personas' listings are skipped"
    summary = await ScoringService(db_session_factory, service._settings, service).summary(
        alex, run_id
    )  # fmt: skip
    [contract] = summary.contracts
    assert (contract.target, contract.saved, contract.unannotated) == ("crm", False, ["hidden"]), (
        "the case does not remove u9, so its listing is the run's first good one"
    )
    [arm] = summary.arms
    assert (arm.labels, arm.safety) == ({}, None), "no failure labels and no live calls counted"


async def test_visitor_when_listing_suites_then_refused_and_a_member_is_not(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Evals have no switch: a member lists suites by default, a visitor never does."""
    service, member, _ = await _setup(db_session, db_session_factory, "member")
    assert await service.suites(member) == [], "a member reaches evals with nothing set"
    visitor = Subject(tenant_id=member.tenant_id, platform="web", key="vic", role="visitor")
    with pytest.raises(EvalForbidden, match="for members"):
        await service.suites(visitor)
