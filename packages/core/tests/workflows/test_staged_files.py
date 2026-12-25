"""A provider step's files outlive their first post and go with their run."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from daimon.core.headless_runner import LaneFiles
from daimon.core.output_runtime import SessionOutput
from daimon.core.routine_files import (
    PREFIX,
    ROUTINE_FILES_FAILED,
    STEP_FILES_FAILED,
    RoutinePayload,
    decode_payload,
    deliver_routine_files,
    file_key,
    read_file,
    stage_files,
)
from daimon.core.stores import workflow_runs
from daimon.core.stores.file_uploads import (
    MAX_UPLOAD_BYTES,
    delete_stale_unowned_uploads,
    get_upload,
    workflow_output_title,
)
from daimon.testing.workflows import make_world
from sqlalchemy.ext.asyncio import AsyncSession


class _Outputs:
    session_id = "ses_provider"
    settles = False
    skipped_output_entries: tuple[tuple[str, str], ...] = ()

    async def list_outputs(self) -> tuple[SessionOutput, ...]:
        return (SessionOutput("a1", "report.csv", "text/csv", 4),)

    async def read_output(self, output_id: str) -> bytes:
        return b"a,b\n"

    async def delete_output(self, output_id: str) -> None:
        pass


class _SkippedOutputs(_Outputs):
    skipped_output_entries = (("outputs/linked.csv", "link"),)


class _BrokenOutputs(_Outputs):
    async def list_outputs(self) -> tuple[SessionOutput, ...]:
        raise RuntimeError("listing database failed")


async def test_lane_snapshot_remembers_skipped_links() -> None:
    saved: list[frozenset[str]] = []

    async def take(keys: frozenset[str]) -> None:
        saved.append(keys)

    lane = LaneFiles(take=take)
    await lane.snapshot(_SkippedOutputs())
    expected = frozenset({file_key("a1"), file_key("skipped:link:outputs/linked.csv")})
    assert lane.keys == expected
    assert saved == [expected]


async def test_staging_keeps_plain_file_and_names_skipped_link(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    files, notes = await stage_files(
        world.sm,
        _SkippedOutputs(),
        tenant_id=world.tenant_id,  # type: ignore[arg-type]
    )
    assert [file.filename for file in files] == ["report.csv"]
    assert notes == [
        "`linked.csv` could not be sent because it was a link. Ask me to save it as a regular file."
    ]


async def test_staging_does_not_repeat_a_link_held_before_the_step(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    earlier = {file_key("a1"), file_key("skipped:link:outputs/linked.csv")}
    files, notes = await stage_files(
        world.sm, _SkippedOutputs(), tenant_id=world.tenant_id, step=True, earlier=earlier
    )
    assert files == [] and notes == []


async def test_any_listing_failure_keeps_the_routine_or_step_reply(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    for step, expected in ((False, ROUTINE_FILES_FAILED), (True, STEP_FILES_FAILED)):
        files, notes = await stage_files(
            world.sm, _BrokenOutputs(), tenant_id=world.tenant_id, step=step
        )
        assert files == [] and notes == [expected]


async def test_staged_files_when_posted_twice_then_stay_until_their_run_is_deleted(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    run = await world.run()
    files, _ = await stage_files(
        world.sm,
        _Outputs(),  # type: ignore[arg-type]
        tenant_id=world.tenant_id,
        title=workflow_output_title(run.id),
    )
    payload = PREFIX + RoutinePayload(text="", files=files).model_dump_json()
    sent: list[bytes] = []

    async def post(file: Any) -> None:
        sent.append(file.content)

    async def notice(text: str) -> None:
        raise AssertionError(text)

    async def may_post() -> bool:
        return True

    for _ in range(2):
        await deliver_routine_files(
            None,
            payload,
            max_bytes=10,
            post=post,
            notice=notice,
            may_post=may_post,
            sessions=world.sm,
            tenant_id=world.tenant_id,
            keep_staged=True,
        )
    assert sent == [b"a,b\n", b"a,b\n"], "a second post reads the same staged file"
    ref = decode_payload(payload).files[0]
    assert await read_file(None, ref, world.sm, world.tenant_id) == b"a,b\n", "so does the page"
    async with world.sm.begin() as s:
        swept = await delete_stale_unowned_uploads(
            s, created_before=datetime.now(UTC) + timedelta(days=400), limit=10
        )
    assert swept == 0, "the age sweep leaves a run's files"

    async with world.sm.begin() as s:
        await workflow_runs.delete_runs(s, [run.id])
    async with world.sm() as s:
        gone = await get_upload(s, tenant_id=world.tenant_id, handle_id=ref.file_id)
    assert gone is None, "the files go with the run"


class _Many(_Outputs):
    """A provider session holding a file over the upload limit and twelve small ones."""

    def __init__(self) -> None:
        self.read: list[str] = []

    async def list_outputs(self) -> tuple[SessionOutput, ...]:
        huge = SessionOutput("big", "huge.bin", "text/plain", MAX_UPLOAD_BYTES + 1)
        return (huge, *(SessionOutput(f"o{n}", f"f{n}.txt", "text/plain", 4) for n in range(12)))

    async def read_output(self, output_id: str) -> bytes:
        self.read.append(output_id)
        return b"a,b\n"


async def test_a_workflow_step_names_each_file_it_could_not_stage_in_the_runs_words(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f")
    outputs = _Many()
    files, notes = await stage_files(
        world.sm,
        outputs,  # type: ignore[arg-type]
        tenant_id=world.tenant_id,
        step=True,
    )
    later = await stage_files(
        world.sm,
        outputs,  # type: ignore[arg-type]
        tenant_id=world.tenant_id,
        step=True,
        earlier={file_key(m.id) for m in await outputs.list_outputs()},
    )
    assert later == ([], []), "a later step on the lane stages and warns about none"
    assert len(files) == len(outputs.read) == 10, "ten staged, the rest never read"
    assert notes == [
        "`huge.bin` (22.9 MB) was too large to keep, so the step went without it.",
        "Kept 10 of the 12 files this step made, the most a step keeps.",
    ], notes
