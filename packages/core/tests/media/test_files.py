"""Files for a self-hosted workspace: only that backend gets bytes, within the caps."""

import asyncio
import base64

import pytest
from daimon.core.media import files
from daimon.core.media.files import (
    MAX_FILE_BYTES,
    MAX_FILES,
    MAX_TOTAL_BYTES,
    WorkspaceFile,
    kept,
    safe_filename,
    workspace_file_blocks,
)
from mux.drivers.selfhosted import wire
from mux.profiles import PROFILES

SELFHOSTED = "selfhosted.loop"
READS: list[str] = []


def shared(data: bytes | None, name: str = "report.pdf", size: int | None = None) -> WorkspaceFile:
    async def read() -> bytes | None:
        READS.append(name)
        return data

    return WorkspaceFile(name, size, read)


@pytest.fixture(autouse=True)
def _clear_reads() -> None:
    READS.clear()


def test_the_caps_fit_inside_what_the_harness_accepts() -> None:
    assert MAX_FILE_BYTES <= wire.FILE_PART_MAX_BYTES
    assert MAX_TOTAL_BYTES <= wire.FILE_PARTS_MAX_BYTES


@pytest.mark.parametrize(
    "name",
    ["report.pdf", "../../etc/passwd", "..hidden", "résumé final.pdf", "", "." * 200, "a" * 300],
)
def test_a_name_is_always_one_the_harness_accepts(name: str) -> None:
    safe = safe_filename(name)
    wire.FilePart(media_type="text/plain", filename=f"2-{safe}", data_b64="")


async def test_only_a_self_hosted_backend_reads_a_file() -> None:
    for profile in PROFILES:
        READS.clear()
        blocks = await workspace_file_blocks(profile, [shared(b"%PDF-1.7")])
        assert bool(blocks) == (PROFILES[profile].provider == "selfhosted"), profile
        assert bool(READS) == bool(blocks), "other backends read nothing"


async def test_a_file_becomes_one_block_with_its_bytes_and_type() -> None:
    [block] = await workspace_file_blocks(SELFHOSTED, [shared(b"%PDF-1.7", "My Report.pdf")])
    assert block == {
        "type": "file",
        "filename": "My_Report.pdf",
        "source": {
            "type": "base64",
            "media_type": "application/pdf",
            "data": base64.standard_b64encode(b"%PDF-1.7").decode(),
        },
    }
    [unknown] = await workspace_file_blocks(SELFHOSTED, [shared(b"x", "data.zzz")])
    assert unknown["source"]["media_type"] == "application/octet-stream"


async def test_kept_bytes_read_back() -> None:
    [block] = await workspace_file_blocks(SELFHOSTED, [WorkspaceFile("a.txt", 1, kept(b"a"))])
    assert block["source"]["data"] == base64.standard_b64encode(b"a").decode()


async def test_a_file_over_the_cap_is_not_even_read() -> None:
    big = shared(b"x", "big.bin", size=MAX_FILE_BYTES + 1)
    assert await workspace_file_blocks(SELFHOSTED, [big]) == []
    assert READS == []


async def test_bytes_over_the_cap_are_left_out_when_the_size_was_unknown() -> None:
    liar = shared(b"x" * (MAX_FILE_BYTES + 1), "big.bin")
    ok = shared(b"ok", "ok.txt")
    names = [b["filename"] for b in await workspace_file_blocks(SELFHOSTED, [liar, ok])]
    assert names == ["ok.txt"]


async def test_all_files_of_a_turn_share_one_total() -> None:
    each = MAX_FILE_BYTES
    fits = MAX_TOTAL_BYTES // each
    many = [shared(b"x" * each, f"f{i}.bin") for i in range(fits + 2)]
    blocks = await workspace_file_blocks(SELFHOSTED, many)
    assert len(blocks) == fits
    assert sum(len(base64.b64decode(b["source"]["data"])) for b in blocks) <= MAX_TOTAL_BYTES


async def test_a_turn_carries_at_most_so_many_files() -> None:
    many = [shared(b"x", f"f{i}.txt") for i in range(MAX_FILES + 5)]
    assert len(await workspace_file_blocks(SELFHOSTED, many)) == MAX_FILES


async def test_a_file_that_cannot_be_read_is_skipped_and_the_rest_go(monkeypatch) -> None:
    async def broken() -> bytes | None:
        raise OSError("gone")

    async def stalled() -> bytes | None:
        await asyncio.sleep(60)

    items = [
        WorkspaceFile("broken.txt", 1, broken),
        WorkspaceFile("stalled.txt", 1, stalled),
        shared(None, "missing.txt"),
        shared(b"", "empty.txt"),
        shared(b"fine", "fine.txt"),
    ]
    monkeypatch.setattr(files, "READ_TIMEOUT_S", 0.01)
    blocks = await workspace_file_blocks(SELFHOSTED, items)
    assert [b["filename"] for b in blocks] == ["fine.txt"]
