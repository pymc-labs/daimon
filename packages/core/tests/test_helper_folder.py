"""The helper folder's paths and archives: what comes out of an upload, and what never does."""

import io
import tarfile

import pytest
from daimon.core.helper_folder import (
    ArchiveFile,
    BadArchiveError,
    LeftOut,
    clean_path,
    folder_commands,
    read_archive,
)
from daimon.core.stores.file_uploads import MAX_UPLOAD_BYTES


def _archive(*members: tuple[str, bytes | tarfile.TarInfo]) -> io.BytesIO:
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz") as tar:
        for name, body in members:
            if isinstance(body, tarfile.TarInfo):
                body.name = name
                tar.addfile(body)
                continue
            info = tarfile.TarInfo(name)
            info.size = len(body)
            tar.addfile(info, io.BytesIO(body))
    out.seek(0)
    return out


@pytest.mark.parametrize(
    ("raw", "clean"),
    [
        ("a.txt", "a.txt"),
        ("./a.txt", "a.txt"),
        ("././a/b.txt", "a/b.txt"),
        ("/etc/passwd", None),
        ("a/../../b", None),
        ("..", None),
        ("a//b", None),
        ("a/./b", None),
        ("a/", None),
        ("", None),
        (".", None),
        ("a\nb", None),
        ("a\x00b", None),
        ("x" * 301, None),
        ("caf\udce9.txt", None),
    ],
)
def test_a_path_is_one_plain_relative_spelling_or_refused(raw: str, clean: str | None) -> None:
    assert clean_path(raw) == clean


def test_an_archive_gives_its_plain_files_and_names_what_it_leaves_out() -> None:
    link = tarfile.TarInfo()
    link.type, link.linkname = tarfile.SYMTYPE, "/etc/passwd"
    device = tarfile.TarInfo()
    device.type = tarfile.CHRTYPE
    folder = tarfile.TarInfo()
    folder.type = tarfile.DIRTYPE
    big = b"\0" * (MAX_UPLOAD_BYTES + 1)
    archive = _archive(
        (".", folder),
        ("./ok.txt", b"hi"),
        ("sub/deep.txt", b"deep"),
        ("../escape.txt", b"no"),
        ("/abs.txt", b"no"),
        ("link", link),
        ("dev", device),
        ("big.bin", big),
    )

    got = list(read_archive(archive))

    assert got[:2] == [ArchiveFile("ok.txt", b"hi"), ArchiveFile("sub/deep.txt", b"deep")]
    assert {(g.name, g.why) for g in got[2:] if isinstance(g, LeftOut)} == {
        ("../escape.txt", "its path is not allowed"),
        ("/abs.txt", "its path is not allowed"),
        ("link", "it is a link"),
        ("dev", "it is not a plain file"),
        ("big.bin", "it is over 24 MB"),
    }
    assert len(got) == 7, "nothing else comes out"


def test_an_entry_that_is_not_text_is_left_out_by_name_not_an_error() -> None:
    got = list(read_archive(_archive(("ok.txt", b"hi"), ("caf\udce9.txt", b"x"))))

    assert got == [ArchiveFile("ok.txt", b"hi"), LeftOut("caf?.txt", "its path is not allowed")]


def test_an_empty_folder_is_a_valid_empty_archive() -> None:
    assert list(read_archive(_archive())) == []


def test_an_archive_that_unpacks_past_the_limit_is_refused_as_it_is_read() -> None:
    archive = _archive(("a.bin", b"\0" * 6000), ("b.bin", b"\0" * 6000))
    with pytest.raises(BadArchiveError, match="unpacks to more than"):
        list(read_archive(archive, limit=10_000))


@pytest.mark.parametrize(
    "data",
    [b"", b"not an archive", b"\x1f\x8b" + b"\0" * 20, _archive(("a", b"x")).getvalue()[:-12]],
    ids=["empty", "plain text", "gzip header only", "cut short"],
)
def test_anything_that_is_not_an_archive_raises_the_one_error(data: bytes) -> None:
    with pytest.raises(BadArchiveError):
        list(read_archive(io.BytesIO(data)))


def test_the_commands_name_the_same_link_for_all_three_moves() -> None:
    pull, push, push_file = folder_commands("https://d.example/helper-folder/tok")
    assert (
        pull
        == 'mkdir -p shared && curl -sSf "https://d.example/helper-folder/tok" | tar -xz -C shared'
    )
    assert push == 'tar -cz -C shared . | curl -sS -T - "https://d.example/helper-folder/tok"'
    assert push_file.endswith('"https://d.example/helper-folder/tok/<path>"')
