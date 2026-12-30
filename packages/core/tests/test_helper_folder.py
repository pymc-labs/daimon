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


def _archive(
    *members: tuple[str, bytes | tarfile.TarInfo],
    pax: dict[str, str] | None = None,
    kind: bytes = tarfile.REGTYPE,
    format: int = tarfile.PAX_FORMAT,
) -> io.BytesIO:
    """A tar.gz of `members`; `pax` and `kind` are the extra headers and type of its files."""
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz", format=format) as tar:
        for name, body in members:
            if isinstance(body, tarfile.TarInfo):
                body.name = name
                tar.addfile(body)
                continue
            info = tarfile.TarInfo(name)
            info.size, info.type, info.pax_headers = len(body), kind, pax or {}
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


def _sparse(gaps: int) -> io.BytesIO:
    """A file with gaps, whose list of `gaps` parts stands before its data."""
    pax = {
        "GNU.sparse.major": "1",
        "GNU.sparse.minor": "0",
        "GNU.sparse.name": "disk.img",
        "GNU.sparse.realsize": "1000",
    }
    body = f"{gaps}\n".encode() + b"0\n0\n" * gaps
    return _archive(("disk.img", body + b"\0" * (-len(body) % 512)), pax=pax)


@pytest.mark.parametrize(
    ("archive", "said"),
    [
        (_archive(("a", b""), pax={"comment": "x" * 1_000_000}), "details over 1 MB"),
        (_archive(("a", b""), ("x" * 1_000_000, b""), format=tarfile.GNU_FORMAT), "over 1 MB"),
        (_sparse(250_000), "over 1 MB"),
        (_sparse(1), "'disk.img' has gaps in it .* on its own"),
        (_archive(*[("p", b"8 a=bcd\n")] * 900, kind=tarfile.XHDTYPE), "not a tar.gz"),
        (_archive(*[("a", b"")] * 10_001), "more than 10,000"),
    ],
    ids=["header", "long name", "sparse map", "sparse file", "chained headers", "entries"],
)
def test_a_small_archive_cannot_use_up_the_server(archive: io.BytesIO, said: str) -> None:
    with pytest.raises(BadArchiveError, match=said):
        list(read_archive(archive))


def test_a_file_that_is_left_out_does_not_count_as_a_header() -> None:
    long = "x" * 5_000
    archive = _archive(("big", b"\0" * (MAX_UPLOAD_BYTES + 1)), (long, b"no"), ("ok.txt", b"hi"))

    assert list(read_archive(archive)) == [
        LeftOut("big", "it is over 24 MB"),
        LeftOut("x" * 300, "its path is not allowed"),
        ArchiveFile("ok.txt", b"hi"),
    ]


def test_the_commands_name_the_same_link_for_every_move() -> None:
    pull, push, push_file, delete_file = folder_commands("https://d.example/helper-folder/tok")
    assert (
        pull
        == 'mkdir -p shared && curl -sSf "https://d.example/helper-folder/tok" | tar -xz -C shared'
    )
    assert push == 'tar -cz -C shared . | curl -sS -T - "https://d.example/helper-folder/tok"'
    for one in (push_file, delete_file):
        assert one.endswith('"https://d.example/helper-folder/tok/<path>"')
