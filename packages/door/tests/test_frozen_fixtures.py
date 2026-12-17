"""The contract, the two kept erasure requests and the four confirmation-card examples are
frozen by content.

`door_fixtures/SHA256SUMS` lists the SHA-256 of `CONTRACT.md`, `erasure-erase.json`,
`erasure-preview.json` and every file in `door_fixtures/card/`. One of them added, removed or
changed fails here. One changes only with a written contract revision, made in the same change
as the code, with `SHA256SUMS` updated (`sha256sum` format, paths relative to the folder,
sorted). The written request examples need no freeze: `test_examples.py` checks each one against
what `write_examples.py` writes."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from . import write_examples
from .support import FOLDER

SUMS = FOLDER / "SHA256SUMS"
FROZEN = ("CONTRACT.md", "erasure-erase.json", "erasure-preview.json")
"""The frozen files outside `card/`."""


def _listed() -> dict[str, str]:
    lines = SUMS.read_text(encoding="utf-8").splitlines()
    pairs = [line.split("  ", 1) for line in lines]
    assert all(len(pair) == 2 for pair in pairs), "every line is `<sha256>  <path>`"
    paths = [path for _, path in pairs]
    assert len(paths) == len(set(paths)), "each path is listed once"
    assert paths == sorted(paths), "sorted by path"
    return {path: digest for digest, path in pairs}


def test_every_frozen_file_has_exactly_the_hash_sha256sums_lists() -> None:
    listed = _listed()
    files = [FOLDER / name for name in FROZEN]
    files += [path for path in (FOLDER / "card").rglob("*") if path.is_file()]
    found = {
        path.relative_to(FOLDER).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in files
        if path.is_file()
    }
    assert set(FROZEN) <= found.keys(), "the contract and the kept erasure requests are there"
    assert any(path.startswith("card/") for path in found), "the cards are there"
    assert sorted(found.keys() - listed.keys()) == [], "a file was added without a revision"
    assert sorted(listed.keys() - found.keys()) == [], "a frozen file was removed"
    changed = sorted(path for path in listed if found[path] != listed[path])
    assert changed == [], "a frozen file changed without a contract revision"


def test_example_writer_revises_only_the_contract_hash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    existing = SUMS.read_text(encoding="utf-8").splitlines()
    (tmp_path / "SHA256SUMS").write_text("\n".join(existing) + "\n", encoding="utf-8")
    (tmp_path / "CONTRACT.md").write_text("revised contract\n", encoding="utf-8")
    monkeypatch.setattr(write_examples, "FOLDER", tmp_path)
    revised = write_examples.written_sums().splitlines()
    digest = hashlib.sha256(b"revised contract\n").hexdigest()
    assert revised == [f"{digest}  CONTRACT.md", *existing[1:]], (
        "regenerating examples must preserve each independent card and erasure freeze"
    )
