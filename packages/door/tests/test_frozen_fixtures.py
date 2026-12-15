"""The contract and its recorded examples are frozen by content.

`door_fixtures/SHA256SUMS` lists the SHA-256 of `CONTRACT.md` and of each recorded example, the
four cards included. A file added, removed or changed fails here. A recorded file changes only
with a written contract revision, made in the same change as the code, with `SHA256SUMS` updated
(`sha256sum` format, paths relative to the folder, sorted)."""

from __future__ import annotations

import hashlib

from .support import FOLDER

SUMS = FOLDER / "SHA256SUMS"


def _listed() -> dict[str, str]:
    lines = SUMS.read_text(encoding="utf-8").splitlines()
    pairs = [line.split("  ", 1) for line in lines]
    assert all(len(pair) == 2 for pair in pairs), "every line is `<sha256>  <path>`"
    paths = [path for _, path in pairs]
    assert len(paths) == len(set(paths)), "each path is listed once"
    return {path: digest for digest, path in pairs}


def _found() -> dict[str, str]:
    return {
        path.relative_to(FOLDER).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in FOLDER.rglob("*")
        if path.is_file() and path != SUMS
    }


def test_every_frozen_file_has_exactly_the_hash_sha256sums_lists() -> None:
    listed, found = _listed(), _found()
    assert sorted(found.keys() - listed.keys()) == [], (
        "a file was added without a contract revision"
    )
    assert sorted(listed.keys() - found.keys()) == [], "a frozen file was removed"
    changed = sorted(path for path in listed if found[path] != listed[path])
    assert changed == [], "a frozen file changed without a contract revision"


def test_the_freeze_covers_the_contract_and_its_27_recorded_examples() -> None:
    listed = list(_listed())
    assert listed == sorted(listed), "SHA256SUMS is sorted by path"
    assert "CONTRACT.md" in listed, "the contract is frozen with its examples"
    examples = [path for path in listed if path.endswith(".json")]
    assert len(examples) == 27, "23 requests and the four cards"
    assert len([path for path in examples if path.startswith("card/")]) == 4, "the four cards"
