"""scripts/rechain_migrations.py renumbers a branch's migrations onto main and checks the chain."""

from __future__ import annotations

import hashlib
import importlib.util
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

_SCRIPT = Path(__file__).resolve().parents[3] / "scripts" / "rechain_migrations.py"


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("rechain_migrations", _SCRIPT)
    assert spec is not None and spec.loader is not None, "failed to build module spec"
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


rechain_migrations = _load()


def _git(root: Path, *args: str, check: bool = True) -> None:
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        cwd=root,
        check=check,
        capture_output=True,
    )


def _migration(root: Path, stem: str, parent: str | None, *, revision: str | None = None) -> None:
    versions = root / rechain_migrations.VERSIONS
    versions.mkdir(parents=True, exist_ok=True)
    (versions / f"{stem}.py").write_text(
        f'revision: str = "{revision or stem}"\ndown_revision: str | None = {parent!r}\n'
    )


def _commit(root: Path, message: str) -> None:
    _git(root, "add", "-A")
    _git(root, "commit", "-m", message)


def _working_files(root: Path) -> dict[Path, bytes]:
    return {
        path.relative_to(root): path.read_bytes()
        for path in root.rglob("*")
        if path.is_file() and path.relative_to(root).parts[0] != ".git"
    }


@pytest.fixture
def forked_repo(tmp_path: Path) -> Path:
    """`main` gained 0003_other while `feature` added two migrations and a test naming them."""
    _git(tmp_path, "init", "-b", "main")
    _migration(tmp_path, "0002_base_file", None, revision="0002_base")
    (tmp_path / rechain_migrations.HEAD_FILE).write_text("0002_base\n")
    _commit(tmp_path, "base")
    _git(tmp_path, "checkout", "-b", "feature")
    _migration(tmp_path, "0003_first", "0002_base")
    _migration(tmp_path, "0004_second", "0003_first")
    (tmp_path / rechain_migrations.HEAD_FILE).write_text("0004_second\n")
    (tmp_path / "test_first.py").write_text('MIGRATION = "0003_first"\nOTHER = "0003_first_x"\n')
    _commit(tmp_path, "feature")
    _git(tmp_path, "checkout", "main")
    _migration(tmp_path, "0003_other", "0002_base")
    (tmp_path / rechain_migrations.HEAD_FILE).write_text("0003_other\n")
    _commit(tmp_path, "main moves")
    _git(tmp_path, "checkout", "feature")
    _git(tmp_path, "merge", "main", "--no-edit", check=False)  # conflicts on head.txt only
    _git(tmp_path, "checkout", "--theirs", str(rechain_migrations.HEAD_FILE))
    _commit(tmp_path, "merge main")
    return tmp_path


def test_rechain_renumbers_the_branch_migrations_after_main_and_is_idempotent(
    forked_repo: Path,
) -> None:
    mapping = rechain_migrations.rechain(forked_repo, "main")
    versions = forked_repo / rechain_migrations.VERSIONS
    assert mapping == {
        "0003_first": "0004_first",
        "0004_second": "0005_second",
    }, "branch migrations follow main's 0003"
    assert sorted(p.stem for p in versions.glob("*.py")) == [
        "0002_base_file",
        "0003_other",
        "0004_first",
        "0005_second",
    ], "main's file is untouched and the branch files are renamed"
    assert 'down_revision: str | None = "0003_other"' in (
        versions / "0004_first.py"
    ).read_text().replace("'", '"'), "the first branch migration revises main's head"
    assert (versions / "0005_second.py").read_text().count("0004_first") == 1
    assert (forked_repo / "test_first.py").read_text() == (
        'MIGRATION = "0004_first"\nOTHER = "0003_first_x"\n'
    ), "references are rewritten as whole ids only"
    assert (forked_repo / rechain_migrations.HEAD_FILE).read_text() == "0005_second\n"
    assert rechain_migrations.check(forked_repo) == [], "the rechained tree is a valid chain"
    before = _working_files(forked_repo)
    assert rechain_migrations.rechain(forked_repo, "main") == {}, "a second run changes nothing"
    assert _working_files(forked_repo) == before, "the second run preserves file contents"


def test_rechain_pins_renamed_branch_migrations_and_preserves_base_pins(forked_repo: Path) -> None:
    pins = forked_repo / rechain_migrations.HASH_FILE
    versions = forked_repo / rechain_migrations.VERSIONS
    base = versions / "0002_base_file.py"
    other = versions / "0003_other.py"
    _git(forked_repo, "checkout", "main")
    base_pins = "".join(
        f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n" for path in (other, base)
    )
    pins.write_text(base_pins, encoding="utf-8")
    _commit(forked_repo, "pin base migrations")
    _git(forked_repo, "checkout", "feature")
    edited = base.read_bytes() + b"# edited after pinning\n"
    base.write_bytes(edited)
    pins.write_text("<<<<<<< conflict\nstale  0003_first.py\n", encoding="utf-8")

    rechain_migrations.rechain(forked_repo, "main")

    branch_pins = "".join(
        f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n"
        for path in (versions / "0004_first.py", versions / "0005_second.py")
    )
    assert pins.read_text(encoding="utf-8") == base_pins + branch_pins
    assert base.read_bytes() == edited
    errors = rechain_migrations.check(forked_repo)
    assert any("Changed or missing: ['0002_base_file.py']" in error for error in errors)


@pytest.mark.parametrize(
    ("manifest", "reason"),
    [
        pytest.param("\n", "expected a SHA-256 digest", id="blank-line"),
        pytest.param(
            "stale  0002_base_file.py\n", "expected a SHA-256 digest", id="invalid-digest"
        ),
        pytest.param(
            ("0" * 64 + "  0002_base_file.py\n") * 2,
            "duplicate migration 0002_base_file.py",
            id="duplicate",
        ),
    ],
)
def test_rechain_refuses_invalid_base_hashes_before_writing(
    forked_repo: Path, manifest: str, reason: str
) -> None:
    _git(forked_repo, "checkout", "main")
    (forked_repo / rechain_migrations.HASH_FILE).write_text(manifest, encoding="utf-8")
    _commit(forked_repo, "invalid base pins")
    _git(forked_repo, "checkout", "feature")
    before = _working_files(forked_repo)

    with pytest.raises(SystemExit, match=f"main:.*hashes.txt:.*{reason}"):
        rechain_migrations.rechain(forked_repo, "main")

    assert _working_files(forked_repo) == before


def test_check_reports_a_second_head_and_a_stale_head_file(forked_repo: Path) -> None:
    errors = rechain_migrations.check(forked_repo)
    assert any("expected one head" in e for e in errors), "two unchained branches have two heads"
    versions = forked_repo / rechain_migrations.VERSIONS
    (versions / "0004_second.py").unlink()
    (versions / "0003_first.py").unlink()
    (forked_repo / rechain_migrations.HEAD_FILE).write_text("0002_base\n")
    errors = rechain_migrations.check(forked_repo)
    assert any("head.txt" in e and "0003_other" in e for e in errors), (
        "head.txt must name the single head"
    )


@pytest.mark.parametrize("detached", [False, True], ids=["cycle", "detached-cycle"])
@given(length=st.integers(min_value=1, max_value=12))
@example(length=2)
def test_rechain_refuses_cycle_without_writing(detached: bool, length: int) -> None:
    with TemporaryDirectory() as directory:
        root = Path(directory)
        _git(root, "init", "-b", "main")
        _migration(root, "0002_base", None)
        head = root / rechain_migrations.HEAD_FILE
        head.write_bytes(b"0002_base\n")
        _commit(root, "base")
        if detached:
            _migration(root, "0003_attached", "0002_base")
        cycle = [f"0003_cycle_{index}" for index in range(length)]
        for index, stem in enumerate(cycle):
            _migration(root, stem, cycle[index - 1])
        head.write_bytes(b"0003_cycle_0\n")
        before = _working_files(root)

        with pytest.raises(SystemExit):
            rechain_migrations.rechain(root, "main")

        assert _working_files(root) == before, "refusing a cycle preserves every file"


@pytest.mark.parametrize(
    ("stem", "parent", "revision", "reason"),
    [
        pytest.param(
            "0004_second", "0002_base", "0003_first", "duplicate revision", id="duplicate-id"
        ),
        pytest.param("0004_second", "0003_first", "0003_other", "duplicate revision", id="base-id"),
        pytest.param(
            "0003_first", "0002_base_file", "0003_first", "missing parent", id="missing-parent"
        ),
        pytest.param("0005_sibling", "0003_first", "0005_sibling", "branch", id="sibling"),
        pytest.param(
            "0005_sibling", "0003_other", "0005_sibling", "branch|multiple roots", id="second-root"
        ),
    ],
)
def test_rechain_refuses_invalid_ancestry_without_writing(
    forked_repo: Path, stem: str, parent: str, revision: str, reason: str
) -> None:
    _migration(forked_repo, stem, parent, revision=revision)
    before = _working_files(forked_repo)

    with pytest.raises(SystemExit, match=reason):
        rechain_migrations.rechain(forked_repo, "main")

    assert _working_files(forked_repo) == before, "invalid ancestry preserves every file"


def test_rechain_refuses_a_rename_onto_an_existing_file_before_writing(forked_repo: Path) -> None:
    _migration(forked_repo, "0005_second", "0004_second")
    (forked_repo / rechain_migrations.HEAD_FILE).write_bytes(b"0005_second\r\n")
    before = _working_files(forked_repo)

    with pytest.raises(SystemExit, match="0005_second.py: that file exists"):
        rechain_migrations.rechain(forked_repo, "main")

    assert _working_files(forked_repo) == before, "a collision preserves every file"
