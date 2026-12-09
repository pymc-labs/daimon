"""scripts/generate_architecture.py: the area guides, their links and the code map.

Each test runs the real script on a made-up repository in a temporary folder, with the
script copied in as tests/test_check_conventions.py does: no database, no network.
"""

import importlib.util
import ntpath
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]
_SCRIPTS = _ROOT / "scripts"
_spec = importlib.util.spec_from_file_location("gen_arch", _SCRIPTS / "generate_architecture.py")
assert _spec and _spec.loader
gen = importlib.util.module_from_spec(_spec)
sys.modules["gen_arch"] = gen
_spec.loader.exec_module(gen)

SOURCE = "architecture.toml"
TURN = "packages/core/daimon/core/turn"
WEB = "packages/adapters/web/daimon/adapters/web"
_TOML = f"""\
[glossary.tenant]
code = "tenant"
text = "workspace"
avoid = ["workspace_id"]

[glossary.turn_origin]
code = "TurnOrigin"
note = "Never said to a person."

[area."daimon.core.turn"]
path = "{TURN}"
purpose = "The turn pipeline."
terms = ["tenant"]
start_at = [{{ change = "Admission gates", files = ["{TURN}/__init__.py"] }}]

[area."daimon.adapters.web"]
path = "{WEB}"
purpose = "The browser app's server."
"""


def _repo(tmp_path: Path, toml: str = _TOML) -> Path:
    """A repo holding the real script, two area packages, a root CLAUDE.md and `toml`."""
    (tmp_path / "scripts").mkdir()
    for name in ("generate_architecture.py", "_knowledge.py"):
        shutil.copy(_SCRIPTS / name, tmp_path / "scripts" / name)
    for package in (TURN, WEB):
        (tmp_path / package).mkdir(parents=True)
        (tmp_path / package / "__init__.py").write_text("")
    (tmp_path / "architecture.toml").write_text(toml)
    (tmp_path / "CLAUDE.md").write_text("product rules\n")
    return tmp_path


def _cli(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    script = root / "scripts" / "generate_architecture.py"
    return subprocess.run(
        [sys.executable, str(script), *args], capture_output=True, text=True, check=False
    )


def _rules(root: Path) -> list[tuple[str, str, int]]:
    return [(f.rule, f.path, f.line) for f in gen.run(root, check=True)]


def test_check_shows_no_diff_after_writing_and_names_an_edited_guide(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    written = _cli(root)
    assert (written.returncode, written.stdout) == (0, ""), written.stdout + written.stderr
    clean = _cli(root, "--check")
    assert (clean.returncode, clean.stdout) == (0, ""), clean.stdout + clean.stderr
    assert (root / "CLAUDE.md").read_text() == "product rules\n", "the root is not an area"
    assert not (root / "AGENTS.md").exists()

    guide = root / TURN / "AGENTS.md"
    guide.write_text(guide.read_text() + "a hand edit\n")
    stale = _cli(root, "--check")
    assert stale.returncode == 1
    assert stale.stdout.startswith(f"stale guide, {TURN}/AGENTS.md:1, "), stale.stdout
    assert "edit architecture.toml, then run" in stale.stdout


def test_an_area_folder_without_its_guide_fails_with_the_rule_line_and_fix(
    tmp_path: Path,
) -> None:
    root = _repo(tmp_path)
    gen.run(root, check=False)
    (root / WEB / "AGENTS.md").unlink()
    (finding,) = gen.run(root, check=True)
    assert str(finding) == (
        f"missing guide, {WEB}/AGENTS.md:1, the area has no guide. "
        "Fix: run uv run python scripts/generate_architecture.py"
    )


def test_an_entry_whose_path_does_not_exist_fails_and_nothing_is_written(
    tmp_path: Path,
) -> None:
    toml = _TOML + '\n[area."daimon.core.gone"]\npath = "packages/core/daimon/core/gone"\n'
    root = _repo(tmp_path, toml + 'purpose = "Nothing here."\n')
    line = toml.splitlines().index('[area."daimon.core.gone"]') + 1
    run = _cli(root)
    assert run.returncode == 1
    assert run.stdout.startswith(f"area path, architecture.toml:{line}, "), run.stdout
    assert "does not exist" in run.stdout
    assert not (root / TURN / "AGENTS.md").exists(), "a broken file writes nothing"

    (root / SOURCE).write_text(_TOML)
    gen.run(root, check=False)
    (root / SOURCE).write_text(_TOML.replace(f'path = "{TURN}"', f'path = "{TURN}s"'))
    found = [f.rule for f in gen.run(root, check=True)]
    assert found == ["area path"], "a mistyped path does not also call its guide an orphan"


def test_a_subpackage_directly_in_core_that_no_entry_names_fails(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    gen.run(root, check=False)
    (root / "packages/core/daimon/core/fonts").mkdir()  # a folder, not a package: no entry
    (root / "packages/core/daimon/core/fresh").mkdir()
    (root / "packages/core/daimon/core/fresh/__init__.py").write_text("")
    path = "packages/core/daimon/core/fresh/__init__.py"
    assert _rules(root) == [("unlisted area", path, 1)]
    (finding,) = gen.run(root, check=True)
    assert 'add [area."daimon.core.fresh"]' in finding.fix


def test_a_terms_key_the_glossary_lacks_fails(tmp_path: Path) -> None:
    root = _repo(tmp_path, _TOML.replace('terms = ["tenant"]', 'terms = ["tenant", "room"]'))
    line = _TOML.splitlines().index('[area."daimon.core.turn"]') + 1
    found = gen.validate(root, gen.read(root))
    assert [(f.rule, f.path, f.line) for f in found] == [("glossary term", SOURCE, line)]
    assert "add [glossary.room]" in found[0].fix


def test_a_claude_md_that_is_not_the_link_fails_and_writing_restores_it(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    gen.run(root, check=False)
    link = root / TURN / "CLAUDE.md"
    assert link.is_symlink() and os.readlink(link) == "AGENTS.md"

    link.unlink()
    link.write_text((root / TURN / "AGENTS.md").read_text())  # a copy, not the link
    assert _rules(root) == [("guide link", f"{TURN}/CLAUDE.md", 1)]
    link.unlink()
    link.symlink_to("../../../../../CLAUDE.md")  # a link to something else
    assert _rules(root) == [("guide link", f"{TURN}/CLAUDE.md", 1)]

    gen.run(root, check=False)
    assert os.readlink(link) == "AGENTS.md" and _rules(root) == []


def test_a_guide_left_where_no_area_is_fails_and_writing_removes_it(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    gen.run(root, check=False)
    web_entry = _TOML[_TOML.index('[area."daimon.adapters.web"]') :]
    (root / "architecture.toml").write_text(_TOML.replace(web_entry, ""))
    assert _rules(root) == [("orphan guide", f"{WEB}/AGENTS.md", 1)]
    gen.run(root, check=False)
    assert not (root / WEB / "AGENTS.md").exists()
    assert not (root / WEB / "CLAUDE.md").is_symlink()


def test_the_code_map_shows_the_web_area_only_inside_the_web_markers(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    gen.run(root, check=False)
    page = (root / "docs/code-map.md").read_text()
    inside = page.split("<!-- knowledge: web -->")[1].split("<!-- /knowledge -->")[0]
    outside = page.replace(inside, "")
    assert "`daimon.adapters.web`" in inside and "`daimon.adapters.web`" not in outside
    assert "| `daimon.core.turn` | `packages/core/daimon/core/turn/` | The turn pipeline. |" in page


def test_start_rows_and_a_glossary_note_show_in_the_guide_and_the_code_map(
    tmp_path: Path,
) -> None:
    root = _repo(tmp_path)
    gen.run(root, check=False)
    page = (root / "docs/code-map.md").read_text()
    assert f"| Admission gates | `{TURN}/__init__.py` | `daimon.core.turn` |" in page
    assert "| tenant | `tenant` | workspace |  | `workspace_id` |" in page
    assert "| turn origin | `TurnOrigin` | none | Never said to a person. | none |" in page
    guide = (root / TURN / "AGENTS.md").read_text()
    assert f"## Where to start a change\n\n- Admission gates: `{TURN}/__init__.py`\n" in guide


@pytest.mark.parametrize(
    "start", [f"{TURN}/admission.py", "packages/core/tests/test_turn.py"], ids=["missing", "a test"]
)
def test_a_start_file_that_does_not_exist_or_is_a_test_fails(tmp_path: Path, start: str) -> None:
    """A test exists in the repo, but the image that builds the guides holds no tests."""
    root = _repo(tmp_path, _TOML.replace(f"{TURN}/__init__.py", start))
    (root / "packages/core/tests").mkdir()
    (root / "packages/core/tests/test_turn.py").write_text("")
    line = _TOML.splitlines().index('[area."daimon.core.turn"]') + 1
    found = gen.validate(root, gen.read(root))
    assert [(f.rule, f.path, f.line) for f in found] == [("start file", SOURCE, line)]


def test_a_glossary_term_needs_a_word_for_people_or_a_note(tmp_path: Path) -> None:
    root = _repo(tmp_path, _TOML.replace('note = "Never said to a person."\n', ""))
    (finding,) = gen.validate(root, gen.read(root))
    assert finding.rule == "architecture entry" and "needs `text`, or a `note`" in finding.what


def test_guide_links_use_forward_slashes_on_any_os(monkeypatch: pytest.MonkeyPatch) -> None:
    """Under Windows' path rules a relative path is `..\\..`; a committed guide must not vary."""
    monkeypatch.setattr(os.path, "relpath", ntpath.relpath)
    area = gen.Area(key="daimon.core.turn", path=TURN, purpose="The turn pipeline.", line=1)
    guide = gen.render_guide(area, gen.Architecture((area,), (), ()))
    assert "](../../../../../decisions/0001-rules-for-new-code.md)" in guide
    assert "](../../../../../architecture.toml)" in guide
    assert "\\" not in guide
