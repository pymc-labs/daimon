"""The type checker's settings: basedpyright in strict mode, stricter in new subpackages.

Old code runs with `reportDeprecated` and `reportPrivateImportUsage` off. A new subpackage
gets an `executionEnvironments` entry that turns those back on and adds `reportAny` and
`reportExplicitAny`; the mechanism is proved here on a temporary project, one module that
breaks all four placed in an old area and in a new one (two checker runs of under a second
each).
"""

import json
import subprocess
import sys
import tomllib
from pathlib import Path

from daimon.testing.check import TYPE_CHECKER

_ROOT = Path(__file__).resolve().parents[1]
#: What a new subpackage's entry sets, besides its `root`.
NEW_CODE = {
    "reportAny": "error",
    "reportExplicitAny": "error",
    "reportDeprecated": "error",
    "reportPrivateImportUsage": "error",
}
OLD_CODE_OFF = {"reportDeprecated": "none", "reportPrivateImportUsage": "none"}


def _table(data: object, *keys: str) -> dict[str, object]:
    for key in keys:
        assert isinstance(data, dict), key
        data = data[key]
    assert isinstance(data, dict)
    return {str(k): v for k, v in data.items()}


def _pyproject() -> dict[str, object]:
    return tomllib.loads((_ROOT / "pyproject.toml").read_text())


def test_one_checker_in_strict_mode_with_two_rules_off_for_old_code() -> None:
    project = _pyproject()
    assert TYPE_CHECKER == "basedpyright"
    assert "pyright" not in _table(project, "tool")
    dev = _table(project, "dependency-groups")["dev"]
    assert isinstance(dev, list)
    assert "basedpyright==1.40.2" in dev
    assert not [d for d in dev if str(d).startswith("pyright")]
    settings = _table(project, "tool", TYPE_CHECKER)
    assert settings["typeCheckingMode"] == "strict"
    assert {k: settings[k] for k in OLD_CODE_OFF} == OLD_CODE_OFF


def test_each_new_subpackage_entry_turns_the_new_code_rules_on() -> None:
    entries = _table(_pyproject(), "tool", TYPE_CHECKER)["executionEnvironments"]
    assert isinstance(entries, list)
    for raw in entries:
        entry = _table(raw)
        assert set(entry) == {"root", *NEW_CODE}, entry
        assert {k: entry[k] for k in NEW_CODE} == NEW_CODE, entry
        assert (_ROOT / str(entry["root"])).is_dir(), entry


_MODULE = """\
from datetime import datetime
from typing import Any

from acme.old.clock import ticks
from shelf import helper


def stamp(value: Any) -> str:
    return f"{value} {ticks()} {helper()} {datetime.utcnow()}"
"""
#: A typed library installed in the project's environment: `shelf` imports `helper` from
#: its own private module without exporting it, so `from shelf import helper` is a
#: private import.
_LIBRARY = {
    "py.typed": "",
    "_impl.py": "def helper() -> int:\n    return 1\n",
    "__init__.py": 'from shelf._impl import helper\n\n__all__ = ["public"]\n\npublic = helper\n',
}


def _errors(project: Path) -> list[tuple[str, str]]:
    checker = Path(sys.executable).parent / TYPE_CHECKER
    cmd = [str(checker), "--outputjson", "--project", str(project)]
    run = subprocess.run(cmd, cwd=project, capture_output=True, text=True, check=False)
    assert run.returncode in (0, 1), run.stderr
    found: list[tuple[str, str]] = []
    for raw in json.loads(run.stdout)["generalDiagnostics"]:
        d = _table(raw)
        if d["severity"] == "error":
            found.append((str(Path(str(d["file"])).relative_to(project)), str(d.get("rule"))))
    return sorted(found)


def test_an_entry_makes_a_new_subpackage_stricter_and_leaves_old_code_alone(
    tmp_path: Path,
) -> None:
    for folder in ("acme", "acme/old", "acme/fresh"):
        (tmp_path / folder).mkdir(exist_ok=True)
        (tmp_path / folder / "__init__.py").write_text("")
    (tmp_path / "acme/old/clock.py").write_text("def ticks() -> int:\n    return 1\n")
    for area in ("old", "fresh"):
        (tmp_path / f"acme/{area}/stamp.py").write_text(_MODULE)
    shelf = tmp_path / "env/lib/python3.12/site-packages/shelf"
    shelf.mkdir(parents=True)
    for name, text in _LIBRARY.items():
        (shelf / name).write_text(text)
    repo = _table(_pyproject(), "tool", TYPE_CHECKER)
    settings = {k: v for k, v in repo.items() if k not in ("include", "exclude", "stubPath")}
    environment = {"venvPath": ".", "venv": "env"}
    config = {**settings, **environment, "include": ["acme"], "extraPaths": ["."]}
    entry = {"root": "acme/fresh", **NEW_CODE}
    (tmp_path / "pyrightconfig.json").write_text(
        json.dumps({**config, "executionEnvironments": [entry]})
    )
    fresh = "acme/fresh/stamp.py"
    assert _errors(tmp_path) == [
        (fresh, "reportAny"),
        (fresh, "reportDeprecated"),
        (fresh, "reportExplicitAny"),
        (fresh, "reportPrivateImportUsage"),
    ]
    (tmp_path / "pyrightconfig.json").write_text(
        json.dumps({**config, "executionEnvironments": []})
    )
    assert _errors(tmp_path) == []
