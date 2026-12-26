"""What an import would do, in words, and the one hash that names what is uploaded."""

from __future__ import annotations

from pathlib import Path

from daimon.core.skills.discover import discover_skills
from daimon.core.skills.plan import changes_text, confirmation_hash, digest, package_digest


def _skill(root: Path, name: str, **files: str) -> None:
    folder = root / name
    folder.mkdir(parents=True)
    (folder / "SKILL.md").write_text(f"---\nname: {name}\ndescription: d\n---\nbody\n")
    for path, text in files.items():
        (folder / path).write_text(text)


def test_changes_text_puts_what_is_lost_before_what_is_added() -> None:
    text = changes_text(adds=["c", "d"], replaces=["a"], removes=["b"], refused=["e (default)"])
    assert text == "Replaces 1: a. Removes 1: b. Cannot take 1: e (default). Adds 2: c, d."
    assert changes_text() == "No skills found."


def test_digest_tells_a_file_moved_between_two_skills_from_the_same_files(tmp_path: Path) -> None:
    """The hash is of each skill's archive, so a file cannot cross from one skill to the next."""
    before, after = tmp_path / "before", tmp_path / "after"
    before.mkdir()
    after.mkdir()
    _skill(before, "a", x="1", y="2")
    _skill(before, "b", z="3")
    _skill(after, "a", x="1")
    _skill(after, "b", y="2", z="3")
    assert package_digest(discover_skills(before)) != package_digest(discover_skills(after))


def test_digest_is_the_same_for_the_same_archives_in_any_order() -> None:
    assert digest([("a", "1"), ("b", "2")]) == digest([("b", "2"), ("a", "1")])
    assert digest([("a", "1")]) != digest([("a", "2")])
    assert confirmation_hash("a", "b") != confirmation_hash("ab", "")
