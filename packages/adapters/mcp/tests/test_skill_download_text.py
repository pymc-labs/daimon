"""The download text `load_skill` returns for a skill with other files."""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.mcp.tools import skill_loading
from daimon.core.skill_loading import CallerSkills, LoadableSkill
from pydantic import SecretStr

_SKILLS = (
    LoadableSkill("skill_aaaaaaaa1111", "1", "Sales report", ""),
    LoadableSkill("skill_bbbbbbbb2222", "1", "Sales  report", ""),
    LoadableSkill("skill_cccccccc3333", "1", "Other", ""),
)


async def _text(skill: LoadableSkill, *, downloads: bool = True) -> str:
    runtime = SimpleNamespace(
        client=None,
        settings=SimpleNamespace(
            mcp=SimpleNamespace(app_root_url="https://d.example", jwt_secret=SecretStr("s" * 32))
        ),
    )
    auth = SimpleNamespace(tenant_id="t1", account_id="a1")
    held = CallerSkills(tuple((s.skill_id, s.version) for s in _SKILLS), downloads=downloads)
    return await skill_loading.files_download(cast(Any, runtime), cast(Any, auth), skill, held)


@pytest.fixture(autouse=True)
def _described(monkeypatch: pytest.MonkeyPatch) -> None:  # pyright: ignore[reportUnusedFunction]
    async def described(*_a: object) -> tuple[LoadableSkill, ...]:
        return _SKILLS

    monkeypatch.setattr(skill_loading, "fetch_loadable_skills", described)


def _folder(text: str) -> str:
    match = re.search(r"mkdir -p (\S+)", text)
    assert match, text
    return match.group(1)


async def test_skills_whose_folder_names_collide_get_folders_of_their_own() -> None:
    first, second, other = [_folder(await _text(skill)) for skill in _SKILLS]
    assert other == "/tmp/skills/Other", "a name that is alone keeps its plain folder"
    assert len({first, second}) == 2, "two skills never share a folder"
    assert first == "/tmp/skills/Sales-report-aaaa1111", first


async def test_a_conversation_that_cannot_download_gets_no_command() -> None:
    assert "curl" not in await _text(_SKILLS[0], downloads=False)


async def test_the_download_text_says_what_to_do_when_the_command_fails() -> None:
    assert "If the command fails, work from the text above" in await _text(_SKILLS[2])
