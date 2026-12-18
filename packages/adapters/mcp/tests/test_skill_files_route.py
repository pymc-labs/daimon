"""`GET /skill-files/{token}`: a signed link serves one skill version as a `.tar.gz`."""

from __future__ import annotations

import io
import tarfile
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.skill_files import build_skill_files_route
from daimon.core import skill_loading
from daimon.core.mux_backend import resource_scope
from daimon.core.skill_loading import LoadableSkill, SkillUnreadable, mint_skill_files_token
from mux.contracts.ids import Scope
from starlette.applications import Starlette
from starlette.routing import Route

_SECRET = "s" * 32
_SKILL = LoadableSkill("skill_a", "7", "Report", "")
_FILES = {"SKILL.md": b"# Report", "scripts/run.py": b"print(1)", "fonts/a.ttf": b"\x00\xff"}


@pytest.fixture
def reads(monkeypatch: pytest.MonkeyPatch) -> list[tuple[Scope, str, str]]:
    """The skill reads the route makes: the scope and version each was made with."""
    seen: list[tuple[Scope, str, str]] = []

    async def fetch(_client: object, scope: Scope, skill: LoadableSkill) -> dict[str, bytes]:
        seen.append((scope, skill.skill_id, skill.version))
        if scope.tenant_id != "t1":  # the store holds this skill under tenant t1 only
            raise SkillUnreadable(skill.skill_id)
        return _FILES

    monkeypatch.setattr(skill_loading, "fetch_skill_files", fetch)
    return seen


async def _get(token: str) -> httpx.Response:
    handler = build_skill_files_route(client=MagicMock(spec=AsyncAnthropic), secret=_SECRET)
    app = Starlette(routes=[Route("/skill-files/{token}", handler)])
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        return await c.get(f"/skill-files/{token}")


def _token(tenant: str = "t1", *, secret: str = _SECRET, age: timedelta = timedelta()) -> str:
    scope = resource_scope(tenant_id=tenant, account_id="a1")
    return mint_skill_files_token(secret, scope, _SKILL, now=datetime.now(UTC) - age)


async def test_a_valid_link_serves_the_skills_files_at_their_paths(
    reads: list[tuple[Scope, str, str]],
) -> None:
    response = await _get(_token())
    assert response.status_code == 200, response.text
    with tarfile.open(fileobj=io.BytesIO(response.content), mode="r:gz") as tar:
        got = {m.name: (tar.extractfile(m) or io.BytesIO()).read() for m in tar.getmembers()}
    assert got == _FILES, "every file, at its path inside the skill"
    (scope, skill_id, version), *rest = reads
    assert (scope.tenant_id, scope.account_id, skill_id, version) == ("t1", "a1", "skill_a", "7")
    assert not rest, "one read of the one version the link names"


@pytest.mark.parametrize(
    "token",
    [
        pytest.param(lambda: _token(age=timedelta(minutes=16)), id="expired"),
        pytest.param(lambda: _token(secret="x" * 32), id="signed with another secret"),
        pytest.param(lambda: _token()[:-2] + "xx", id="tampered"),
        pytest.param(lambda: "not-a-token", id="garbage"),
        pytest.param(lambda: _token("t2"), id="another tenant's skill"),
    ],
)
async def test_a_link_that_does_not_hold_is_a_bare_404(
    token: object, reads: list[tuple[Scope, str, str]]
) -> None:
    response = await _get(token())  # type: ignore[operator]
    assert (response.status_code, response.content) == (404, b""), "no detail"
    assert all(scope.tenant_id != "t1" for scope, _, _ in reads), "no read in tenant t1's name"
