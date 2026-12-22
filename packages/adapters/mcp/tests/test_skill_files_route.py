"""`GET /skill-files/{token}`: a signed link serves one skill version as a `.tar.gz`."""

from __future__ import annotations

import asyncio
import io
import tarfile
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.server import create_mcp_app  # pyright: ignore[reportUnknownVariableType]
from daimon.adapters.mcp.skill_files import build_skill_files_route
from daimon.core import skill_loading
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.mux_backend import resource_scope
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.skill_loading import LoadableSkill, SkillUnreadable, mint_skill_files_token
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from mux.contracts.ids import Scope
from pydantic import HttpUrl, PostgresDsn, SecretStr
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


def _app(per_hour: int = 100, wait_s: float = 0.01) -> Starlette:
    handler = build_skill_files_route(
        client=MagicMock(spec=AsyncAnthropic),
        secret=_SECRET,
        rate_limiter=RateLimiter(max_requests=per_hour),
        wait_s=wait_s,
    )
    return Starlette(routes=[Route("/skill-files/{token}", handler)])


async def _get(token: str, app: Starlette | None = None) -> httpx.Response:
    transport = httpx.ASGITransport(app=app or _app())
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
        return await c.get(f"/skill-files/{token}")


def _token(tenant: str = "t1", *, secret: str = _SECRET, age: timedelta = timedelta()) -> str:
    scope = resource_scope(tenant_id=tenant, account_id="a1")
    return mint_skill_files_token(secret, scope, _SKILL, now=datetime.now(UTC) - age)


def _tampered(token: str) -> str:
    """Change one signature character that always carries six bits, unlike the last."""
    return token[:-10] + ("A" if token[-10] != "A" else "B") + token[-9:]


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
        pytest.param(lambda: _tampered(_token()), id="tampered"),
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


async def test_a_skill_past_its_hourly_limit_is_refused_before_any_read(
    reads: list[tuple[Scope, str, str]],
) -> None:
    app = _app(per_hour=2)
    codes = [(await _get(_token(), app)).status_code for _ in range(3)]
    assert codes == [200, 200, 429], "the third download in the hour is refused"
    assert len(reads) == 2, "a refused one reads nothing"
    assert (await _get(_token("t2"), app)).status_code == 404, "another tenant has its own count"
    assert len(reads) == 3


async def test_archives_building_at_once_are_capped(monkeypatch: pytest.MonkeyPatch) -> None:
    release = asyncio.Event()
    started = 0

    async def slow(_client: object, _scope: Scope, skill: LoadableSkill) -> dict[str, bytes]:
        nonlocal started
        started += 1
        await release.wait()
        return _FILES

    monkeypatch.setattr(skill_loading, "fetch_skill_files", slow)
    app, patient = _app(), _app(wait_s=30)
    for served in (app, patient):
        jobs = [asyncio.create_task(_get(_token(), served)) for _ in range(4)]
        while started < 4:
            await asyncio.sleep(0)
        fifth = asyncio.create_task(_get(_token(), served))
        if served is app:
            assert (await fifth).status_code == 429, "a fifth is refused once its wait is over"
        release.set()
        assert [(await job).status_code for job in (*jobs, fifth)][:4] == [200] * 4
        if served is patient:
            assert (await fifth).status_code == 200, "a fifth that waits its turn is served"
        release.clear()
        started = 0


def _mcp_app(*, jwt_secret: SecretStr | None) -> Starlette:
    return create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(
                jwt_secret=jwt_secret,
                public_url=HttpUrl("https://x/mcp"),
                skill_downloads_per_hour=1,
            ),
        ),
        sessionmaker=MagicMock(),
        auth=StaticTokenVerifier(tokens={}),
        anthropic=MagicMock(spec=AsyncAnthropic),
    )


async def test_the_mounted_route_serves_with_a_secret_limits_and_is_absent_without_one(
    reads: list[tuple[Scope, str, str]],
) -> None:
    for secret, codes in [(SecretStr(_SECRET), [200, 429]), (None, [404, 404])]:
        transport = httpx.ASGITransport(app=_mcp_app(jwt_secret=secret))
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            got = [(await c.get(f"/skill-files/{_token()}")).status_code for _ in range(2)]
        assert got == codes, f"secret set: {secret is not None}"
