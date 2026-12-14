"""Site statistics' access: not set up without a service account, refused unless the
operator binds the account to the workspace (checked before any token, kept or new), the
account's own read-only token otherwise, and a failure that names its step and carries no
token. Every value here is made up."""

from __future__ import annotations

import ast
import json
import uuid
from collections.abc import Collection, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import httpx
import pytest
from daimon.core import site_stats_token
from daimon.core.config import load_settings
from daimon.core.google_iam_signer import METADATA_URL, SCOPES
from daimon.core.site_stats_token import NOT_ALLOWED, NOT_SET_UP, NoToken
from pydantic import ValidationError

ACCOUNT = "stats-reader@example-project.iam.gserviceaccount.com"
OTHER = "other-reader@other-project.iam.gserviceaccount.com"
TOKEN = "-".join(("made", "up", "site", "token"))
HERE, THERE = uuid.uuid4(), uuid.uuid4()
REPO = Path(__file__).resolve().parents[3]


def _never(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"Google was asked: {request.url}")


def _bound(**by: Collection[str]) -> site_stats_token.Binding:
    found = {HERE: by.get("here", ()), THERE: by.get("there", ())}
    return lambda: found


def _unreadable() -> Mapping[uuid.UUID, Collection[str]]:
    raise RuntimeError("the binding can't be read")


class _Google:
    def __init__(self) -> None:
        self.calls: list[httpx.Request] = []
        self.answer = _answer(3600)
        self.transport = httpx.MockTransport(self)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        if str(request.url) == METADATA_URL:
            return httpx.Response(200, json={"access_token": "runtime"})
        assert request.url.host == "iamcredentials.googleapis.com"
        assert request.url.path.endswith(f"/serviceAccounts/{ACCOUNT}:generateAccessToken")
        assert json.loads(request.content)["scope"] == list(SCOPES["site_stats"])
        return self.answer


def _answer(seconds: float | None) -> httpx.Response:
    """Google's own-token answer, with an `expireTime` that many seconds away, or none."""
    body: dict[str, str] = {"accessToken": TOKEN}
    if seconds is not None:
        body["expireTime"] = (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat()
    return httpx.Response(200, json=body)


@pytest.mark.parametrize(
    "values",
    [{}, {"account": ""}, {"account": "ana@example.com"},
     {"account": f"{ACCOUNT}/../other"}, {"account": 7}],
)  # fmt: skip
async def test_without_a_service_account_it_is_not_set_up(values: dict[str, object]) -> None:
    sent = httpx.MockTransport(_never)
    found = await site_stats_token.token(
        values, tenant_id=HERE, binding=_bound(here=[ACCOUNT]), transport=sent
    )
    assert found == NOT_SET_UP
    site_stats_token.forget(values, transport=sent)


async def test_only_an_account_the_operator_binds_to_the_workspace_gets_a_token() -> None:
    """Another workspace's account, an unlisted one and an unreadable binding are refused
    before Google is asked, and a token already kept for the account is not used."""
    google, values = _Google(), {"account": ACCOUNT}

    async def ask(binding: site_stats_token.Binding, tenant: uuid.UUID = HERE) -> str:
        return await site_stats_token.token(
            values, tenant_id=tenant, binding=binding, transport=google.transport
        )

    assert await ask(_bound(here=[f" {ACCOUNT.upper()} "])) == TOKEN, "listed, any case"
    asked = len(google.calls)
    assert await ask(_bound(there=[ACCOUNT])) == NOT_ALLOWED, "another workspace's account"
    assert await ask(_bound(there=[ACCOUNT]), THERE) == TOKEN, "its own workspace still reads"
    assert await ask(_bound(here=[OTHER])) == NOT_ALLOWED, "unlisted"
    assert await ask(_unreadable) == NOT_ALLOWED, "the binding can't be read"
    not_a_list = cast(site_stats_token.Binding, lambda: {HERE: 7})
    assert await ask(not_a_list) == NOT_ALLOWED, "a binding that isn't a list"
    assert len(google.calls) == asked, "the kept token was never handed out when refused"


async def test_the_account_s_own_token_and_each_failure_s_step() -> None:
    google, values = _Google(), {"account": ACCOUNT}
    bound = _bound(here=[ACCOUNT])

    async def ask(transport: httpx.AsyncBaseTransport) -> str:
        return await site_stats_token.token(
            values, tenant_id=HERE, binding=bound, transport=transport
        )

    assert await ask(google.transport) == TOKEN
    assert await ask(google.transport) == TOKEN
    assert len(google.calls) == 2, "kept between calls"
    assert all(s.endswith(".readonly") for s in SCOPES["site_stats"]), "reads only"
    assert not [c for c in google.calls if str(c.url).endswith(":signJwt")], "nothing signed"

    site_stats_token.forget(values, transport=google.transport)
    google.answer = httpx.Response(403, json={"error": {"message": TOKEN}})
    with pytest.raises(NoToken) as caught:
        await ask(google.transport)
    assert caught.value.code == "own token refused"
    assert TOKEN not in str(caught.value)
    google.answer = httpx.Response(200, json={"other": TOKEN})
    with pytest.raises(NoToken, match="^unreadable answer$"):
        await ask(google.transport)
    google.answer = _answer(None)
    with pytest.raises(NoToken, match="^unreadable answer$"):
        await ask(google.transport)
    google.answer = _answer(200)
    with pytest.raises(NoToken, match="^too little life left$"):
        await ask(google.transport)
    for far in (
        _answer(3 * 3600),
        httpx.Response(200, json={"accessToken": TOKEN, "expireTime": "9999-12-31T23:59:59Z"}),
    ):
        google.answer = far
        calls = len(google.calls)
        with pytest.raises(NoToken, match="^unreadable answer$"):
            await ask(google.transport)
        with pytest.raises(NoToken, match="^unreadable answer$"):
            await ask(google.transport)
        assert len(google.calls) > calls + 1, "an expiry too far ahead is never kept"
    google.answer = _answer(400)
    assert await ask(google.transport) == TOKEN, "Google's expireTime, at least five minutes"

    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("no route")

    with pytest.raises(NoToken, match="^no answer: ConnectError$"):
        await ask(httpx.MockTransport(down))


def _calls(tree: ast.AST) -> list[ast.Call]:
    return [n for n in ast.walk(tree) if isinstance(n, ast.Call)]


def test_every_caller_of_the_statistics_token_names_the_workspace_and_its_binding() -> None:
    """Found from the code, outside tests: every call to `site_stats_token.token` passes the
    workspace and the operator's binding by name. (Only `google_access` reaches the signer;
    `test_google_access` holds that boundary.)"""
    callers: list[ast.Call] = []
    for path in sorted(REPO.glob("packages/**/*.py")) + sorted(REPO.glob("apps/**/*.py")):
        if "/tests/" in str(path):
            continue
        text = path.read_text()
        if "site_stats_token" not in text:
            continue
        callers += [
            c
            for c in _calls(ast.parse(text))
            if ast.unparse(c.func).endswith("site_stats_token.token")
        ]
    assert callers, "the integration asks through site_stats_token.token"
    for call in callers:
        assert {k.arg for k in call.keywords} >= {"tenant_id", "binding"}, ast.unparse(call)


def test_the_operator_binding_loads_by_workspace(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__URL", "postgresql+asyncpg://u:p@h:5432/d")
    monkeypatch.setenv("DAIMON_ANTHROPIC__API_KEY", "sk-test")
    monkeypatch.setenv("DAIMON_SITE_STATS_ACCOUNTS", json.dumps({str(HERE): [ACCOUNT.upper()]}))
    assert load_settings(_env_file=None).site_stats_accounts == {HERE: [ACCOUNT]}
    monkeypatch.setenv("DAIMON_SITE_STATS_ACCOUNTS", json.dumps({str(HERE): ["ana@example.com"]}))
    with pytest.raises(ValidationError):
        load_settings(_env_file=None)
