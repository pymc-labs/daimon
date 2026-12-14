"""Keyless Google tokens: IAM signs as the account for a person and Google exchanges it; the
account reads as itself through its own token; nothing holds a key, and refusals name the
step that refused. A token is kept by Google's own expiry, never an assumed lifetime."""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from urllib.parse import parse_qs

import httpx
import pytest
from daimon.core.google_iam_signer import (
    GRANT,
    METADATA_URL,
    MOST_S,
    SCOPES,
    TOKEN_URL,
    WRITES,
    Account,
    AuthError,
    GoogleIamSigner,
)

READER = Account("reader@example.iam.gserviceaccount.com")
DELEGATE = Account("delegate@example.iam.gserviceaccount.com", writes=True)


class _Google:
    """Answers the metadata server, IAM Credentials and the token endpoint; records calls."""

    def __init__(self, *, exchange: httpx.Response | None = None) -> None:
        self.calls: list[httpx.Request] = []
        self.exchange = exchange or httpx.Response(
            200, json={"access_token": "as-person", "expires_in": 3599}
        )
        self.own: dict[str, object] = {"accessToken": "as-account", "expireTime": _in(3600)}

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        url = str(request.url)
        if url == METADATA_URL:
            assert request.headers["Metadata-Flavor"] == "Google"
            return httpx.Response(200, json={"access_token": "runtime"})
        if url.endswith(":signJwt"):
            assert request.headers["Authorization"] == "Bearer runtime"
            return httpx.Response(200, json={"signedJwt": "signed"})
        if url.endswith(":generateAccessToken"):
            return httpx.Response(200, json=self.own)
        assert url == TOKEN_URL
        return self.exchange


def _in(seconds: float) -> str:
    """Google's `expireTime` that many seconds from now, with its nanoseconds."""
    at = datetime.now(UTC) + timedelta(seconds=seconds)
    return at.strftime("%Y-%m-%dT%H:%M:%S.%f") + "123Z"


def _signer(google: _Google, now: list[float]) -> GoogleIamSigner:
    return GoogleIamSigner(transport=httpx.MockTransport(google), clock=lambda: now[0])


async def test_a_person_s_token_is_signed_by_iam_exchanged_and_kept_until_near_expiry() -> None:
    google, now = _Google(), [0.0]
    signer = _signer(google, now)
    assert await signer.token(READER, "Ana@example.com", "drive") == "as-person"
    sign = next(c for c in google.calls if str(c.url).endswith(":signJwt"))
    assert READER.email in str(sign.url)
    claims = json.loads(json.loads(sign.content)["payload"])
    assert (claims["iss"], claims["sub"], claims["aud"]) == (
        READER.email,
        "Ana@example.com",
        TOKEN_URL,
    )
    assert claims["scope"].split() == list(SCOPES["drive"])
    exchange = parse_qs(google.calls[-1].content.decode())
    assert exchange == {"grant_type": [GRANT], "assertion": ["signed"]}

    asked = len(google.calls)
    now[0] = 3298.0
    assert await signer.token(READER, "ana@example.com", "drive") == "as-person"
    assert len(google.calls) == asked, "kept per account, person (any case) and use"
    now[0] = 3299.0
    await signer.token(READER, "ana@example.com", "drive")
    assert len(google.calls) > asked, "asked again five minutes before Google's expiry"
    signer.forget(subject="ANA@example.com")
    asked = len(google.calls)
    await signer.token(READER, "ana@example.com", "drive")
    assert len(google.calls) > asked, "a forgotten person asks again"


async def test_the_account_reads_as_itself_and_the_delegate_only_as_a_person() -> None:
    google, now = _Google(), [0.0]
    signer = _signer(google, now)
    google.own["expireTime"] = _in(400)
    assert await signer.token(READER, READER.email, "site_stats") == "as-account"
    own = json.loads(google.calls[-1].content)
    assert own["scope"] == list(SCOPES["site_stats"])
    asked = len(google.calls)
    now[0] = 90.0
    await signer.token(READER, READER.email, "site_stats")
    assert len(google.calls) == asked, "kept by Google's expireTime"
    now[0] = 110.0
    await signer.token(READER, READER.email, "site_stats")
    assert len(google.calls) > asked, "asked again five minutes before it"
    with pytest.raises(AuthError, match="the delegate acts only as a person"):
        await signer.token(DELEGATE, DELEGATE.email, "files")
    assert await signer.token(DELEGATE, "ana@example.com", "files") == "as-person"
    sign = [c for c in google.calls if str(c.url).endswith(":signJwt")][-1]
    claims = json.loads(json.loads(sign.content)["payload"])
    assert claims["scope"].split() == list(WRITES["files"])


async def test_refusals_name_the_step_and_a_reader_asks_read_only_scopes_only() -> None:
    gone = _Google(exchange=httpx.Response(400, json={"error": "invalid_grant"}))
    with pytest.raises(AuthError, match="invalid_grant"):
        await _signer(gone, [0.0]).token(READER, "left@example.com", "drive")
    down = _Google(exchange=httpx.Response(503, text="busy"))
    with pytest.raises(AuthError, match="delegation refused: 503"):
        await _signer(down, [0.0]).token(READER, "ana@example.com", "drive")
    with pytest.raises(AuthError, match="no delegation account"):
        await _signer(_Google(), [0.0]).token(Account(""), "ana@example.com", "drive")
    with pytest.raises(ValueError, match="no read scopes for files"):
        await _signer(_Google(), [0.0]).token(READER, "ana@example.com", "files")
    for body in ({"access_token": "as-person"}, {"access_token": "as-person", "expires_in": "1"}):
        silent = _Google(exchange=httpx.Response(200, json=body))
        signer = _signer(silent, [0.0])
        for _ in range(2):
            with pytest.raises(ValueError, match="no expiry in Google's answer"):
                await signer.token(READER, "ana@example.com", "drive")
        assert len([c for c in silent.calls if str(c.url) == TOKEN_URL]) == 2, "never kept"
    no_expiry = _Google()
    del no_expiry.own["expireTime"]
    with pytest.raises(ValueError, match="no expiry in Google's answer"):
        await _signer(no_expiry, [0.0]).token(READER, READER.email, "site_stats")


@pytest.mark.parametrize(
    ("own", "expires"),
    [
        (False, 0), (False, -1), (False, MOST_S + 1), (False, 10**400),
        (True, -1), (True, MOST_S + 60), (True, "9999-12-31T23:59:59.999999999Z"),
        (True, "0001-01-01T00:00:00Z"),
    ],
)  # fmt: skip
async def test_an_expiry_google_would_not_give_is_unreadable_and_nothing_is_kept(
    own: bool, expires: int | str
) -> None:
    """An expiry not ahead, or further than two hours, or past any datetime, is refused
    before anything is kept, for a person's token and an account's own."""
    google = _Google(
        exchange=httpx.Response(200, json={"access_token": "t", "expires_in": expires})
    )
    if own:
        google.own["expireTime"] = _in(expires) if isinstance(expires, int) else expires
    signer = _signer(google, [0.0])
    subject = READER.email if own else "ana@example.com"
    use = "site_stats" if own else "drive"
    for _ in range(2):
        with pytest.raises(ValueError, match="an expiry Google would not give"):
            await signer.token(READER, subject, use)
        assert signer._tokens == {}

    def no_identity(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404)

    signer = GoogleIamSigner(transport=httpx.MockTransport(no_identity))
    with pytest.raises(AuthError, match="no runtime identity"):
        await signer.token(READER, "ana@example.com", "drive")
