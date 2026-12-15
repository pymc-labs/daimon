"""Keyless Google tokens: IAM signs as the account for a person and Google exchanges it; the
account reads as itself through its own token; nothing holds a key, and refusals name the
step that refused."""

from __future__ import annotations

import json
from urllib.parse import parse_qs

import httpx
import pytest
from daimon.core.google_iam_signer import (
    GRANT,
    METADATA_URL,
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
            return httpx.Response(200, json={"accessToken": "as-account"})
        assert url == TOKEN_URL
        return self.exchange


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
    now[0] = 2999.0
    assert await signer.token(READER, "ana@example.com", "drive") == "as-person"
    assert len(google.calls) == asked, "kept per account, person (any case) and use"
    now[0] = 3400.0
    await signer.token(READER, "ana@example.com", "drive")
    assert len(google.calls) > asked, "asked again five minutes before expiry"
    signer.forget(subject="ANA@example.com")
    asked = len(google.calls)
    await signer.token(READER, "ana@example.com", "drive")
    assert len(google.calls) > asked, "a forgotten person asks again"


async def test_the_account_reads_as_itself_and_the_delegate_only_as_a_person() -> None:
    google, now = _Google(), [0.0]
    signer = _signer(google, now)
    assert await signer.token(READER, READER.email, "site_stats") == "as-account"
    own = json.loads(google.calls[-1].content)
    assert own["scope"] == list(SCOPES["site_stats"])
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

    def no_identity(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404)

    signer = GoogleIamSigner(transport=httpx.MockTransport(no_identity))
    with pytest.raises(AuthError, match="no runtime identity"):
        await signer.token(READER, "ana@example.com", "drive")
