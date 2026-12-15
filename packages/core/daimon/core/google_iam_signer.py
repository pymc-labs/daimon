"""Google access tokens without a stored key: IAM signs, Google exchanges.

Daimon's own runtime identity (the metadata server's token) holds Token Creator on the
workspace's delegation accounts. To act as a person, IAM Credentials `signJwt` signs a
domain-wide delegation assertion as the account with that person as `sub`, and Google's
token endpoint exchanges it. To act as the account itself (site statistics reads), IAM
Credentials `generateAccessToken` gives the account's own token. No private key is ever
held. A reading account asks read-only scopes only; the account that changes files asks
only `WRITES` and never acts as itself.

Tokens are kept per (account, person, use) until five minutes before they expire.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final

import httpx

TOKEN_URL: Final = "https://oauth2.googleapis.com/token"
SIGN_URL: Final = (
    "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{account}:signJwt"
)
OWN_URL: Final = (
    "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{account}"
    ":generateAccessToken"
)
METADATA_URL: Final = (
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"
)
GRANT: Final = "urn:ietf:params:oauth:grant-type:jwt-bearer"
_API: Final = "https://www.googleapis.com/auth/"
SCOPES: Final[dict[str, tuple[str, ...]]] = {
    "drive": tuple(
        _API + scope
        for scope in (
            "drive.readonly",
            "drive.activity.readonly",
            "documents.readonly",
            "presentations.readonly",
            "spreadsheets.readonly",
        )
    ),
    # Read as the account itself.
    "site_stats": (_API + "analytics.readonly", _API + "webmasters.readonly"),
}
WRITES: Final[dict[str, tuple[str, ...]]] = {
    "files": tuple(_API + s for s in ("drive", "documents", "spreadsheets", "presentations")),
}
LIFETIME_S: Final = 3000
_EARLY_S: Final = 300


class AuthError(Exception):
    """Google would not give a token; `code` says which step refused, for logs."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class Account:
    """A delegation account named in the workspace's Google settings."""

    email: str
    writes: bool = False


class GoogleIamSigner:
    """Keyless tokens for the workspace's delegation accounts. `transport` answers for every
    Google host in tests; `clock` is monotonic seconds."""

    def __init__(
        self,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._transport = transport
        self._clock = clock
        self._tokens: dict[tuple[str, str, str], tuple[float, str]] = {}

    def forget(self, *, subject: str | None = None, account: str | None = None) -> None:
        """Drop kept tokens for a person, an account, or all."""
        for key in list(self._tokens):
            if (subject is None or key[1] == subject.lower()) and (
                account is None or key[0] == account
            ):
                del self._tokens[key]

    async def token(self, account: Account, subject: str, use: str) -> str:
        """An access token acting as `subject` (the person's company email, or the account's
        own email for a read as itself) for one `use`."""
        if not account.email:
            raise AuthError("no delegation account in the workspace's Google settings")
        scopes = (WRITES if account.writes else SCOPES).get(use)
        if scopes is None:
            raise ValueError(f"no {'write' if account.writes else 'read'} scopes for {use}")
        if not account.writes and any(not s.endswith(".readonly") for s in scopes):
            raise ValueError("not a read-only scope")
        key = (account.email, subject.lower(), use)
        if (kept := self._tokens.get(key)) is not None and kept[0] > self._clock():
            return kept[1]
        async with httpx.AsyncClient(timeout=20, transport=self._transport) as http:
            if subject.lower() == account.email.lower():
                if account.writes:
                    raise AuthError("the delegate acts only as a person")
                found, lifetime = await self._own(http, account, scopes), LIFETIME_S
            else:
                found, lifetime = await self._delegated(http, account, subject, scopes)
        self._tokens[key] = (self._clock() + lifetime, found)
        return found

    async def _runtime_token(self, http: httpx.AsyncClient) -> str:
        """Daimon's own identity, from the metadata server."""
        answer = await http.get(METADATA_URL, headers={"Metadata-Flavor": "Google"})
        if answer.status_code != 200:
            raise AuthError("no runtime identity")
        return answer.json()["access_token"]

    async def _own(self, http: httpx.AsyncClient, account: Account, scopes: tuple[str, ...]) -> str:
        answer = await http.post(
            OWN_URL.format(account=account.email),
            json={"scope": list(scopes), "lifetime": f"{LIFETIME_S + _EARLY_S}s"},
            headers={"Authorization": f"Bearer {await self._runtime_token(http)}"},
        )
        if answer.status_code != 200:
            raise AuthError("own token refused")
        return answer.json()["accessToken"]

    async def _delegated(
        self, http: httpx.AsyncClient, account: Account, subject: str, scopes: tuple[str, ...]
    ) -> tuple[str, int]:
        now = int(time.time())
        claims = {
            "iss": account.email,
            "sub": subject,
            "scope": " ".join(scopes),
            "aud": TOKEN_URL,
            "iat": now,
            "exp": now + 3600,
        }
        signed = await http.post(
            SIGN_URL.format(account=account.email),
            json={"payload": json.dumps(claims)},
            headers={"Authorization": f"Bearer {await self._runtime_token(http)}"},
        )
        if signed.status_code != 200:
            raise AuthError("signing refused")
        answer = await http.post(
            TOKEN_URL, data={"grant_type": GRANT, "assertion": signed.json()["signedJwt"]}
        )
        if answer.status_code != 200:
            # Google's answer when it will not act as the person: suspended or deleted.
            if answer.status_code == 400 and _error(answer) == "invalid_grant":
                raise AuthError("invalid_grant")
            raise AuthError(f"delegation refused: {answer.status_code}")
        body = answer.json()
        expires = int(body.get("expires_in", LIFETIME_S + _EARLY_S))
        return body["access_token"], min(LIFETIME_S, expires - _EARLY_S)


def _error(answer: httpx.Response) -> str:
    try:
        return str(answer.json().get("error") or "")
    except ValueError:
        return ""
