"""The workspace's renewal (`token_renewal.renew_workspace_key`), as the history copy calls
it: each outcome, the account check, and the boundary rules its vendor call keeps (HTTPS to a
fixed host, no redirect, no trace header, secrets hidden). LinkedIn's page rule
(`linkedin_page`) is the one reading of a key's page. The key home's write by version
(`space_keys.replace_values`) has its own store tests; here it is an in-memory stand-in that
writes only over the version it was given."""

from __future__ import annotations

import time
import uuid
from collections.abc import Mapping
from types import TracebackType
from typing import Any, cast

import httpx
import pytest
from daimon.core import token_renewal, vendor_calls
from daimon.core.key_home import SavedKey
from daimon.core.stores import space_keys
from daimon.core.token_renewal import (
    LINKEDIN,
    ConnectionChanged,
    ConnectionRemoved,
    KeyUnchecked,
    linkedin_page,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

TENANT = uuid.uuid4()
# Made-up values in a shape the code accepts; none is any vendor's real key shape.
GRANT = {"organization": "42", "client_id": "cid0123", "client_secret": "made-up-secret-01",
         "refresh_token": "made-up-refresh-0123456789"}  # fmt: skip
OLD, NEW = "made-up-access-0000000001", "made-up-access-0000000002"


class _Session:
    async def __aenter__(self) -> _Session:
        return self

    async def __aexit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        return None

    def begin(self) -> _Session:
        return self


class Saved:
    """The workspace's one saved key, by version, and the vendor's token endpoint."""

    def __init__(self, values: Mapping[str, Any]) -> None:
        self.key = SavedKey(dict(values), "shared", "v1")
        self.writes: list[str] = []
        self.requests: list[httpx.Request] = []
        self.answer = httpx.Response(200, json={"access_token": NEW, "expires_in": 3600})
        self.on_ask: dict[str, Any] | None = None
        self.gone = False
        """The key was removed: the reread finds none."""
        self.failing = False
        """The key store fails for a moment: the reread raises."""
        self.fails_on_ask = False
        """The key store starts failing while the vendor is asked."""
        self.unwritable = False
        """The key store can't take the renewal's write."""

    async def reread(self, session: AsyncSession, tenant_id: uuid.UUID) -> object:
        assert tenant_id == TENANT
        if self.failing:
            raise OSError("the database is restarting")
        return "no_key" if self.gone else self.key

    async def replace(self, session: AsyncSession, **kw: Any) -> bool:
        assert (kw["tenant_id"], kw["integration"], kw["whose"]) == (TENANT, "linkedin", "shared")
        if self.unwritable or self.failing:
            raise OSError("the database is restarting")
        if self.gone or kw["version"] != self.key.version:
            return False
        self.key = SavedKey(dict(kw["values"]), "shared", f"{self.key.version}+")
        self.writes.append(self.key.version)
        return True

    async def route(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.on_ask is not None:  # another writer saves first, for another page
            self.key = SavedKey(self.on_ask, "shared", "v9")
        if self.on_ask == {}:  # an admin removes the key meanwhile
            self.gone = True
        self.failing = self.failing or self.fails_on_ask
        return self.answer


@pytest.fixture
def saved(monkeypatch: pytest.MonkeyPatch) -> Saved:
    found = Saved({**GRANT, "access_token": OLD, "expires_at": int(time.time()) - 10})
    monkeypatch.setattr(space_keys, "replace_values", found.replace)
    return found


async def _renew(saved: Saved, **more: Any) -> SavedKey | str:
    sessions = cast(async_sessionmaker[AsyncSession], _Session)
    return await token_renewal.renew_workspace_key(
        LINKEDIN, sessions, TENANT, more.pop("held", saved.key), reread=saved.reread,
        transport=httpx.MockTransport(saved.route), **more,
    )  # fmt: skip


async def test_an_expired_token_is_renewed_saved_over_its_version_and_returned(
    saved: Saved,
) -> None:
    found = await _renew(saved)
    assert isinstance(found, SavedKey) and found.values["access_token"] == NEW
    assert saved.writes == ["v1+"] and saved.key.values["access_token"] == NEW
    assert found.values["expires_at"] > time.time() + 3500
    [ask] = saved.requests
    assert (ask.url.scheme, ask.url.host, ask.url.path) == (
        "https", "www.linkedin.com", "/oauth/v2/accessToken"
    )  # fmt: skip


async def test_a_good_token_is_returned_as_saved_unless_the_vendor_refused_it(
    saved: Saved,
) -> None:
    saved.key = SavedKey({**GRANT, "access_token": OLD}, "shared", "v1")
    assert await _renew(saved) == saved.key and saved.requests == []
    found = await _renew(saved, refused=True)
    assert isinstance(found, SavedKey) and found.values["access_token"] == NEW


@pytest.mark.parametrize(
    "values",
    [
        {"organization": "42", "access_token": OLD, "expires_at": 1},
        {"organization": "acme", "access_token": OLD},
        {**GRANT, "client_id": None, "access_token": OLD},
    ],
    ids=["no-grant", "no-page", "half-a-grant"],
)
async def test_a_key_that_can_t_be_renewed_needs_signing_in_again(
    saved: Saved, values: dict[str, Any]
) -> None:
    saved.key = SavedKey(values, "shared", "v1")
    assert await _renew(saved) == "sign_in"
    assert saved.requests == [] and saved.writes == []


async def test_a_grant_linkedin_says_has_ended_needs_signing_in_again(saved: Saved) -> None:
    saved.answer = httpx.Response(400, json={"error": "invalid_grant"})
    assert await _renew(saved) == "sign_in"
    assert saved.writes == []


async def test_a_vendor_problem_is_raised_to_try_again_not_signing_in(saved: Saved) -> None:
    saved.answer = httpx.Response(503, text=f"down {GRANT['client_secret']}")
    with pytest.raises(vendor_calls.Refused) as caught:
        await _renew(saved)
    assert not isinstance(caught.value, ConnectionChanged)
    assert GRANT["client_secret"] not in str(caught.value) and saved.writes == []


async def test_a_key_saved_for_another_page_meanwhile_stops_the_renewal(saved: Saved) -> None:
    saved.on_ask = {**GRANT, "organization": "43", "access_token": NEW}
    with pytest.raises(ConnectionChanged):
        await _renew(saved)
    assert saved.writes == [], "the renewal's write lost and nothing else was written"


async def test_a_good_key_saved_for_another_page_meanwhile_stops_the_call(
    saved: Saved,
) -> None:
    """The account check runs whether or not the key needs renewing."""
    held = saved.key = SavedKey({**GRANT, "access_token": OLD}, "shared", "v1")
    saved.key = SavedKey({**GRANT, "organization": "43", "access_token": NEW}, "shared", "v2")
    for refused in (False, True):
        with pytest.raises(ConnectionChanged):
            await _renew(saved, held=held, refused=refused)
    assert saved.requests == [] and saved.writes == []


async def test_a_key_removed_before_or_during_the_renewal_is_never_used(saved: Saved) -> None:
    """Removed before the recheck, the call ends with nothing asked or written, whether its
    token is good, due, or just refused; removed while the renewal is asked, the renewal is
    never saved or returned. A removal ends it as a change of connection does
    (`ConnectionRemoved` is a `ConnectionChanged`), in a person's words with the next step."""
    good = SavedKey({**GRANT, "access_token": OLD}, "shared", "v1")
    for held, refused in ((good, False), (good, True), (saved.key, False)):
        saved.gone = True
        with pytest.raises(ConnectionRemoved) as caught:
            await _renew(saved, held=held, refused=refused)
        assert str(caught.value) == token_renewal.REMOVED.format(name="LinkedIn")
        assert isinstance(caught.value, ConnectionChanged)
    assert saved.requests == [] and saved.writes == []

    saved.gone = False
    saved.on_ask = {}
    with pytest.raises(ConnectionRemoved):
        await _renew(saved)
    assert len(saved.requests) == 1 and saved.writes == [], "asked, never saved or used"


async def test_a_key_store_that_can_t_be_read_is_no_removal_but_the_key_isn_t_used(
    saved: Saved,
) -> None:
    """A passing failure of the key store at the recheck: the key in hand isn't used, even
    with a good token, since whether it is still saved can't be told. The call ends as one
    to try again (`KeyUnchecked`, a `Refused`), never as a removal or a change, and the next
    try reads the key as it is then."""
    held = saved.key = SavedKey({**GRANT, "access_token": OLD}, "shared", "v1")
    saved.failing = True
    for refused in (False, True):
        with pytest.raises(KeyUnchecked) as caught:
            await _renew(saved, held=held, refused=refused)
        assert not isinstance(caught.value, ConnectionChanged)
        assert str(caught.value) == token_renewal.UNCHECKED.format(name="LinkedIn")
    assert saved.requests == [] and saved.writes == []
    saved.failing = False
    assert await _renew(saved, held=held) == held


@pytest.mark.parametrize(
    ("answer", "unwritable"),
    [(httpx.Response(503, text="down"), False), (None, True)],
    ids=["vendor-refuses", "save-fails"],
)
async def test_a_failed_renewal_falls_back_only_to_a_key_still_saved(
    saved: Saved, answer: httpx.Response | None, unwritable: bool
) -> None:
    """A token near its expiry whose renewal fails (LinkedIn refusing, or its save failing)
    is still used while it hasn't expired, but only after the saved key is read again: one
    removed while the renewal ran ends the call (`ConnectionRemoved`), and one that can't be
    read ends it to be tried again (`KeyUnchecked`, never the save's plain `Refused`)."""
    near = {**GRANT, "access_token": OLD, "expires_at": int(time.time()) + 60}
    saved.answer = answer or saved.answer
    saved.unwritable = unwritable
    saved.key = SavedKey(near, "shared", "v1")
    found = await _renew(saved)
    assert isinstance(found, SavedKey) and found.values["access_token"] == OLD, "still saved"

    saved.on_ask = {}
    with pytest.raises(ConnectionRemoved):
        await _renew(saved)
    saved.on_ask, saved.gone, saved.key = None, False, SavedKey(near, "shared", "v1")

    saved.fails_on_ask = True
    with pytest.raises(KeyUnchecked):
        await _renew(saved)
    assert saved.writes == [] and len(saved.requests) == 3


async def test_the_renewal_follows_no_redirect_and_sends_no_trace_header(saved: Saved) -> None:
    saved.answer = httpx.Response(302, headers={"location": "https://elsewhere.example/t"})

    async def traced(request: httpx.Request) -> httpx.Response:
        assert not set(vendor_calls.TRACE_HEADERS) & set(request.headers)
        return await saved.route(request)

    with pytest.raises(vendor_calls.Refused):
        await token_renewal.renew_workspace_key(
            LINKEDIN, cast(async_sessionmaker[AsyncSession], _Session), TENANT, saved.key,
            reread=saved.reread, transport=httpx.MockTransport(traced),
        )  # fmt: skip
    assert [r.url.host for r in saved.requests] == ["www.linkedin.com"], "never followed"


async def test_the_boundary_sends_only_https_to_its_fixed_host() -> None:
    for base, path in (("http://www.linkedin.com", "/x"), ("https://a.example", "https://b.example/x"),
                       ("https://a.example", "//b.example/x")):  # fmt: skip
        with pytest.raises(ValueError):
            await vendor_calls.send("V", base, "GET", path, secret=(), check="")


@pytest.mark.parametrize(
    ("organization", "page"),
    [("42", "urn:li:organization:42"), (" urn:li:organization:42 ", "urn:li:organization:42"),
     (42, "urn:li:organization:42"), ("acme", None), ("", None), (None, None),
     ("urn:li:person:42", None), ("1" * 21, None)],
)  # fmt: skip
def test_a_linkedin_key_s_page_is_read_one_way(organization: object, page: str | None) -> None:
    assert linkedin_page({"organization": organization}) == page
