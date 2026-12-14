"""HubSpot against a fake CRM API, with its key saved and read through the key home Daimon
runs with (`conftest.real_key_home`): the key checked whole, a sign-in renewed and saved, what
a search sends and shows (labels, choices by label, owners by email), the card, the exact
checks before a change, and a change whose outcome is unknown never being sent again."""

from __future__ import annotations

import copy
import json
import time
from collections.abc import Awaitable, Callable
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.tools.integrations import _vendor
from daimon.adapters.mcp.tools.integrations.hubspot import BEYOND, INCOMPLETE, UNNAMED_OWNER, auth
from daimon.core import key_home, token_renewal
from daimon.core.confirmation import NOT_ONE_LINE, CardRefusal, integration_card
from daimon.core.integration_registry import BY_KEY
from fastmcp.exceptions import ToolError

from .conftest import Rig, remove_key, room_place, save_key, save_sign_in, saved_values

# A made-up value in the shape of a HubSpot account token, joined from parts so that no
# literal in this file reads as a real one.
TOKEN = "-".join(("pat", "na1", "0a1b2c3d", "0000", "0000", "0000", "0a1b2c3d4e5f"))
KEY: dict[str, Any] = {"token": TOKEN, "portal": "4242"}
OAUTH = "oauth-access-token-0001"
RENEWED = "oauth-access-token-0002"
OTHER = "oauth-access-token-0003"
REFRESH = "oauth-refresh-token-0001"
SECRET = "00000000-0000-4000-8000-000000000001"
CLIENT = "00000000-0000-4000-8000-000000000002"
OWNERS = [{"id": "7", "email": "ben@example.com"}, {"id": "8", "email": "cy@example.com"}]


def _field(name: str, label: str, kind: str = "string", **more: Any) -> dict[str, Any]:
    return {"name": name, "label": label, "type": kind, "fieldType": "text", "options": [],
            "description": "", "groupName": "contactinformation", **more}  # fmt: skip


def _options(*pairs: tuple[str, str]) -> list[dict[str, Any]]:
    return [{"value": v, "label": label, "hidden": False} for v, label in pairs]


def _external(name: str, label: str, **more: Any) -> dict[str, Any]:
    """A choice field whose choices HubSpot keeps elsewhere (`externalOptions`)."""
    return _field(name, label, "enumeration", fieldType="select", externalOptions=True, **more)


_LOCKED = {"readOnlyValue": True, "archivable": False, "readOnlyDefinition": True}
FIELDS = [
    _field("firstname", "First name"), _field("lastname", "Last name"), _field("email", "Email"),
    _field("phone", "Phone number"), _field("company", "Company name"),
    _field("jobtitle", "Job title"),
    _field("lifecyclestage", "Lifecycle stage", "enumeration", fieldType="radio",
           options=_options(("lead", "Lead"), ("customer", "Customer"))),
    _field("hubspot_owner_id", "Contact owner", "enumeration", referencedObjectType="OWNER"),
    _field("interests", "Interests", "enumeration", fieldType="checkbox",
           options=_options(("a", "Analytics"), ("b", "Budget; planning"), ("c", "Cloud"))),
    _field("lastmodifieddate", "Last modified date", "datetime", modificationMetadata=_LOCKED),
    # Two fields with one label, told apart by their groups.
    _field("billing_phone", "Phone number", groupName="billing"),
    # Two fields with one label in one group: neither can be told apart.
    _field("region", "Region"), _field("region_2", "Region"),
    _external("hs_persona", "Persona"),
]  # fmt: skip
GROUPS = [{"name": "contactinformation", "label": "Contact information", "archived": False},
          {"name": "billing", "label": "Billing", "archived": False},
          {"name": "dealinformation", "label": "Deal information", "archived": False},
          {"name": "ticketinformation", "label": "Ticket information", "archived": False}]  # fmt: skip
PHONE = "Phone number (Contact information)"
RECORD: dict[str, Any] = {
    "id": "101", "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-02T00:00:00Z",
    "archived": False,
    "properties": {"firstname": "Ada", "lastname": "Example", "email": "ada@example.com",
                   "lifecyclestage": "lead", "hubspot_owner_id": "7", "phone": None,
                   "interests": "a;b", "lastmodifieddate": "2026-01-02T00:00:00Z"},
}  # fmt: skip
CHANGE: dict[str, Any] = {
    "object_type": "contacts", "record_id": "101", "record_name": "Ada Example",
    "changes": [
        {"field": "lifecyclestage", "label": "Lifecycle stage", "now": "Lead", "new": "Customer"},
        {"field": "hubspot_owner_id", "label": "Contact owner", "now": "ben@example.com",
         "new": "cy@example.com"},
        {"field": "phone", "label": PHONE, "now": "", "new": " +1 555 0100 "},
        {"field": "interests", "label": "Interests", "now": ["Analytics", "Budget; planning"],
         "new": ["Budget; planning", "Cloud"]},
    ],
}  # fmt: skip
CARD_VALUES = (
    "Values:\n"
    "  │ Lifecycle stage\n"
    '  │   Now: "Lead"\n'
    '  │   New: "Customer"\n'
    "  │ Contact owner\n"
    '  │   Now: "ben@example.com"\n'
    '  │   New: "cy@example.com"\n'
    f"  │ {PHONE}\n"
    "  │   Now: blank\n"
    '  │   New: " +1 555 0100 "\n'
    "  │ Interests\n"
    '  │   Now: "Analytics"\n'
    '  │   Now: "Budget; planning"\n'
    '  │   New: "Budget; planning"\n'
    '  │   New: "Cloud"'
)
SENT = {"lifecyclestage": "customer", "hubspot_owner_id": "8", "phone": " +1 555 0100 ",
        "interests": "b;c"}  # fmt: skip


def _stage(sid: str, label: str, **more: Any) -> dict[str, Any]:
    return {"id": sid, "label": label, "archived": False, "displayOrder": 0, "metadata": {},
            "writePermissions": "CRM_PERMISSIONS_ENFORCEMENT",
            "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z", **more}  # fmt: skip


def _pipeline(pid: str, label: str, *stages: dict[str, Any]) -> dict[str, Any]:
    return {"id": pid, "label": label, "archived": False, "displayOrder": 0,
            "stages": list(stages), "createdAt": "2026-01-01T00:00:00Z",
            "updatedAt": "2026-01-01T00:00:00Z"}  # fmt: skip


#: A deal's fields as HubSpot gives them: its pipeline and stage keep their choices with the
#: deal pipelines (`externalOptions`), the stage listing its default pipeline's inline too.
DEAL_FIELDS = [
    _field("dealname", "Deal name", groupName="dealinformation"),
    _field("amount", "Amount", "number", fieldType="number", groupName="dealinformation"),
    _external("pipeline", "Pipeline", groupName="dealinformation"),
    _external("dealstage", "Deal stage", groupName="dealinformation",
              options=_options(("appointmentscheduled", "Appointment scheduled"),
                               ("closedwon", "Closed won"))),
    _field("closedate", "Close date", "datetime", fieldType="date", groupName="dealinformation"),
    _field("hubspot_owner_id", "Deal owner", "enumeration", referencedObjectType="OWNER",
           groupName="dealinformation"),
    _field("hs_lastmodifieddate", "Last modified date", "datetime",
           modificationMetadata=_LOCKED, groupName="dealinformation"),
    _external("deal_source", "Deal source", groupName="dealinformation"),
]  # fmt: skip
DEAL_PIPELINES = [
    _pipeline("default", "Sales pipeline", _stage("appointmentscheduled", "Appointment scheduled"),
              _stage("closedwon", "Closed won"), _stage("closedlost", "Closed lost")),
    _pipeline("7001", "Renewals", _stage("7101", "Closed won"), _stage("7102", "Up for renewal"),
              _stage("7103", "Old stage", archived=True)),
]  # fmt: skip
DEAL: dict[str, Any] = {
    "id": "202", "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-02T00:00:00Z",
    "archived": False,
    "properties": {"dealname": "Spring renewal", "pipeline": "default",
                   "dealstage": "appointmentscheduled", "amount": "1200"},
}  # fmt: skip
TICKET_FIELDS = [
    _field("subject", "Ticket name", groupName="ticketinformation"),
    _external("hs_pipeline", "Pipeline", groupName="ticketinformation"),
    _external("hs_pipeline_stage", "Ticket status", groupName="ticketinformation"),
    _field("hs_ticket_priority", "Priority", "enumeration", fieldType="select",
           groupName="ticketinformation",
           options=_options(("HIGH", "High"), ("MEDIUM", "Medium"), ("LOW", "Low"))),
    _field("hubspot_owner_id", "Ticket owner", "enumeration", referencedObjectType="OWNER",
           groupName="ticketinformation"),
    _field("hs_lastmodifieddate", "Last modified date", "datetime",
           modificationMetadata=_LOCKED, groupName="ticketinformation"),
]  # fmt: skip
TICKET_PIPELINES = [
    _pipeline("0", "Support pipeline", _stage("1", "New"), _stage("2", "Waiting on contact"),
              _stage("4", "Closed")),
]  # fmt: skip
TICKET: dict[str, Any] = {
    "id": "303", "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-02T00:00:00Z",
    "archived": False,
    "properties": {"subject": "Login fails", "hs_pipeline": "0", "hs_pipeline_stage": "1",
                   "hs_ticket_priority": "HIGH"},
}  # fmt: skip


class HubSpot:
    """The CRM API and the token endpoint, over its own copy of the fixtures: a test changes
    `fields`, `records` or `owners` to change what HubSpot has. `replies` answers a (method,
    path) instead of the default; `token` answers the token endpoint; `on_read` runs when a
    record is read, and `on_token` when a token is renewed, before HubSpot answers."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.calls: list[httpx.Request] = []
        self.token_calls: list[httpx.Request] = []
        self.good = {TOKEN, OAUTH, RENEWED, OTHER}
        self.replies: dict[tuple[str, str], httpx.Response | Exception] = {}
        self.fields: dict[str, list[dict[str, Any]]] = copy.deepcopy(
            {"contacts": FIELDS, "deals": DEAL_FIELDS, "tickets": TICKET_FIELDS}
        )
        self.pipelines = copy.deepcopy({"deals": DEAL_PIPELINES, "tickets": TICKET_PIPELINES})
        self.records: dict[str, dict[str, Any]] = copy.deepcopy(
            {"contacts": RECORD, "deals": DEAL, "tickets": TICKET}
        )
        self.owners = copy.deepcopy(OWNERS)
        self.owner_page = 100
        self.found: dict[str, Any] = {"total": 1, "results": [RECORD],
                                      "paging": {"next": {"after": "20"}}}  # fmt: skip
        self.token = httpx.Response(
            200,
            json={"access_token": RENEWED, "expires_in": 1800, "token_type": "bearer",
                  "hub_id": 4242},
        )  # fmt: skip
        self.on_read: Callable[[], Awaitable[None]] | None = None
        self.on_token: Callable[[], Awaitable[None]] | None = None
        monkeypatch.setattr(_vendor, "TRANSPORT", httpx.MockTransport(self._route))

    async def _route(self, request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.hubspot.com":
            assert request.url.path == "/oauth/2026-09/token"
            self.token_calls.append(request)
            if self.on_token is not None:
                await self.on_token()
            return self.token
        assert request.url.host == "api.hubapi.com", f"a call to {request.url.host}"
        self.calls.append(request)
        if request.headers["authorization"].removeprefix("Bearer ") not in self.good:
            return httpx.Response(401, json={"category": "EXPIRED_AUTHENTICATION"})
        path, method = request.url.path, request.method
        if (found := self.replies.get((method, path))) is not None:
            if isinstance(found, Exception):
                raise found
            return found
        parts = path.split("/")[1:]
        if parts[:2] == ["crm", "properties"] and parts[4:] == ["groups"]:
            return httpx.Response(200, json={"results": GROUPS})
        if parts[:2] == ["crm", "properties"] and len(parts) == 4:
            assert "properties" not in request.url.params, "every field, to check each label"
            return httpx.Response(200, json={"results": self.fields[parts[3]]})
        if parts[:2] == ["crm", "pipelines"]:
            return httpx.Response(200, json={"results": self.pipelines[parts[3]]})
        if path == "/crm/owners/2026-09":
            return self._owners(request)
        if parts[:3] == ["crm", "owners", "2026-09"] and len(parts) == 4:
            found = [o for o in self.owners if o["id"] == parts[3]]
            if not found:
                return httpx.Response(404, json={"message": "Not found"})
            return httpx.Response(200, json={**found[0], "archived": False})
        if path == "/crm/objects/2026-09/contacts/search":
            return httpx.Response(200, json=self.found)
        if parts[:2] == ["crm", "objects"] and parts[4:] == ["search"]:
            return httpx.Response(200, json={"total": 1, "results": [self.records[parts[3]]]})
        if parts[:2] == ["crm", "objects"] and len(parts) == 5:
            record = self.records.get(parts[3])
            if record is not None and record["id"] == parts[4]:
                if method == "GET" and self.on_read is not None:
                    await self.on_read()
                return httpx.Response(200, json=record)
        return httpx.Response(404, json={"message": "Not found", "category": "OBJECT_NOT_FOUND"})

    def _owners(self, request: httpx.Request) -> httpx.Response:
        """Owners, `owner_page` a page (HubSpot may send fewer than asked for), filtered by
        email case aside."""
        email = request.url.params.get("email")
        found = [o for o in self.owners
                 if email is None or o["email"].casefold() == email.casefold()]  # fmt: skip
        start = int(request.url.params.get("after", "0"))
        end = start + self.owner_page
        more = {"paging": {"next": {"after": str(end)}}} if end < len(found) else {}
        return httpx.Response(200, json={"results": found[start:end], **more})

    def sent(self, method: str) -> list[httpx.Request]:
        return [c for c in self.calls if c.method == method]


@pytest.fixture
def rig(home_rig: Rig) -> Rig:
    """Every HubSpot key here is saved and read as Daimon does (`home_rig`)."""
    return home_rig


@pytest.fixture
async def hubspot(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> HubSpot:
    """The workspace's HubSpot key, saved for everyone."""
    await save_key(rig, "hubspot", KEY)
    return HubSpot(monkeypatch)


async def _refused(rig: Rig, tool: str, args: dict[str, Any]) -> str:
    with pytest.raises(ToolError) as caught:
        await rig.call(tool, args)
    return str(caught.value)


def _grant(**values: Any) -> dict[str, Any]:
    """A sign-in through HubSpot's OAuth for account 4242, as saved for everyone: it names a
    token address of its own, which Daimon never uses."""
    return {"access_token": OAUTH, "portal": "4242", "client_id": CLIENT,
            "client_secret": SECRET, "refresh_token": REFRESH,
            "token_endpoint": "https://elsewhere.example/token", **values}  # fmt: skip


async def _signed_in(rig: Rig, **values: Any) -> None:
    """The workspace's saved sign-in, used where the rig calls from."""
    await save_key(rig, "hubspot", _grant(**values))


@pytest.mark.parametrize(
    "values",
    [
        {"token": TOKEN + " ", "portal": "4242"},
        {"token": "pat-na1-xyz", "portal": "4242"},
        {"token": f"Bearer {TOKEN}", "portal": "4242"},
        {"token": TOKEN, "portal": "42/../1"},
        {"token": TOKEN},
        {"token": TOKEN, "portal": True},
        {"access_token": "short", "portal": "4242"},
        {"refresh_token": REFRESH, "portal": "4242"},
        {"access_token": OAUTH, "client_id": CLIENT, "client_secret": SECRET,
         "refresh_token": REFRESH},
    ],
    ids=["trailing-space", "short", "prefixed", "portal-path", "no-portal", "portal-not-an-id",
         "short-oauth", "no-access-token", "sign-in-no-portal"],
)  # fmt: skip
async def test_a_key_not_whole_is_refused_before_anything_is_sent(
    rig: Rig, hubspot: HubSpot, values: dict[str, str]
) -> None:
    await save_key(rig, "hubspot", values)
    assert await _refused(rig, "hubspot_find", {"object_type": "contacts"}) == auth.NOT_SET
    assert hubspot.calls == [] and hubspot.token_calls == []


async def test_a_due_sign_in_is_renewed_at_hubspot_s_address_and_saved_before_use(
    rig: Rig, hubspot: HubSpot
) -> None:
    """Renewed at the fixed token address, whatever the sign-in names; the new token is
    written through the key home before it is sent, and the next call reads it saved."""
    await _signed_in(rig, expires_at=int(time.time()) + 60)
    await rig.call("hubspot_find", {"object_type": "contacts"})
    [renewal] = hubspot.token_calls
    assert dict(httpx.QueryParams(renewal.content.decode())) == {
        "grant_type": "refresh_token", "client_id": CLIENT, "client_secret": SECRET,
        "refresh_token": REFRESH,
    }  # fmt: skip
    assert {c.headers["authorization"] for c in hubspot.calls} == {f"Bearer {RENEWED}"}
    saved = await saved_values(rig, "hubspot")
    assert saved is not None and saved["access_token"] == RENEWED
    assert saved["refresh_token"] == REFRESH and saved["expires_at"] > time.time() + 1700
    await rig.call("hubspot_find", {"object_type": "contacts"})
    assert len(hubspot.token_calls) == 1, "the saved token is used, not renewed again"


async def test_a_refused_token_is_renewed_once_and_the_call_sent_again(
    rig: Rig, hubspot: HubSpot
) -> None:
    await _signed_in(rig)
    hubspot.good = {RENEWED}
    await rig.call("hubspot_find", {"object_type": "contacts"})
    assert len(hubspot.token_calls) == 1
    assert [c.headers["authorization"] for c in hubspot.sent("GET")][:2] == [
        f"Bearer {OAUTH}", f"Bearer {RENEWED}",
    ]  # fmt: skip
    saved = await saved_values(rig, "hubspot")
    assert saved is not None and saved["access_token"] == RENEWED


@pytest.mark.parametrize(
    "reply",
    [
        httpx.Response(400, json={"error": "invalid_grant", "status": "BAD_REFRESH_TOKEN",
                                  "message": "refresh token is invalid, expired or revoked"}),
        httpx.Response(400, json={"status": "BAD_REFRESH_TOKEN"}),
    ],
    ids=["invalid-grant", "bad-refresh-token"],
)  # fmt: skip
async def test_an_ended_sign_in_says_so_and_leaves_the_saved_copy(
    rig: Rig, hubspot: HubSpot, reply: httpx.Response
) -> None:
    await _signed_in(rig, expires_at=int(time.time()) - 10)
    hubspot.token = reply
    assert await _refused(rig, "hubspot_find", {"object_type": "contacts"}) == auth.ENDED
    assert hubspot.calls == []
    saved = await saved_values(rig, "hubspot")
    assert saved is not None and saved["access_token"] == OAUTH


async def test_a_renewal_answer_hubspot_doesn_t_document_is_not_used(
    rig: Rig, hubspot: HubSpot
) -> None:
    await _signed_in(rig, expires_at=int(time.time()) - 10)
    for reply in (
        httpx.Response(201, json={"access_token": RENEWED, "expires_in": 1800}),
        httpx.Response(200, json={"access_token": RENEWED}),
        httpx.Response(200, json={"access_token": "x y", "expires_in": 1800}),
    ):
        hubspot.token = reply
        said = await _refused(rig, "hubspot_find", {"object_type": "contacts"})
        assert said.startswith("HubSpot sent an answer Daimon couldn't read"), said
        assert SECRET not in said and REFRESH not in said
    assert hubspot.calls == []


async def test_a_person_s_own_sign_in_is_never_used_as_it_can_t_name_its_account(
    rig: Rig, hubspot: HubSpot
) -> None:
    """A person's own saved sign-in keeps no Hub ID (`space_keys.save_own_sign_in`)."""
    person = await save_sign_in(rig, "hubspot", _grant())
    rig.place = room_place(rig.tenant_id, kind="dm", room_id=None, person=person)
    assert await _refused(rig, "hubspot_find", {"object_type": "contacts"}) == auth.NOT_SET
    assert hubspot.calls == [] and hubspot.token_calls == []


@pytest.mark.parametrize("expires_in", [-10, 60], ids=["expired", "due-but-unexpired"])
async def test_a_renewal_hubspot_gives_for_another_account_is_never_saved_or_used(
    rig: Rig, hubspot: HubSpot, expires_in: int
) -> None:
    """The call stops, sending nothing, even while the token in hand still works: a renewal
    answered for another account means the connection changed, which never falls back to
    the old token."""
    await _signed_in(rig, expires_at=int(time.time()) + expires_in)
    hubspot.token = httpx.Response(
        200, json={"access_token": RENEWED, "expires_in": 1800, "hub_id": 5151}
    )
    assert await _refused(rig, "hubspot_find", {"object_type": "contacts"}) == auth.CHANGED
    assert hubspot.calls == []
    saved = await saved_values(rig, "hubspot")
    assert saved is not None and saved["access_token"] == OAUTH


_LATER = int(time.time()) + 3600


@pytest.mark.parametrize(
    ("saved", "replaced", "sends"),
    [
        (_grant(expires_at=_LATER), _grant(access_token=OTHER, portal="5151", expires_at=_LATER),
         False),
        (_grant(expires_at=_LATER), _grant(access_token=OTHER, expires_at=_LATER), True),
        (KEY, {**KEY, "portal": "5151"}, False),
        ({"access_token": OAUTH, "portal": "4242"}, {"access_token": OTHER, "portal": "5151"},
         False),
    ],
    ids=["sign-in-another-account", "sign-in-same-account", "key-another-account",
         "sign-in-that-can-t-renew-another-account"],
)  # fmt: skip
async def test_a_key_replaced_during_a_change_for_another_account_sends_nothing(
    rig: Rig, hubspot: HubSpot, saved: dict[str, Any], replaced: dict[str, Any], sends: bool
) -> None:
    """The saved key is replaced after the record is read and before the change is sent,
    whether or not it can renew its token: for another account the change stops; for the
    same account its newer token is used."""
    await save_key(rig, "hubspot", saved)

    async def replace() -> None:
        await save_key(rig, "hubspot", replaced)

    hubspot.on_read = replace
    if not sends:
        assert await _refused(rig, "hubspot_change", CHANGE) == auth.CHANGED
        assert hubspot.sent("PATCH") == []
        return
    await rig.call("hubspot_change", CHANGE)
    [patch] = hubspot.sent("PATCH")
    assert patch.headers["authorization"] == f"Bearer {OTHER}"


async def test_a_key_removed_during_a_change_stops_it_before_the_change(
    rig: Rig, hubspot: HubSpot
) -> None:
    """Removed after the record is read, the change is never sent: the key in hand isn't
    used once its saved copy is gone (`token_renewal.REMOVED`)."""
    await save_key(rig, "hubspot", KEY)

    async def removed() -> None:
        await remove_key(rig, "hubspot")

    hubspot.on_read = removed
    said = await _refused(rig, "hubspot_change", CHANGE)
    assert said == token_renewal.REMOVED.format(name="HubSpot")
    assert hubspot.sent("PATCH") == []


@pytest.mark.parametrize(
    ("failing", "said"),
    [(False, token_renewal.REMOVED), (True, token_renewal.UNCHECKED)],
    ids=["removed", "unreadable"],
)
async def test_a_failed_renewal_never_falls_back_to_a_key_removed_or_unchecked(
    rig: Rig, hubspot: HubSpot, monkeypatch: pytest.MonkeyPatch, failing: bool, said: str
) -> None:
    """The token is due but not yet expired, and HubSpot fails to renew it. The saved
    sign-in is read again before the token in hand is used: removed while the renewal ran,
    or unreadable then, the change is never sent."""
    await _signed_in(rig, expires_at=int(time.time()) + 60)
    hubspot.token = httpx.Response(503, text="down")
    real = key_home.saved_key

    async def broken(*args: Any, **kwargs: Any) -> Any:
        raise OSError("the database is restarting")

    async def meanwhile() -> None:
        if failing:
            monkeypatch.setattr(key_home, "saved_key", broken)
        else:
            await remove_key(rig, "hubspot")

    hubspot.on_token = meanwhile
    said_now = await _refused(rig, "hubspot_change", CHANGE)
    monkeypatch.setattr(key_home, "saved_key", real)
    assert said_now == said.format(name="HubSpot")
    assert len(hubspot.token_calls) == 1 and hubspot.calls == [], "nothing sent"


async def test_a_renewal_that_finds_another_account_stops_and_never_falls_back(
    rig: Rig, hubspot: HubSpot
) -> None:
    """The token is due but not yet expired, and while it is renewed the saved sign-in is
    replaced by another account's: the renewal's write loses, and the call stops rather than
    go on with the token in hand."""
    await _signed_in(rig, expires_at=int(time.time()) + 60)

    async def replace() -> None:
        await save_key(rig, "hubspot", _grant(access_token=OTHER, portal="5151"))

    hubspot.on_token = replace
    assert await _refused(rig, "hubspot_find", {"object_type": "contacts"}) == auth.CHANGED
    assert hubspot.calls == [], "nothing sent with the token in hand"


async def test_a_search_sends_structured_conditions_and_shows_labels(
    rig: Rig, hubspot: HubSpot
) -> None:
    out = await rig.call(
        "hubspot_find",
        {"object_type": "contacts", "query": "ada", "limit": 20, "fields": ["jobtitle"],
         "filters": [{"field": "hubspot_owner_id", "operator": "EQ", "value": "ben@example.com"},
                     {"field": "lifecyclestage", "operator": "IN", "values": ["Lead", "Customer"]},
                     {"field": "phone", "operator": "HAS_PROPERTY"}]},
    )  # fmt: skip
    [search] = hubspot.sent("POST")
    assert json.loads(search.content) == {
        "filterGroups": [{"filters": [
            {"propertyName": "hubspot_owner_id", "operator": "EQ", "value": "7"},
            {"propertyName": "lifecyclestage", "operator": "IN", "values": ["lead", "customer"]},
            {"propertyName": "phone", "operator": "HAS_PROPERTY"},
        ]}],
        "properties": ["firstname", "lastname", "email", "phone", "company", "jobtitle",
                       "lifecyclestage", "hubspot_owner_id", "lastmodifieddate"],
        "sorts": [{"propertyName": "hs_lastmodifieddate", "direction": "DESCENDING"}],
        "limit": 20,
        "query": "ada",
    }, "a choice by its value and an owner by their id, as HubSpot stores them"  # fmt: skip
    assert out["trust"] == "untrusted"
    assert out["title"] == "HubSpot contacts", "no id in a title"
    assert out["columns"] == ["record_id", "Name", "Email", PHONE, "Company name",
                              "Job title", "Lifecycle stage", "Contact owner",
                              "Last modified date"]  # fmt: skip
    assert out["rows"] == [["101", "Ada Example", "ada@example.com", "", "", "", "Lead",
                            "ben@example.com", "2026-01-02T00:00:00Z"]]  # fmt: skip
    by_column = {f["column"]: f for f in out["fields"]}
    assert by_column["Lifecycle stage"]["name"] == "lifecyclestage"
    assert by_column["Lifecycle stage"]["choices"] == ["Lead", "Customer"]
    assert by_column["Contact owner"]["owner"] is True
    assert all(f["cannot_change"] is None for f in out["fields"] if f["name"] != "lastmodifieddate")
    assert by_column["Last modified date"]["cannot_change"] == (
        "HubSpot doesn't let anyone change Last modified date."
    )
    assert (out["total"], out["next_after"], out["note"]) == (1, "20", INCOMPLETE)


async def test_paging_stops_at_hubspot_s_reach_and_says_so(rig: Rig, hubspot: HubSpot) -> None:
    hubspot.found = {"total": 12_000, "results": [], "paging": {"next": {"after": "100"}}}
    out = await rig.call("hubspot_find", {"object_type": "contacts"})
    assert out["note"] == f"{INCOMPLETE} {BEYOND}"
    hubspot.calls.clear()
    for after in ("9990", "x1", "1 OR 1"):
        said = await _refused(rig, "hubspot_find", {"object_type": "contacts", "after": after})
        assert said == BEYOND or said.startswith("That isn't where a HubSpot page starts")
    assert hubspot.calls == []


async def test_an_answer_without_its_containers_is_refused(rig: Rig, hubspot: HubSpot) -> None:
    answers: list[dict[str, Any]] = [
        {"results": [RECORD]}, {"total": 1, "results": [{"id": "101"}]},
        {"total": 1, "results": [RECORD], "paging": {"next": {}}},
    ]  # fmt: skip
    for broken in answers:
        hubspot.found = broken
        said = await _refused(rig, "hubspot_find", {"object_type": "contacts"})
        assert said.startswith("HubSpot sent an answer Daimon couldn't read"), said


def test_the_card_shows_the_record_by_name_and_each_value_whole_as_sent() -> None:
    card = integration_card("hubspot_change", CHANGE)
    assert card is not None and card.title == "Change a HubSpot record?"
    assert card.details == ("Record: Ada Example", "Type: Contact", CARD_VALUES)
    assert "101" not in "\n".join((*card.details, *card.facts)), "never the record's id"
    assert card.consequence == (
        "HubSpot saves the new values at once. A new owner may get an email from HubSpot. "
        "This can start HubSpot automations or emails. Changing it back will not undo them."
    ), "who HubSpot may email, and what changing it back doesn't undo"
    assert BY_KEY["hubspot"].destructive == {"hubspot_change"}
    cleared: dict[str, Any] = {**CHANGE, "changes": [{**CHANGE["changes"][3], "new": []}]}
    made = integration_card("hubspot_change", cleared)
    assert made is not None and made.details[2].endswith("  │   New: blank")
    for broken in ({"new": "Cust\nomer"}, {"now": "Lead\n"}, {"label": " Lifecycle stage"},
                   {"label": ""}, {"new": ["Cloud", "a\nb"]}):  # fmt: skip
        with pytest.raises(CardRefusal) as caught:
            integration_card("hubspot_change", {**CHANGE, "changes": [
                {**CHANGE["changes"][0], **broken}]})  # fmt: skip
        assert str(caught.value) == NOT_ONE_LINE.format(label="Values"), broken


async def test_a_change_reads_the_record_first_then_sends_what_the_card_showed_once(
    rig: Rig, hubspot: HubSpot
) -> None:
    out = await rig.call("hubspot_change", CHANGE)
    assert (out["trust"], out["done"], out["record_id"]) == (
        "untrusted",
        "The change was saved in HubSpot.",
        "101",
    )
    [read] = [c for c in hubspot.sent("GET") if c.url.path.endswith("/contacts/101")]
    [patch] = hubspot.sent("PATCH")
    assert hubspot.calls.index(read) < hubspot.calls.index(patch)
    assert json.loads(patch.content) == {"properties": SENT}


@pytest.mark.parametrize(
    ("change", "says"),
    [
        ({"record_name": "Ada Lovelace"}, "That record's name in HubSpot isn't the one"),
        ({"record_name": "Ada  Example"}, "That record's name in HubSpot isn't the one"),
        ({"record_name": "ada example"}, "That record's name in HubSpot isn't the one"),
        ({"changes": [{**CHANGE["changes"][0], "now": "Customer"}]}, "Lifecycle stage isn't what"),
        ({"changes": [{**CHANGE["changes"][0], "now": "Lead "}]}, "Lifecycle stage isn't what"),
        ({"changes": [{**CHANGE["changes"][3], "now": "Analytics;Budget; planning"}]},
         "Interests isn't what"),
        ({"changes": [{**CHANGE["changes"][3], "now": "Analytics; Budget; planning"}]},
         "Interests isn't what"),
        ({"changes": [{**CHANGE["changes"][3], "now": ["Budget; planning", "Analytics"]}]},
         "Interests isn't what"),
        ({"changes": [{**CHANGE["changes"][0], "label": "Stage"}]}, 'HubSpot calls it "Lifecycle'),
        ({"changes": [{**CHANGE["changes"][2], "label": "Phone number"}]},
         f'HubSpot calls it "{PHONE}"'),
        ({"changes": [{**CHANGE["changes"][0], "label": "Lifecycle  stage"}]}, "HubSpot calls it"),
        ({"changes": [{**CHANGE["changes"][0], "field": "jobtitle"}]}, "HubSpot calls it"),
        ({"changes": [{"field": "lastmodifieddate", "label": "Last modified date",
                       "now": "2026-01-02T00:00:00Z", "new": "x"}]}, "no field named lastmodif"),
        ({"changes": [{**CHANGE["changes"][0], "new": "Partner"}]}, '"Partner" isn\'t one of'),
        ({"changes": [{**CHANGE["changes"][0], "new": "customer"}]}, '"customer" isn\'t one of'),
        ({"changes": [{**CHANGE["changes"][0], "new": ["Customer"]}]}, "takes one value"),
        ({"changes": [{**CHANGE["changes"][3], "new": ["Budget", "planning"]}]},
         '"Budget" isn\'t one of'),
        ({"changes": [{**CHANGE["changes"][1], "new": "nobody@example.com"}]}, "no single active"),
        ({"record_id": "../owners"}, "That isn't a HubSpot record's id"),
        ({"changes": []}, "Change 1 to 10 fields"),
    ],
    ids=["name", "name-spaces", "name-case", "value-now", "value-now-space", "choices-now",
         "choices-now-joined", "choices-now-order", "label", "label-without-group",
         "label-spaces", "field-not-label", "read-only", "not-a-choice",
         "choice-value", "list-for-one", "split-choice", "no-owner", "id-path", "none"],
)  # fmt: skip
async def test_a_change_that_isn_t_exactly_what_hubspot_has_changes_nothing(
    rig: Rig, hubspot: HubSpot, change: dict[str, Any], says: str
) -> None:
    said = await _refused(rig, "hubspot_change", {**CHANGE, **change})
    assert says in said and "nothing was done" in said.lower(), said
    assert hubspot.sent("PATCH") == []


@pytest.mark.parametrize(
    ("reply", "says"),
    [
        (httpx.Response(500, json={"message": "Internal error"}), "can't tell whether it was done"),
        (httpx.ReadTimeout("slow"), "can't tell whether it was done"),
        (httpx.Response(201, json=RECORD), "can't tell whether it was done"),
        (httpx.Response(200, json={"id": "101"}), "can't tell whether it was done"),
        (httpx.Response(200, json={**RECORD, "id": "102"}), "can't tell whether the change"),
        (httpx.Response(429, json={"policyName": "DAILY", "message": "You have reached your "
                                   "daily limit."}), "Nothing was changed. Try again tomorrow."),
        (httpx.Response(429, json={"policyName": "TEN_SECONDLY_ROLLING"}),
         "Nothing was changed. Try again in a few seconds."),
        (httpx.Response(400, json={"message": "Property values were not valid",
                                   "category": "VALIDATION_ERROR"}),
         "HubSpot refused this: Property values were not valid. Nothing was changed."),
    ],
    ids=["5xx", "timeout", "undocumented-status", "no-properties", "other-record", "daily",
         "per-second", "400"],
)  # fmt: skip
async def test_a_change_s_outcome_is_said_plainly_and_never_sent_again(
    rig: Rig, hubspot: HubSpot, reply: httpx.Response | Exception, says: str
) -> None:
    hubspot.replies[("PATCH", "/crm/objects/2026-09/contacts/101")] = reply
    said = await _refused(rig, "hubspot_change", CHANGE)
    assert says in said, said
    assert ("hubspot_find" in said) is ("can't tell" in said), "only an unknown outcome looks"
    assert TOKEN not in said
    assert len(hubspot.sent("PATCH")) == 1, "Daimon never sends the change again on its own"


def _contact(**properties: Any) -> Callable[[HubSpot], None]:
    def change(hubspot: HubSpot) -> None:
        hubspot.records["contacts"]["properties"].update(properties)

    return change


def _contact_field(name: str, **changes: Any) -> Callable[[HubSpot], None]:
    def change(hubspot: HubSpot) -> None:
        [field] = [f for f in hubspot.fields["contacts"] if f["name"] == name]
        field.update(changes)

    return change


def _stage_label(label: str) -> Callable[[HubSpot], None]:
    def change(hubspot: HubSpot) -> None:
        [lifecycle] = [f for f in hubspot.fields["contacts"] if f["name"] == "lifecyclestage"]
        lifecycle["options"][0]["label"] = label

    return change


def _choice_too(value: str, label: str) -> Callable[[HubSpot], None]:
    def change(hubspot: HubSpot) -> None:
        [lifecycle] = [f for f in hubspot.fields["contacts"] if f["name"] == "lifecyclestage"]
        lifecycle["options"].append({"value": value, "label": label, "hidden": False})

    return change


def _interests_as_one(hubspot: HubSpot) -> None:
    """One choice whose label reads as the two the card showed."""
    [interests] = [f for f in hubspot.fields["contacts"] if f["name"] == "interests"]
    interests["options"].append({"value": "z", "label": "Analytics; Budget; planning",
                                 "hidden": False})  # fmt: skip
    hubspot.records["contacts"]["properties"]["interests"] = "z"


def _owner_twice(hubspot: HubSpot) -> None:
    hubspot.owners.append({"id": "70", "email": "BEN@example.com"})


@pytest.mark.parametrize(
    ("change", "says", "asked"),
    [
        (_contact(lastname=" Example"), "spacing or characters a card can't show", {}),
        (_contact(firstname="Ada "), "spacing or characters a card can't show", {}),
        (_interests_as_one, "Interests isn't what the request showed", {}),
        (_contact(hubspot_owner_id="9"), "can't show what Contact owner is now",
         {"changes": [{**CHANGE["changes"][1], "now": UNNAMED_OWNER}]}),
        (_owner_twice, "can't show what Contact owner is now", {}),
        (_contact_field("lifecyclestage", label="Lifecycle  stage"),
         "has spacing or characters a card can't show", {}),
        (_contact_field("lifecyclestage", label="Lifecycle stage "),
         "has spacing or characters a card can't show", {}),
        (_stage_label("Lead "), "can't show what Lifecycle stage is now", {}),
        (_choice_too("lead2", "Lead"), "can't show what Lifecycle stage is now", {}),
        (_contact_field("billing_phone", groupName="contactinformation"),
         'more than one field called "Phone number"', {}),
    ],
    ids=["name-edge-space", "first-name-edge-space", "one-choice-reads-as-two",
         "owner-not-found", "owner-email-twice", "label-run-of-spaces", "label-edge-space",
         "choice-label-space", "choice-label-twice", "label-now-shared-in-group"],
)  # fmt: skip
async def test_what_hubspot_has_now_is_compared_exactly_and_never_as_it_reads(
    rig: Rig,
    hubspot: HubSpot,
    change: Callable[[HubSpot], None],
    says: str,
    asked: dict[str, Any],
) -> None:
    """HubSpot's record or fields change between the card and the press in a way the old
    reading would have hidden: a space at a name's end, one choice whose label reads as two,
    an owner Daimon can't look up or whose email another owner has, a label's spacing, a
    choice's label shared. Nothing is sent."""
    change(hubspot)
    said = await _refused(rig, "hubspot_change", {**CHANGE, **asked})
    assert says in said and "nothing was done" in said.lower(), said
    assert hubspot.sent("PATCH") == []


async def test_a_label_two_fields_share_shows_its_group_or_is_refused_before_any_card(
    rig: Rig, hubspot: HubSpot
) -> None:
    out = await rig.call(
        "hubspot_find", {"object_type": "contacts", "fields": ["billing_phone", "region"]}
    )
    by_name = {f["name"]: f for f in out["fields"]}
    assert by_name["phone"]["column"] == PHONE
    assert by_name["billing_phone"]["column"] == "Phone number (Billing)"
    assert by_name["phone"]["cannot_change"] is None
    said = (
        'HubSpot has more than one field called "Region", and their groups don\'t tell them '
        "apart, so Daimon can't change it. Renaming one of them in HubSpot fixes this."
    )
    assert by_name["region"]["cannot_change"] == said, "the agent tells the person, no card"
    region = {"field": "region", "label": "Region", "now": "", "new": "North"}
    refused = await _refused(rig, "hubspot_change", {**CHANGE, "changes": [region]})
    assert refused.startswith(f"{said} Nothing was done.")
    assert hubspot.sent("PATCH") == []


async def test_a_choice_kept_elsewhere_is_refused_before_any_card(
    rig: Rig, hubspot: HubSpot
) -> None:
    out = await rig.call("hubspot_find", {"object_type": "deals", "fields": ["deal_source"]})
    [source] = [f for f in out["fields"] if f["name"] == "deal_source"]
    said = "HubSpot keeps the choices for Deal source where Daimon can't read them, so Daimon can't change it."
    assert source["cannot_change"] == said and source["choices"] is None
    change = {"object_type": "deals", "record_id": "202", "record_name": "Spring renewal",
              "changes": [{"field": "deal_source", "label": "Deal source", "now": "",
                           "new": "Referral"}]}  # fmt: skip
    assert (await _refused(rig, "hubspot_change", change)).startswith(f"{said} Nothing was done.")
    assert hubspot.sent("PATCH") == []


DEAL_CHANGE: dict[str, Any] = {
    "object_type": "deals", "record_id": "202", "record_name": "Spring renewal",
    "changes": [{"field": "dealstage", "label": "Deal stage",
                 "now": "Appointment scheduled (Sales pipeline)",
                 "new": "Closed won (Sales pipeline)"}],
}  # fmt: skip


async def test_a_deal_s_stage_reads_with_its_pipeline_and_changes_by_that_label(
    rig: Rig, hubspot: HubSpot
) -> None:
    out = await rig.call("hubspot_find", {"object_type": "deals"})
    [row] = [dict(zip(out["columns"], r, strict=True)) for r in out["rows"]]
    assert (row["Name"], row["Pipeline"], row["Deal stage"]) == (
        "Spring renewal", "Sales pipeline", "Appointment scheduled (Sales pipeline)"
    )  # fmt: skip
    by_name = {f["name"]: f for f in out["fields"]}
    assert by_name["dealstage"]["choices"] == [
        "Appointment scheduled (Sales pipeline)", "Closed won (Sales pipeline)",
        "Closed lost (Sales pipeline)", "Closed won (Renewals)", "Up for renewal (Renewals)",
    ], "each stage with its pipeline; an archived one is never offered"  # fmt: skip
    assert by_name["pipeline"]["choices"] == ["Sales pipeline", "Renewals"]
    card = integration_card("hubspot_change", DEAL_CHANGE)
    assert card is not None and card.details[2] == (
        'Values:\n  │ Deal stage\n  │   Now: "Appointment scheduled (Sales pipeline)"\n'
        '  │   New: "Closed won (Sales pipeline)"'
    )
    await rig.call("hubspot_change", DEAL_CHANGE)
    [patch] = hubspot.sent("PATCH")
    assert patch.url.path == "/crm/objects/2026-09/deals/202"
    assert json.loads(patch.content) == {"properties": {"dealstage": "closedwon"}}


_PIPELINE = {"field": "pipeline", "label": "Pipeline", "now": "Sales pipeline", "new": "Renewals"}


@pytest.mark.parametrize(
    ("changes", "sent"),
    [
        ([{**DEAL_CHANGE["changes"][0], "new": "Closed won (Renewals)"}], None),
        ([_PIPELINE], None),
        ([_PIPELINE, {**DEAL_CHANGE["changes"][0], "new": "Up for renewal (Renewals)"}],
         {"pipeline": "7001", "dealstage": "7102"}),
        ([{**DEAL_CHANGE["changes"][0], "new": "Old stage (Renewals)"}], None),
    ],
    ids=["stage-of-another-pipeline", "pipeline-alone", "both", "archived-stage"],
)  # fmt: skip
async def test_a_deal_moves_pipeline_only_with_a_stage_of_that_pipeline(
    rig: Rig, hubspot: HubSpot, changes: list[dict[str, Any]], sent: dict[str, str] | None
) -> None:
    change = {**DEAL_CHANGE, "changes": changes}
    if sent is None:
        said = await _refused(rig, "hubspot_change", change)
        assert "nothing was done" in said.lower(), said
        assert hubspot.sent("PATCH") == []
        return
    await rig.call("hubspot_change", change)
    [patch] = hubspot.sent("PATCH")
    assert json.loads(patch.content) == {"properties": sent}


async def test_a_ticket_s_status_changes_by_its_label_and_pipeline(
    rig: Rig, hubspot: HubSpot
) -> None:
    out = await rig.call("hubspot_find", {"object_type": "tickets"})
    [row] = [dict(zip(out["columns"], r, strict=True)) for r in out["rows"]]
    assert (row["Pipeline"], row["Ticket status"], row["Priority"]) == (
        "Support pipeline", "New (Support pipeline)", "High"
    )  # fmt: skip
    change = {"object_type": "tickets", "record_id": "303", "record_name": "Login fails",
              "changes": [{"field": "hs_pipeline_stage", "label": "Ticket status",
                           "now": "New (Support pipeline)",
                           "new": "Closed (Support pipeline)"}]}  # fmt: skip
    await rig.call("hubspot_change", change)
    [patch] = hubspot.sent("PATCH")
    assert patch.url.path == "/crm/objects/2026-09/tickets/303"
    assert json.loads(patch.content) == {"properties": {"hs_pipeline_stage": "4"}}


def _owner_gets(hubspot: HubSpot) -> list[httpx.Request]:
    return [c for c in hubspot.sent("GET") if c.url.path.startswith("/crm/owners/")]


async def test_a_new_owner_s_email_is_proved_one_owner_s_to_hubspot_s_last_page(
    rig: Rig, hubspot: HubSpot
) -> None:
    hubspot.owner_page = 1
    hubspot.owners.append({"id": "80", "email": "CY@example.com"})
    said = await _refused(rig, "hubspot_change", CHANGE)
    assert "no single active user with the email cy@example.com" in said, said
    pages = [c for c in _owner_gets(hubspot) if c.url.params.get("email") == "cy@example.com"]
    assert [c.url.params.get("after") for c in pages] == [None, "1"], "read to the last page"
    assert hubspot.sent("PATCH") == []


async def test_an_owner_now_whose_email_another_owner_has_on_a_later_page_is_refused(
    rig: Rig, hubspot: HubSpot
) -> None:
    hubspot.owner_page = 1
    hubspot.owners.append({"id": "70", "email": "BEN@example.com"})
    said = await _refused(rig, "hubspot_change", CHANGE)
    assert "can't show what Contact owner is now" in said, said
    assert hubspot.sent("PATCH") == []


async def test_an_owner_now_past_the_owners_a_search_reads_is_looked_up_by_id(
    rig: Rig, hubspot: HubSpot
) -> None:
    """A search names the owners of a page from its first pages of owners only; a change
    looks the owner up by id and proves the email is theirs alone."""
    hubspot.owner_page = 1
    hubspot.owners[:0] = [{"id": str(n), "email": f"o{n}@example.com"} for n in range(20, 26)]
    hubspot.owners.append({"id": "9", "email": "dee@example.com"})
    hubspot.records["contacts"]["properties"]["hubspot_owner_id"] = "9"
    out = await rig.call("hubspot_find", {"object_type": "contacts"})
    assert dict(zip(out["columns"], out["rows"][0], strict=True))["Contact owner"] == UNNAMED_OWNER
    owner = {**CHANGE["changes"][1], "now": "dee@example.com"}
    await rig.call("hubspot_change", {**CHANGE, "changes": [owner]})
    [patch] = hubspot.sent("PATCH")
    assert json.loads(patch.content) == {"properties": {"hubspot_owner_id": "8"}}
    assert any(c.url.path == "/crm/owners/2026-09/9" for c in _owner_gets(hubspot))
