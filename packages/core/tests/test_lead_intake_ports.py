"""Real intake HTTP transports replay synthetic Gmail, HubSpot and Discord APIs."""

from __future__ import annotations

import base64
import json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.core.github_credentials import build_multifernet
from daimon.core.lead_intake import (
    IntakeConfig,
    IntakeResolution,
    LeadClassification,
    LeadDraft,
    LeadSource,
    LeadSourceKind,
)
from daimon.core.lead_intake_ports import HttpIntakePorts
from daimon.core.lead_intake_service import (
    DealWaiting,
    EffectRequest,
    IntakeAccess,
    IntakeService,
    ReviewRequired,
)
from daimon.core.stores.lead_intake import IntakeStore
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

MAIL = "From: Ada <ada@synthetic.example>\nTo: intake@example.test\n\nPlease scope a demand forecasting project.\nAda, Synthetic synthetic.example"


def config() -> IntakeConfig:
    return IntakeConfig(
        agent_id=uuid4(),
        mode="active",
        guild_id="1",
        channel_id="2",
        gmail_mailbox="owner@example.test",
        source_connection_id="gmail-1",
        crm_connection_id="crm-1",
        portal_id="3",
        recipients=("intake@example.test",),
        notifier_user_ids=("7",),
        reconciliation_start=datetime.now(UTC) - timedelta(days=1),
    )


class ProviderReplay:
    def __init__(self) -> None:
        self.messages: dict[str, list[dict[str, Any]]] = {"2": []}
        self.objects: dict[str, list[dict[str, Any]]] = {
            "companies": [],
            "contacts": [],
            "deals": [],
        }
        self.associations: dict[tuple[str, str], set[str]] = {}
        self.thread = False
        self.archived = False
        self.events: list[str] = []
        self.lose_response = ""
        self.next_id = 100
        self.omit_nonce = False
        self.company_candidates: list[dict[str, Any]] = []
        self.portal = "3"
        self.unique = True
        self.attribution_options: list[dict[str, Any]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        path, method = request.url.path, request.method
        payload: dict[str, Any] = json.loads(request.content) if request.content else {}
        if request.url.host == "gmail.googleapis.com":
            if path.endswith("profile"):
                return httpx.Response(200, json={"emailAddress": "owner@example.test"})
            if path.endswith("modify"):
                assert self.messages.get("100"), "Archive must follow complete dossier"
                assert payload == {"removeLabelIds": ["INBOX", "UNREAD"]}, "read and archived"
                self.archived = True
                self.events.append("archive")
                return httpx.Response(200, json={"id": "immutable-1"})
            return httpx.Response(
                200,
                json={
                    "id": "immutable-1",
                    "raw": base64.urlsafe_b64encode(MAIL.encode()).decode(),
                    "internalDate": str(int(datetime.now(UTC).timestamp() * 1000)),
                    "labelIds": [] if self.archived else ["INBOX", "UNREAD"],
                },
            )
        if request.url.host == "discord.com":
            if path.endswith("users/@me"):
                return httpx.Response(200, json={"id": "99"})
            if path.endswith("/threads"):
                self.thread = True
                self.events.append("thread")
                self.messages["100"] = []
                return httpx.Response(200, json={"id": "100", "parent_id": "2"})
            if path == "/api/v10/channels/100":
                return httpx.Response(
                    200 if self.thread else 404, json={"id": "100", "parent_id": "2"}
                )
            channel = path.split("/")[-2]
            if method == "GET":
                return httpx.Response(
                    200,
                    json=[
                        {k: v for k, v in m.items() if k != "nonce" or not self.omit_nonce}
                        for m in self.messages.get(channel, [])
                    ],
                )
            assert payload["allowed_mentions"]["parse"] == []
            assert payload["allowed_mentions"]["users"] == ([] if channel == "2" else ["7"])
            if channel == "2":
                assert payload["content"] == "Synthetic", "Starter contains the bare title only"
            self.next_id += 1
            row = {
                "id": "100" if channel == "2" else str(self.next_id),
                "author": {"id": "99"},
                "timestamp": datetime.now(UTC).isoformat(),
                **payload,
            }
            effect = "starter" if channel == "2" else "dossier"
            if self.lose_response == f"before_{effect}":
                self.lose_response = ""
                raise httpx.ReadTimeout("synthetic pre-post failure", request=request)
            self.messages.setdefault(channel, []).append(row)
            self.events.append(effect)
            if self.lose_response == effect:
                self.lose_response = ""
                raise httpx.ReadTimeout("synthetic response loss", request=request)
            return httpx.Response(200, json=row)
        if path.endswith("account-info/v3/details"):
            return httpx.Response(200, json={"portalId": self.portal})
        if path.endswith("how_they_heard_about_pymc_labs"):
            return httpx.Response(200, json={"options": self.attribution_options})
        if "properties" in path:
            return httpx.Response(200, json={"hasUniqueValue": self.unique})
        parts = path.split("/")
        if "associations" in parts:
            if method == "PUT":
                self.associations.setdefault((parts[5], parts[-2]), set()).add(parts[-1])
                self.events.append("association")
                return httpx.Response(200, json={})
            return httpx.Response(
                200,
                json={
                    "results": [
                        {"toObjectId": x}
                        for x in self.associations.get((parts[5], parts[-1]), set())
                    ]
                },
            )
        kind = parts[4]
        if method == "POST":
            assert self.archived, "CRM follows delivery and archive"
            if self.lose_response == f"before_{kind}":
                self.lose_response = ""
                raise httpx.ReadTimeout("synthetic pre-create failure", request=request)
            self.next_id += 1
            record = {
                "id": str(self.next_id),
                "properties": payload["properties"],
                "archived": False,
            }
            self.objects[kind].append(record)
            self.events.append(kind)
            if self.lose_response == kind:
                self.lose_response = ""
                raise httpx.ReadTimeout("synthetic response loss", request=request)
            return httpx.Response(200, json=record)
        if len(parts) == 5:
            return httpx.Response(
                200,
                json={
                    "results": self.objects[kind]
                    + (self.company_candidates if kind == "companies" else [])
                },
            )
        value, prop = parts[5], request.url.params.get("idProperty")
        for row in self.objects[kind]:
            if (row["properties"].get(prop) if prop else row["id"]) == value:
                return httpx.Response(200, json=row)
        return httpx.Response(404, json={})


async def readable(target: object) -> None:
    pass


async def noop(access: IntakeAccess) -> None:
    pass


@pytest.mark.parametrize(
    "lost",
    [
        "",
        "starter",
        "dossier",
        "companies",
        "contacts",
        "deals",
        "before_companies",
        "starter_no_nonce",
        "dossier_no_nonce",
        "before_dossier",
    ],
)
async def test_full_active_http_replay_without_duplicate_effects(
    db_nullpool_engine: AsyncEngine, db_clean: None, lost: str
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    settings = config()
    await store.configure(settings, {"hubspot_access_token": "synthetic"})
    replay = ProviderReplay()
    replay.omit_nonce = lost.endswith("_no_nonce")
    replay.lose_response = lost.removesuffix("_no_nonce")
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay.handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        intake = IntakeService(store, ports, noop, authorize_read=readable)
        draft = LeadDraft(
            source=LeadSource(
                kind=LeadSourceKind.GMAIL, mailbox="owner@example.test", message_id="immutable-1"
            ),
            classification=LeadClassification.PROJECT,
            opportunity_description="Demand forecasting",
            thread_title="Synthetic",
            thread_content="Research summary\nDRAFT: Thank you. <@7> <@&42> @everyone",
            enquirer_email="ada@synthetic.example",
            company_name="Synthetic",
            company_domain="synthetic.example",
            enquirer_evidence="From: Ada <ada@synthetic.example>",
            company_evidence="Ada, Synthetic synthetic.example",
        )
        first = await intake.submit(draft, "7")
        result = await intake.resume(first.id)
        assert result.status == "completed", result.error_code
        again = await intake.submit(draft, "7")
        assert again.id == result.id
        assert len(replay.messages["2"]) == 1
        assert len(replay.messages["100"]) == 1
        assert {kind: len(rows) for kind, rows in replay.objects.items()} == {
            "companies": 1,
            "contacts": 1,
            "deals": 1,
        }
        assert (
            replay.events.index("dossier")
            < replay.events.index("archive")
            < replay.events.index("companies")
        )
        assert "send_email" not in replay.events


@pytest.mark.parametrize(
    "portal,unique,reason",
    [("wrong", True, "portal_mismatch"), ("3", False, "unique_schema_required")],
)
async def test_crm_portal_and_schema_fail_closed(portal: str, unique: bool, reason: str) -> None:
    replay = ProviderReplay()
    replay.portal, replay.unique = portal, unique
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay.handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        with pytest.raises(ReviewRequired, match=reason):
            await ports.recover(
                config(),
                EffectRequest(
                    step="company",
                    key="stable",
                    payload={"domain": "synthetic.example", "name": "Synthetic"},
                ),
            )
    assert replay.events == []


@pytest.mark.parametrize(
    "author,bot,content,guild,accepted",
    [
        ("7", False, "Please register this lead: Synthetic", "1", True),
        ("8", False, "Please register this lead: Synthetic", "1", False),
        ("7", True, "Please register this lead: Synthetic", "1", False),
        ("7", False, "Ordinary project chatter", "1", False),
        ("7", False, "Please register this lead: Synthetic", "other", False),
    ],
)
async def test_manual_source_is_verified_from_provider(
    author: str, bot: bool, content: str, guild: str, accepted: bool
) -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET", "Source verification has no provider effects"
        if "/messages/" in request.url.path:
            return httpx.Response(
                200,
                json={
                    "id": "600",
                    "channel_id": "500",
                    "author": {"id": author, "bot": bot},
                    "content": content,
                },
            )
        return httpx.Response(200, json={"id": "500", "guild_id": guild})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        source = LeadSource(kind=LeadSourceKind.MANUAL, channel_id="500", message_id="600")
        if accepted:
            assert (await ports.source(config(), source, "7")).text == content
        else:
            with pytest.raises(ValueError):
                await ports.source(config(), source, "7")


async def test_manual_thread_source_verifies_parent_guild() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        if "/messages/" in request.url.path:
            return httpx.Response(
                200,
                json={
                    "id": "600",
                    "channel_id": "502",
                    "author": {"id": "7"},
                    "content": "Register this lead: Synthetic",
                },
            )
        if request.url.path.endswith("502"):
            return httpx.Response(200, json={"id": "502", "parent_id": "500"})
        return httpx.Response(200, json={"id": "500", "guild_id": "1"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        result = await ports.source(
            config(),
            LeadSource(kind=LeadSourceKind.MANUAL, channel_id="502", message_id="600"),
            "7",
        )
    assert result.text == "Register this lead: Synthetic"


@pytest.mark.parametrize(
    "peer,claimed,count", [(True, False, 1), (False, True, 1), (False, False, 2)]
)
async def test_nonce_less_starter_ambiguity_never_reposts(
    peer: bool, claimed: bool, count: int
) -> None:
    replay = ProviderReplay()
    replay.messages["2"] = [
        {
            "id": str(100 + i),
            "author": {"id": "99"},
            "content": "Synthetic",
            "timestamp": datetime.now(UTC).isoformat(),
        }
        for i in range(count)
    ]
    payload = {
        "content": "Synthetic",
        "_uncertain": "True",
        "_uncertain_peer": str(peer),
        "_accepted_at": datetime.now(UTC).isoformat(),
        "_claimed": json.dumps(["100"] if claimed else []),
    }
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay.handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        with pytest.raises(ReviewRequired):
            await ports.recover(
                config(), EffectRequest(step="starter", key="stable", payload=payload)
            )
    assert replay.events == []


@pytest.mark.parametrize(
    "step,kind,prop",
    [
        ("company", "companies", "daimon_company_identity"),
        ("contact", "contacts", "email"),
        ("deal", "deals", "daimon_intake_identity"),
    ],
)
@pytest.mark.parametrize("conflict", [False, True])
async def test_approved_crm_selection_cannot_be_replaced_by_recovery(
    step: str, kind: str, prop: str, conflict: bool
) -> None:
    replay = ProviderReplay()
    replay.objects[kind] = [{"id": "201", "properties": {}, "archived": False}]
    if conflict:
        replay.objects[kind].append(
            {"id": "999", "properties": {prop: "stable"}, "archived": False}
        )
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay.handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        effect = EffectRequest(
            step=step, key="stable", payload={"selected": "201", "email": "stable"}
        )
        if conflict:
            with pytest.raises(ReviewRequired, match="approved_selection_conflicts"):
                await ports.recover(config(), effect)
        else:
            assert await ports.recover(config(), effect) == "201"
    assert replay.events == [], "Conflicting recovery cannot create or associate any record"


@pytest.mark.parametrize(
    "case",
    [
        "valid",
        "invalid",
        "hidden",
        "missing_quote",
        "unsupported",
        "non_verbatim",
        "disabled",
        "adopt_disabled",
        "identity_review",
    ],
)
async def test_deal_preserves_only_source_supported_allowed_attribution(
    db_nullpool_engine: AsyncEngine, db_clean: None, case: str
) -> None:
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = await make_tenant(session)
    store = IntakeStore(sessions, build_multifernet((Fernet.generate_key().decode(),)), tenant.id)
    settings = config().model_copy(
        update={
            "mode": "capture" if case == "adopt_disabled" else "active",
            "deal_fields": {"dealtype": "newbusiness", "channel": "Cold in-mail"},
            "attribution_property": "" if case == "disabled" else "how_they_heard_about_pymc_labs",
        }
    )
    await store.configure(settings, {"hubspot_access_token": "synthetic"})
    replay = ProviderReplay()
    replay.attribution_options = [{"value": "forecasting", "hidden": case == "hidden"}]
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay.handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        intake = IntakeService(store, ports, noop, authorize_read=readable)
        proposal = LeadDraft(
            source=LeadSource(
                kind=LeadSourceKind.GMAIL, mailbox="owner@example.test", message_id="immutable-1"
            ),
            classification=LeadClassification.PROJECT,
            opportunity_description="Demand forecasting",
            thread_title="Synthetic",
            thread_content="DRAFT: Thank you",
            enquirer_email="ada@synthetic.example",
            company_name="Synthetic",
            company_domain="synthetic.example",
            enquirer_evidence="From: Ada <ada@synthetic.example>",
            company_evidence=(
                "invented company quote"
                if case == "identity_review"
                else "Ada, Synthetic synthetic.example"
            ),
            attribution_value="demand" if case == "invalid" else "forecasting",
            attribution_evidence=(
                None
                if case == "missing_quote"
                else "Ada, Synthetic synthetic.example"
                if case in {"unsupported", "identity_review"}
                else "I heard forecasting elsewhere"
                if case == "non_verbatim"
                else "Please scope a demand forecasting project."
            ),
        )
        result = await intake.submit(proposal, "7")
        assert result.submission is not None
        if case == "adopt_disabled":
            assert result.status == "pending"
            assert result.submission.evidence.attribution_value == "forecasting"
            await store.configure(
                settings.model_copy(
                    update={"revision": 2, "mode": "active", "attribution_property": ""}
                ),
                {"hubspot_access_token": "synthetic"},
            )
            await store.adopt(result.id, 2)
            result = await intake.resume(result.id)
            assert result.submission is not None
        if case == "identity_review":
            assert result.status == "review"
            assert not result.submission.evidence.identity_verified
            assert result.submission.evidence.verification_notes == (
                "Company identity needs a verbatim source quote"
            )
            replay.objects["companies"].append({"id": "901", "properties": {}})
            replay.objects["contacts"].append({"id": "902", "properties": {}})
            result = await intake.resolve(
                result.id,
                IntakeResolution(
                    company_id="901",
                    contact_id="902",
                    evidence="Verified company 901 and contact 902 by hand.",
                ),
                "7",
            )
        else:
            assert result.submission.evidence.identity_verified
        if case not in {"invalid", "hidden"}:
            assert result.status == "completed", result.error_code
            properties = replay.objects["deals"][0]["properties"]
            if case == "valid":
                assert properties["how_they_heard_about_pymc_labs"] == "forecasting"
            else:
                assert result.submission is not None
                if case == "adopt_disabled":
                    assert result.submission.evidence.attribution_value == "forecasting"
                else:
                    assert result.submission.evidence.attribution_value is None
                    assert result.submission.evidence.attribution_evidence is None
                assert "how_they_heard_about_pymc_labs" not in properties
            assert "" not in properties
            assert properties["dealtype"] == "newbusiness"
            assert properties["channel"] == "Cold in-mail"
        else:
            assert result.status == "review", result.error_code
            assert await store.effect(result.id, "deal") is None
            assert replay.objects["deals"] == []
            assert result.progress.review_reason == (
                "Attribution is not a valid HubSpot option; review the explicit evidence"
            )
            replay.objects["deals"].append({"id": "900", "properties": {}})
            resolved = await intake.resolve(
                result.id,
                IntakeResolution(deal_id="900", evidence="Verified existing deal 900 by hand."),
                "7",
            )
            assert resolved.status == "completed", resolved.error_code
            assert resolved.progress.deal_id == "900"
            assert len(replay.objects["deals"]) == 1


@pytest.mark.parametrize(
    ("link", "adopted"),
    [
        ("https://discord.com/channels/1/2/556", True),
        ("https://discord.com/channels/1/556", True),
        ("https://example.com/manual/556", False),
        ("https://discord.com/channels/9/2/556", False),
        ("https://discord.com/channels/1/7/556", False),
        ("https://discord.com/channels/1/2/5560", False),
    ],
    ids=["post", "thread", "foreign site", "other server", "other channel", "other post"],
)
async def test_a_deal_made_for_the_leads_own_post_is_its_deal(link: str, adopted: bool) -> None:
    """Another tool (Zapier) makes a deal for every post in the sales channel: adopt that one."""
    replay = ProviderReplay()
    replay.objects["deals"] = [
        {"id": "301", "properties": {"hs_is_closed": "false", "discord_lead_thread": link}},
        {
            "id": "302",
            "properties": {
                "hs_is_closed": "true",
                "discord_lead_thread": "https://discord.com/channels/1/2/556",
            },
        },
    ]
    payload = {
        "domain": "synthetic.example",
        "company": "201",
        "contact": "202",
        "company_name": "Synthetic",
        "description": "Forecast project",
        "separate": "False",
        "thread_url": "https://discord.com/channels/1/556",
        "name": "Synthetic: Forecast project",
    }
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay.handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        request = EffectRequest(step="deal", key="k", payload=payload)
        found = await ports.recover(config(), request)
        assert found == ("301" if adopted else None), "the closed one never; others not ours"
        separate = EffectRequest(step="deal", key="k", payload={**payload, "separate": "True"})
        if adopted:
            assert await ports.recover(config(), separate) == "301", "a post's own deal is its"
        waiting = EffectRequest(step="deal", key="k", payload={**payload, "adopt_only": "True"})
        if not adopted:
            assert await ports.recover(config(), waiting) is None
            with pytest.raises(DealWaiting):
                await ports.write(config(), waiting)
    assert replay.events == [], "nothing written"


async def test_a_deleted_mail_needs_no_archive() -> None:
    replay = ProviderReplay()
    gone = httpx.MockTransport(
        lambda r: httpx.Response(404, json={}) if r.url.path.endswith("/gone") else replay.handle(r)
    )
    async with httpx.AsyncClient(transport=gone) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        archive = EffectRequest(step="archive", key="k", payload={"message": "gone"})
        assert await ports.recover(config(), archive) == "gone"


@pytest.mark.parametrize("case", ["company_domain", "company_name", "orphan", "opportunity"])
async def test_crm_review_identifies_candidates(case: str) -> None:
    replay = ProviderReplay()
    payload = {
        "domain": "synthetic.example",
        "name": "Synthetic",
        "company": "201",
        "contact": "202",
        "company_name": "Synthetic",
        "description": "Forecast project",
        "separate": "False",
    }
    if case.startswith("company"):
        replay.company_candidates = [
            {
                "id": str(n),
                "properties": {
                    "name": "Synthetic",
                    "domain": "synthetic.example" if case == "company_domain" else "other.example",
                },
            }
            for n in (301, 302)
        ]
        step, reason = "company", "company_ambiguous"
        expected = ["Synthetic (301)", "Synthetic (302)"]
    else:
        replay.objects["deals"] = [
            {
                "id": str(n),
                "properties": {
                    "dealname": f"Synthetic project {n}",
                    "description": "Different project",
                    "hs_is_closed": "false",
                },
            }
            for n in (301, 302)
        ]
        if case == "opportunity":
            replay.associations[("201", "deals")] = {"301", "302"}
        step = "deal"
        reason = "orphan_opportunity_review" if case == "orphan" else "opportunity_ambiguous"
        expected = ["Synthetic project 301 (301)", "Synthetic project 302 (302)"]
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay.handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        with pytest.raises(ReviewRequired, match=reason) as exc:
            await ports.recover(config(), EffectRequest(step=step, key="stable", payload=payload))
    assert all(candidate in str(exc.value) for candidate in expected)
    assert replay.events == []


async def test_a_routed_enquiry_posts_in_its_routes_channel_and_tags_its_people() -> None:
    posted: list[tuple[str, dict[str, Any]]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        payload: dict[str, Any] = json.loads(request.content) if request.content else {}
        posted.append((request.url.path, payload))
        if request.url.path.endswith("/threads"):
            return httpx.Response(200, json={"id": "900", "parent_id": "77"})
        return httpx.Response(200, json={"id": "900"})

    where = {"channel": "77", "notify": '["500"]'}
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        for step, payload in (
            ("starter", {"content": "Synthetic", **where}),
            ("thread", {"starter": "900", "title": "Synthetic", **where}),
            ("dossier:0", {"thread": "900", "content": "Dossier", **where}),
        ):
            await ports.write(config(), EffectRequest(step=step, key="k" * 30, payload=payload))
    paths = [path for path, _ in posted]
    assert paths == [
        "/api/v10/channels/77/messages",
        "/api/v10/channels/77/messages/900/threads",
        "/api/v10/channels/900/messages",
    ]
    assert posted[0][1]["allowed_mentions"]["users"] == []
    assert posted[2][1]["allowed_mentions"]["users"] == ["500"], (
        "the route's people, not the sales channel's"
    )


async def test_a_follow_up_posts_in_the_earlier_thread_finds_its_own_post_and_never_replaces_it() -> (
    None
):
    """A follow-up shares a thread with other posts: recovery finds its own by its text, and a
    thread that is gone goes to a person instead of a new thread."""
    accepted = datetime(2026, 12, 7, 12, tzinfo=UTC)
    history: list[dict[str, Any]] = [
        {
            "id": "901",
            "author": {"id": "1"},
            "type": 0,
            "content": "Dossier",
            "timestamp": (accepted - timedelta(days=3)).isoformat(),
        },
        {
            "id": "902",
            "author": {"id": "5"},
            "type": 0,
            "content": "A colleague's note",
            "timestamp": (accepted - timedelta(days=1)).isoformat(),
        },
    ]
    posted: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/users/@me"):
            return httpx.Response(200, json={"id": "1"})
        if path.endswith("/channels/gone"):
            return httpx.Response(404, json={"code": 10003})
        if request.method == "GET" and path.endswith("/channels/900"):
            return httpx.Response(200, json={"id": "900"})
        if request.method == "GET":
            return httpx.Response(200, json=history)
        posted.append(path)
        return httpx.Response(200, json={"id": "903"})

    post = {"thread": "900", "content": "Another mail", "_accepted_at": accepted.isoformat()}
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        effect = EffectRequest(step="follow_up:0", key="k" * 30, payload={**post})
        assert await ports.write(config(), effect) == "903"
        uncertain = EffectRequest(
            step="follow_up:0", key="k" * 30, payload={**post, "_uncertain": "True"}
        )
        assert await ports.recover(config(), uncertain) is None
        assert ports.replay_safe(uncertain), "not in the thread since it was stored: post it"
        history.append(
            {
                "id": "903",
                "author": {"id": "1"},
                "type": 0,
                "content": "Another mail",
                "timestamp": accepted.isoformat(),
            }
        )
        again = EffectRequest(
            step="follow_up:0", key="k" * 30, payload={**post, "_uncertain": "True"}
        )
        assert await ports.recover(config(), again) == "903"
        claimed = {**post, "_uncertain": "True", "_claimed": '["903"]'}
        theirs = EffectRequest(step="follow_up:0", key="k" * 30, payload=claimed)
        assert await ports.recover(config(), theirs) is None, "another mail's post is not its"
        # A later part is the post right after the part before, never one further on.
        part = {**post, "_uncertain": "True", "content": "Part two", "after": "903"}
        two = EffectRequest(step="follow_up:1", key="k" * 30, payload={**part})
        assert await ports.recover(config(), two) is None and ports.replay_safe(two)
        history.append(
            {
                "id": "904",
                "author": {"id": "1"},
                "type": 0,
                "content": "Another mail",
                "timestamp": accepted.isoformat(),
            }
        )
        history.append(
            {
                "id": "905",
                "author": {"id": "1"},
                "type": 0,
                "content": "Part two",
                "timestamp": accepted.isoformat(),
            }
        )
        with pytest.raises(ReviewRequired, match="uncertain_write"):
            await ports.recover(
                config(), EffectRequest(step="follow_up:1", key="k" * 30, payload={**part})
            )
        assert (
            await ports.recover(
                config(),
                EffectRequest(step="follow_up:1", key="k" * 30, payload={**part, "after": "904"}),
            )
            == "905"
        )
        with pytest.raises(ReviewRequired, match="earlier_thread_unreachable"):
            await ports.write(
                config(),
                EffectRequest(step="follow_up:0", key="j" * 30, payload={**post, "thread": "gone"}),
            )
    assert posted == ["/api/v10/channels/900/messages"]


# Gmail's answers below keep the fields of Gmail API v1's reference (users.getProfile,
# users.messages.list, users.messages.get in `raw` and `minimal` format, users.messages.modify),
# values made up: the shape is from the vendor's reference, not observed.
_MESSAGE = "18c2f0a1b2c3d4e5"
_MAILBOX_ANSWERS: dict[tuple[str, str], dict[str, Any]] = {
    ("GET", "profile"): {
        "emailAddress": "owner@example.test",
        "messagesTotal": 2,
        "threadsTotal": 2,
        "historyId": "1",
    },
    ("GET", "messages"): {
        "messages": [{"id": _MESSAGE, "threadId": _MESSAGE}],
        "resultSizeEstimate": 1,
    },
    ("GET", f"messages/{_MESSAGE}"): {
        "id": _MESSAGE,
        "threadId": _MESSAGE,
        "labelIds": ["INBOX", "UNREAD"],
        "historyId": "2",
        "internalDate": str(int(datetime.now(UTC).timestamp() * 1000)),
        "sizeEstimate": len(MAIL),
        "raw": base64.urlsafe_b64encode(MAIL.encode()).decode(),
    },
    ("POST", f"messages/{_MESSAGE}/modify"): {
        "id": _MESSAGE,
        "threadId": _MESSAGE,
        "labelIds": [],
    },
}
_GMAIL_BASE = "/gmail/v1/users/me/"


class MailboxReplay:
    """Gmail's recorded answers by request, and every request lead intake sent, in order."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, str, dict[str, str], Any]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.host == "oauth2.googleapis.com":
            fields = dict(httpx.QueryParams(request.content.decode()))
            self.sent.append((request.method, str(request.url), fields, None))
            return httpx.Response(200, json={"access_token": "refreshed", "expires_in": 3599})
        assert request.headers["authorization"] in ("Bearer synthetic", "Bearer refreshed")
        path = request.url.path.removeprefix(_GMAIL_BASE)
        body = json.loads(request.content) if request.content else None
        self.sent.append((request.method, path, dict(request.url.params), body))
        return httpx.Response(200, json=_MAILBOX_ANSWERS[(request.method, path)])


async def test_lead_intake_sends_gmail_only_its_own_requests() -> None:
    """Scan, read, check and archive: profile, a bounded listing, the one message, its labels
    and the removal of exactly `INBOX` and `UNREAD`, each request as written here."""
    replay = MailboxReplay()
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay.handle)) as client:
        ports = HttpIntakePorts(
            client,
            gmail_token="",
            hubspot_token="synthetic",
            discord_token="synthetic",
            gmail_refresh_credentials={
                "refresh_token": "synthetic-refresh",
                "client_id": "synthetic-client",
                "client_secret": "synthetic-secret",
            },
        )
        start, end = datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 2, tzinfo=UTC)
        assert await ports.scan(config(), start, end, "page-2") == ([_MESSAGE], None)
        source = LeadSource(
            kind=LeadSourceKind.GMAIL, mailbox="owner@example.test", message_id=_MESSAGE
        )
        assert (
            await ports.source(config(), source, None)
        ).sender_address == "ada@synthetic.example"
        archive = EffectRequest(step="archive", key="k", payload={"message": _MESSAGE})
        assert await ports.recover(config(), archive) is None
        assert await ports.write(config(), archive) == _MESSAGE
    assert replay.sent == [
        (
            "POST",
            "https://oauth2.googleapis.com/token",
            {
                "grant_type": "refresh_token",
                "refresh_token": "synthetic-refresh",
                "client_id": "synthetic-client",
                "client_secret": "synthetic-secret",
            },
            None,
        ),
        ("GET", "profile", {}, None),
        (
            "GET",
            "messages",
            {
                "q": "in:anywhere after:1796083199 before:1796169600",
                "includeSpamTrash": "true",
                "maxResults": "100",
                "pageToken": "page-2",
            },
            None,
        ),
        ("GET", "profile", {}, None),
        ("GET", f"messages/{_MESSAGE}", {"format": "raw"}, None),
        ("GET", "profile", {}, None),
        ("GET", f"messages/{_MESSAGE}", {"format": "minimal"}, None),
        ("GET", "profile", {}, None),
        ("POST", f"messages/{_MESSAGE}/modify", {}, {"removeLabelIds": ["INBOX", "UNREAD"]}),
    ]


@pytest.mark.parametrize(
    "message_id",
    ["../settings/filters", "a/b", "", "x" * 257, "m?format=full", "%2e%2e", "m 1"],
)
async def test_a_message_id_gmail_never_gave_reaches_no_request(message_id: str) -> None:
    replay = MailboxReplay()
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay.handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        archive = EffectRequest(step="archive", key="k", payload={"message": message_id})
        if message_id:  # an empty id is refused as the source is made
            source = LeadSource(
                kind=LeadSourceKind.GMAIL, mailbox="owner@example.test", message_id=message_id
            )
            with pytest.raises(ValueError, match="message_id_invalid"):
                await ports.source(config(), source, None)
        with pytest.raises(ValueError, match="message_id_invalid"):
            await ports.recover(config(), archive)
        with pytest.raises(ValueError, match="message_id_invalid"):
            await ports.write(config(), archive)
    assert replay.sent == []


async def test_the_ports_send_gmail_nothing_but_lead_intakes_own_requests() -> None:
    replay = MailboxReplay()
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay.handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        with pytest.raises(ValueError, match="provider_not_allowed"):
            await ports.request("gmail", "GET", "settings/filters")  # pyright: ignore[reportArgumentType]
    assert replay.sent == []


@pytest.mark.parametrize(
    ("method", "path", "params", "payload"),
    [
        ("GET", "settings/filters", {}, None),
        ("GET", "messages/m1/attachments/a1", {}, None),
        ("DELETE", f"messages/{_MESSAGE}", {}, None),
        ("POST", f"messages/{_MESSAGE}/trash", {}, None),
        ("POST", "messages/send", {}, {"raw": "x"}),
        ("POST", f"messages/{_MESSAGE}/modify", {}, {"addLabelIds": ["TRASH"]}),
        ("POST", f"messages/{_MESSAGE}/modify", {}, {"removeLabelIds": ["INBOX"]}),
        ("GET", f"messages/{_MESSAGE}", {"format": "full"}, None),
        ("GET", f"messages/{_MESSAGE}", {"format": "raw", "fields": "raw"}, None),
        ("GET", "messages", {"q": "from:anyone@example.test"}, None),
        (
            "GET",
            "messages",
            {"q": "in:anywhere after:1 before:2", "includeSpamTrash": "true", "maxResults": "500"},
            None,
        ),
        ("GET", "profile", {"fields": "emailAddress"}, None),
        ("GET", "../gmail/v1/users/someone@example.test/profile", {}, None),
    ],
)
async def test_the_mailbox_builds_no_gmail_request_but_lead_intakes_own(
    method: str, path: str, params: dict[str, str], payload: dict[str, Any] | None
) -> None:
    """The one way a request reaches Gmail with the credential (`_GmailRequest`) is refused for
    anything but the profile, a bounded listing, one message raw or minimal, and the removal
    of exactly `INBOX` and `UNREAD`: refused as it is built, so nothing is sent."""
    from daimon.core import lead_intake_ports

    make: Any = lead_intake_ports._GmailRequest  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(ValueError, match="gmail_request_not_allowed"):
        make(method, path, params, payload)


@pytest.mark.parametrize(
    "answer",
    [
        {"id": "another0message", "threadId": _MESSAGE, "labelIds": ["INBOX"]},
        {"id": _MESSAGE, "threadId": _MESSAGE, "labelIds": "INBOX"},
        {"id": _MESSAGE, "threadId": _MESSAGE, "labelIds": [7]},
    ],
    ids=["another-message", "labels-not-a-list", "label-not-a-name"],
)
async def test_a_labels_answer_that_is_not_the_message_s_records_nothing(
    answer: dict[str, Any],
) -> None:
    """Recovery never takes an answer for another message, or labels it cannot read, as the
    mail already archived: it goes to review, and nothing is marked read or archived."""
    replay = MailboxReplay()

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("format") == "minimal":
            replay.sent.append((request.method, "minimal", {}, None))
            return httpx.Response(200, json=answer)
        return replay.handle(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        archive = EffectRequest(step="archive", key="k", payload={"message": _MESSAGE})
        with pytest.raises(ReviewRequired, match="message_mismatch"):
            await ports.recover(config(), archive)
    assert [method for method, *_ in replay.sent] == ["GET", "GET"], "no change was asked"


async def test_a_scan_from_the_start_of_unix_time_lists_its_whole_window() -> None:
    """An intake set to read all history (from 1970-01-01) lists from `after:-1`: Gmail is
    asked for the window lead intake's own scan builds, never refused for its sign."""
    replay = MailboxReplay()
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay.handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        start, end = datetime(1970, 1, 1, tzinfo=UTC), datetime(1970, 1, 8, tzinfo=UTC)
        assert await ports.scan(config(), start, end, None) == ([_MESSAGE], None)
    assert replay.sent == [
        ("GET", "profile", {}, None),
        (
            "GET",
            "messages",
            {
                "q": "in:anywhere after:-1 before:604800",
                "includeSpamTrash": "true",
                "maxResults": "100",
            },
            None,
        ),
    ]


async def test_a_message_gmail_lists_no_labels_for_counts_as_archived() -> None:
    """Gmail omits `labelIds` for a message with no labels (API v1 reference): recovery
    takes it as read and archived already, and asks Gmail for no change."""
    replay = MailboxReplay()

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("format") == "minimal":
            replay.sent.append((request.method, "minimal", {}, None))
            return httpx.Response(200, json={"id": _MESSAGE, "threadId": _MESSAGE})
        return replay.handle(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        archive = EffectRequest(step="archive", key="k", payload={"message": _MESSAGE})
        assert await ports.recover(config(), archive) == _MESSAGE
    assert [path for _, path, *_ in replay.sent] == ["profile", "minimal"]
