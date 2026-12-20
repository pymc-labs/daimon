"""An exact address selects one unambiguous workspace from a signed login."""

from __future__ import annotations

import uuid
from dataclasses import replace

import pytest
from daimon.adapters.mcp.hub.claims import decode_personal_claims
from daimon.adapters.mcp.hub.identity import HubIdentity
from daimon.adapters.mcp.hub.personal import personal_resource, select_workspace
from daimon.core.config import Settings
from daimon.core.hub_identity import HubTenant
from hypothesis import given
from hypothesis import strategies as st

ROOT = "https://login.example.test/base"
D19 = ROOT + "/discord/mcp-identity/19/records"
DA = ROOT + "/discord/mcp-identity/19/archive"
D20 = ROOT + "/discord/mcp-identity/20/records"
S19 = ROOT + "/slack/mcp-identity/T19/records"
S20 = ROOT + "/slack/mcp-identity/T20/records"
DO = ROOT + "/discord/mcp"
SO = ROOT + "/slack/mcp"
METADATA = "https://login.example.test/.well-known/oauth-protected-resource"
TENANT = uuid.UUID("10000000-0000-4000-8000-000000000019")
ACCOUNT = uuid.UUID("20000000-0000-4000-8000-000000000071")
SELECTED = HubTenant(
    tenant_id=TENANT, account_id=ACCOUNT, workspace_id="19", workspace_name="Workspace 19"
)
UNRELATED = HubTenant(
    tenant_id=uuid.UUID("10000001-0000-4000-8000-000000000020"),
    account_id=uuid.UUID("20000001-0000-4000-8000-000000000071"),
    workspace_id="20",
    workspace_name="Workspace 20",
)
CLAIMS = {
    "platform": "discord",
    "platform_user_id": "71",
    "tenants": [
        {
            "tenant_id": "10000000-0000-4000-8000-000000000019",
            "account_id": "20000000-0000-4000-8000-000000000071",
            "workspace_id": "19",
            "workspace_name": "Workspace 19",
        }
    ],
}


@given(
    right_platform=st.booleans(),
    shape=st.sampled_from(
        ["valid", "missing", "duplicate", "other-account", "tenant-conflict", "account-conflict"]
    ),
    unrelated=st.booleans(),
    reverse=st.booleans(),
)
def test_personal_resource_refuses_another_platform_or_ambiguous_workspace(
    right_platform, shape, unrelated, reverse
):
    entries = {
        "valid": [SELECTED],
        "missing": [],
        "duplicate": [SELECTED, SELECTED],
        "other-account": [SELECTED, replace(SELECTED, account_id=UNRELATED.account_id)],
        "tenant-conflict": [SELECTED, replace(UNRELATED, tenant_id=TENANT)],
        "account-conflict": [SELECTED, replace(UNRELATED, account_id=ACCOUNT)],
    }[shape]
    if unrelated:
        entries.append(UNRELATED)
    if reverse:
        entries.reverse()
    identity = HubIdentity(
        platform="discord" if right_platform else "slack",
        platform_user_id="71",
        tenants=tuple(entries),
    )
    resource = personal_resource(ROOT, "discord", "19", "records")
    expected = SELECTED if right_platform and shape == "valid" else None
    assert select_workspace(identity, resource) == expected, (
        "only an unambiguous identity can select the address"
    )


def test_personal_oauth_and_registration_use_the_same_resource():
    from daimon.core.door_registration import personal_registrations

    hub_root = "https://login.example.test/base/personal"
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "mcp": {"public_url": "https://app.example.test/base/mcp"},
            "hub": {
                "public_url": hub_root,
                "discord_client_id": "example",
                "discord_client_secret": "synthetic",
            },
            "mcp_identity": {
                "servers": [
                    {
                        "name": "records",
                        "audience": "records",
                        "issuer": "example",
                        "url": "https://records.example.test/mcp",
                        "workspaces": ["discord:19"],
                        "agents": ["example-agent"],
                        "channel_scoped": False,
                        "door": {"personal_claims": True, "tools": [["summary", "read"]]},
                    }
                ]
            },
        }
    )
    (registration,) = personal_registrations(settings)
    resource = personal_resource(hub_root, "discord", "19", "records")
    assert resource == personal_resource(hub_root + "/", "discord", "19", "records")
    assert resource.url == registration.hub_url
    assert (
        resource.url == "https://login.example.test/base/personal/discord/mcp-identity/19/records"
    )
    assert resource.metadata_url == (
        "https://login.example.test/.well-known/oauth-protected-resource"
        "/base/personal/discord/mcp-identity/19/records"
    )
    assert resource.mcp_path == "/mcp-identity/19/records"
    assert (
        personal_resource(ROOT, "discord", "019", "records").url
        == "https://login.example.test/base/discord/mcp-identity/019/records"
    )
    assert (
        personal_resource(ROOT, "slack", "T19", "records").url
        == "https://login.example.test/base/slack/mcp-identity/T19/records"
    )


@pytest.mark.parametrize("segment", ["", "/", "\\", "%2F", "..", " ", "name\n"])
def test_personal_address_rejects_unsafe_segments(segment):
    for parts in ((segment, "records"), ("19", segment)):
        with pytest.raises(ValueError, match="^invalid personal resource$"):
            personal_resource(ROOT, "discord", *parts)


@pytest.mark.parametrize(
    "root",
    [
        "http://login.example.test/base",
        "https:///base",
        "https://login.example.test:65536/base",
        "https://user@login.example.test/base",
        ROOT + "?query",
        ROOT + "#",
        ROOT + "//inside",
        ROOT + "/../inside",
        ROOT + "/%20",
        ROOT + "/with space",
    ],
)
def test_personal_address_rejects_unsafe_roots(root):
    with pytest.raises(ValueError, match="^invalid personal resource$"):
        personal_resource(root, "discord", "19", "records")


@pytest.mark.parametrize("server", ["Records", "a" * 64])
def test_personal_address_rejects_invalid_server_names(server):
    with pytest.raises(ValueError, match="^invalid personal resource$"):
        personal_resource(ROOT, "discord", "19", server)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("platform", []),
        ("platform", {}),
        ("platform", False),
        ("platform_user_id", ""),
        ("platform_user_id", " 71"),
        ("platform_user_id", None),
        ("platform_user_id", 71),
        ("platform_user_id", False),
        ("platform_user_id", "71\x7f"),
        ("tenants", []),
        ("tenants", [CLAIMS["tenants"][0]] * 2),
        ("extra", "ignored?"),
    ],
)
def test_personal_claims_reject_malformed_identity(field, value):
    assert decode_personal_claims({"upstream_claims": {**CLAIMS, field: value}}) is None


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("tenant_id", "10000000000040008000000000000019"),
        ("account_id", 71),
        ("workspace_id", "../19"),
        ("workspace_name", ""),
        ("workspace_name", " "),
        ("workspace_name", "a\x7f"),
        ("extra", "ignored?"),
    ],
)
def test_personal_claims_reject_malformed_workspace(field, value):
    tenant = {**CLAIMS["tenants"][0], field: value}
    assert decode_personal_claims({"upstream_claims": {**CLAIMS, "tenants": [tenant]}}) is None


def test_personal_claims_ignore_unrelated_outer_values():
    assert decode_personal_claims({}) is None
    assert decode_personal_claims({"upstream_claims": CLAIMS, "extra": []}) == HubIdentity(
        platform="discord",
        platform_user_id="71",
        tenants=(SELECTED,),
    )
