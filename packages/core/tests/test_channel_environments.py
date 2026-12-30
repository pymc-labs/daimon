"""Channel environments: the shared write and the sentences every surface says."""

from __future__ import annotations

import uuid
from functools import partial

import httpx
import pytest
from anthropic.types.beta import BetaCloudConfig, BetaLimitedNetwork
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.agent_record_ports import DAIMON_ID_PREFIXES
from daimon.core.answering_map import AnsweringMap, ChannelEnvironment
from daimon.core.authz import Subject
from daimon.core.channel_environments import (
    ENVIRONMENT_OPTION_INHERIT,
    LIMITED_NETWORK_UNCHECKED_WARNING,
    LIMITED_OPEN_NETWORK_WARNING,
    archive_sealed_refusal,
    build_archive_environment_note,
    build_clear_environment_note,
    build_environment_resolution_note,
    build_set_environment_note,
    environment_choices,
    environment_option_value,
    has_open_network,
    has_unrestricted_network,
    hidden_environment_names,
    limited_readers_network_warning,
    list_environment_names,
    parse_environment_option,
    plan_environment_picker,
    sandbox_reaches,
    save_scope_environment,
)
from daimon.core.defaults.metadata import MA_METADATA_KEY_TENANT
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import create_owned_environment
from daimon.core.permissions import SEALED_REFUSAL
from daimon.core.platform_names import ChannelSighting
from daimon.core.rule_views import RuleViewer
from daimon.core.scope import (
    ChannelConfigRow,
    ChannelScopeRef,
    DeploymentDefault,
    ScopeContext,
    TenantConfigRow,
    TenantScopeRef,
)
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.channel_changes import list_changes
from daimon.core.stores.platform_names import upsert_channel_names
from daimon.core.stores.scoped_config_read import get_scope, resolve
from daimon.core.stores.scoped_config_write import set_fields
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_environment
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.resources import EnvironmentSpec
from mux.profiles import LOOP, MANAGED_AGENTS, PERSISTENT_WORKSPACE, Profile
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import EMPTY_CLOUD_CONFIG
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_save_scope_environment = partial(save_scope_environment, platform="discord", surface="panel")


async def test_save_scope_environment_sets_replaces_and_clears_a_channel(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    actor = await make_account(db_session, tenant=tenant)
    scope = ChannelScopeRef(tenant_id=tenant.id, channel_id="c1")

    first = await _save_scope_environment(
        db_session,
        tenant_id=tenant.id,
        channel_id="c1",
        environment_name="science",
        actor_account_id=actor.id,
    )
    second = await _save_scope_environment(
        db_session,
        tenant_id=tenant.id,
        channel_id="c1",
        environment_name="gpu",
        actor_account_id=actor.id,
    )
    resolved = await resolve(
        db_session,
        context=ScopeContext(tenant_id=tenant.id, channel_id="c1"),
        default=DeploymentDefault(agent_name="daimon", environment_name="default"),
    )

    assert first is None, "a channel with no row had no environment before"
    assert second == "science", "the replaced environment is reported"
    assert (resolved.environment_name, resolved.environment_name_tier) == ("gpu", "channel"), (
        "a turn in the channel must now resolve the channel's own environment"
    )
    assert resolved.agent_name == "daimon", "an environment-only row leaves the agent alone"

    cleared = await _save_scope_environment(
        db_session,
        tenant_id=tenant.id,
        channel_id="c1",
        environment_name=None,
        actor_account_id=actor.id,
    )
    assert cleared == "gpu", "clearing reports what it removed"
    assert await get_scope(db_session, scope=scope) is None, (
        "a row left with no setting is removed, so the channel is back to no row at all"
    )
    records = await list_changes(db_session, tenant_id=tenant.id, channel_id="c1")
    assert [(r.before, r.after, r.surface) for r in records] == [
        ("gpu", None, "panel"),
        ("science", "gpu", "panel"),
        (None, "science", "panel"),
    ], "every panel write is recorded, newest first"


async def test_clearing_a_channel_environment_keeps_its_agent(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    scope = ChannelScopeRef(tenant_id=tenant.id, channel_id="c1")
    await set_fields(
        db_session, scope=scope, tenant_id=tenant.id, agent_name="alpha", environment_name="gpu"
    )

    await _save_scope_environment(
        db_session,
        tenant_id=tenant.id,
        channel_id="c1",
        environment_name=None,
        actor_account_id=None,
    )
    row = await get_scope(db_session, scope=scope)

    assert row is not None and row.agent_name == "alpha", "the channel's agent must survive"
    assert row.environment_name is None, "only the environment is cleared"


async def test_save_scope_environment_without_a_channel_writes_the_tenant_default(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)

    previous = await _save_scope_environment(
        db_session,
        tenant_id=tenant.id,
        channel_id=None,
        environment_name="shared",
        actor_account_id=None,
    )
    noop = await _save_scope_environment(
        db_session,
        tenant_id=tenant.id,
        channel_id="c9",
        environment_name=None,
        actor_account_id=None,
    )
    row = await get_scope(db_session, scope=TenantScopeRef(tenant_id=tenant.id))

    assert previous is None, "the tenant had no environment of its own"
    assert noop is None, "clearing a channel with nothing set is a no-op"
    assert row is not None and row.environment_name == "shared", "the tenant row names it"


def test_archive_note_counts_the_cleared_picks() -> None:
    assert "No channel or workspace picked it" in build_archive_environment_note(
        environment_name="gpu", cleared=0
    ), "an unpicked environment says nothing else changed"
    assert "cleared 1 pick of it" in build_archive_environment_note(
        environment_name="gpu", cleared=1
    ), "one pick is singular"
    assert "cleared 3 picks of it" in build_archive_environment_note(
        environment_name="gpu", cleared=3
    ), "the note says how many picks were cleared"


def test_environment_notes_name_the_scope_and_the_tier() -> None:
    assert "#ops now runs in the gpu environment" in build_set_environment_note(
        environment_name="gpu", channel="c1", channel_name="ops"
    ), "a set names the channel and the environment"
    assert "This channel now runs" in build_set_environment_note(
        environment_name="gpu", channel="c1"
    ), "a bare id is never shown"
    assert "Channel <#c1> now runs" in build_set_environment_note(
        environment_name="gpu", channel="<#c1>"
    ), "a platform mention stands for the name"
    assert "workspace default" in build_set_environment_note(
        environment_name="gpu", channel=None
    ), "no channel is the workspace default"
    assert "nothing changed" in build_clear_environment_note(channel="c1", cleared=False), (
        "a clear with nothing set says so"
    )
    assert "falls back" in build_clear_environment_note(channel="c1", cleared=True), (
        "a clear says where the channel goes"
    )
    assert "workspace default" in build_environment_resolution_note(
        environment_name="shared", tier="tenant", channel_id="c1"
    ), "the note must say which tier chose the environment"
    assert "cannot start" in build_environment_resolution_note(
        environment_name=None, tier=None, channel_id="c1"
    ), "an unresolved environment must say a mention there fails"


def test_environment_choices_keeps_the_current_pick_when_the_list_is_cut() -> None:
    names = ["a", "b", "c", "d"]

    assert environment_choices(names, current="d", limit=3) == ("a", "b", "d"), (
        "the channel's own environment must stay selectable"
    )
    assert environment_choices(names, current="b", limit=3) == ("a", "b", "c"), (
        "a current pick already listed changes nothing"
    )
    assert environment_choices(names, current="gone", limit=3) == ("a", "b", "c"), (
        "a name no longer in the tenant is not invented"
    )


def test_environment_options_round_trip_and_refuse_anything_else() -> None:
    assert parse_environment_option(environment_option_value("gpu")) == "gpu", "round trip"
    assert parse_environment_option(ENVIRONMENT_OPTION_INHERIT) is None, "inherit clears"
    for forged in ("gpu", "env:", ""):
        with pytest.raises(ValueError, match="not an environment option"):
            parse_environment_option(forged)


def test_the_picker_names_the_channels_own_pick_and_what_it_inherits() -> None:
    answering_map = AnsweringMap(
        channel_environments=(ChannelEnvironment(channel_id="c1", environment_name="gpu"),),
        tenant_environment="shared",
        deployment_environment="default",
    )

    own = plan_environment_picker(
        answering_map, channel_id="c1", names=["a", "gpu"], limit=1, max_value_length=100
    )
    other = plan_environment_picker(
        answering_map, channel_id="c2", names=["a", "x" * 97], limit=5, max_value_length=100
    )

    assert own is not None and (own.own, own.inherited, own.names) == ("gpu", "shared", ("gpu",)), (
        "the channel's own pick survives a cut list"
    )
    assert other is not None and (other.own, other.names) == (None, ("a",)), (
        "a channel on the default has no pick of its own; a name too long to fit is left out"
    )
    assert (
        plan_environment_picker(
            AnsweringMap(), channel_id="c2", names=[], limit=5, max_value_length=100
        )
        is None
    ), "nothing to pick and nothing to clear offers no picker"


async def test_list_environment_names_reads_only_this_tenants_resolver_names(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = uuid.uuid4()
    router = MARouter()
    router.add_environment_list(
        ma_environment(id="env_1", name="Science", tenant_id=tenant_id),
        ma_environment(id="env_2", name="default", tenant_id=tenant_id),
        ma_environment(id="env_3", name="default", tenant_id=tenant_id),
        ma_environment(id="env_4", name="other", tenant_id=uuid.uuid4()),
        ma_environment(
            id="env_5", name="untagged", metadata={MA_METADATA_KEY_TENANT: str(tenant_id)}
        ),
    )

    names = await list_environment_names(
        build_fake_anthropic(router.dispatch), tenant_id=tenant_id, records=db_session_factory
    )

    assert names == ["default", "Science"], (
        "deduplicated, case-insensitive order, this tenant only, and never a name a save "
        "could not find"
    )


def _limited(
    *hosts: str, package_managers: bool = False, mcp_servers: bool = False
) -> BetaCloudConfig:
    return BetaCloudConfig(
        type="cloud",
        networking=BetaLimitedNetwork(
            type="limited",
            allowed_hosts=list(hosts),
            allow_mcp_servers=mcp_servers,
            allow_package_managers=package_managers,
        ),
        packages=EMPTY_CLOUD_CONFIG.packages,
    )


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        (EMPTY_CLOUD_CONFIG, True),
        (_limited(), False),
        (_limited(package_managers=True, mcp_servers=True), False),
        (_limited("example.com"), True),
    ],
    ids=["unrestricted", "limited", "package-managers-and-mcp", "allowed-host"],
)
def test_has_open_network_counts_any_allowed_host_as_open(
    config: BetaCloudConfig, expected: bool
) -> None:
    """Package managers and MCP servers keep a limited network closed; an allowed host doesn't."""
    assert has_open_network(ma_environment(config=config)) is expected, (
        "an allowed host is somewhere a sealed channel's content could go"
    )


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        (EMPTY_CLOUD_CONFIG, True),
        (_limited(), False),
        (_limited("example.com"), False),
    ],
    ids=["unrestricted", "limited", "allowed-host"],
)
def test_has_unrestricted_network_refuses_any_limited_environment(
    config: BetaCloudConfig, expected: bool
) -> None:
    """A sealed self-hosted reply runs on its host's whole network, which an allowed-host
    list never confirmed."""
    assert has_unrestricted_network(ma_environment(config=config)) is expected


@pytest.mark.parametrize(
    ("config", "profile", "expected"),
    [
        (EMPTY_CLOUD_CONFIG, MANAGED_AGENTS, True),
        (_limited("daimon.example"), MANAGED_AGENTS, True),
        (_limited("*.example"), MANAGED_AGENTS, True),
        (_limited("other.example"), MANAGED_AGENTS, False),
        (_limited(mcp_servers=True), MANAGED_AGENTS, True),
        (_limited(), MANAGED_AGENTS, False),
        (EMPTY_CLOUD_CONFIG, PERSISTENT_WORKSPACE, True),
        (_limited("daimon.example"), PERSISTENT_WORKSPACE, True),
        (_limited("other.example"), PERSISTENT_WORKSPACE, False),
        (_limited(), LOOP, True),
    ],
    ids=[
        "claude-open",
        "claude-allowed-host",
        "claude-wildcard",
        "claude-another-host",
        "claude-its-own-server",
        "claude-its-server-not-allowed",
        "openai-open",
        "openai-allowed-host",
        "openai-another-host",
        "self-hosted-has-its-hosts",
    ],
)
def test_a_sandbox_reaches_what_its_environment_and_its_servers_allow(
    config: BetaCloudConfig, profile: Profile, expected: bool
) -> None:
    reaches = sandbox_reaches(
        ma_environment(config=config),
        "https://daimon.example/helper-folder",
        tenant_id=uuid.uuid4(),
        profile=profile.profile_id,
        servers=["https://daimon.example/mcp"],
    )
    assert reaches is expected, "the environment decides, with the agent's servers on Claude"


async def test_sealed_network_warning_flags_only_a_channels_own_open_pick(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A channel's own open pick may predate its seal; a default is a server admin's own call."""
    tenant = await make_tenant(db_session)
    router = MARouter()
    router.add_environment_list(
        ma_environment(id="env_open", name="open", tenant_id=tenant.id),
        ma_environment(id="env_closed", name="closed", tenant_id=tenant.id, config=_limited()),
    )
    client = build_fake_anthropic(router.dispatch)
    default = DeploymentDefault(environment_name="open")

    async def warning(channel_id: str) -> str | None:
        return await limited_readers_network_warning(
            db_session,
            client,
            tenant_id=tenant.id,
            channel_id=channel_id,
            default=default,
            records=db_session_factory,
        )

    for channel_id, name in (("c_open", "open"), ("c_closed", "closed")):
        await set_fields(
            db_session,
            scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=channel_id),
            tenant_id=tenant.id,
            environment_name=name,
        )
    assert await warning("c_open") == LIMITED_OPEN_NETWORK_WARNING, "its own open pick warns"
    assert await warning("c_closed") is None, "a limited network needs no confirmation"
    assert await warning("c_inherits") is None, "the open default is a server admin's pick"


async def test_sealed_network_warning_counts_a_record_that_shares_the_pick(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """`daimon selfhosted init` names a record after an Anthropic environment: a channel's pick
    serves both kinds of agent, so a closed Anthropic one with a newer twin still warns."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="c_pick"),
        tenant_id=tenant.id,
        environment_name="closed",
    )
    await db_session.commit()
    await create_owned_environment(
        None,
        EnvironmentSpec(
            name="closed",
            execution="self_hosted",
            native_config=ExtensionConfig(
                namespace="selfhosted.environment",
                version=1,
                value={
                    "harness_url": "https://harness.example",
                    "auth_mode": "bearer_env",
                    "auth_ref": "HARNESS_TOKEN",
                },
            ),
        ),
        scope=resource_scope(tenant_id=str(tenant.id), account_id=str(account.id)),
        records=db_session_factory,
    )
    router = MARouter()
    router.add_environment_list(
        ma_environment(
            id="env_closed",
            name="closed",
            tenant_id=tenant.id,
            config=_limited(),
            created_at="2099-01-01T00:00:00Z",
        )
    )

    warning = await limited_readers_network_warning(
        db_session,
        build_fake_anthropic(router.dispatch),
        tenant_id=tenant.id,
        channel_id="c_pick",
        default=DeploymentDefault(environment_name="closed"),
        records=db_session_factory,
    )

    assert warning == LIMITED_OPEN_NETWORK_WARNING, "the self-hosted twin's network is open"


async def test_sealed_network_warning_survives_a_failed_lookup(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The seal is saved before the warning, so a lookup error says so instead of failing."""
    tenant = await make_tenant(db_session)
    router = MARouter()
    router.add(
        "GET",
        r"/v1/environments",
        lambda _r, _m: httpx.Response(400, json={"type": "error", "error": {"type": "x"}}),
    )
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="c_open"),
        tenant_id=tenant.id,
        environment_name="open",
    )

    warning = await limited_readers_network_warning(
        db_session,
        build_fake_anthropic(router.dispatch),
        tenant_id=tenant.id,
        channel_id="c_open",
        default=DeploymentDefault(environment_name="open"),
        records=db_session_factory,
    )

    assert warning == LIMITED_NETWORK_UNCHECKED_WARNING, "an unchecked pick still warns"


def test_only_names_isolated_channels_across_the_line_pick_are_hidden() -> None:
    """A name could name an isolated channel's client; one any other place uses is shared."""
    tenant_id = uuid.uuid4()
    policy = TenantAccessPolicy(
        sealed_channel_ids=("c_acme", "c_beta"), isolated_channel_ids=("c_acme", "c_beta")
    )
    channels = [
        ChannelConfigRow(tenant_id=tenant_id, channel_id=channel_id, environment_name=name)
        for channel_id, name in (
            ("c_acme", "acme"),
            ("c_beta", "beta"),
            ("c_beta", "shared-pick"),
            ("c_open", "shared-pick"),
            ("c_beta", "workspace"),
            ("c_acme", "deployment"),
            ("c_open", "open"),
        )
    ]
    tenant = TenantConfigRow(tenant_id=tenant_id, environment_name="workspace")
    default = DeploymentDefault(environment_name="deployment")

    def hidden(inside: str | None) -> frozenset[str]:
        viewer = RuleViewer(policy, inside)
        return hidden_environment_names(viewer, tenant=tenant, channels=channels, default=default)

    assert hidden(None) == {"acme", "beta"}, "outside, both isolated channels' own names hide"
    assert hidden("c_acme") == {"beta"}, "inside one, only the other's own name hides"


async def test_daimon_owned_environments_are_listed_and_pickable_without_anthropic(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    created = await create_owned_environment(
        None,
        EnvironmentSpec(
            name="Science",
            execution="self_hosted",
            native_config=ExtensionConfig(
                namespace="selfhosted.environment",
                version=1,
                value={
                    "harness_url": "https://harness.example",
                    "auth_mode": "bearer_env",
                    "auth_ref": "HARNESS_TOKEN",
                },
            ),
        ),
        scope=resource_scope(tenant_id=str(tenant.id), account_id=str(account.id)),
        records=db_session_factory,
    )
    assert created.id.startswith(DAIMON_ID_PREFIXES), (
        "a Daimon-owned record, never a Managed Agents id"
    )

    names = await list_environment_names(None, tenant_id=tenant.id, records=db_session_factory)

    assert names == ["Science"], "a keyless install still lists its own environments"
    other = await list_environment_names(None, tenant_id=uuid.uuid4(), records=db_session_factory)
    assert other == [], "another tenant sees none of them"


async def _archive_world(session: AsyncSession, *, picked_by: tuple[str, ...]) -> uuid.UUID:
    """Environment "e" picked by `picked_by`; "c_seal" is a private channel named "vault"."""
    tenant = await make_tenant(session, platform="discord")
    for channel_id in picked_by:
        await set_fields(
            session,
            scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=channel_id),
            tenant_id=tenant.id,
            environment_name="e",
        )
    await set_access_policy(
        session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            channel_rules={"c_seal": ChannelRule(readers="own", writers="own")}
        ),
    )
    await upsert_channel_names(
        session, tenant_id=tenant.id, platform="discord", names={"c_seal": ChannelSighting("vault")}
    )
    return tenant.id


async def test_archiving_an_environment_a_private_channel_picks_is_refused_outside_it(
    db_session: AsyncSession,
) -> None:
    tenant_id = await _archive_world(db_session, picked_by=("c_seal", "c_open"))
    for subject in (
        Subject(is_admin=True),
        Subject(is_admin=True, origin_channel_ids=frozenset({"c_open"})),
    ):
        refusal = await archive_sealed_refusal(
            db_session, tenant_id=tenant_id, environment_name="e", subject=subject
        )
        assert refusal is not None and refusal.startswith(SEALED_REFUSAL)
        assert "#vault" in refusal, "it names the channel to change first"


async def test_archiving_an_environment_a_private_channel_picks_is_allowed_inside_it(
    db_session: AsyncSession,
) -> None:
    tenant_id = await _archive_world(db_session, picked_by=("c_seal", "c_open"))
    for subject in (
        Subject(is_admin=True, origin_channel_ids=frozenset({"c_seal"})),
        Subject(is_admin=True, operator=True),
    ):
        assert (
            await archive_sealed_refusal(
                db_session, tenant_id=tenant_id, environment_name="e", subject=subject
            )
            is None
        )


async def test_archiving_an_environment_only_open_channels_pick_is_allowed_from_anywhere(
    db_session: AsyncSession,
) -> None:
    tenant_id = await _archive_world(db_session, picked_by=("c_open",))
    assert (
        await archive_sealed_refusal(
            db_session, tenant_id=tenant_id, environment_name="e", subject=Subject(is_admin=True)
        )
        is None
    )
