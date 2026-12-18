"""Pin reviewed identity source spellings by file and named scope."""

from __future__ import annotations

from collections import Counter

import pytest

from parity.identity_source_inventory import occurrences, production_inventory

# fmt: off
_EXPECTED_SIGNING = Counter({
    ('packages/adapters/cli/daimon/adapters/cli/commands/mcp.py', '', 'load_signing_key'): 1,
    ('packages/adapters/cli/daimon/adapters/cli/commands/mcp.py', 'mcp_identity_public_key_command', 'load_signing_key'): 1,
    ('packages/adapters/cli/daimon/adapters/cli/commands/mcp.py', 'mcp_identity_public_key_command', 'signing_key'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/identity_relay.py', '', 'IdentitySigner'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/identity_relay.py', 'build_identity_relay_route', 'IdentitySigner'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/identity_relay.py', 'build_identity_relay_route.handler', 'token'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/runtime.py', '', 'IdentitySigner'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/runtime.py', 'McpRuntime', 'IdentitySigner'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/runtime.py', 'McpRuntime', 'identity_signer'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/runtime.py', 'McpRuntime.__post_init__', 'identity_signer'): 2,
    ('packages/adapters/mcp/daimon/adapters/mcp/server.py', '', 'identity_signer'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/server.py', '_validate_settings', 'signing_key'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/server.py', 'create_mcp_app', 'identity_signer'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/tools/server_skills.py', '_exchange', 'identity_signer'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/tools/skill_uploads.py', '_load_mcp_skill', 'identity_signer'): 1,
    ('packages/adapters/mcp/daimon/adapters/mcp/tools/skill_uploads.py', '_load_mcp_skill.relay_token', 'token'): 1,
    ('packages/adapters/teams/daimon/adapters/teams/workflow_asks.py', '_files.ingest', 'token'): 1,
    ('packages/adapters/web/daimon/adapters/web/nodes/data_server.py', 'DataServerNode.from_settings', 'signing_key'): 1,
    ('packages/adapters/web/daimon/adapters/web/nodes/exchange.py', 'node_exchange_of', 'identity_signer'): 1,
    ('packages/adapters/web/daimon/adapters/web/nodes/exchange.py', 'node_token', 'identity_signer'): 1,
    ('packages/adapters/web/daimon/adapters/web/runtime.py', '', 'IdentitySigner'): 1,
    ('packages/adapters/web/daimon/adapters/web/runtime.py', '', 'identity_signer'): 1,
    ('packages/adapters/web/daimon/adapters/web/runtime.py', 'WebRuntime', 'IdentitySigner'): 1,
    ('packages/adapters/web/daimon/adapters/web/runtime.py', 'WebRuntime', 'identity_signer'): 1,
    ('packages/adapters/web/daimon/adapters/web/runtime.py', 'WebRuntime.__post_init__', 'identity_signer'): 2,
    ('packages/adapters/web/daimon/adapters/web/runtime.py', 'build_runtime', 'identity_signer'): 1,
    ('packages/adapters/web/daimon/adapters/web/server_skills.py', 'server_skills_router._answered', 'identity_signer'): 1,
    ('packages/core/daimon/core/compute_tasks.py', '_text', 'encode'): 1,
    ('packages/core/daimon/core/config.py', 'McpIdentitySettings._readable_key', 'load_signing_key'): 2,
    ('packages/core/daimon/core/config.py', 'McpIdentitySettings._readable_key', 'signing_key'): 1,
    ('packages/core/daimon/core/evals/service.py', 'EvalService._trusted_keys', 'signing_key'): 1,
    ('packages/core/daimon/core/evals/service.py', 'EvalService.export_bundle', 'signing_key'): 1,
    ('packages/core/daimon/core/github_app_auth.py', 'build_app_jwt', 'encode'): 1,
    ('packages/core/daimon/core/host_calls.py', '_run_one', 'encode'): 1,
    ('packages/core/daimon/core/mcp_auth.py', '_mint_account_mcp_token', 'encode'): 1,
    ('packages/core/daimon/core/mcp_auth.py', 'bind_execution_session', 'encode'): 1,
    ('packages/core/daimon/core/mcp_auth.py', 'mint_agent_mcp_token', 'encode'): 1,
    ('packages/core/daimon/core/mcp_auth.py', 'mint_jwt', 'encode'): 1,
    ('packages/core/daimon/core/mcp_auth.py', 'mint_operator_mcp_token', 'encode'): 1,
    ('packages/core/daimon/core/mcp_auth.py', 'resolve_agent_mcp_credential', 'encode'): 1,
    ('packages/core/daimon/core/mcp_identity.py', 'IdentitySigner.__init__', '_key'): 1,
    ('packages/core/daimon/core/mcp_identity.py', 'IdentitySigner._encode', '_key'): 1,
    ('packages/core/daimon/core/mcp_identity.py', 'IdentitySigner._encode', 'encode'): 1,
    ('packages/core/daimon/core/mcp_identity.py', 'IdentitySigner.subject_token', '_encode'): 1,
    ('packages/core/daimon/core/mcp_identity.py', 'IdentitySigner.token', '_encode'): 1,
    ('packages/core/daimon/core/mcp_identity.py', 'identity_signer', 'IdentitySigner'): 2,
    ('packages/core/daimon/core/mcp_identity.py', 'identity_signer', 'load_signing_key'): 1,
    ('packages/core/daimon/core/mcp_identity.py', 'identity_signer', 'signing_key'): 1,
    ('packages/core/daimon/core/media/filenames.py', 'attachment_disposition', 'encode'): 1,
    ('packages/core/daimon/core/node_exchange.py', '', 'IdentitySigner'): 1,
    ('packages/core/daimon/core/node_exchange.py', 'NodeExchange', 'IdentitySigner'): 1,
    ('packages/core/daimon/core/node_exchange.py', 'NodeExchange', 'identity_signer'): 1,
    ('packages/core/daimon/core/node_exchange.py', 'node_token', 'identity_signer'): 1,
    ('packages/core/daimon/core/node_exchange.py', 'node_token', 'subject_token'): 1,
    ('packages/core/daimon/core/self_knowledge.py', 'anchor_slug', 'encode'): 1,
    ('packages/core/daimon/core/server_skills/node.py', 'skills_node_of', 'signing_key'): 1,
    ('packages/core/daimon/core/stores/gemini_runtime_state.py', 'PostgresPayloadDatabase.__init__', '_key'): 1,
    ('packages/core/daimon/core/stores/gemini_runtime_state.py', 'PostgresPayloadDatabase._locked', '_key'): 2,
    ('packages/core/daimon/core/stores/gemini_runtime_state.py', 'PostgresPayloadDatabase._locked.acquire', '_key'): 5,
    ('packages/core/daimon/core/stores/gemini_runtime_state.py', 'PostgresPayloadDatabase._require_account', '_key'): 2,
    ('packages/core/daimon/core/stores/gemini_runtime_state.py', 'PostgresPayloadDatabase.read', '_key'): 1,
    ('packages/core/daimon/core/stores/gemini_runtime_state.py', 'PostgresPayloadDatabase.read.attempt', '_key'): 4,
    ('packages/core/daimon/core/stores/neutral_catalog.py', 'PostgresNeutralCatalog._authorize', '_key'): 1,
    ('packages/core/daimon/core/stores/neutral_catalog.py', 'PostgresNeutralCatalog._lock', '_key'): 1,
    ('packages/core/daimon/core/stores/neutral_catalog.py', 'PostgresNeutralCatalog._where', '_key'): 1,
    ('packages/core/daimon/core/stores/neutral_catalog.py', 'PostgresNeutralCatalog.get_agent', '_key'): 1,
    ('packages/core/daimon/core/stores/neutral_catalog.py', 'PostgresNeutralCatalog.get_agent_skill', '_key'): 1,
    ('packages/core/daimon/core/stores/neutral_catalog.py', 'PostgresNeutralCatalog.get_channel_skill', '_key'): 1,
    ('packages/core/daimon/core/stores/neutral_catalog.py', 'PostgresNeutralCatalog.get_skill', '_key'): 1,
    ('packages/core/daimon/core/stores/neutral_catalog.py', 'PostgresNeutralCatalog.list_agents', '_key'): 1,
    ('packages/core/daimon/core/stores/neutral_catalog.py', 'PostgresNeutralCatalog.list_skills', '_key'): 1,
    ('packages/core/daimon/core/stores/neutral_catalog.py', 'PostgresNeutralCatalog.put_agent', '_key'): 1,
    ('packages/core/daimon/core/stores/neutral_catalog.py', 'PostgresNeutralCatalog.put_skill', '_key'): 1,
    ('packages/core/daimon/core/teams_graph.py', 'GraphClient.send', 'token'): 1,
    ('packages/core/daimon/core/token_exchange.py', 'exchange_subject_token', 'subject_token'): 1,
    ('packages/core/daimon/core/turn/daily_model_cap.py', 'CappedFlashAccounting.__init__', '_key'): 1,
    ('packages/core/daimon/core/turn/daily_model_cap.py', 'CappedFlashAccounting.after_attempt', '_key'): 2,
    ('packages/core/daimon/core/turn/daily_model_cap.py', 'CappedFlashAccounting.before_attempt', '_key'): 2,
    ('packages/core/daimon/core/turn/provider_gate.py', 'CooldownTransport.__init__', '_key'): 1,
    ('packages/core/daimon/core/turn/provider_gate.py', 'CooldownTransport._noting', '_key'): 1,
    ('packages/mux/mux/drivers/openai/agents.py', 'agent_body', 'encode'): 1,
    ('packages/testing/daimon/testing/legacy_mcp_tokens.py', 'mint_internal_mcp_token', 'encode'): 1,
})
# fmt: on


# fmt: off
_EXPECTED_READERS = Counter({
    ('packages/adapters/cli/daimon/adapters/cli/commands/cutover/names.py', '', 'servers'): 1,
    ('packages/adapters/cli/daimon/adapters/cli/commands/cutover/names.py', 'Table.__init__', 'servers'): 2,
    ('packages/adapters/cli/daimon/adapters/cli/commands/cutover/names.py', 'Table._references', 'servers'): 1,
    ('packages/adapters/cli/daimon/adapters/cli/commands/cutover/names.py', 'Table.document', 'servers'): 2,
    ('packages/adapters/cli/daimon/adapters/cli/commands/cutover/names.py', 'Table.renamed', 'servers'): 2,
    ('packages/adapters/cli/daimon/adapters/cli/commands/cutover/names.py', 'parse_table', 'servers'): 3,
    ('packages/adapters/discord/daimon/adapters/discord/commands/cold_dm_views.py', 'ServerSelector.__init__', 'servers'): 1,
    ('packages/adapters/discord/daimon/adapters/discord/commands/cold_dm_views.py', 'ServerSelector._render', 'servers'): 3,
    ('packages/adapters/scheduler/daimon/adapters/scheduler/daimon_actions.py', 'DaimonActionsClient.call', 'servers'): 1,
    ('packages/adapters/scheduler/daimon/adapters/scheduler/daimon_actions.py', 'DaimonActionsClient.server_url', 'servers'): 1,
    ('packages/adapters/web/daimon/adapters/web/integrations.py', 'integrations_router.expiry', 'servers'): 1,
    ('packages/core/daimon/core/config.py', 'McpIdentitySettings._parse_json', 'servers'): 3,
    ('packages/core/daimon/core/config.py', 'McpIdentitySettings._unique_names', 'servers'): 1,
    ('packages/core/daimon/core/config.py', 'McpIdentitySettings.model_post_init', 'servers'): 2,
    ('packages/core/daimon/core/config.py', 'McpIdentitySettings.ordinary_servers', 'servers'): 1,
    ('packages/core/daimon/core/integration_views.py', 'load_mcp_catalogue', 'servers'): 2,
    ('packages/core/daimon/core/tool_safety.py', 'annotation_use', 'servers'): 1,
    ('packages/mux/mux/drivers/openai/mcp_auth.py', '_decode_shared', 'servers'): 2,
    ('packages/mux/mux/drivers/openai/mcp_auth.py', 'shared_intent', 'servers'): 1,
    ('packages/testing/daimon/testing/headless_bindings.py', 'serve_loopback', 'servers'): 1,
    ('packages/testing/daimon/testing/qa_mcp_host.py', 'serve', 'servers'): 1,
})
# fmt: on


def test_identity_source_inventory() -> None:
    """Accept both inventories exactly when the two complete production counters equal their reviewed literal expectations and every specified fixture produces its exact counter. A changed count requires review. Receiver identity, alias resolution and other data flow are outside this acceptance criterion."""
    files, found = production_inventory()
    selected = Counter({key: count for key, count in found.items() if key[2] != "servers"})
    assert selected == _EXPECTED_SIGNING
    readers = Counter({key: count for key, count in found.items() if key[2] == "servers"})
    assert readers == _EXPECTED_READERS

    assert sum(found.values()) == 130
    assert len(found) == 103
    assert files == 2234


@pytest.mark.parametrize(
    ("spelling", "positive", "control"),
    [
        ("servers", 'vars(cart)["servers"]', 'vars(cart)["server"]'),
        ("signing_key", "cfg.signing_key", "cfg.signing_keys"),
        ("_key", "other._key", "other.key"),
        ("_encode", "x._encode(p)", "x._encode_more(p)"),
        ("subject_token", "s.subject_token()", "s.subject_tokens()"),
        (
            "load_signing_key",
            "from m import load_signing_key as load",
            "from m import load_key as load",
        ),
        ("IdentitySigner", "s: IdentitySigner", "s: OtherSigner"),
        ("identity_signer", "runtime.identity_signer", "runtime.signer"),
        ("token", "s.token(p)", "issue = s.token"),
        ("encode", "jwt.encode(p, key=k)", "x.encode(p)"),
    ],
)
def test_inventory_spelling_fixture(spelling: str, positive: str, control: str) -> None:
    assert occurrences(positive, "sample.py") == Counter({("sample.py", "", spelling): 1})
    assert occurrences(control, "sample.py") == Counter()


def test_inventory_counts_an_aliased_fourth_consumer() -> None:
    source = (
        "from m import IdentitySigner as Signer\ndef fourth(s: IdentitySigner):\n    s.token({})\n"
    )
    assert occurrences(source, "sample.py") == Counter(
        {
            ("sample.py", "", "IdentitySigner"): 1,
            ("sample.py", "fourth", "IdentitySigner"): 1,
            ("sample.py", "fourth", "token"): 1,
        }
    )


def test_inventory_counts_repeated_calls_and_nested_owners() -> None:
    source = "def outer():\n    def inner():\n        s.token({})\n        s.token({})\n"
    assert occurrences(source, "sample.py") == Counter({("sample.py", "outer.inner", "token"): 2})
