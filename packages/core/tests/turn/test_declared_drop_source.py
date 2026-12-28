"""Switch previews use the worker preservation rule, without worker authority."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from daimon.core.caller_resources import APP_REPO_CREDENTIAL_PREFIX, APP_SESSION_VAULT_PREFIX
from daimon.core.channel_backend import AgentSettings
from daimon.core.stores.domain import SourceRepresentation
from daimon.core.turn.runtime_manifest import (
    classify_source_obligations,
    preview_source_drops,
    source_preservation_pin,
    unavailable_line,
)
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, SkillRef
from mux.contracts.resources import (
    AgentSpec,
    MCPConnection,
    NetworkPolicy,
    ResourceBinding,
    ToolSpec,
    WorkspaceSource,
)
from mux.errors import UnsupportedCapability

from .source_projection_support import captured_source


@pytest.fixture
def captured():
    source = captured_source()
    spec = source.effective_spec.model_copy(update={"tools": (), "skills": (), "mcp_servers": ()})
    return source.model_copy(update={"effective_spec": spec, "asks_before_publishing": False})


@pytest.mark.parametrize(
    "provider,model", [("openai", "gpt-6-luna"), ("gemini", "gemini-3.8-flash")]
)
def test_preview_declares_exact_losses_and_preserves_instructions(captured, provider, model):
    source = captured.model_copy(update={"memory_required": True})
    target = preview_source_drops(source, ModelRef(provider=provider, id=model))
    assert target.declared_drops == ("memory", "sandbox")
    assert (
        target.system
        == source.effective_spec.system + "\n\nUnavailable capabilities: memory, sandbox."
    )
    assert target.name == source.effective_spec.name
    assert target.tools == target.skills == target.mcp_servers == ()
    assert not target.extensions and not target.model.options
    assert classify_source_obligations(source, target, environment=None) == frozenset()


@pytest.mark.parametrize("obligation", ["tools", "skills", "mcp", "repository", "memory", "files"])
def test_each_source_obligation_changes_the_required_drop_set(captured, obligation):
    updates = {}
    if obligation == "tools":
        updates["tools"] = (ToolSpec(name="helper", kind="custom"),)
    elif obligation == "skills":
        updates["skills"] = (SkillRef(id="bundle", version="1"),)
    elif obligation == "mcp":
        updates["mcp_servers"] = (MCPConnection(name="public", url="https://public.invalid/mcp"),)
    source = captured.model_copy(
        update={"effective_spec": captured.effective_spec.model_copy(update=updates)}
    )
    if obligation == "repository":
        source = source.model_copy(
            update={
                "repository_sources": (
                    WorkspaceSource(
                        kind="repository",
                        target_path=".",
                        repository_url="https://public.invalid/repo",
                    ),
                )
            }
        )
    if obligation == "memory":
        source = source.model_copy(update={"memory_required": True})
    if obligation == "files":
        source = source.model_copy(
            update={
                "resource_requirements": (
                    ResourceBinding(
                        id="owned-artifact",
                        kind="artifact",
                        target_path="document.txt",
                        resource=source.source.ref.model_copy(
                            update={"id": "owned-file", "kind": "file"}
                        ),
                    ),
                )
            }
        )
    target = preview_source_drops(source, ModelRef(provider="openai", id="gpt-6-luna"))
    assert target.declared_drops == tuple(sorted((obligation, "sandbox")))
    omitted = target.model_copy(update={"declared_drops": ("sandbox",)})
    assert obligation in classify_source_obligations(source, omitted, environment=None)


@pytest.mark.parametrize(
    "field",
    [
        "effective_spec",
        "source",
        "environment",
        "resource_scope",
        "memory_required",
        "memory_read_only",
        "asks_before_publishing",
    ],
)
@pytest.mark.parametrize(
    "provider,model", [("openai", "gpt-6-luna"), ("gemini", "gemini-3.8-flash")]
)
def test_incomplete_read_only_projection_is_not_guessed_absent(captured, field, provider, model):
    with pytest.raises(UnsupportedCapability) as refused:
        preview_source_drops(
            captured.model_copy(update={field: None}), ModelRef(provider=provider, id=model)
        )
    assert refused.value.missing == ("source_context",)


def test_a_bare_saved_key_is_a_declared_drop_never_carried(captured):
    """The built-in agent's saved keys: the target runs without them, and says so."""
    source = captured.model_copy(
        update={"resource_requirements": (ResourceBinding(id="key", kind="credential"),)}
    )
    for provider, model in (("openai", "gpt-6-luna"), ("gemini", "gemini-3.8-flash")):
        target = preview_source_drops(source, ModelRef(provider=provider, id=model))
        assert "credentials" in target.declared_drops
        assert not target.mcp_servers
        assert not classify_source_obligations(source, target, environment=None)


@pytest.mark.parametrize("obligation", ["private", "model_options", "unknown_extension"])
def test_nondroppable_obligations_never_become_consent_labels(captured, obligation):
    source = captured
    if obligation == "private":
        source = source.model_copy(
            update={"resource_requirements": (ResourceBinding(id="protected", kind="native"),)}
        )
    elif obligation == "model_options":
        spec = source.effective_spec.model_copy(
            update={
                "model": source.effective_spec.model.model_copy(
                    update={"options": {"unknown": True}}
                )
            }
        )
        source = source.model_copy(update={"effective_spec": spec})
    else:
        source = source.model_copy(
            update={
                "effective_spec": source.effective_spec.model_copy(
                    update={
                        "extensions": (
                            ExtensionConfig(
                                namespace="anthropic.unknown_source", version=1, value={}
                            ),
                        )
                    }
                )
            }
        )
    with pytest.raises(UnsupportedCapability) as refused:
        preview_source_drops(source, ModelRef(provider="openai", id="gpt-6-luna"))
    assert refused.value.missing and "credentials" not in refused.value.missing


def test_dropping_execution_does_not_bypass_publishing_approval(captured):
    target = preview_source_drops(captured, ModelRef(provider="gemini", id="gemini-3.8-flash"))
    assert "tools" in classify_source_obligations(
        captured, target, environment=None, asks_before_publishing=True
    )
    with pytest.raises(UnsupportedCapability) as refused:
        preview_source_drops(
            captured.model_copy(update={"asks_before_publishing": True}), target.model
        )
    assert "tools" in refused.value.missing


@pytest.mark.parametrize(
    "provider,model", [("openai", "gpt-6-luna"), ("gemini", "gemini-3.8-flash")]
)
@pytest.mark.parametrize(
    "carded,credential,allowed,expected",
    [
        (True, "caller-bound", ["search_tools", "publish"], False),
        (False, "caller-bound", ["search_tools", "publish"], True),
        (True, None, ["search_tools", "publish"], True),
        (True, "caller-bound", [], True),
    ],
)
def test_held_answer_needs_a_carded_caller_bound_toolset(
    captured, provider, model, carded, credential, allowed, expected
):
    target = preview_source_drops(captured, ModelRef(provider=provider, id=model))
    target = target.model_copy(
        update={
            "mcp_servers": (
                MCPConnection(
                    name="daimon-mcp",
                    url="https://mcp.invalid/mcp",
                    credential_ref=credential,
                    tool_policy={"allowed_tools": allowed},
                ),
            )
        }
    )
    represented = SourceRepresentation(
        source_pin=source_preservation_pin(captured),
        target=target,
        credential_refs=("caller-bound",),
        carded_publish_tools=carded,
    )
    source = captured.model_copy(
        update={
            "representations": (represented,),
            "asks_before_publishing": True,
        }
    )
    missing = classify_source_obligations(
        source, target, environment=None, asks_before_publishing=True
    )
    assert ("tools" in missing) is expected


def test_instruction_changes_are_not_discharged_by_any_drops(captured):
    target = preview_source_drops(captured, ModelRef(provider="gemini", id="gemini-3.8-flash"))
    target = target.model_copy(update={"system": "Replacement instructions"})
    assert "instructions" in classify_source_obligations(captured, target, environment=None)


def test_a_credentialed_repository_is_lost_only_as_declared_repository_and_credentials(captured):
    source = captured.model_copy(
        update={
            "repository_sources": (
                WorkspaceSource(
                    kind="repository",
                    target_path=".",
                    repository_url="https://protected.invalid/repo",
                    credential_ref="credential",
                ),
            )
        }
    )
    target = preview_source_drops(source, ModelRef(provider="gemini", id="gemini-3.8-flash"))
    assert {"credentials", "repository"} <= set(target.declared_drops)
    only_repository = target.model_copy(
        update={"declared_drops": tuple(d for d in target.declared_drops if d != "credentials")}
    )
    assert "credentials" in classify_source_obligations(source, only_repository, environment=None)


@pytest.mark.parametrize(
    "provider,model", [("openai", "gpt-6-luna"), ("gemini", "gemini-3.8-flash")]
)
def test_github_app_repositories_lose_only_the_repository_off_claude(captured, provider, model):
    """The App vault's shell tokens go with the repository; `github` MCP is relayed."""
    source = captured.model_copy(
        update={
            "repository_sources": (
                WorkspaceSource(
                    kind="repository",
                    target_path="/workspace/acme/app",
                    repository_url="https://github.com/acme/app",
                    credential_ref=f"{APP_REPO_CREDENTIAL_PREFIX}t:a:1:1:1",
                ),
            ),
            "resource_requirements": (
                ResourceBinding(id=f"{APP_SESSION_VAULT_PREFIX}t:a", kind="native"),
            ),
        }
    )
    target = preview_source_drops(source, ModelRef(provider=provider, id=model))
    assert "repository" in target.declared_drops
    assert "credentials" not in target.declared_drops


@pytest.mark.parametrize("attachment", ["foreign_file", "opaque_file"])
def test_dropping_a_connection_or_attachment_never_drops_unknown_resources(captured, attachment):
    ref = captured.source.ref.model_copy(update={"id": "file", "kind": "file"})
    if attachment == "foreign_file":
        ref = ref.model_copy(update={"tenant_id": "foreign"})
    captured = captured.model_copy(
        update={
            "resource_requirements": (
                ResourceBinding(
                    id="file",
                    kind="artifact",
                    target_path="document.txt",
                    resource=ref,
                    native=ExtensionConfig(
                        namespace="anthropic.private_resource", version=1, value={}
                    )
                    if attachment == "opaque_file"
                    else None,
                ),
            )
        }
    )
    with pytest.raises(UnsupportedCapability) as refused:
        preview_source_drops(captured, ModelRef(provider="gemini", id="gemini-3.8-flash"))
    assert "source_definition" in refused.value.missing


@pytest.mark.parametrize(
    "field",
    [
        "skills",
        "mcp_servers",
        "tools",
        "system",
        "environment",
    ],
)
def test_pin_detects_drift_even_when_the_loss_labels_are_unchanged(captured, field):
    initial = {}
    if field == "skills":
        initial["skills"] = (SkillRef(id="bundle", version="1"),)
    elif field == "mcp_servers":
        initial["mcp_servers"] = (
            MCPConnection(name="original", url="https://original.invalid/mcp"),
        )
    elif field == "tools":
        initial["tools"] = (ToolSpec(name="original", kind="custom"),)
    before = captured.model_copy(
        update={
            "effective_spec": captured.effective_spec.model_copy(update=initial),
            "memory_required": True,
        }
    )
    source = before
    if field == "skills":
        source = source.model_copy(
            update={
                "effective_spec": source.effective_spec.model_copy(
                    update={"skills": (SkillRef(id="bundle", version="2"),)}
                )
            }
        )
    elif field == "mcp_servers":
        source = source.model_copy(
            update={
                "effective_spec": source.effective_spec.model_copy(
                    update={
                        "mcp_servers": (
                            MCPConnection(name="changed", url="https://changed.invalid/mcp"),
                        )
                    }
                )
            }
        )
    elif field == "tools":
        source = source.model_copy(
            update={
                "effective_spec": source.effective_spec.model_copy(
                    update={"tools": (ToolSpec(name="changed", kind="custom", permission="ask"),)}
                )
            }
        )
    elif field == "system":
        source = source.model_copy(
            update={
                "effective_spec": source.effective_spec.model_copy(
                    update={"system": "Changed protected instruction"}
                )
            }
        )
    elif field == "environment":
        source = source.model_copy(
            update={
                "environment": source.environment.model_copy(
                    update={"spec": source.environment.spec.model_copy(update={"name": "changed"})}
                )
            }
        )
    model = ModelRef(provider="openai", id="gpt-6-luna")
    assert (
        preview_source_drops(before, model).declared_drops
        == preview_source_drops(source, model).declared_drops
    )
    assert source_preservation_pin(source) != source_preservation_pin(before)


@pytest.mark.parametrize(
    "place",
    [
        {"memory_store_id": "held-channel-store"},
        {"memory_read_only": False},
        {"memory_instructions": "Memory is read-only here."},
        {"resource_generations": (("agent-env:key", datetime(2026, 10, 14, tzinfo=UTC)),)},
    ],
)
def test_pin_leaves_out_a_place_and_a_credential_rewrite(captured, place):
    """Held or read-only memory is the place's, and rewriting a credential keeps its
    setup: neither asks to confirm a switch again; what they cost is checked per turn."""
    assert source_preservation_pin(captured.model_copy(update=place)) == (
        source_preservation_pin(captured)
    ), f"{sorted(place)} is not the owner's setup"


def test_pin_keeps_the_owner_spec_and_accepts_the_stricter_pin_before_it(captured):
    """A channel's skills sit only on the turn's spec; a pin stored with them still holds."""
    from daimon.core.turn.runtime_manifest import _gated_pin, source_pin_matches

    channel = captured.effective_spec.model_copy(
        update={"skills": (SkillRef(id="channel-skill", version="1"),)}
    )
    placed = captured.model_copy(
        update={"effective_spec": channel, "owner_spec": captured.effective_spec}
    )
    assert source_preservation_pin(placed) == source_preservation_pin(captured), (
        "a channel skill is not in the owner's setup"
    )
    assert source_pin_matches(placed, _gated_pin(placed, readdress=True)), (
        "a pin stored before places left it is stricter and still holds"
    )
    edited = placed.model_copy(update={"owner_spec": channel})
    assert source_preservation_pin(edited) != source_preservation_pin(placed), (
        "an owner's own skill is part of the setup"
    )


def test_pin_normalizes_caller_address_but_preserves_source_ownership(captured):
    switched = captured.model_copy(
        update={
            "resource_scope": captured.resource_scope.model_copy(
                update={"account_id": "another-caller", "authorization_id": "another-turn"}
            ),
            "source": captured.source.model_copy(
                update={
                    "ref": captured.source.ref.model_copy(update={"account_id": "another-caller"})
                }
            ),
            "environment": captured.environment.model_copy(
                update={
                    "ref": captured.environment.ref.model_copy(
                        update={"account_id": "another-caller"}
                    )
                }
            ),
        }
    )
    assert source_preservation_pin(switched) == source_preservation_pin(captured)
    foreign = switched.model_copy(
        update={
            "source": switched.source.model_copy(
                update={"ref": switched.source.ref.model_copy(update={"tenant_id": "foreign"})}
            )
        }
    )
    assert source_preservation_pin(foreign) != source_preservation_pin(captured)


def test_source_provider_identity_retains_its_full_existing_spec(captured):
    target = preview_source_drops(captured, captured.effective_spec.model)
    assert target == captured.effective_spec and target.declared_drops == ()


def _daimon_mcp(captured, toolset=None, *, credential_ref=None):
    """What every chat-enabled agent carries: the daimon-mcp server and its toolset."""
    toolset = toolset or {
        "type": "mcp_toolset",
        "mcp_server_name": "daimon-mcp",
        "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
        "configs": [
            {
                "name": "request_agent_backend_switch",
                "enabled": True,
                "permission_policy": {"type": "always_ask"},
            }
        ],
    }
    spec = captured.effective_spec.model_copy(
        update={
            "mcp_servers": (
                MCPConnection(
                    name="daimon-mcp",
                    url="https://mcp.invalid/mcp",
                    credential_ref=credential_ref,
                ),
            ),
            "extensions": (
                *(captured.effective_spec.extensions or ()),
                ExtensionConfig(
                    namespace="anthropic.agent_tools", version=1, value={"tools": [toolset]}
                ),
            ),
        }
    )
    return captured.model_copy(update={"effective_spec": spec})


@pytest.mark.parametrize(
    "provider,model", [("openai", "gpt-6-luna"), ("gemini", "gemini-3.8-flash")]
)
def test_daimon_mcp_toolset_is_a_declarable_loss(captured, provider, model):
    source = _daimon_mcp(captured)
    target = preview_source_drops(source, ModelRef(provider=provider, id=model))
    assert target.declared_drops == ("mcp", "sandbox", "tools")
    assert target.tools == target.mcp_servers == ()
    assert classify_source_obligations(source, target, environment=None) == frozenset()
    for kept, expected in (
        ("tools", {"tools"}),
        (("mcp",), {"mcp"}),  # declaring `tools` alone must never discharge `mcp`
        (("mcp", "tools"), {"mcp", "tools"}),
    ):
        omitted = target.model_copy(
            update={"declared_drops": tuple(d for d in target.declared_drops if d not in kept)}
        )
        assert classify_source_obligations(source, omitted, environment=None) == expected


@pytest.mark.parametrize(
    "unknown",
    ["toolset_field", "config_field", "policy_value", "toolset_type"],
)
def test_unclassified_daimon_mcp_toolset_still_refuses_as_source_definition(captured, unknown):
    toolset = {
        "type": "mcp_toolset",
        "mcp_server_name": "daimon-mcp",
        "configs": [{"name": "request_agent_backend_switch", "enabled": True}],
    }
    if unknown == "toolset_field":
        toolset["future_execution_policy"] = {"requires_confirmation": True}
    elif unknown == "config_field":
        toolset["configs"][0]["future_execution_policy"] = {}
    elif unknown == "policy_value":
        toolset["default_config"] = {"permission_policy": {"type": "future_policy"}}
    else:
        toolset["type"] = "future_toolset"
    source = _daimon_mcp(captured, toolset)
    for provider, model in (("openai", "gpt-6-luna"), ("gemini", "gemini-3.8-flash")):
        with pytest.raises(UnsupportedCapability) as refused:
            preview_source_drops(source, ModelRef(provider=provider, id=model))
        assert "source_definition" in refused.value.missing


def test_daimon_mcp_server_credential_is_lost_only_with_its_server(captured):
    source = _daimon_mcp(captured, credential_ref="vault:daimon-mcp")
    target = preview_source_drops(source, ModelRef(provider="openai", id="gpt-6-luna"))
    assert target.declared_drops == ("mcp", "sandbox", "tools")
    assert classify_source_obligations(source, target, environment=None) == frozenset()
    retained = target.model_copy(update={"mcp_servers": source.effective_spec.mcp_servers})
    assert "credentials" in classify_source_obligations(source, retained, environment=None)


def _daimon_haiku55(captured):
    """Recorded resolved builtin controls plus the daimon-mcp toolset."""
    toolset = [
        *json.loads(
            (
                Path(__file__).resolve().parents[3]
                / "mux/tests/fixtures/anthropic_retrieved_builtin_tools.json"
            ).read_text()
        ),
        {
            "type": "mcp_toolset",
            "mcp_server_name": "daimon-mcp",
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [
                {
                    "name": "request_agent_backend_switch",
                    "enabled": True,
                    "permission_policy": {"type": "always_ask"},
                }
            ],
        },
    ]
    spec = captured.effective_spec.model_copy(
        update={
            "mcp_servers": (MCPConnection(name="daimon-mcp", url="https://mcp.invalid/mcp"),),
            "extensions": (
                *(captured.effective_spec.extensions or ()),
                ExtensionConfig(
                    namespace="anthropic.agent_tools", version=1, value={"tools": toolset}
                ),
            ),
        }
    )
    return captured.model_copy(update={"effective_spec": spec})


@pytest.mark.parametrize(
    "provider,model", [("openai", "gpt-6-luna"), ("gemini", "gemini-3.8-flash")]
)
def test_daimon_haiku55_shape_declares_its_exact_loss_set_on_switch(captured, provider, model):
    """The real root shape (agent_toolset_20260401 + daimon-mcp mcp_toolset) on
    an actual provider switch: the environment/sandbox obligation that every
    switch carries, the real attached mcp server, and the unrepresented
    mcp_toolset all land in the declared set — nothing is silently dropped,
    and nothing extra is required once all three are declared."""
    source = _daimon_haiku55(captured)
    target = preview_source_drops(source, ModelRef(provider=provider, id=model))
    assert target.declared_drops == ("mcp", "sandbox", "tools")
    assert target.tools == target.mcp_servers == ()
    assert classify_source_obligations(source, target, environment=None) == frozenset()
    for retained, expected in (
        (("mcp", "sandbox"), {"tools"}),
        (("sandbox", "tools"), {"mcp"}),
        (("mcp", "tools"), {"environment"}),
        ((), {"mcp", "environment", "tools"}),
    ):
        omitted = target.model_copy(update={"declared_drops": retained})
        assert classify_source_obligations(source, omitted, environment=None) == expected


@pytest.mark.parametrize("provider", ["anthropic", "openai", "gemini"])
def test_represented_native_builtin_loss_requires_tools_even_on_the_same_provider(
    captured, provider
):
    extension = ExtensionConfig(
        namespace="anthropic.agent_tools",
        version=1,
        value={
            "tools": [
                {
                    "type": "agent_toolset_20260401",
                    "default_config": {
                        "enabled": False,
                        "permission_policy": {"type": "always_allow"},
                    },
                    "configs": [
                        {
                            "name": "read",
                            "enabled": True,
                            "permission_policy": {"type": "always_allow"},
                        }
                    ],
                }
            ]
        },
    )
    source = captured.model_copy(
        update={
            "effective_spec": captured.effective_spec.model_copy(
                update={"extensions": (extension,)}
            )
        }
    )
    target = source.effective_spec.model_copy(
        update={"model": ModelRef(provider=provider, id="target"), "extensions": None, "tools": ()}
    )
    assert "tools" in classify_source_obligations(source, target, environment=None)
    retained = target.model_copy(update={"tools": (ToolSpec(name="read", kind="builtin"),)})
    assert "tools" not in classify_source_obligations(source, retained, environment=None)
    if provider == "anthropic":
        native_retained = target.model_copy(update={"extensions": (extension,)})
        assert "tools" not in classify_source_obligations(source, native_retained, environment=None)


@pytest.mark.parametrize("policy", ["always_ask", "auto"])
def test_custom_tool_permission_gate_requires_tools_on_another_provider(captured, policy):
    tool = {
        "type": "custom",
        "name": "weather",
        "description": "Weather",
        "input_schema": {"type": "object"},
        "permission_policy": {"type": policy},
    }
    extension = ExtensionConfig(
        namespace="anthropic.agent_tools", version=1, value={"tools": [tool]}
    )
    source = captured.model_copy(
        update={
            "effective_spec": captured.effective_spec.model_copy(
                update={"extensions": (extension,)}
            )
        }
    )
    target = source.effective_spec.model_copy(
        update={
            "model": ModelRef(provider="openai", id="target"),
            "extensions": None,
            "tools": (
                ToolSpec(
                    name="weather",
                    kind="custom",
                    description="Weather",
                    input_schema={"type": "object"},
                ),
            ),
        }
    )
    obligations = classify_source_obligations(source, target, environment=None)
    assert "tools" in obligations
    assert "source_definition" not in obligations, "the tool must be read, not rejected"


def test_the_agent_is_told_the_exact_model_setting_that_is_off():
    line = unavailable_line(("effort_setting", "fast_mode", "sandbox"))
    assert line == "Unavailable capabilities: effort setting, fast mode, sandbox.", line


@pytest.mark.parametrize("provider", ["openai", "gemini"])
@pytest.mark.parametrize(
    "controls,expected",
    [
        ({}, ()),
        ({"speed": None}, ()),
        # Claude's defaults, as the model panel saves them, are no loss.
        ({"speed": "standard"}, ()),
        ({"effort": None}, ()),
        ({"effort": "high", "speed": "standard"}, ()),
        ({"effort": {"type": "high"}}, ()),
        ({"speed": "fast"}, ("fast_mode",)),
        ({"inference_geo": "us"}, ("inference_region",)),
        # An effort the target offers carries over; Gemini offers none, so it is a loss.
        ({"effort": "low"}, ("effort_setting",)),
        ({"effort": {"type": "medium"}, "speed": "standard"}, ("effort_setting",)),
        ({"effort": "low", "speed": "fast"}, ("effort_setting", "fast_mode")),
    ],
)
def test_each_unrepresented_model_control_is_named_on_its_own(
    captured, provider, controls, expected
):
    extension = ExtensionConfig(
        namespace="anthropic.model_config",
        version=1,
        value={"model": {"id": "claude-haiku-5-5", **controls}},
    )
    source = captured.model_copy(
        update={
            "effective_spec": captured.effective_spec.model_copy(
                update={"extensions": (extension,)}
            )
        }
    )
    model = ModelRef(
        provider=provider, id="gpt-6-luna" if provider == "openai" else "gemini-3.8-flash"
    )
    effort = AgentSettings().for_backend(provider, source).effort
    if "effort_setting" in expected:
        assert (effort is not None) == (provider == "openai"), "effort carries where offered"
    lost = tuple(d for d in expected if effort is None or d != "effort_setting")
    target = preview_source_drops(source, model, effort=effort)
    assert target.declared_drops == tuple(sorted((*lost, "sandbox"))), (
        "each lost control is named once"
    )
    assert (
        classify_source_obligations(source, target, environment=None, target_effort=effort)
        == frozenset()
    )
    omitted = target.model_copy(update={"declared_drops": ("sandbox",)})
    assert classify_source_obligations(
        source, omitted, environment=None, target_effort=effort
    ) == set(lost)


@pytest.mark.parametrize(
    "version,value",
    [
        (2, {"model": {"id": "claude-haiku-5-5", "effort": "high"}}),
        (1, {"model": {"id": "claude-haiku-5-5", "effort": "invalid"}}),
        (1, {"model": {"id": "claude-haiku-5-5", "speed": "turbo"}}),
        (1, {"model": {"id": "claude-haiku-5-5", "effort": {"type": "medium", "extra": True}}}),
        (1, {"model": {"id": "claude-haiku-5-5", "unknown": True}}),
        (1, {"model": {"id": "claude-haiku-5-5"}, "unknown": True}),
    ],
)
def test_model_control_consent_never_waives_unknown_or_invalid_source(captured, version, value):
    target = preview_source_drops(captured, ModelRef(provider="openai", id="gpt-6-luna"))
    target = target.model_copy(update={"declared_drops": ("model_controls", "sandbox")})
    source = captured.model_copy(
        update={
            "effective_spec": captured.effective_spec.model_copy(
                update={
                    "extensions": (
                        ExtensionConfig(
                            namespace="anthropic.model_config",
                            version=version,
                            value=value,
                        ),
                    )
                }
            )
        }
    )
    assert "source_definition" in classify_source_obligations(source, target, environment=None)
    with pytest.raises(UnsupportedCapability):
        preview_source_drops(source, target.model)


@pytest.mark.parametrize("provider", ["openai", "gemini"])
@pytest.mark.parametrize("pair", ["explicit", "caller", "slack_caller"])
def test_mcp_loss_drops_only_paired_credentials_with_absent_servers(captured, provider, pair):
    from daimon.core.tool_safety import DAIMON_SERVER_NAME

    server = MCPConnection(
        name=DAIMON_SERVER_NAME, url="https://mcp.invalid/mcp", credential_ref="paired"
    )
    reference = "paired"
    if pair != "explicit":
        reference = f"caller-mcp:{captured.tenant_id}:{captured.resource_scope.account_id}:{captured.agent_id}"
        if pair == "slack_caller":
            reference += ":slack-turn:00000000-0000-0000-0000-000000000001"
    binding = ResourceBinding(id=reference, kind="credential", credential_ref=reference)
    spec = captured.effective_spec.model_copy(
        update={"mcp_servers": (server,) if pair == "explicit" else ()}
    )
    source = captured.model_copy(
        update={"effective_spec": spec, "resource_requirements": (binding,)}
    )
    target = preview_source_drops(
        source,
        ModelRef(
            provider=provider, id="gpt-6-luna" if provider == "openai" else "gemini-3.8-flash"
        ),
    )
    assert target.declared_drops == ("mcp", "sandbox")
    assert not target.mcp_servers
    assert classify_source_obligations(source, target, environment=None) == frozenset()
    assert "mcp" in classify_source_obligations(
        source, target.model_copy(update={"declared_drops": ("sandbox",)}), environment=None
    )
    retained = target.model_copy(update={"mcp_servers": (server,)})
    assert "credentials" in classify_source_obligations(source, retained, environment=None)
    renamed = target.model_copy(
        update={
            "mcp_servers": (
                server.model_copy(update={"name": "renamed", "credential_ref": reference}),
            )
        }
    )
    assert "credentials" in classify_source_obligations(source, renamed, environment=None)
    assert "credentials" in classify_source_obligations(
        source, target, environment=None, resources=(binding,)
    )


@pytest.mark.parametrize("reference", ["unpaired", "caller-mcp:wrong:owner:agent"])
def test_mcp_loss_never_drops_unpaired_credentials(captured, reference):
    source = captured.model_copy(
        update={
            "resource_requirements": (
                ResourceBinding(id=reference, kind="credential", credential_ref=reference),
            )
        }
    )
    target = preview_source_drops(captured, ModelRef(provider="openai", id="gpt-6-luna"))
    target = target.model_copy(update={"declared_drops": ("mcp", "sandbox")})
    assert "credentials" in classify_source_obligations(source, target, environment=None)
    # Only an explicit `credentials` loss, shown to the requester, discharges it.
    assert "credentials" in preview_source_drops(source, target.model).declared_drops


def test_shared_mcp_credential_cannot_be_lost_with_one_server_retained(captured):
    servers = tuple(
        MCPConnection(name=name, url="https://mcp.invalid/mcp", credential_ref="shared")
        for name in ("lost", "retained")
    )
    source = captured.model_copy(
        update={
            "effective_spec": captured.effective_spec.model_copy(update={"mcp_servers": servers}),
            "resource_requirements": (
                ResourceBinding(id="shared", kind="credential", credential_ref="shared"),
            ),
        }
    )
    target = preview_source_drops(source, ModelRef(provider="openai", id="gpt-6-luna"))
    retained = target.model_copy(update={"mcp_servers": (servers[1],)})
    assert "credentials" in classify_source_obligations(source, retained, environment=None)


@pytest.mark.parametrize(
    "corruption", ["bad_suffix", "different_ref", "opaque_native", "mounted_file"]
)
def test_caller_mcp_pairing_requires_the_complete_known_binding(captured, corruption):
    reference = (
        f"caller-mcp:{captured.tenant_id}:{captured.resource_scope.account_id}:{captured.agent_id}"
    )
    if corruption == "bad_suffix":
        reference += ":slack-turn:unknown"
    binding = ResourceBinding(id=reference, kind="credential", credential_ref=reference)
    if corruption == "different_ref":
        binding = binding.model_copy(update={"credential_ref": "different"})
    elif corruption == "opaque_native":
        binding = binding.model_copy(
            update={
                "native": ExtensionConfig(
                    namespace="anthropic.unknown_credential", version=1, value={}
                )
            }
        )
    elif corruption == "mounted_file":
        binding = binding.model_copy(update={"target_path": ".env"})
    source = captured.model_copy(update={"resource_requirements": (binding,)})
    target = preview_source_drops(captured, ModelRef(provider="openai", id="gpt-6-luna"))
    target = target.model_copy(update={"declared_drops": ("mcp", "sandbox", "files")})
    assert "credentials" in classify_source_obligations(source, target, environment=None)


def test_a_declared_credentials_loss_never_covers_a_credential_its_kept_connection_needs(captured):
    """Dropping saved keys can't carry a key: a retained MCP server's credential still refuses."""
    server = MCPConnection(name="kept", url="https://mcp.invalid/mcp", credential_ref="kept-key")
    source = captured.model_copy(
        update={
            "effective_spec": captured.effective_spec.model_copy(update={"mcp_servers": (server,)}),
            "resource_requirements": (
                ResourceBinding(id="kept-key", kind="credential", credential_ref="kept-key"),
            ),
        }
    )
    target = preview_source_drops(source, ModelRef(provider="openai", id="gpt-6-luna"))
    retained = target.model_copy(
        update={
            "mcp_servers": (server,),
            "declared_drops": tuple(sorted({*target.declared_drops, "credentials"})),
        }
    )
    assert "credentials" in classify_source_obligations(source, retained, environment=None)


def test_a_source_effort_is_carried_only_when_the_target_states_one(captured):
    """Effort is dropped no longer when the target declares it; Fast stays dropped."""
    spec = captured.effective_spec
    extension = ExtensionConfig(
        namespace="anthropic.model_config",
        version=1,
        value={"model": {"id": "claude-haiku-5-5", "effort": "low"}},
    )
    source = captured.model_copy(
        update={"effective_spec": spec.model_copy(update={"extensions": (extension,)})}
    )
    ref = ModelRef(provider="openai", id="gpt-6-luna")
    unstated = preview_source_drops(source, ref)
    stated = preview_source_drops(source, ref, effort="low")
    assert "effort_setting" in unstated.declared_drops, "an effort alone is its own loss"
    assert "effort_setting" not in stated.declared_drops, "a stated effort is carried"
    fast = ExtensionConfig(
        namespace="anthropic.model_config",
        version=1,
        value={"model": {"id": "claude-haiku-5-5", "effort": "low", "speed": "fast"}},
    )
    still = source.model_copy(
        update={"effective_spec": spec.model_copy(update={"extensions": (fast,)})}
    )
    assert "fast_mode" in preview_source_drops(still, ref, effort="low").declared_drops


_FILES = (
    WorkspaceSource(
        kind="repository", target_path="/work/repo", repository_url="https://example.invalid/r.git"
    ),
)


@pytest.mark.parametrize(
    "provider,model", [("openai", "gpt-6-luna"), ("gemini", "gemini-3.8-flash")]
)
@pytest.mark.parametrize(
    "environment,lost",
    [
        ({}, ()),
        ({"packages": {"pip": ("numpy",)}}, ("installed_packages",)),
        ({"network": NetworkPolicy(mode="none")}, ("network_rules",)),
        ({"network": NetworkPolicy(mode="limited", allowed_hosts=("a.test",))}, ("network_rules",)),
        ({"sources": _FILES}, ("workspace_files",)),
        (
            {"packages": {"npm": ("left-pad",)}, "network": NetworkPolicy(mode="none")},
            ("installed_packages", "network_rules"),
        ),
    ],
)
def test_a_provider_sandbox_is_kept_only_for_a_plain_environment(
    captured, provider, model, environment, lost
):
    """The default sandbox keeps a plain environment; every other setting is a named loss."""
    plain = {"network": NetworkPolicy(), "packages": None, "sources": None, "native_config": None}
    spec = captured.environment.spec.model_copy(update={**plain, **environment})
    source = captured.model_copy(
        update={"environment": captured.environment.model_copy(update={"spec": spec})}
    )
    ref = ModelRef(provider=provider, id=model)
    base = source.effective_spec
    target = AgentSpec(
        name=base.name,
        description=base.description,
        model=ref,
        system=base.system,
        tools=(),
        skills=(),
        mcp_servers=(),
        metadata=base.metadata,
    )
    represented = SourceRepresentation(
        source_pin=source_preservation_pin(source), target=target, provider_execution=True
    )
    source = source.model_copy(update={"representations": (represented,)})
    drops = preview_source_drops(source, ref).declared_drops
    assert drops == lost, "the sandbox is a loss only through the settings it cannot keep"
    assert "sandbox" not in drops, "the whole sandbox is never named when finer words fit"
    unaccepted = target.model_copy(update={"declared_drops": ()})
    assert classify_source_obligations(source, unaccepted, environment=None) == set(lost), (
        "preparation refuses a switch that did not accept each named loss"
    )
    old = target.model_copy(update={"declared_drops": ("sandbox",)})
    assert classify_source_obligations(source, old, environment=None) == frozenset(), (
        "a consent that accepted the sandbox covers its parts"
    )


def test_the_agents_own_line_names_a_lost_skill_not_its_id(captured):
    plain = {"network": NetworkPolicy(), "packages": None, "sources": None, "native_config": None}
    environment = captured.environment.model_copy(
        update={"spec": captured.environment.spec.model_copy(update=plain)}
    )
    spec = captured.effective_spec.model_copy(
        update={"skills": (SkillRef(id="skill_01a", version="1"),)}
    )
    source = captured.model_copy(update={"effective_spec": spec, "environment": environment})
    model = ModelRef(provider="openai", id="gpt-6-luna")
    target = AgentSpec(
        name=spec.name, model=model, system=spec.system, tools=(), skills=(), mcp_servers=()
    )
    pinned = SourceRepresentation(
        source_pin=source_preservation_pin(source),
        target=target,
        provider_execution=True,
        unavailable_capabilities=("skill:skill_01a",),
        skill_names={"skill_01a": "pdf-tools"},
    )
    source = source.model_copy(update={"representations": (pinned,)})
    previewed = preview_source_drops(source, model)
    assert previewed.declared_drops == ("skill:skill_01a",), "the loss stays keyed by id"
    assert previewed.system.endswith("\n\nUnavailable capabilities: skill:pdf-tools.")


@pytest.mark.parametrize("carried", [True, False])
def test_the_keys_file_is_a_loss_only_where_the_representation_leaves_it(captured, carried):
    ref = f"agent-env:{captured.tenant_id}:{captured.agent_id}:API_KEY"
    key = ResourceBinding(id=ref, kind="credential", target_path=".env", credential_ref=ref)
    base = captured.effective_spec
    target = AgentSpec(
        name=base.name,
        description=base.description,
        model=ModelRef(provider="openai", id="gpt-6-luna"),
        system=base.system,
        tools=(),
        skills=(),
        mcp_servers=(),
        metadata=base.metadata,
    )
    source = captured.model_copy(update={"resource_requirements": (key,)})
    represented = SourceRepresentation(
        source_pin=source_preservation_pin(source),
        target=target,
        credential_refs=(ref,) if carried else (),
        provider_execution=True,
    )
    source = source.model_copy(update={"representations": (represented,)})
    missing = classify_source_obligations(source, target, environment=None)
    assert {"files", "credentials"} & missing == (set() if carried else {"files", "credentials"})
