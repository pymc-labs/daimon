"""One agent, a new model: every surface names exactly what a real turn loses.

An agent with Daimon MCP (memory and web_fetch included), a custom connector and custom
skills switches to Gemini and to OpenAI, relay on and off. The preview's lines,
the card's words, the stored consent and preparation's declared drops are one
reading; a channel-less read of the agent (any copy's) and an admin's read agree.
"""

from __future__ import annotations

import pytest
from daimon.core.host_web_fetch import PINNED_HOST_TOOLS
from daimon.core.tool_safety import confirmation_gated_tools

from ..test_agent_backend import owned as owned
from .test_declared_drop_preparation import switched_request as switched_request
from .test_gemini_full_source import UNSEEDED_BUILT_INS
from .test_gemini_template_mcp import CONNECTOR_PARAMS as GEMINI_CONNECTOR
from .test_gemini_template_mcp import template as gemini_template  # noqa: F401
from .test_openai_template_mcp import CONNECTOR_PARAMS as OPENAI_CONNECTOR
from .test_openai_template_mcp import handoff_mcp
from .test_openai_template_mcp import template as openai_template  # noqa: F401
from .test_template_environment import default_environment

#: Every Daimon MCP tool on, as an agent's default toolset has it.
OPENAI_AGENT = {
    **OPENAI_CONNECTOR,
    "tools": [
        OPENAI_CONNECTOR["tools"][0],
        GEMINI_CONNECTOR["tools"][1],
        *OPENAI_CONNECTOR["tools"][2:],
    ],
}

#: Whole categories a real OpenAI or Gemini turn keeps: never a loss here.
_KEPT = {"mcp", "memory", "skills", "tools", "sandbox", "credentials"}

#: What the provider's bare default sandbox leaves out of an environment, by word.
_FINER = {
    "installed_packages": "its installed packages",
    "network_rules": "its network rules",
    "workspace_files": "its sandbox files",
}


def _environment(*, packages: bool = False, network: bool = False) -> dict:
    """A source environment on the wire: plain, or with packages and limited network."""
    return {
        "config": {
            "type": "cloud",
            "networking": (
                {
                    "type": "limited",
                    "allowed_hosts": ["a.test"],
                    "allow_mcp_servers": False,
                    "allow_package_managers": False,
                }
                if network
                else {"type": "unrestricted"}
            ),
            "packages": {
                "apt": [],
                "cargo": [],
                "gem": [],
                "go": [],
                "npm": [],
                "pip": ["numpy"] if packages else [],
            },
        }
    }


#: Source environments and the finer losses each names on a Gemini template, which
#: sets up what it can, and on an operator's own OpenAI environment, served as it is
#: (`test_openai_names_only_what_its_turn_loses`).
ENVIRONMENTS = {
    "plain": ({}, (), ()),
    "default": (default_environment(), (), ("installed_packages",)),
    "packages": (_environment(packages=True), (), ("installed_packages",)),
    "network": (_environment(network=True), (), ("network_rules",)),
    # Gemini installs packages over the network, so a limited one can't carry them.
    "both": (
        _environment(packages=True, network=True),
        ("installed_packages",),
        ("installed_packages", "network_rules"),
    ),
}


@pytest.fixture
async def source_mcp(switched_request):
    async with handoff_mcp(switched_request[0], PINNED_HOST_TOOLS) as app:
        yield app


async def _one_reading(
    request, quote, switched_request, *, relay: bool, finer=(), built_ins: bool = True
):
    from daimon.core.channel_backend import switch_losses
    from daimon.core.confirmation import drop_words
    from daimon.core.stores.accounts import set_role
    from daimon.core.stores.domain import Role
    from daimon.core.turn.admission import capture_agent_source
    from daimon.core.turn.runtime_manifest import prepare_source, preview_source_drops

    drops = quote.declared_drops
    assert not _KEPT & set(drops), drops
    # The sandbox is kept for a plain environment; each other setting is named, never whole.
    assert {d for d in drops if d in _FINER} == set(finer), (drops, finer)
    for name in finer:
        assert _FINER[name] in drop_words(drops), f"the card names {_FINER[name]}"
        assert _FINER[name].removeprefix("its ") in switch_losses(drops, switched_request[2])[2], (
            "the tool's text names it too"
        )
    assert ("mcp_server:linear" in drops) is not relay
    # Deliberate: with no host call gate here (no settings), a tool that needs a card can't
    # show one, so it alone of Daimon's tools is out, named like any loss.
    lost_tools = {d.rpartition(":")[2] for d in drops if d.startswith("mcp_tool:")}
    assert lost_tools <= confirmation_gated_tools(), drops
    assert quote.unsupported_mcps == (() if relay else ("linear",))
    # Past the unseeded built-ins (shown by id), a skill past the provider's size limits is
    # the only skill named, each by itself: keyed by id in the drops, shown by its own name.
    # A record holds no skills, so it has no built-in to lose.
    assert (set(drops) >= UNSEEDED_BUILT_INS) is built_ins, drops
    assert built_ins or not UNSEEDED_BUILT_INS & set(drops), drops
    ids = [d.removeprefix("skill:") for d in drops if d.startswith("skill:")]
    named = [i for i in ids if f"skill:{i}" not in UNSEEDED_BUILT_INS]
    assert set(named) <= set(quote.skill_names), f"each lost skill has its name: {named}"
    assert quote.unsupported_skills == tuple(sorted(quote.skill_names.get(i, i) for i in ids))
    assert (quote.unsupported_skills, quote.unsupported_mcps, quote.unsupported_capabilities) == (
        switch_losses(drops, switched_request[2], quote.skill_names)
    )
    if drops:
        assert "connected tools" not in drop_words(drops)
    prepared = await prepare_source(request)
    assert prepared.target_spec is not None and prepared.target_spec.declared_drops == drops
    # A copy is read as its own agent, with no channel: the same losses, admin or not.
    _, _, source, actor, *_ = switched_request
    model = prepared.target_spec.model
    for role in (Role.USER, Role.ADMIN):
        async with request.deps.sessionmaker.begin() as db:
            await set_role(db, request.admission.account_id, role)
        captured = await capture_agent_source(
            request.deps,
            source,
            account_id=request.admission.account_id,
            subject=actor.subject,
            external_user_id=request.external_user_id,
        )
        assert preview_source_drops(captured, model).declared_drops == drops, role


@pytest.mark.parametrize("switched_request", [GEMINI_CONNECTOR], indirect=True)
@pytest.mark.parametrize("gemini_template", [None, "relay"], indirect=True)
async def test_gemini_names_only_what_its_turn_loses(gemini_template, switched_request):  # noqa: F811
    request, quote, *_ = gemini_template
    relay = "mcp_server:linear" not in quote.declared_drops
    await _one_reading(request, quote, switched_request, relay=relay)
    # Its large default skill (fonts, images) uploads: only the unseeded built-ins are lost.
    skills = {d for d in quote.declared_drops if d.startswith("skill:")}
    assert skills == UNSEEDED_BUILT_INS, quote.declared_drops
    # Web search maps to Google Search; Daimon's own web_fetch carries fetch.
    assert "builtin_tool:web_search" not in quote.declared_drops
    assert "builtin_tool:web_fetch" not in quote.declared_drops


@pytest.mark.parametrize("switched_request", [OPENAI_AGENT], indirect=True)
@pytest.mark.parametrize("openai_template", [{}, {"relay": True}], indirect=True)
async def test_openai_names_only_what_its_turn_loses(openai_template, switched_request):  # noqa: F811
    request, quote, *_ = openai_template
    relay = "mcp_server:linear" not in quote.declared_drops
    # Deliberate: an operator's own OpenAI environment (`environment_id`) is served as
    # it is, so the recorded source's packages are a loss there. A tenant's own default
    # environment carries them (`test_template_environment`).
    await _one_reading(request, quote, switched_request, relay=relay, finer=("installed_packages",))


def _cases(base, provider: int):
    return [(dict(base, environment=env), cases[provider]) for env, *cases in ENVIRONMENTS.values()]


@pytest.mark.parametrize(
    "switched_request,finer",
    _cases(GEMINI_CONNECTOR, 0),
    ids=list(ENVIRONMENTS),
    indirect=["switched_request"],
)
async def test_gemini_environment_losses(gemini_template, switched_request, finer):  # noqa: F811
    """Preview, card, consent and preparation name the same environment losses on Gemini."""
    request, quote, *_ = gemini_template
    await _one_reading(request, quote, switched_request, relay=False, finer=finer)


@pytest.mark.parametrize(
    "switched_request,finer",
    _cases(OPENAI_AGENT, 1),
    ids=list(ENVIRONMENTS),
    indirect=["switched_request"],
)
async def test_openai_environment_losses(openai_template, switched_request, finer):  # noqa: F811
    """Preview, card, consent and preparation name the same environment losses on OpenAI."""
    request, quote, *_ = openai_template
    await _one_reading(request, quote, switched_request, relay=False, finer=finer)


#: A record lists Daimon's server, as the seeded agent does, beside its connector.
RECORD = {
    **OPENAI_AGENT,
    "record": True,
    "mcp_servers": [
        {"type": "url", "name": "daimon-mcp", "url": "https://mcp.invalid/mcp"},
        *OPENAI_AGENT["mcp_servers"],
    ],
}


@pytest.mark.parametrize("switched_request", [RECORD], indirect=True)
@pytest.mark.parametrize("openai_template", [{}, {"relay": True}], indirect=True)
async def test_a_record_names_its_connector_as_a_managed_agents_agent_would(
    openai_template,  # noqa: F811
    switched_request,
):
    """A record converted with a public connector keeps it on its switch: named as lost,
    since a record holds no toolset to relay it by, never silently dropped."""
    request, quote, *_ = openai_template
    assert request.admission.agent.id.startswith("dm_agent_"), "the source is a Daimon record"
    assert "mcp_server:linear" in quote.declared_drops, quote.declared_drops
    await _one_reading(
        request,
        quote,
        switched_request,
        relay=False,
        finer=("installed_packages",),
        built_ins=False,
    )


def _self_hosted(base, *servers):
    """`base`'s agent as a self-hosted record. `servers`: as the defaults seed one; `init` and
    `agents convert` list none, and its host mounts Daimon's all the same."""
    return {**base, "record": True, "record_provider": "selfhosted", "mcp_servers": list(servers)}


DAIMON = RECORD["mcp_servers"][0]


@pytest.mark.parametrize(
    "switched_request",
    [_self_hosted(OPENAI_AGENT, DAIMON), _self_hosted(OPENAI_AGENT)],
    ids=["seeded", "init"],
    indirect=True,
)
async def test_a_self_hosted_agent_moved_to_openai_keeps_its_tools_and_memory(
    openai_template,  # noqa: F811
    switched_request,
):
    """A self-hosted agent is a source like any other: a switch names what the provider can't
    carry, never its tools, memory or Daimon's server whole."""
    request, quote, *_ = openai_template
    assert request.admission.agent.id.startswith("sh_agent_")
    await _one_reading(
        request,
        quote,
        switched_request,
        relay=True,
        finer=("installed_packages",),
        built_ins=False,
    )


@pytest.mark.parametrize(
    "switched_request",
    [_self_hosted(GEMINI_CONNECTOR, DAIMON), _self_hosted(GEMINI_CONNECTOR)],
    ids=["seeded", "init"],
    indirect=True,
)
async def test_a_self_hosted_agent_moved_to_gemini_keeps_its_tools_and_memory(
    gemini_template,  # noqa: F811
    switched_request,
):
    request, quote, *_ = gemini_template
    assert request.admission.agent.id.startswith("sh_agent_")
    await _one_reading(request, quote, switched_request, relay=True, built_ins=False)
