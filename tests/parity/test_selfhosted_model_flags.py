"""Executable record: a self-hosted model's effort, web search and input follow its catalog entry.

Every path that picks an effort asks the entry (`pickable_efforts`), and a turn reads what its
model can take from the admission snapshot, never the live catalog.
"""

from __future__ import annotations

import ast
import uuid
from collections import Counter
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from daimon.core.pricing import ProviderPrice, WebSearchPrice
from daimon.core.selfhosted_models import (
    ModelOffer,
    OfferedModel,
    SelfhostedOffer,
    pickable_efforts,
)
from daimon.core.selfhosted_usage import SelfhostedTariff
from daimon.core.stores.domain import SelfHostedSetupRow, TenantBackendPolicy
from mux.drivers.selfhosted import ModelAbilities

ROOT = Path(__file__).resolve().parents[2]
# Loop-level effort lists: path -> (calls, why none of them decides a self-hosted pick).
LOOP_LEVEL: dict[str, tuple[int, str]] = {
    "packages/core/daimon/core/agent_catalog.py": (1, "the static catalog, no self-hosted entry"),
    "packages/core/daimon/core/channel_backend.py": (1, "a Claude agent's carried effort"),
    "packages/core/daimon/core/thread_models.py": (1, "fixed backends; `thread_efforts` first"),
    "packages/core/daimon/core/selfhosted_models.py": (1, "`pickable_efforts` for fixed backends"),
    "packages/core/daimon/core/agent_changes.py": (2, "an edited draft; the write is refused"),
}


def _calls(path: Path) -> list[ast.Call]:
    return [n for n in ast.walk(ast.parse(path.read_text(), str(path))) if isinstance(n, ast.Call)]


def _name(call: ast.Call) -> str | None:
    func = call.func
    return func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)


def test_efforts_are_listed_by_the_model_not_the_loop_outside_the_known_paths() -> None:
    found: Counter[str] = Counter()
    roots = [ROOT / "packages/core/daimon", *sorted((ROOT / "packages/adapters").glob("*/daimon"))]
    for root in roots:
        for path in sorted(root.rglob("*.py")):
            count = sum(_name(call) == "provider_efforts" for call in _calls(path))
            if count:
                found[path.relative_to(ROOT).as_posix()] = count
    expected = {rel: count for rel, (count, _) in LOOP_LEVEL.items()}
    assert dict(found) == expected, (
        "A loop-level effort list is read on a new path: ask the model's entry with "
        f"`pickable_efforts` (or `AgentBackendService.efforts`) instead. Now: {dict(found)}"
    )


def test_a_turn_sends_web_search_only_when_its_model_takes_it() -> None:
    calls = _calls(ROOT / "packages/mux/mux/drivers/selfhosted/events.py")
    searched = [
        (call, keyword.value)
        for call in calls
        for keyword in call.keywords
        if keyword.arg == "web_search"
    ]
    assert len(searched) == 1 and _name(searched[0][0]) == "TurnRequest"
    names = {n.id for n in ast.walk(searched[0][1]) if isinstance(n, ast.Name)}
    assert "can" in names, "the request's web_search reads the model's abilities"


def _model(supports: set[str], input_kinds: set[str], *, search_price: bool) -> OfferedModel:
    return OfferedModel(
        id="gateway/m",
        name="M",
        provider="gateway",
        context_window=None,
        max_output_tokens=None,
        input=frozenset(input_kinds),
        supports=frozenset(supports),
        price=ProviderPrice(
            provider="selfhosted",
            model="gateway/m",
            checked_on=date(2026, 12, 17),
            input=Decimal(1),
            output=Decimal(2),
            cache_read=Decimal(0),
            web_search=WebSearchPrice(usd=Decimal("0.01")) if search_price else None,
        ),
        request_usd=Decimal(0),
        price_source="reported",
        fetched_at=datetime(2026, 12, 17, tzinfo=UTC),
    )


@pytest.mark.parametrize("effort", [False, True])
@pytest.mark.parametrize("search", ["none", "unpriced", "priced"])
@pytest.mark.parametrize("input_kinds", [{"text"}, {"text", "image"}, {"text", "image", "video"}])
def test_picks_and_turn_options_all_follow_the_catalog_entry(
    effort: bool, search: str, input_kinds: set[str]
) -> None:
    supports = {"tools"}
    if effort:
        supports.add("effort")
    if search != "none":
        supports.add("web_search")
    model = _model(supports, input_kinds, search_price=search == "priced")
    setup = SelfHostedSetupRow(
        tenant_id=uuid.uuid4(),
        environment_id="sh_env_a",
        agent_id="sh_agent_a",
        harness_origin="https://harness.example",
        auth_ref="TOKEN",
        default_model=model.id,
    )
    offer = ModelOffer(
        TenantBackendPolicy(
            tenant_id=setup.tenant_id, revision="1", enabled_backends=("anthropic", "selfhosted")
        ),
        SelfhostedOffer(setup, (model,)),
    )
    levels = pickable_efforts(offer, "selfhosted", model.id)
    can = SelfhostedTariff.offered(model, setup).abilities()

    assert levels == (("low", "medium", "high") if effort else ())
    assert can == ModelAbilities(
        effort=effort, web_search=search == "priced", input=frozenset(input_kinds)
    )
    assert pickable_efforts(offer, "selfhosted", "gateway/other") == ()
    assert pickable_efforts(None, "selfhosted", model.id) == ()


def _cells(label: str) -> list[str]:
    docs = ROOT / "docs" / "providers.md"
    row = next(line for line in docs.read_text().splitlines() if line.startswith(f"| {label} |"))
    return [cell.strip() for cell in row.strip("|").split("|")]


def test_the_provider_guide_says_a_self_hosted_model_lists_its_effort_and_search() -> None:
    assert _cells("Reasoning effort")[4] == "Low, medium, high, if the model lists it"
    assert _cells("Web search")[4] == (
        "Where the model's gateway has a search tool, which the model lists show; Daimon runs "
        "none of its own; unattended, only in routines with sandbox tools"
    )


@pytest.mark.parametrize("builtins", [False, True])
@pytest.mark.parametrize("unattended", [False, True])
@pytest.mark.parametrize("listed", [False, True])
@pytest.mark.parametrize("wanted", [False, True])
def test_the_sources_note_follows_what_a_self_hosted_reply_sends(
    wanted: bool, listed: bool, unattended: bool, builtins: bool
) -> None:
    """An unattended reply searches only where its entry point keeps built-ins on (a routine
    an admin opted in); an agent that wants search and gets none is told why."""
    from types import SimpleNamespace

    from daimon.core.turn.run import _web_search_sources  # pyright: ignore[reportPrivateUsage]
    from daimon.core.turn.selfhosted_host import SelfHostedHostRuntime
    from daimon.core.turn.web_search_sources import (
        search_off_block,
        selfhosted_searches,
        sources_block,
    )

    runtime = object.__new__(SelfHostedHostRuntime)
    # The reply asks for search when the agent wants it and its model lists it with a price.
    object.__setattr__(runtime, "web_search", wanted and listed)

    def dump(mode: str) -> dict[str, str]:
        return {"type": "agent_toolset_20260401"} if wanted else {"type": "custom"}

    tools = [SimpleNamespace(model_dump=dump)]
    prepared = SimpleNamespace(
        runtime=runtime,
        _native_spec=None,
        admission=SimpleNamespace(agent=SimpleNamespace(tools=tools), toolset=None),
    )
    sends = selfhosted_searches(asked=wanted and listed, unattended=unattended, builtins=builtins)
    assert sends is (wanted and listed and (builtins or not unattended))
    note = _web_search_sources(prepared, unattended=unattended, builtins=builtins)  # pyright: ignore[reportArgumentType]
    expected: str = (
        ""
        if not wanted
        else search_off_block("model")
        if not listed
        else sources_block()
        if sends
        else search_off_block("unattended")
    )
    assert note == expected
