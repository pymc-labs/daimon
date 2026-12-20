"""The operator's live probe, offline: its refusals and pure checks. It never calls a provider."""

from __future__ import annotations

import re
from datetime import UTC, datetime

import pytest
from mux.drivers.selfhosted.wire import ModelEntry, ModelPrice
from mux.testing.harness_conformance import live_probe
from mux.testing.harness_conformance.live_probe import (
    ProbeRefused,
    cost_floor_problem,
    minimal_pdf,
    selected_provider,
    usage_problems,
)


def entry(source: str = "reported", web_search: str | None = "0.01") -> ModelEntry:
    price = ModelPrice(source=source, as_of=datetime(2026, 1, 1, tzinfo=UTC), web_search=web_search)  # type: ignore[arg-type]
    return ModelEntry(id="gw/m", provider="gw", name="m", price=price)


@pytest.mark.parametrize(
    "environ", [{}, {"HARNESS_LIVE_PROBE": " "}, {"HARNESS_LIVE_PROBE": "openai"}]
)
def test_the_probe_refuses_without_a_provider_or_for_the_fixed_probe(
    environ: dict[str, str],
) -> None:
    with pytest.raises(ProbeRefused):
        selected_provider(environ)


def test_the_probe_runs_for_a_named_provider() -> None:
    assert selected_provider({"HARNESS_LIVE_PROBE": "gw"}) == "gw"


def test_main_exits_before_any_request_when_not_asked_for(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HARNESS_LIVE_PROBE", raising=False)
    with pytest.raises(SystemExit, match="HARNESS_LIVE_PROBE"):
        live_probe.main(["--harness-url", "http://127.0.0.1:9", "--model", "m"])


def test_minimal_pdf_has_a_consistent_cross_reference_table() -> None:
    data = minimal_pdf("WORD123")
    assert data.startswith(b"%PDF-1.4") and b"(WORD123) Tj" in data
    start = int(re.search(rb"startxref\n(\d+)", data).group(1))  # type: ignore[union-attr]
    assert data[start:].startswith(b"xref")
    offsets = re.findall(rb"(\d{10}) 00000 n", data)
    for number, offset in enumerate(offsets, start=1):
        assert data[int(offset) :].startswith(b"%d 0 obj" % number)


def test_usage_checks_name_what_is_missing() -> None:
    good = {
        "model": "gw/m",
        "input_tokens": 5,
        "output_tokens": 2,
        "cost_usd": "0.01",
        "generation_id": "gen-1",
    }
    assert usage_problems(good, "gw/m", entry()) == []
    bad = {**good, "cost_usd": None, "output_tokens": 0}
    problems = usage_problems(bad, "gw/m", entry())
    assert any("output_tokens" in p for p in problems) and any("cost_usd" in p for p in problems)
    assert usage_problems(bad | {"model": "other"}, "gw/m", entry("table"))[0].startswith(
        "usage names"
    )


def test_cost_must_cover_the_searches_at_the_listed_price() -> None:
    usages = [{"web_searches": 2, "cost_usd": "0.015"}]
    assert "below" in cost_floor_problem(usages, entry())
    assert cost_floor_problem([{"web_searches": 2, "cost_usd": "0.02"}], entry()) == ""
    assert cost_floor_problem(usages, entry(web_search=None)) == ""
    assert cost_floor_problem([{"web_searches": 2, "cost_usd": None}], entry()) == ""
