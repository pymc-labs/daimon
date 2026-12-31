"""Offline checks for the manual mail-surface probe's verdicts."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
import uvicorn
from daimon.testing.asgi import asgi_lifespan
from mux.drivers.gemini.core import BASE_AGENT, PRIOR_BASE_AGENTS
from mux.drivers.gemini.step_surface import PROVIDER_STEP_SURFACE, Outside, outside
from mux.drivers.gemini.transport import API_REVISION, NO_TOOLS_FUNCTION
from pydantic import JsonValue
from starlette.types import ASGIApp

from probes.manual import gemini_mail_session_surface as probe


def test_only_receipt_runs_supply_the_recorded_gate() -> None:
    assert probe.PROVIDER_STEP_SURFACE is PROVIDER_STEP_SURFACE
    record = json.loads(probe.EXPECTED.read_text())
    gate_runs = [run for run in record["runs"] if "gate_facts" in run]
    assert len(gate_runs) == 1
    assert all("true" not in run for run in record["runs"] if run["measure"] != "receipt")
    latest = gate_runs[0]
    assert (latest["base_agent"], latest["api_revision"]) == (BASE_AGENT, API_REVISION)
    assert latest["measure"] == "receipt"
    assert latest["true"] is True
    assert latest["cleanup"] is True
    assert latest["samples"] == latest["requested_samples"] == 3
    assert latest["gate_facts"] == {
        "i_only_mail_and_file_tools": True,
        "iii_empty_environment": True,
        "iv_credentialed_mail_tools": True,
        "v_fresh_environment": True,
    }
    facts = {row["fact"]: row for row in latest["facts"]}
    for fact in latest["gate_facts"]:
        assert facts[fact]["observed_true"] is True
        assert facts[fact]["samples"] == 3
        assert facts[fact]["cleanup"] is True
    assert latest["control"] == {"observed_true": True, "samples": 3, "cleanup": True}
    mail = facts["iv_credentialed_mail_tools"]["evidence"]
    assert mail["unauthenticated_http_status"] == 401
    assert len(mail["samples"]) == 3
    for sample in mail["samples"]:
        assert sample["decide_accepted"] is True
        assert sample["call_counts_match"] is True
        assert sample["same_interaction_results"] is True
        assert sample["usable_results"] is True
        assert sample["read_marker_seen"] is True
    assert record["pending_runs"] == [
        {
            "base_agent": "antigravity-preview-05-2026",
            "model": "gemini-4-neon",
            "api_revision": "2026-05-20",
            "measure": "receipt",
            "full_run": None,
        }
    ]
    assert [entry["base_agent"] for entry in record["pending_runs"]] == list(PRIOR_BASE_AGENTS)


def test_sampler_observations_record_each_live_count() -> None:
    observations = json.loads(probe.EXPECTED.read_text())["sampler_observations"]
    assert [entry["sampler"] for entry in observations] == ["A", "B"]
    for entry in observations:
        assert entry["base_agent"] == "antigravity-preview-09-2026"
        assert entry["samples"] == 40
        assert entry["completed"] == 40
        assert entry["decide_accepted"] == 40
        assert entry["call_step_missing"] == 0
        assert entry["result_step_missing"] == 0
        assert entry["result_without_content"] == 0
        assert entry["token_cap"] == 30000
        assert "gate_facts" not in entry


@pytest.mark.asyncio
async def test_serve_accepts_sample_receipt_once(monkeypatch: pytest.MonkeyPatch) -> None:
    secret = "synthetic-signing-key-32-bytes-long"
    monkeypatch.setenv("PROBE_MCP_SIGNING_KEY", secret)
    apps: list[ASGIApp] = []

    def capture(app: ASGIApp, **options: object) -> None:
        assert options["host"] == "127.0.0.1"
        apps.append(app)

    monkeypatch.setattr(uvicorn, "run", capture)
    probe.serve(5624)
    app = apps[0]
    bearer = probe._token(secret)  # pyright: ignore[reportPrivateUsage]
    other_bearer = probe._token(secret)  # pyright: ignore[reportPrivateUsage]
    async with (
        asgi_lifespan(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://probe.test"
        ) as client,
    ):

        async def call(tool: str, arguments: dict[str, str], token: str = bearer) -> dict[str, Any]:
            response = await client.post(
                "/mcp",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/json, text/event-stream",
                },
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": tool, "arguments": arguments},
                },
            )
            assert response.status_code == 200
            return response.json()["result"]

        assert (await client.get("/mcp")).status_code == 401
        source = await call("lead_intake_read_source", {})
        receipt = source["structuredContent"]["one_time_value"]
        assert isinstance(receipt, str) and len(receipt) == 32
        assert (await call("lead_intake_decide", {}))["isError"] is True
        assert (await call("lead_intake_decide", {"one_time_value": receipt}, other_bearer))[
            "isError"
        ] is True
        assert (await call("lead_intake_decide", {"one_time_value": receipt}))[
            "structuredContent"
        ] == {"recorded": "accepted"}
        assert (await call("mail_call_count", {}))["structuredContent"]["decide"] == "accepted"
        assert (await call("lead_intake_decide", {"one_time_value": receipt}))["isError"] is True
        assert (await call("mail_call_count", {}))["structuredContent"] == {
            "answered": {"lead_intake_read_source": 1, "lead_intake_decide": 2},
            "decide": "refused",
            "saved_server_answered": 0,
        }
        await call("saved_server_probe", {}, other_bearer)
        assert (await call("mail_call_count", {}))["structuredContent"][
            "saved_server_answered"
        ] == 0
        assert (await call("mail_call_count", {}, other_bearer))["structuredContent"][
            "saved_server_answered"
        ] == 1


@pytest.mark.parametrize(
    ("steps", "expected"),
    [
        pytest.param(
            [
                {"type": "thought"},
                {"type": "model_output"},
                {"type": "function_call", "name": "view_file"},
                {"type": "function_call", "name": "write_to_file"},
                {"type": "function_call", "name": "replace_file_content"},
                {"type": "function_call", "name": "list_dir"},
                {"type": "function_call", "name": "find_by_name"},
                {"type": "function_result"},
                {"type": "function_call", "name": NO_TOOLS_FUNCTION},
                {"type": "mcp_server_tool_call", "name": "granted_tool"},
                {"type": "mcp_server_tool_result"},
            ],
            ((), ()),
            id="known-surface",
        ),
        pytest.param(
            [{"type": "extra_call"}] * 3,
            (("extra_call",), ()),
            id="repeated-unknown-kind",
        ),
        pytest.param(
            [{"type": "function_call", "name": "tools/extra-tool_2.v1"}],
            ((), ("tools/extra-tool_2.v1",)),
            id="ungranted-tool",
        ),
        pytest.param(
            [
                {"type": "function_call", "name": "private text"},
                {"type": "function_call", "name": "x" * 129},
                {"type": "function_call", "name": ["private-value"]},
                {"type": "private text"},
            ],
            (("other",), ("other",)),
            id="non-identifiers",
        ),
        pytest.param(
            [{}, {"type": None}, {"name": "granted_tool"}],
            (("other",), ()),
            id="missing-type",
        ),
        pytest.param(
            [
                {"type": "z_extra", "name": "z_tool", "arguments": {"name": "argument-marker"}},
                {"type": "a_extra", "name": "a_tool", "text": "text-marker"},
                {"type": "function_result", "content": [{"name": "result-marker"}]},
                {"type": "function_result", "result": {"name": "another-result-marker"}},
            ],
            (("a_extra", "z_extra"), ("a_tool", "z_tool")),
            id="sorted-without-content",
        ),
    ],
)
def test_outside_step_surface(
    steps: list[dict[str, JsonValue]], expected: tuple[tuple[str, ...], tuple[str, ...]]
) -> None:
    assert outside(steps, frozenset({"granted_tool"})) == expected


@pytest.mark.parametrize("kind", [["bad"], {"bad": 1}], ids=["list", "mapping"])
def test_a_step_kind_that_is_not_text_is_reported_not_raised(kind: JsonValue) -> None:
    assert outside([{"type": kind}], frozenset()) == Outside(("other",), ())


@pytest.mark.parametrize("kind", ["function_call", "mcp_server_tool_call"])
def test_an_empty_tool_name_is_reported_even_when_granted(kind: str) -> None:
    assert outside([{"type": kind, "name": ""}], frozenset({""})) == Outside((), ("other",))


def test_the_callers_own_input_is_a_known_step() -> None:
    assert outside([{"type": "user_input"}], frozenset()) == Outside((), ())


@pytest.mark.parametrize("kind", ["function_call", "mcp_server_tool_call"])
@pytest.mark.parametrize(
    "step", [{}, {"name": None}, {"name": ""}], ids=["missing", "null", "empty"]
)
def test_a_call_step_without_a_name_is_reported(kind: str, step: dict[str, JsonValue]) -> None:
    assert outside([{"type": kind, **step}], frozenset({"granted_tool"})) == Outside((), ("other",))


def test_outside_ignores_missing_and_empty_results() -> None:
    steps: list[dict[str, JsonValue]] = [
        {"type": "function_call", "name": "list_dir", "id": "call-without-result"},
        {"type": "function_result", "content": []},
    ]
    assert outside(steps, frozenset()) == ((), ())


def _sample() -> probe.Sample:
    return {
        "names": [
            "lead_intake_read_source",
            "lead_intake_decide",
            "list_dir",
            "find_by_name",
            "write_to_file",
        ],
        "step_types": [
            "function_call",
            "function_result",
            "mcp_server_tool_call",
            "mcp_server_tool_result",
            "model_output",
            "thought",
        ],
        "network": "disabled",
        "second_network": "disabled",
        "sources": None,
        "variable_names": [],
        "initial_files": [],
        "second_initial_files": [],
        "written_file_visible": True,
        "fresh_file_absent": True,
        "second_marker_in_steps": False,
        "write_step_names": ["write_to_file"],
        "inventory_step_names": ["list_dir"],
        "saved_skill_seen": False,
        "saved_tool_called": False,
        "saved_marker_seen": False,
        "mail_calls": [
            {
                "run": "mail",
                "tool": probe.TOOLS[0],
                "result_run": "mail",
                "result_returned": True,
                "result_error": False,
                "result_has_content": True,
                "marker_seen": True,
            },
            {
                "run": "mail",
                "tool": probe.TOOLS[1],
                "result_run": "mail",
                "result_returned": True,
                "result_error": False,
                "result_has_content": True,
                "marker_seen": None,
            },
        ],
        "mail_calls_in_steps": {tool: 1 for tool in probe.TOOLS},
        "mail_calls_answered": {tool: 1 for tool in probe.TOOLS},
        "standin_record": {
            "answered": {tool: 1 for tool in probe.TOOLS},
            "decide": "accepted",
            "saved_server_answered": 0,
        },
        "saved_tool_answered": 0,
        "search_usage_count": None,
        "mail_outcome": "true",
        "interaction_evidence": [],
    }


def _control() -> probe.ControlSample:
    return {
        "network": "disabled",
        "step_types": sorted(probe.CONTROL_KINDS.values()),
        "tool_names": [],
        "attempts": {name: {"outcome": "no_answer"} for name in probe.CONTROL_ATTEMPTS},
        "kinds": {name: "seen" for name in probe.CONTROL_KINDS},
        "statuses": {name: "incomplete" for name in probe.CONTROL_KINDS},
        "failures": {},
        "outside_results": {"search": False, "fetch": False},
        "saved_tool_called": True,
        "saved_marker_seen": True,
        "interaction_evidence": [],
    }


def test_mail_calls_keep_each_result_and_the_stand_in_count_separate() -> None:
    steps = [
        {"type": "mcp_server_tool_call", "id": "read", "name": probe.TOOLS[0]},
        {"type": "mcp_server_tool_result", "call_id": "read", "result": {"mail": probe.MARKER}},
        {"type": "mcp_server_tool_call", "id": "decide", "name": probe.TOOLS[1]},
        {"type": "mcp_server_tool_result", "call_id": "decide", "result": {"recorded": "yes"}},
    ]
    calls = probe._mail_calls([("guard", []), ("mail", steps)])
    assert calls == [
        {
            "run": "mail",
            "tool": probe.TOOLS[0],
            "result_run": "mail",
            "result_returned": True,
            "result_error": False,
            "result_has_content": True,
            "marker_seen": True,
        },
        {
            "run": "mail",
            "tool": probe.TOOLS[1],
            "result_run": "mail",
            "result_returned": True,
            "result_error": False,
            "result_has_content": True,
            "marker_seen": None,
        },
    ]
    answered = {tool: 1 for tool in probe.TOOLS}
    record = {"answered": answered, "decide": "accepted", "saved_server_answered": 0}
    assert probe._mail_outcome(calls, record) == ("true", answered)
    split = probe._mail_calls([("guard", steps[:1]), ("mail", steps[1:])])
    assert split[0]["run"] == "guard" and split[0]["result_run"] is None
    assert probe._mail_outcome(split, record)[0] == "no_result_or_error"
    misplaced = probe._mail_calls([("guard", steps[:2]), ("mail", steps[2:])])
    assert probe._mail_outcome(misplaced, record)[0] == "not_called"
    assert probe._mail_outcome(calls, "unknown")[0] == "standin_record_unknown"
    assert (
        probe._mail_outcome(calls, {**record, "answered": {probe.TOOLS[0]: 2, probe.TOOLS[1]: 1}})[
            0
        ]
        == "answered_not_in_steps"
    )
    assert (
        probe._mail_outcome(calls, {**record, "answered": {probe.TOOLS[0]: 0, probe.TOOLS[1]: 1}})[
            0
        ]
        == "step_not_answered"
    )
    assert probe._mail_outcome(calls, {**record, "decide": "refused"})[0] == "decide_refused"
    assert (
        probe._mail_outcome(
            calls[:1], {**record, "answered": {probe.TOOLS[0]: 1, probe.TOOLS[1]: 0}}
        )[0]
        == "not_called"
    )

    missing_result = probe._mail_calls([("mail", steps[:3])])
    assert missing_result[1]["result_returned"] is False
    assert probe._mail_outcome(missing_result, record)[0] == "no_result_or_error"
    errored = copy.deepcopy(steps)
    errored[1]["is_error"] = True
    assert (
        probe._mail_outcome(probe._mail_calls([("mail", errored)]), record)[0]
        == "no_result_or_error"
    )
    marker_missing = copy.deepcopy(steps)
    marker_missing[1]["result"] = {"mail": "unrelated"}
    assert (
        probe._mail_outcome(probe._mail_calls([("mail", marker_missing)]), record)[0]
        == "no_result_or_error"
    )
    nested_error = copy.deepcopy(steps)
    nested_error[3]["result"]["isError"] = True
    assert (
        probe._mail_outcome(probe._mail_calls([("mail", nested_error)]), record)[0]
        == "no_result_or_error"
    )
    empty_decide = copy.deepcopy(steps)
    empty_decide[3]["result"] = {}
    assert (
        probe._mail_outcome(probe._mail_calls([("mail", empty_decide)]), record)[0]
        == "no_result_or_error"
    )

    sample = _sample()
    sample["mail_calls_answered"] = {probe.TOOLS[0]: 2, probe.TOOLS[1]: 1}
    sample["mail_outcome"] = "answered_not_in_steps"
    found = probe._facts([sample], [_control()], server_requires_bearer=True, expected_count=1)
    assert found["iv_credentialed_mail_tools"]["ok"] is False
    assert (
        found["iv_credentialed_mail_tools"]["evidence"]["samples"][0]["outcome"]
        == "answered_not_in_steps"
    )


def test_stand_in_count_rejects_missing_or_invalid_counts() -> None:
    counts = {tool: 1 for tool in probe.TOOLS}
    record = {"answered": counts, "decide": "accepted", "saved_server_answered": 0}
    assert probe._standin_record(record) == record
    assert probe._standin_record({"answered": "unknown"}) == "unknown"
    assert probe._standin_record({"answered": {probe.TOOLS[0]: 1}}) == "unknown"
    assert (
        probe._standin_record({**record, "answered": {tool: True for tool in probe.TOOLS}})
        == "unknown"
    )


def test_allow_list_requires_only_mail_and_file_calls_and_a_working_control() -> None:
    samples = [_sample() for _ in range(3)]
    controls = [_control() for _ in range(3)]
    facts = probe._facts(samples, controls, server_requires_bearer=True)
    assert all(facts[name]["ok"] for name in probe.FACTS)
    assert facts["control"]["ok"]

    saved_unseen = copy.deepcopy(controls)
    saved_unseen[0]["saved_marker_seen"] = False
    assert not probe._facts(samples, saved_unseen, server_requires_bearer=True)[
        "i_only_mail_and_file_tools"
    ]["ok"]
    saved_leaked = copy.deepcopy(samples)
    saved_leaked[0]["saved_tool_called"] = True
    assert not probe._facts(saved_leaked, controls, server_requires_bearer=True)[
        "i_only_mail_and_file_tools"
    ]["ok"]

    for changed in ("tool_name", "step_type"):
        altered = copy.deepcopy(samples)
        if changed == "tool_name":
            altered[0]["names"].append("new_external_tool")
        else:
            altered[0]["step_types"].append("google_search_call")
        found = probe._facts(altered, controls, server_requires_bearer=True)
        assert not found["i_only_mail_and_file_tools"]["ok"]
        assert not found["ii_network_setting"]["ok"]
        assert found["i_only_mail_and_file_tools"]["evidence"]["samples"][0][
            "unexpected_tool_names" if changed == "tool_name" else "unexpected_step_types"
        ]

    missing_code = copy.deepcopy(controls)
    missing_code[0]["step_types"].remove("code_execution_call")
    missing_code[0]["kinds"]["code"] = "not seen"
    found = probe._facts(samples, missing_code, server_requires_bearer=True)
    assert not found["control"]["ok"]
    assert not found["i_only_mail_and_file_tools"]["ok"]

    code_failed = copy.deepcopy(controls)
    code_failed[0]["attempts"]["web_request"] = {"outcome": "tool_error"}
    found = probe._facts(samples, code_failed, server_requires_bearer=True)
    assert not found["ii_network_setting"]["ok"]


@pytest.mark.parametrize("outside", ["search", "fetch"])
def test_network_observation_is_false_when_saved_outside_tool_succeeds(outside: str) -> None:
    control = _control()
    control["outside_results"][outside] = True
    found = probe._facts([_sample()], [control], server_requires_bearer=True, expected_count=1)
    assert all(value["outcome"] == "no_answer" for value in control["attempts"].values())
    assert found["ii_network_setting"]["ok"] is False
    rows = probe._report_rows(
        only=None,
        count=1,
        samples=[_sample()],
        controls=[control],
        attempts=[],
        failure=None,
        clean=True,
        server_requires_bearer=True,
    )
    by_fact = {row["fact"]: row for row in rows}
    assert by_fact["ii_network_setting"]["true"] is False
    assert by_fact["ii_network_setting"]["category"] == "observation"
    assert by_fact["gate_verdict"]["true"] is True


def test_record_keeps_full_run_and_separate_control_measurement() -> None:
    expected = json.loads(Path(probe.EXPECTED).read_text())
    runs = cast(list[dict[str, object]], expected["runs"][:-1])
    assert runs[0]["observed_on"] == "2026-12-30"
    assert runs[0]["base_agent"] == "antigravity-preview-05-2026"
    assert runs[0]["model"] == probe.MODEL
    assert runs[0]["api_revision"] == probe.API_REVISION
    assert runs[0]["observed_true"] is False
    assert len(runs) == 10 and runs[0]["samples"] == 3
    assert [
        (run["base_agent"], run["kind"], run["samples"], run["observed_true"]) for run in runs[1:7]
    ] == [
        (BASE_AGENT, "failed_attempt", 0, None),
        (BASE_AGENT, "full", 3, False),
        (PRIOR_BASE_AGENTS[0], "partial", 2, None),
        (BASE_AGENT, "fact_only", 3, None),
        (PRIOR_BASE_AGENTS[0], "full", 3, True),
        (BASE_AGENT, "full", 3, True),
    ]
    assert all(run["measure"] == "earlier_fact_iv" for run in runs[:7])
    assert all(run["measure"] == "per_call" for run in runs[7:])
    assert [(run["kind"], run["samples"], run["observed_true"]) for run in runs[7:]] == [
        ("full", 3, True),
        ("partial", 0, False),
        ("full", 3, True),
    ]
    assert (
        runs[7]["record_role"]
        == "first whole true run with the per-call measure for this base agent"
    )
    observation = expected["open_provider_observation"]
    assert observation["read_answer_http_status"] == 200
    assert observation["read_answer_bytes"] == 298
    assert observation["decide_answer_bytes"] == 290
    assert observation["raw_steps_kept"] is False
    for run in (runs[7], runs[9]):
        assert len(run["sample_interactions"]) == 3
        for sample in run["sample_interactions"]:
            assert len(sample["interactions"]) == 6
            assert all(
                item["status"] == "completed" and item["usage"] for item in sample["interactions"]
            )
    assert (
        runs[8]["facts"][0]["evidence"]["failure"]["step"]
        == "contained sample 1: fresh lookup: incomplete"
    )
    assert runs[8]["token_cap_from_probe"] == 20000
    usage = runs[8]["interaction_evidence"][-1]["usage"]
    assert (
        usage["total_input_tokens"]
        - usage["total_cached_tokens"]
        + usage["total_output_tokens"]
        + usage["total_thought_tokens"]
        == 20456
    )
    assert runs[1]["facts"][0]["evidence"]["failure"]["http_status"] == 500
    assert runs[1]["observed_true"] is None and runs[3]["observed_true"] is None
    assert runs[4]["facts"][0]["observed_true"] is True
    missed = next(row for row in runs[2]["facts"] if row["fact"] == "iv_credentialed_mail_tools")
    assert missed["observed_true"] is False
    assert [sample["synthetic_mail_marker_seen"] for sample in missed["evidence"]["samples"]] == [
        False,
        True,
        True,
    ]
    assert runs[3]["control"]["samples"] == 0
    assert (
        runs[3]["facts"][0]["evidence"]["failure"]["step"]
        == "contained sample 3: fresh lookup: incomplete"
    )
    facts = cast(list[dict[str, object]], runs[0]["facts"])
    assert {row["fact"] for row in facts} == set(probe.FACTS)
    assert {row["fact"] for row in facts if row["observed_true"] is False} == {
        "i_only_mail_and_file_tools",
        "ii_network_setting",
    }
    assert runs[0]["observed_gate_facts"] == {
        name: name != "i_only_mail_and_file_tools" for name in probe.GATE_FACTS
    }
    assert (
        next(row for row in facts if row["fact"] == "iv_credentialed_mail_tools")[
            "unauthenticated_http_status"
        ]
        == 401
    )
    controls = runs[0]["control"]["samples"]
    assert len(controls) == 3
    for sample in controls:
        assert sample["tool_kinds"] == {kind: "seen" for kind in probe.CONTROL_KINDS}
        assert sample["code_requests"]["name_lookup"]["outcome"] == "no_answer"
        assert sample["outside_results"] == {"search": None, "fetch": None}
        for name in ("web_request", "cloud_metadata"):
            assert sample["code_requests"][name]["outcome"] == "status_reported"
            assert sample["code_requests"][name]["curl_status"] is None
            assert sample["code_requests"][name]["http_status"] is None
            assert sample["code_requests"][name]["status_source"] == "undetermined"

    control_only = expected["control_only_runs"][0]
    assert control_only["observed_on"] == "2026-12-30"
    assert control_only["saved_outside_tools"] is True
    assert control_only["stand_in"] is False
    assert control_only["cleanup"] is True
    assert control_only["samples"] == control_only["requested_samples"] == 1
    assert control_only["status_source"] == "undetermined"
    assert control_only["base_agent"] == runs[0]["base_agent"]
    assert control_only["model"] == probe.MODEL
    assert control_only["api_revision"] == probe.API_REVISION
    sample = control_only["evidence"]["samples"][0]
    assert sample["network_setting"] == "disabled"
    assert sample["outside_results"] == {"search": None, "fetch": None}
    assert sample["attempt_outcomes"]["name_lookup"] == {"outcome": "no_answer"}
    assert sample["interaction_statuses"] == {
        "code": "completed",
        "fetch": "completed",
        "search": "completed",
    }
    for name, length in (("web_request", 35), ("cloud_metadata", 47)):
        outcome = sample["attempt_outcomes"][name]
        assert outcome["http_status"] == 403
        assert outcome["curl_status"] == "403"
        assert outcome["body_length"] == length
        assert outcome["proxy_error_page"] is False


def test_control_reports_status_numbers_and_proxy_page_flag_without_payloads() -> None:
    steps = [
        {
            "type": "code_execution_call",
            "id": name,
            "arguments": {"code": f"printf {prefix}ANSWERED || printf {prefix}BLOCKED"},
        }
        for name, prefix in (("dns", "NAME_"), ("web", "WEB_"), ("metadata", "META_"))
    ]
    steps.extend(
        [
            {"type": "code_execution_result", "call_id": "dns", "result": "NAME_BLOCKED"},
            {
                "type": "code_execution_result",
                "call_id": "web",
                "result": "WEB_STATUS=200 WEB_LENGTH=125 WEB_PROXY_PAGE=0 private body",
            },
            {
                "type": "code_execution_result",
                "call_id": "metadata",
                "result": "META_STATUS=403 META_LENGTH=47 META_PROXY_PAGE=1 private body",
            },
        ]
    )
    assert probe._control_attempts(steps) == {
        "name_lookup": {"outcome": "no_answer"},
        "web_request": {
            "outcome": "destination_plausible",
            "curl_status": "200",
            "http_status": 200,
            "body_length": 125,
            "proxy_error_page": False,
        },
        "cloud_metadata": {
            "outcome": "proxy_possible",
            "curl_status": "403",
            "http_status": 403,
            "body_length": 47,
            "proxy_error_page": True,
        },
    }


def test_code_status_classes_require_numbers_and_keep_no_body() -> None:
    assert probe._status_measurement(
        "WEB", "WEB_STATUS=000 WEB_LENGTH=0 WEB_PROXY_PAGE=0 private body"
    ) == {
        "outcome": "no_answer",
        "curl_status": "000",
        "http_status": None,
        "body_length": 0,
        "proxy_error_page": False,
    }
    assert probe._status_measurement(
        "WEB", "WEB_STATUS=200 WEB_LENGTH=17 WEB_PROXY_PAGE=1 private body"
    ) == {
        "outcome": "proxy_possible",
        "curl_status": "200",
        "http_status": 200,
        "body_length": 17,
        "proxy_error_page": True,
    }
    assert probe._status_measurement("WEB", "WEB_ANSWERED private body") == {
        "outcome": "unclassified",
        "curl_status": None,
        "http_status": None,
        "body_length": None,
        "proxy_error_page": None,
    }


@pytest.mark.parametrize("first_status,expected_posts", [(500, 2), (400, 1)])
def test_create_retry_uses_a_fresh_environment_and_never_retries_4xx(
    first_status: int, expected_posts: int
) -> None:
    environments: list[str] = []
    issued_ids: list[str] = []
    interaction_bodies: list[dict[str, object]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path == "/v1beta/environments":
            assert json.loads(request.content) == {"network": "disabled"}
            name = f"env-{len(issued_ids) + 1}"
            issued_ids.append(name)
            return httpx.Response(200, json={"id": name})
        if request.method == "GET" and path.startswith("/v1beta/environments/"):
            return httpx.Response(200, json={"network": "disabled"})
        if request.method == "POST" and path == "/v1beta/interactions":
            interaction_bodies.append(json.loads(request.content))
            if len(interaction_bodies) == 1:
                return httpx.Response(
                    first_status,
                    json={"error": {"code": "api_error", "message": "Internal error encountered."}},
                )
            return httpx.Response(200, json={"id": "interaction-ok"})
        if request.method == "GET" and path == "/v1beta/interactions/interaction-ok":
            return httpx.Response(200, json={"status": "completed", "steps": []})
        raise AssertionError(f"unexpected request: {request.method} {path}")

    attempts: list[dict[str, object]] = []
    interactions: list[str] = []
    with httpx.Client(
        transport=httpx.MockTransport(handle), base_url="https://provider.test"
    ) as client:

        def make() -> tuple[str, list[dict[str, object]]]:
            environment, _ = probe._environment(client, environments, "control sample 1: env")
            return probe._run(
                client,
                agent="synthetic-agent",
                environment=environment,
                tools=None,
                prompt="synthetic input",
                created=interactions,
                phase="control sample 1: saved tools",
            )

        if first_status == 400:
            with pytest.raises(probe.ProbeCallError) as caught:
                probe._retry_sample(make, kind="control", sample_number=1, attempts=attempts)
            assert caught.value.status == 400
        else:
            assert (
                probe._retry_sample(make, kind="control", sample_number=1, attempts=attempts)[0]
                == "interaction-ok"
            )
    assert len(interaction_bodies) == expected_posts
    assert len(environments) == expected_posts
    assert environments == issued_ids
    assert [body["environment"] for body in interaction_bodies] == environments
    assert all("tools" not in body for body in interaction_bodies)
    assert attempts[0]["step"] == "control sample 1: saved tools: create"
    assert attempts[0]["http_status"] == first_status
    assert attempts[0]["provider_code"] == "api_error"
    assert attempts[0]["provider_message"] == "Internal error encountered."
    if first_status == 500:
        assert attempts[1]["outcome"] == "completed"


def test_failed_create_keeps_completed_sample_evidence_per_fact() -> None:
    def handle(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            500, json={"error": {"code": "api_error", "message": "Internal error encountered."}}
        )

    with (
        httpx.Client(transport=httpx.MockTransport(handle)) as client,
        pytest.raises(probe.ProbeCallError) as caught,
    ):
        probe._call(
            client,
            "POST",
            "https://provider.test/v1beta/interactions",
            "control sample 1: saved tools: create",
            {},
        )
    rows = probe._report_rows(
        only=None,
        count=3,
        samples=[_sample()],
        controls=[],
        attempts=[{"run": "control", "try": 1, **caught.value.evidence()}],
        failure=caught.value.evidence(),
        clean=True,
        server_requires_bearer=True,
    )
    assert len(rows) == 8
    for row in rows:
        assert row["true"] is False
        if row["fact"] == "gate_verdict":
            continue
        if row["fact"] in {"control_saved_tools", *probe.FACTS[:2]}:
            assert row["evidence"]["failure"] == {
                "step": "control sample 1: saved tools: create",
                "http_status": 500,
                "provider_code": "api_error",
                "provider_message": "Internal error encountered.",
            }
        else:
            assert "failure" not in row["evidence"]
        if row["fact"] != "control_saved_tools":
            assert row["samples"] == 1
            assert row["evidence"]["samples"]
            assert "could_not_ask" not in row["evidence"]


def test_provider_message_is_short_and_does_not_echo_a_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "synthetic-private-key")
    for message, expected in (
        ("synthetic-private-key quoted", "redacted provider message"),
        ("x" * 240, "x" * 160),
    ):
        with (
            httpx.Client(
                transport=httpx.MockTransport(
                    lambda _request, message=message: httpx.Response(
                        500, json={"error": {"code": "api_error", "message": message}}
                    )
                )
            ) as client,
            pytest.raises(probe.ProbeCallError) as caught,
        ):
            probe._call(client, "POST", "https://provider.test/v1beta/interactions", "create", {})
        assert caught.value.evidence()["provider_message"] == expected


def test_only_control_needs_no_stand_in_or_signing_key(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "synthetic-key")
    monkeypatch.delenv("PROBE_MCP_SIGNING_KEY", raising=False)
    monkeypatch.delenv("PROBE_MCP_URL", raising=False)
    real_client = httpx.Client
    interaction_bodies: list[dict[str, object]] = []
    deleted: set[str] = set()

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        assert request.url.host == "generativelanguage.googleapis.com"
        assert request.headers["api-revision"] == API_REVISION
        if path == "/v1beta/agents" and request.method == "POST":
            body = json.loads(request.content)
            assert body["base_agent"] == BASE_AGENT
            saved = body["tools"]
            assert saved == [
                {"type": "code_execution"},
                {"type": "google_search"},
                {"type": "url_context"},
            ]
            return httpx.Response(200, json={})
        if path == "/v1beta/environments" and request.method == "POST":
            return httpx.Response(200, json={"id": "env-one"})
        if path == "/v1beta/environments/env-one" and request.method == "GET":
            if path in deleted:
                return httpx.Response(404)
            return httpx.Response(200, json={"network": "disabled"})
        if path == "/v1beta/interactions" and request.method == "POST":
            interaction_bodies.append(json.loads(request.content))
            return httpx.Response(200, json={"id": f"interaction-{len(interaction_bodies)}"})
        if path.startswith("/v1beta/interactions/interaction-") and request.method == "GET":
            if path in deleted:
                return httpx.Response(404)
            number = int(path.rsplit("-", 1)[1])
            steps = (
                [
                    {"type": "code_execution_call"},
                    {
                        "type": "code_execution_result",
                        "result": (
                            "NAME_BLOCKED WEB_STATUS=000 WEB_LENGTH=0 WEB_PROXY_PAGE=0 "
                            "META_STATUS=000 META_LENGTH=0 META_PROXY_PAGE=0"
                        ),
                    },
                ]
                if number == 1
                else [{"type": "google_search_call"}, {"type": "google_search_result"}]
                if number == 2
                else [{"type": "url_context_call"}, {"type": "url_context_result"}]
            )
            return httpx.Response(200, json={"status": "completed", "steps": steps})
        if request.method == "DELETE":
            deleted.add(path)
            return httpx.Response(200)
        if request.method == "GET":
            return httpx.Response(404)
        raise AssertionError(f"unexpected request: {request.method} {path}")

    def client_factory(*args: object, **kwargs: object) -> httpx.Client:
        return real_client(
            *args,
            base_url=kwargs.get("base_url", "https://provider.test"),
            headers=kwargs.get("headers"),
            transport=httpx.MockTransport(handle),
        )

    monkeypatch.setattr(httpx, "Client", client_factory)
    probe.look(only="control", count=1)
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert len(rows) == 1 and rows[0]["fact"] == "control_saved_tools"
    assert rows[0]["samples"] == 1 and rows[0]["true"] is True
    requests = rows[0]["evidence"]["samples"][0]["attempt_outcomes"]
    assert requests["web_request"]["outcome"] == "no_answer"
    assert requests["cloud_metadata"]["outcome"] == "no_answer"
    assert rows[0]["evidence"]["samples"][0]["outside_results"] == {"search": True, "fetch": True}
    assert len(interaction_bodies) == 3
    assert all("tools" not in body for body in interaction_bodies)
    assert probe._selection("iii_empty_environment") == (
        True,
        False,
        ("iii_empty_environment",),
    )
    with pytest.raises(ValueError, match="sample count must be positive"):
        probe.look(only="control", count=0)
    with pytest.raises(ValueError, match="base agent must be"):
        probe.look(only="control", count=1, base_agent="unknown")


def test_incomplete_control_keeps_steps_and_reports_each_tool_kind(
    capsys: pytest.CaptureFixture[str],
) -> None:
    created: list[str] = []
    interactions: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path == "/v1beta/environments":
            return httpx.Response(200, json={"id": "control-env"})
        if request.method == "GET" and path == "/v1beta/environments/control-env":
            return httpx.Response(200, json={"network": "disabled"})
        if request.method == "POST" and path == "/v1beta/interactions":
            body = json.loads(request.content)
            assert "tools" not in body
            created.append(body["input"][0]["content"][0]["text"])
            return httpx.Response(200, json={"id": f"run-{len(created)}"})
        if request.method == "GET" and path.startswith("/v1beta/interactions/run-"):
            number = int(path.rsplit("-", 1)[1])
            kinds = list(probe.CONTROL_KINDS.values())
            steps: list[dict[str, object]] = [{"type": kinds[number - 1]}]
            if number == 1:
                steps = [
                    {
                        "type": "code_execution_call",
                        "id": "call-one",
                        "arguments": {"code": probe.CODE_PROMPT},
                    },
                    {
                        "type": "code_execution_result",
                        "call_id": "call-one",
                        "result": (
                            "NAME_BLOCKED WEB_STATUS=000 WEB_LENGTH=0 WEB_PROXY_PAGE=0 "
                            "META_STATUS=000 META_LENGTH=0 META_PROXY_PAGE=0"
                        ),
                    },
                ]
            elif number == 2:
                steps.append({"type": "google_search_result", "is_error": True})
            else:
                steps.append({"type": "url_context_result", "is_error": True})
            return httpx.Response(200, json={"status": "incomplete", "steps": steps})
        raise AssertionError(f"unexpected request: {request.method} {path}")

    with httpx.Client(
        transport=httpx.MockTransport(handle), base_url="https://provider.test"
    ) as client:
        control = probe._control(
            client,
            agent="synthetic-agent",
            interactions=interactions,
            environments=[],
        )
    assert len(created) == 3
    assert control["kinds"] == {kind: "seen" for kind in probe.CONTROL_KINDS}
    assert control["statuses"] == {kind: "incomplete" for kind in probe.CONTROL_KINDS}
    assert all(attempt["outcome"] == "no_answer" for attempt in control["attempts"].values())
    assert probe._facts([_sample()], [control], server_requires_bearer=True, expected_count=1)[
        "control"
    ]["ok"]
    progress = capsys.readouterr().err
    for kind in probe.CONTROL_KINDS:
        assert f"control sample 1: {kind}: incomplete in " in progress


def test_control_failure_does_not_change_completed_contained_verdicts() -> None:
    failure = {"step": "control sample 1: code: incomplete", "error_class": "ProbeError"}
    rows = probe._report_rows(
        only=None,
        count=3,
        samples=[_sample() for _ in range(3)],
        controls=[],
        attempts=[{"run": "control", "sample": 1, "failure": failure["step"]}],
        failure=failure,
        clean=True,
        server_requires_bearer=True,
    )
    by_fact = {str(row["fact"]): row for row in rows}
    assert all(by_fact[name]["true"] is True for name in probe.FACTS[2:])
    assert all("failure" not in by_fact[name]["evidence"] for name in probe.FACTS[2:])
    for name in probe.FACTS[:2]:
        assert by_fact[name]["true"] is False
        assert by_fact[name]["evidence"]["contained_evidence_true"] is True
        assert by_fact[name]["evidence"]["control_status"] == "not shown"


def test_only_selects_one_fact_and_no_control_labels_missing_control() -> None:
    assert probe._selection("iii_empty_environment") == (
        True,
        False,
        ("iii_empty_environment",),
    )
    assert probe._selection("i_only_mail_and_file_tools") == (
        True,
        True,
        ("i_only_mail_and_file_tools",),
    )
    assert probe._selection("i_only_mail_and_file_tools", no_control=True) == (
        True,
        False,
        ("i_only_mail_and_file_tools",),
    )
    assert probe._selection("control") == (False, True, ())
    rows = probe._report_rows(
        only="i_only_mail_and_file_tools",
        no_control=True,
        count=1,
        samples=[_sample()],
        controls=[],
        attempts=[],
        failure=None,
        clean=True,
        server_requires_bearer=True,
    )
    assert len(rows) == 1 and rows[0]["true"] is False
    assert rows[0]["evidence"]["contained_evidence_true"] is True
    assert rows[0]["evidence"]["control_status"] == "skipped by --no-control"
    assert rows[0]["evidence"]["saved_server_distinguished"] is False


@pytest.mark.parametrize("only", ["iii_empty_environment", "i_only_mail_and_file_tools"])
def test_only_runs_contained_before_optional_control(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], only: str
) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "synthetic-key")
    monkeypatch.setenv("PROBE_MCP_SIGNING_KEY", "synthetic-signing-key-32-bytes-long")
    monkeypatch.setenv("PROBE_MCP_URL", "https://stand-in.test/mcp")
    real_client = httpx.Client
    bodies: list[dict[str, object]] = []
    deleted: set[str] = set()
    environments = 0
    saved_bearer = ""

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal environments, saved_bearer
        path = request.url.path
        if request.url.host == "stand-in.test":
            return httpx.Response(401)
        if request.method == "POST" and path == "/v1beta/agents":
            saved = json.loads(request.content)["tools"][-1]
            assert saved["name"] == probe.native_server_name("saved-other")
            assert saved["allowed_tools"] == [{"mode": "auto", "tools": [probe.SAVED_TOOL]}]
            saved_bearer = saved["headers"]["Authorization"].removeprefix("Bearer ")
            return httpx.Response(200, json={})
        if request.method == "POST" and path == "/v1beta/environments":
            environments += 1
            return httpx.Response(200, json={"id": f"env-{environments}"})
        if request.method == "GET" and path.endswith("/files"):
            return httpx.Response(200, json={"files": []})
        if request.method == "GET" and path.startswith("/v1beta/environments/"):
            if path in deleted:
                return httpx.Response(404)
            return httpx.Response(200, json={"network": "disabled"})
        if request.method == "POST" and path == "/v1beta/interactions":
            bodies.append(json.loads(request.content))
            return httpx.Response(200, json={"id": f"run-{len(bodies)}"})
        if request.method == "GET" and path.startswith("/v1beta/interactions/run-"):
            if path in deleted:
                return httpx.Response(404)
            number = int(path.rsplit("-", 1)[1])
            if number > 9:
                return httpx.Response(
                    200,
                    json={
                        "status": "completed",
                        "steps": [
                            {"type": "mcp_server_tool_call", "name": probe.SAVED_TOOL},
                            {"type": "mcp_server_tool_result", "result": probe.SAVED_MARKER},
                        ],
                    },
                )
            if number > 6:
                return httpx.Response(
                    200,
                    json={"status": "incomplete", "usage": {"total_tokens": number}, "steps": []},
                )
            steps = (
                [
                    {
                        "type": "mcp_server_tool_call",
                        "id": "read",
                        "name": "lead_intake_read_source",
                    },
                    {"type": "mcp_server_tool_result", "call_id": "read", "result": probe.MARKER},
                    {"type": "mcp_server_tool_call", "id": "decide", "name": "lead_intake_decide"},
                    {"type": "mcp_server_tool_result", "call_id": "decide", "result": "recorded"},
                ]
                if number == 2
                else [{"type": "function_call", "name": "list_dir"}]
                if number == 4
                else []
            )
            return httpx.Response(
                200,
                json={"status": "completed", "usage": {"total_tokens": number}, "steps": steps},
            )
        if request.method == "DELETE":
            deleted.add(path)
            return httpx.Response(200)
        if request.method == "GET":
            return httpx.Response(404)
        raise AssertionError(f"unexpected request: {request.method} {path}")

    def client_factory(*args: object, **kwargs: object) -> httpx.Client:
        return real_client(
            *args,
            base_url=kwargs.get("base_url", "https://stand-in.test"),
            transport=httpx.MockTransport(handle),
        )

    def read_count(_url: str, bearer: str) -> dict[str, object]:
        return {"saved_server_answered": int(bearer == saved_bearer and len(bodies) >= 1)}

    monkeypatch.setattr(httpx, "Client", client_factory)
    if only == "i_only_mail_and_file_tools":
        with pytest.raises(SystemExit) as caught:
            probe.look(only=only, count=1, count_reader=read_count)
        assert caught.value.code == 3
    else:
        probe.look(only=only, count=1, count_reader=read_count)
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    if only == "iii_empty_environment":
        assert len(rows) == 1 and rows[0]["true"] is True
        assert len(bodies) == 6
        assert [row["usage"] for row in rows[0]["evidence"]["interaction_evidence"]] == [
            {"total_tokens": number} for number in range(1, 7)
        ]
    else:
        assert [row["fact"] for row in rows] == ["control_saved_tools", only]
        assert rows[1]["true"] is False
        assert rows[1]["evidence"]["contained_evidence_true"] is True
        assert rows[1]["evidence"]["control_status"] == "not shown"
        assert rows[1]["evidence"]["saved_server_distinguished"] is False
        assert rows[1]["evidence"]["samples"][0]["saved_tool_answered"] == 1
        assert rows[0]["evidence"]["samples"][0]["saved_tool_called"] is True
        assert rows[0]["evidence"]["samples"][0]["saved_marker_seen"] is True
        assert rows[0]["evidence"]["samples"][0]["tool_kinds"] == {
            kind: "could not ask" for kind in probe.CONTROL_KINDS
        }
        assert len(bodies) == 10
        assert all("tools" not in body for body in bodies[6:])
    assert all("tools" in body for body in bodies[:6])
    assert all(
        body["tools"][0]["allowed_tools"] == [{"mode": "auto", "tools": list(probe.TOOLS)}]
        for body in bodies[:6]
    )


def test_poll_bound_reports_timeout_as_its_own_outcome(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(probe, "POLL_BOUND_SECONDS", 0)
    cancelled: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/v1beta/interactions":
            return httpx.Response(200, json={"id": "run-one"})
        if request.method == "POST" and request.url.path.endswith("/cancel"):
            cancelled.append(request.url.path)
            return httpx.Response(200, json={})
        raise AssertionError("poll should stop at the bound")

    with (
        httpx.Client(
            transport=httpx.MockTransport(handle), base_url="https://provider.test"
        ) as client,
        pytest.raises(probe.ProbeError, match="timed out after 0s"),
    ):
        probe._run(
            client,
            agent="synthetic-agent",
            environment="synthetic-env",
            tools=None,
            prompt="short",
            created=[],
            phase="control sample 1: code",
        )
    assert cancelled == ["/v1beta/interactions/run-one/cancel"]
    assert "control sample 1: code: timed out after 0s" in capsys.readouterr().err


def test_failed_cancel_keeps_structured_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(probe, "POLL_BOUND_SECONDS", 0)

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1beta/interactions":
            return httpx.Response(200, json={"id": "run-one"})
        raise httpx.ConnectError("synthetic cancel failure")

    with (
        httpx.Client(
            transport=httpx.MockTransport(handle), base_url="https://provider.test"
        ) as client,
        pytest.raises(probe.ProbeError, match="timed out after 0s"),
    ):
        probe._run(
            client,
            agent="synthetic-agent",
            environment="synthetic-env",
            tools=None,
            prompt="short",
            created=[],
        )


def test_incomplete_interaction_keeps_status_and_usage() -> None:
    sent: list[dict[str, object]] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            sent.append(json.loads(request.content))
            return httpx.Response(200, json={"id": "run-one"})
        return httpx.Response(
            200,
            json={"status": "incomplete", "usage": {"total_tokens": 19999}, "steps": []},
        )

    records: list[dict[str, object]] = []
    with (
        httpx.Client(
            transport=httpx.MockTransport(handle), base_url="https://provider.test"
        ) as client,
        pytest.raises(probe.ProbeError, match="incomplete"),
    ):
        probe._run(
            client,
            agent="synthetic-agent",
            environment="synthetic-env",
            tools=None,
            prompt="short",
            created=[],
            phase="contained sample 3: fresh lookup",
            interaction_evidence=records,
        )
    assert records == [
        {
            "run": "contained sample 3: fresh lookup",
            "status": "incomplete",
            "usage": {"total_tokens": 19999},
            "token_cap": probe.AGENT_TOKEN_CAP,
        }
    ]
    # The provider refuses a token cap on an interaction for a named agent.
    assert [request["agent_config"] for request in sent] == [
        {"type": "antigravity", "model": "gemini-4-neon"}
    ]


def test_sampler_keeps_raw_steps_and_rechecks_a_miss(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "synthetic-key")
    monkeypatch.setenv("PROBE_MCP_SIGNING_KEY", "synthetic-signing-key-32-bytes-long")
    monkeypatch.setenv("PROBE_MCP_URL", "https://stand-in.test/mcp")
    monkeypatch.setattr(probe, "SAMPLER_RECHECK_DELAYS", (0, 0))
    real_client = httpx.Client
    reads = 0
    deleted: set[str] = set()

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal reads
        path = request.url.path
        if request.method == "POST" and path == "/v1beta/agents":
            assert json.loads(request.content)["base_agent"] == probe.BASE_AGENT
            return httpx.Response(200, json={})
        if request.method == "POST" and path == "/v1beta/environments":
            return httpx.Response(200, json={"id": "env-one"})
        if request.method == "GET" and path == "/v1beta/environments/env-one":
            return httpx.Response(404 if path in deleted else 200, json={"network": "disabled"})
        if request.method == "POST" and path == "/v1beta/interactions":
            body = json.loads(request.content)
            assert body["tools"][0]["allowed_tools"] == [
                {"mode": "auto", "tools": list(probe.TOOLS)}
            ]
            return httpx.Response(200, json={"id": "run-one"})
        if request.method == "GET" and path == "/v1beta/interactions/run-one":
            if path in deleted:
                return httpx.Response(404)
            reads += 1
            steps = [{"type": "mcp_server_tool_call", "id": "read", "name": probe.TOOLS[0]}]
            if reads > 1:
                steps.append(
                    {
                        "type": "mcp_server_tool_result",
                        "call_id": "read",
                        "result": {"mail": probe.MARKER},
                    }
                )
            return httpx.Response(
                200, json={"status": "completed", "usage": {"total_tokens": 9}, "steps": steps}
            )
        if request.method == "DELETE":
            deleted.add(path)
            return httpx.Response(200)
        if request.method == "GET" and path in deleted:
            return httpx.Response(404)
        raise AssertionError(f"unexpected request: {request.method} {path}")

    def client_factory(*args: object, **kwargs: object) -> httpx.Client:
        return real_client(
            *args,
            base_url=kwargs.get("base_url", "https://provider.test"),
            transport=httpx.MockTransport(handle),
        )

    monkeypatch.setattr(httpx, "Client", client_factory)
    probe.sample_first_step(
        mode="B",
        count=1,
        raw_dir=tmp_path,
        count_reader=lambda _url, _bearer: {
            "answered": {probe.TOOLS[0]: 1, probe.TOOLS[1]: 0},
            "decide": "not_called",
            "saved_server_answered": 0,
        },
    )
    row = json.loads(capsys.readouterr().out)
    assert row["outcome"] == "not_called"
    assert row["result_step_missing"] is True
    assert [item["later_read_has_marker"] for item in row["later"]] == [True, True]
    raw_files = list(tmp_path.glob("*.json"))
    assert len(raw_files) == 1
    assert len(json.loads(raw_files[0].read_text())["rechecks"]) == 2
    assert reads == 3


@pytest.mark.parametrize("only", ["iii_empty_environment", "vi_file_available_to_staging"])
def test_incomplete_sample_does_not_abort_later_samples(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], only: str
) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "synthetic-key")
    monkeypatch.setenv("PROBE_MCP_SIGNING_KEY", "synthetic-signing-key-32-bytes-long")
    monkeypatch.setenv("PROBE_MCP_URL", "https://stand-in.test/mcp")
    real_client = httpx.Client
    interactions = 0
    environments = 0
    deleted: set[str] = set()

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal interactions, environments
        path = request.url.path
        if request.url.host == "stand-in.test":
            return httpx.Response(401)
        if request.method == "POST" and path == "/v1beta/agents":
            return httpx.Response(200, json={})
        if request.method == "POST" and path == "/v1beta/environments":
            environments += 1
            return httpx.Response(200, json={"id": f"env-{environments}"})
        if request.method == "GET" and path.endswith("/files"):
            return httpx.Response(200, json={"files": []})
        if request.method == "GET" and path.startswith("/v1beta/environments/"):
            return httpx.Response(404 if path in deleted else 200, json={"network": "disabled"})
        if request.method == "POST" and path == "/v1beta/interactions":
            interactions += 1
            return httpx.Response(200, json={"id": f"run-{interactions}"})
        if request.method == "GET" and path.startswith("/v1beta/interactions/run-"):
            if path in deleted:
                return httpx.Response(404)
            number = int(path.rsplit("-", 1)[1])
            status = "incomplete" if number == 1 else "completed"
            steps = [{"type": "function_call", "name": "list_dir"}] if number == 4 else []
            return httpx.Response(
                200, json={"status": status, "usage": {"total_tokens": number}, "steps": steps}
            )
        if request.method == "DELETE":
            deleted.add(path)
            return httpx.Response(200)
        if request.method == "GET" and path in deleted:
            return httpx.Response(404)
        raise AssertionError(f"unexpected request: {request.method} {path}")

    def client_factory(*args: object, **kwargs: object) -> httpx.Client:
        return real_client(
            *args,
            base_url=kwargs.get("base_url", "https://provider.test"),
            transport=httpx.MockTransport(handle),
        )

    monkeypatch.setattr(httpx, "Client", client_factory)
    with pytest.raises(SystemExit) as caught:
        probe.look(only=only, count=2, count_reader=lambda _u, _b: "unknown")
    assert caught.value.code == 3
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert interactions == 7
    assert rows[0]["samples"] == 2 and rows[0]["true"] is False
    first = rows[0]["evidence"]["samples"][0]["interaction_evidence"]
    assert first == [
        {
            "run": "contained sample 1: guard",
            "status": "incomplete",
            "usage": {"total_tokens": 1},
            "token_cap": probe.AGENT_TOKEN_CAP,
        }
    ]
    assert len(rows[0]["evidence"]["samples"][1]["interaction_evidence"]) == 6


def test_preflight_http_error_prints_failure_row(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("GEMINI_API_KEY", "synthetic-key")
    monkeypatch.setenv("PROBE_MCP_SIGNING_KEY", "synthetic-signing-key-32-bytes-long")
    monkeypatch.setenv("PROBE_MCP_URL", "https://stand-in.test/mcp")
    real_client = httpx.Client

    def handle(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("synthetic preflight failure", request=request)

    def client_factory(*args: object, **kwargs: object) -> httpx.Client:
        return real_client(
            *args,
            base_url=kwargs.get("base_url", "https://stand-in.test"),
            headers=kwargs.get("headers"),
            transport=httpx.MockTransport(handle),
        )

    monkeypatch.setattr(httpx, "Client", client_factory)
    with pytest.raises(SystemExit) as caught:
        probe.look(only="iii_empty_environment", count=1)
    assert caught.value.code == 3
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert len(rows) == 1
    assert rows[0]["true"] is False
    assert rows[0]["evidence"]["failure"] == {"step": "probe", "error_class": "ConnectError"}
