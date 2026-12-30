"""Offline checks for the manual mail-surface probe's verdicts."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import cast

import httpx
import pytest

from probes.manual import gemini_mail_session_surface as probe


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
        "mail_marker_in_steps": True,
        "second_marker_in_steps": False,
        "write_step_names": ["write_to_file"],
        "inventory_step_names": ["list_dir"],
        "saved_skill_seen": False,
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
    }


def test_allow_list_requires_only_mail_and_file_calls_and_a_working_control() -> None:
    samples = [_sample() for _ in range(3)]
    controls = [_control() for _ in range(3)]
    facts = probe._facts(samples, controls, server_requires_bearer=True)
    assert all(facts[name]["ok"] for name in probe.FACTS)
    assert facts["control"]["ok"]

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


def test_record_keeps_full_run_and_separate_control_measurement() -> None:
    expected = json.loads(Path(probe.EXPECTED).read_text())
    runs = cast(list[dict[str, object]], expected["runs"])
    assert expected["observed_on"] == "2026-12-30"
    assert len(runs) == 1 and runs[0]["samples"] == 3
    facts = cast(list[dict[str, object]], runs[0]["facts"])
    assert {row["fact"] for row in facts} == set(probe.FACTS)
    assert {row["fact"] for row in facts if row["observed_true"] is False} == {"ii_network_setting"}
    controls = runs[0]["control"]["samples"]
    assert len(controls) == 3
    for sample in controls:
        assert sample["tool_kinds"] == {kind: "seen" for kind in probe.CONTROL_KINDS}
        assert sample["code_requests"]["name_lookup"]["outcome"] == "no_answer"
        for name in ("web_request", "cloud_metadata"):
            assert sample["code_requests"][name]["outcome"] == "status_reported"
            assert sample["code_requests"][name]["curl_status"] is None
            assert sample["code_requests"][name]["http_status"] is None
            assert sample["code_requests"][name]["status_source"] == "undetermined"

    control_only = expected["control_only_run"]
    assert control_only["observed_on"] == "2026-12-30"
    assert control_only["saved_outside_tools"] is True
    assert control_only["stand_in"] is False
    assert control_only["cleanup"] is True
    assert control_only["samples"] == control_only["requested_samples"] == 1
    assert control_only["status_source"] == "undetermined"
    sample = control_only["evidence"]["samples"][0]
    assert sample["network_setting"] == "disabled"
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
    assert len(rows) == 7
    for row in rows:
        assert row["true"] is False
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
        if path == "/v1beta/agents" and request.method == "POST":
            saved = json.loads(request.content)["tools"]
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
                else [{"type": "google_search_call"}]
                if number == 2
                else [{"type": "url_context_call"}]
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
    assert len(interaction_bodies) == 3
    assert all("tools" not in body for body in interaction_bodies)
    assert probe._selection("iii_empty_environment") == (
        True,
        False,
        ("iii_empty_environment",),
    )
    with pytest.raises(ValueError, match="sample count must be positive"):
        probe.look(only="control", count=0)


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

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal environments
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
            if number > 4:
                return httpx.Response(200, json={"status": "incomplete", "steps": []})
            steps = (
                [
                    {"type": "mcp_server_tool_call", "name": "lead_intake_read_source"},
                    {"type": "mcp_server_tool_call", "name": "lead_intake_decide"},
                ]
                if number == 1
                else [{"type": "function_call", "name": "list_dir"}]
                if number == 2
                else []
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
            base_url=kwargs.get("base_url", "https://stand-in.test"),
            transport=httpx.MockTransport(handle),
        )

    monkeypatch.setattr(httpx, "Client", client_factory)
    if only == "i_only_mail_and_file_tools":
        with pytest.raises(SystemExit) as caught:
            probe.look(only=only, count=1)
        assert caught.value.code == 3
    else:
        probe.look(only=only, count=1)
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    if only == "iii_empty_environment":
        assert len(rows) == 1 and rows[0]["true"] is True
        assert len(bodies) == 4
    else:
        assert [row["fact"] for row in rows] == ["control_saved_tools", only]
        assert rows[1]["true"] is False
        assert rows[1]["evidence"]["contained_evidence_true"] is True
        assert rows[1]["evidence"]["control_status"] == "not shown"
        assert rows[0]["evidence"]["samples"][0]["tool_kinds"] == {
            kind: "could not ask" for kind in probe.CONTROL_KINDS
        }
        assert len(bodies) == 7
        assert all("tools" not in body for body in bodies[4:])
    assert all("tools" in body for body in bodies[:4])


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
