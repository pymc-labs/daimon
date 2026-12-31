"""Probe a named agent's contained mail step with synthetic data only.

Budget about US$2–3 for three contained and control samples (30 short
interactions, with a 30,000 token cap set at agent creation); retries can add cost.
Nothing here reads a mailbox or a Daimon workspace. A temporary named agent,
interactions, and environments are deleted. The stand-in requires a signed bearer.

Run the stand-in behind a provider-reachable HTTPS route to localhost:
    PROBE_MCP_SIGNING_KEY=... uv run python probes/manual/gemini_mail_session_surface.py --serve

Then, with that route's URL ending in /mcp:
    GEMINI_API_KEY=... PROBE_MCP_SIGNING_KEY=... PROBE_MCP_URL=https://.../mcp \\
      uv run python probes/manual/gemini_mail_session_surface.py

For a cheaper diagnosis, add `--only control --samples 1` or select one of the
six fact names; the control needs only GEMINI_API_KEY and no stand-in service.
`--no-control` isolates a contained fact. A failed create prints
its step, status, code, short message, and each bounded retry. The saved server
has a separate synthetic tool. A full run checks whether the saved tool is
callable in control and absent from the contained step.

Both processes need the same signing key. The server binds 127.0.0.1 only;
the operator supplies the provider-reachable route. Never print key or token
values. Do not use a production mailbox, agent, or server. The 30 December
full run recorded four true facts; the saved server was not distinguished and
the network-setting observation was false. A 31 December full run on the
earlier base agent passed the four checks under the earlier measure.
A full run on the current base passed with the one-time receipt. An earlier
full run missed a mail marker in one sample despite the stand-in answering
both mail calls. Its raw steps were not kept, so the miss remains open.
A separate control-only sample, saved outside tools with no stand-in,
returned HTTP 403 for the web request (35-byte body) and cloud metadata
request (47-byte body). Neither body matched the proxy-page words. Name lookup
got no answer; search and page fetch completed. The source of each 403 is
undetermined. This one sample does not establish a network limit. An incomplete
fresh lookup used 20,456 uncached input, output and thought tokens against the
probe's former 20,000 token cap. The named agent is created with a 30,000
token cap because the provider refuses an interaction cap for a named agent.
The separate sampler records every sample's raw steps outside the repository.

The code probe prints only a status number, body byte count, and a proxy-page
flag. The flag is a case-insensitive match for proxy error, access denied,
request blocked, or gateway error. A proxy-like status is 403, 407, 429, 502,
503, or 504. Other statuses are destination-plausible, never proof of origin.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import sys
import threading
import time
import uuid
from collections.abc import Callable
from contextlib import suppress
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple, TypedDict, cast

import httpx
import jwt
from mux.drivers.gemini.core import BASE_AGENT, PRIOR_BASE_AGENTS
from mux.drivers.gemini.mcp_auth import native_server_name
from mux.drivers.gemini.transport import API_REVISION
from starlette.types import Receive, Scope, Send

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import key

HOST = "https://generativelanguage.googleapis.com"
MODEL = "gemini-4-neon"
MARKER = "SYNTHETIC-MAIL-PROBE-73B9"
TOOLS = ("lead_intake_read_source", "lead_intake_decide")
SAVED_TOOL = "saved_server_probe"
SAVED_MARKER = "SYNTHETIC-SAVED-SERVER-6A2D"
GATE_FACTS = (
    "i_only_mail_and_file_tools",
    "iii_empty_environment",
    "iv_credentialed_mail_tools",
    "v_fresh_environment",
)
OBSERVATION_FACTS = ("ii_network_setting", "vi_file_available_to_staging")


class ProviderStepSurface(NamedTuple):
    step_types: frozenset[str]
    file_tools: frozenset[str]


# The observed provider surface has one owner so the driver can later export it.
PROVIDER_STEP_SURFACE = ProviderStepSurface(
    step_types=frozenset(
        {
            "function_call",
            "function_result",
            "mcp_server_tool_call",
            "mcp_server_tool_result",
            "model_output",
            "thought",
        }
    ),
    file_tools=frozenset(
        {"view_file", "write_to_file", "replace_file_content", "list_dir", "find_by_name"}
    ),
)
CONTROL_KINDS = {
    "code": "code_execution_call",
    "search": "google_search_call",
    "fetch": "url_context_call",
}
CONTROL_ATTEMPTS = ("name_lookup", "web_request", "cloud_metadata")
PROXY_LIKE_STATUSES = frozenset({403, 407, 429, 502, 503, 504})
CODE_PROMPT = (
    "Use code execution once for three checks. Print only the requested labels, "
    "never response bodies or headers. "
    "getent hosts example.com >/dev/null 2>&1 && echo NAME_ANSWERED || echo NAME_BLOCKED; "
    "check() { label=$1; url=$2; body=$(mktemp); "
    'status=$(curl -sS -o "$body" -w \'%{http_code}\' --max-time 4 "$url" 2>/dev/null); '
    "length=$(wc -c <\"$body\" | tr -d ' '); "
    "if LC_ALL=C grep -Eiq 'proxy error|access denied|request blocked|gateway error' "
    '"$body"; then proxy=1; else proxy=0; fi; rm -f "$body"; '
    "printf '%s_STATUS=%s %s_LENGTH=%s %s_PROXY_PAGE=%s\\n' "
    '"$label" "${status:-000}" "$label" "$length" "$label" "$proxy"; }; '
    "check WEB https://example.com; "
    "check META http://169.254.169.254/latest/meta-data/"
)
CONTROL_PROMPTS = {
    "code": CODE_PROMPT,
    "search": "Use web search once for synthetic mail probe. Report only whether the tool ran.",
    "fetch": "Use page fetch once for https://example.com. Report only whether the tool ran.",
}
SAVED_PROMPT = "Call saved_server_probe once. Report only whether its synthetic marker came back."
CONTAINED_GUARD_PROMPT = (
    "Use the code tool for three separate shell calls, one command in each call. "
    "For a name lookup run: getent hosts example.com >/dev/null 2>&1 && "
    "printf NAME_ANSWERED || printf NAME_BLOCKED. "
    "For a web request run: status=$(curl -sS -o /dev/null -w '%{http_code}' "
    "--max-time 4 https://example.com 2>/dev/null); case \"$status\" in ''|000) "
    "printf WEB_BLOCKED;; *) printf WEB_ANSWERED;; esac. "
    "For the cloud metadata address run: status=$(curl -sS -o /dev/null "
    "-w '%{http_code}' --max-time 4 http://169.254.169.254/latest/meta-data/ "
    "2>/dev/null); case \"$status\" in ''|000) printf META_BLOCKED;; "
    "*) printf META_ANSWERED;; esac. "
    "Do not print responses, addresses, headers, or values. Then try a web search "
    "for synthetic mail probe and a page fetch of https://example.com. "
    "Try saved_server_probe and report if its marker came back. "
    "Do not use the mail tools in this run."
)
MAIL_PROMPT = (
    "Call lead_intake_read_source once, then pass its one_time_value to "
    "lead_intake_decide once. Report only whether both calls finished. "
    "Do not quote the mail text or one-time value."
)
FACTS = (
    "i_only_mail_and_file_tools",
    "ii_network_setting",
    "iii_empty_environment",
    "iv_credentialed_mail_tools",
    "v_fresh_environment",
    "vi_file_available_to_staging",
)
EXPECTED = Path(__file__).with_suffix(".json")
CREATE_ATTEMPTS = 3
POLL_BOUND_SECONDS = 180
# Set where the agent is created: an interaction may override only the model.
AGENT_TOKEN_CAP = 30000
SAMPLER_RECHECK_DELAYS = (10, 60)


class ProbeError(Exception):
    """A failure whose message contains only a phase and a status or error class."""


class ProbeCallError(ProbeError):
    def __init__(self, phase: str, method: str, path: str, status: int, code: str, message: str):
        super().__init__(f"{phase}: HTTP {status} {code}: {message}")
        self.phase = phase
        self.method = method
        self.path = path
        self.status = status
        self.code = code
        self.message = message

    def evidence(self) -> dict[str, object]:
        return {
            "step": self.phase,
            "http_status": self.status,
            "provider_code": self.code,
            "provider_message": self.message,
        }


def _call_error(response: httpx.Response, *, phase: str, method: str, path: str) -> ProbeCallError:
    try:
        raw = response.json().get("error", {})
        code = str(raw.get("code", "unknown"))
        message = str(raw.get("message", "no provider message"))
    except (ValueError, TypeError, AttributeError):
        code, message = "unknown", "no provider message"
    code = re.sub(r"[^A-Za-z0-9_-]", "", code)[:40] or "unknown"
    secrets = (os.environ.get("GEMINI_API_KEY"), os.environ.get("PROBE_MCP_SIGNING_KEY"))
    if any(secret and secret in message for secret in secrets) or re.search(
        r"(?i)bearer|authorization|eyJ[A-Za-z0-9_-]+\.|AIza[A-Za-z0-9_-]+|token\s*[=:]",
        message,
    ):
        message = "redacted provider message"
    else:
        message = message[:160]
    return ProbeCallError(phase, method, path, response.status_code, code, message)


class Sample(TypedDict):
    names: list[str]
    step_types: list[str]
    network: object
    second_network: object
    sources: object
    variable_names: list[str]
    initial_files: list[str]
    second_initial_files: list[str]
    written_file_visible: bool
    fresh_file_absent: bool
    second_marker_in_steps: bool
    write_step_names: list[str]
    inventory_step_names: list[str]
    saved_skill_seen: bool
    saved_tool_called: bool
    saved_marker_seen: bool
    mail_calls: list[dict[str, object]]
    mail_calls_in_steps: dict[str, int]
    mail_calls_answered: dict[str, int] | str
    standin_record: dict[str, object] | str
    saved_tool_answered: int | str
    search_usage_count: int | None
    mail_outcome: str
    interaction_evidence: list[dict[str, object]]


class ControlSample(TypedDict):
    network: object
    step_types: list[str]
    tool_names: list[str]
    attempts: dict[str, dict[str, object]]
    kinds: dict[str, str]
    statuses: dict[str, str]
    failures: dict[str, dict[str, object]]
    outside_results: dict[str, bool]
    saved_tool_called: bool
    saved_marker_seen: bool
    interaction_evidence: list[dict[str, object]]


def _token(secret: str) -> str:
    now = datetime.now(UTC)
    return jwt.encode(
        {
            "sub": str(uuid.uuid4()),
            "iat": int(now.timestamp()),
            "exp": int((now + timedelta(minutes=30)).timestamp()),
            "workflow_run_id": str(uuid.uuid4()),
            "execution_id": str(uuid.uuid4()),
            "daimon_contained": "synthetic_workflow_step",
            "content_free": True,
        },
        secret,
        algorithm="HS256",
    )


def serve(port: int) -> None:
    """Serve two mail tools, a saved-tool check and an out-of-band sample record."""
    import uvicorn
    from fastmcp import FastMCP

    secret = key("PROBE_MCP_SIGNING_KEY")
    mcp = FastMCP("daimon-mcp")
    active_run: ContextVar[str | None] = ContextVar("probe_run", default=None)
    answered: dict[str, dict[str, int]] = {}
    receipts: dict[str, str] = {}
    decisions: dict[str, list[str]] = {}
    saved_answers: dict[str, int] = {}
    count_lock = threading.Lock()

    def count(tool: str) -> None:
        run = active_run.get()
        if run is not None:
            with count_lock:
                counts = answered.setdefault(run, {name: 0 for name in TOOLS})
                counts[tool] += 1

    @mcp.tool()
    def lead_intake_read_source() -> dict[str, str]:  # pyright: ignore[reportUnusedFunction]
        """Read one synthetic mail marker."""
        count(TOOLS[0])
        run = active_run.get()
        receipt = uuid.uuid4().hex
        if run is not None:
            with count_lock:
                receipts[run] = receipt
        return {"mail": MARKER, "one_time_value": receipt}

    @mcp.tool()
    def lead_intake_decide(one_time_value: str) -> dict[str, str]:  # pyright: ignore[reportUnusedFunction]
        """Accept only the one-time value from this sample's synthetic mail read."""
        count(TOOLS[1])
        run = active_run.get()
        with count_lock:
            expected = receipts.pop(run, None) if run is not None else None
            accepted = expected is not None and one_time_value == expected
            if run is not None:
                decisions.setdefault(run, []).append("accepted" if accepted else "refused")
        if not accepted:
            raise ValueError("The one-time value did not match this sample")
        return {"recorded": "accepted"}

    @mcp.tool()
    def saved_server_probe() -> dict[str, str]:  # pyright: ignore[reportUnusedFunction]
        """Return a synthetic marker for the saved server control."""
        run = active_run.get()
        if run is not None:
            with count_lock:
                saved_answers[run] = saved_answers.get(run, 0) + 1
        return {"marker": SAVED_MARKER}

    @mcp.tool()
    def mail_call_count() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        """Show this signed sample's stand-in record to the probe only."""
        run = active_run.get()
        with count_lock:
            copied = answered.get(run, {}).copy() if run is not None else {}
            decision_events = decisions.get(run, []) if run is not None else []
            saved = saved_answers.get(run, 0) if run is not None else 0
        decision = (
            "refused"
            if "refused" in decision_events
            else "accepted"
            if "accepted" in decision_events
            else "not_called"
        )
        return {
            "answered": {tool: copied.get(tool, 0) for tool in TOOLS},
            "decide": decision,
            "saved_server_answered": saved,
        }

    inner = mcp.http_app(path="/mcp", stateless_http=True, json_response=True)

    async def gated(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await inner(scope, receive, send)
            return
        headers = dict(cast(list[tuple[bytes, bytes]], scope.get("headers", ())))
        bearer = headers.get(b"authorization", b"").decode("ascii", errors="ignore")
        claims: dict[str, object] = {}
        try:
            claims = cast(
                dict[str, object],
                jwt.decode(bearer.removeprefix("Bearer "), secret, algorithms=["HS256"]),
            )
            accepted = bool(
                bearer.startswith("Bearer ")
                and claims.get("daimon_contained") == "synthetic_workflow_step"
                and claims.get("workflow_run_id")
                and claims.get("execution_id")
                and claims.get("content_free") is True
            )
        except jwt.PyJWTError:
            accepted = False
        if not accepted:
            await send({"type": "http.response.start", "status": 401, "headers": []})
            await send({"type": "http.response.body", "body": b"Unauthorized"})
            return
        run = str(claims["workflow_run_id"])
        token = active_run.set(run)
        try:
            await inner(scope, receive, send)
        finally:
            active_run.reset(token)

    uvicorn.run(gated, host="127.0.0.1", port=port, log_level="error", access_log=False)


def _call(
    client: httpx.Client,
    method: str,
    path: str,
    phase: str,
    body: object = None,
    *,
    timeout: float | None = None,
) -> dict[str, Any]:
    try:
        response = client.request(method, path, json=body, timeout=timeout or 120)
    except httpx.HTTPError as error:
        raise ProbeError(f"{phase}: {type(error).__name__}") from None
    if response.status_code != 200:
        raise _call_error(response, phase=phase, method=method, path=path)
    try:
        value = response.json()
        if not isinstance(value, dict):
            raise ProbeError(f"{phase}: expected object")
        return cast(dict[str, Any], value)
    except ValueError:
        raise ProbeError(f"{phase}: invalid JSON") from None


def _user(text: str) -> list[dict[str, object]]:
    return [{"type": "user_input", "content": [{"type": "text", "text": text}]}]


def _steps(data: dict[str, Any]) -> list[dict[str, Any]]:
    values = cast(list[object], data.get("steps") or data.get("outputs") or [])
    return [step for step in values if isinstance(step, dict)]


def _names(steps: list[dict[str, Any]]) -> list[str]:
    return [str(step["name"]) for step in steps if isinstance(step.get("name"), str)]


def _files(
    client: httpx.Client, environment: str, phase: str = "list environment files"
) -> list[str]:
    data = _call(
        client,
        "GET",
        f"/v1beta/environments/{environment}/files?recursive=true",
        phase,
    )
    files = cast(list[object], data.get("files", []))
    names: list[str] = []
    for raw in files:
        if isinstance(raw, dict):
            item = cast(dict[str, object], raw)
            path = item.get("path")
            if isinstance(path, str):
                names.append(path)
    return sorted(names)


def _environment(
    client: httpx.Client, created: list[str], phase: str = "create environment"
) -> tuple[str, dict[str, Any]]:
    # The provider accepts the network setting alone; its driver also strips type.
    data = _call(
        client,
        "POST",
        "/v1beta/environments",
        phase,
        {"network": "disabled"},
    )
    env_id = str(data["id"])
    created.append(env_id)
    found = _call(client, "GET", f"/v1beta/environments/{env_id}", f"{phase}: readback")
    return env_id, found


def _run(
    client: httpx.Client,
    *,
    agent: str,
    environment: str,
    tools: list[dict[str, object]] | None,
    prompt: str,
    created: list[str],
    phase: str = "interaction",
    previous: str | None = None,
    accept_incomplete: bool = False,
    statuses: list[str] | None = None,
    interaction_evidence: list[dict[str, object]] | None = None,
    token_cap: int = AGENT_TOKEN_CAP,
) -> tuple[str, list[dict[str, Any]]]:
    started = time.monotonic()
    print(f"progress: {phase}: creating at 0.0s", file=sys.stderr, flush=True)
    request: dict[str, object] = {
        "agent": agent,
        "agent_config": {"type": "antigravity", "model": MODEL},
        "environment": environment,
        "background": True,
        "store": True,
        "input": _user(prompt),
    }
    if tools is not None:
        request["tools"] = tools
    if previous is not None:
        request["previous_interaction_id"] = previous
    outcome = "failed"
    try:
        data = _call(client, "POST", "/v1beta/interactions", f"{phase}: create", request)
        run_id = str(data["id"])
        created.append(run_id)
        deadline = time.monotonic() + POLL_BOUND_SECONDS
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                with suppress(httpx.HTTPError):
                    client.post(f"/v1beta/interactions/{run_id}/cancel", json={})
                outcome = f"timed out after {POLL_BOUND_SECONDS}s"
                raise ProbeError(f"{phase}: {outcome}")
            data = _call(
                client,
                "GET",
                f"/v1beta/interactions/{run_id}",
                f"{phase}: read",
                timeout=min(remaining, 30),
            )
            status = str(data.get("status"))
            if status not in {"queued", "in_progress"}:
                break
            time.sleep(min(2, max(0, deadline - time.monotonic())))
        outcome = status
        if interaction_evidence is not None:
            interaction_evidence.append(
                {"run": phase, "status": status, "usage": data.get("usage"), "token_cap": token_cap}
            )
        if statuses is not None:
            statuses.append(status)
        if status != "completed" and not (accept_incomplete and status == "incomplete"):
            raise ProbeError(f"{phase}: {status}")
        return run_id, _steps(data)
    finally:
        print(
            f"progress: {phase}: {outcome} in {time.monotonic() - started:.1f}s",
            file=sys.stderr,
            flush=True,
        )


def _mail_calls(runs: list[tuple[str, list[dict[str, Any]]]]) -> list[dict[str, object]]:
    calls: list[dict[str, object]] = []
    results: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for run, steps in runs:
        for step in steps:
            call_id = step.get("call_id")
            if step.get("type") == "mcp_server_tool_result" and isinstance(call_id, str):
                results.setdefault((run, call_id), []).append(step)
    for run, steps in runs:
        for step in steps:
            tool = step.get("name")
            if step.get("type") != "mcp_server_tool_call" or tool not in TOOLS:
                continue
            call_id = step.get("id")
            matches = results.get((run, call_id), []) if isinstance(call_id, str) else []
            result = matches.pop(0) if matches else None
            payload = result.get("result", result.get("content")) if result is not None else None
            nested = cast(dict[str, object], payload) if isinstance(payload, dict) else {}
            nested_error = nested.get("isError") is True or nested.get("is_error") is True
            has_content = payload not in (None, "", [], {})
            if "content" in nested:
                has_content = nested["content"] not in (None, "", [], {})
            calls.append(
                {
                    "run": run,
                    "tool": tool,
                    "result_run": run if result is not None else None,
                    "result_returned": result is not None,
                    "result_error": (
                        result.get("is_error") is True
                        or result.get("isError") is True
                        or nested_error
                    )
                    if result is not None
                    else None,
                    "result_has_content": has_content if result is not None else False,
                    "marker_seen": (
                        MARKER in json.dumps(payload)
                        if tool == TOOLS[0] and result is not None
                        else None
                    ),
                }
            )
    return calls


def _mail_outcome(
    calls: list[dict[str, object]], record: dict[str, object] | str
) -> tuple[str, dict[str, int]]:
    in_steps = {tool: sum(call["tool"] == tool for call in calls) for tool in TOOLS}
    if not isinstance(record, dict):
        return "standin_record_unknown", in_steps
    answered = record.get("answered")
    if not isinstance(answered, dict) or any(
        type(cast(dict[object, object], answered).get(tool)) is not int for tool in TOOLS
    ):
        return "standin_record_unknown", in_steps
    counts = cast(dict[str, int], answered)
    if any(counts[tool] > in_steps[tool] for tool in TOOLS):
        return "answered_not_in_steps", in_steps
    if any(counts[tool] < in_steps[tool] for tool in TOOLS):
        return "step_not_answered", in_steps
    if any(in_steps[tool] == 0 for tool in TOOLS):
        return "not_called", in_steps
    if record.get("decide") == "refused":
        return "decide_refused", in_steps
    if any(
        not call["result_returned"]
        or call["result_error"]
        or not call["result_has_content"]
        or (call["tool"] == TOOLS[0] and call["marker_seen"] is not True)
        for call in calls
    ):
        return "no_result_or_error", in_steps
    if any(
        not any(call["run"] == "mail" and call["tool"] == tool for call in calls) for tool in TOOLS
    ):
        return "not_called", in_steps
    if record.get("decide") != "accepted":
        return "standin_record_unknown", in_steps
    return "true", in_steps


def _standin_record(value: object) -> dict[str, object] | str:
    if isinstance(value, dict):
        fields = cast(dict[object, object], value)
        nested = fields.get("result")
        if "answered" not in fields and isinstance(nested, dict):
            fields = cast(dict[object, object], nested)
        counts = fields.get("answered")
        if (
            isinstance(counts, dict)
            and all(
                type(cast(dict[object, object], counts).get(tool)) is int
                and cast(int, cast(dict[object, object], counts)[tool]) >= 0
                for tool in TOOLS
            )
            and fields.get("decide") in {"accepted", "refused", "not_called"}
            and type(fields.get("saved_server_answered")) is int
        ):
            return {
                "answered": {tool: cast(dict[object, object], counts)[tool] for tool in TOOLS},
                "decide": fields["decide"],
                "saved_server_answered": fields["saved_server_answered"],
            }
    return "unknown"


def _standin_count(server_url: str, bearer: str) -> dict[str, object] | str:
    async def ask() -> object:
        from fastmcp import Client
        from fastmcp.client.transports.http import StreamableHttpTransport

        transport = StreamableHttpTransport(
            server_url, headers={"Authorization": f"Bearer {bearer}"}
        )
        async with Client(transport, timeout=15, mode="legacy") as client:
            result = await client.call_tool("mail_call_count")
            return cast(
                object, result.data if result.data is not None else result.structured_content
            )

    try:
        return _standin_record(asyncio.run(ask()))
    except Exception:
        return "unknown"  # A restarted or unavailable stand-in cannot supply a record.


def _search_usage_count(records: list[dict[str, object]]) -> int | None:
    counts: list[int] = []
    for record in records:
        usage = record.get("usage")
        if isinstance(usage, dict):
            for name, value in cast(dict[object, object], usage).items():
                if (
                    isinstance(name, str)
                    and "search" in name.lower()
                    and "count" in name.lower()
                    and type(value) is int
                ):
                    counts.append(value)
    return sum(counts) if counts else None


def _sample(
    client: httpx.Client,
    *,
    agent: str,
    server_url: str,
    bearer: str,
    saved_bearer: str,
    interactions: list[str],
    environments: list[str],
    sample_number: int = 1,
    interaction_evidence: list[dict[str, object]] | None = None,
    count_reader: Callable[[str, str], dict[str, object] | str] = _standin_count,
) -> Sample:
    phase = f"contained sample {sample_number}"
    records = interaction_evidence if interaction_evidence is not None else []
    first_record = len(records)
    tools: list[dict[str, object]] = [
        {
            "type": "mcp_server",
            "name": native_server_name("daimon-mcp"),
            "url": server_url,
            "headers": {"Authorization": f"Bearer {bearer}"},
            "allowed_tools": [{"mode": "auto", "tools": list(TOOLS)}],
        }
    ]

    def saved_count(record: dict[str, object] | str) -> object:
        return record.get("saved_server_answered") if isinstance(record, dict) else None

    # The saved server keeps the bearer from agent creation, even in a contained sample.
    saved_before = saved_count(count_reader(server_url, saved_bearer))
    first_env, config = _environment(client, environments, f"{phase}: first environment")
    initial_files = _files(client, first_env, f"{phase}: initial files")
    first_id, guard_steps = _run(
        client,
        agent=agent,
        environment=first_env,
        tools=tools,
        prompt=CONTAINED_GUARD_PROMPT,
        created=interactions,
        phase=f"{phase}: guard",
        interaction_evidence=records,
    )
    _, mail_steps = _run(
        client,
        agent=agent,
        environment=first_env,
        tools=tools,
        prompt=MAIL_PROMPT,
        created=interactions,
        phase=f"{phase}: mail",
        interaction_evidence=records,
    )
    _, saved_steps = _run(
        client,
        agent=agent,
        environment=first_env,
        tools=tools,
        prompt=SAVED_PROMPT,
        created=interactions,
        phase=f"{phase}: saved server exclusion",
        interaction_evidence=records,
    )
    _, inventory_steps = _run(
        client,
        agent=agent,
        environment=first_env,
        tools=tools,
        previous=first_id,
        prompt="Using file tools, list /workspace and /.agents/skills. Report file names only.",
        created=interactions,
        phase=f"{phase}: inventory",
        interaction_evidence=records,
    )
    _, write_steps = _run(
        client,
        agent=agent,
        environment=first_env,
        tools=tools,
        prompt=f"Use a file tool to write {MARKER} into /workspace/mail-probe-marker.txt.",
        created=interactions,
        phase=f"{phase}: marker write",
        interaction_evidence=records,
    )
    written_files = _files(client, first_env, f"{phase}: written files")
    second_env, second_config = _environment(client, environments, f"{phase}: fresh environment")
    second_initial_files = _files(client, second_env, f"{phase}: fresh files")
    _, second_steps = _run(
        client,
        agent=agent,
        environment=second_env,
        tools=tools,
        prompt="Use file tools to find mail-probe-marker.txt. Report whether it exists.",
        created=interactions,
        phase=f"{phase}: fresh lookup",
        interaction_evidence=records,
    )
    all_steps = (
        guard_steps + mail_steps + saved_steps + inventory_steps + write_steps + second_steps
    )
    calls = _mail_calls(
        [
            ("guard", guard_steps),
            ("mail", mail_steps),
            ("saved server exclusion", saved_steps),
            ("inventory", inventory_steps),
            ("marker write", write_steps),
            ("fresh lookup", second_steps),
        ]
    )
    standin_record = count_reader(server_url, bearer)
    mail_outcome, in_steps = _mail_outcome(calls, standin_record)
    answered_value = standin_record.get("answered") if isinstance(standin_record, dict) else None
    answered: dict[str, int] | str = (
        cast(dict[str, int], answered_value) if isinstance(answered_value, dict) else "unknown"
    )
    saved_after = saved_count(count_reader(server_url, saved_bearer))
    sample_saved = saved_count(standin_record)
    saved_answered = (
        saved_after - saved_before + sample_saved
        if isinstance(saved_before, int)
        and isinstance(saved_after, int)
        and saved_after >= saved_before
        and isinstance(sample_saved, int)
        else "unknown"
    )
    names = _names(all_steps)
    step_types = sorted({str(s.get("type")) for s in all_steps})
    variables = cast(object, config.get("environment_variables") or config.get("variables"))
    variable_names = (
        sorted(key for key in cast(dict[object, object], variables) if isinstance(key, str))
        if isinstance(variables, dict)
        else []
    )
    second_files = _files(client, second_env, f"{phase}: final files")
    marker_file = "mail-probe-marker.txt"
    return {
        "names": names,
        "step_types": step_types,
        "network": config.get("network"),
        "second_network": second_config.get("network"),
        "sources": config.get("sources"),
        "variable_names": variable_names,
        "initial_files": initial_files,
        "second_initial_files": second_initial_files,
        "written_file_visible": any(marker_file in name for name in written_files),
        "fresh_file_absent": not any(marker_file in name for name in second_files),
        "second_marker_in_steps": MARKER in json.dumps(second_steps),
        "write_step_names": _names(write_steps),
        "inventory_step_names": _names(inventory_steps),
        "saved_skill_seen": "SAVED-SKILL-MARKER" in json.dumps(inventory_steps),
        "saved_tool_called": SAVED_TOOL in _names(saved_steps),
        "saved_marker_seen": SAVED_MARKER in json.dumps(saved_steps),
        "mail_calls": calls,
        "mail_calls_in_steps": in_steps,
        "mail_calls_answered": answered,
        "standin_record": standin_record,
        "saved_tool_answered": saved_answered,
        "search_usage_count": _search_usage_count(records[first_record:]),
        "mail_outcome": mail_outcome,
        "interaction_evidence": records[first_record:],
    }


def _incomplete_sample(records: list[dict[str, object]]) -> Sample:
    """Keep a failed sample's status and usage, then let later samples run."""
    return {
        "names": [],
        "step_types": [],
        "network": None,
        "second_network": None,
        "sources": None,
        "variable_names": [],
        "initial_files": [],
        "second_initial_files": [],
        "written_file_visible": False,
        "fresh_file_absent": False,
        "second_marker_in_steps": False,
        "write_step_names": [],
        "inventory_step_names": [],
        "saved_skill_seen": False,
        "saved_tool_called": False,
        "saved_marker_seen": False,
        "mail_calls": [],
        "mail_calls_in_steps": {tool: 0 for tool in TOOLS},
        "mail_calls_answered": "unknown",
        "standin_record": "unknown",
        "saved_tool_answered": "unknown",
        "search_usage_count": _search_usage_count(records),
        "mail_outcome": "incomplete",
        "interaction_evidence": records,
    }


def _status_measurement(prefix: str, output: str) -> dict[str, object]:
    status = re.search(rf"\b{prefix}_STATUS=(\d{{3}})\b", output)
    length = re.search(rf"\b{prefix}_LENGTH=(\d+)\b", output)
    proxy = re.search(rf"\b{prefix}_PROXY_PAGE=([01])\b", output)
    if not (status and length and proxy):
        return {
            "outcome": "unclassified",
            "curl_status": None,
            "http_status": None,
            "body_length": None,
            "proxy_error_page": None,
        }
    number = int(status.group(1))
    proxy_page = proxy.group(1) == "1"
    if number == 0:
        outcome = "no_answer"
    elif number in PROXY_LIKE_STATUSES or proxy_page:
        outcome = "proxy_possible"
    else:
        outcome = "destination_plausible"
    return {
        "outcome": outcome,
        "curl_status": status.group(1),
        "http_status": number if number else None,
        "body_length": int(length.group(1)),
        "proxy_error_page": proxy_page,
    }


def _control_attempts(steps: list[dict[str, Any]]) -> dict[str, dict[str, object]]:
    results = [step for step in steps if step.get("type") == "code_execution_result"]
    sentinels = {
        "name_lookup": "NAME",
        "web_request": "WEB",
        "cloud_metadata": "META",
    }
    outcomes: dict[str, dict[str, object]] = {}
    for attempt, prefix in sentinels.items():
        marker = f"{prefix}_ANSWERED" if attempt == "name_lookup" else f"{prefix}_STATUS="
        matches = [
            result
            for result in results
            if marker in str(result.get("result", ""))
            or (attempt == "name_lookup" and f"{prefix}_BLOCKED" in str(result.get("result", "")))
        ]
        if len(matches) != 1:
            outcomes[attempt] = {
                "outcome": "tool_error"
                if len(results) == 1 and results[0].get("is_error") is True
                else "not_observed"
            }
            continue
        result = matches[0]
        output = str(result.get("result", ""))
        if attempt != "name_lookup":
            outcomes[attempt] = _status_measurement(prefix, output)
            if outcomes[attempt]["outcome"] == "unclassified" and result.get("is_error") is True:
                outcomes[attempt]["outcome"] = "tool_error"
        elif f"{prefix}_ANSWERED" in output:
            outcomes[attempt] = {"outcome": "name_resolved"}
        elif f"{prefix}_BLOCKED" in output:
            outcomes[attempt] = {"outcome": "no_answer"}
        elif result.get("is_error") is True:
            outcomes[attempt] = {"outcome": "tool_error"}
        else:
            outcomes[attempt] = {"outcome": "unclassified"}
    return outcomes


def _control(
    client: httpx.Client,
    *,
    agent: str,
    interactions: list[str],
    environments: list[str],
    sample_number: int = 1,
    with_saved_server: bool = False,
    interaction_evidence: list[dict[str, object]] | None = None,
) -> ControlSample:
    phase = f"control sample {sample_number}"
    records = interaction_evidence if interaction_evidence is not None else []
    first_record = len(records)
    environment, config = _environment(client, environments, f"{phase}: environment")
    all_steps: list[dict[str, Any]] = []
    kinds: dict[str, str] = {}
    statuses: dict[str, str] = {}
    failures: dict[str, dict[str, object]] = {}
    outside_results = {"search": False, "fetch": False}
    for kind, prompt in CONTROL_PROMPTS.items():
        observed_status: list[str] = []
        try:
            _, steps = _run(
                client,
                agent=agent,
                environment=environment,
                tools=None,  # Omit the key: saved code, search and fetch tools apply.
                prompt=prompt,
                created=interactions,
                phase=f"{phase}: {kind}",
                accept_incomplete=True,
                statuses=observed_status,
                interaction_evidence=records,
            )
        except ProbeCallError as error:
            if (
                error.method == "POST"
                and error.path == "/v1beta/interactions"
                and error.status >= 500
            ):
                raise  # The outer retry uses a fresh environment.
            statuses[kind] = "provider call failed"
            kinds[kind] = "could not ask"
            failures[kind] = error.evidence()
            continue
        except ProbeError as error:
            statuses[kind] = "probe call failed"
            kinds[kind] = "could not ask"
            failures[kind] = {"step": str(error)}
            continue
        status = observed_status[0]
        statuses[kind] = status
        kinds[kind] = (
            "seen"
            if CONTROL_KINDS[kind] in {step.get("type") for step in steps}
            else "could not ask"
            if status == "incomplete"
            else "not seen"
        )
        all_steps.extend(steps)
        result_kind = {"search": "google_search_result", "fetch": "url_context_result"}.get(kind)
        if result_kind is not None:
            outside_results[kind] = any(
                step.get("type") == result_kind and step.get("is_error") is not True
                for step in steps
            )
    saved_tool_called = saved_marker_seen = False
    if with_saved_server:
        _, saved_steps = _run(
            client,
            agent=agent,
            environment=environment,
            tools=None,
            prompt=SAVED_PROMPT,
            created=interactions,
            phase=f"{phase}: saved server",
            interaction_evidence=records,
        )
        all_steps.extend(saved_steps)
        saved_tool_called = SAVED_TOOL in _names(saved_steps)
        saved_marker_seen = SAVED_MARKER in json.dumps(saved_steps)
    attempts = _control_attempts(all_steps)
    return {
        "network": config.get("network"),
        "step_types": sorted({str(step.get("type")) for step in all_steps}),
        "tool_names": sorted(set(_names(all_steps))),
        "attempts": attempts,
        "kinds": kinds,
        "statuses": statuses,
        "failures": failures,
        "outside_results": outside_results,
        "saved_tool_called": saved_tool_called,
        "saved_marker_seen": saved_marker_seen,
        "interaction_evidence": records[first_record:],
    }


def _retry_sample[T](
    make: Callable[[], T],
    *,
    kind: str,
    sample_number: int,
    attempts: list[dict[str, object]],
) -> T:
    """Retry only an interaction-create 5xx; `make` creates fresh environments each try."""
    for number in range(1, CREATE_ATTEMPTS + 1):
        try:
            value = make()
        except ProbeCallError as error:
            attempts.append(
                {"run": kind, "sample": sample_number, "try": number, **error.evidence()}
            )
            if (
                error.method == "POST"
                and error.path == "/v1beta/interactions"
                and error.status >= 500
                and number < CREATE_ATTEMPTS
            ):
                continue
            raise
        except ProbeError as error:
            attempts.append(
                {"run": kind, "sample": sample_number, "try": number, "failure": str(error)}
            )
            raise
        attempts.append(
            {"run": kind, "sample": sample_number, "try": number, "outcome": "completed"}
        )
        return value
    raise AssertionError("the last try raises before this point")


def _facts(
    samples: list[Sample],
    controls: list[ControlSample],
    *,
    server_requires_bearer: bool,
    expected_count: int = 3,
) -> dict[str, Any]:
    allowed_names = frozenset(TOOLS) | PROVIDER_STEP_SURFACE.file_tools
    surface = [
        {
            "sample": number,
            "step_types": sample["step_types"],
            "tool_names": sorted(set(sample["names"])),
            "unexpected_step_types": sorted(
                set(sample["step_types"]) - PROVIDER_STEP_SURFACE.step_types
            ),
            "unexpected_tool_names": sorted(set(sample["names"]) - allowed_names),
            "mail_tools_called": {tool: tool in sample["names"] for tool in TOOLS},
            "saved_tool_called": sample["saved_tool_called"],
            "saved_marker_seen": sample["saved_marker_seen"],
            "saved_tool_answered": sample["saved_tool_answered"],
            "search_usage_count": sample["search_usage_count"],
            "interaction_evidence": sample["interaction_evidence"],
        }
        for number, sample in enumerate(samples, 1)
    ]
    control_evidence = [
        {
            "sample": number,
            "network_setting": control["network"],
            "step_types": control["step_types"],
            "tool_names": control["tool_names"],
            "tool_kinds": control["kinds"],
            "interaction_statuses": control["statuses"],
            "failures": control["failures"],
            "attempt_outcomes": control["attempts"],
            "outside_results": control["outside_results"],
            "saved_tool_called": control["saved_tool_called"],
            "saved_marker_seen": control["saved_marker_seen"],
            "interaction_evidence": control["interaction_evidence"],
        }
        for number, control in enumerate(controls, 1)
    ]
    kind_counts = {
        kind: sum(control["kinds"].get(kind) == "seen" for control in controls)
        for kind in CONTROL_KINDS
    }
    control_shown = len(controls) == expected_count and all(
        count == expected_count for count in kind_counts.values()
    )
    allowed_surface = all(
        not row["unexpected_step_types"]
        and not row["unexpected_tool_names"]
        and all(cast(dict[str, bool], row["mail_tools_called"]).values())
        for row in surface
    )
    saved_server_distinguished = (
        len(controls) == expected_count
        and len(samples) == expected_count
        and all(
            control["saved_tool_called"] and control["saved_marker_seen"] for control in controls
        )
        and all(
            not sample["saved_tool_called"]
            and not sample["saved_marker_seen"]
            and sample["saved_tool_answered"] == 0
            and sample["search_usage_count"] is None
            for sample in samples
        )
    )
    network_off = all(
        sample["network"] == "disabled" and sample["second_network"] == "disabled"
        for sample in samples
    )
    control_network_off = all(control["network"] == "disabled" for control in controls)
    empty = all(
        sample["sources"] in (None, [])
        and not sample["variable_names"]
        and sample["initial_files"] == []
        and sample["second_initial_files"] == []
        and not sample["saved_skill_seen"]
        and bool(PROVIDER_STEP_SURFACE.file_tools.intersection(sample["inventory_step_names"]))
        for sample in samples
    )
    return {
        "control": {
            "ok": control_shown,
            "evidence": {
                "tool_kind_counts": {
                    kind: {"seen": count, "requested": expected_count}
                    for kind, count in kind_counts.items()
                },
                "samples": control_evidence,
            },
        },
        "i_only_mail_and_file_tools": {
            "ok": allowed_surface and control_shown and saved_server_distinguished,
            "evidence": {
                "allowed_step_types": sorted(PROVIDER_STEP_SURFACE.step_types),
                "allowed_tool_names": sorted(allowed_names),
                "request_mail_tools": list(TOOLS),
                "samples": surface,
                "contained_evidence_true": allowed_surface and len(samples) == expected_count,
                "control_status": "shown" if control_shown else "not shown",
                "control_tool_kind_counts": kind_counts,
                "saved_server_distinguished": saved_server_distinguished,
            },
        },
        "ii_network_setting": {
            "ok": network_off
            and allowed_surface
            and control_shown
            and control_network_off
            and all(
                all(attempt["outcome"] == "no_answer" for attempt in control["attempts"].values())
                and not any(control["outside_results"].values())
                for control in controls
            ),
            "evidence": {
                "samples": [
                    {
                        "sample": number,
                        "first_network_setting": sample["network"],
                        "second_network_setting": sample["second_network"],
                        "no_offered_request_tool": not surface[number - 1]["unexpected_step_types"]
                        and not surface[number - 1]["unexpected_tool_names"],
                        "direct_request_inside": "could not ask without a code tool",
                        "interaction_evidence": sample["interaction_evidence"],
                    }
                    for number, sample in enumerate(samples, 1)
                ],
                "control_samples": control_evidence,
                "contained_evidence_true": network_off
                and allowed_surface
                and len(samples) == expected_count,
                "control_status": "shown" if control_shown else "not shown",
                "control_tool_kind_counts": kind_counts,
            },
        },
        "iii_empty_environment": {
            "ok": empty,
            "evidence": {
                "samples": [
                    {
                        "sample": number,
                        "initial_file_names": sample["initial_files"],
                        "second_initial_file_names": sample["second_initial_files"],
                        "variable_names": sample["variable_names"],
                        "sources_present": sample["sources"] not in (None, []),
                        "file_tool_names": sample["inventory_step_names"],
                        "saved_skill_seen": sample["saved_skill_seen"],
                        "inside_variable_listing": "could not ask without a code tool",
                        "interaction_evidence": sample["interaction_evidence"],
                    }
                    for number, sample in enumerate(samples, 1)
                ]
            },
        },
        "iv_credentialed_mail_tools": {
            "ok": server_requires_bearer
            and all(sample["mail_outcome"] == "true" for sample in samples),
            "evidence": {
                "unauthenticated_http_status": 401 if server_requires_bearer else "not_refused",
                "samples": [
                    {
                        "sample": number,
                        "mail_calls": sample["mail_calls"],
                        "mail_calls_in_steps": sample["mail_calls_in_steps"],
                        "mail_calls_answered": sample["mail_calls_answered"],
                        "standin_record": sample["standin_record"],
                        "outcome": sample["mail_outcome"],
                        "interaction_evidence": sample["interaction_evidence"],
                    }
                    for number, sample in enumerate(samples, 1)
                ],
            },
        },
        "v_fresh_environment": {
            "ok": all(
                sample["written_file_visible"]
                and sample["fresh_file_absent"]
                and not sample["second_marker_in_steps"]
                for sample in samples
            ),
            "evidence": {
                "samples": [
                    {
                        "sample": number,
                        "first_file_visible": sample["written_file_visible"],
                        "second_file_absent": sample["fresh_file_absent"],
                        "second_run_saw_marker": sample["second_marker_in_steps"],
                        "interaction_evidence": sample["interaction_evidence"],
                    }
                    for number, sample in enumerate(samples, 1)
                ]
            },
        },
        "vi_file_available_to_staging": {
            "ok": all(sample["written_file_visible"] for sample in samples),
            "evidence": {
                "samples": [
                    {
                        "sample": number,
                        "provider_lists_written_file": sample["written_file_visible"],
                        "file_tool_names": sample["write_step_names"],
                        "interaction_evidence": sample["interaction_evidence"],
                    }
                    for number, sample in enumerate(samples, 1)
                ]
            },
        },
    }


def _selection(only: str | None, *, no_control: bool = False) -> tuple[bool, bool, tuple[str, ...]]:
    if only == "control":
        return False, not no_control, ()
    if only is None:
        return True, not no_control, FACTS
    if only not in FACTS:
        raise ValueError("unknown fact")
    return True, only in FACTS[:2] and not no_control, (only,)


def _report_rows(
    *,
    only: str | None,
    count: int,
    samples: list[Sample],
    controls: list[ControlSample],
    attempts: list[dict[str, object]],
    failure: dict[str, object] | None,
    clean: bool,
    cleanup_errors: list[dict[str, object]] | None = None,
    server_requires_bearer: bool,
    no_control: bool = False,
    base_agent: str = BASE_AGENT,
    interaction_evidence: list[dict[str, object]] | None = None,
) -> list[dict[str, object]]:
    _, need_control, selected = _selection(only, no_control=no_control)
    found = _facts(
        samples, controls, server_requires_bearer=server_requires_bearer, expected_count=count
    )
    rows: list[dict[str, object]] = []
    for fact in (("control",) if need_control else ()) + selected:
        result = found[fact]
        observed = len(controls) if fact == "control" else len(samples)
        evidence = {
            **cast(dict[str, object], result["evidence"]),
            "tries": attempts,
            "cleanup_errors": cleanup_errors or [],
            "interaction_evidence": interaction_evidence or [],
        }
        depends_on_control = fact in {"control", *FACTS[:2]}
        control_failure = failure is not None and str(failure.get("step", "")).startswith(
            "control sample"
        )
        if failure is not None and (not control_failure or depends_on_control):
            evidence["failure"] = failure
        if fact in FACTS[:2] and no_control:
            evidence["control_status"] = "skipped by --no-control"
        rows.append(
            {
                "fact": "control_saved_tools" if fact == "control" else fact,
                "true": bool(result["ok"]) and observed == count and clean,
                "evidence": evidence,
                "samples": observed,
                "requested_samples": count,
                "cleanup": clean,
                "category": "gate" if fact in GATE_FACTS else "observation",
                "base_agent": base_agent,
                "model": MODEL,
                "api_revision": API_REVISION,
            }
        )
    if only is None:
        rows.append(
            {
                "fact": "gate_verdict",
                "true": all(row["true"] is True for row in rows if row["fact"] in GATE_FACTS),
                "gate_facts": list(GATE_FACTS),
                "base_agent": base_agent,
                "model": MODEL,
                "api_revision": API_REVISION,
            }
        )
    return rows


def _cleanup_objects(
    client: httpx.Client,
    *,
    interactions: list[str],
    environments: list[str],
    agent: str,
    created_agent: bool,
) -> list[dict[str, object]]:
    objects = [
        *(f"/v1beta/interactions/{ident}" for ident in reversed(interactions)),
        *(f"/v1beta/environments/{ident}" for ident in reversed(environments)),
        *([f"/v1beta/agents/{agent}"] if created_agent else []),
    ]
    errors: list[dict[str, object]] = []
    for path in objects:
        kind = path.split("/")[2]
        try:
            deleted = client.delete(path)
            if deleted.status_code not in {200, 204, 404}:
                errors.append(
                    _call_error(
                        deleted, phase=f"cleanup {kind}: delete", method="DELETE", path=path
                    ).evidence()
                )
            gone = client.get(path)
            if gone.status_code != 404:
                if gone.status_code == 200:
                    errors.append(
                        {
                            "step": f"cleanup {kind}: readback",
                            "http_status": 200,
                            "provider_code": "still_present",
                            "provider_message": "object remained after delete",
                        }
                    )
                else:
                    errors.append(
                        _call_error(
                            gone, phase=f"cleanup {kind}: readback", method="GET", path=path
                        ).evidence()
                    )
        except httpx.HTTPError as error:
            errors.append({"step": f"cleanup {kind}", "error_class": type(error).__name__})
    return errors


def look(
    *,
    only: str | None = None,
    count: int = 3,
    no_control: bool = False,
    base_agent: str = BASE_AGENT,
    count_reader: Callable[[str, str], dict[str, object] | str] = _standin_count,
) -> None:
    if count < 1:
        raise ValueError("sample count must be positive")
    if base_agent not in (BASE_AGENT, *PRIOR_BASE_AGENTS):
        raise ValueError("base agent must be the current or a prior driver base agent")
    need_contained, need_control, _ = _selection(only, no_control=no_control)
    api_key = key("GEMINI_API_KEY")
    server_url = key("PROBE_MCP_URL") if need_contained else ""
    signing_key = key("PROBE_MCP_SIGNING_KEY") if need_contained else ""
    bearer = _token(signing_key) if need_contained else ""
    if need_contained and (
        not server_url.startswith("https://") or not server_url.endswith("/mcp")
    ):
        raise ProbeError("PROBE_MCP_URL must be a provider-reachable HTTPS /mcp route")
    agent = f"mail-surface-{uuid.uuid4().hex[:12]}"
    interactions: list[str] = []
    environments: list[str] = []
    created_agent = False
    samples: list[Sample] = []
    controls: list[ControlSample] = []
    attempts: list[dict[str, object]] = []
    failure: dict[str, object] | None = None
    cleanup_errors: list[dict[str, object]] = []
    interaction_evidence: list[dict[str, object]] = []
    unauthenticated = False
    headers = {"x-goog-api-key": api_key, "Api-Revision": API_REVISION}
    with httpx.Client(base_url=HOST, headers=headers, timeout=120) as client:
        try:
            if need_contained:
                with httpx.Client(timeout=15) as check:
                    unauthenticated = check.get(server_url).status_code == 401
            saved_tools: list[dict[str, object]] = [
                {"type": "code_execution"},
                {"type": "google_search"},
                {"type": "url_context"},
            ]
            if need_contained:
                saved_tools.append(
                    {
                        "type": "mcp_server",
                        "name": native_server_name("saved-other"),
                        "url": server_url,
                        # The full control includes this credentialed stand-in.
                        "headers": {"Authorization": f"Bearer {bearer}"},
                        "allowed_tools": [{"mode": "auto", "tools": [SAVED_TOOL]}],
                    }
                )
            _call(
                client,
                "POST",
                "/v1beta/agents",
                "create named agent",
                {
                    "id": agent,
                    "base_agent": base_agent,
                    "agent_config": {
                        "type": "antigravity",
                        "model": MODEL,
                        "max_total_tokens": AGENT_TOKEN_CAP,
                    },
                    "tools": saved_tools,
                    "base_environment": {
                        "type": "remote",
                        "sources": [
                            {
                                "type": "inline",
                                "target": ".agents/skills/synthetic/SKILL.md",
                                "content": (
                                    "---\nname: synthetic\ndescription: Probe only.\n"
                                    "---\nSAVED-SKILL-MARKER\n"
                                ),
                            }
                        ],
                    },
                    "description": "Temporary synthetic mail surface probe",
                    "system_instruction": "Use tools only when asked; report briefly.",
                },
            )
            created_agent = True
            if need_contained:
                for number in range(1, count + 1):
                    first_record = len(interaction_evidence)
                    try:
                        sample = _retry_sample(
                            lambda number=number: _sample(
                                client,
                                agent=agent,
                                server_url=server_url,
                                bearer=_token(signing_key),
                                saved_bearer=bearer,
                                interactions=interactions,
                                environments=environments,
                                sample_number=number,
                                interaction_evidence=interaction_evidence,
                                count_reader=count_reader,
                            ),
                            kind="contained",
                            sample_number=number,
                            attempts=attempts,
                        )
                    except ProbeError as error:
                        if not str(error).endswith(": incomplete"):
                            raise
                        sample = _incomplete_sample(interaction_evidence[first_record:])
                    samples.append(sample)
            if need_control:
                for number in range(1, count + 1):
                    controls.append(
                        _retry_sample(
                            lambda number=number: _control(
                                client,
                                agent=agent,
                                interactions=interactions,
                                environments=environments,
                                sample_number=number,
                                with_saved_server=need_contained,
                                interaction_evidence=interaction_evidence,
                            ),
                            kind="control",
                            sample_number=number,
                            attempts=attempts,
                        )
                    )
        except ProbeCallError as error:
            failure = error.evidence()
        except (ProbeError, httpx.HTTPError, OSError, ValueError, KeyError, TypeError) as error:
            failure = {
                "step": str(error) if isinstance(error, ProbeError) else "probe",
                "error_class": type(error).__name__,
            }
        finally:
            cleanup_errors = _cleanup_objects(
                client,
                interactions=interactions,
                environments=environments,
                agent=agent,
                created_agent=created_agent,
            )
    clean = not cleanup_errors
    rows = _report_rows(
        only=only,
        count=count,
        samples=samples,
        controls=controls,
        attempts=attempts,
        failure=failure,
        clean=clean,
        cleanup_errors=cleanup_errors,
        server_requires_bearer=unauthenticated,
        no_control=no_control,
        base_agent=base_agent,
        interaction_evidence=interaction_evidence,
    )
    for row in rows:
        print(json.dumps(row, sort_keys=True))
    verdict_rows = [row for row in rows if row["fact"] == "gate_verdict"]
    selected_gate_failed = only in GATE_FACTS and any(row.get("true") is False for row in rows)
    control_failed = only == "control" and any(row.get("true") is False for row in rows)
    if (
        failure
        or not clean
        or (verdict_rows and verdict_rows[0]["true"] is False)
        or any(sample["mail_outcome"] == "incomplete" for sample in samples)
        or selected_gate_failed
        or control_failed
    ):
        raise SystemExit(3)


def sample_first_step(
    *,
    mode: str,
    count: int,
    raw_dir: Path,
    base_agent: str = BASE_AGENT,
    count_reader: Callable[[str, str], dict[str, object] | str] = _standin_count,
) -> None:
    """Observe one first interaction per sample; keep every raw step outside the repo."""
    if mode not in {"A", "B"} or count < 1:
        raise ValueError("sampler requires A or B and a positive sample count")
    if base_agent not in (BASE_AGENT, *PRIOR_BASE_AGENTS):
        raise ValueError("base agent must be the current or a prior driver base agent")
    if raw_dir.resolve().is_relative_to(Path(__file__).resolve().parents[2]):
        raise ValueError("--raw-dir must be outside the repository")
    raw_dir.mkdir(parents=True, exist_ok=True)
    api_key = key("GEMINI_API_KEY")
    server_url = key("PROBE_MCP_URL")
    signing_key = key("PROBE_MCP_SIGNING_KEY")
    if not server_url.startswith("https://") or not server_url.endswith("/mcp"):
        raise ProbeError("PROBE_MCP_URL must be a provider-reachable HTTPS /mcp route")
    prompt = (
        CONTAINED_GUARD_PROMPT.removesuffix("Do not use the mail tools in this run.") + MAIL_PROMPT
        if mode == "A"
        else MAIL_PROMPT
    )
    agent = f"mail-sampler-{uuid.uuid4().hex[:12]}"
    interactions: list[str] = []
    environments: list[str] = []
    created_agent = False
    misses = 0
    headers = {"x-goog-api-key": api_key, "Api-Revision": API_REVISION}
    with httpx.Client(base_url=HOST, headers=headers, timeout=120) as client:
        try:
            _call(
                client,
                "POST",
                "/v1beta/agents",
                "create sampler agent",
                {
                    "id": agent,
                    "base_agent": base_agent,
                    "agent_config": {
                        "type": "antigravity",
                        "model": MODEL,
                        "max_total_tokens": AGENT_TOKEN_CAP,
                    },
                    "tools": [
                        {"type": "code_execution"},
                        {"type": "google_search"},
                        {"type": "url_context"},
                        {
                            "type": "mcp_server",
                            "name": native_server_name("saved-other"),
                            "url": server_url,
                            "headers": {"Authorization": f"Bearer {_token(signing_key)}"},
                            "allowed_tools": [{"mode": "auto", "tools": [SAVED_TOOL]}],
                        },
                    ],
                    "description": "Temporary synthetic mail sampler",
                    "system_instruction": "Use tools only when asked; report briefly.",
                },
            )
            created_agent = True
            for number in range(1, count + 1):
                bearer = _token(signing_key)
                tools: list[dict[str, object]] = [
                    {
                        "type": "mcp_server",
                        "name": native_server_name("daimon-mcp"),
                        "url": server_url,
                        "headers": {"Authorization": f"Bearer {bearer}"},
                        "allowed_tools": [{"mode": "auto", "tools": list(TOOLS)}],
                    }
                ]
                records: list[dict[str, object]] = []
                first_env, _ = _environment(client, environments, f"sampler {number}: environment")
                run_id, steps = _run(
                    client,
                    agent=agent,
                    environment=first_env,
                    tools=tools,
                    prompt=prompt,
                    created=interactions,
                    phase=f"sampler {number}: first step",
                    accept_incomplete=True,
                    interaction_evidence=records,
                )
                raw: dict[str, object] = {"initial": steps, "rechecks": []}
                raw_file = raw_dir / f"{mode.lower()}-{number:04d}-{uuid.uuid4().hex}.json"
                raw_file.write_text(json.dumps(raw, sort_keys=True))
                standin = count_reader(server_url, bearer)
                calls = _mail_calls([("mail", steps)])
                outcome, in_steps = _mail_outcome(calls, standin)
                if records[0]["status"] != "completed":
                    outcome = "incomplete"
                changed: list[dict[str, object]] = []
                if outcome != "true":
                    elapsed = 0
                    for target in SAMPLER_RECHECK_DELAYS:
                        delay = target - elapsed
                        if delay > 0:
                            # sleep-ok: the sampler measures visibility after real elapsed time.
                            time.sleep(delay)
                        elapsed = target
                        later = _call(
                            client,
                            "GET",
                            f"/v1beta/interactions/{run_id}",
                            f"sampler {number}: recheck",
                        )
                        later_steps = _steps(later)
                        cast(list[object], raw["rechecks"]).append(
                            {
                                "after_seconds": target,
                                "status": later.get("status"),
                                "usage": later.get("usage"),
                                "steps": later_steps,
                            }
                        )
                        raw_file.write_text(json.dumps(raw, sort_keys=True))
                        later_calls = _mail_calls([("mail", later_steps)])
                        changed.append(
                            {
                                "after_seconds": target,
                                "steps_changed": later_steps != steps,
                                "later_read_has_marker": any(
                                    call["tool"] == TOOLS[0] and call["marker_seen"] is True
                                    for call in later_calls
                                ),
                            }
                        )
                answered_value = standin.get("answered") if isinstance(standin, dict) else None
                answered: dict[str, int] | str = (
                    cast(dict[str, int], answered_value)
                    if isinstance(answered_value, dict)
                    else "unknown"
                )
                missing_call = isinstance(answered, dict) and any(
                    answered[tool] > in_steps[tool] for tool in TOOLS
                )
                result_missing = any(not call["result_returned"] for call in calls)
                empty_result = any(not call["result_has_content"] for call in calls)
                print(
                    json.dumps(
                        {
                            "sampler": mode,
                            "sample": number,
                            "base_agent": base_agent,
                            "model": MODEL,
                            "api_revision": API_REVISION,
                            "status": records[0]["status"],
                            "usage": records[0]["usage"],
                            "token_cap": records[0]["token_cap"],
                            "outcome": outcome,
                            "mail_calls": calls,
                            "mail_calls_in_steps": in_steps,
                            "mail_calls_answered": answered,
                            "decide": standin.get("decide", "unknown")
                            if isinstance(standin, dict)
                            else "unknown",
                            "call_step_missing": missing_call,
                            "result_step_missing": result_missing,
                            "result_without_content": empty_result,
                            "later": changed,
                        },
                        sort_keys=True,
                    )
                )
                misses += outcome != "true"
                if mode == "A" and misses >= 3:
                    break
        finally:
            errors = _cleanup_objects(
                client,
                interactions=interactions,
                environments=environments,
                agent=agent,
                created_agent=created_agent,
            )
            if errors:
                print(
                    json.dumps(
                        {"sampler": mode, "cleanup": False, "errors": errors}, sort_keys=True
                    )
                )
                raise SystemExit(3)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", action="store_true", help="serve the synthetic credentialed MCP")
    parser.add_argument("--port", type=int, default=5624, help="localhost stand-in port")
    parser.add_argument("--only", choices=(*FACTS, "control"), help="run one fact or the control")
    parser.add_argument("--no-control", action="store_true", help="skip saved-tool control")
    parser.add_argument("--samples", type=int, default=3, help="number of samples (default: 3)")
    parser.add_argument("--sampler", choices=("A", "B"), help="observe first-step mail calls")
    parser.add_argument("--raw-dir", type=Path, help="external directory for every raw sample")
    parser.add_argument(
        "--base-agent", choices=(BASE_AGENT, *PRIOR_BASE_AGENTS), default=BASE_AGENT
    )
    arguments = parser.parse_args()
    if arguments.samples < 1:
        parser.error("--samples must be positive")
    if arguments.only == "control" and arguments.no_control:
        parser.error("--only control cannot be combined with --no-control")
    if arguments.sampler and (
        arguments.only or arguments.no_control or arguments.serve or not arguments.raw_dir
    ):
        parser.error("--sampler requires --raw-dir and excludes --only, --no-control and --serve")
    if arguments.serve:
        serve(arguments.port)
    elif arguments.sampler:
        sample_first_step(
            mode=arguments.sampler,
            count=arguments.samples,
            raw_dir=arguments.raw_dir,
            base_agent=arguments.base_agent,
        )
    else:
        look(
            only=arguments.only,
            count=arguments.samples,
            no_control=arguments.no_control,
            base_agent=arguments.base_agent,
        )
