"""Offline request and cleanup checks for the manual session probe."""

import json

import httpx
import pytest

from probes.manual import openai_mail_session_surface as probe


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("session_delete_status", "allowed_tools_returned"),
    [(204, True), (500, True), (204, False)],
)
async def test_probe_sends_beta_header_and_deletes_agent_after_session(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    session_delete_status: int,
    allowed_tools_returned: bool,
) -> None:
    monkeypatch.setenv("DAIMON_TEST_OPENAI_API_KEY", "synthetic-key")
    seen: list[tuple[str, str]] = []
    session_tools: list[dict[str, object]] = []
    real_client = httpx.AsyncClient

    # Synthetic replies exercise request shape and cleanup order, not provider acceptance.
    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal session_tools
        assert request.headers["authorization"] == "Bearer synthetic-key"
        assert request.headers["openai-beta"] == "agents=v1"
        path = request.url.path
        seen.append((request.method, path))
        if request.method == "POST" and path == "/v1/agents":
            body = json.loads(request.content)
            assert [tool["type"] for tool in body["tools"]] == ["web_search", "mcp", "mcp"]
            return httpx.Response(200, json={"id": "agent-one"})
        if request.method == "POST" and path == "/v1/agents/sessions":
            body = json.loads(request.content)
            assert body["agent_id"] == "agent-one"
            assert body["agent"]["tools"][0]["allowed_tools"] == ["read_mail", "decide_mail"]
            session_tools = body["agent"]["tools"]
            if not allowed_tools_returned:
                session_tools = [{**session_tools[0], "allowed_tools": None}]
            return httpx.Response(
                200, json={"id": "session-one", "agent": {"tools": session_tools}}
            )
        if request.method == "GET" and path == "/v1/agents/sessions/session-one":
            return httpx.Response(
                200,
                json={
                    "agent": {"tools": session_tools},
                    "environment": {"skills": []},
                },
            )
        if request.method == "DELETE" and path == "/v1/agents/sessions/session-one":
            return httpx.Response(session_delete_status)
        if request.method == "DELETE" and path == "/v1/agents/agent-one":
            return httpx.Response(204)
        raise AssertionError(f"unexpected request: {request.method} {path}")

    def client_factory(*args: object, **kwargs: object) -> httpx.AsyncClient:
        return real_client(
            *args,
            base_url=str(kwargs["base_url"]),
            headers=kwargs["headers"],
            transport=httpx.MockTransport(handle),
        )

    monkeypatch.setattr(httpx, "AsyncClient", client_factory)
    if session_delete_status == 500:
        with pytest.raises(httpx.HTTPStatusError):
            await probe.look()
    elif not allowed_tools_returned:
        with pytest.raises(AssertionError):
            await probe.look()
    else:
        await probe.look()
    assert seen == [
        ("POST", "/v1/agents"),
        ("POST", "/v1/agents/sessions"),
        ("GET", "/v1/agents/sessions/session-one"),
        ("DELETE", "/v1/agents/sessions/session-one"),
        ("DELETE", "/v1/agents/agent-one"),
    ]
    assert capsys.readouterr().out == (
        "Session restricted to one server and two tools.\n"
        if session_delete_status == 204 and allowed_tools_returned
        else ""
    )
