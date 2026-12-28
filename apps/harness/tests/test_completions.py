"""`/v0/complete`: write-ahead row, idempotency, restart, pruning, styles and privacy."""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path

import httpx
import pytest
from daimon_harness import relay as relay_module
from daimon_harness.completions import CompleteRefused, Completions, read_answer, request_body
from daimon_harness.providers import ApiStyle, Provider, ProviderRegistry
from daimon_harness.relay import provider_auth
from daimon_harness.service import create_app
from mux.drivers.selfhosted.wire import CompleteRequest, CompleteResponse
from mux.testing.fake_model_server import FakeModelServer, say
from mux.testing.fake_model_server import Usage as FakeUsage

KEY = "sk-provider-key-0123456789"
ACCOUNT = "user_operator_account_42"
STYLES: tuple[ApiStyle, ...] = ("chat_completions", "responses", "messages")
ALL = frozenset({"complete", "effort", "providers"})


def provider(style: ApiStyle = "chat_completions") -> Provider:
    return Provider(
        id="fake",
        api=style,
        base_url="http://upstream.test" + ("" if style == "messages" else "/v1"),
        key_env="FAKE_KEY",
        auth="x_api_key" if style == "messages" else "bearer",
    )


def request(request_id: str = "r1", **changes: object) -> CompleteRequest:
    body = {
        "request_id": request_id,
        "model": "fake/m",
        "system": "Be brief.",
        "prompt": "Title this.",
        "max_tokens": 2000,
        **changes,
    }
    return CompleteRequest.model_validate(body)


def store(
    path: Path,
    transport: httpx.AsyncBaseTransport,
    style: ApiStyle = "chat_completions",
    clock: Callable[[], float] = lambda: 1000.0,
    capabilities: frozenset[str] = ALL,
) -> Completions:
    registry = ProviderRegistry({"fake": provider(style)}, None)
    return Completions(
        path,
        registry,
        httpx.AsyncClient(transport=transport),
        provider_auth(registry, {"FAKE_KEY": KEY}),
        capabilities,
        clock,
    )


def rows(path: Path) -> list[tuple[str, str]]:
    with sqlite3.connect(path / "completions.sqlite3") as db:
        return db.execute("SELECT request_id, state FROM completions").fetchall()


def upstream_error(*_: object) -> httpx.Response:
    body = {"error": {"message": "no such model", "code": 400}, "user_id": ACCOUNT}
    return httpx.Response(400, json=body)


@pytest.mark.parametrize("style", STYLES)
async def test_each_style_answers_with_one_usage_and_the_effort_in_its_own_dialect(
    tmp_path: Path, style: ApiStyle
) -> None:
    fake = FakeModelServer()
    fake.script([say("A title", usage=FakeUsage(input_tokens=12, output_tokens=3))])
    completions = store(tmp_path, httpx.ASGITransport(app=fake), style)

    response = await completions.complete(request(effort="low"))

    assert (response.state, response.text, response.refused) == ("completed", "A title", False)
    assert response.usage is not None
    assert (response.usage.request_id, response.usage.model) == ("r1", "fake/m")
    assert (response.usage.input_tokens, response.usage.output_tokens) == (12, 3)
    (recorded,) = fake.requests
    sent = recorded.body
    assert sent["model"] == "m"
    assert sent["stream"] is True
    assert json.dumps(sent).count("Title this.") == 1
    match style:
        case "chat_completions":
            assert sent["reasoning_effort"] == "low"
            assert sent["stream_options"] == {"include_usage": True}
            assert sent["max_tokens"] == 2000
            assert sent["messages"][0] == {"role": "system", "content": "Be brief."}
        case "responses":
            assert sent["reasoning"] == {"effort": "low"}
            assert (sent["max_output_tokens"], sent["instructions"]) == (
                2000,
                "Be brief.",
            )
        case "messages":
            assert sent["thinking"] == {"type": "enabled", "budget_tokens": 1024}
            assert sent["system"] == "Be brief."
    await completions.close()


@pytest.mark.parametrize("style", ["chat_completions", "responses", "messages"])
async def test_a_call_held_to_hosts_names_them_in_each_style_or_is_refused(
    tmp_path: Path, style: ApiStyle
) -> None:
    fake = FakeModelServer()
    fake.script([say("A title")])
    transport = httpx.ASGITransport(app=fake)
    held = request(hosts={"only": ["acme", "zeta"], "no_retention": True})
    unable = store(tmp_path / "unable", transport, style, capabilities=ALL | {"hosts"})
    with pytest.raises(CompleteRefused) as refused:
        await unable.complete(held)
    assert (refused.value.status, fake.requests) == (422, []), "never sent without its hosts"
    chooses = {"fake": replace(provider(style), host_choice=True)}
    able = store(tmp_path / "able", transport, style, capabilities=ALL | {"hosts"})
    able.registry = ProviderRegistry(chooses, None)
    await able.complete(held)
    (recorded,) = fake.requests
    assert recorded.body["provider"] == {"only": ["acme", "zeta"], "zdr": True}
    await unable.close()
    await able.close()


async def test_no_effort_sends_no_reasoning_field(tmp_path: Path) -> None:
    fake = FakeModelServer()
    fake.script([say("x")])
    completions = store(tmp_path, httpx.ASGITransport(app=fake))
    await completions.complete(request())
    (recorded,) = fake.requests
    sent = recorded.body
    assert not {"reasoning_effort", "reasoning", "thinking", "provider"} & sent.keys()
    await completions.close()


@pytest.mark.parametrize(
    ("style", "quiet", "expected"),
    [
        ("chat_completions", "none", {"reasoning_effort": "none", "max_tokens": 2000}),
        ("chat_completions", "low", {"reasoning_effort": "low", "max_tokens": 3024}),
        ("responses", "none", {"reasoning": {"effort": "none"}, "max_output_tokens": 2000}),
        ("messages", "none", {"max_tokens": 2000}),
        ("messages", "low", {"thinking": {"type": "enabled", "budget_tokens": 1024}}),
    ],
)
def test_no_effort_turns_thinking_off_or_down_as_the_model_allows(
    style: ApiStyle, quiet: str, expected: dict[str, object]
) -> None:
    body = request_body(provider(style), "m", request(), quiet)
    assert body.items() >= expected.items()
    # A model that must think gets its least thinking on top of the answer's tokens.
    limit = body.get("max_tokens", body.get("max_output_tokens"))
    assert limit == (2000 if quiet == "none" else 3024)
    assert (
        request_body(provider(style), "m", request(effort="high"), quiet).get(
            "reasoning_effort", "high"
        )
        == "high"
    ), "an asked effort wins"


async def test_same_id_and_body_returns_the_stored_answer_and_a_new_body_is_refused(
    tmp_path: Path,
) -> None:
    fake = FakeModelServer()
    fake.script([say("first"), say("second")])
    completions = store(tmp_path, httpx.ASGITransport(app=fake))

    first = await completions.complete(request())
    again = await completions.complete(request())
    with pytest.raises(CompleteRefused) as refused:
        await completions.complete(request(prompt="Something else."))

    assert again == first
    assert len(fake.requests) == 1
    assert refused.value.status == 409
    assert rows(tmp_path) == [("r1", "completed")]
    await completions.close()


async def test_the_row_exists_before_model_io_and_concurrent_repeats_read_running(
    tmp_path: Path,
) -> None:
    release = asyncio.Event()
    seen: list[list[tuple[str, str]]] = []

    async def upstream(_request: httpx.Request) -> httpx.Response:
        seen.append(rows(tmp_path))
        await release.wait()
        return httpx.Response(200, json=chat_body("done"))

    completions = store(tmp_path, httpx.MockTransport(upstream))
    first = asyncio.create_task(completions.complete(request()))
    while not seen:
        await asyncio.sleep(0)
    repeat = await completions.complete(request())
    release.set()

    assert seen == [[("r1", "running")]]
    assert (repeat.state, repeat.usage) == ("running", None)
    assert (await first).state == "completed"
    await completions.close()


async def test_a_row_left_running_by_a_restart_is_billed_and_never_calls_again(
    tmp_path: Path,
) -> None:
    started = asyncio.Event()
    calls: list[int] = []

    async def upstream(_request: httpx.Request) -> httpx.Response:
        calls.append(1)
        started.set()
        await asyncio.Event().wait()
        raise AssertionError

    dying = store(tmp_path, httpx.MockTransport(upstream))
    task = asyncio.create_task(dying.complete(request()))
    await started.wait()
    # The process dies here: nothing runs in `finally`, as with a killed process.
    restarted = store(tmp_path, httpx.MockTransport(upstream))
    restarted.recover()
    await asyncio.gather(*relay_module.lookups.values())

    for _ in range(2):  # a retry and the reconciling read agree
        settled = await restarted.complete(request())
        # No record to look up: what it sent is billed as an estimate, with no answer.
        assert (settled.state, settled.text) == ("completed", "")
        assert settled.usage is not None and settled.usage.estimated
        assert settled.usage.input_tokens > 0 and settled.usage.output_tokens == 0
    assert restarted.lookup("r1") == settled
    assert calls == [1]
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await restarted.close()


async def test_old_rows_are_pruned(tmp_path: Path) -> None:
    now = [1000.0]
    fake = FakeModelServer()
    fake.script([say("a")])
    completions = store(tmp_path, httpx.ASGITransport(app=fake), clock=lambda: now[0])
    await completions.complete(request())

    now[0] += 6 * 24 * 3600
    completions.recover()
    assert completions.lookup("r1") is not None
    now[0] += 2 * 24 * 3600
    completions.recover()
    assert completions.lookup("r1") is None
    await completions.close()


async def test_a_failed_call_is_lost_for_good_and_leaks_neither_key_nor_account(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    calls: list[int] = []

    def upstream(item: httpx.Request) -> httpx.Response:
        calls.append(1)
        assert KEY in item.headers["authorization"]  # the key reaches the provider only
        return upstream_error()

    completions = store(tmp_path, httpx.MockTransport(upstream))
    with pytest.raises(CompleteRefused) as refused:
        await completions.complete(request())
    retry = await completions.complete(request())

    assert refused.value.status == 502
    assert (retry.state, retry.usage) == ("lost", None)
    assert calls == [1]
    seen = repr(refused.value.detail) + str(refused.value) + caplog.text + repr(retry)
    seen += (tmp_path / "completions.sqlite3").read_bytes().decode("latin-1")
    assert KEY not in seen and ACCOUNT not in seen
    await completions.close()


async def test_an_answer_without_usage_is_billed_by_its_estimate(tmp_path: Path) -> None:
    def upstream(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={k: v for k, v in chat_body("t").items() if k != "usage"})

    completions = store(tmp_path, httpx.MockTransport(upstream))
    answer = await completions.complete(request())
    assert (answer.state, answer.text) == ("completed", "t")
    assert answer.usage is not None and answer.usage.estimated
    await completions.close()


@pytest.mark.parametrize("failed", [False, True])
async def test_a_cut_answer_is_billed_by_the_gateway_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failed: bool
) -> None:
    def upstream(_request: httpx.Request) -> httpx.Response:
        cut = b'data: {"id":"gen-1","choices":[{"delta":{"content":"par"}}]}\n\n'
        if failed:
            cut += b'data: {"error":{"message":"overloaded"}}\n\n'
        headers = {"content-type": "text/event-stream", "x-generation-id": "gen-1"}
        return httpx.Response(200, content=cut, headers=headers)

    record = {"data": {"id": "gen-1", "tokens_prompt": 9, "native_tokens_prompt": 9}}
    record["data"] |= {"native_tokens_completion": 4, "total_cost": 0.0021}
    found = httpx.MockTransport(lambda _request: httpx.Response(200, json=record))
    monkeypatch.setattr(relay_module, "upstream_transport", lambda: found)
    monkeypatch.setattr(relay_module, "LOOKUP_DELAYS_S", (0,))
    registry = ProviderRegistry({"fake": replace(provider(), usage_lookup="generation")}, None)
    completions = Completions(
        tmp_path,
        registry,
        httpx.AsyncClient(transport=httpx.MockTransport(upstream)),
        provider_auth(registry, {"FAKE_KEY": KEY}),
        ALL,
        lambda: 1000.0,
    )
    answer = await completions.complete(request())
    # A stream that failed is billed without its half answer.
    assert (answer.state, answer.text) == ("completed", "" if failed else "par")
    assert answer.usage is not None and not answer.usage.estimated
    assert (answer.usage.output_tokens, answer.usage.cost_usd) == (4, "0.0021")
    await completions.close()


@pytest.mark.parametrize("failure", ["failed_stream", "unreadable_answer"])
async def test_a_call_that_fails_after_a_measured_reply_is_billed_with_no_answer(
    tmp_path: Path, failure: str
) -> None:
    usage = {"input_tokens": 7, "output_tokens": 3}

    def upstream(_request: httpx.Request) -> httpx.Response:
        if failure == "unreadable_answer":  # the reader raises on an answer it cannot read
            return httpx.Response(
                200, json={"id": "r", "object": "response", "output": 5, "usage": usage}
            )
        failed = {"type": "response.failed", "response": {"id": "r", "usage": usage}}
        stream = b"data: " + json.dumps(failed).encode() + b"\n\n"
        return httpx.Response(200, content=stream, headers={"content-type": "text/event-stream"})

    completions = store(tmp_path, httpx.MockTransport(upstream), style="responses")
    answer = await completions.complete(request())
    assert (answer.state, answer.text) == ("completed", ""), "billed, never lost"
    assert answer.usage is not None and not answer.usage.estimated, answer.usage
    assert (answer.usage.input_tokens, answer.usage.output_tokens) == (7, 3)
    await completions.close()


async def test_a_cut_post_leaves_the_call_to_finish_and_be_read_by_id(tmp_path: Path) -> None:
    started, release = asyncio.Event(), asyncio.Event()

    async def upstream(_request: httpx.Request) -> httpx.Response:
        started.set()
        await release.wait()
        return httpx.Response(200, json=chat_body("done"))

    completions = store(tmp_path, httpx.MockTransport(upstream))
    task = asyncio.create_task(completions.complete(request()))
    await started.wait()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert rows(tmp_path) == [("r1", "running")]
    release.set()
    await asyncio.gather(*completions.running)
    answer = completions.lookup("r1")
    assert answer is not None and (answer.state, answer.text) == ("completed", "done")
    await completions.close()


def chat_body(content: str, finish: str = "stop", **message: object) -> dict[str, object]:
    return {
        "id": "gen-1",
        "choices": [
            {
                "message": {"role": "assistant", "content": content, **message},
                "finish_reason": finish,
            }
        ],
        "usage": {"prompt_tokens": 5, "completion_tokens": 2},
    }


@pytest.mark.parametrize(
    ("style", "body", "expected"),
    [
        ("chat_completions", chat_body("hi"), ("hi", False)),
        ("chat_completions", chat_body("", "content_filter"), ("", True)),
        ("chat_completions", chat_body("", refusal="no"), ("", True)),
        (
            "responses",
            {"output": [{"content": [{"type": "output_text", "text": "hi"}]}]},
            ("hi", False),
        ),
        (
            "responses",
            {"output": [{"content": [{"type": "refusal", "refusal": "no"}]}]},
            ("", True),
        ),
        (
            "responses",
            {"output": [], "incomplete_details": {"reason": "content_filter"}},
            ("", True),
        ),
        (
            "messages",
            {"content": [{"type": "text", "text": "hi"}], "stop_reason": "end_turn"},
            ("hi", False),
        ),
        ("messages", {"content": [], "stop_reason": "refusal"}, ("", True)),
    ],
)
def test_answers_and_refusals_are_read_per_style(
    style: str, body: dict[str, object], expected: tuple[str, bool]
) -> None:
    assert read_answer(style, body) == expected


async def test_requests_the_harness_cannot_serve_are_refused_before_a_row_exists(
    tmp_path: Path,
) -> None:
    fake = FakeModelServer()
    completions = store(
        tmp_path, httpx.ASGITransport(app=fake), capabilities=frozenset({"complete", "providers"})
    )
    for refused in (
        request(effort="high"),  # needs `effort`
        request(model="other/m"),  # no such provider
    ):
        with pytest.raises(CompleteRefused) as error:
            await completions.complete(refused)
        assert error.value.status == 422
    plain = store(tmp_path, httpx.ASGITransport(app=fake), "messages", capabilities=ALL)
    for refused in (request(effort="low", max_tokens=1000),):
        with pytest.raises(CompleteRefused) as error:
            await plain.complete(refused)
        assert error.value.status == 422
    assert rows(tmp_path) == [] and fake.requests == []
    await completions.close()
    await plain.close()


@asynccontextmanager
async def serve(
    home: Path,
    monkeypatch: pytest.MonkeyPatch,
    fake: FakeModelServer | None,
    token: str = "t",
    *,
    provider: str = "fake",
    loop: str = "pi",
) -> AsyncIterator[httpx.AsyncClient]:
    from .conftest import FakeModelAdapter

    if fake is not None:
        file = home.parent / "providers.toml"
        file.write_text(
            f'[[provider]]\nid = "{provider}"\napi = "chat_completions"\n'
            'base_url = "http://upstream.test/v1"\nkey_env = "FAKE_KEY"\n'
        )
        monkeypatch.setenv("HARNESS_PROVIDERS_FILE", str(file))
        monkeypatch.setenv("FAKE_KEY", KEY)
        # Only the pi loop serves a provider other than Azure.
        monkeypatch.setenv("HARNESS_LOOP", loop)
    upstream = None if fake is None else httpx.AsyncClient(transport=httpx.ASGITransport(app=fake))
    app = create_app(home=home, token=token, adapter=FakeModelAdapter(), complete_client=upstream)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"Authorization": f"Bearer {token}"},
        ) as client,
    ):
        yield client


BODY = {"request_id": "r1", "model": "fake/m", "prompt": "Title this.", "max_tokens": 100}


async def test_routes_need_the_token_and_serve_post_get_and_invocations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeModelServer()
    fake.script([say("A title")])
    async with serve(tmp_path / "home", monkeypatch, fake) as client:
        assert (await client.get("/v0/healthz")).json()["capabilities"].count("complete") == 1
        assert (
            await client.post("/v0/complete", json=BODY, headers={"Authorization": "x"})
        ).status_code == 401
        assert (await client.get("/v0/complete/r1")).status_code == 404
        done = await client.post("/v0/complete", json=BODY)
        envelope = {"c3": {"method": "POST", "path": "/v0/complete", "query": {}, "body": BODY}}
        via_invocations = await client.post("/invocations", json=envelope)
        state = await client.get("/v0/complete/r1")
        via_get = await client.post(
            "/invocations",
            json={"c3": {"method": "GET", "path": "/v0/complete/r1", "query": {}, "body": None}},
        )
        conflict = await client.post("/v0/complete", json={**BODY, "prompt": "Other."})

    parsed = CompleteResponse.model_validate(done.json())
    assert (done.status_code, parsed.state, parsed.text) == (200, "completed", "A title")
    assert via_invocations.json() == state.json() == via_get.json() == done.json()
    assert (conflict.status_code, conflict.json()["detail"]) == (409, "request_id_conflict")
    assert len(fake.requests) == 1
    assert KEY not in done.text + state.text


async def test_complete_is_listed_only_with_a_provider_and_effort_needs_its_own_capability(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with serve(tmp_path / "none", monkeypatch, None) as client:
        assert "complete" not in (await client.get("/v0/healthz")).json()["capabilities"]
        refused = await client.post("/v0/complete", json=BODY)
        assert (refused.status_code, refused.json()["detail"]) == (422, "unsupported_capability")
    fake = FakeModelServer()
    fake.script([say("A title")])
    azure = {**BODY, "model": "azure/m", "effort": "low"}
    async with serve(tmp_path / "one", monkeypatch, fake, provider="azure", loop="codex") as client:
        refused = await client.post("/v0/complete", json=azure)
        assert (refused.status_code, refused.json()["detail"]) == (422, "unsupported_capability")
    assert fake.requests == [], "effort is not a capability of the codex loop"
    async with serve(tmp_path / "two", monkeypatch, fake) as client:
        accepted = await client.post("/v0/complete", json={**BODY, "effort": "low"})
    assert accepted.status_code == 200, "the pi loop offers effort"
