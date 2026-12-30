"""End-to-end Sentry scrubbing: real `init_sentry` → SDK pipeline → transport.

These drive the production configuration (before_send, event scrubber,
locals/breadcrumb settings) and assert on the final envelope, not on
`_scrub_event` in isolation.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Iterator

import pytest
import sentry_sdk
import structlog
from daimon.core.observability import capture_exception_with_scope
from daimon.testing.sentry_capture import CapturingTransport, capture_sentry


@pytest.fixture
def capturing_sentry() -> Iterator[CapturingTransport]:
    with capture_sentry() as transport:
        yield transport


def _canary() -> str:
    return "canary-" + uuid.uuid4().hex


@pytest.mark.parametrize(
    "render",
    [
        lambda c: json.dumps({"api_key": c}),
        lambda c: json.dumps({"detail": {"access_token": c, "scope": "repo"}}),
        lambda c: f"HTTP 400 from provider: {json.dumps({'error': 'bad', 'refresh_token': c})}",
        lambda c: repr({"access_token": c}),
        lambda c: repr({"nested": [{"client_secret": c}]}),
        lambda c: f"rejected 'password': '{c}' for user",
        lambda c: f'oauth failed "code": "{c}"',
    ],
    ids=[
        "json",
        "nested-json",
        "json-in-text",
        "dict-repr",
        "nested-repr",
        "quoted-pair",
        "dq-pair",
    ],
)
def test_structured_secret_in_exception_text_never_reaches_the_transport(
    capturing_sentry: CapturingTransport, render: Callable[[str], str]
) -> None:
    canary = _canary()
    try:
        raise RuntimeError(render(canary))
    except RuntimeError as exc:
        capture_exception_with_scope(exc)
    sentry_sdk.flush()

    assert capturing_sentry.payloads, "the event was captured"
    assert canary not in capturing_sentry.rendered()
    assert "RuntimeError" in capturing_sentry.rendered()


def test_secret_in_a_log_message_never_reaches_the_transport(
    capturing_sentry: CapturingTransport,
) -> None:
    canary = _canary()
    sentry_sdk.capture_message(f"callback failed: {json.dumps({'token': canary})} code={canary}")
    sentry_sdk.flush()

    assert capturing_sentry.payloads
    assert canary not in capturing_sentry.rendered()


def test_marked_error_text_never_reaches_the_transport(
    capturing_sentry: CapturingTransport,
) -> None:
    marker = "PRIVATE_MAIL_MARKER_77bd4"
    with structlog.contextvars.bound_contextvars(content_free=True):
        try:
            raise RuntimeError(f"provider quoted {marker}")
        except RuntimeError as exc:
            capture_exception_with_scope(exc)
    sentry_sdk.flush()

    assert capturing_sentry.payloads
    assert marker not in capturing_sentry.rendered()
    assert "RuntimeError" in capturing_sentry.rendered()


def test_marked_report_keeps_valid_envelope_and_drops_request_text(
    capturing_sentry: CapturingTransport,
) -> None:
    marker = "PRIVATE_MAIL_MARKER_82fac"
    with structlog.contextvars.bound_contextvars(content_free=True):
        sentry_sdk.capture_event(
            {
                "level": "error",
                "platform": "python",
                "request": {
                    "data": marker,
                    "query_string": f"search={marker}",
                    "headers": {"x-mail": marker},
                },
                "breadcrumbs": {"values": [{"message": marker}]},
                "extra": {"mail": marker},
                "exception": {
                    "values": [
                        {
                            "type": "RuntimeError",
                            "value": marker,
                            "stacktrace": {"frames": [{"vars": {"mail": marker}}]},
                        }
                    ]
                },
            }
        )
    sentry_sdk.flush()
    assert capturing_sentry.payloads and capturing_sentry.envelopes
    payload = capturing_sentry.payloads[0]
    assert isinstance(payload, dict)
    assert marker not in capturing_sentry.rendered()
    assert len(str(payload["event_id"])) == 32
    assert str(payload["platform"]) == "python"
    assert str(payload["timestamp"]).endswith("Z")
    envelope = capturing_sentry.envelopes[0]
    header = json.loads(envelope.split(b"\n", 1)[0])
    assert header["event_id"] == payload["event_id"]


def test_transaction_events_are_scrubbed_too(capturing_sentry: CapturingTransport) -> None:
    canary = _canary()
    with sentry_sdk.start_transaction(name="oauth-callback", op="http.server") as txn:
        txn.set_data("url", f"https://h/oauth/callback?code={canary}&state={canary}")
        sentry_sdk.get_current_scope().set_context("request_info", {"token": canary})
    sentry_sdk.flush()

    assert capturing_sentry.payloads, "the transaction was captured"
    assert canary not in capturing_sentry.rendered()


@pytest.mark.parametrize(
    "render",
    [
        lambda c: f"boot failed: SLACK_BOT_TOKEN={c}",
        lambda c: f"env GITHUB_TOKEN={c} rejected",
        lambda c: f"my_api_key={c}",
        lambda c: f"DAIMON_DB_PASSWORD={c};",
        lambda c: f"X_CLIENT_SECRET: {c}",
        lambda c: f"password = {c}",
        lambda c: f"header Authorization: Basic {c}",
        lambda c: f"Authorization: token {c}",
        lambda c: f"connect postgresql://daimon:{c}@db:5432/daimon failed",
        lambda c: f"1 validation error: input_value='{c}', input_type=str",
        lambda c: f"signing key={c}",
    ],
    ids=[
        "prefixed-token",
        "github-token",
        "lower-api-key",
        "prefixed-password",
        "colon-secret",
        "spaced-password",
        "basic-auth",
        "token-scheme",
        "url-userinfo",
        "pydantic-input",
        "bare-key",
    ],
)
def test_free_text_secret_shapes_never_reach_the_transport(
    capturing_sentry: CapturingTransport, render: Callable[[str], str]
) -> None:
    canary = _canary()
    try:
        raise RuntimeError(render(canary))
    except RuntimeError as exc:
        capture_exception_with_scope(exc)
    sentry_sdk.flush()

    assert capturing_sentry.payloads
    assert canary not in capturing_sentry.rendered()


@pytest.mark.parametrize(
    "text",
    [
        "max_tokens=4096 input_tokens=12 output_tokens=7",
        "session_id=3f2a author=ada",
        "exit code=1 state=done",
    ],
    ids=["token-counts", "ids-and-author", "code-and-state-in-prose"],
)
def test_ordinary_diagnostics_are_not_redacted(
    capturing_sentry: CapturingTransport, text: str
) -> None:
    try:
        raise RuntimeError(text)
    except RuntimeError as exc:
        capture_exception_with_scope(exc)
    sentry_sdk.flush()

    assert text in capturing_sentry.rendered()


def test_secret_tags_and_user_are_scrubbed(capturing_sentry: CapturingTransport) -> None:
    canary = _canary()
    sentry_sdk.set_tag("slack_bot_token", canary)
    sentry_sdk.set_tag("note", f"token={canary}")
    sentry_sdk.set_user({"id": "u1", "email": f"{canary}@example.invalid"})
    try:
        raise RuntimeError("boom")
    except RuntimeError as exc:
        capture_exception_with_scope(exc)
    sentry_sdk.flush()

    assert capturing_sentry.payloads
    assert canary not in capturing_sentry.rendered()


_ADVERSARIAL: dict[str, Callable[[int], str]] = {
    "unclosed-list-items": lambda n: "[1," * n + "]",
    "openers": lambda n: "{" * n,
    "brackets": lambda n: "[" * n + "]" * n,
    "quoted-key-no-close": lambda n: '"token":\'' * n,
    "quotes": lambda n: "'" * n,
    "pairs": lambda n: "a=" * n,
    "mixed": lambda n: "{'a': [" * n,
    "colon-pairs": lambda n: "a: " * n,
    "urls": lambda n: "http://x" * n,
    "urls-then-query": lambda n: "http://x" * n + "?a=1",
    "url-query": lambda n: ("http://h/" + "p" * 60 + "?") * n,
    "quoted-keys": lambda n: "'k': " * n,
    "secret-pairs": lambda n: "password=" * n,
    "secret-lists": lambda n: "password=[" * n,
    "secret-dicts": lambda n: "password={" * n,
    "secret-colons": lambda n: "token=a:" * n,
    "secret-flags": lambda n: "-token=x" * n,
    "jwt-dashes": lambda n: "eyJ-" * n,
    "sk-dashes": lambda n: "sk--" * n,
    "xox-dashes": lambda n: "xoxb-" * n,
    "fernet-runs": lambda n: "gAAAAA" * n,
    "capability-paths": lambda n: "/uploads/" * n,
    "path-segments": lambda n: "/aB3" * n,
    "long-segment": lambda n: "/" + "aB3" * n + "x",
    "opaque-run": lambda n: "aB3" * n,
    "long-run-one-escape": lambda n: "a" * n + "%41",
    "encoded-runs": lambda n: "%2Fuploads%2Fab" * n,
    "encoded-words": lambda n: "x%20" * n,
}


@pytest.mark.parametrize("name", sorted(_ADVERSARIAL))
def test_redaction_is_linear_on_adversarial_text(name: str) -> None:
    from daimon.core.observability import _redact_secret_text  # pyright: ignore[reportPrivateUsage]

    def cpu_ratio(text: str, reference: str, limit: float) -> float:
        # A change in CPU speed between samples can inflate one comparison.
        best = float("inf")
        for _ in range(3):
            reference_time = _best_of_three(lambda: _redact_secret_text(reference))
            text_time = _best_of_three(lambda: _redact_secret_text(text))
            best = min(best, text_time / reference_time)
            if best < limit:
                break
        return best

    make_text = _ADVERSARIAL[name]
    fixed_width = len(make_text(0))
    repeat_width = len(make_text(1)) - fixed_width
    repeats = (64 * 1024 - fixed_width) // (4 * repeat_width)
    # Python 3.12's JSON parser gives up on deep nesting somewhere past 16 KiB, at a fixed cost,
    # so compare two sizes above that.
    text_32k = make_text(2 * repeats)
    text_64k = make_text(4 * repeats)

    growth_limit = 3.5
    growth = cpu_ratio(text_64k, text_32k, growth_limit)
    assert growth < growth_limit, f"{name}: 64 KiB took {growth:.2f}x the 32 KiB CPU time"

    diagnostic = "ok=1 status: fine "
    harmless = (diagnostic * (len(text_64k) // len(diagnostic) + 1))[: len(text_64k)]
    cost_limit = 4
    cost = cpu_ratio(text_64k, harmless, cost_limit)
    assert cost < cost_limit, f"{name}: 64 KiB took {cost:.2f}x harmless CPU time"


def test_text_over_the_size_cap_is_truncated_and_still_redacted() -> None:
    from daimon.core.observability import _redact_secret_text  # pyright: ignore[reportPrivateUsage]

    canary = _canary()
    out = _redact_secret_text(f"token={canary} " + "x" * 200_000)

    assert canary not in out
    assert len(out) < 70_000


def test_a_scrubber_failure_sends_a_stripped_event_not_the_original(
    monkeypatch: pytest.MonkeyPatch, capturing_sentry: CapturingTransport
) -> None:
    import daimon.core.observability as observability

    def _explode(*args: object, **kwargs: object) -> object:
        raise RecursionError("too deep")

    monkeypatch.setattr(observability, "_drop_frame_vars", _explode)
    canary = _canary()
    try:
        raise RuntimeError(f"token={canary}")
    except RuntimeError as exc:
        capture_exception_with_scope(exc)
    sentry_sdk.flush()

    rendered = capturing_sentry.rendered()
    assert "redaction failed" in rendered
    assert canary not in rendered
    assert "RuntimeError" in rendered


def _plain(canary: str) -> str:
    """GitHub tokens are alphanumeric: drop the canary's hyphen for those shapes."""
    return canary.replace("-", "")


def _hard_canary() -> str:
    """A canary holding the characters that end a naive value match."""
    return "hard-" + uuid.uuid4().hex[:8]


@pytest.mark.parametrize(
    "render",
    [
        lambda c: f'API_TOKEN="hello {c}"',
        lambda c: f"API_TOKEN='hello {c}'",
        lambda c: f'API_TOKEN="ab\\"{c}"',
        lambda c: f"API_TOKEN=ab:{c}",
        lambda c: f"API_TOKEN=ab;{c}",
        lambda c: f"API_TOKEN=ab,{c}",
        lambda c: f"API_TOKEN=ab={c}",
        lambda c: f"API_TOKEN=ab&{c}",
        lambda c: f"API_TOKEN=ab){c}",
        lambda c: f"API_TOKEN=ab'{c}",
        lambda c: f"API_TOKEN=;{c}",
        lambda c: f"run failed: --password={c}",
        lambda c: f"--api-key={c} rejected",
        lambda c: f"-token={c}",
        lambda c: f"cli --password {c} exited 1",
        lambda c: (
            f"Command '['git', 'push', '--password', '{c}']' returned non-zero exit status 1."
        ),
        lambda c: f'body: {{\\"token\\": \\"{c}\\"}}',
        lambda c: f"slack said xoxb-1234567890-{c}",
        lambda c: f"github ghp_{_plain(c)}abcdefghijklmnop",
        lambda c: f"pat github_pat_11AAAA_{_plain(c)}xyzxyzxyzxyz",
        lambda c: f"key sk-ant-api03-{c}abcdefghijkl",
        lambda c: f"key sk-proj-{c}abcdefghijklmnop",
        lambda c: f"DAIMON_CRYPTO__KEYS={c}",
        lambda c: (
            "{'token': "
            + "1" * 3
            + f", 'oauth': {{'client_secret': {{'v': '{c}'}}}}, 'n': "
            + "[1," * 40
            + ""
        ),
    ],
    ids=[
        "dq-space",
        "sq-space",
        "dq-escaped",
        "colon",
        "semicolon",
        "comma",
        "equals",
        "ampersand",
        "paren",
        "apostrophe",
        "empty-then",
        "flag-eq",
        "flag-eq-dash",
        "single-dash",
        "flag-space",
        "called-process",
        "escaped-json",
        "slack-token",
        "github-token",
        "github-pat",
        "anthropic-key",
        "openai-key",
        "keys-suffix",
        "unparseable-nested",
    ],
)
def test_hard_value_shapes_never_reach_the_transport(
    capturing_sentry: CapturingTransport, render: Callable[[str], str]
) -> None:
    canary = _hard_canary()
    try:
        raise RuntimeError(render(canary))
    except RuntimeError as exc:
        capture_exception_with_scope(exc)
    sentry_sdk.flush()

    assert capturing_sentry.payloads
    assert canary not in capturing_sentry.rendered()
    assert _plain(canary) not in capturing_sentry.rendered()


def test_span_tags_and_plain_headers_are_scrubbed() -> None:
    from daimon.core.observability import _scrub_event  # pyright: ignore[reportPrivateUsage]

    canary = _canary()
    event: dict[str, object] = {
        "type": "transaction",
        "spans": [{"op": "http", "tags": {"api_token": canary, "note": f"token={canary}"}}],
        "request": {"headers": {"Referer-Note": f"see token={canary}"}},
        "tags": {"count": 3},
    }

    scrubbed = _scrub_event(event, {})  # pyright: ignore[reportArgumentType]

    assert canary not in repr(scrubbed)
    assert scrubbed is not None and "[redaction failed]" not in repr(scrubbed)


def test_percent_encoded_capability_urls_in_headers_and_spans_are_scrubbed() -> None:
    """Encoding is not protection: `/%75ploads/<token>` is the upload route."""
    from urllib.parse import quote

    from daimon.core.observability import _scrub_event  # pyright: ignore[reportPrivateUsage]

    canary = "Ab3" + _canary().replace("-", "") + "Xy9"
    once = quote(f"https://h/uploads/{canary}", safe="")
    partly = f"https://h/%75ploads/%{ord(canary[0]):02X}{canary[1:]}"
    twice = quote(quote(f"/slack/file/eyJ0.{canary}", safe=""), safe="")
    event: dict[str, object] = {
        "type": "transaction",
        "request": {
            "url": "https://h/ok",
            "headers": {"Referer": partly, "X-Original-Url": once},
        },
        "spans": [{"op": "http.client", "description": f"GET {twice}", "data": {"url": partly}}],
        "exception": {"values": [{"type": "E", "value": f"from {once} and {twice}"}]},
    }

    scrubbed = repr(_scrub_event(event, {}))  # pyright: ignore[reportArgumentType]

    assert canary not in scrubbed
    assert canary[1:] not in scrubbed
    assert "[redaction failed]" not in scrubbed


def _best_of_three(fn: Callable[[], object]) -> float:
    """Measure capturing-thread work, excluding other lanes' scheduling delays."""
    import time

    best = float("inf")
    for _ in range(3):
        started = time.thread_time()
        fn()
        best = min(best, time.thread_time() - started)
    return best


def test_whole_event_scrub_stays_within_the_event_text_budget() -> None:
    """Past ~256 KB of text per event the rest is replaced, not scanned."""
    from daimon.core.observability import _scrub_event  # pyright: ignore[reportPrivateUsage]

    canary = _canary()
    big = "x" * (60 * 1024)
    event: dict[str, object] = {
        "exception": {
            "values": [{"type": "RuntimeError", "value": big} for _ in range(6)]
            + [{"type": "RuntimeError", "value": f"token={canary}"}]
        },
    }

    scrubbed = _scrub_event(event, {})  # pyright: ignore[reportArgumentType]

    rendered = repr(scrubbed)
    assert canary not in rendered
    assert "[redacted: event budget]" in rendered


def test_adversarial_event_is_not_much_slower_than_a_harmless_one() -> None:
    from daimon.core.observability import _scrub_event  # pyright: ignore[reportPrivateUsage]

    def _event(values: list[str]) -> dict[str, object]:
        return {"exception": {"values": [{"type": "E", "value": v} for v in values]}}

    adversarial = [
        _ADVERSARIAL["brackets"](32000),
        _ADVERSARIAL["capability-paths"](7200),
        _ADVERSARIAL["colon-pairs"](21000),
        _ADVERSARIAL["encoded-runs"](4300),
    ]
    harmless = ["ok=1 status: fine " * (len(v) // 18) for v in adversarial]

    base = _best_of_three(lambda: _scrub_event(_event(list(harmless)), {}))  # pyright: ignore[reportArgumentType]
    hostile = _best_of_three(lambda: _scrub_event(_event(list(adversarial)), {}))  # pyright: ignore[reportArgumentType]

    assert hostile <= 5 * base + 0.05, f"{base:.3f}s vs {hostile:.3f}s"


@pytest.mark.parametrize(
    "render",
    [
        lambda c: f'password=a:token="b {c}"',
        lambda c: f"Authorization: Token ab;{c}",
        lambda c: f"socket token xapp-1-{c}ABCDEFGH",
        lambda c: f"jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIx{_plain(c)}.c2lnbmF0dXJlLXZhbHVl",
        lambda c: f"body a=1%26client_secret%3D{c}%26b=2",
        lambda c: f"POST https://discord.com/api/webhooks/123456789/{c} returned 404",
    ],
    ids=["overlap", "auth-token-scheme", "xapp", "jwt", "form-encoded", "discord-webhook"],
)
def test_more_secret_shapes_never_reach_the_transport(
    capturing_sentry: CapturingTransport, render: Callable[[str], str]
) -> None:
    canary = _hard_canary()
    try:
        raise RuntimeError(render(canary))
    except RuntimeError as exc:
        capture_exception_with_scope(exc)
    sentry_sdk.flush()

    assert capturing_sentry.payloads
    assert canary not in capturing_sentry.rendered()
    assert _plain(canary) not in capturing_sentry.rendered()


@pytest.mark.parametrize(
    "render",
    [
        lambda c: f"GET https://h/cb?msg=a%20b&uid={c} failed x%3Dy",
        lambda c: f"GET https://h/oauth?error=bad%20scope&code={c}%26",
        lambda c: f"body password=ab%20{c}%26next=1",
        lambda c: f"body a=1%2526client_secret%253D{c}",
    ],
    ids=[
        "encoded-space-then-param",
        "oauth-encoded-space",
        "password-encoded-space",
        "double-encoded",
    ],
)
def test_percent_encoded_text_never_leaks_later_params(
    capturing_sentry: CapturingTransport, render: Callable[[str], str]
) -> None:
    canary = _hard_canary()
    try:
        raise RuntimeError(render(canary))
    except RuntimeError as exc:
        capture_exception_with_scope(exc)
    sentry_sdk.flush()

    assert capturing_sentry.payloads
    assert canary not in capturing_sentry.rendered()


@pytest.mark.parametrize(
    ("text", "kept"),
    [
        ("GET https://h/uploads/{token} -> https://h/uploads/" + "Zx9" * 10, "/uploads/"),
        ("see https://h/slack/file/eyJ0ZWFtIjoiVDEifQ.c2lnbmF0dXJlLXZhbHVl ok", "/slack/file/"),
        ("open /r/quarterly-review/2026/f47ac10b-58cc-4372-a567-0e02b2c3d479", "f47ac10b-58cc"),
        ("model openrouter/deepseek/deepseek-v3.1-terminus failed", "deepseek-v3.1-terminus"),
    ],
    ids=["upload-path", "signed-file-token", "uuid-and-slug-kept", "dotted-model-id-kept"],
)
def test_path_capability_tokens_are_redacted_in_text(text: str, kept: str) -> None:
    from daimon.core.observability import _redact_secret_text  # pyright: ignore[reportPrivateUsage]

    out = _redact_secret_text(text)

    assert kept in out
    assert "Zx9Zx9" not in out
    assert "c2lnbmF0dXJl" not in out


def test_outbound_http_span_query_and_fragment_never_reach_the_transport(
    capturing_sentry: CapturingTransport,
) -> None:
    """The real httpx integration splits the URL into http.query / http.fragment."""
    import httpx

    opaque = [_canary() for _ in range(4)]

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"ok": True})

    with (
        sentry_sdk.start_transaction(name="probe", op="task"),
        httpx.Client(transport=httpx.MockTransport(_handler)) as client,
    ):
        response = client.get(
            f"https://connector.example/mcp?code={opaque[0]}&state={opaque[1]}"
            f"&v={opaque[2]}#{opaque[3]}"
        )
    sentry_sdk.flush()

    assert response.status_code == 200
    rendered = capturing_sentry.rendered()
    assert "connector.example" in rendered, "the outbound span was captured"
    for value in opaque:
        assert value not in rendered


def test_bundle_passphrase_header_when_scrubbed_then_redacted() -> None:
    from daimon.core.observability import _scrub_request  # pyright: ignore[reportPrivateUsage]

    request: dict[str, object] = {"headers": {"X-Bundle-Passphrase": "correct horse"}}
    _scrub_request(request)
    assert request["headers"] == {"X-Bundle-Passphrase": "[redacted]"}, request
