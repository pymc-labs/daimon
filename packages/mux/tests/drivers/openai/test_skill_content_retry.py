"""Post-publish version-metadata and content reads tolerate the provider's
brief read-after-write 404 — confirmed live against the QA OpenAI key: both
endpoints 404 immediately after publish, then succeed within seconds. An upload
answered "busy" is sent again on the same backoff."""

import io
import zipfile

import httpx
import pytest
from mux.contracts.errors import ProviderError
from mux.contracts.ids import Scope, SkillRef
from mux.contracts.resources import SkillUpload, SkillUploadFile
from mux.drivers.openai._common import Context
from mux.drivers.openai.skill_bindings import resolve_pins
from mux.drivers.openai.skills import OpenAISkills, bundle_digest
from mux.drivers.openai.transport import SDKTransport
from mux.testing.isolated_sdk import build_async_openai

SCOPE = Scope(
    tenant_id="tenant", account_id="account", principal_id="human", authorization_id="grant"
)
BUNDLE = SkillUpload(files=(SkillUploadFile(path="SKILL.md", content=b"retained"),))


def packed() -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for file in BUNDLE.files:
            archive.writestr("wrapper/" + file.path, file.content)
    return output.getvalue()


async def test_two_transient_404s_on_content_are_retried_and_succeed(monkeypatch):
    """Matches the live probe shape against the QA OpenAI key: 404, 404, 200."""
    monkeypatch.setattr("mux.drivers.openai.skills.asyncio.sleep", _no_sleep)
    content_calls = 0

    def handle(request):
        nonlocal content_calls
        if request.url.path.endswith("/content"):
            content_calls += 1
            if content_calls <= 2:
                return httpx.Response(404, json={"error": {"message": "not found"}})
            return httpx.Response(200, content=packed())
        return httpx.Response(200, json={"skill_id": "native", "version": "7"})

    async with build_async_openai(transport=httpx.MockTransport(handle)) as sdk:
        context = Context(
            SDKTransport(sdk),
            "project",
            "openai.persistent_workspace",
            lambda actual, *_: actual == SCOPE,
        )
        pins = (SkillRef(id="native", version="7", digest=bundle_digest(BUNDLE)),)
        assert await resolve_pins(pins, SCOPE, context) == pins
    assert content_calls == 3


async def test_two_transient_404s_on_version_metadata_are_retried_and_succeed(monkeypatch):
    """The version-metadata GET 404s on the same post-publish window as content —
    reproduced live against the QA OpenAI key independently of the content path."""
    monkeypatch.setattr("mux.drivers.openai.skills.asyncio.sleep", _no_sleep)
    metadata_calls = 0

    def handle(request):
        nonlocal metadata_calls
        if request.url.path.endswith("/content"):
            return httpx.Response(200, content=packed())
        metadata_calls += 1
        if metadata_calls <= 2:
            return httpx.Response(404, json={"error": {"message": "not found"}})
        return httpx.Response(200, json={"skill_id": "native", "version": "7"})

    async with build_async_openai(transport=httpx.MockTransport(handle)) as sdk:
        context = Context(
            SDKTransport(sdk),
            "project",
            "openai.persistent_workspace",
            lambda actual, *_: actual == SCOPE,
        )
        pins = (SkillRef(id="native", version="7", digest=bundle_digest(BUNDLE)),)
        assert await resolve_pins(pins, SCOPE, context) == pins
    assert metadata_calls == 3


async def test_persistent_404_on_content_still_raises(monkeypatch):
    monkeypatch.setattr("mux.drivers.openai.skills.asyncio.sleep", _no_sleep)
    content_calls = 0

    def handle(request):
        nonlocal content_calls
        if request.url.path.endswith("/content"):
            content_calls += 1
            return httpx.Response(404, json={"error": {"message": "not found"}})
        return httpx.Response(200, json={"skill_id": "native", "version": "7"})

    async with build_async_openai(transport=httpx.MockTransport(handle)) as sdk:
        context = Context(
            SDKTransport(sdk),
            "project",
            "openai.persistent_workspace",
            lambda actual, *_: actual == SCOPE,
        )
        pins = (SkillRef(id="native", version="7", digest=bundle_digest(BUNDLE)),)
        with pytest.raises(ProviderError) as excinfo:
            await resolve_pins(pins, SCOPE, context)
    assert excinfo.value.category == "not_found"
    # 5 retries (0.5, 1, 2, 4, 8s) + the final unguarded attempt.
    assert content_calls == 6


async def test_persistent_404_on_version_metadata_still_raises(monkeypatch):
    monkeypatch.setattr("mux.drivers.openai.skills.asyncio.sleep", _no_sleep)
    metadata_calls = 0

    def handle(request):
        nonlocal metadata_calls
        if request.url.path.endswith("/content"):
            return httpx.Response(200, content=packed())
        metadata_calls += 1
        return httpx.Response(404, json={"error": {"message": "not found"}})

    async with build_async_openai(transport=httpx.MockTransport(handle)) as sdk:
        context = Context(
            SDKTransport(sdk),
            "project",
            "openai.persistent_workspace",
            lambda actual, *_: actual == SCOPE,
        )
        pins = (SkillRef(id="native", version="7", digest=bundle_digest(BUNDLE)),)
        with pytest.raises(ProviderError) as excinfo:
            await resolve_pins(pins, SCOPE, context)
    assert excinfo.value.category == "not_found"
    # 5 retries (0.5, 1, 2, 4, 8s) + the final unguarded attempt.
    assert metadata_calls == 6


async def _no_sleep(_delay: float) -> None:
    return None


async def test_create_when_the_new_version_404s_then_returns_once_it_is_readable(monkeypatch):
    """A session attaching a just-uploaded version fails while its read still 404s."""
    from mux.drivers.openai.skills import OpenAISkills

    monkeypatch.setattr("mux.drivers.openai.skills.asyncio.sleep", _no_sleep)
    reads = 0

    def handle(request):
        nonlocal reads
        if request.method == "POST":
            return httpx.Response(
                200,
                json={"id": "sk", "name": "s", "latest_version": "1", "created_at": 1},
            )
        assert request.url.path.endswith("/skills/sk/versions/1"), "reads the new version"
        reads += 1
        if reads <= 2:
            return httpx.Response(404, json={"error": {"message": "not found"}})
        return httpx.Response(200, json={"skill_id": "sk", "version": "1"})

    async with build_async_openai(transport=httpx.MockTransport(handle)) as sdk:
        context = Context(
            SDKTransport(sdk),
            "project",
            "openai.persistent_workspace",
            lambda actual, *_: actual == SCOPE,
        )
        skill = await OpenAISkills(context).create(SCOPE, BUNDLE, key="k")
    assert (skill.id, reads) == ("sk", 3), "create returns only after the version reads 200"


def _refused(status: int, code: str, headers: dict[str, str] | None = None) -> httpx.Response:
    return httpx.Response(status, headers=headers, json={"error": {"message": "no", "code": code}})


ARCHIVE_BUSY = "skill_archive_concurrency_limit_exceeded"


async def _upload(monkeypatch, refusals, *, publish=False):
    """Upload BUNDLE to a provider that answers `refusals` first: (error or None, keys sent, waits)."""
    left, keys, waits = list(refusals), [], []

    async def waited(delay):
        waits.append(delay)

    def handle(request):
        if request.method == "GET":
            return httpx.Response(200, json={"skill_id": "native", "version": "1"})
        keys.append(request.headers["Idempotency-Key"])
        if left:
            return left.pop(0)
        native = {"id": "native", "name": "s", "latest_version": "1", "created_at": 1}
        return httpx.Response(200, json={**native, "skill_id": "native", "version": "1"})

    monkeypatch.setattr("mux.drivers.openai.skills.asyncio.sleep", waited)
    async with build_async_openai(transport=httpx.MockTransport(handle)) as sdk:
        skills = OpenAISkills(
            Context(SDKTransport(sdk), "project", "openai.persistent_workspace", lambda *_: True)
        )
        try:
            if publish:
                await skills.publish_version(SCOPE, "native", BUNDLE, key="copy-1")
            else:
                await skills.create(SCOPE, BUNDLE, key="copy-1")
        except ProviderError as error:
            return error, keys, waits
    return None, keys, waits


@pytest.mark.parametrize("publish", [False, True])
async def test_a_busy_upload_is_sent_again_under_its_own_key(monkeypatch, publish):
    """Seen live: 429 `skill_archive_concurrency_limit_exceeded`, and a later try worked."""
    busy = [_refused(429, ARCHIVE_BUSY) for _ in range(2)]
    error, keys, waits = await _upload(monkeypatch, busy, publish=publish)
    assert error is None and keys == ["copy-1"] * 3, "the same upload, not a new one"
    assert waits == [0.5, 1.0], "a short wait that grows"


async def test_an_upload_that_stays_busy_ends_as_a_busy_provider(monkeypatch):
    error, keys, waits = await _upload(monkeypatch, [_refused(429, ARCHIVE_BUSY)] * 20)
    assert error is not None and (error.category, error.retryable) == ("overloaded", True)
    assert len(keys) == 6 and sum(waits) == 15.5, "a few tries, never an open wait"


@pytest.mark.parametrize(
    ("retry_after", "waits"),
    [("3", [3.0]), ("0", [0.5]), ("60", [])],
    ids=["asked", "none", "long"],
)
async def test_a_busy_upload_waits_as_long_as_asked_or_not_at_all(monkeypatch, retry_after, waits):
    busy = _refused(429, ARCHIVE_BUSY, {"retry-after": retry_after})
    error, _, waited = await _upload(monkeypatch, [busy])
    assert waited == waits and (error is None) == bool(waits)


@pytest.mark.parametrize(
    ("retry_after", "waits"),
    [("8", [8.0]), ("5", [5.0, 5.0, 5.0]), ("1", [1.0, 1.0, 2.0, 4.0, 7.5])],
)
async def test_the_waits_asked_for_never_add_up_past_the_backoff(monkeypatch, retry_after, waits):
    busy = _refused(429, ARCHIVE_BUSY, {"retry-after": retry_after})
    error, _, waited = await _upload(monkeypatch, [busy] * 20)
    assert error is not None and waited == waits and sum(waited) <= 15.5


async def test_an_upload_with_no_wait_left_is_not_sent_again(monkeypatch):
    """The first answer asks for all the time there is; the later ones ask for none."""
    first = _refused(429, ARCHIVE_BUSY, {"retry-after": "15.5"})
    busy = [_refused(429, ARCHIVE_BUSY) for _ in range(20)]
    error, keys, waits = await _upload(monkeypatch, [first, *busy])
    assert error is not None and waits == [15.5] and len(keys) == 2


@pytest.mark.parametrize(
    ("status", "code"),
    [
        (400, "invalid_request"),
        (401, "invalid_api_key"),
        (403, "permission_denied"),
        (422, "invalid_request"),
        (429, "insufficient_quota"),
        (429, "rate_limit_exceeded"),
    ],
)
async def test_an_upload_refused_for_another_reason_is_sent_once(monkeypatch, status, code):
    error, keys, waits = await _upload(monkeypatch, [_refused(status, code)] * 20)
    assert error is not None and keys == ["copy-1"] and waits == []
