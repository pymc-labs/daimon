"""The stored-run delete call has the same provider error boundary as other calls."""

import httpx
import pytest
from google import genai
from google.genai.types import HttpOptions, HttpRetryOptions
from mux.drivers.gemini.transport import SDKTransport
from mux.errors import ProviderError
from mux.testing.drivers.gemini.fake import FakeTransport


async def test_a_stored_run_can_be_deleted_by_id() -> None:
    transport = FakeTransport()
    for invalid in ("", ".", ".."):
        with pytest.raises(ValueError, match="stored run id"):
            await transport.delete_interaction(invalid)
    assert transport.deleted_interactions == []
    transport.saved["run-one"] = {"id": "run-one"}
    await transport.delete_interaction("run-one")
    with pytest.raises(ProviderError) as gone:
        await transport.get("run-one")
    assert gone.value.category == "not_found"


async def test_sdk_deletes_only_the_named_stored_run() -> None:
    sent: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(200)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        client = genai.Client(
            api_key="offline-fixture",
            http_options=HttpOptions(
                api_version="v1",
                httpx_async_client=http,
                retry_options=HttpRetryOptions(attempts=1),
            ),
        )
        for invalid in ("", ".", ".."):
            with pytest.raises(ValueError, match="stored run id"):
                await SDKTransport(client).delete_interaction(invalid)
        await SDKTransport(client).delete_interaction("run-one")
        await client.aio.aclose()
    assert len(sent) == 1
    assert sent[0].method == "DELETE"
    assert sent[0].url.path == "/v1/interactions/run-one"
    assert sent[0].headers["Api-Revision"] == "2026-05-20"
