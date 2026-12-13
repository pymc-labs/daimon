"""The embeddings provider's client (`daimon.core.history_meaning`), faked at the HTTP
boundary: no request leaves the test."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest
from daimon.core.history_meaning import (
    DIMENSIONS,
    MAX_CHARS,
    MODEL,
    URL,
    Embedder,
    EmbeddingsBusy,
    EmbeddingsFailed,
)


def _vectors(count: int, *, reverse: bool = False) -> httpx.Response:
    rows = [{"index": i, "embedding": [float(i + 1), 0.0] + [0.0] * 1022} for i in range(count)]
    return httpx.Response(200, json={"data": rows[::-1] if reverse else rows})


def _embedder(*replies: httpx.Response | Exception) -> tuple[Embedder, list[Any], list[float]]:
    sent: list[Any] = []
    slept: list[float] = []
    queue = list(replies)

    def handle(request: httpx.Request) -> httpx.Response:
        sent.append(
            (str(request.url), request.headers["Authorization"], json.loads(request.content))
        )
        reply = queue.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply

    async def sleep(seconds: float) -> None:
        slept.append(seconds)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    return Embedder("key", client=client, backoff=0.25, max_wait=1.0, sleep=sleep), sent, slept


async def test_one_request_per_batch_with_each_vector_cut_scaled_and_in_order() -> None:
    embedder, sent, _ = _embedder(_vectors(2, reverse=True))
    vectors = await embedder.many(["first", "x" * (MAX_CHARS + 5)])
    assert [v[0] for v in vectors] == [1.0, 1.0] and {len(v) for v in vectors} == {DIMENSIONS}
    ((url, auth, body),) = sent
    assert (url, auth, body["model"]) == (URL, "Bearer key", MODEL)
    assert body["input"] == ["first", "x" * MAX_CHARS]
    assert await embedder.many([]) == [] and len(sent) == 1, "nothing to send, nothing sent"


async def test_limits_and_provider_errors_are_waited_out_then_given_up() -> None:
    """The provider's own wait when it names one, else a doubling wait under a ceiling;
    past the tries, busy. A refusal or an answer without vectors fails at once."""
    limited = httpx.Response(429, headers={"Retry-After": "0.1"})
    embedder, sent, slept = _embedder(
        limited, httpx.Response(503), httpx.ConnectError("down"), _vectors(1)
    )
    assert len(await embedder.many(["a"])) == 1
    assert (len(sent), slept) == (4, [0.1, 0.5, 1.0])
    embedder, sent, slept = _embedder(*([httpx.Response(500)] * 4))
    with pytest.raises(EmbeddingsBusy):
        await embedder.many(["a"])
    assert (len(sent), slept) == (4, [0.25, 0.5, 1.0])
    for reply in (
        httpx.Response(401),
        httpx.Response(200, json={"no": "data"}),
        httpx.Response(200, json={"data": [{"index": 0, "embedding": [1.0] * 10}]}),
        _vectors(2),
    ):
        embedder, sent, _ = _embedder(reply)
        with pytest.raises(EmbeddingsFailed):
            await embedder.many(["a"])
        assert len(sent) == 1


@pytest.mark.parametrize(
    "indices",
    [
        [0, 0], [0, 2], [1, 2], [-1, 0], [0, 1, 2], [0], [0, "1"], [0, 1.0], [0, True], [0, None],
        # A complete valid set and one malformed extra row, which must not replace a vector.
        [0, 1, True], [0, 1, 1.0], [0, 1, "1"], [0, 1, 1], [0, 1, -1], [0, 1, 2],
    ],
    ids=[
        "twice", "gap", "from-one", "negative", "extra", "short", "text", "float", "bool", "null",
        "extra-bool", "extra-float", "extra-digit", "extra-duplicate", "extra-negative", "extra-n",
    ],
)  # fmt: skip
async def test_an_answer_that_does_not_name_each_text_once_is_a_failure(indices: list[Any]) -> None:
    """Exactly the integers 0..n-1, once each: otherwise a vector could land on the wrong
    text, so none is used."""
    rows = [{"index": i, "embedding": [1.0] + [0.0] * 1023} for i in indices]
    embedder, sent, _ = _embedder(httpx.Response(200, json={"data": rows}))
    with pytest.raises(EmbeddingsFailed):
        await embedder.many(["a", "b"])
    assert len(sent) == 1


async def test_a_search_s_words_are_sent_as_written_once_and_a_failure_means_words_only() -> None:
    embedder, sent, slept = _embedder(_vectors(1), httpx.Response(429))
    assert await embedder.query("Where's the launch plan?") is not None
    assert sent[0][2]["input"] == ["Where's the launch plan?"]
    assert await embedder.query("again") is None
    assert (len(sent), slept) == (2, []), "one try, no wait"
    assert await embedder.query("   ") is None and len(sent) == 2
