"""Compare a recorded HTTP exchange without normalizing its wire values."""

from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import httpx


def compare_wire(
    request: httpx.Request,
    expected: Mapping[str, object],
    *,
    response: httpx.Response | None = None,
) -> None:
    """Check literal method, URL, ordered headers, body and optional answer."""
    assert request.method == expected["method"], "request method changed"
    assert str(request.url) == expected["url"], "request URL changed"
    headers = cast("list[tuple[str, str]]", expected["headers"])
    assert isinstance(headers, list)
    assert request.headers.raw == [
        (name.encode("latin1"), value.encode("latin1")) for name, value in headers
    ], "ordered request headers changed"
    body = expected["body"]
    assert isinstance(body, str)
    assert request.content == body.encode("latin1"), "request body changed"
    if response is not None:
        assert response.status_code == expected["status"], "response status changed"
        answer_headers = cast("list[tuple[str, str]]", expected["answer_headers"])
        assert isinstance(answer_headers, list)
        assert response.headers.raw == [
            (name.encode("latin1"), value.encode("latin1")) for name, value in answer_headers
        ], "ordered response headers changed"
        chunks = cast("list[str]", expected["answer_chunks"])
        assert isinstance(chunks, list)
        assert response.content == b"".join(chunk.encode("latin1") for chunk in chunks), (
            "response body changed"
        )
