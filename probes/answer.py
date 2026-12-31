"""Shared reporting for live probes. See probes/README.md for exit statuses."""

from __future__ import annotations

import http.client
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import NoReturn

HTTP_TIMEOUT = 20
MAX_BODY_BYTES = 4 << 20


class _NoRedirect(urllib.request.HTTPErrorProcessor):
    def http_response(self, request, response):
        if 300 <= response.status < 400:
            return response
        return super().http_response(request, response)

    https_response = http_response


def cannot_ask(why: str) -> NoReturn:
    print(json.dumps({"cannot_ask": why}))
    sys.exit(2)


def clean_up(
    made: Sequence[str], *, cancel: Callable[[str], object], delete: Callable[[str], int]
) -> None:
    """Cancel every run in `made`, then delete all of it, newest first, so that each run goes
    before its environment. Every step is tried, whatever another one raises. Any failure
    exits with 1 and names it, so that no matching answer hides what may be left behind."""
    failed: list[str] = []
    for path in made:
        if "/interactions/" in path:
            try:
                cancel(path)  # A run that already ended may refuse: the delete decides.
            except Exception as error:
                failed.append(f"cancel {path} ({type(error).__name__})")
    for path in reversed(made):
        try:
            status: object = delete(path)
        except Exception as error:
            status = type(error).__name__
        if status not in {200, 204, 404}:
            failed.append(f"delete {path} ({status})")
    if failed:
        sys.exit("Not cleaned up: " + ", ".join(failed))


def key(name: str) -> str:
    """The key in the environment variable `name`. Never print it."""
    return os.environ.get(name) or cannot_ask(f"{name} is not set")


def _is_http_url(url: str) -> bool:
    try:
        parts = urllib.parse.urlsplit(url)
        return (
            parts.scheme in {"http", "https"}
            and bool(parts.hostname)
            and (parts.port is None or parts.port > 0)
            and parts.username is None
            and not any(char.isspace() or ord(char) < 32 or char in "\\#" for char in url)
        )
    except ValueError:
        return False


def base_url(default: str) -> str:
    """Read an HTTP base URL without disclosing a malformed value."""
    url = os.environ.get("PROBE_BASE_URL", default)
    if not _is_http_url(url) or "?" in url:
        sys.exit("Invalid PROBE_BASE_URL")
    return url.rstrip("/")


def no_redirect() -> urllib.request.OpenerDirector:
    """An opener that returns a redirect as the answer instead of following it."""
    return urllib.request.build_opener(_NoRedirect())


def get_json(url: str, headers: Mapping[str, str] | None = None) -> tuple[int, object]:
    """Get one status and read at most 4 MiB of JSON from a 200 response."""
    if not _is_http_url(url):
        sys.exit("Invalid probe request URL")
    request = urllib.request.Request(url, headers={"User-Agent": "daimon-probe", **(headers or {})})
    opener = no_redirect()
    try:
        with opener.open(request, timeout=HTTP_TIMEOUT) as response:
            if response.status != 200:
                return response.status, None
            body = response.read(MAX_BODY_BYTES)
            # A bounded read can return early even when Content-Length promises more bytes.
            remaining = response.length
            if len(body) == MAX_BODY_BYTES and remaining != 0:
                cannot_ask("response too large")
            if remaining:
                cannot_ask("IncompleteRead")
            return response.status, json.loads(body)
    except urllib.error.HTTPError as error:
        error.close()
        if error.code in {407, 408, 429} or 500 <= error.code < 600:
            cannot_ask(f"HTTP {error.code}")
        return error.code, None
    except http.client.InvalidURL:
        sys.exit("Invalid probe request URL")
    except (OSError, ValueError, http.client.HTTPException) as error:
        cannot_ask(type(error).__name__)


def compare(probe: str, seen: Mapping[str, object], *, skip: set[str] | None = None) -> NoReturn:
    """Print each fact, compare with `<probe>.json`, and exit. Facts are shapes, statuses and
    published constants, never a person's content."""
    try:
        expected = json.loads(Path(probe).with_suffix(".json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        sys.exit("Cannot read probe facts as JSON")
    if not isinstance(expected, dict):
        sys.exit("Probe facts must be a JSON object")
    changed = False
    for fact in sorted({*expected, *seen} - (skip or set())):
        same = (
            fact in expected
            and fact in seen
            and json.dumps(expected[fact], sort_keys=True) == json.dumps(seen[fact], sort_keys=True)
        )
        changed |= not same
        print(json.dumps({"fact": fact, "same": same, "seen": seen.get(fact)}))
    sys.exit(3 if changed else 0)
