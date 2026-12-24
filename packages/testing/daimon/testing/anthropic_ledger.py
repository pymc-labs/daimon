"""An Anthropic client that remembers what it created, so a live check deletes only that.

The workspace a live check runs in is shared: another agent, environment or skill there may
belong to a running deployment. Nothing is ever deleted by listing the workspace.
"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager, suppress

import httpx
from anthropic import APIError, APIStatusError, AsyncAnthropic, DefaultAsyncHttpxClient
from daimon.core.ma import delete_skill_and_versions

#: Deleted in this order: a session holds its agent, environment and files.
_KINDS = ("sessions", "agents", "environments", "skills", "files", "vaults", "memory_stores")
_CREATE = re.compile(rf"^/v1/({'|'.join(_KINDS)})$")
_DELETE = re.compile(rf"^/v1/({'|'.join(_KINDS)})/([^/]+)$")
_ARCHIVE = re.compile(r"^/v1/(agents|environments)/([^/]+)/archive$")


class Ledger:
    """What one client created, as (kind, id), in order."""

    def __init__(self) -> None:
        self.made: dict[tuple[str, str], None] = {}

    async def note(self, response: httpx.Response) -> None:
        if not response.is_success:
            return
        method = response.request.method
        path = response.request.url.path
        if method == "POST":
            if created := _CREATE.fullmatch(path):
                await response.aread()
                self.made[(created[1], str(json.loads(response.content)["id"]))] = None
            elif archived := _ARCHIVE.fullmatch(path):
                self.made.pop((archived[1], archived[2]), None)
        elif method == "DELETE" and (deleted := _DELETE.fullmatch(path)):
            self.made.pop((deleted[1], deleted[2]), None)

    async def remove(self, client: AsyncAnthropic) -> None:
        """Delete what is in the ledger. Raises for what stays behind, after trying them all."""
        left: list[str] = []
        last_error: APIError | None = None
        for kind, made in sorted(self.made, key=lambda entry: _KINDS.index(entry[0])):
            try:
                await _remove(client, kind, made)
            except APIStatusError as error:
                if error.status_code != 404:  # 404: the check deleted it itself
                    left.append(f"{kind} {made} (HTTP {error.status_code})")
                    last_error = error
            except APIError as error:
                left.append(f"{kind} {made} ({type(error).__name__})")
                last_error = error
        self.made.clear()
        if left:
            raise RuntimeError(
                f"left in the workspace, delete by hand: {', '.join(left)}"
            ) from last_error


async def _archive(request: Awaitable[object]) -> None:
    try:
        await request
    except APIStatusError as error:
        if error.status_code not in {400, 409} or "already archived" not in error.message.lower():
            raise


async def _remove_session(client: AsyncAnthropic, session_id: str) -> None:
    sessions = client.beta.sessions
    try:
        await sessions.delete(session_id)
        return
    except APIStatusError as error:
        if error.status_code not in {400, 409}:
            raise

    with suppress(APIError, TimeoutError):
        async with asyncio.timeout(3):
            await sessions.events.send(session_id, events=[{"type": "user.interrupt"}])
    try:
        await sessions.delete(session_id)
    except APIError as error:
        if not isinstance(error, APIStatusError) or error.status_code != 404:
            await _archive(sessions.archive(session_id))


async def _remove(client: AsyncAnthropic, kind: str, made: str) -> None:
    beta = client.beta
    if kind == "sessions":
        await _remove_session(client, made)
    elif kind == "agents":  # an agent cannot be deleted
        await _archive(beta.agents.archive(made))
    elif kind == "environments":
        try:
            await beta.environments.delete(made)
        except APIStatusError as error:
            if error.status_code != 409:
                raise
            await _archive(beta.environments.archive(made))
    elif kind == "skills":
        await delete_skill_and_versions(client, made)
    elif kind == "files":
        await beta.files.delete(made)
    elif kind == "vaults":
        await beta.vaults.delete(made)
    else:
        try:
            await beta.memory_stores.delete(made)
        except APIStatusError as error:
            if error.status_code != 409:
                raise
            await _archive(beta.memory_stores.archive(made))


@asynccontextmanager
async def recording_client(
    api_key: str, *, transport: httpx.AsyncBaseTransport | None = None
) -> AsyncIterator[AsyncAnthropic]:
    """A client whose creations are deleted when the block ends, also after a failure."""
    ledger = Ledger()
    http = DefaultAsyncHttpxClient(
        transport=transport, follow_redirects=False, event_hooks={"response": [ledger.note]}
    )
    # A retried create can succeed twice while the ledger sees only one response.
    async with AsyncAnthropic(api_key=api_key, http_client=http, max_retries=0) as client:
        try:
            yield client
        finally:
            await ledger.remove(client)
