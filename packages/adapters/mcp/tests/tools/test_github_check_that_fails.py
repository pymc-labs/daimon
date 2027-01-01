"""`request_github_access` while the check of the person's GitHub access fails.

An error that the check does not expect is one answer to the person, whatever its timing.
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from daimon.core.github_person_answers import reach_for_request
from daimon.core.ma_identity import derive_agent_uuid
from daimon.testing.hang_limit import hang_limit
from pydantic import SecretStr

from .test_dm_github_requests import Dm, connect, link, person_mode
from .test_dm_github_requests import chat as chat
from .test_dm_github_requests import person_dm as person_dm


@pytest.mark.parametrize("when", ["joined", "over"])
async def test_a_github_check_that_fails_reads_as_checking(
    person_dm: Dm, monkeypatch: pytest.MonkeyPatch, when: str
) -> None:
    """The tool looks at the check two times. It may still run at the second look, or be over."""
    dm = person_dm
    agent_id = derive_agent_uuid(
        tenant_id=dm.auth.tenant_id, ma_agent_id=dm.origin.responder_ma_agent_id
    )
    await link(dm)
    await person_mode(dm)
    await connect(dm, granted=True)
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    app = dm.runtime.settings.github_app.model_copy(update={"private_key": SecretStr(key.decode())})
    dm.runtime = replace(
        dm.runtime, settings=dm.runtime.settings.model_copy(update={"github_app": app})
    )
    second_look, asked = asyncio.Event(), 0
    wait_for = asyncio.wait_for

    async def watched(awaitable: Any, timeout: float | None) -> Any:
        # The second look; the first one waits 0. The database pool waits on a coroutine.
        if isinstance(awaitable, asyncio.Future) and timeout is not None and timeout > 20:
            second_look.set()
        return await wait_for(awaitable, timeout)

    async def broken(_self: Any, request: httpx.Request) -> httpx.Response:
        nonlocal asked
        asked += 1
        if when == "joined":
            await second_look.wait()
        raise TypeError("an error the check does not expect")

    monkeypatch.setattr(asyncio, "wait_for", watched)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", broken)
    async with hang_limit("the request tool"):
        if when == "over":
            await reach_for_request(
                dm.runtime.session_factory, dm.runtime.settings, dm.runtime.fernet,
                dm.auth.tenant_id, agent_id, dm.auth.account_id, None,
            )  # fmt: skip
        result = await dm.ask()
    assert result.status == "waiting"
    assert "Daimon is checking your GitHub access." in dm.words()
    assert dm.buttons() == {"Cancel request": "cancel"}
    assert second_look.is_set() is (when == "joined"), "the state this case names"
    assert asked == 1
