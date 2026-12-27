"""What the hand-run Anthropic probes share. See probes/README.md for exit statuses."""

import asyncio
from collections.abc import Awaitable, Coroutine

from answer import cannot_ask
from anthropic import APIConnectionError, APIError, APIStatusError


def _no_answer(error: BaseException | None) -> bool:
    return isinstance(error, APIStatusError) and (
        error.status_code in {407, 408, 429} or 500 <= error.status_code < 600
    )


async def status(call: Awaitable[object]) -> int:
    """The HTTP status a call answers. Raises when that is no answer."""
    try:
        await call
    except APIStatusError as error:
        if _no_answer(error):
            raise
        return error.status_code
    return 200


def asked(look: Coroutine[object, object, dict[str, object]]) -> dict[str, object]:
    """The facts `look` saw. Exits with `cannot_ask` when the API gave no answer."""
    try:
        return asyncio.run(look)
    except (APIError, RuntimeError) as error:
        # If cleanup failed, the ledger names the resource and chains its API error.
        failure = error.__cause__ if isinstance(error, RuntimeError) else error
        if _no_answer(failure):
            assert isinstance(failure, APIStatusError)
            cannot_ask(str(error) if failure is not error else f"HTTP {failure.status_code}")
        if isinstance(failure, APIConnectionError):
            cannot_ask(str(error) if failure is not error else type(failure).__name__)
        raise
