"""The boundary of a tool that reads copied content: the MCP library never sees its errors.

FastMCP logs a tool's error, its message, cause and traceback included, before it masks it,
and an error from the store can quote what was copied. So each tool of a feature that needs
the data store (`daimon.core.features.registry`, `requires=("data_store",)`) is registered
through `copied_content_tool`: an error it did not expect is logged by its type alone
(`log_failure`) and reaches the library as a `ToolFailedForNow` of fixed words; one of its own
(`ToolError`, words written for the agent) goes on with the same words and no cause. A
cancelled call goes on as it is. `tests` of server history's tools find these tools from the
registry and check each is bounded.
"""

from __future__ import annotations

import functools
import weakref
from collections.abc import Awaitable, Callable
from typing import Final

import structlog
from daimon.adapters.mcp.tools._for_now import ToolFailedForNow
from daimon.core.data_store.failures import log_failure
from fastmcp.exceptions import ToolError

log: structlog.stdlib.BoundLogger = structlog.stdlib.get_logger(__name__)

FAILED: Final = (
    "Server history could not answer this time. Try again in a minute; if it keeps failing, "
    "tell whoever runs Daimon."
)
"""What such a tool says of an error it did not expect; the log has the error's type."""

BOUNDED: Final[weakref.WeakSet[Callable[..., Awaitable[str]]]] = weakref.WeakSet()
"""Every tool function `copied_content_tool` made."""


def copied_content_tool[**P](fn: Callable[P, Awaitable[str]]) -> Callable[P, Awaitable[str]]:
    """`fn`, raising only a `ToolError` with no cause or context."""

    @functools.wraps(fn)
    async def bounded(*args: P.args, **kwargs: P.kwargs) -> str:
        failure: ToolError
        try:
            return await fn(*args, **kwargs)
        except ToolError as err:
            failure = _same_words(err)
        except Exception as err:
            log_failure(log, "mcp.copied_content_tool_failed", err, tool=fn.__name__)
            failure = ToolFailedForNow(FAILED)
        raise failure  # outside the handler: no context to carry the original along

    BOUNDED.add(bounded)
    return bounded


def _same_words(err: ToolError) -> ToolError:
    """A new error of `err`'s kind and words, without its traceback, cause or context."""
    try:
        return type(err)(*err.args)
    except TypeError:
        return ToolError(*err.args)
