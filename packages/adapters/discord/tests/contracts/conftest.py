"""Contract test fixtures for the discord adapter's panel write paths.

Gated by `DAIMON_TEST_ANTHROPIC_API_KEY` (skip when unset). Each test in this
package MUST declare `pytestmark = pytest.mark.contract` at module level —
pytestmark in conftest.py is NOT inherited by child test files.

The module's client records what it creates and cleans up those resources
when the module ends, including after a test failure.
"""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest_asyncio
from anthropic import AsyncAnthropic
from daimon.testing.anthropic_ledger import recording_client
from daimon.testing.ma import require_api_key


@pytest_asyncio.fixture(scope="module")
async def anthropic_client() -> AsyncIterator[AsyncAnthropic]:
    """Real Anthropic client with cleanup. Skips if the key is missing."""
    async with recording_client(require_api_key()) as client:
        yield client
