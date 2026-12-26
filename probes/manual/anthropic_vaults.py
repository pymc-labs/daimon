"""What does Anthropic list, answer and forget when a vault is archived or deleted?

Creates two vaults and deletes them. Needs DAIMON_TEST_ANTHROPIC_API_KEY.
Run: uv run python probes/manual/anthropic_vaults.py

The expected facts were seen in live calls made by hand on 2026-12-25. This
file has been checked against a stand-in only.
"""

import sys
import uuid
from pathlib import Path
from typing import NoReturn

import httpx
from anthropic import AsyncAnthropic
from daimon.testing.anthropic_ledger import recording_client

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from answer import compare, key
from ask_anthropic import asked, status


async def _listed(client: AsyncAnthropic, vault_id: str) -> dict[str, bool]:
    vaults = client.beta.vaults
    return {
        "by default": vault_id in [vault.id async for vault in vaults.list(limit=100)],
        "with include_archived": vault_id
        in [vault.id async for vault in vaults.list(limit=100, include_archived=True)],
    }


async def look(
    api_key: str, transport: httpx.AsyncBaseTransport | None = None
) -> dict[str, object]:
    async with recording_client(api_key, transport=transport) as client:
        vaults = client.beta.vaults
        name = f"contract-test-vault-{uuid.uuid4().hex[:8]}"

        held = await vaults.create(display_name=name)
        await vaults.credentials.create(
            held.id,
            auth={
                "type": "static_bearer",
                "mcp_server_url": "https://example.com/mcp",
                "token": "not-a-real-token",
            },
        )
        answer = (await vaults.delete(held.id)).model_dump(mode="json")
        again = {
            "read": await status(vaults.retrieve(held.id)),
            "delete": await status(vaults.delete(held.id)),
        }

        kept = await vaults.create(display_name=name)
        await vaults.archive(kept.id)
        archived = await _listed(client, kept.id)
        await vaults.delete(kept.id)
        return {
            "deleting a vault with a credential answers": {
                field: "the vault's id" if value == held.id else value
                for field, value in answer.items()
            },
            "a deleted vault answers": again,
            "an archived vault is listed": archived,
            "a deleted archived vault is listed": await _listed(client, kept.id),
            "a page of 101 answers": await status(vaults.list(limit=101)),
        }


def run(api_key: str, transport: httpx.AsyncBaseTransport | None = None) -> NoReturn:
    compare(__file__, asked(look(api_key, transport)))


if __name__ == "__main__":
    run(key("DAIMON_TEST_ANTHROPIC_API_KEY"))
