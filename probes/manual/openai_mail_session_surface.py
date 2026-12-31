"""Check that a session replaces an agent's tools with one synthetic MCP server.

Run with DAIMON_TEST_OPENAI_API_KEY set:
    uv run python probes/manual/openai_mail_session_surface.py

Creates and deletes an agent and a session. It sends no turn and no mail.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from typing import cast

import httpx


async def look() -> None:
    name = f"mail-surface-probe-{uuid.uuid4().hex[:8]}"
    headers = {
        "Authorization": f"Bearer {os.environ['DAIMON_TEST_OPENAI_API_KEY']}",
        "OpenAI-Beta": "agents=v1",
    }
    agent_id = session_id = None
    async with httpx.AsyncClient(base_url="https://api.openai.com/v1", headers=headers) as client:

        async def post(path: str, body: dict[str, object]) -> dict[str, object]:
            response = await client.post(path, json=body)
            response.raise_for_status()
            return response.json()

        try:
            agent = await post(
                "/agents",
                {
                    "name": name,
                    "model": "gpt-6-luna",
                    "tools": [
                        {"type": "web_search"},
                        *(
                            {
                                "type": "mcp",
                                "server_label": server,
                                "transport": {
                                    "type": "http",
                                    "server_url": f"https://example.invalid/{server}",
                                },
                            }
                            for server in ("mail", "other")
                        ),
                    ],
                },
            )
            agent_id = str(agent["id"])
            session = await post(
                "/agents/sessions",
                {
                    "agent_id": agent_id,
                    "environment": {"type": "openai_hosted", "skills": []},
                    "agent": {
                        "multi_agent": {"enabled": False},
                        "tools": [
                            {
                                "type": "mcp",
                                "server_label": "mail",
                                "transport": {
                                    "type": "http",
                                    "server_url": "https://example.invalid/mail",
                                },
                                "allowed_tools": ["read_mail", "decide_mail"],
                            }
                        ],
                    },
                },
            )
            session_id = str(session["id"])
            response = await client.get(f"/agents/sessions/{session_id}")
            response.raise_for_status()
            found = response.json()
            assert found["agent"]["tools"] == cast(dict[str, object], session["agent"])["tools"]
            assert [tool["server_label"] for tool in found["agent"]["tools"]] == ["mail"]
            assert found["agent"]["tools"][0].get("allowed_tools") == [
                "read_mail",
                "decide_mail",
            ]
            assert found["environment"].get("skills", []) == []
        finally:
            try:
                if session_id is not None:
                    response = await client.delete(f"/agents/sessions/{session_id}")
                    response.raise_for_status()
            finally:
                if agent_id is not None:
                    response = await client.delete(f"/agents/{agent_id}")
                    response.raise_for_status()
    print("Session restricted to one server and two tools.")


if __name__ == "__main__":
    asyncio.run(look())
