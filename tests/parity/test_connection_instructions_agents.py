"""Deliberate difference: a server's instructions reach the coding tool through the hub, once
an admin approves their exact text, but no agent a connection is given to.

An agent calls the server itself through the managed-agent MCP connector, which per its
documentation supports tool calls only, so the server's instructions are not handed to the
model on that path. Daimon adds none of its own either: the server may tell the agent a text
no admin reviewed, and the agent's setup holds only tool settings. So the reviewed entry is
never named in what an agent is given.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from daimon.core.connections.agents import toolset_config
from daimon.core.connections.review import INSTRUCTIONS
from daimon.core.stores.connections import ConnectionRow, ConnectionToolRow

NOW = datetime(2030, 1, 1, tzinfo=UTC)


def test_an_agent_is_given_tool_settings_and_never_the_server_instructions() -> None:
    conn = ConnectionRow.model_validate(
        {
            "id": uuid.uuid4(), "tenant_id": uuid.uuid4(), "key": "docs", "name": "Docs",
            "url": "https://docs.example.com/mcp", "sign_in": "none", "signed_server": None,
            "key_ciphertext": None, "changes": "reads", "skills": "review", "paused": False,
            "added_by": None, "created_at": NOW,
        }
    )  # fmt: skip
    rows = [
        ConnectionToolRow(
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            name=name,
            digest=name,
            suggested="read",
            kind="read",
            state="approved",
            snapshot={},
            reviewed_by=None,
            reviewed_at=NOW,
            noted_at=NOW,
        )
        for name in ("search", INSTRUCTIONS)
    ]

    given = [c["name"] for c in toolset_config(conn, rows)["configs"]]

    assert given == ["search"], f"an agent is given only tools: {given}"
