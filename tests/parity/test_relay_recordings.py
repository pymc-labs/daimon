"""The relay request recordings remain byte-for-byte unchanged."""

from __future__ import annotations

import hashlib
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_RECORDINGS = {
    "packages/adapters/mcp/tests/agent_chat_creation_requester_wire.jsonl": "1775b0391ec7ea69a2ffc51ecf9e4e8cf870beff79a7acdf02e480a6c96ae192",
    "packages/adapters/mcp/tests/agent_chat_creation_wire.jsonl": "b440aad3e85b1f2e9c8f3c107383016926005e5c99c0ac283661f762ae266d33",
    "packages/adapters/mcp/tests/connector_relay_call_wire.jsonl": "c66c6f794637a48973fccb512e008d38178d4bb770ed331ab67b1188e9668dbb",
    "packages/adapters/mcp/tests/connector_relay_wire.jsonl": "0318454f13e3da421280fcd5eeb00e7126b45a1fbea85adf10b18b32b9503b7e",
    "packages/adapters/mcp/tests/identity_relay_methods_wire.jsonl": "4426686c4493cd92f1eb4a3b0b4bc6b059bd8133fe1a405f0d10d61b4271caec",
    "packages/adapters/mcp/tests/identity_relay_parser_wire.jsonl": "e7140435c901222016f44904b76f56a19a216333e5ba3a0b567d4238d04d54c1",
    "packages/adapters/mcp/tests/identity_relay_special_wire.jsonl": "4166217e3854eb4ea5ed900037bcd0a256066e1c62b1ae71acb2f2abb854d620",
    "packages/adapters/mcp/tests/identity_relay_sql.json": "6243b7fa957b8226872d696eea27ea0f67ed3dc013875d32cf5e5de214ac2e8d",
    "packages/adapters/mcp/tests/identity_relay_watch_poll_wire.jsonl": "57008f80ab3547d977150bfbace46494e416cfd3662edc665856159b1b7b17e8",
    "packages/adapters/mcp/tests/identity_relay_watch_row.json": "c5729419026225c3b8039705360e764b701ca98f54571d36d9218a852c3cd7a7",
    "packages/adapters/mcp/tests/identity_relay_watch_row_ended.json": "c5729419026225c3b8039705360e764b701ca98f54571d36d9218a852c3cd7a7",
    "packages/adapters/mcp/tests/identity_relay_watch_row_grantless.json": "6e8b9c9a50d1667a23d73d5843901532db1c7a3b21e78d029ccb55308b7e5364",
    "packages/adapters/mcp/tests/identity_relay_wire.jsonl": "c2d04990f7ed85216bc7d27d44f6c66234ff576a74c249990820089078533c5f",
    "packages/adapters/mcp/tests/signed_skill_fetch_wire.jsonl": "1bacce873ea4b695ee81dd64a27f5bd3e89ee06336257d6c82ae159669a70ac9",
    "packages/adapters/mcp/tests/signed_watch_poll_wire.jsonl": "b8afd1565f3d3a40a408329cb0140b9b9ec2ece2b9f967307953adea26a0aa2e",
    "packages/core/tests/mcp_skills/skill_fetch_wire.jsonl": "6feb9631686c0f760cf51a8f40d1d52c4a4ced9d423c3a5132853d36bc7367d4",
    "packages/core/tests/mcp_vault_renewed_wire.json": "85c53cf61ec3065afaeeb37a2a504eb2bf4ebb87870ab5c42d5792a098d8e8c4",
    "packages/core/tests/turn/mcp_context_wire.jsonl": "fc71d116fbf2ae9ea9f2f86bd9f00d8c861299c1e302ac00eab5b3362304ed6d",
    "packages/core/tests/workflows/workflow_tool_wire.jsonl": "240a1e4e6c326405292972688df377de3cf370be2ac2738855a4b55a23f8c548",
}


def test_relay_recordings_keep_the_original_bytes() -> None:
    actual = {
        str(path.relative_to(_ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
        for pattern in (
            "packages/adapters/mcp/tests/*wire.jsonl",
            "packages/adapters/mcp/tests/identity_relay_sql.json",
            "packages/adapters/mcp/tests/identity_relay_watch_row*.json",
            "packages/core/tests/*wire.json",
            "packages/core/tests/*/*wire.jsonl",
        )
        for path in _ROOT.glob(pattern)
    }
    assert actual == _RECORDINGS, "every recorded request keeps its original bytes"
    assert (
        sum(
            len((_ROOT / name).read_text().splitlines())
            for name in actual
            if name.endswith(".jsonl")
        )
        == 275
    ), "the recorded JSONL cases keep their original count"
