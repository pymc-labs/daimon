"""Executable record: a replaced conversation keeps its working files on Claude and on
self-hosted.

Both end with the transfer kind "full" and the files there for the successor: Claude
mounts them as an archive, self-hosted restores them to the same paths before the first
turn (`packages/core/tests/turn/test_selfhosted_agent_edits.py` proves the file arrives).
Above the size limit both say the files were too large to carry. The deliberate
difference: Claude has the old session pack its files in a checkpoint turn, which is
billed like any turn; self-hosted reads them from the harness with no model call.
"""

from __future__ import annotations

import ast
from pathlib import Path

from daimon.core.handoff_context import TOO_LARGE_TO_CARRY
from daimon.core.turn.replace_binding import OldConversation, WorkspaceCarry, carry_framing
from daimon.core.workspace_transfer import (
    HANDOFF_MOUNT_PATH,
    FullHandoff,
    TranscriptOnly,
    as_prepared_replacement,
)

CORE = Path(__file__).resolve().parents[2] / "packages/core/daimon/core"


def _calls(path: Path) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Call):
            func = node.func
            names.add(func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", ""))
    return names


def test_both_providers_carry_the_working_files_as_a_full_transfer() -> None:
    claude = as_prepared_replacement(
        FullHandoff(
            transfer_file_id="file_bundle",
            mount_path=HANDOFF_MOUNT_PATH,
            bytes_transferred=4096,
            transcript=None,
            unpreserved=(),
        ),
        destination_model_id="claude-sonnet-5",
        from_agent_name="agent",
        to_agent_name="agent",
        requested_work=None,
    )
    assert claude.transfer_kind == "full" and claude.extra_resources, "the archive is mounted"
    selfhosted = carry_framing(
        conversation=OldConversation(turns=[], had_files=True),
        files=(),
        model_id="gpt-6-luna",
        agent_name="agent",
        workspace=WorkspaceCarry(in_place=True),
    )
    assert selfhosted.transfer_kind == "full"
    assert "carried over to the same paths" in selfhosted.framing.user_prefix


def test_above_the_limit_both_say_the_files_were_too_large() -> None:
    claude = as_prepared_replacement(
        TranscriptOnly(transcript="", gap_reason="bundle_oversize"),
        destination_model_id="gpt-6-luna",  # no system channel: all framing in the prefix
        from_agent_name="agent",
        to_agent_name="agent",
        requested_work=None,
    )
    assert claude.transfer_kind == "transcript" and TOO_LARGE_TO_CARRY in claude.user_prefix
    selfhosted = carry_framing(
        conversation=OldConversation(turns=[], had_files=False),
        files=(),
        model_id="gpt-6-luna",
        agent_name="agent",
        workspace=WorkspaceCarry(in_place=False, not_carried=(TOO_LARGE_TO_CARRY,)),
    )
    assert selfhosted.transfer_kind == "transcript"
    assert TOO_LARGE_TO_CARRY in selfhosted.framing.user_prefix


def test_only_claude_spends_a_turn_to_carry_the_files() -> None:
    assert "run_turn" in _calls(CORE / "workspace_transfer.py"), "Claude's checkpoint turn"
    selfhosted = _calls(CORE / "turn/selfhosted_host.py")
    assert {"export", "restore"} <= selfhosted and "run_turn" not in selfhosted
