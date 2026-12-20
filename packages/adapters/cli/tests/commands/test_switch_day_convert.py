"""Rehearse file conversion before applying Space settings to a workspace."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path

import pytest
import yaml
from daimon.adapters.cli.commands import spaces as spaces_cmd
from daimon.core.spaces import CARRIED_KEYS
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_spaces import (
    CONVERSION_INSTRUCTION,
    FILE,
    MIXED,
    SOUTH_ROOM,
    World,
    _base,
    _base_of,
    _conversion_settings,
    _file,
    _forbid_conversion_runtime,
    _invoke_spaces,
    _proposal,
    _revision,
    _saved,
    _stored_spaces,
    _world,
)
from .test_spaces import (
    spaces_cli as spaces_cli,
)


async def _convert_file(monkeypatch: pytest.MonkeyPatch, source: Path, output: Path) -> str:
    settings = _conversion_settings()
    with monkeypatch.context() as patch:
        _forbid_conversion_runtime(patch)
        patch.setattr(spaces_cmd, "load_settings", lambda: settings)
        result = await _invoke_spaces(
            "convert", str(source), "--server", "records", "-o", str(output)
        )
    assert result.exit_code == 0, (result.output, result.exception)
    assert result.stderr == "", result.stderr
    return result.stdout


async def _export_convert_check(
    spaces_cli: Callable[..., Awaitable[bytes]],
    w: World,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> tuple[Path, str, str]:
    source = tmp_path / "old-spaces.yaml"
    await spaces_cli(w, "export-yaml", "-o", str(source))
    output = tmp_path / "spaces.yaml"
    status = await _convert_file(monkeypatch, source, output)
    report = (await spaces_cli(w, "check", str(output), "--full")).decode()
    return output, status, report


async def _stage_converted(
    spaces_cli: Callable[..., Awaitable[bytes]],
    w: World,
    output: Path,
    report: str,
    *approval: str,
) -> str:
    assert "--stage-only" in report, report
    return (
        await spaces_cli(
            w, "apply", str(output), "--base", _base(report), "--stage-only", *approval
        )
    ).decode()


def _assert_no_carried(spaces: Mapping[str, Mapping[str, object]]) -> None:
    for name, space in spaces.items():
        assert not set(CARRIED_KEYS) & space.keys(), (name, space)


async def _policy_revisions(w: World):
    async with w.sessions() as session:
        return (
            await session.execute(
                text(
                    "SELECT rev, parent, why, approved_by, written_by_account_id "
                    "FROM access_policy_revisions WHERE tenant_id = :t ORDER BY rev"
                ),
                {"t": w.tenant},
            )
        ).all()


async def test_saved_old_policy_exports_converts_checks_and_applies(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    spaces_cli: Callable[..., Awaitable[bytes]],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    w = await _world(schema_sessionmaker)
    await _saved(w, MIXED)
    before = await _stored_spaces(w)
    starting_base = await _base_of(w)
    assert starting_base.rev == 1, starting_base

    output, status, report = await _export_convert_check(spaces_cli, w, monkeypatch, tmp_path)
    assert status == (
        f'Wrote {output}. Moved old settings into "records" in 1 Space. No policy was changed.\n'
        f'Added "records" to 1 Space. Review these attachments with `daimon spaces check {output}`.\n'
    ), status
    converted = yaml.safe_load(output.read_bytes())
    expected_alpha = {
        "notes": {},
        "records": {
            "meetings": ["m-north", "7"],
            "drive": {"folders": ["f-north"], "personal_access": True},
            "integrations": ["spend", "site_stats"],
        },
    }
    alpha, beta, gamma = (converted["spaces"][name] for name in ("alpha", "beta", "gamma"))
    assert list(alpha["mcp_servers"]) == ["notes", "records"], alpha
    assert alpha["mcp_servers"] == expected_alpha, alpha
    assert beta["mcp_servers"] == gamma["mcp_servers"] == ["notes"], (beta, gamma)
    assert beta["rooms"] == [SOUTH_ROOM], beta
    assert gamma["agent"] == "scribe" and gamma["repos_read"] == ["example-org/north-tools"], gamma
    assert converted["resolved_repo_ids"] == {"example-org/north-tools": 7101}, converted
    _assert_no_carried(converted["spaces"])

    assert 'The Space "alpha", tool servers: adds records.' in report, report
    assert (
        'Space "alpha" changes the settings for "records" (drive, integrations, meetings). '
        "The server decides what these settings open."
    ) in report, report
    for name in ("alpha", "beta"):
        assert (
            f'The Space "{name}", old settings: removes meetings; removes drive; removes integrations.'
        ) in report, report
    assert _base(report).startswith("1:"), report
    assert await _base_of(w) == starting_base, "conversion and check leave the revision unchanged"
    assert await _stored_spaces(w) == before, "conversion and check leave the policy unchanged"

    applied = await _stage_converted(
        spaces_cli,
        w,
        output,
        report,
        "--why",
        "Place the saved settings",
        "--approved-by",
        "A test admin",
    )
    assert CONVERSION_INSTRUCTION in applied, applied
    assert "Stored as access settings revision 2." in applied, applied
    _, revision = await _policy_revisions(w)
    assert tuple(revision[:4]) == (2, 1, "Place the saved settings", "A test admin"), revision

    stored = await _stored_spaces(w)
    assert stored["alpha"]["mcp_servers"] == expected_alpha, stored
    assert stored["beta"]["mcp_servers"] == stored["gamma"]["mcp_servers"] == ["notes"], stored
    assert stored["gamma"]["repos_read"] == ["7101"], stored
    _assert_no_carried(stored)

    exported = tmp_path / "after-apply.yaml"
    await spaces_cli(w, "export-yaml", "-o", str(exported))
    checked = (await spaces_cli(w, "check", str(exported))).decode()
    assert "- Nothing: the Spaces are as stored." in checked, checked
    assert CONVERSION_INSTRUCTION not in checked, checked
    assert _proposal(checked) == _proposal(report), checked


async def test_old_file_converts_checks_and_applies_without_a_saved_policy(
    schema_sessionmaker: async_sessionmaker[AsyncSession],
    spaces_cli: Callable[..., Awaitable[bytes]],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    w = await _world(schema_sessionmaker)
    source = _file(
        tmp_path,
        FILE.replace(
            "  south:\n",
            '    mcp_servers: [archive, records]\n    meetings: ["101"]\n'
            "    drive: null\n    integrations: []\n  south:\n",
        ),
        name="old-spaces.yaml",
    )
    output = tmp_path / "spaces.yaml"
    status = await _convert_file(monkeypatch, source, output)
    assert status == (
        f'Wrote {output}. Moved old settings into "records" in 1 Space. No policy was changed.\n'
    ), status
    doc = yaml.safe_load(output.read_bytes())
    expected = {"archive": {}, "records": {"meetings": ["101"], "drive": None, "integrations": []}}
    assert doc["spaces"]["north"]["mcp_servers"] == expected, doc
    assert doc["spaces"]["north"]["repos_read"] == ["example-org/north-tools"], doc
    assert "resolved_repo_ids" not in doc, doc

    report = (await spaces_cli(w, "check", str(output))).decode()
    assert _base(report).startswith("0:"), report
    assert await _revision(w) == 0, "check does not create a policy"
    applied = await _stage_converted(spaces_cli, w, output, report)
    assert "Stored as access settings revision 1." in applied, applied
    assert CONVERSION_INSTRUCTION not in applied, applied
    (revision,) = await _policy_revisions(w)
    assert revision.rev == 1, revision
    assert revision.why == "Keep each team's things in its own rooms.", revision
    assert revision.approved_by == "A test admin", revision

    stored = await _stored_spaces(w)
    assert stored["north"]["repos_read"] == ["7101"], stored
    assert stored["north"]["mcp_servers"] == expected, stored
    assert stored["south"]["rooms"] == [SOUTH_ROOM] and stored["south"]["mcp_servers"] == [], stored
    _assert_no_carried(stored)
