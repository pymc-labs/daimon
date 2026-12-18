"""The skill loader's reads: remembered per version, bounded in time, searchable."""

from __future__ import annotations

import asyncio
import re
import uuid
from collections import OrderedDict
from types import SimpleNamespace
from typing import cast

import httpx
import pytest
from daimon.core import skill_loading
from daimon.core.features.registry import DYNAMIC
from daimon.core.features.session_identity import SessionIdentity
from daimon.core.mux_backend import resource_scope
from daimon.core.skill_loading import (
    LoadableSkill,
    fetch_loadable_skill,
    fetch_loadable_skills_within,
    search_loadable_skills,
    session_identity,
)
from daimon.core.skills.latest_versions import LatestVersionCache
from daimon.core.turn import session_skills
from daimon.core.turn.admission import Admission
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic


def _version(skill_id: str, version: str) -> dict[str, object]:
    return {
        "id": f"v-{skill_id}-{version}",
        "skill_id": skill_id,
        "version": version,
        "type": "skill_version",
        "name": f"{skill_id} {version}",
        "directory": skill_id,
        "description": "d",
        "created_at": "2026-01-02T00:00:00Z",
    }


async def test_a_described_version_is_read_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """`latest` resolves to a concrete version, and each version is described once per
    process, so a warm conversation's loader and first message ask nothing."""
    monkeypatch.setattr(session_skills, "LATEST_VERSIONS", LatestVersionCache())
    monkeypatch.setattr(skill_loading, "_DESCRIBED", OrderedDict())
    latest, hits = ["1"], list[str]()

    def retrieve(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        hits.append(request.url.path)
        skill = {
            "id": match[1],
            "created_at": "2026-01-02T00:00:00Z",
            "display_title": match[1],
            "latest_version": latest[0],
            "source": "custom",
            "type": "skill",
            "updated_at": "2026-01-02T00:00:00Z",
        }
        return httpx.Response(200, json=skill)

    def listing(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        hits.append(request.url.path)
        rows = [_version(match[1], v) for v in ("2", "1")]
        return httpx.Response(200, json={"data": rows, "has_more": False})

    router = MARouter()
    router.add("GET", r"/v1/skills/([^/]+)", retrieve)
    router.add("GET", r"/v1/skills/([^/]+)/versions", listing)
    client = build_fake_anthropic(router.dispatch)
    scope = resource_scope(tenant_id=str(uuid.uuid4()))

    found = await fetch_loadable_skill(client, scope, "s0", "latest")
    assert (found.version, found.name) == ("1", "s0 1"), "latest is its concrete version"
    assert await fetch_loadable_skill(client, scope, "s0", "latest") == found
    assert await fetch_loadable_skill(client, scope, "s0", "1") == found
    assert len(hits) == 2, f"one lookup and one description: {hits}"
    assert (await fetch_loadable_skill(client, scope, "s0", "2")).name == "s0 2"
    assert len(hits) == 3, "another version is read once"


async def test_the_first_message_waits_only_so_long(monkeypatch: pytest.MonkeyPatch) -> None:
    """Past the wait the notice gives a count, not a hang."""

    async def hang(*_a: object) -> tuple[LoadableSkill, ...]:
        await asyncio.Event().wait()
        return ()

    monkeypatch.setattr(skill_loading, "fetch_loadable_skills", hang)
    scope = resource_scope(tenant_id=str(uuid.uuid4()))
    client = build_fake_anthropic(MARouter().dispatch)
    assert await fetch_loadable_skills_within(client, scope, [("s0", "1")], 0.01) is None


def test_a_query_ranks_name_matches_first() -> None:
    skills = (
        LoadableSkill("a", "1", "invoices", "Send monthly reports"),
        LoadableSkill("b", "1", "reports", "Build a weekly report"),
        LoadableSkill("c", "1", "slides", "Make a deck"),
    )
    found = search_loadable_skills(skills, "Reports")
    assert [s.skill_id for s in found] == ["b", "a"], "name twice, description once, no c"
    assert search_loadable_skills(skills, "spreadsheet") == ()


def test_with_nothing_dynamic_the_loader_is_not_looked_for(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Inert: no Dynamic value, no read of the agent's tools for the loader."""

    def reaches(*_a: object, **_k: object) -> bool:
        raise AssertionError("looked for the loader")

    monkeypatch.setattr(skill_loading, "loader_reaches", reaches)
    identity = SessionIdentity({"channel_skills": "on"})
    admission = cast(Admission, SimpleNamespace(identity=identity))
    assert session_identity(admission, None) is identity
    dynamic = SessionIdentity({"channel_skills": DYNAMIC})
    fields = dict(
        shared_owner=None, account_id=None, agent=None, toolset=None, daimon_rule_tools=()
    )
    with pytest.raises(AssertionError, match="looked for"):
        session_identity(cast(Admission, SimpleNamespace(identity=dynamic, **fields)), None)
