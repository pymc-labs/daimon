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
from anthropic.types.beta import BetaManagedAgentsCustomSkill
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
    monkeypatch.setattr(skill_loading, "_DESCRIBED", OrderedDict[object, object]())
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
    # An agent can name a version by its id, under either prefix.
    for named in ("v-s0-2", "skver_v-s0-2"):
        by_id = await fetch_loadable_skill(client, scope, "s0", named)
        assert (by_id.version, by_id.name) == ("2", "s0 2"), named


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
    assert [s.skill_id for s in search_loadable_skills(skills, "a rep")] == ["b", "a"], "prefix"
    assert search_loadable_skills(skills, "a port") == (), "words, not any letters in them"


def test_the_loader_is_looked_for_only_by_the_values_a_session_uses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Inert: nothing Dynamic in the values a session is built with, no read of the agent's
    tools. A live session recorded Dynamic keeps its loader after its place turns On, so it
    is not replaced; one recorded On is not looked up for its place's Dynamic."""
    looked: list[bool] = []

    def reaches(*_a: object, **_k: object) -> bool:
        looked.append(True)
        return True

    monkeypatch.setattr(skill_loading, "loader_reaches", reaches)
    fields = dict(
        shared_owner=None, account_id=None, agent=None, toolset=None, daimon_rule_tools=()
    )

    def admission(value: str) -> Admission:
        identity = SessionIdentity({"channel_skills": value})
        return cast(Admission, SimpleNamespace(identity=identity, **fields))

    on, dynamic = admission("on"), admission(DYNAMIC)
    assert session_identity(on, None) is on.identity and not looked, "nothing Dynamic"
    assert session_identity(dynamic, None, admission("on").identity).loads_skills is False
    assert not looked, "recorded On: not looked for"
    kept = session_identity(on, None, dynamic.identity)
    channel = BetaManagedAgentsCustomSkill(type="custom", skill_id="skill_c", version="1")
    assert kept.loadable_skills((), (channel,), frozenset()) == (channel,), "still loadable"
    assert kept == session_identity(dynamic, None), "as it was created: no replacement"


def test_a_download_link_names_one_skill_version_for_fifteen_minutes() -> None:
    """The token carries the caller's scope, the skill and its concrete version; it opens
    for 15 minutes and for nobody holding another secret or a changed token."""
    from datetime import UTC, datetime, timedelta

    now = datetime(2026, 1, 1, tzinfo=UTC)
    scope = resource_scope(tenant_id="t", account_id="a")
    token = skill_loading.mint_skill_files_token(
        "k" * 32, scope, LoadableSkill("s", "3", "n", ""), now=now
    )

    def opens(secret: str, at: timedelta) -> skill_loading.SkillFilesGrant | None:
        return skill_loading.verify_skill_files_token(secret, token, now=now + at)

    grant = opens("k" * 32, timedelta(minutes=14))
    assert grant == skill_loading.SkillFilesGrant(scope, "s", "3"), "what it names"
    assert opens("k" * 32, timedelta(minutes=15)) is None, "expired"
    assert opens("j" * 32, timedelta()) is None, "another secret"


def test_packed_files_unpack_to_the_same_files() -> None:
    import io
    import tarfile

    files = {"SKILL.md": b"# x", "assets/logo.png": b"\x89PNG\xff", "run.sh": b"#!/bin/sh\n"}
    packed = skill_loading.pack_skill_files(files)
    with tarfile.open(fileobj=io.BytesIO(packed), mode="r:gz") as tar:
        got = {m.name: (tar.extractfile(m) or io.BytesIO()).read() for m in tar.getmembers()}
        modes = {m.name: m.mode for m in tar.getmembers()}
    assert got == files, "each file at its path"
    assert modes == {"SKILL.md": 0o644, "assets/logo.png": 0o644, "run.sh": 0o755}, "scripts run"


def test_a_provider_conversation_records_values_off_their_default_and_reads_none_as_on() -> None:
    """What a Gemini or OpenAI conversation started with is kept until /new: one at all On
    records only that it carries the platform's skills and reads back as all On; one with a
    value Off records it; one made before it carried them reads back as going without."""
    carries = {skill_loading.CARRIES_REF: "1"}
    on = skill_loading.loader_refs(SessionIdentity({"channel_skills": "on"}), (), downloads=False)
    assert on == carries, "every value at its default: only the platform's skills recorded"
    assert skill_loading.recorded_identity(on) == SessionIdentity(), "read as every value On"
    off = SessionIdentity({"platform_skills": "off"})
    refs = skill_loading.loader_refs(off, (), downloads=False)
    assert skill_loading.recorded_identity(refs) == off, "kept Off"
    unread = SessionIdentity({"platform_prompt": "off"}, carries_platform=False)
    assert skill_loading.loader_refs(unread, (), downloads=False) == {}, "only what it reads"
    before = skill_loading.recorded_identity({})
    assert before == SessionIdentity(carries_platform=False), "made before: goes without"


def test_a_provider_conversation_can_read_and_use_identity_with_a_retired_key() -> None:
    identity = skill_loading.recorded_identity(
        {"identity_features": '[["platform_skills","off"],["no_such_feature","x"]]'}
    )

    assert skill_loading.loader_refs(identity, (), downloads=False) == {
        "identity_features": '[["platform_skills", "off"]]'
    }
    assert identity.values == {"platform_skills": "off"}
    assert identity.carries_platform is False
