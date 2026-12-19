"""Opaque MA skill ids become bare, own-namespace display names — or stay ids."""

from __future__ import annotations

import uuid

import httpx
from anthropic import AsyncAnthropic
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER

from daimon.core.defaults.skills import resolve_custom_skill_titles
from daimon.testing.builders import skill_listed
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response


def _skill(*, id: str, display_title: str) -> dict[str, object]:
    return skill_listed(id=id, display_title=display_title).model_dump(mode="json")


async def test_resolve_custom_skill_titles_omits_another_tenants_skill() -> None:
    tenant_id = uuid.uuid4()
    other_tenant_id = uuid.uuid4()
    router = MARouter()
    router.add(
        "GET",
        r"/v1/skills",
        lambda _req, _m: list_response(
            [_skill(id="skill_theirs", display_title=f"{str(other_tenant_id)[:8]}-secret")]
        ),
    )
    agent = ma_agent(skills=[{"type": "custom", "skill_id": "skill_theirs", "version": "1"}])

    titles, _truncated = await resolve_custom_skill_titles(
        build_fake_anthropic(router.dispatch), agents=[agent], tenant_id=tenant_id
    )

    assert titles == {}, "a foreign tenant's title must never reach a rendered skill name"


async def test_titles_never_call_anthropic_for_a_catalog_skill_or_a_keyless_install() -> None:
    seen: list[str] = []

    def refuse(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(401, json={"error": {"type": "authentication_error"}})

    keyless = AsyncAnthropic(
        api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER,
        max_retries=0,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(refuse)),
    )
    own = ma_agent(skills=[{"type": "custom", "skill_id": "sh_skill_X", "version": "1"}])
    foreign = ma_agent(skills=[{"type": "custom", "skill_id": "skill_x", "version": "1"}])

    for agent in (own, foreign):
        assert await resolve_custom_skill_titles(
            keyless, agents=[agent], tenant_id=uuid.uuid4()
        ) == ({}, False)
    router = MARouter()
    assert await resolve_custom_skill_titles(
        build_fake_anthropic(router.dispatch), agents=[own], tenant_id=uuid.uuid4()
    ) == ({}, False), "a catalog skill is not at Anthropic, even on a keyed install"
    assert seen == []
