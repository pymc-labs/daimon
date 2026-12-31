"""Operator copy of native resources into another workspace; provider JSON in and out.

`anthropic.workspace_copy@1` serves a one-off operator move: reading a
deployment's agents, environments, skills and memory stores across tenants in
one workspace, and recreating them in another. Each instance is bound to one
client, so a move holds one for the source and one for the target. Scope is
supplied by the host's operator authorization.
"""

from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass
from json import JSONDecodeError
from typing import Protocol, cast

from anthropic import APIError, APIResponseValidationError, APIStatusError, AsyncAnthropic
from anthropic.types.beta.agent_create_params import AgentCreateParams
from anthropic.types.beta.agent_update_params import AgentUpdateParams
from anthropic.types.beta.environment_create_params import EnvironmentCreateParams
from anthropic.types.beta.environment_update_params import EnvironmentUpdateParams
from anthropic.types.beta.memory_store_create_params import MemoryStoreCreateParams
from anthropic.types.beta.memory_store_update_params import MemoryStoreUpdateParams
from pydantic import BaseModel, JsonValue

from mux.contracts.ids import Scope
from mux.drivers.anthropic.resources._errors import provider_call, provider_iter
from mux.drivers.anthropic.resources.skills import AnthropicSkillVersions
from mux.drivers.anthropic.transport import (
    classify_mutation_failure,
    mutation_client,
    retry_after_seconds,
)
from mux.errors import ScopeViolation
from mux.state.mutation_retry import MutationFailure

WORKSPACE_COPY_AUTHORIZATION = "workspace-move"

Json = dict[str, JsonValue]
Files = Sequence[tuple[str, bytes]]


@dataclass(frozen=True)
class MemoryStoreDeleteAttempt:
    """Evidence from one provider request, before any follow-up reads."""

    confirmed: bool
    transmission_confirmed: bool
    failure: MutationFailure | None = None
    retry_after_s: float | None = None
    in_use: bool = False


class WorkspaceCopy(Protocol):
    """anthropic.workspace_copy@1: reads and writes for an operator workspace move."""

    def agents(self, scope: Scope, *, include_archived: bool) -> AsyncIterator[Json]: ...
    async def agent(self, scope: Scope, agent_id: str) -> Json: ...
    async def create_agent(self, scope: Scope, payload: Mapping[str, JsonValue]) -> Json: ...
    async def update_agent(
        self, scope: Scope, agent_id: str, payload: Mapping[str, JsonValue]
    ) -> Json: ...
    async def archive_agent(self, scope: Scope, agent_id: str) -> None: ...
    def environments(self, scope: Scope, *, include_archived: bool) -> AsyncIterator[Json]: ...
    async def environment(self, scope: Scope, environment_id: str) -> Json: ...
    async def create_environment(self, scope: Scope, payload: Mapping[str, JsonValue]) -> Json: ...
    async def update_environment(
        self, scope: Scope, environment_id: str, payload: Mapping[str, JsonValue]
    ) -> Json: ...
    async def archive_environment(self, scope: Scope, environment_id: str) -> None: ...
    def skills(self, scope: Scope) -> AsyncIterator[Json]: ...
    async def skill(self, scope: Scope, skill_id: str) -> Json: ...
    def skill_versions(self, scope: Scope, skill_id: str) -> AsyncIterator[Json]: ...
    async def download_skill_version(
        self, scope: Scope, skill_id: str, version_id: str
    ) -> bytes: ...
    async def create_skill(self, scope: Scope, display_title: str | None, files: Files) -> Json: ...
    async def create_skill_version(self, scope: Scope, skill_id: str, files: Files) -> Json: ...
    def memory_stores(self, scope: Scope, *, include_archived: bool) -> AsyncIterator[Json]: ...
    async def memory_store(self, scope: Scope, store_id: str) -> Json: ...
    async def create_memory_store(self, scope: Scope, payload: Mapping[str, JsonValue]) -> Json: ...
    async def update_memory_store(
        self, scope: Scope, store_id: str, payload: Mapping[str, JsonValue]
    ) -> Json: ...
    async def delete_memory_store(
        self, scope: Scope, store_id: str
    ) -> MemoryStoreDeleteAttempt: ...
    def memories(self, scope: Scope, store_id: str) -> AsyncIterator[Json]: ...
    def memory_digests(self, scope: Scope, store_id: str) -> AsyncIterator[Json]: ...
    async def create_memory(self, scope: Scope, store_id: str, path: str, content: str) -> None: ...
    async def update_memory(
        self, scope: Scope, store_id: str, memory_id: str, content: str
    ) -> None: ...
    async def delete_memory(self, scope: Scope, store_id: str, memory_id: str) -> None: ...


def _json(item: BaseModel) -> Json:
    return cast(Json, item.model_dump(mode="json"))


def _files(files: Files) -> list[tuple[str, bytes, None]]:
    return [(name, content, None) for name, content in files]


class AnthropicWorkspaceCopy:
    """The SDK calls behind `WorkspaceCopy`, for one workspace's client."""

    def __init__(self, client: AsyncAnthropic) -> None:
        self._client = client

    def _authorize(self, scope: Scope) -> None:
        if not scope.is_platform or scope.authorization_id != WORKSPACE_COPY_AUTHORIZATION:
            raise ScopeViolation(
                "platform", "a workspace copy requires host operator authorization"
            )

    async def agents(self, scope: Scope, *, include_archived: bool) -> AsyncIterator[Json]:
        self._authorize(scope)
        listing = self._client.beta.agents.list(limit=100, include_archived=include_archived)
        async for item in provider_iter(listing):
            yield _json(item)

    async def agent(self, scope: Scope, agent_id: str) -> Json:
        self._authorize(scope)
        return _json(await provider_call(self._client.beta.agents.retrieve(agent_id)))

    async def create_agent(self, scope: Scope, payload: Mapping[str, JsonValue]) -> Json:
        self._authorize(scope)
        params = cast(AgentCreateParams, dict(payload))
        return _json(await provider_call(self._client.beta.agents.create(**params)))

    async def update_agent(
        self, scope: Scope, agent_id: str, payload: Mapping[str, JsonValue]
    ) -> Json:
        self._authorize(scope)
        params = cast(AgentUpdateParams, dict(payload))
        return _json(await provider_call(self._client.beta.agents.update(agent_id, **params)))

    async def archive_agent(self, scope: Scope, agent_id: str) -> None:
        self._authorize(scope)
        await provider_call(self._client.beta.agents.archive(agent_id))

    async def environments(self, scope: Scope, *, include_archived: bool) -> AsyncIterator[Json]:
        self._authorize(scope)
        listing = self._client.beta.environments.list(limit=100, include_archived=include_archived)
        async for item in provider_iter(listing):
            yield _json(item)

    async def environment(self, scope: Scope, environment_id: str) -> Json:
        self._authorize(scope)
        return _json(await provider_call(self._client.beta.environments.retrieve(environment_id)))

    async def create_environment(self, scope: Scope, payload: Mapping[str, JsonValue]) -> Json:
        self._authorize(scope)
        params = cast(EnvironmentCreateParams, dict(payload))
        return _json(await provider_call(self._client.beta.environments.create(**params)))

    async def update_environment(
        self, scope: Scope, environment_id: str, payload: Mapping[str, JsonValue]
    ) -> Json:
        self._authorize(scope)
        params = cast(EnvironmentUpdateParams, dict(payload))
        return _json(
            await provider_call(self._client.beta.environments.update(environment_id, **params))
        )

    async def archive_environment(self, scope: Scope, environment_id: str) -> None:
        self._authorize(scope)
        await provider_call(self._client.beta.environments.archive(environment_id))

    async def skills(self, scope: Scope) -> AsyncIterator[Json]:
        self._authorize(scope)
        async for item in provider_iter(self._client.beta.skills.list(limit=100)):
            yield _json(item)

    async def skill(self, scope: Scope, skill_id: str) -> Json:
        self._authorize(scope)
        return _json(await provider_call(self._client.beta.skills.retrieve(skill_id)))

    async def skill_versions(self, scope: Scope, skill_id: str) -> AsyncIterator[Json]:
        self._authorize(scope)
        async for item in provider_iter(self._client.beta.skills.versions.list(skill_id)):
            yield _json(item)

    async def download_skill_version(self, scope: Scope, skill_id: str, version_id: str) -> bytes:
        self._authorize(scope)
        chunks = AnthropicSkillVersions(self._client).download_by_id(scope, skill_id, version_id)
        return b"".join([chunk async for chunk in chunks])

    async def create_skill(self, scope: Scope, display_title: str | None, files: Files) -> Json:
        self._authorize(scope)
        created = await provider_call(
            self._client.beta.skills.create(display_title=display_title, files=_files(files))
        )
        return _json(created)

    async def create_skill_version(self, scope: Scope, skill_id: str, files: Files) -> Json:
        self._authorize(scope)
        created = await provider_call(
            self._client.beta.skills.versions.create(skill_id, files=_files(files))
        )
        return _json(created)

    async def memory_stores(self, scope: Scope, *, include_archived: bool) -> AsyncIterator[Json]:
        self._authorize(scope)
        listing = self._client.beta.memory_stores.list(limit=100, include_archived=include_archived)
        async for item in provider_iter(listing):
            yield _json(item)

    async def memory_store(self, scope: Scope, store_id: str) -> Json:
        self._authorize(scope)
        return _json(await provider_call(self._client.beta.memory_stores.retrieve(store_id)))

    async def create_memory_store(self, scope: Scope, payload: Mapping[str, JsonValue]) -> Json:
        self._authorize(scope)
        params = cast(MemoryStoreCreateParams, dict(payload))
        return _json(await provider_call(self._client.beta.memory_stores.create(**params)))

    async def update_memory_store(
        self, scope: Scope, store_id: str, payload: Mapping[str, JsonValue]
    ) -> Json:
        self._authorize(scope)
        params = cast(MemoryStoreUpdateParams, dict(payload))
        return _json(
            await provider_call(self._client.beta.memory_stores.update(store_id, **params))
        )

    async def delete_memory_store(self, scope: Scope, store_id: str) -> MemoryStoreDeleteAttempt:
        self._authorize(scope)
        client = mutation_client(self._client, single_attempt=True)
        try:
            answer = await client.beta.memory_stores.delete(store_id)
        except JSONDecodeError:
            # The SDK received a response, but its body did not confirm an ID.
            return MemoryStoreDeleteAttempt(confirmed=False, transmission_confirmed=True)
        except APIError as error:
            failure = classify_mutation_failure(error)
            replied = isinstance(error, APIStatusError)
            return MemoryStoreDeleteAttempt(
                confirmed=False,
                transmission_confirmed=isinstance(
                    error, (APIStatusError, APIResponseValidationError)
                ),
                failure=failure,
                retry_after_s=retry_after_seconds(error) if replied else None,
                in_use=replied
                and error.status_code in (400, 409)
                and "in use" in str(error).lower(),
            )
        return MemoryStoreDeleteAttempt(
            confirmed=(
                getattr(answer, "id", None) == store_id
                and getattr(answer, "type", None) == "memory_store_deleted"
            ),
            transmission_confirmed=True,
        )

    async def memories(self, scope: Scope, store_id: str) -> AsyncIterator[Json]:
        self._authorize(scope)
        listing = self._client.beta.memory_stores.memories.list(store_id, view="full", limit=20)
        async for item in provider_iter(listing):
            yield _json(item)

    async def memory_digests(self, scope: Scope, store_id: str) -> AsyncIterator[Json]:
        """Each memory's path and content hash, without its content: five times as many a page."""
        self._authorize(scope)
        listing = self._client.beta.memory_stores.memories.list(store_id, view="basic", limit=100)
        async for item in provider_iter(listing):
            yield _json(item)

    async def create_memory(self, scope: Scope, store_id: str, path: str, content: str) -> None:
        self._authorize(scope)
        await provider_call(
            self._client.beta.memory_stores.memories.create(store_id, path=path, content=content)
        )

    async def update_memory(
        self, scope: Scope, store_id: str, memory_id: str, content: str
    ) -> None:
        self._authorize(scope)
        await provider_call(
            self._client.beta.memory_stores.memories.update(
                memory_id, memory_store_id=store_id, content=content
            )
        )

    async def delete_memory(self, scope: Scope, store_id: str, memory_id: str) -> None:
        self._authorize(scope)
        await provider_call(
            self._client.beta.memory_stores.memories.delete(memory_id, memory_store_id=store_id)
        )
