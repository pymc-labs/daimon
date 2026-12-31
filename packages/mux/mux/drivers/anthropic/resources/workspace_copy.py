"""Operator copy of native resources into another workspace; provider JSON in and out.

`anthropic.workspace_copy@1` serves a one-off operator move: reading a
deployment's agents, environments, skills and memory stores across tenants in
one workspace, and recreating them in another. Each instance is bound to one
client, so a move holds one for the source and one for the target. Scope is
supplied by the host's operator authorization.
"""

import json
import re
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal, Protocol, cast

from anthropic import (
    APIError,
    APIResponseValidationError,
    APIStatusError,
    AsyncAnthropic,
    NotFoundError,
    omit,
)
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
_MAX_LIST_PAGES = 1000
_ARCHIVED_AT: Final = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?"
    r"(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)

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


@dataclass(frozen=True)
class MemoryStoreRead:
    """What one read of one store proved. Unknown proves nothing."""

    state: Literal["found", "absent", "unknown"]
    store: Json | None = None
    wrong_id: bool = False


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
    async def read_memory_store(self, scope: Scope, store_id: str) -> MemoryStoreRead: ...
    async def list_memory_stores(
        self, scope: Scope, *, include_archived: bool
    ) -> tuple[Json, ...] | None: ...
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


def _no_repeats(pairs: list[tuple[str, object]]) -> dict[str, object]:
    out: dict[str, object] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("repeated key")
        out[key] = value
    return out


def _no_constant(name: str) -> object:
    raise ValueError(name)


def _reply(content: bytes) -> object | None:
    """The one reading of a reply's bytes, or None when they have none or more than one."""
    try:
        return json.loads(
            content.decode("utf-8"), object_pairs_hook=_no_repeats, parse_constant=_no_constant
        )
    except (ValueError, RecursionError):
        return None


def _store_evidence(body: object) -> Json | None:
    if not isinstance(body, dict):
        return None
    store = cast(Json, body)
    store_id = store.get("id")
    if (
        "error" in store
        or store.get("type") != "memory_store"
        or not isinstance(store_id, str)
        or not store_id
    ):
        return None
    archived = store.get("archived_at")
    if archived is not None:
        if not isinstance(archived, str) or _ARCHIVED_AT.fullmatch(archived) is None:
            return None
        try:
            datetime.fromisoformat(archived)
        except ValueError:
            return None
    metadata = store.get("metadata")
    if metadata is not None and (
        not isinstance(metadata, dict)
        or any(
            not isinstance(key, str) or not isinstance(value, str)
            for key, value in cast(dict[object, object], metadata).items()
        )
    ):
        return None
    return store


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

    def _evidence_client(self) -> AsyncAnthropic:
        return mutation_client(self._client, single_attempt=True)

    async def read_memory_store(self, scope: Scope, store_id: str) -> MemoryStoreRead:
        self._authorize(scope)
        try:
            raw = await self._evidence_client().beta.memory_stores.with_raw_response.retrieve(
                store_id
            )
            response = raw.http_response
            if response.status_code != 200 or response.history:
                return MemoryStoreRead("unknown")
            store = _store_evidence(_reply(response.content))
            if store is not None:
                if store["id"] == store_id:
                    return MemoryStoreRead("found", store=store)
                return MemoryStoreRead("unknown", wrong_id=True)
        except NotFoundError as error:
            response = error.response
            if response.status_code == 404 and not response.history:
                body = _reply(response.content)
                if isinstance(body, dict):
                    envelope = cast(Json, body)
                    detail = envelope.get("error")
                    if (
                        envelope.get("type") == "error"
                        and isinstance(detail, dict)
                        and detail.get("type") == "not_found_error"
                    ):
                        return MemoryStoreRead("absent")
        except Exception:
            return MemoryStoreRead("unknown")
        return MemoryStoreRead("unknown")

    async def list_memory_stores(
        self, scope: Scope, *, include_archived: bool
    ) -> tuple[Json, ...] | None:
        self._authorize(scope)
        seen: set[str] = set()
        cursor: str | None = None
        stores: dict[str, Json] = {}
        try:
            client = self._evidence_client()
            for _ in range(_MAX_LIST_PAGES):
                raw = await client.beta.memory_stores.with_raw_response.list(
                    limit=100,
                    include_archived=include_archived,
                    page=cursor if cursor is not None else omit,
                )
                response = raw.http_response
                if response.status_code != 200 or response.history:
                    return None
                body = _reply(response.content)
                if not isinstance(body, dict):
                    return None
                page = cast(Json, body)
                if "error" in page or page.get("type") == "error":
                    return None
                data = page.get("data")
                has_more = page.get("has_more")
                if type(data) is not list or ("has_more" in page and type(has_more) is not bool):
                    return None
                for item in data:
                    store = _store_evidence(item)
                    if store is None:
                        return None
                    if stores.setdefault(cast(str, store["id"]), store) != store:
                        return None
                next_cursor = page.get("next_page")
                if next_cursor is None:
                    return None if has_more is True else tuple(stores.values())
                if (
                    has_more is False
                    or not isinstance(next_cursor, str)
                    or not next_cursor
                    or next_cursor != next_cursor.strip()
                    or next_cursor in seen
                ):
                    return None
                seen.add(next_cursor)
                cursor = next_cursor
        except Exception:
            return None
        return None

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
        try:
            client = self._evidence_client()
            raw = await client.beta.memory_stores.with_raw_response.delete(store_id)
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
        except Exception:
            return MemoryStoreDeleteAttempt(confirmed=False, transmission_confirmed=False)
        response = raw.http_response
        body = _reply(response.content)
        answer = cast(Json, body) if isinstance(body, dict) else None
        return MemoryStoreDeleteAttempt(
            confirmed=(
                response.status_code == 200
                and not response.history
                and answer is not None
                and "error" not in answer
                and answer.get("id") == store_id
                and answer.get("type") == "memory_store_deleted"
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
