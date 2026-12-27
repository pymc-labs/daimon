"""Full workspace enumeration preserves the SDK paginator and native snapshot."""

import httpx
import pytest
from anthropic import APIResponseValidationError, NotFoundError
from mux.contracts.ids import Scope
from mux.drivers.anthropic import AnthropicManagedAgents
from mux.drivers.anthropic.resources._authorization import ResourceAuthorization
from mux.drivers.anthropic.sessions_lifecycle import AnthropicSessions, SessionWalk
from mux.errors import ProviderError, ScopeViolation
from mux.testing.drivers.anthropic.ma_models import ma_session
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport

SCOPE = Scope(
    tenant_id="tenant", account_id="account", principal_id="host", authorization_id="auth"
)


@pytest.mark.parametrize(
    "empty,cursor", [(False, "next"), (True, "next"), (False, ""), (False, None)]
)
async def test_walk_matches_sdk_requests_and_terminal_rules(
    empty: bool, cursor: str | None
) -> None:
    first = [] if empty else [ma_session(id="sess_1").model_dump(mode="json")]
    if first:
        first[0]["future_field"] = {"kept": True}
    second = [
        ma_session(id="sess_2", metadata={"daimon_tenant": "another"}).model_dump(mode="json")
    ]
    old, new = ScriptedTransport(), ScriptedTransport()
    for transport in (old, new):
        transport.queue(
            ScriptedReply(
                "GET",
                "/v1/sessions",
                httpx.Response(
                    200,
                    json={
                        "data": first,
                        "next_page": cursor,
                        "prev_page": None,
                    },
                ),
            )
        )
        if not empty and cursor:
            transport.queue(
                ScriptedReply(
                    "GET",
                    "/v1/sessions",
                    httpx.Response(
                        200,
                        json={
                            "data": second,
                            "next_page": None,
                            "prev_page": None,
                        },
                    ),
                )
            )
    scope = Scope.platform(reason="workspace-wide billing sweep", authorization_id="billing")
    async with old.client() as legacy, new.client() as client:
        expected = [
            item.model_dump(mode="json", exclude_unset=True)
            async for item in legacy.beta.sessions.list()
        ]
        backend = AnthropicManagedAgents(client, account_scope_id="org")
        port = backend.extension(SessionWalk, namespace="anthropic.session_walk", version=1)
        actual = [item.native async for item in port.walk(scope)]
        assert actual == expected
    old.assert_consumed()
    new.assert_consumed()
    assert old.requests == new.requests


async def test_walk_rejects_scope_before_io_and_filters_tenant_results() -> None:
    transport = ScriptedTransport()
    async with transport.client() as client:
        port = AnthropicSessions(client, "org", ResourceAuthorization(SCOPE))
        with pytest.raises(ScopeViolation):
            _ = [item async for item in port.walk(SCOPE.model_copy(update={"tenant_id": "other"}))]
    assert not transport.requests
    transport.queue(
        ScriptedReply(
            "GET",
            "/v1/sessions",
            httpx.Response(
                200,
                json={
                    "data": [
                        ma_session(id="allowed").model_dump(mode="json"),
                        ma_session(id="ungranted").model_dump(mode="json"),
                        ma_session(id="foreign", metadata={"daimon_tenant": "other"}).model_dump(
                            mode="json"
                        ),
                    ],
                    "next_page": None,
                    "prev_page": None,
                },
            ),
        )
    )
    async with transport.client() as client:
        port = AnthropicSessions(
            client,
            "org",
            ResourceAuthorization(
                SCOPE,
                frozenset({("session", "allowed"), ("session", "foreign")}),
            ),
        )
        assert [item.ref.id async for item in port.walk(SCOPE)] == ["allowed"]
    transport.assert_consumed()


async def test_walk_normalizes_sdk_error_without_an_extra_lookup() -> None:
    transport = ScriptedTransport()
    transport.queue(
        ScriptedReply(
            "GET",
            "/v1/sessions",
            httpx.Response(
                404,
                json={
                    "error": {"type": "not_found_error", "message": "gone"},
                },
            ),
        )
    )
    async with transport.client() as client:
        port = AnthropicSessions(client, "org", ResourceAuthorization(SCOPE))
        with pytest.raises(ProviderError) as error:
            _ = [item async for item in port.walk(SCOPE)]
        assert isinstance(error.value.__cause__, NotFoundError)
    transport.assert_consumed()


def _page(sessions: list[dict[str, object]], next_page: str | None) -> httpx.Response:
    return httpx.Response(200, json={"data": sessions, "next_page": next_page, "prev_page": None})


def _wire(**kwargs: object) -> dict[str, object]:
    return ma_session(**kwargs).model_dump(mode="json")  # pyright: ignore[reportArgumentType]


async def test_live_vault_ids_reads_every_page_and_keeps_only_unarchived_visible_vaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from anthropic.types.beta import BetaManagedAgentsSession

    def forbidden(*args: object, **kwargs: object) -> None:
        raise AssertionError("the page was built into full SDK objects")

    monkeypatch.setattr(BetaManagedAgentsSession, "model_validate", forbidden)
    monkeypatch.setattr(BetaManagedAgentsSession, "construct", forbidden)
    first = _wire(id="a", vault_ids=["v_a1", "v_a2"])
    first["future_field"] = {"kept": True}
    archived = _wire(id="b", vault_ids=["v_archived"])
    archived["archived_at"] = "2026-06-29T00:00:00Z"
    foreign = _wire(id="c", vault_ids=["v_foreign"], metadata={"daimon_tenant": "other"})
    ungranted = _wire(id="d", vault_ids=["v_ungranted"])
    none_mounted = _wire(id="e", vault_ids=[])
    late = _wire(id="f", vault_ids=["v_f"])
    transport = ScriptedTransport()
    transport.queue(
        ScriptedReply(
            "GET",
            "/v1/sessions",
            _page([first, archived, foreign, ungranted, none_mounted], "cursor-2"),
        )
    )
    transport.queue(ScriptedReply("GET", "/v1/sessions", _page([late], None)))
    granted = frozenset({("session", "a"), ("session", "c"), ("session", "e"), ("session", "f")})
    async with transport.client() as client:
        port = AnthropicSessions(client, "org", ResourceAuthorization(SCOPE, granted))
        ids = [vault_id async for vault_id in port.live_vault_ids(SCOPE)]
    assert ids == ["v_a1", "v_a2", "v_f"]
    transport.assert_consumed()
    first_query, second_query = (dict(r.query) for r in transport.requests)
    assert first_query["include_archived"] == "false"
    assert first_query["limit"] == "100"
    assert "page" not in first_query
    assert second_query["page"] == "cursor-2"
    assert transport.requests[0].path == "/v1/sessions"


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"not json",
        b'{"next_page": null}',
        b'{"data": [{"id": "s", "archived_at": null, "metadata": {}, "vault_ids": ["v_1"]}], "next_page": ""}',
        b'{"data": {"id": "s"}, "next_page": null}',
        b'{"data": [{"archived_at": null, "metadata": {}, "vault_ids": ["v_1"]}], "next_page": null}',
        b'{"data": [{"id": "s", "metadata": {}, "vault_ids": ["v_1"]}], "next_page": null}',
        b'{"data": [{"id": "s", "archived_at": null, "vault_ids": ["v_1"]}], "next_page": null}',
        b'{"data": [{"id": "s", "archived_at": null, "metadata": {}}], "next_page": null}',
        b'{"data": [{"id": "s", "archived_at": null, "metadata": {}, "vault_ids": null}], "next_page": null}',
        b'{"data": [{"id": "s", "archived_at": null, "metadata": null, "vault_ids": ["v_1"]}], "next_page": null}',
        b'{"data": [{"id": "s", "archived_at": "", "metadata": {}, "vault_ids": ["v_1"]}], "next_page": null}',
        b'{"data": [{"id": "s", "archived_at": "false", "metadata": {}, "vault_ids": ["v_1"]}], "next_page": null}',
        b'{"data": [{"id": "s", "archived_at": 0, "metadata": {}, "vault_ids": ["v_1"]}], "next_page": null}',
        b'{"data": [{"id": "s", "archived_at": null, "metadata": {}, "vault_ids": "v_1"}], "next_page": null}',
    ],
)
async def test_live_vault_ids_raises_on_an_unreadable_page(body: bytes) -> None:
    transport = ScriptedTransport()
    transport.queue(
        ScriptedReply(
            "GET",
            "/v1/sessions",
            httpx.Response(200, content=body, headers={"content-type": "application/json"}),
        )
    )
    async with transport.client() as client:
        port = AnthropicSessions(client, "org", ResourceAuthorization(SCOPE))
        with pytest.raises(ProviderError) as error:
            _ = [vault_id async for vault_id in port.live_vault_ids(SCOPE)]
    assert isinstance(error.value.__cause__, APIResponseValidationError)
    assert "not json" not in repr(error.value.__cause__.__dict__)
    transport.assert_consumed()


@pytest.mark.parametrize("pages", [1, 2])
async def test_live_vault_ids_ends_on_a_last_page_without_next_page(pages: int) -> None:
    """The API leaves a cursor out when there is none: `prev_page` first, `next_page` last."""
    bodies: list[dict[str, object]] = [
        {"data": [_wire(id=f"s{n}", vault_ids=[f"v_{n}"])]} for n in range(pages)
    ]
    for n, body in enumerate(bodies):
        if n:
            body["prev_page"] = f"cursor-{n - 1}"
        if n < pages - 1:
            body["next_page"] = f"cursor-{n + 1}"
    transport = ScriptedTransport()
    for body in bodies:
        transport.queue(ScriptedReply("GET", "/v1/sessions", httpx.Response(200, json=body)))
    granted = frozenset({("session", f"s{n}") for n in range(pages)})
    async with transport.client() as client:
        port = AnthropicSessions(client, "org", ResourceAuthorization(SCOPE, granted))
        ids = [vault_id async for vault_id in port.live_vault_ids(SCOPE)]
    assert ids == [f"v_{n}" for n in range(pages)], "every page is read, and the walk ends"
    transport.assert_consumed()


async def test_live_vault_ids_raises_on_a_repeated_cursor() -> None:
    transport = ScriptedTransport()
    for _ in range(2):
        transport.queue(
            ScriptedReply(
                "GET",
                "/v1/sessions",
                _page([_wire(id="a", vault_ids=["v_a"])], "same"),
            )
        )
    async with transport.client() as client:
        port = AnthropicSessions(
            client, "org", ResourceAuthorization(SCOPE, frozenset({("session", "a")}))
        )
        with pytest.raises(ProviderError) as error:
            _ = [vault_id async for vault_id in port.live_vault_ids(SCOPE)]
    assert isinstance(error.value.__cause__, APIResponseValidationError)
    transport.assert_consumed()


async def test_live_vault_ids_retries_like_the_sdk_list() -> None:
    transport = ScriptedTransport()
    for status in (429, 500):
        transport.queue(
            ScriptedReply(
                "GET",
                "/v1/sessions",
                httpx.Response(
                    status,
                    json={"error": {"type": "api_error", "message": "x"}},
                    headers={"retry-after-ms": "1"},
                ),
            )
        )
    transport.queue(
        ScriptedReply("GET", "/v1/sessions", _page([_wire(id="a", vault_ids=["v"])], None))
    )
    async with transport.client(max_retries=2) as client:
        port = AnthropicSessions(
            client, "org", ResourceAuthorization(SCOPE, frozenset({("session", "a")}))
        )
        assert [v async for v in port.live_vault_ids(SCOPE)] == ["v"]
    transport.assert_consumed()
    assert len(transport.requests) == 3


async def test_live_vault_ids_normalizes_sdk_error_and_does_not_end_quietly() -> None:
    transport = ScriptedTransport()
    transport.queue(
        ScriptedReply(
            "GET",
            "/v1/sessions",
            _page([_wire(id="a", vault_ids=["v_a"])], "cursor-2"),
        )
    )
    transport.queue(
        ScriptedReply(
            "GET",
            "/v1/sessions",
            httpx.Response(404, json={"error": {"type": "not_found_error", "message": "gone"}}),
        )
    )
    seen: list[str] = []
    async with transport.client() as client:
        port = AnthropicSessions(
            client, "org", ResourceAuthorization(SCOPE, frozenset({("session", "a")}))
        )
        with pytest.raises(ProviderError) as error:
            async for vault_id in port.live_vault_ids(SCOPE):
                seen.append(vault_id)
        assert isinstance(error.value.__cause__, NotFoundError)
    assert seen == ["v_a"]
    transport.assert_consumed()


async def test_live_vault_ids_rejects_scope_before_io() -> None:
    transport = ScriptedTransport()
    async with transport.client() as client:
        port = AnthropicSessions(client, "org", ResourceAuthorization(SCOPE))
        with pytest.raises(ScopeViolation):
            _ = [
                v
                async for v in port.live_vault_ids(SCOPE.model_copy(update={"tenant_id": "other"}))
            ]
    assert not transport.requests
