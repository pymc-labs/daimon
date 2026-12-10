"""What a Server history call's release reads again, and what its doors decide once (`_caller_facts`):
every field of the call's identity and every door the built server registers is classified."""

from __future__ import annotations

import importlib
from dataclasses import fields

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.server import create_mcp_app  # pyright: ignore[reportUnknownVariableType]
from daimon.adapters.mcp.tools._caller_facts import DOORS, IDENTITY_FIELDS, READ_AGAIN
from daimon.core.stores.domain import AccountIdentityRow
from daimon.data.store import RELEASE_INPUTS
from fastmcp import FastMCP
from mux.testing.drivers.anthropic.ma import build_stub_anthropic
from sqlalchemy.ext.asyncio import async_sessionmaker
from starlette.applications import Starlette
from starlette.routing import Route

from .harness import fully_configured_settings
from .test_demo_workspace_tool import IDENTITY_CHANGES, RELEASE_CHANGES


def test_every_identity_field_is_classified() -> None:
    """Each field of the call's identity, found from the dataclass, has its class and reason,
    and the table names no other. Each one read again is a column of the row `read_again`
    reads, and names an input of the release with a case in the release's case table (a
    copied read) and in ``IDENTITY_CHANGES`` (an add-on's read and a rename)."""
    assert set(IDENTITY_FIELDS) == {f.name for f in fields(AuthIdentity)}
    assert all(field.why for field in IDENTITY_FIELDS.values())
    assert READ_AGAIN, "the foreign mark at least"
    for name, field in IDENTITY_FIELDS.items():
        if name not in READ_AGAIN:
            assert field.release_input is None, name
            continue
        assert name in AccountIdentityRow.model_fields, name
        assert field.release_input in RELEASE_INPUTS, name
        assert RELEASE_CHANGES[field.release_input], name
        assert field.release_input in IDENTITY_CHANGES, name


def test_every_door_is_classified() -> None:
    """Each door of the server as `create_mcp_app` builds it (its HTTP middleware, the MCP
    route's own, the credential verifier and its MCP middleware), found from the built app,
    is in ``DOORS``, and the table names no other. A door decided again names the function
    that replays it."""
    app: Starlette = create_mcp_app(
        settings=fully_configured_settings(),
        sessionmaker=async_sessionmaker(),
        anthropic=build_stub_anthropic(),
    )
    mcp: FastMCP = app.state.mcp
    [route] = [r for r in app.routes if isinstance(r, Route) and r.path == "/mcp"]
    registered = {
        *(getattr(m.cls, "__name__", repr(m.cls)) for m in app.user_middleware),
        type(route.endpoint).__name__,
        type(mcp.auth).__name__,
        *(type(m).__name__ for m in mcp.middleware),
    }
    assert registered == set(DOORS)
    for name, door in DOORS.items():
        assert (door.kind == 1) == (door.replays is not None), name
        if door.replays is not None:
            module, _, function = door.replays.rpartition(".")
            assert callable(getattr(importlib.import_module(module), function)), name
