"""The workspace's one company page key, as the posts copy reads it: through the real key
home and the real store (`key_home.workspace_page_key`, `history_copy.company_page_key`).
Keys are saved as an admin saves them (`space_keys.save_shared_key`); nothing calls
LinkedIn."""

from __future__ import annotations

import ast
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from daimon.core._models import Space
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.history_copy import PageKey, company_page_key
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import space_keys
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.spaces import named_space_id, put_named_spaces, workspace_space_id
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

TOKEN = "a" * 40
OTHER = "b" * 40
PAGE = "urn:li:organization:5001"


async def _workspace(
    session: AsyncSession, names: tuple[str, ...] = ("north", "south")
) -> uuid.UUID:
    """A workspace with its own Space and the Spaces its policy names."""
    tenant = (await make_tenant(session)).id
    session.add(Space(id=workspace_space_id(tenant), tenant_id=tenant, kind="workspace", label="workspace"))  # fmt: skip
    await _name(session, tenant, names)
    return tenant


async def _name(session: AsyncSession, tenant: uuid.UUID, names: tuple[str, ...]) -> None:
    ids = {n: str(740000000000000100 + i) for i, n in enumerate(("north", "south"))}
    policy = from_yaml_spaces({n: {"member_roles": [ids[n]], "rooms": [ids[n]]} for n in names})
    await set_access_policy(
        session, tenant_id=tenant, policy=TenantAccessPolicy.model_validate(policy)
    )
    await put_named_spaces(session, tenant_id=tenant, rooms={n: (ids[n],) for n in names})
    await session.flush()


def _space(tenant: uuid.UUID, where: str) -> uuid.UUID:
    return workspace_space_id(tenant) if where == "workspace" else named_space_id(tenant, where)


async def _save(
    session: AsyncSession,
    tenant: uuid.UUID,
    where: str,
    integration: str = "linkedin",
    **values: Any,
) -> None:
    await space_keys.save_shared_key(
        session,
        tenant_id=tenant,
        space_id=_space(tenant, where),
        integration=integration,
        values={"organization": "5001", "access_token": TOKEN} | values,
    )
    await session.flush()


async def test_the_workspace_s_key_else_the_one_space_s_else_none(db_session: AsyncSession) -> None:
    """No key is `no_key`; the one Space's key is the page's; keys for one page in two
    Spaces are one page, read from the Space with the lowest id; keys for two pages are
    `two_pages`, unless the workspace's own Space holds one, which is always the one."""
    tenant = await _workspace(db_session)
    assert await company_page_key(db_session, tenant) == "no_key"
    await _save(db_session, tenant, "north", expires_at=1_900_000_000)
    assert await company_page_key(db_session, tenant) == PageKey(
        PAGE, TOKEN, datetime.fromtimestamp(1_900_000_000, UTC)
    )
    await _save(db_session, tenant, "south", organization="urn:li:organization:5001", access_token=OTHER)  # fmt: skip
    first = min(("north", "south"), key=lambda w: _space(tenant, w))
    found = await company_page_key(db_session, tenant)
    assert isinstance(found, PageKey) and found.organization == PAGE
    assert found.token == (TOKEN if first == "north" else OTHER)
    await _save(db_session, tenant, "south", organization="6002")
    assert await company_page_key(db_session, tenant) == "two_pages"
    await _save(db_session, tenant, "workspace", organization="7003", access_token=OTHER)
    assert await company_page_key(db_session, tenant) == PageKey("urn:li:organization:7003", OTHER)  # fmt: skip


async def test_only_linkedin_keys_of_live_spaces_of_this_workspace_are_read(
    db_session: AsyncSession,
) -> None:
    """Another integration's key, another workspace's LinkedIn key, and the key of a Space
    the access policy no longer names are never read."""
    tenant, other = await _workspace(db_session), await _workspace(db_session)
    await _save(db_session, tenant, "north", integration="dub")
    await _save(db_session, other, "north")
    assert await company_page_key(db_session, tenant) == "no_key"
    await _save(db_session, tenant, "south")
    await _save(db_session, tenant, "north", organization="6002")
    assert await company_page_key(db_session, tenant) == "two_pages"
    await _name(db_session, tenant, ("south",))
    assert await company_page_key(db_session, tenant) == PageKey(PAGE, TOKEN)


@pytest.mark.parametrize(
    "values",
    [
        {"organization": "acme"},
        {"organization": None},
        {
            "access_token": None,
            "client_id": "cid0123",
            "client_secret": "s" * 20,
            "refresh_token": TOKEN,
        },  # fmt: skip
        {"access_token": "short"},
        {"access_token": f"{TOKEN} x"},
        {"expires_at": "soon"},
        {"expires_at": True},
        {"expires_at": float("nan")},
        {"expires_at": 1e300},
    ],
    ids=[
        "not-a-page",
        "no-page",
        "grant-only",
        "short",
        "spaced",
        "odd-expiry",
        "true-expiry",
        "nan-expiry",
        "far-expiry",
    ],  # fmt: skip
)
async def test_a_key_the_copy_can_t_use_needs_connecting_again(
    db_session: AsyncSession, values: dict[str, Any]
) -> None:
    tenant = await _workspace(db_session)
    await _save(db_session, tenant, "north", **values)
    assert await company_page_key(db_session, tenant) == "sign_in"


#: Every module that reads which company page a saved LinkedIn key is for, and the one
#: module that holds the rule.
PAGE_READERS = {
    "daimon.core.history_copy",
    "daimon.core.key_home",
    "daimon.adapters.mcp.tools.integrations.linkedin.auth",
}
PAGE_RULE = "daimon.core.token_renewal"


def test_a_key_s_page_has_one_reader() -> None:
    """Found from the code: a key's page is read by `token_renewal.linkedin_page` alone,
    which the copy's key read, the key home's page count and the LinkedIn integration call,
    and no other module parses a company page's URN."""
    root = Path(__file__).parents[3] / "packages"
    readers: set[str] = set()
    parsers: set[str] = set()
    for path in sorted(root.rglob("daimon/**/*.py")):
        parts = path.relative_to(root).with_suffix("").parts
        if "tests" in parts:
            continue
        module = ".".join(parts[parts.index("daimon") :])
        source = path.read_text()
        if "linkedin_page" not in source and "urn:li:organization" not in source:
            continue
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.Attribute | ast.Name | ast.ImportFrom):
                names = (
                    [node.attr] if isinstance(node, ast.Attribute)
                    else [node.id] if isinstance(node, ast.Name)
                    else [a.name for a in node.names]
                )  # fmt: skip
                if "linkedin_page" in names and module != PAGE_RULE:
                    readers.add(module)
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "compile"
                and any(
                    isinstance(a, ast.Constant) and "urn:li:organization" in str(a.value)
                    for a in node.args
                )
            ):
                parsers.add(module)
    assert readers == PAGE_READERS
    assert parsers == {PAGE_RULE}
