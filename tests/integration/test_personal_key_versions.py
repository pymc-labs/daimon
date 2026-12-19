"""Run both application versions against one disposable registry."""

from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
import sys
import tarfile
from pathlib import Path
from secrets import token_urlsafe

_ROOT = Path(__file__).resolve().parents[2]


def _previous_tree(destination: Path) -> None:
    revision = subprocess.run(
        ["git", "rev-parse", "--verify", "pkey-base"],
        cwd=_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if revision.returncode == 0:
        parent = revision.stdout.strip()
    else:
        # CI has the branch history, while the development tag is local.
        parent = subprocess.check_output(
            [
                "git",
                "log",
                "-1",
                "--format=%P",
                "-Sdef is_personal_read_row",
                "HEAD",
                "--",
                "packages/core/daimon/core/stores/domain.py",
            ],
            cwd=_ROOT,
            text=True,
        ).split()[0]
    destination.mkdir()
    with subprocess.Popen(
        ["git", "archive", parent],
        cwd=_ROOT,
        stdout=subprocess.PIPE,
    ) as archive:
        assert archive.stdout is not None
        with tarfile.open(fileobj=archive.stdout, mode="r|") as files:
            files.extractall(destination, filter="data")
        assert archive.wait(timeout=3) == 0


async def _run(tree: Path, phase: str, values: dict) -> dict:
    paths = [
        tree / "packages" / name
        for name in ("core", "door", "testing", "mux", "adapters/cli", "adapters/mcp")
    ]
    environment = {
        name: value for name, value in os.environ.items() if not name.startswith("DAIMON_")
    }
    environment["PYTHONPATH"] = os.pathsep.join(map(str, paths))
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        str(Path(__file__).resolve()),
        phase,
        cwd=tree,
        env=environment,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(25):
            output, errors = await process.communicate(json.dumps(values).encode())
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    if process.returncode != 0:
        # Keep the location and exception type while excluding exception messages and inputs.
        frames = re.findall(rb'File "[^"\n]*/([^"/\n]+)", line (\d+)', errors)
        location = b":".join(frames[-1]).decode() if frames else "unknown location"
        error_types = re.findall(rb"^([a-zA-Z_.]+(?:Error|Exception))(?::|$)", errors, re.M)
        error_type = error_types[-1].decode() if error_types else "unknown error"
        raise AssertionError(f"credential compatibility {phase}: {location}: {error_type}")
    diagnostic_output, _, response = output.rstrip(b"\n").rpartition(b"\n")
    result = json.loads(response)
    for key in (*values.get("controls", {}).values(), values.get("token")):
        if key is not None:
            assert key.encode() not in errors + diagnostic_output
            assert key.split(".")[1].encode() not in errors + diagnostic_output
    return result


async def test_old_verifiers_cannot_accept_a_new_personal_key_as_cli(tmp_path, db_schema, db_clean):
    old = tmp_path / "previous"
    _previous_tree(old)
    values = {
        "database": os.environ["DAIMON_DATABASE__TEST_URL"],
        "schema": db_schema,
        "secret": token_urlsafe(32),
    }
    values.update(await _run(old, "seed", values))
    values.update(await _run(_ROOT, "issue", values))
    for tree in (old, _ROOT):
        observed = await _run(tree, "check", values)
        assert observed.pop("controls") == {
            "cli": True,
            "coding": True,
            "operator": True,
            "internal": True,
        }
        assert observed.pop("ordinary") == [False, False], (
            "ordinary verification admitted the issued key"
        )
        assert observed == {
            "http": [401, 401, 401, 401, 404, 503, 401, 401],
            "reserved_empty": True,
            "inventory": [True, True, False, True],
            "row_kind": "cli",
            "row_purpose": "internal",
        }
    assert await _run(old, "revoke", values) == {
        "ordinary": [False, False],
        "revoked": True,
        "audit": ["cli", "token_revoked"],
    }
    assert await _run(_ROOT, "revoked", values) == {"verified": False}


async def _child(phase: str, values: dict) -> dict:
    from datetime import UTC, datetime, timedelta
    from io import StringIO
    from unittest.mock import patch
    from uuid import UUID, uuid4

    import httpx
    from anthropic import AsyncAnthropic
    from daimon.adapters.cli.commands import mcp_tokens as cli
    from daimon.adapters.cli.runtime import CliRuntime
    from daimon.adapters.mcp import identity_relay
    from daimon.adapters.mcp.auth import verifier
    from daimon.adapters.mcp.connector_relay import CONNECTOR_ROUTE
    from daimon.adapters.mcp.server import create_mcp_app
    from daimon.core import mcp_auth
    from daimon.core.billing import BillingConfig
    from daimon.core.config import Settings
    from daimon.core.db import build_session_factory
    from daimon.core.ma_resolver import new_resolver_cache
    from daimon.core.scope import DeploymentDefault
    from daimon.core.stores import domain, mcp_tokens, workspace_members
    from daimon.core.stores.accounts import set_role
    from daimon.core.stores.security_audit import list_events
    from daimon.testing.db import build_test_engine
    from daimon.testing.factories import (
        make_account,
        make_platform_principal,
        make_tenant,
        make_web_person,
    )
    from pydantic import SecretStr
    from rich.console import Console
    from stripe import HTTPClient

    assert all(
        Path(module.__file__).resolve().is_relative_to(Path.cwd())
        for module in (verifier, domain, mcp_tokens)
    ), "the worker imported an application from another checkout"
    now = datetime.now(UTC).replace(microsecond=0)
    secret = values["secret"].encode()
    settings = Settings(
        _env_file=None,
        database={"url": values["database"]},
        mcp={"jwt_secret": values["secret"], "public_url": "https://app.example/mcp"},
        mcp_identity={
            "servers": [
                {
                    "name": "ordinary",
                    "url": "https://ordinary.example/mcp",
                    "auth": "bearer",
                    "workspaces": ["discord:123"],
                    "agents": ["example"],
                },
                {
                    "name": "records",
                    "url": "https://records.example/mcp",
                    "issuer": "daimon",
                    "audience": "records",
                    "workspaces": ["discord:123"],
                    "agents": ["example"],
                    "door": {"tools": [["summary", "read"]]},
                },
            ],
            "bearers": {"ordinary": "synthetic-connection"},
        },
    )
    engine = build_test_engine(values["database"], values["schema"])
    sessions = build_session_factory(engine, allow_plaintext=True)

    def verify(*, legacy=False):
        return verifier.DaimonJWTVerifier(
            secret=secret,
            sessionmaker=sessions,
            allow_legacy_tokens=legacy,
            legacy_token_cutoff=now + timedelta(hours=1) if legacy else None,
        )

    class UnexpectedPayment(HTTPClient):
        def request(self, *args, **kwargs):
            raise AssertionError("a refused request reached payment")

    async def unexpected_provider(_):
        raise AssertionError("a refused request reached the provider")

    try:
        if phase == "seed":
            async with sessions.begin() as db:
                tenant = await make_tenant(db, workspace_id="123")
                account = await make_account(db, tenant=tenant)
                await set_role(db, account.id, domain.Role.ADMIN)
                await make_web_person(db, tenant=tenant, account=account)
                await make_platform_principal(
                    db,
                    tenant=tenant,
                    account=account,
                    platform="discord",
                    external_id="1001",
                )
                await workspace_members.replace_members(
                    db,
                    tenant_id=tenant.id,
                    members={"1001": True},
                    workspace_name="Example",
                    now=now,
                )
                scope = {
                    "account_id": account.id,
                    "tenant_id": tenant.id,
                    "secret": secret,
                    "now": now,
                }
                agent_id = uuid4()
                ordinary = await mcp_auth.mint_cli_mcp_token(db, **scope, ttl_days=30)
                coding = await mcp_auth.mint_agent_mcp_token(
                    db,
                    **scope,
                    agent_id=agent_id,
                    label="example",
                    purpose="coding",
                    ttl_days=30,
                )
                operator = await mcp_auth.mint_operator_mcp_token(
                    db,
                    **scope,
                    label="example",
                    ttl_days=30,
                    scopes=["promo:create"],
                )
                internal, _, _ = await mcp_auth.mint_chat_mcp_token(
                    db,
                    account_id=account.id,
                    agent_id=agent_id,
                    secret=secret,
                    now=now,
                )
            return {
                "tenant_id": str(tenant.id),
                "account_id": str(account.id),
                "controls": {
                    "cli": ordinary,
                    "coding": coding,
                    "operator": operator,
                    "internal": internal,
                },
            }

        tenant_id, account_id = UUID(values["tenant_id"]), UUID(values["account_id"])
        if phase == "issue":
            from daimon.core.stores.identity import personal_key_owner

            expired = uuid4()
            async with sessions.begin() as db:
                owner = await personal_key_owner(db, tenant_id=tenant_id, account_id=account_id)
                assert isinstance(owner, domain.PersonalKeyOwner)
                issued = await mcp_auth.mint_personal_read_key(db, settings=settings, owner=owner)
                await mcp_tokens.create_mcp_token_row(
                    db,
                    jti=expired,
                    tenant_id=tenant_id,
                    account_id=account_id,
                    agent_id=None,
                    kind="cli",
                    purpose="internal",
                    label="company-data-read",
                    created_at=now - timedelta(days=31),
                    expires_at=now - timedelta(days=1),
                )
            return {"token": issued.token, "jti": str(issued.facts.jti), "expired": str(expired)}

        bearer = values["token"]
        if phase == "revoked":
            async with sessions() as db:
                return {
                    "verified": await mcp_auth.verify_personal_read_key(
                        db,
                        settings=settings,
                        token=bearer,
                    )
                    is not None
                }

        ordinary = [
            await verify(legacy=legacy).verify_token(bearer) is not None for legacy in (False, True)
        ]
        auth = verify()
        controls = {}
        if phase == "check":
            controls = {
                name: await auth.verify_token(token) is not None
                for name, token in values["controls"].items()
            }
            if any(ordinary):
                return {"ordinary": ordinary, "controls": controls}
        jti = UUID(values["jti"])
        async with (
            httpx.AsyncClient(
                transport=httpx.MockTransport(unexpected_provider)
            ) as provider_transport,
            AsyncAnthropic(api_key="synthetic", http_client=provider_transport) as provider,
        ):
            runtime = CliRuntime(
                settings=settings,
                sessionmaker=sessions,
                anthropic=provider,
                deployment_default=DeploymentDefault(),
                resolver_cache=new_resolver_cache(),
            )
            if phase == "revoke":
                await cli.revoke_token(rt=runtime, console=Console(file=StringIO()), jti=jti)
                async with sessions() as db:
                    row = await mcp_tokens.get_mcp_token(db, jti=jti)
                    events = await list_events(db, tenant_id=tenant_id)
                [audit] = [
                    event
                    for event in events
                    if event.token_jti == jti and event.reason == "token_revoked"
                ]
                return {
                    "ordinary": ordinary,
                    "revoked": row is not None and row.revoked_at is not None,
                    "audit": [audit.token_kind, audit.reason],
                }

            async def inventory(kind, inactive):
                output = StringIO()
                await cli.list_tokens(
                    rt=runtime,
                    console=Console(file=output),
                    tenant=None,
                    kind=kind,
                    include_inactive=inactive,
                    as_json=True,
                )
                rendered = output.getvalue()
                assert bearer not in rendered and bearer.split(".")[1] not in rendered
                return {row["jti"]: row for row in json.loads(rendered)}

            live, cli_only, all_rows = (
                await inventory(None, False),
                await inventory("cli", False),
                await inventory(None, True),
            )
            assert live[str(jti)]["label"] == "company-data-read"
            assert set(live[str(jti)]) == {
                "jti",
                "kind",
                "tenant_id",
                "account_id",
                "scopes",
                "label",
                "created_at",
                "expires_at",
                "revoked_at",
                "issued_usd",
                "max_issued_usd",
                "renewal_root",
                "agent_id",
                "platform",
                "channel_id",
                "surface",
                "purpose",
                "client",
                "eval_item_id",
            }
            billing = BillingConfig(
                secret_key=SecretStr("synthetic"),
                webhook_secret=SecretStr("synthetic"),
                prices={10: "example"},
                success_url="https://app.example/success",
                cancel_url="https://app.example/cancel",
            )
            with patch.object(
                identity_relay,
                "build_relay_clients",
                return_value={"ordinary": provider_transport},
            ):
                app = create_mcp_app(
                    settings=settings,
                    sessionmaker=sessions,
                    auth=auth,
                    anthropic=provider,
                    billing_config=billing,
                    stripe_http_client=UnexpectedPayment(),
                )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="https://app.example",
                headers={
                    "Authorization": f"Bearer {bearer}",
                    "Accept": "application/json, text/event-stream",
                },
            ) as client:
                responses = [
                    await client.post(
                        "/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
                    ),
                    await client.post("/billing/checkout", json={"amount": 10}),
                    await client.put("/bundles", content=b"example"),
                    await client.post("/mcp-identity/ordinary"),
                    await client.post("/mcp-identity/unknown"),
                    await client.post("/mcp-identity/records"),
                    await client.post("/mcp" + CONNECTOR_ROUTE.format(server_key="example")),
                    await client.post(f"/eval-mcp/{uuid4()}/example"),
                ]
            async with sessions() as db:
                row = await mcp_tokens.get_mcp_token(db, jti=jti)
            assert row is not None
            return {
                "ordinary": ordinary,
                "controls": controls,
                "http": [reply.status_code for reply in responses],
                "reserved_empty": responses[5].content == b"",
                "inventory": [
                    str(jti) in live,
                    str(jti) in cli_only,
                    values["expired"] in live,
                    values["expired"] in all_rows,
                ],
                "row_kind": row.kind,
                "row_purpose": row.purpose,
            }
    finally:
        await engine.dispose()


if __name__ == "__main__":
    print(json.dumps(asyncio.run(_child(sys.argv[1], json.load(sys.stdin)))))
