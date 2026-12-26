"""Anthropic vaults, simulated: what MCP agent chat stores its per-account credential in."""

from __future__ import annotations

import itertools
import json
import re
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx
from anthropic.types.beta.vault_create_params import VaultCreateParams
from anthropic.types.beta.vaults.credential_create_params import CredentialCreateParams
from daimon.testing.sim.network import StrictFake
from mux.testing.drivers.anthropic.ma import list_response

_SECRETS = frozenset({"token", "access_token", "secret_value"})
type Json = dict[str, Any]
type Route = tuple[str, str, Callable[[httpx.Request, re.Match[str]], httpx.Response]]


class Vaults:
    """Vaults and their credentials; a response never carries a secret, as the API's."""

    def __init__(self) -> None:
        self.vaults: dict[str, Json] = {}
        self.credentials: dict[str, Json] = {}
        self._ids = itertools.count(1)

    def install(self, fake: StrictFake) -> None:
        """Serve /v1/vaults on `fake`."""
        fake.shape("POST", "/v1/vaults", VaultCreateParams)
        fake.shape("POST", "/v1/vaults/([^/]+)/credentials", CredentialCreateParams)
        for method, path, handler in self.routes():
            fake.route(method, path, handler)

    def routes(self) -> list[Route]:
        """Each call this serves: method, path and handler."""
        one, creds = "/v1/vaults/([^/]+)", "/v1/vaults/([^/]+)/credentials"
        return [
            ("GET", "/v1/vaults", self._list),
            ("POST", "/v1/vaults", self._create),
            ("GET", one, self._retrieve),
            ("POST", one + "/archive", self._archive),
            ("DELETE", one, self._delete_vault),
            ("GET", creds, self._credentials),
            ("POST", creds, self._add),
            ("POST", creds + "/([^/]+)", self._update),
            ("DELETE", creds + "/([^/]+)", self._delete),
        ]

    def _stamp(self, kind: str) -> Json:
        now = datetime.now(UTC).isoformat()
        return {"id": f"{kind}_{next(self._ids):04d}", "created_at": now, "updated_at": now}

    def add_vault(self, fields: Json) -> Json:
        vault = self._stamp("vlt") | {"type": "vault", "archived_at": None, "metadata": {}}
        vault |= fields
        return self.vaults.setdefault(vault["id"], vault)

    def add_credential(self, vault_id: str, fields: Json) -> Json:
        stored = self._stamp("vcrd") | {"type": "vault_credential", "vault_id": vault_id}
        stored |= {"archived_at": None, "metadata": {}} | fields
        return self.credentials.setdefault(stored["id"], stored)

    def _list(self, request: httpx.Request, _: re.Match[str]) -> httpx.Response:
        if int(request.url.params.get("limit", "1")) > 100:
            # status observed 2026-12-25; synthetic message
            error = {"type": "invalid_request_error", "message": "limit: must be at most 100"}
            return httpx.Response(400, json={"type": "error", "error": error})
        # observed 2026-12-25: an archived vault is listed only when asked for
        archived = request.url.params.get("include_archived") == "true"
        return list_response([v for v in self.vaults.values() if archived or not v["archived_at"]])

    def _create(self, request: httpx.Request, _: re.Match[str]) -> httpx.Response:
        return httpx.Response(200, json=self.add_vault(json.loads(request.content)))

    def _retrieve(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        vault = self.vaults.get(match[1])
        return self._missing() if vault is None else httpx.Response(200, json=vault)

    def _archive(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        self.vaults[match[1]]["archived_at"] = datetime.now(UTC).isoformat()
        return httpx.Response(200, json=self.vaults[match[1]])

    def _delete_vault(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        if self.vaults.pop(match[1], None) is None:
            return self._missing()
        for credential in [k for k, c in self.credentials.items() if c["vault_id"] == match[1]]:
            del self.credentials[credential]
        # observed 2026-12-25, for a vault with a credential and for an archived vault
        deleted = {"id": match[1], "type": "vault_deleted", "vault_id": match[1]}
        return httpx.Response(200, json=deleted)

    @staticmethod
    def _missing() -> httpx.Response:
        # The status was observed on 2026-12-25 for reading and deleting a deleted vault.
        # The body, and this answer to listing its credentials, are synthetic.
        error = {"type": "not_found_error", "message": "Vault not found."}
        return httpx.Response(404, json={"type": "error", "error": error})

    def _credentials(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        if match[1] not in self.vaults:
            return self._missing()
        rows = [c for c in self.credentials.values() if c["vault_id"] == match[1]]
        return list_response([self._public(c) for c in rows])

    def _add(self, request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        stored = self.add_credential(match[1], json.loads(request.content))
        return httpx.Response(200, json=self._public(stored))

    def _update(self, request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        stored, body = self.credentials[match[2]], json.loads(request.content)
        stored |= {k: v for k, v in body.items() if k != "auth"}
        stored["auth"] = stored["auth"] | body.get("auth", {})
        return httpx.Response(200, json=self._public(stored))

    def _delete(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        self.credentials.pop(match[2], None)
        return httpx.Response(200, json={"id": match[2], "type": "vault_credential_deleted"})

    @staticmethod
    def _public(credential: Json) -> Json:
        auth = {k: v for k, v in credential["auth"].items() if k not in _SECRETS}
        return credential | {"auth": auth}
