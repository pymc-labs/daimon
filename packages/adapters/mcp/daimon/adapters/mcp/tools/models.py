"""``list_models``: the models an agent here can be set to, by name, with list prices.

Read-only. It answers "what models can I use?" and "what does luna cost?" from
the shared model list (`list_model_choices`): the priced, runnable catalog filtered
to the providers the caller's tenant has turned on, plus the self-hosted models
its harness offers, so every name it lists can be chosen here.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from fastmcp import Context, FastMCP
from pydantic import JsonValue

if TYPE_CHECKING:
    from daimon.core.selfhosted_models import ModelOffer


#: Rows returned when the caller names no `limit`, and the most it may ask for.
_DEFAULT_LIMIT = 25
_MAX_LIMIT = 100


def _list_models_impl(
    offer: ModelOffer, query: str = "", limit: int = _DEFAULT_LIMIT
) -> dict[str, JsonValue]:
    from daimon.core.models_catalog import list_model_choices

    words = query.casefold().split()
    found = [
        choice
        for choice in list_model_choices(offer=offer, default=None)
        if all(w in f"{choice.label} {choice.id} {choice.provider}".casefold() for w in words)
    ]
    shown = found[: max(1, min(limit, _MAX_LIMIT))]
    rows: list[JsonValue] = [
        {"name": c.label, "id": c.id, "provider": c.provider, "price": c.price} for c in shown
    ]
    return {"models": rows, "more": len(found) - len(shown)}


def register_model_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool
    async def list_models(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, query: str = "", limit: int = _DEFAULT_LIMIT
    ) -> dict[str, JsonValue]:
        """List the models an agent here can run on: plain name, id, provider and list price.

        Use it to answer "what models can I use?" or "what does luna cost?", and
        to pick a name for an agent's model. Only providers this server has turned
        on are listed, and every listed name (e.g. "Opus 5.5", "Astra", "Carbon")
        is accepted wherever a model is named. Prices are list prices per million
        tokens, before this server's markup; a model that can search says so.
        There can be hundreds: `query` keeps those whose name, id or provider has all its
        words, `limit` (at most 100) caps the rows, and `more` counts the matches left out, so
        narrow with `query` when it is not 0.
        """
        from daimon.core.channel_backend import NO_CAPTURE, make_backend_service

        auth = await _auth(ctx)
        service = make_backend_service(
            runtime.session_factory,
            runtime.settings.turn,
            capture_source=NO_CAPTURE,
            deployment=runtime.settings,
        )
        return _list_models_impl(await service.model_offer(auth.tenant_id), query, limit)
