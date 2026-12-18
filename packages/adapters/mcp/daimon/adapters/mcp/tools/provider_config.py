"""Provider and channel-pin configuration over the service owners."""

from __future__ import annotations

import structlog
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._authz_facts import mcp_subject
from daimon.adapters.mcp.tools._ctx import (
    _auth,  # pyright: ignore[reportPrivateUsage]
    _require_admin,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools._session_gate import CARD_UNVERIFIED, session_card_gap
from daimon.adapters.mcp.tools.setup_target import get_chat_origin
from daimon.core.agent_configuration import (
    ConfigurationReference,
    configuration_refusal,
    provider_preview_digest,
)
from daimon.core.channel_backend import (
    NO_CAPTURE,
    AgentBackendRefused,
    BackendActor,
    make_backend_service,
)
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from mux.contracts.ids import Provider
from pydantic import BaseModel, ValidationError

log = structlog.get_logger(__name__)


class ChannelPinInfo(BaseModel):
    status: str
    pinned: str | None
    expected_revision: int
    preview_digest: str
    summary: str


class ProviderAllowlistInfo(BaseModel):
    status: str
    providers: tuple[Provider, ...]
    selfhosted_models: tuple[str, ...] | None = None
    expected_revision: str
    preview_digest: str
    summary: str


async def _require_chat(
    runtime: McpRuntime, auth: AuthIdentity, origin_context_id: str | None, tool: str
) -> None:
    if tool in ("request_provider_allowlist", "request_channel_pin", "request_channel_pin_clear"):
        _require_admin(auth)  # pyright: ignore[reportPrivateUsage]
    if auth.agent_id is not None or auth.platform_user_id is None:
        raise ToolError("Request this change from your active chat conversation.")
    origin = await get_chat_origin(runtime, auth, origin_context_id)
    if origin is None:
        raise ToolError("Request this change from your active chat conversation.")
    if await session_card_gap(runtime, auth, origin, tool_name=tool) is not None:
        raise ToolError(CARD_UNVERIFIED)


def _actor(auth: AuthIdentity) -> BackendActor:
    return BackendActor(
        tenant_id=auth.tenant_id,
        account_id=auth.account_id,
        subject=mcp_subject(auth, is_admin=auth.is_admin),
    )


async def _request_provider_allowlist_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    providers: tuple[Provider, ...],
    selfhosted_models: tuple[str, ...] | None = None,
    expected_revision: str | None = None,
    preview_digest: str | None = None,
    origin_context_id: str | None = None,
) -> ProviderAllowlistInfo:
    await _require_chat(runtime, auth, origin_context_id, "request_provider_allowlist")
    service = make_backend_service(
        runtime.session_factory,
        runtime.settings.turn,
        capture_source=NO_CAPTURE,
        deployment=runtime.settings,
    )
    try:
        policy = await service.tenant_policy(auth.tenant_id)
        # The existing service validates actor, policy and values without saving.
        await service.set_tenant_allowlist(
            auth.tenant_id, providers, policy.revision, _actor(auth), dry_run=True
        )
        if selfhosted_models is not None:
            await service.set_selfhosted_models(
                auth.tenant_id, selfhosted_models, policy.revision, _actor(auth), dry_run=True
            )
        digest = provider_preview_digest(policy, providers, selfhosted_models)
        status = "preview"
        models = (
            ""
            if selfhosted_models is None
            else f"Self-hosted models will be: {', '.join(selfhosted_models) or 'every model'}. "
        )
        summary = (
            "Allowed providers will be: "
            + (", ".join(providers) or "none")
            + ". "
            + models
            + "This applies across this server. Saving makes this list the server's own choice; "
            "until an admin saves one, the server uses Anthropic and this install's "
            "keyed providers. "
            "Enabling a provider sends this server's conversations, and the connector data "
            "they use, to that provider. "
            "Call request_provider_allowlist again with the same providers, expected_revision "
            "and preview_digest; the admin must Confirm on the card. Nothing changed yet."
        )
        if preview_digest is not None:
            reference = ConfigurationReference.model_validate(
                {
                    "operation": "provider_allowlist",
                    "providers": providers,
                    "selfhosted_models": selfhosted_models,
                    "expected_revision": expected_revision,
                    "preview_digest": preview_digest,
                }
            )
            if reference.expected_revision != policy.revision or reference.preview_digest != digest:
                raise ToolError("This preview changed. Preview and confirm again. Nothing changed.")
            saved = await service.set_tenant_allowlist(
                auth.tenant_id, providers, policy.revision, _actor(auth)
            )
            if selfhosted_models is not None:
                await service.set_selfhosted_models(
                    auth.tenant_id, selfhosted_models, saved.revision, _actor(auth)
                )
            status = "changed"
            summary = "Allowed providers saved: " + (", ".join(providers) or "none") + "."
        return ProviderAllowlistInfo(
            status=status,
            providers=providers,
            selfhosted_models=selfhosted_models,
            expected_revision=policy.revision,
            preview_digest=digest,
            summary=summary,
        )
    except AgentBackendRefused as exc:
        raise ToolError(configuration_refusal(exc.reason) + " Nothing changed.") from exc
    except ValidationError as exc:
        raise ToolError(
            "This preview is incomplete. Preview and confirm again. Nothing changed."
        ) from exc


async def _request_channel_pin_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    model: str,
    expected_revision: int | None = None,
    preview_digest: str | None = None,
    origin_context_id: str | None = None,
) -> ChannelPinInfo:
    """Pin this chat's channel to a catalog model once the admin confirms."""
    from daimon.adapters.mcp.tools._authz_facts import chat_actor
    from daimon.core.channel_changes import ChannelChangeRefused
    from daimon.core.channel_settings import preview_provider_pin, set_provider_pin
    from daimon.core.errors import StaleChannelValue

    await _require_chat(runtime, auth, origin_context_id, "request_channel_pin")
    origin = await get_chat_origin(runtime, auth, origin_context_id)
    assert origin is not None
    service = make_backend_service(
        runtime.session_factory,
        runtime.settings.turn,
        capture_source=NO_CAPTURE,
        deployment=runtime.settings,
    )
    if not service.enabled:
        raise ToolError(configuration_refusal("feature_disabled") + " Nothing changed.")
    stale = "This channel's pin changed. Preview and confirm again. Nothing changed."
    try:
        offer = await service.model_offer(auth.tenant_id)
        async with runtime.session_factory() as session:
            shown = await preview_provider_pin(
                session,
                tenant_id=origin.tenant_id,
                platform=origin.platform,
                channel_id=origin.parent_channel_id,
                value=model,
                offer=offer,
            )
        revision = shown.expected_local or 0
        if preview_digest is None:
            return ChannelPinInfo(
                status="preview",
                pinned=shown.named,
                expected_revision=revision,
                preview_digest=shown.digest,
                summary=f"Pinning makes every agent answer here on {shown.named} until the "
                f"pin is cleared. Call request_channel_pin again with model {shown.value!r}, "
                "this expected_revision and preview_digest; the requesting admin must Confirm "
                "on the card. Nothing changed yet.",
            )
        if expected_revision != revision or preview_digest != shown.digest:
            raise ToolError(stale)
        await set_provider_pin(
            runtime.session_factory,
            chat_actor(auth),
            platform=origin.platform,
            channel_id=origin.parent_channel_id,
            value=shown.value,
            offer=offer,
            expected_local=shown.expected_local,
        )
    except StaleChannelValue as exc:
        raise ToolError(stale) from exc
    except ChannelChangeRefused as exc:
        raise ToolError(str(exc)) from exc
    except AgentBackendRefused as exc:
        raise ToolError(configuration_refusal(exc.reason) + " Nothing changed.") from exc
    return ChannelPinInfo(
        status="pinned",
        pinned=shown.named,
        expected_revision=revision,
        preview_digest=shown.digest,
        summary=f"Pinned this channel to {shown.named}. Every agent answers here on it until "
        "an admin clears the pin.",
    )


async def _request_channel_pin_clear_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    expected_revision: int | None = None,
    preview_digest: str | None = None,
    origin_context_id: str | None = None,
) -> ChannelPinInfo:
    """This chat's channel pin: show it, then clear it once the admin confirms."""
    from daimon.core.agent_configuration import channel_pin_digest
    from daimon.core.channel_backend import channel_ref, clear_channel_backend, current_backend
    from daimon.core.stores import mux_state
    from daimon.core.turn.notices import provider_name

    await _require_chat(runtime, auth, origin_context_id, "request_channel_pin_clear")
    origin = await get_chat_origin(runtime, auth, origin_context_id)
    assert origin is not None
    channel = channel_ref(origin.tenant_id, origin.platform, origin.parent_channel_id)
    async with runtime.session_factory() as session:
        pin = await current_backend(session, channel)
        pinned = (
            pin is not None
            and await mux_state.config_origin(session, channel, pin.local) == "channel"
        )
    if pin is None or not pinned:
        if preview_digest is not None:
            raise ToolError("This channel has no provider pin any more. Nothing changed.")
        return ChannelPinInfo(
            status="not_pinned",
            pinned=None,
            expected_revision=0,
            preview_digest="",
            summary="This channel has no provider pin: each agent answers here on its own "
            "provider.",
        )
    named = provider_name(pin.backend) + (f" ({pin.model})" if pin.model else "")
    digest = channel_pin_digest(pin)
    if preview_digest is None:
        return ChannelPinInfo(
            status="preview",
            pinned=named,
            expected_revision=pin.local,
            preview_digest=digest,
            summary=f"This channel pins {named}, so agents answer here on it instead of their "
            "own provider. Call request_channel_pin_clear again with this expected_revision and "
            "preview_digest; the requesting admin must Confirm on the card. Nothing changed yet.",
        )
    if expected_revision != pin.local or preview_digest != digest:
        raise ToolError("This channel's pin changed. Preview and confirm again. Nothing changed.")
    try:
        async with runtime.session_factory.begin() as session:
            # Re-checked under the clear's own lock; who and which channel are audited.
            await clear_channel_backend(session, channel, actor=_actor(auth), expected=pin)
    except AgentBackendRefused as exc:
        raise ToolError(
            "This channel's pin changed. Preview and confirm again. Nothing changed."
        ) from exc
    return ChannelPinInfo(
        status="cleared",
        pinned=None,
        expected_revision=pin.local,
        preview_digest=digest,
        summary=f"Cleared this channel's {named} pin. New conversations here use each agent's "
        "own provider; existing threads keep their model.",
    )


def register_provider_config_tools(mcp: FastMCP, runtime: McpRuntime) -> None:

    @mcp.tool(tags={"admin"})
    async def request_provider_allowlist(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        providers: tuple[Provider, ...],
        selfhosted_models: tuple[str, ...] | None = None,
        expected_revision: str | None = None,
        preview_digest: str | None = None,
        origin_context_id: str | None = None,
    ) -> ProviderAllowlistInfo:
        """Preview and confirm the server's allowed model providers. Admin-only.

        providers is the complete replacement list, not an addition. selfhosted_models
        lists the self-hosted model ids the server offers (* matches any part); an empty
        list offers every model, and leaving it out keeps the saved list. A server no
        admin configured uses Anthropic and this install's keyed providers; saving a list
        narrows or widens that, and decides which companies get this server's conversations.
        Preview first, explain the server-wide scope and full list, then call with
        the same providers and returned expected_revision and preview_digest for
        the admin's Confirm card. Pass this active turn's origin_context_id.
        """
        return await _request_provider_allowlist_impl(
            runtime,
            await _auth(ctx),
            providers=providers,
            selfhosted_models=selfhosted_models,
            expected_revision=expected_revision,
            preview_digest=preview_digest,
            origin_context_id=origin_context_id,
        )

    @mcp.tool(tags={"admin"})
    async def request_channel_pin(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        model: str,
        expected_revision: int | None = None,
        preview_digest: str | None = None,
        origin_context_id: str | None = None,
    ) -> ChannelPinInfo:
        """Pin THIS channel to another provider's model, with admin confirmation. Admin-only.

        Use when an admin asks to run every agent in this channel on one model, such as
        "pin this channel to GPT-6". model is one from list_models on another provider
        (`provider:id`). A pin makes every agent answer here on that model until it is
        cleared with request_channel_pin_clear. First call without preview_digest and show
        what the pin changes. Then call again with the returned model, expected_revision and
        preview_digest: the requesting admin must Confirm on the card. Only this chat's
        channel can be pinned. Pass this turn's origin_context_id. A stale preview changes
        nothing.
        """
        return await _request_channel_pin_impl(
            runtime,
            await _auth(ctx),
            model=model,
            expected_revision=expected_revision,
            preview_digest=preview_digest,
            origin_context_id=origin_context_id,
        )

    @mcp.tool(tags={"admin"})
    async def request_channel_pin_clear(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        expected_revision: int | None = None,
        preview_digest: str | None = None,
        origin_context_id: str | None = None,
    ) -> ChannelPinInfo:
        """Show or clear THIS channel's model-provider pin, with admin confirmation. Admin-only.

        Use when an admin says "clear this channel's pin", or when a switch or refusal says
        this channel pins a provider. A pin makes every agent answer here on that provider;
        clearing it lets each agent use its own. First call without preview_digest and show
        what the channel pins. Then call again with that preview's expected_revision and
        preview_digest: the requesting admin must Confirm on the card. Only this chat's
        channel can be cleared. Existing threads keep their model. Pass this turn's
        origin_context_id. A stale preview changes nothing.
        """
        return await _request_channel_pin_clear_impl(
            runtime,
            await _auth(ctx),
            expected_revision=expected_revision,
            preview_digest=preview_digest,
            origin_context_id=origin_context_id,
        )
