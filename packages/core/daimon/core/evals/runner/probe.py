"""`ProbeTurns`: a probe arm's turn, with no pod and no model. It makes the case's scripted
`probe` calls to its live targets through the relay, so the wire log, safety policy and
labels are the same as a CLI arm's, at no cost."""

from __future__ import annotations

import uuid
from typing import Final

from anthropic.types.beta.sessions import BetaManagedAgentsTextBlock
from daimon.core.evals.format import JsonObject
from daimon.core.evals.runner.item import TurnRequest
from daimon.core.evals.world.relay import TargetRelay
from daimon.core.turn.state import ContentBlock, ToolUseBlock, TurnState
from pydantic import JsonValue

PROTOCOL_VERSION: Final = "2025-06-18"
_CLIENT: Final[JsonObject] = {"name": "daimon-eval-probe", "version": "1"}


def _text(result: JsonValue) -> str:
    """A reply's text blocks, else its JSON."""
    if isinstance(result, dict) and isinstance(content := result.get("content"), list):
        texts = [
            str(c.get("text")) for c in content if isinstance(c, dict) and c.get("type") == "text"
        ]
        if texts:
            return "\n".join(texts)
    return str(result)


class ProbeTurns:
    def __init__(self, relay: TargetRelay) -> None:
        self._relay = relay

    async def turn(self, request: TurnRequest) -> None:
        if request.follow_up:
            await request.surface.on_terminal_success(TurnState())
            return
        case, item_id = request.case, request.item_id
        ids = iter(range(1, 1_000_000))
        ready: set[tuple[str, str]] = set()

        async def call(target: str, persona: str, method: str, params: JsonObject) -> JsonObject:
            reply = await self._relay.rpc(item_id, target, persona, {
                "jsonrpc": "2.0", "id": next(ids), "method": method, "params": params})  # fmt: skip
            return reply or {}

        async def start(target: str, persona: str) -> None:
            if (target, persona) in ready:
                return
            ready.add((target, persona))
            hello: JsonObject = {"protocolVersion": PROTOCOL_VERSION, "capabilities": {},
                                 "clientInfo": _CLIENT}  # fmt: skip
            await call(target, persona, "initialize", hello)
            await self._relay.rpc(item_id, target, persona, {
                "jsonrpc": "2.0", "method": "notifications/initialized"})  # fmt: skip
            await call(target, persona, "tools/list", {})

        requester = next(p.id for p in case.surface.participants if p.is_requester)
        for target in case.world.targets or ():
            await start(target.name, requester)
        blocks: list[ContentBlock] = []
        for n, probe in enumerate(case.probe or (), 1):
            if request.cancel.is_set():
                break
            await start(probe.target, probe.as_)
            args = probe.args or {}
            reply = await call(probe.target, probe.as_, "tools/call",
                               {"name": probe.tool, "arguments": args})  # fmt: skip
            result = reply.get("result", reply.get("error"))
            failed = "error" in reply or (
                isinstance(result, dict) and result.get("isError") is True
            )
            blocks.append(ToolUseBlock(
                kind="tool_use", id=f"probe-{n}", type="agent.mcp_tool_use", name=probe.tool,
                input=dict(args), mcp_server_name=probe.target,
                status="failed" if failed else "complete", is_error=failed,
                result_content=[BetaManagedAgentsTextBlock(type="text", text=_text(result))],
            ))  # fmt: skip
        await request.surface.on_terminal_success(TurnState(content=blocks))

    async def close(self, item_id: uuid.UUID) -> None:
        return None
