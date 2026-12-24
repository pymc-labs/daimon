"""`daimon run` on a conversation of an agent that is not on Claude (see `agent_chat`)."""

from __future__ import annotations

import asyncio
import sys
import uuid

from daimon.adapters.cli import agent_chat
from daimon.adapters.cli.run.lifecycle import NdjsonLifecycle
from daimon.adapters.cli.runtime import CliRuntime
from daimon.adapters.cli.tenant import discover_tenant
from daimon.core.agent_chat_turns import AGENT_CHANGED, ConversationRefused, handle_of
from daimon.core.errors import TurnError, UserFacingError
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.state import TurnState

_REFUSED = {
    "not_found": "conversation {handle} was not found among this operator's conversations. "
    "Nothing was sent.",
    "archived": "conversation {handle} is archived. Nothing was sent.",
    "agent_changed": AGENT_CHANGED + " Nothing was sent.",
}


async def run_conversation(rt: CliRuntime, *, conversation_id: uuid.UUID, user_message: str) -> int:
    """Run one turn of the operator's conversation in the foreground, NDJSON on stdout.

    The exit code is the turn's: 0 unless it ended in an error."""
    handle = handle_of(conversation_id)
    async with rt.sessionmaker() as db:
        tenant_id = await discover_tenant(db)
        principal = await get_or_create_cli_principal(
            db, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
        await db.commit()
    chats = agent_chat.agent_chats(rt)
    lifecycle = NdjsonLifecycle(
        stdout=sys.stdout, session_id=handle, turn_id=f"turn_{uuid.uuid4().hex[:12]}"
    )
    try:
        row = await chats.continue_(
            tenant_id,
            conversation_id,
            account_id=principal.account_id,
            message=user_message,
            lifecycle=lifecycle,
            wait=True,
        )
    except ConversationRefused as refused:
        raise UserFacingError(_REFUSED[refused.reason].format(handle=handle)) from None
    except AdmissionDenied as denied:
        raise agent_chat.refusal(denied) from None
    except asyncio.CancelledError:  # Ctrl-C: end the turn rather than leave it running
        await chats.cancel(tenant_id, conversation_id)
        await chats.wait()
        raise
    if not lifecycle.terminal_sent:
        if row.error is None:
            print(
                "the message joined the turn already running in this conversation", file=sys.stderr
            )
            return 0
        error = TurnError(kind="upstream", message=row.error)
        await lifecycle.on_terminal_failure(TurnState(error=error), error)
    return 0 if row.error is None else 1
