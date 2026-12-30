"""A missing answering agent is recorded only while the binding is current and held."""

from datetime import UTC, datetime, timedelta

import pytest
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn.replace_binding import adopt_space_binding
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.state.lease import Slot
from mux.state.memory import MemoryStateStore


@pytest.mark.parametrize("case", ["busy", "stale_generation", "lost_lease"])
async def test_answering_stamp_never_writes_without_its_lease_and_generation(case: str) -> None:
    store = MemoryStateStore()
    thread = ThreadRef(
        channel=ChannelRef(tenant_id="tenant", platform="slack", channel_id="room"),
        thread_id="thread",
    )
    slot = Slot(thread=thread, account_id="account")
    binding = ProviderBinding(
        id="binding",
        thread=thread,
        provider="openai",
        profile="openai.persistent_workspace",
        native_refs={"session": "session"},
        generation=1,
        config_revision=1,
        legacy_account_id="account",
    )
    await store.put_binding(binding, expected_generation=0)
    now = datetime.now(UTC)
    if case == "busy":
        lease = await store.acquire_lease(
            slot, holder="other", turn_id="other", now=now, ttl=timedelta(minutes=5)
        )
    elif case == "stale_generation":
        await store.put_binding(binding.model_copy(update={"generation": 2}), expected_generation=1)
    else:
        now -= timedelta(minutes=10)
    before = await store.get_binding(slot)
    with pytest.raises(SessionBusyError):
        await adopt_space_binding(store, slot, binding, None, now=now, answering_agent="agent")
    assert await store.get_binding(slot) == before
    if case == "busy":
        await store.release_lease(lease)


@pytest.mark.parametrize("recorded", ["agent", "another-agent"])
async def test_continuation_keeps_an_existing_answering_stamp(recorded: str) -> None:
    store = MemoryStateStore()
    thread = ThreadRef(
        channel=ChannelRef(tenant_id="tenant", platform="slack", channel_id="room"),
        thread_id="thread",
    )
    slot = Slot(thread=thread, account_id="account")
    binding = ProviderBinding(
        id="binding",
        thread=thread,
        provider="openai",
        profile="openai.persistent_workspace",
        native_refs={"session": "session", "answers": recorded},
        generation=1,
        config_revision=1,
        legacy_account_id="account",
    )
    await store.put_binding(binding, expected_generation=0)
    continued = await adopt_space_binding(
        store, slot, binding, None, now=datetime.now(UTC), answering_agent="agent"
    )
    assert continued == binding
    assert await store.get_binding(slot) == binding
