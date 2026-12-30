"""The memory carry never overwrites what the new record wrote after the first pass."""

from __future__ import annotations

import hashlib
from collections import deque

import httpx
import pytest
from daimon.core import memory_carry
from daimon.core.memory_carry import CarriedMemory
from daimon.core.memory_store import AnthropicMemoryStore, MemoryRecord
from daimon.core.mux_backend import resource_scope
from mux.testing.drivers.anthropic.ma_transport import ScriptedReply, ScriptedTransport

_copy_store = memory_carry._copy_store  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    ("carried", "sentence"),
    [
        (CarriedMemory(shared=1), "Memory copied: shared memory (1 file)."),
        (
            CarriedMemory(shared=1, creation_blocked=True),
            "Memory copied: shared memory (1 file). Memory is off here, so the rest of the old memory was left in place.",
        ),
        (
            CarriedMemory(creation_blocked=True),
            "Memory is off here, so the old memory was left in place.",
        ),
        (CarriedMemory(), "No memory to copy."),
    ],
)
def test_memory_receipt_says_exactly_what_was_copied(carried: CarriedMemory, sentence: str) -> None:
    assert memory_carry.memory_receipt(carried) == sentence


class Store:
    """An in-memory memory store with the real stores' compare-and-swap."""

    id = "store"

    def __init__(self, files: dict[str, str]) -> None:
        self.files = files

    async def records(self) -> list[MemoryRecord]:
        return [
            MemoryRecord(path, path, hashlib.sha256(content.encode()).hexdigest())
            for path, content in sorted(self.files.items())
        ]

    async def read(self, record: MemoryRecord) -> str | None:
        return self.files.get(record.path)

    async def create(self, path: str, content: str) -> bool:
        return self.files.setdefault(path, content) == content

    async def update(self, record: MemoryRecord, content: str) -> bool:
        current = self.files.get(record.path)
        if current is None or hashlib.sha256(current.encode()).hexdigest() != record.content_sha256:
            return False
        self.files[record.path] = content
        return True

    async def delete(self, record: MemoryRecord) -> bool:
        return self.files.pop(record.path, None) is not None


async def test_an_edit_made_between_the_two_passes_is_kept_beside_the_source_version() -> None:
    source, target = Store({"/a.md": "one"}), Store({})
    passes = 0

    async def retire(seen: dict[str, str]) -> bool:
        nonlocal passes
        passes += 1
        if passes > 1:
            return True
        target.files["/a.md"] = "edited by the new agent"
        source.files["/a.md"] = "two"  # the source changed meanwhile: a second pass
        return False

    carried = CarriedMemory()
    await _copy_store(source, target, "shared", carried, retire)
    assert target.files == {
        "/a.md": "edited by the new agent",
        "/a (before the move).md": "two",
    }
    assert carried.beside == [("/a.md", "/a (before the move).md")]


async def test_the_second_pass_replaces_its_own_unedited_copy() -> None:
    source, target = Store({"/a.md": "one"}), Store({})
    passes = 0

    async def retire(seen: dict[str, str]) -> bool:
        nonlocal passes
        passes += 1
        source.files["/a.md"] = "two"
        return passes > 1

    await _copy_store(source, target, "shared", CarriedMemory(), retire)
    assert target.files == {"/a.md": "two"}


async def test_a_create_that_loses_the_race_for_a_path_on_anthropic_says_so() -> None:
    taken = httpx.Response(409, json={"type": "error", "error": {"type": "conflict_error"}})
    transport = ScriptedTransport(
        deque([ScriptedReply("POST", "/v1/memory_stores/store/memories", taken)] * 3)
    )
    async with transport.client() as client:
        store = AnthropicMemoryStore(client, "store", resource_scope(tenant_id="1"))
        assert await store.create("/a.md", "one") is False
