"""Local draft display from neutral events; no history or terminal authority."""

from mux.contracts.events import AgentMessageDeltaPayload, AgentMessagePayload, Event, TextPart
from mux.profiles import emits_legacy_events_for


class ProviderDraft:
    """Keep previews ordered and let authoritative snapshots replace them."""

    def __init__(self) -> None:
        self._revisions: dict[str, int] = {}
        self._retired: set[str] = set()
        self._item: str | None = None
        self._logged_item: str | None = None
        self._parts: dict[int, str] = {}
        self._sequences: dict[int, int] = {}

    def text(self, event: Event) -> str | None:
        if emits_legacy_events_for(event.native.provider) or event.thread_id is not None:
            return None
        payload = event.typed_payload()
        if isinstance(payload, AgentMessagePayload) and event.authority in {
            "record",
            "reconciled",
        }:
            if payload.revision <= self._revisions.get(payload.item_id, 0):
                return None
            self._revisions[payload.item_id] = payload.revision
            if not self._select(payload.item_id):
                return None
            return "".join(
                part.text for part in payload.content if isinstance(part, TextPart)
            ).strip()
        if not isinstance(payload, AgentMessageDeltaPayload) or event.authority != "preview":
            return None
        if payload.item_id in self._revisions or not self._select(payload.item_id):
            return None
        if payload.preview_sequence <= self._sequences.get(payload.content_index, -1):
            return None
        self._sequences[payload.content_index] = payload.preview_sequence
        self._parts[payload.content_index] = (
            self._parts.get(payload.content_index, "") + payload.text
        )
        return "".join(self._parts[index] for index in sorted(self._parts)).strip()

    def takes_new_item(self) -> bool:
        """True once for each item, when its first text is about to be shown.

        A card keeping a short log of messages starts a new entry then, and
        revises the latest entry for every later preview or snapshot of the item.
        """
        if self._item is None or self._item == self._logged_item:
            return False
        self._logged_item = self._item
        return True

    def _select(self, item: str) -> bool:
        if item in self._retired:
            return False
        if item != self._item:
            if self._item is not None:
                self._retired.add(self._item)
            self._item = item
            self._parts.clear()
            self._sequences.clear()
        return True


class UnsavedText:
    """What a reply has written that its state does not hold yet, above all the message it is
    writing: kept so that a reply cut short does not lose it."""

    def __init__(self) -> None:
        self._runs: dict[str, list[str]] = {}
        self._last: dict[str, int] = {}
        self._heard: set[str] = set()

    def hear(self, event: Event) -> None:
        payload = event.typed_payload()
        if isinstance(payload, AgentMessagePayload):
            # In place of its pieces: a stop can still drop it on its way to the state.
            text = "".join(part.text for part in payload.content if isinstance(part, TextPart))
            self._runs, self._last = {payload.item_id: [text]}, {}
        elif isinstance(payload, AgentMessageDeltaPayload) and event.id not in self._heard:
            self._heard.add(event.id)  # A reconnect can send a piece again.
            item, sequence = payload.item_id, payload.preview_sequence
            runs = self._runs.setdefault(item, [])
            if sequence <= self._last.get(item, sequence):
                runs.append("")  # A new connection counts from its start: some may be missing.
            runs[-1] += payload.text
            self._last[item] = sequence

    def texts(self, said: str) -> list[str]:
        """Each message that is not in `said`, all the state holds. One that came back through
        a reconnect's replay is there, though it was never heard as a saved message."""
        return [
            " […] ".join(runs)
            for runs in self._runs.values()
            if any(run.strip() not in said for run in runs)
        ]
