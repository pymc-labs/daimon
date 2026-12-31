"""What a reply cut short had written: the pieces of a message, until its state holds it."""

from datetime import UTC, datetime

import pytest
from daimon.core.turn.outcomes import TurnObservation, note_text, wants_text
from daimon.core.turn.provider_events import UnsavedText
from mux.contracts.events import Authority, Event, NativeProvenance


def written(
    item: str,
    text: str,
    *,
    sequence: int | None = None,
    id_: str | None = None,
    thread: str | None = None,
) -> Event:
    """A piece of the message `item`, or without a `sequence` the saved message itself."""
    authority: Authority = "record" if sequence is None else "preview"
    saved = {"item_id": item, "content": [{"type": "text", "text": text}]}
    piece = {"item_id": item, "content_index": 0, "text": text, "preview_sequence": sequence}
    id_ = id_ or f"{item}:{sequence}:{text}"
    return Event(
        id=id_,
        session_id="session",
        sequence=0,
        type="agent.message" if sequence is None else "agent.message.delta",
        turn_id="root",
        thread_id=thread,
        observed_at=datetime.now(UTC),
        authority=authority,
        payload=saved if sequence is None else piece,
        native=NativeProvenance(provider="gemini", api_revision="v1", event_id=id_),
    )


def heard(*events: Event) -> UnsavedText:
    unsaved = UnsavedText()
    for event in events:
        unsaved.hear(event)
    return unsaved


PIECES = (written("m1", "It costs ", sequence=0), written("m1", "$4 a", sequence=1))


def test_the_pieces_of_a_message_are_one_text() -> None:
    assert heard(*PIECES).texts("") == ["It costs $4 a"]


def test_a_saved_message_stands_in_place_of_its_pieces_until_the_state_holds_it() -> None:
    unsaved = heard(*PIECES, written("m1", "It costs $4 a month."))
    assert unsaved.texts("") == ["It costs $4 a month."], "a stop can drop it on its way there"
    assert unsaved.texts("Let me look.It costs $4 a month.") == [], "it is never said twice"


def test_the_next_message_is_kept_beside_the_saved_one() -> None:
    unsaved = heard(*PIECES, written("m1", "It costs $4."), written("m2", "And ", sequence=0))
    assert unsaved.texts("It costs $4.") == ["And "]


def test_a_piece_that_is_sent_again_counts_once() -> None:
    assert heard(*PIECES, PIECES[0], PIECES[1]).texts("") == ["It costs $4 a"]


def test_a_new_connection_shows_where_words_may_be_missing() -> None:
    again = (written("m1", "year, or", sequence=0, id_="later"), written("m1", " less", sequence=1))
    assert heard(*PIECES, *again).texts("") == ["It costs $4 a […] year, or less"]


def test_a_message_that_came_back_in_a_replay_is_not_repeated() -> None:
    """A replay goes straight to the state, so its message was never heard as a saved one."""
    assert heard(*PIECES).texts("It costs $4 a month.") == []


@pytest.mark.parametrize("sequence", [None, 0])
def test_only_the_agent_itself_is_heard_and_only_where_someone_listens(
    sequence: int | None,
) -> None:
    mine = written("m1", "Mine.", sequence=sequence)
    copy = written("m2", "A copy's.", sequence=sequence, thread="copy")
    note_text(mine)  # outside a turn nobody hears it, and nothing fails
    assert not wants_text()
    listened: list[Event] = []
    observation = TurnObservation(None, None, "slack")  # pyright: ignore[reportArgumentType]
    with observation.activate():
        assert not wants_text(), "no pieces are asked for where nobody keeps them"
        note_text(mine)
        observation.on_text = listened.append
        assert wants_text()
        note_text(mine)
        note_text(copy)
    assert listened == [mine]
