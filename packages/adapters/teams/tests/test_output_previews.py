"""An agent's `<file>.preview.png` and its document reach a chat together, or neither does.
A document too large to send leaves its picture: that is all the person can get of it."""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from random import Random

from daimon.adapters.teams.output_delivery import is_preview_output, pictured_documents
from daimon.core.output_delivery import (
    DeliverableFile,
    NoticedFiles,
    SkippedFile,
    sweep_outputs,
)
from daimon.testing.gemini_outputs import GeminiChat, gemini_chat
from daimon.testing.session_outputs import SessionOutputs
from hypothesis import given, settings
from hypothesis import strategies as st

MAX_BYTES = 8
FOLDERS = ("", "aa/", "outputs/", "outputs/sub/", "zz/")
# One saved name: a chat shows each of these as `Q<n>_plan`, whatever the case.
SPELLINGS = ("Q{} plan", "Q{}_plan", "q{}(plan")


@dataclass(frozen=True)
class Made:
    """A file the test put in the workspace, with what it is known to be."""

    folder: str
    name: str
    subject: int
    picture: bool = False
    size: int = 1
    old: bool = False

    @property
    def path(self) -> str:
        return self.folder + self.name


@st.composite
def subjects(draw: st.DrawFn, number: int) -> list[Made]:
    """Up to three copies of one document, and perhaps a picture of it."""

    def spelled() -> str:
        return draw(st.sampled_from(SPELLINGS)).format(number)

    made = [
        Made(
            folder,
            spelled() + draw(st.sampled_from((".pdf", ""))),
            number,
            size=draw(st.sampled_from((1, 1, 1, MAX_BYTES + 1, 0))),
            old=draw(st.booleans()),
        )
        for folder in draw(st.lists(st.sampled_from(FOLDERS), max_size=3))
    ]
    if draw(st.booleans()):
        folder = draw(st.sampled_from(FOLDERS))
        name = spelled() + ".pdf.preview.png"
        made.append(Made(folder, name, number, picture=True, old=draw(st.booleans())))
    return made


@st.composite
def workspaces(draw: st.DrawFn) -> list[Made]:
    made = [
        m for n in range(draw(st.integers(0, 6) | st.integers(10, 12))) for m in draw(subjects(n))
    ]
    fillers = draw(st.sampled_from((0, 1, 8, 9, 10, 11)))
    made += [Made("outputs/", f"t{n}.csv", 100 + n) for n in range(fillers)]
    work = draw(st.sampled_from((0, 0, 1, 25)))
    made += [Made("aa/", f"w{n}.csv", 200 + n, old=True) for n in range(work)]
    return list({m.path: m for m in made}.values())


def _documents_of(picture: Made, listed: Sequence[Made]) -> list[Made]:
    """The copies `picture` may stand for: in its own folder, else shared, else any."""
    copies = [m for m in listed if m.subject == picture.subject and not m.picture and m.size]
    own = [m for m in copies if m.folder == picture.folder]
    return own or [m for m in copies if m.folder.startswith("outputs/")] or copies


async def _listed(chat: GeminiChat, made: dict[str, Made]) -> list[Made]:
    return [made[output.filename] for output in await chat.runtime.list_outputs()]


# About 6 s: each example runs whole turns through the real driver, hence the fixed count.
@settings(max_examples=40, deadline=None)
@given(workspace=workspaces(), shuffle=st.randoms(use_true_random=False))
async def test_a_picture_goes_with_its_document_whatever_the_listing(
    workspace: list[Made], shuffle: Random
) -> None:
    made = {m.path: m for m in workspace}
    chat = await gemini_chat()
    if any(m.old for m in workspace):
        await chat.turn({m.path: b"x" * m.size for m in workspace if m.old})
        await chat.runtime.list_outputs()
    await chat.turn({m.path: b"x" * m.size for m in workspace})

    def shared(m: Made) -> bool:
        subject = (other for other in workspace if other.subject == m.subject)
        return any(other.folder.startswith("outputs/") for other in subject)

    noticed, sent = NoticedFiles(), list[list[Made]]()
    more_promised, limit_reached = True, False
    while more_promised or sent[-1]:
        listed = await _listed(chat, made)
        reply, skipped = list[Made](), list[SkippedFile]()

        async def post(file: DeliverableFile, reply: list[Made] = reply) -> None:
            reply.append(made[file.filename])

        async def on_skip(file: SkippedFile, skipped: list[SkippedFile] = skipped) -> None:
            skipped.append(file)

        await sweep_outputs(
            chat.runtime,
            post=post,
            on_skip=on_skip,
            max_bytes=MAX_BYTES,
            noticed=noticed,
            order=lambda names: shuffle.sample(range(len(names)), len(names)),
            previews=pictured_documents,
        )
        for picture in (m for m in reply if m.picture):
            documents = _documents_of(picture, listed)
            assert not documents or any(m in reply or m.size > MAX_BYTES for m in documents), (
                "never without a document that could go"
            )
        assert sum(not m.picture for m in reply) <= 10
        alone = [m for m in reply if m.picture and not set(_documents_of(m, listed)) & set(reply)]
        assert len(alone) <= 10
        if sent:
            assert more_promised or not reply, "nothing more goes unless it was announced"
            assert all(shared(m) for m in reply), "a work file goes in the first reply or never"
        more_promised = any(file.reason == "count" for file in skipped)
        limit_reached = limit_reached or more_promised
        sent.append(reply)

    arrived = Counter(m for reply in sent for m in reply)
    assert not arrived or max(arrived.values()) == 1, "each file once"
    for m in workspace:
        meant = m.folder.startswith("outputs/") or (m.old and not limit_reached)
        if meant and not m.picture:
            assert arrived[m] == (0 < m.size <= MAX_BYTES), f"{m.path} was meant for the person"
        if meant and m.picture and not _documents_of(m, workspace):
            assert arrived[m] == 1, "a picture of no listed document is an ordinary picture"
    left = await _listed(chat, made)
    assert all(m.size > MAX_BYTES for m in left), "only a file too large to send stays"


async def test_a_picture_follows_its_document_and_other_files_keep_their_places() -> None:
    names = ["a.csv", "Q3 report.pdf.preview.png", "b.png", "Q3 report.pdf", "x.preview.png"]
    posted: list[tuple[str, bool]] = []

    async def post(file: DeliverableFile) -> None:
        posted.append((file.filename, file.previewed))

    outputs = SessionOutputs(dict.fromkeys(names, b"x"))
    await sweep_outputs(outputs, post=post, previews=pictured_documents)
    assert posted == [
        ("a.csv", False),
        ("b.png", False),
        ("Q3 report.pdf", True),
        ("Q3 report.pdf.preview.png", False),
        ("x.preview.png", False),
    ]


async def test_a_picture_waits_when_its_document_failed_to_arrive() -> None:
    outputs = SessionOutputs({"deck.pdf": b"x", "deck.pdf.preview.png": b"p"})
    posted: list[str] = []

    async def post(file: DeliverableFile) -> None:
        if not posted and not is_preview_output(file.filename):
            posted.append("failed")
            raise RuntimeError("upload failed")
        posted.append(file.filename)

    for _ in range(2):
        await sweep_outputs(outputs, post=post, previews=pictured_documents)
    assert posted == ["failed", "deck.pdf", "deck.pdf.preview.png"]


async def test_a_picture_of_a_document_too_large_to_send_still_goes() -> None:
    outputs = SessionOutputs({"deck.pdf": b"x" * (MAX_BYTES + 1), "deck.pdf.preview.png": b"p"})
    posted: list[str] = []

    async def post(file: DeliverableFile) -> None:
        posted.append(file.filename)

    await sweep_outputs(outputs, post=post, max_bytes=MAX_BYTES, previews=pictured_documents)
    assert posted == ["deck.pdf.preview.png"]


async def _sweeps(chat: GeminiChat, replies: int) -> list[list[tuple[str, bool]]]:
    sent: list[list[tuple[str, bool]]] = []
    for _ in range(replies):
        reply: list[tuple[str, bool]] = []

        async def post(file: DeliverableFile, reply: list[tuple[str, bool]] = reply) -> None:
            reply.append((file.filename.removeprefix("outputs/"), file.previewed))

        await sweep_outputs(
            chat.runtime, post=post, max_bytes=MAX_BYTES, previews=pictured_documents
        )
        sent.append(reply)
    return sent


async def test_ten_documents_keep_their_pictures_beside_other_pictures() -> None:
    chat = await gemini_chat()
    pairs = {f"outputs/d{n}.pdf{end}": b"x" for n in range(10) for end in ("", ".preview.png")}
    await chat.turn({"outputs/a.preview.png": b"p", **pairs})
    [first, second] = await _sweeps(chat, 2)
    assert {name for name, _ in first} == {"a.preview.png", *(p[8:] for p in pairs)}
    assert second == [], "no picture is left to arrive alone"


async def test_a_picture_too_large_to_send_does_not_stand_for_its_document() -> None:
    chat = await gemini_chat()
    await chat.turn(
        {"outputs/deck.pdf": b"x", "outputs/deck.pdf.preview.png": b"p" * (MAX_BYTES + 1)}
    )
    assert await _sweeps(chat, 1) == [[("deck.pdf", False)]], "Teams makes a thumbnail instead"


async def test_a_file_named_only_as_a_preview_pictures_nothing() -> None:
    chat = await gemini_chat()
    await chat.turn({"outputs/.preview.png": b"p", "outputs/file": b"x"})
    [reply] = await _sweeps(chat, 1)
    assert sorted(reply) == [(".preview.png", False), ("file", False)]
