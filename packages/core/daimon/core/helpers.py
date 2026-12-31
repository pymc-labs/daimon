"""Helpers: agents a turn's agent asks for help inside its own turn, on any provider.

The asking agent calls the `ask_helper` MCP tool, which records a `helper_asks`
row. The process running the asking turn serves those rows (`serve_helpers`):
each ask is a turn of the helper agent, admitted for the same person in the same
channel and thread, so every rule, seal, hold, budget and confirmation applies as
if that person had asked the helper there. A helper keeps its own conversation
per thread, and a copy or temporary helper per turn (`helper_thread_key`). It posts
nothing, and its last message is the reply.
The turn shares one folder with its helpers (`daimon.core.helper_folder`): a helper pulls
it and pushes back with curl, and what it saves as outputs is added however it ends. One whose
sandbox can't reach Daimon gets the files it was shown mounted (`daimon.core.helper_mounts`).
Images and videos also ride the helper's turn directly (`helper_media`): images on
every backend, videos where the helper's backend watches them (`video_input`).
Everything stops when the asking turn ends; a helper's turn asks no helpers.
An agent may ask any other agent the person may use there while `ask_agents` is on.
An agent whose roster is `[self]` on a provider without native multiagent asks
copies of itself the same way (`daimon.core.self_helpers`), each in its own lane.
A temporary helper (`daimon.core.temporary_helpers`), also in its own lane, runs one job as
the asking agent narrowed to a sandbox and the tools it was handed, on that agent's model or
one named for it. Nothing of it is saved: its lane's model pick is cleared when the turn ends.
An agent made during the turn has only its maker's tools. It, copies and temporary helpers
share one budget (`daimon.core.helper_spend`): once spent, those running stop and no other starts.
A turn the previous release serves has no folder (its `helper_folder_token` is empty):
asks keep their upload links, and `/helper-files` serves them until it goes.
"""

from __future__ import annotations

import asyncio
import contextvars
import hashlib
import mimetypes
import secrets
import shlex
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Hashable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from pathlib import PurePosixPath

import structlog
from anthropic.types.beta.sessions import BetaManagedAgentsImageBlockParam
from daimon.core import backend_capture
from daimon.core.anthropic_guard import (
    guard_selfhosted_channel,
    independent_wake_provider_context,
)
from daimon.core.backend_refusals import refusal_card
from daimon.core.channel_backend import (
    AgentBackendRefused,
    AnsweringAgent,
    BackendActor,
    make_backend_service,
)
from daimon.core.config import load_turn_settings
from daimon.core.confirmation import (
    ApprovedConfirmation,
    AskedBy,
    ConfirmationAnswer,
    ConfirmationHook,
    ConfirmationPrompt,
)
from daimon.core.context_prompt import TurnContext
from daimon.core.errors import TurnError, UserFacingError
from daimon.core.helper_folder import (
    FOLDER_FULL,
    FOLDER_FULL_BLOCKED,
    clean_path,
    folder_commands,
    numbered_paths,
    one_file,
)
from daimon.core.helper_mounts import Mounted, mount_files, needs_mounts, reaches_daimon
from daimon.core.helper_spend import (
    BUDGET_SPENT,
    UNPRICED,
    UNREPORTED_USD,
    HelperBudget,
    HelperPrice,
    allow_what_is_left,
    helper_price,
    session_cost,
)
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.media.filenames import sanitize_title
from daimon.core.media.files import WorkspaceFile
from daimon.core.media.video import VideoAttachment, looks_like_video
from daimon.core.media.vision import (
    MAX_DOWNSCALE_SOURCE_BYTES,
    MAX_VISION_IMAGES,
    VISION_MEDIA_TYPES,
    build_image_block,
    fit_replayed_image,
)
from daimon.core.output_delivery import (
    DeliverableFile,
    OutputPostingUnavailable,
    SkippedFile,
    sweep_outputs,
)
from daimon.core.output_runtime import OutputRuntime
from daimon.core.scope import HelperTarget
from daimon.core.self_helpers import (
    WORKERS_PROFILE,
    is_self_roster,
    translates_self_roster,
)
from daimon.core.session_ports_compat import session_scope
from daimon.core.stores import file_uploads, helper_asks
from daimon.core.stores import helper_folder as folder_store
from daimon.core.stores.domain import (
    HelperAskRow,
    HelperAskState,
    HelperAskStatus,
    HelperFolderFileRow,
    HelperSetup,
    TurnOriginRow,
    helper_thread_key,
)
from daimon.core.stores.helper_folder import FolderAccess, FolderFullError, LinkEndedError
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.core.stores.turn_origins import get_active_origin, mark_serving_helpers
from daimon.core.temporary_helpers import HelperMaker, HelperRefused, helper_maker
from daimon.core.thread_model_switch import (
    ThreadPick,
    agent_pick,
    clear_helper_model,
    pick_helper_model,
)
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.core.turn import host_spend_cap
from daimon.core.turn.admission import Admission, AdmitRequest, HelperCall
from daimon.core.turn.ceiling import (
    HELPER_MARGIN_S,
    ahead_of,
    ceiling_error,
    helper_deadline,
    remaining_s,
    turn_deadline,
)
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.driver import cancel_and_drain
from daimon.core.turn.errors import AdmissionDenied, MissingTurnConfigError
from daimon.core.turn.helper_sessions import end_later
from daimon.core.turn.host_spend_cap import SpendLimitPassed
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.notices import ai_failure_copy
from daimon.core.turn.outcomes import HelperLine, TurnObservation, current_outcome
from daimon.core.turn.prepare import PreparedTurn, bind_session
from daimon.core.turn.provider_actions import (
    NativeActionResponse,
    ProviderActionHook,
    ProviderActionPrompt,
)
from daimon.core.turn.provider_events import UnsavedText
from daimon.core.turn.side_costs import count_helper_cost, follow_helper
from daimon.core.turn.state import (
    TextBlock,
    TurnState,
    UsageTotals,
    extract_final_response,
    last_tool_index,
)
from daimon.core.turn.status_lines import labelled_helpers
from daimon.core.turn_origin import current_origin_id
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: Helpers running at once for one turn; more asks wait their turn.
MAX_RUNNING = 3
#: Longest reply handed back whole; a longer one is cut, and kept whole in the folder.
MAX_REPLY_CHARS = 20_000
#: Files of an ask listed to the helper by name; the rest are counted.
MAX_LISTED = 20
#: What a copy of the asking agent is called on the card and in the folder.
COPY_NAME = "Copy"
#: What a temporary helper is called with no model named.
TEMPORARY_NAME = "Helper"
#: Longest name of a helper's directory in the folder.
MAX_DIR_CHARS = 60
#: How often the asking turn's process looks for new asks while one runs, and while
#: none does: most turns ask no agent, so an idle turn reads the database less.
POLL_S = 1.0
IDLE_POLL_S = 3.0
#: How long a stopped helper gets to end its turn before it is cancelled. One that runs
#: out of time is told to stop this long before.
STOP_GRACE_S = 15.0
NO_TIME_LEFT = "There is no time left for helpers on this message. Answer now."
#: Longest wait for the files a helper saved, well within `HELPER_MARGIN_S`: its reply waits.
COLLECT_S = 60.0
#: Turns that serve helpers: a person's own messages. A helper's, a routine's or a
#: relay's turn asks none.
SERVING_ORIGINS: frozenset[TurnContext] = frozenset({"chat", "handoff"})
_REFUSALS = {
    "balance_depleted": "the person's balance is used up",
    "cap_exceeded": "the person reached their spending cap",
    "channel_budget_exceeded": "this channel's budget is used up",
    "allowance_exhausted": "the person's allowance is used up",
    "invoker_not_allowed": "the person may not use it here",
    "writers_none": "the person may not use it here",
    "runs_elsewhere": "it is kept to other channels",
    "own_agents_only": "this channel only uses its own agents",
    "client_requester": "it can't run for someone outside the team here",
    "provider_setup_pending": "its model provider is still being set up, so ask again shortly",
    "provider_hold_cap_reached": "too many replies are running on its model right now",
    "provider_daily_cap_reached": "today's budget for its model is used up",
    "provider_daily_ceiling_reached": "today's budget for its model provider is used up",
}
#: An ask's outcome: its status and its reply.
Answered = tuple[HelperAskStatus, str]
#: Runs one ask as a turn; `lane` is a copy's or temporary helper's own key, else None.
Runner = Callable[[HelperAskRow, asyncio.Event, str | None], Awaitable[Answered]]


def refusal_words(error: Exception, helper_name: str) -> str:
    """Why a helper's turn could not start or finish, for the agent that asked. Pure."""
    if isinstance(error, AdmissionDenied):
        why = _REFUSALS.get(error.reason, "its model provider can't run it here")
        return f"{helper_name} can't run for this person: {why}."
    if isinstance(error, UserFacingError):
        return f"{helper_name} can't run: {error}"
    if isinstance(error, MAResolverMissError | MissingTurnConfigError):
        return f"{helper_name} is not set up here any more."
    if isinstance(error, TurnError) and error.kind == "ceiling":
        return f"{helper_name} ran out of time before it finished."
    if isinstance(error, TurnError) and isinstance(error.cause, SpendLimitPassed):
        limit = f"${error.cause.limit_cents / 100:.2f}"
        return f"{helper_name} was stopped: it passed the {limit} spending limit for one reply."
    if (told := ai_failure_copy(error)) is not None:
        return f"{helper_name} stopped before it finished. {told[0]}"
    return f"{helper_name} stopped with an error before it answered."


class _Quiet(TurnLifecycle):
    """A helper's turn draws nothing: its reply goes back to the agent that asked.

    `seen` is its last state, and `note` hears of each while it runs."""

    def __init__(self, note: Callable[[_Quiet, bool], None] | None = None) -> None:
        self._note = note
        self.seen = TurnState()
        self.unsaved = UnsavedText()

    def see(self, state: TurnState) -> None:
        # A turn past its time limit ends on an empty state: what it used is in the one before.
        if state.content or state.usage_totals != UsageTotals():
            self.seen = state

    def written(self) -> str:
        """All it said so far, also between its tool calls and in a message it was writing."""
        said = [block.text for block in self.seen.content if isinstance(block, TextBlock)]
        texts = (*said, *self.unsaved.texts("".join(said)))
        return "\n\n".join(text.strip() for text in texts if text.strip())

    async def on_render(self, state: TurnState) -> None:
        self.see(state)
        if self._note is not None:
            self._note(self, state.termination is not None)

    async def on_terminal_success(self, state: TurnState) -> None:
        await self.on_render(state)

    async def on_terminal_failure(self, state: TurnState, err: Exception) -> None:
        await self.on_render(state)


def helper_message(
    asker: str,
    ask: HelperAskRow,
    app_root: str | None,
    *,
    copy: bool = False,
    folder: Sequence[HelperFolderFileRow] | None = None,
    mounted: Mounted | None = None,
) -> str:
    """What a helper reads for one ask: the message, its files and how to send files back.

    Without a public URL there are no links, and `ask_helper` takes no files. With `folder`
    (the turn's shared folder, as it stands) the helper gets the files it was shown, the
    commands to pull and push the folder, and is told what it saves as outputs is added.
    `mounted` when its sandbox can't reach the folder: where its files are instead.
    Without it the helper gets the ask's own links, as the previous release gave them.
    """
    text = f"{asker} asks:\n{ask.message}"
    if copy:
        # Without the folder a copy shares no files with its asker: they move only by link.
        apart = " You share no files with it: files move only by link." if folder is None else ""
        text = f"You are a copy of {asker}, asked for help.{apart}\n\n{text}"
    if not copy or folder is not None:
        text += (
            f"\n\nIf you need something from {asker} to go on, end your reply with the "
            "question: it can answer by asking you again."
        )
    if app_root is None or ask.files_token is None:
        return text
    if mounted is not None:
        return text + mounted.words(asker, limit=MAX_LISTED)
    in_folder = {} if folder is None else {file.path: file.size for file in folder}
    if folder is not None:
        text += _folder_words(asker, ask, app_root, folder, in_folder)
    # An upload handle of a previous release's tool: the folder does not hold it.
    handles = [file for file in ask.files if file.id not in in_folder]
    base = f"{app_root}/helper-files/{ask.files_token}"
    if handles:
        # The name is a person's or an agent's; the helper pastes this line into a shell.
        saved_as = {f.id: shlex.quote(sanitize_title(f.name)) for f in handles}
        fetch = "\n".join(f'  curl -sS -o {name} "{base}/{id_}"' for id_, name in saved_as.items())
        text += f"\n\nFiles {asker} gave you; download each with:\n{fetch}"
    if folder is not None:
        return text
    return (
        f"{text}\n\nTo send files back with your reply, upload each with:\n"
        f'  curl -sS -T <file> "{base}/"\n'
        "A file you only save, even under /mnt/session/outputs, is not sent."
    )


def _folder_words(
    asker: str,
    ask: HelperAskRow,
    app_root: str,
    folder: Sequence[HelperFolderFileRow],
    shown: dict[str, int],
) -> str:
    """The part of a helper's message about the folder it shares with the agent that asked."""
    commands = folder_commands(f"{app_root}/helper-folder/{ask.files_token}")
    named = [file for file in ask.files if file.id in shown]
    # The names are a person's or an agent's; the helper pastes them into a shell.
    listed = "\n".join(
        f"  {shlex.quote(file.id)} ({shown[file.id]} bytes)" for file in named[:MAX_LISTED]
    )
    if len(named) > MAX_LISTED:
        listed += f"\n  and {len(named) - MAX_LISTED} more"
    shown_words = f"\n\nFiles {asker} points you to, in the folder:\n{listed}" if named else ""
    return (
        f"{shown_words}\n\nThe folder {asker} shares with you holds {len(folder)} "
        f"file{'' if len(folder) == 1 else 's'}. Get it with:\n  {commands.pull}\n"
        f"Put back what you changed or made with:\n  {commands.push}\n"
        f"Or one file, saved as <path> in the folder:\n  {commands.push_file}\n"
        f"Delete one file (delete_file):\n  {commands.delete_file}\n"
        "A file you save as an output is added to the folder when you finish."
    )


@dataclass(frozen=True)
class HelperMedia:
    """An ask's files a helper sees directly: images for every backend, videos where the
    helper's backend watches them, and every file for a self-hosted helper's workspace. Each
    file keeps its download line as well."""

    image_blocks: tuple[BetaManagedAgentsImageBlockParam, ...] = ()
    image_names: tuple[str, ...] = ()
    videos: tuple[VideoAttachment, ...] = ()
    files: tuple[WorkspaceFile, ...] = ()

    def note(self) -> str:
        if not self.image_names:
            return ""
        listed = ", ".join(f"`{name}`" for name in self.image_names)
        return f"[attachment] {listed} also attached as images you can see directly."


async def helper_media(
    sessionmaker: async_sessionmaker[AsyncSession],
    ask: HelperAskRow,
    *,
    in_folder: Collection[str] = (),
) -> HelperMedia:
    """The ask's images, fitted to the vision limits and to the edge a reused session can
    replay (a helper keeps its conversation), and its videos, read lazily.

    A file of `ask.files` named in `in_folder` is read from the turn's folder, any other from
    the uploads. A file that is missing, too large or unreadable stays a link only.
    """
    images: list[BetaManagedAgentsImageBlockParam] = []
    names: list[str] = []
    videos: list[VideoAttachment] = []

    async def read(handle_id: str) -> bytes | None:
        async with sessionmaker() as session:
            if handle_id in in_folder:
                return await folder_store.read_file(
                    session, origin_id=ask.origin_id, path=handle_id
                )
            row = await file_uploads.get_upload(
                session, tenant_id=ask.tenant_id, handle_id=handle_id
            )
        return None if row is None else row.content

    shared = tuple(
        WorkspaceFile(file.name, file.size, partial(read, file.id)) for file in ask.files
    )
    for file in ask.files:
        media_type = mimetypes.guess_type(file.name)[0]
        if looks_like_video(file.name, media_type):
            videos.append(
                VideoAttachment(
                    name=file.name,
                    size=file.size,
                    media_type=media_type,
                    read=partial(read, file.id),
                )
            )
            continue
        if (
            media_type not in VISION_MEDIA_TYPES
            or file.size > MAX_DOWNSCALE_SOURCE_BYTES
            or len(images) >= MAX_VISION_IMAGES
        ):
            continue
        try:
            data = await read(file.id)
            fitted = None if data is None else await asyncio.to_thread(fit_replayed_image, data)
        # A file that can't be read stays a link; the helper's turn still runs.
        except Exception as error:
            log.warning("helpers.media_read_failed", err_type=type(error).__name__)
            continue
        if fitted is not None:
            images.append(build_image_block(*fitted))
            names.append(file.name)
    return HelperMedia(tuple(images), tuple(names), tuple(videos), shared)


def _is_copy(lane: str | None, helper_agent_id: str, self_id: str | None) -> bool:
    """Whether an ask is for a copy of the asking agent: its own lane, or (an ask from the
    previous release's tool, which has no lanes) its own agent id."""
    return (lane is not None and lane.startswith("self~")) or (
        lane is None and self_id is not None and helper_agent_id == self_id
    )


def _is_temporary(conversation: str) -> bool:
    return conversation.startswith("new~")


def _last_call(deadline: datetime) -> float:
    """When a helper that must end by `deadline` is told to stop, by the loop's clock: while
    its provider has time to end it and tell what it used. At the deadline itself, some would
    run on there."""
    now = datetime.now(UTC)
    last_call = ahead_of(deadline, STOP_GRACE_S, now=now)
    return asyncio.get_running_loop().time() + remaining_s(last_call, now=now)


@dataclass
class _Desk:
    """One asking turn's helpers: what they run on and what is running now."""

    deps: TurnDeps
    request: AdmitRequest
    origin: TurnOriginRow
    asker_name: str
    # When a helper runs out of time: before the asking turn does.
    deadline: datetime
    confirm_write: ConfirmationHook | None
    provider_action: ProviderActionHook | None
    # The asking turn's own admission; only a test whose runner admits nothing leaves it out.
    admission: Admission | None = None
    # The asking agent's id when it may ask copies of itself.
    self_id: str | None = None
    # The link to the folder shared with the helpers; None without a public URL.
    folder_token: str | None = None
    # The asking agent's own sandbox can't reach that folder.
    folder_blocked: bool = False
    # The turn's record, whose `helpers` the progress card draws.
    observation: TurnObservation | None = None
    # Runs an ask; `_run` unless a test hands in its own.
    runner: Runner | None = None
    # Keyed by conversation: a helper's agent id, or a copy's or temporary helper's lane.
    running: dict[str, asyncio.Task[None]] = field(default_factory=dict[str, asyncio.Task[None]])
    # The ask each running conversation is on.
    current: dict[str, uuid.UUID] = field(default_factory=dict[str, uuid.UUID])
    stops: dict[str, list[asyncio.Event]] = field(default_factory=dict[str, list[asyncio.Event]])
    # The folder each conversation's outputs go to, one per conversation.
    dirs: dict[str, str] = field(default_factory=dict[str, str])
    # The conversations of agents made during this turn, known once each is admitted.
    made: set[str] = field(default_factory=set[str])
    # What the helpers this turn started (`shares_budget`) cost so far, together.
    budget: HelperBudget = field(default_factory=HelperBudget)
    # The thread keys that may hold a temporary helper's model, and whether its pick finished.
    picked: dict[str, bool] = field(default_factory=dict[str, bool])
    # What an ask that did not finish had written, for its answer.
    unfinished: dict[uuid.UUID, str] = field(default_factory=dict[uuid.UUID, str])
    # Where the files an ask's turn saved are, when it may have saved any.
    outputs: dict[uuid.UUID, OutputRuntime] = field(default_factory=dict[uuid.UUID, OutputRuntime])
    # The asking turn is over, and the folder with it.
    over: bool = False
    # Too little time is left for a helper; when one whose own time limit is shorter is told
    # to stop, by conversation; and the asks that ran out of time.
    out_of_time: bool = False
    last_calls: dict[str, float] = field(default_factory=dict[str, float])
    late: set[uuid.UUID] = field(default_factory=set[uuid.UUID])
    # The copies' and temporary helpers' turns, whose sessions end with this turn, by thread key.
    lanes: dict[str, PreparedTurn] = field(default_factory=dict[str, PreparedTurn])
    # What the asking agent has, for the agents it makes; read on the first ask of one.
    maker: HelperMaker | None = None
    # Each ask's own turn record, which says what it cost (`_count_costs`).
    turns: dict[uuid.UUID, TurnObservation] = field(
        default_factory=dict[uuid.UUID, TurnObservation]
    )
    # What the card calls each helper, by conversation, for the approvals it asks for.
    labels: dict[str, AskedBy] = field(default_factory=dict[str, AskedBy])

    def is_copy(self, ask: HelperAskRow | HelperAskState) -> bool:
        return _is_copy(ask.lane, ask.helper_agent_id, self.self_id)

    def shares_budget(self, conversation: str) -> bool:
        """Whether a conversation's cost counts toward the turn's budget: what the turn itself
        started, a copy, a temporary helper or an agent made during it. A saved agent's doesn't."""
        return conversation.startswith(("self~", "new~")) or conversation in self.made

    async def serve(self) -> None:
        loop, last_call = asyncio.get_running_loop(), _last_call(self.deadline)
        while True:
            for key, task in list(self.running.items()):
                if task.done():
                    del self.running[key]
                    self.current.pop(key, None)
                    self.stops.pop(key, None)
                    self.last_calls.pop(key, None)
            self.out_of_time = loop.time() >= last_call
            for key, ask_id in self.current.items():
                if self.out_of_time or loop.time() >= self.last_calls.get(key, last_call):
                    self._end_late(key, ask_id)
            try:
                async with self.deps.sessionmaker.begin() as session:
                    states = await helper_asks.list_states(session, origin_id=self.origin.id)
                    claimed = await self._claim(session, states)
            # One failed poll is retried on the next; it must not end serving, and the card
            # keeps the lines it has.
            except Exception as error:
                log.warning("helpers.poll_failed", err_type=type(error).__name__, exc_info=error)
            else:
                self._show(states)
                self._count_costs(states)
                await self._follow(states)
                for ask in claimed:
                    await self._start(ask, states)
            await asyncio.sleep(POLL_S if self.running else IDLE_POLL_S)

    async def _claim(
        self, session: AsyncSession, states: list[HelperAskState]
    ) -> list[HelperAskRow]:
        if not any(state.status == "queued" for state in states):
            return []
        return await helper_asks.claim_queued(
            session,
            origin_id=self.origin.id,
            skip_conversations=set(self.running),
            limit=MAX_RUNNING - len(self.running),
        )

    def _show(self, states: list[HelperAskState]) -> None:
        """The card's lines: one per conversation, first asked first, as its latest ask stands."""
        lines = helper_lines(states, self.self_id)
        self.labels = asked_by_helpers(lines)
        if self.observation is not None:
            self.observation.helpers = tuple(lines.values())

    def _count_costs(self, states: list[HelperAskState]) -> None:
        """What each ask's turn used so far goes on the asking turn's record, which the cost
        shown for the reply reads. Each poll reads it again: a provider may report late."""
        if self.observation is None:
            return
        for state in states:
            if (turn := self.turns.get(state.id)) is not None:
                count_helper_cost(self.observation, str(state.id), turn, status=state.status)

    async def _follow(self, states: list[HelperAskState]) -> None:
        """Stop the helpers that were told to, and close an ask no task is serving."""
        by_id = {state.id: state for state in states}
        for key, ask_id in self.current.items():
            if (state := by_id.get(ask_id)) is not None and state.stop_requested:
                self._halt(key)
        serving = set(self.current.values())
        for state in states:
            if state.status == "running" and state.id not in serving:
                await self._finish(
                    state.id, "failed", refusal_words(RuntimeError(), state.helper_name)
                )

    def _halt(self, conversation: str) -> None:
        for event in self.stops.get(conversation, []):
            event.set()

    def _end_late(self, conversation: str, ask_id: uuid.UUID) -> None:
        """Stop a helper whose time is up; one told to stop before had another reason."""
        if not any(event.is_set() for event in self.stops[conversation]):
            self.late.add(ask_id)
        self._halt(conversation)

    def _cut_short(self, ask: HelperAskRow) -> Answered:
        """How an ask that was told to stop ended."""
        if ask.id in self.late:
            return "failed", refusal_words(ceiling_error(), ask.helper_name)
        return "stopped", f"{ask.helper_name} was stopped before it finished."

    async def _start(self, ask: HelperAskRow, states: list[HelperAskState]) -> None:
        if self.out_of_time:
            await self._finish(ask.id, "failed", NO_TIME_LEFT)
            return
        if self.is_copy(ask) and ask.lane is None:
            # The previous release's tool: the copy's lane is its place among the asks.
            number = next(
                (n for n, state in enumerate(states, 1) if state.id == ask.id), len(states) + 1
            )
            ask = ask.model_copy(update={"lane": f"self~{number}"})
        if self.shares_budget(ask.conversation) and (refusal := self.budget.refusal()) is not None:
            await self._finish(ask.id, "failed", refusal)
            return
        key = ask.conversation
        cancel = asyncio.Event()
        self.stops[key] = [cancel]
        self.current[key] = ask.id
        # A fresh context: the helper's turn records its own outcome and logs,
        # never into the asking turn's.
        self.running[key] = asyncio.create_task(
            self._answer(ask, cancel), context=contextvars.Context()
        )

    async def stop(self) -> None:
        self.over = True
        for key in self.stops:
            self._halt(key)
        try:
            tasks = list(self.running.values())
            if tasks:
                _, pending = await asyncio.wait(tasks, timeout=STOP_GRACE_S)
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
            async with self.deps.sessionmaker.begin() as session:
                await helper_asks.stop_open_asks(
                    session, origin_id=self.origin.id, now=datetime.now(UTC)
                )
                states = await helper_asks.list_states(session, origin_id=self.origin.id)
            self._count_costs(states)
        finally:
            for key in self.picked:
                # One left behind must not keep the others, nor end the asking turn.
                try:
                    await self._forget_model(key)
                except Exception as error:
                    log.warning(
                        "helpers.forget_model_failed", err_type=type(error).__name__, exc_info=error
                    )
            for key, prepared in self.lanes.items():
                end_later(
                    self.deps,
                    prepared,
                    tenant_id=self.request.tenant_id,
                    platform=self.request.platform,
                    thread_key=key,
                )

    async def _answer(self, ask: HelperAskRow, cancel: asyncio.Event) -> None:
        structlog.contextvars.bind_contextvars(
            helper_ask_id=str(ask.id), helper_of=str(self.origin.id)
        )
        status: HelperAskStatus
        notes = ""
        try:
            if ask.setup is not None and ask.setup.model is not None:
                await self._keep_model(ask, ask.setup.model)
            async with self._provider_context(ask):
                status, reply = await (self.runner or self._run)(ask, cancel, ask.lane)
                # However it ended: a helper out of time or money can't be asked for them again.
                notes = (await self._collect(ask, self.outputs.pop(ask.id, None))).strip()
        # A helper's turn is a named boundary: whatever stops it is the asking
        # agent's to hear about, and must never end the asking turn.
        except Exception as error:
            log.warning("helpers.ask_failed", err_type=type(error).__name__, exc_info=error)
            status, reply = "failed", refusal_words(error, ask.helper_name)
            if cancel.is_set():  # It was told to stop, however its turn ended.
                status, reply = self._cut_short(ask)
        if status == "stopped" and self.shares_budget(ask.conversation):
            reply = self.budget.refusal() or reply
        written = self.unfinished.pop(ask.id, "")
        if written and status != "done":
            reply += f"\n\nWhat it had written so far, unfinished:\n{written}"
        if notes:  # First, so that cutting a long reply never drops it.
            reply = f"{notes}\n\n{reply}"
        await self._keep_long_reply(ask, reply)
        await self._finish(ask.id, status, reply)

    def _thread_key(self, ask: HelperAskRow) -> str:
        turn = None if ask.lane is None else self.origin.id
        return helper_thread_key(self.origin.thread_id, ask.conversation, turn=turn)

    async def _keep_model(self, ask: HelperAskRow, model: str) -> None:
        """Keep the model named for a temporary helper as its own conversation's pick."""
        key = self._thread_key(ask)
        if self.picked.get(key):
            return
        assert self.admission is not None, "a served turn keeps its admission"
        self.picked[key] = False
        async with independent_wake_provider_context():
            picked = await pick_helper_model(
                await self._asking_pick(self.admission),
                model,
                channel_id=self.request.channel_id,
                thread_key=key,
                admin=self.admission.is_admin,
            )
        if isinstance(picked, str):
            raise HelperRefused(picked)
        self.picked[key] = True

    async def _forget_model(self, thread_key: str) -> None:
        await clear_helper_model(
            self.deps.sessionmaker,
            tenant_id=self.request.tenant_id,
            platform=self.request.platform,
            thread_key=thread_key,
        )

    async def _asking_pick(self, admission: Admission) -> ThreadPick:
        """A model pick for the asking agent itself, which the thread may not route to."""
        deps, request, asking = self.deps, self.request, self.origin
        assert admission.grant is not None, "an admitted turn keeps its grant"
        subject = admission.grant.subject
        try:
            return await agent_pick(
                service=make_backend_service(
                    deps.sessionmaker,
                    deps.settings.turn if deps.settings is not None else load_turn_settings(),
                    capture_source=backend_capture.for_agent(
                        deps, account_id=admission.account_id, subject=subject
                    ),
                    deployment=deps.settings,
                ),
                anthropic=deps.anthropic,
                sessionmaker=deps.sessionmaker,
                settings=deps.settings,
                actor=BackendActor(
                    tenant_id=request.tenant_id, account_id=admission.account_id, subject=subject
                ),
                agent_name=asking.responder_name,
                ma_agent_id=asking.responder_ma_agent_id,
                platform=request.platform,
                platform_user_id=request.external_user_id,
            )
        except AgentBackendRefused as error:
            raise HelperRefused(refusal_card(error)[0]) from error

    @asynccontextmanager
    async def _provider_context(self, ask: HelperAskRow) -> AsyncIterator[None]:
        """A helper's turn runs under its own backend's guard, as a wake does, never its asker's.

        Whoever asks, a self-hosted helper never calls Anthropic; a helper on another backend
        may call that provider (it receives the ask).
        """
        request = self.request
        # Admission's own rule: with no model named, a temporary helper runs as its asker does here.
        unnamed = _is_temporary(ask.conversation) and (ask.setup is None or ask.setup.model is None)
        async with (
            independent_wake_provider_context(),
            guard_selfhosted_channel(
                self.deps.sessionmaker,
                tenant_id=request.tenant_id,
                platform=request.platform,
                channel_id=request.channel_id,
                thread_id=request.thread_id if unnamed else self._thread_key(ask),
                caller_id=request.external_user_id,
                force=ask.helper_agent_id.startswith("sh_agent_"),
                agent=AnsweringAgent.of(request.tenant_id, ask.helper_agent_id),
            ),
        ):
            yield

    def count(self, conversation: str, run: Hashable, cost: Decimal, *, ended: bool) -> None:
        """What `run`, one turn of a helper that shares the budget, cost so far. What spends
        the budget stops them all, but for a turn that just ended, which keeps its reply."""
        already = self.budget.refusal() is not None
        self.budget.note(run, cost)
        if already or self.budget.refusal() is None:
            return
        stopped = [
            key
            for key in self.current
            if self.shares_budget(key) and not (ended and key == conversation)
        ]
        log.warning("helpers.budget_ended", stopped=len(stopped))
        for key in stopped:
            self._halt(key)

    async def _finish(self, ask_id: uuid.UUID, status: HelperAskStatus, reply: str) -> None:
        try:
            async with self.deps.sessionmaker.begin() as session:
                await helper_asks.finish_ask(
                    session, ask_id=ask_id, status=status, reply=reply, now=datetime.now(UTC)
                )
        # Left open, the ask is closed by the next poll (`_follow`): its place is freed.
        except Exception as error:
            log.warning("helpers.finish_failed", err_type=type(error).__name__, exc_info=error)

    def _access(self, ask: HelperAskRow) -> FolderAccess:
        return FolderAccess(origin_id=self.origin.id, tenant_id=ask.tenant_id, ask_id=ask.id)

    def _dir(self, ask: HelperAskRow) -> str:
        """The folder this helper's files go to: its title, or its name; its own, even when
        another helper has the same title."""
        if (name := self.dirs.get(ask.conversation)) is None:
            named = COPY_NAME if self.is_copy(ask) else ask.helper_name
            stem = sanitize_title(ask.title or named)[:MAX_DIR_CHARS].strip("._-") or "helper"
            name, number = stem, 2
            while name in self.dirs.values():
                name, number = f"{stem}-{number}", number + 1
            self.dirs[ask.conversation] = name
        return name

    async def _keep_long_reply(self, ask: HelperAskRow, reply: str) -> None:
        """A reply too long to hand back whole is kept in the folder too; the cut one names it."""
        if self.folder_token is None or len(reply) <= MAX_REPLY_CHARS:
            return
        path = f"{self._dir(ask)}/reply.md"
        try:
            async with self.deps.sessionmaker.begin() as session:
                report = await folder_store.write_files(
                    session,
                    access=self._access(ask),
                    files=one_file(path, reply.encode()),
                    keep_newer=False,
                    now=datetime.now(UTC),
                )
            if report.blocked:
                log.warning("helpers.reply_not_kept", reason="blocked")
        # The finished reply is handed back, cut, whatever stopped its long copy being kept.
        except Exception as error:
            log.warning("helpers.reply_not_kept", err_type=type(error).__name__)

    async def _collect(self, ask: HelperAskRow, outputs: OutputRuntime | None) -> str:
        """Add what the helper saved as outputs to the folder, under its own directory, on every
        provider. Returns words to put with its reply when something was left out."""
        if outputs is None or self.folder_token is None or self.over:
            return ""
        directory = self._dir(ask)
        left: list[str] = []
        too_many = False
        cut_off: str | None = None
        used: set[str] = set()
        held: set[str] = set()

        async def post(file: DeliverableFile) -> None:
            nonlocal cut_off
            name = PurePosixPath(file.filename).name
            if (await asyncio.to_thread(hashlib.sha256, file.content)).hexdigest() in held:
                return
            # Some providers give whole paths, others only names: two files may share one.
            path = next(p for p in numbered_paths(f"{directory}/{name}") if p not in used)
            if clean_path(path) is None:
                left.append(name)
                return
            used.add(path)
            try:
                async with self.deps.sessionmaker.begin() as session:
                    report = await folder_store.write_files(
                        session,
                        access=self._access(ask),
                        files=one_file(path, file.content),
                        keep_newer=False,
                        now=datetime.now(UTC),
                    )
            except (FolderFullError, LinkEndedError) as error:
                full = FOLDER_FULL_BLOCKED if self.folder_blocked else FOLDER_FULL
                cut_off = f" {full}" if isinstance(error, FolderFullError) else ""
                raise OutputPostingUnavailable from error
            # The sweep would drop a file whose save failed without a word.
            except Exception as error:
                log.warning("helpers.file_not_added", err_type=type(error).__name__)
                left.append(name)
                return
            if report.blocked:
                left.append(name)

        async def skip(file: SkippedFile) -> None:
            nonlocal too_many
            if file.reason == "oversize":
                left.append(file.filename)
            elif file.reason != "link":
                too_many = True

        try:
            async with asyncio.timeout(COLLECT_S):
                async with self.deps.sessionmaker() as session:
                    # Content the helper already put in the folder itself is not added again.
                    held = await folder_store.list_hashes_by(
                        session, origin_id=self.origin.id, ask_id=ask.id
                    )
                await sweep_outputs(
                    outputs,
                    post=post,
                    on_skip=skip,
                    max_bytes=file_uploads.MAX_UPLOAD_BYTES,
                    tenant_id=ask.tenant_id,
                    platform=self.request.platform,
                )
        except OutputPostingUnavailable:
            pass
        # Never lose the reply over its files, nor hold it for them.
        except Exception as error:
            log.warning("helpers.collect_failed", err_type=type(error).__name__)
            cut_off = ""
        words = ""
        if left:
            shown = ", ".join(left[:5]) + (f" and {len(left) - 5} more" if len(left) > 5 else "")
            words += f"\n\nNot added to the folder: {shown}."
        if too_many:
            words += "\n\nSome files were not added to the folder: there were too many at once."
        if cut_off is not None:
            words += f"\n\nThe folder could not take all its files.{cut_off}"
        return words

    async def _run(self, ask: HelperAskRow, cancel: asyncio.Event, lane: str | None) -> Answered:
        """One ask as a turn of the helper. It runs in the asking turn's slot, which
        waits meanwhile; taking a slot of its own could wait on the asking turn."""
        from daimon.core.turn.admission import admit_helper, backend_facts, running_on
        from daimon.core.turn.run import run_prepared_turn
        from daimon.core.turn_origin import render_turn_origin, turn_origin

        deps, request, asking = self.deps, self.request, self.origin
        temporary, setup = _is_temporary(ask.conversation), ask.setup
        if temporary and setup is None:
            setup = HelperSetup()  # Never without limits.
        assert self.admission is not None, "a served turn keeps its admission"
        if ask.lane is None and self.maker is None:
            self.maker = await helper_maker(deps, self.admission, since=asking.created_at)
        call = HelperCall(
            target=HelperTarget(
                ma_agent_id=ask.helper_agent_id,
                # A copy or a temporary helper runs as the asking agent, whose servers and
                # settings Daimon finds by that agent's name, never by what the helper is called.
                name=asking.responder_name if ask.lane is not None else ask.helper_name,
            ),
            thread_key=self._thread_key(ask),
            asked_by=asking.responder_ma_agent_id,
            asked_on=running_on(self.admission)["provider"],
            setup=setup,
            maker=self.maker if ask.lane is None else None,
            asking=self.admission.agent,
            money=self.budget.left(),
        )
        admission = await admit_helper(deps, request, call, now=datetime.now(UTC))
        observation = admission.observation
        assert observation is not None, "an admitted turn keeps its observation"
        self.turns[ask.id] = observation
        own = turn_deadline(now=datetime.now(UTC), ceiling_s=admission.turn_ceiling_s)
        deadline = min(self.deadline, own)
        self.last_calls[ask.conversation] = _last_call(deadline)
        if self.observation is not None:
            follow_helper(observation, self.observation, str(ask.id))
        if ask.lane is None and admission.limits is not None:
            self.made.add(ask.conversation)
        price: HelperPrice | None = None
        if self.shares_budget(ask.conversation):
            # Checked before too, but an agent made this turn is known as one only here.
            if (refusal := self.budget.refusal()) is not None:
                return "failed", refusal
            price = await helper_price(deps, admission, now=datetime.now(UTC))
            if price is None:
                # Its cost could not be counted toward the budget: it never starts.
                raise HelperRefused(UNPRICED)
        runs: list[_Quiet] = []
        leads: dict[str, _Quiet] = {}

        def tally(run: _Quiet, ended: bool, *, final: bool = False) -> None:
            if price is None:
                return
            stopped = cancel.is_set() and run is runs[-1] and observation.sent
            cost = price.cost(run.seen, ended=final, stopped=stopped)
            # The copies its provider ran for it, which its own usage leaves out.
            sides = [side.usd for key, side in observation.side_costs.items() if led_by(key) is run]
            cost += sum((usd for usd in sides if usd is not None), Decimal(0))
            if final and None in sides:
                cost += UNREPORTED_USD
            self.count(ask.conversation, run, cost, ended=ended)

        def led_by(copy: str) -> _Quiet:
            """The run a copy worked for: the one that ran when it was first seen, which
            is by that run's last render."""
            return leads.setdefault(copy, runs[-1])

        def counted() -> _Quiet:
            runs.append(_Quiet(tally))
            observation.on_text = runs[-1].unsaved.hear
            return runs[-1]

        def heard(usd: Decimal, run: _Quiet | None = None) -> None:
            """Its cost as it runs, which some providers leave out of its state until it is
            over. This may be all it cost, so the helper that passes the limit stops the
            others, and itself only once it costs more: then it still runs."""
            if self.budget.refusal() is not None:
                self._halt(ask.conversation)
            self.count(ask.conversation, run or runs[-1], usd, ended=True)

        if price is not None:
            observation.on_spend = heard
        folder: list[HelperFolderFileRow] | None = None
        if self.folder_token is not None:
            async with deps.sessionmaker() as session:
                folder = await folder_store.list_files(session, origin_id=asking.id)
        # Read before the session is bound, so nothing here can skip its cleanup.
        media = await helper_media(
            deps.sessionmaker, ask, in_folder=[file.path for file in folder or []]
        )
        prepared = await bind_session(
            deps,
            admission,
            tenant_id=request.tenant_id,
            platform=request.platform,
            external_user_id=request.external_user_id,
            thread_id=call.thread_key,
            session_account_id=admission.account_id,
            reuse_existing=True,
            deadline=deadline,
        )
        if ask.lane is not None:
            self.lanes[call.thread_key] = prepared
        before = await allow_what_is_left(deps, prepared)

        async def follow_cost(before: Decimal) -> None:
            """Claude tells what the copies it leads cost only once the turn is over. Its
            session, which may be replaced partway, tells what all of them cost so far."""
            while True:
                await asyncio.sleep(host_spend_cap.POLL_INTERVAL_S)
                session_id = observation.session_id or prepared.ma_session_id
                try:
                    usd, _ = await session_cost(deps, admission, session_id)
                except Exception as error:
                    log.warning(
                        "helpers.cost_unread", err_type=type(error).__name__, exc_info=error
                    )
                    continue
                first = session_id == prepared.ma_session_id
                heard(usd - before if first else usd, runs[0 if first else -1])

        async def mount(session_id: str) -> Mounted | None:
            if folder is None or not needs_mounts(deps, admission, tenant_id=request.tenant_id):
                return None
            return await mount_files(
                deps,
                session_id,
                media.files,
                ask_id=ask.id,
                scope=session_scope(
                    tenant_id=request.tenant_id,
                    account_id=prepared.session_account_id,
                    call_site="helper_mounts",
                ),
                # Past the asking turn's own end, so past any use of them.
                delete_after=self.deadline + timedelta(seconds=2 * HELPER_MARGIN_S),
                cancel=cancel,
            )

        async with turn_origin(
            deps.sessionmaker,
            tenant_id=request.tenant_id,
            account_id=admission.account_id,
            platform=asking.platform,
            parent_channel_id=asking.parent_channel_id,
            thread_id=asking.thread_id,
            responder_ma_agent_id=admission.agent.id,
            responder_name=admission.config.agent_name or admission.agent.name,
            role=asking.role,
            sender_foreign=admission.hold is not None and admission.hold.client,
            shared_channel=admission.shared_channel,
            platform_channel_id=asking.platform_channel_id,
            helper_of=asking.id,
            helper_key=call.thread_key if ask.lane else None,
        ) as origin:
            continued = prepared.continuity.state == "continued"

            def told(mounted: Mounted | None) -> str:
                message = helper_message(
                    self.asker_name,
                    ask,
                    deps.mcp.app_root_url,
                    copy=self.is_copy(ask),
                    folder=folder,
                    mounted=mounted,
                )
                if setup is None or DAIMON_SERVER_NAME in setup.tools:
                    # What Daimon's own tools ask for; a helper without them has no use for it.
                    controls = render_turn_origin(
                        origin,
                        **backend_facts(admission),
                        session_state=None if continued else prepared.continuity.session_state(),
                        effective_is_admin=admission.is_admin,
                    )
                    message = f"{controls}\n\n{message}"
                note = media.note()
                return f"{message}\n\n{note}" if note else message

            message = told(await mount(prepared.ma_session_id))

            async def reseed() -> str:
                """The message for a session that replaced this one: it has none of the mounts."""
                async with deps.sessionmaker() as session:
                    live = await get_live_thread_session(
                        session,
                        tenant_id=request.tenant_id,
                        platform=request.platform,
                        thread_id=call.thread_key,
                        account_id=prepared.session_account_id,
                    )
                return message if live is None else told(await mount(live.ma_session_id))

            def recovered(fresh: asyncio.Event) -> TurnLifecycle:
                # A replaced session's stop switch follows it; what the first cost still counts.
                self.stops.setdefault(ask.conversation, []).append(fresh)
                if cancel.is_set():
                    fresh.set()
                return counted()

            def label() -> AskedBy | None:
                return self.labels.get(ask.conversation)

            following = (
                [asyncio.create_task(follow_cost(before), name="helpers.follow_cost")]
                if price is not None and before is not None
                else []
            )
            try:
                outcome = await run_prepared_turn(
                    deps,
                    prepared,
                    tenant_id=request.tenant_id,
                    platform=request.platform,
                    thread_id=call.thread_key,
                    external_user_id=request.external_user_id,
                    user_message=message,
                    image_blocks=media.image_blocks or None,
                    video_attachments=media.videos,
                    workspace_files=media.files,
                    request_text=ask.message,
                    lifecycle=counted(),
                    cancel=cancel,
                    reseed_user_message=reseed,
                    recovery_lifecycle=recovered,
                    origin="helper",
                    attended=True,
                    deadline=deadline,
                    confirm_write=_asked_by(self.confirm_write, label),
                    provider_action=_in_thread(self.provider_action, asking.thread_id, label),
                )
                # Some providers report what a turn used only after its last render.
                runs[-1].see(outcome.state)
                # A turn that used no tool made no files; on Claude, looking would wait seconds.
                if outcome.outputs is not None and last_tool_index(runs[-1].seen.content) >= 0:
                    self.outputs[ask.id] = outcome.outputs
            finally:
                # Also when the turn raised, and for a session that was replaced.
                for run in runs:
                    tally(run, True, final=True)
                    self.unfinished[ask.id] = run.written() or self.unfinished.get(ask.id, "")
                await cancel_and_drain(*following)
        if cancel.is_set():
            return self._cut_short(ask)
        stop = outcome.state.stop_reason
        if stop is not None and str(stop.type) == "budget_reached":
            return "failed", BUDGET_SPENT
        if outcome.state.error is not None:
            log.warning("helpers.turn_errored", kind=outcome.state.error.kind)
            return "failed", refusal_words(outcome.state.error, ask.helper_name)
        reply = extract_final_response(outcome.state.content).strip()
        return "done", reply or f"{ask.helper_name} finished without a reply."


def helper_lines(states: Sequence[HelperAskState], self_id: str | None) -> dict[str, HelperLine]:
    """One line per conversation, first asked first, as its latest ask stands."""
    lines: dict[str, HelperLine] = {}
    for state in states:
        name = (
            COPY_NAME if _is_copy(state.lane, state.helper_agent_id, self_id) else state.helper_name
        )
        lines[state.conversation] = HelperLine(name, state.title, state.status)
    return lines


def asked_by_helpers(lines: dict[str, HelperLine]) -> dict[str, AskedBy]:
    """What an approval card says of each conversation's helper, numbered as its progress
    line is."""
    return {
        conversation: AskedBy(
            name=None if line.name == TEMPORARY_NAME else line.name, title=line.title
        )
        for conversation, line in zip(lines, labelled_helpers(tuple(lines.values())), strict=True)
    }


async def asking_helper(session: AsyncSession, origin: TurnOriginRow) -> AskedBy | None:
    """The helper whose turn `origin` is, as its progress line names it, for an approval card
    that turn raised; None when `origin` is no helper's."""
    if origin.helper_of is None:
        return None
    states = await helper_asks.list_states(session, origin_id=origin.helper_of)
    asker = await helper_asks.asker_agent(session, origin_id=origin.helper_of)
    mine = next(
        (
            state.conversation
            for state in states
            if origin.session_thread_id
            == helper_thread_key(
                origin.thread_id,
                state.conversation,
                turn=None if state.lane is None else origin.helper_of,
            )
        ),
        None,
    )
    if mine is None:  # its asks are gone: the card still goes out, as the helper's
        return None
    return asked_by_helpers(helper_lines(states, asker))[mine]


def _asked_by(
    hook: ConfirmationHook | None, label: Callable[[], AskedBy | None]
) -> ConfirmationHook | None:
    """``hook`` with each card saying which helper asked."""
    if hook is None:
        return None

    async def asked(prompt: ConfirmationPrompt) -> ConfirmationAnswer | ApprovedConfirmation:
        return await hook(prompt.model_copy(update={"asked_by": label()}))

    return asked


def _in_thread(
    hook: ProviderActionHook | None, thread_id: str, label: Callable[[], AskedBy | None]
) -> ProviderActionHook | None:
    """``hook`` with prompts placed in the asking thread, and saying which helper asked: the
    helper's session runs under its own key, but the person answers where they asked."""
    if hook is None:
        return None

    async def placed(prompt: ProviderActionPrompt) -> NativeActionResponse | None:
        requester = replace(prompt.context.requester, thread_id=thread_id)
        context = replace(prompt.context, requester=requester)
        return await hook(replace(prompt, context=context, asked_by=label()))

    return placed


def _copies_profile(admission: Admission) -> str | None:
    """The turn's profile when its agent's roster is `[self]` and the provider has no
    native multiagent, which would run the roster itself."""
    revision = admission.backend_revision
    roster = admission.agent.multiagent
    if (
        revision is None
        or roster is None
        or not translates_self_roster(revision.profile)
        or not is_self_roster(roster.agents, admission.agent.id)
    ):
        return None
    return revision.profile


def asks_copies(admission: Admission) -> bool:
    """Whether the turn's agent asks copies of itself through `ask_helper`."""
    return _copies_profile(admission) not in (None, WORKERS_PROFILE)


def copies_as_workers(admission: Admission) -> bool:
    """Whether the harness runs the copies as workers of the reply, `MAX_RUNNING` at once."""
    return _copies_profile(admission) == WORKERS_PROFILE


def person_asked(admission: Admission) -> bool:
    """Whether a person asked for this reply: their message, or an agent chat message a
    signed-in person sent; never a wake, an agent's key or a helper's own turn."""
    grant, request = admission.grant, admission.request
    return (
        grant is not None
        and grant.asked_by is None
        and (
            grant.human_invocation
            or (request is not None and request.origin == "agent_chat" and request.signed_in_person)
        )
    )


def runs_workers(admission: Admission) -> bool:
    """Whether this reply runs its agent's copies as workers: by the rule helpers serve by,
    only a reply a person asked for (`person_asked`)."""
    return copies_as_workers(admission) and person_asked(admission)


async def _wind_down(serving: asyncio.Task[None], desk: _Desk) -> None:
    serving.cancel()
    await asyncio.gather(serving, return_exceptions=True)
    await desk.stop()


@asynccontextmanager
async def serve_helpers(
    deps: TurnDeps,
    admission: Admission,
    *,
    origin: TurnContext,
    deadline: datetime | None,
    confirm_write: ConfirmationHook | None,
    provider_action: ProviderActionHook | None,
) -> AsyncIterator[None]:
    """Run this turn's helper asks while the turn runs; stop them all when it ends.

    A no-op unless a person invoked the turn (a message, not a wake), it has a
    trusted origin, and its agent may ask other agents here (`ask_agents`) or copies
    of itself.
    """
    origin_id = current_origin_id.get()
    if (
        origin not in SERVING_ORIGINS
        or origin_id is None
        or not person_asked(admission)
        or admission.request is None
    ):
        yield
        return
    copies = asks_copies(admission)
    if not copies and not admission.feature_on("ask_agents"):
        yield
        return
    async with deps.sessionmaker() as session:
        asking = await get_active_origin(
            session,
            origin_id=origin_id,
            tenant_id=admission.request.tenant_id,
            account_id=admission.account_id,
            platform=admission.request.platform,
            now=datetime.now(UTC),
        )
    if asking is None or asking.helper_of is not None:
        yield
        return
    # Without a public URL the folder has no link: nothing is shared, as before.
    folder_token = secrets.token_urlsafe(24) if deps.mcp.app_root_url else None
    folder_blocked = folder_token is not None and not reaches_daimon(
        deps, admission, tenant_id=admission.request.tenant_id
    )
    now = datetime.now(UTC)
    desk = _Desk(
        deps=deps,
        request=admission.request,
        origin=asking,
        asker_name=admission.config.agent_name or admission.agent.name,
        deadline=helper_deadline(deadline or turn_deadline(now=now), now=now),
        confirm_write=confirm_write,
        provider_action=provider_action,
        admission=admission,
        self_id=admission.agent.id if copies else None,
        folder_token=folder_token,
        folder_blocked=folder_blocked,
        observation=current_outcome.get(),
    )
    async with deps.sessionmaker.begin() as session:
        await mark_serving_helpers(
            session,
            origin_id=asking.id,
            self_helpers=copies,
            folder_token=folder_token,
            folder_blocked=folder_blocked,
        )
    serving = asyncio.create_task(desk.serve())
    try:
        yield
    finally:
        # Helpers stop even when the asking turn is cancelled meanwhile.
        stopping = asyncio.create_task(_wind_down(serving, desk))
        try:
            await asyncio.shield(stopping)
        except asyncio.CancelledError:
            await stopping
            raise
