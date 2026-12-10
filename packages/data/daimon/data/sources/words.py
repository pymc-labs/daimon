"""Every line `daimon sources` prints, in one place: the plan `start` shows, the status of a
source, `publish`'s answer, and what `retire`, `resume`, `purge`, `word-handling` and `scrub`
say.

A status is one block per source. Its first line says where the source stands (the state, the
first that holds in `state_of`'s order); a retired, purging or purged source has that line
alone (`closed`), which `start` and `publish` print too. A source not yet readable says
"Copying, not yet readable." first, and "Nothing is owed. Publish it" where a readable one says
"Up to date.". The lines below it are the status parts' (`daimon.data.status_parts`), each
from one of the functions here: how far a first copy got, why the whole source waits, the days
and rooms the marks owed hide, each room Discord holds back or the bot cannot read, what the
copy may read now and what is overdue, how the copy worker is doing, and a change of word
handling under way.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Final

from daimon.data.copy.state import PausedKind
from daimon.data.sources.plan import FORUM, MEDIA, Channel, SourcePlan
from daimon.data.sources.status import HeldRoom, HeldWhat, SourceStatus
from daimon.data.status import CLOSED, Closed, SourceState
from daimon.data.store import Unready

OFF: Final = "Demo chat is off for this server."
ALL_EXCLUDED: Final = "Every channel is excluded, so nothing will be copied."
NOTHING_COPIED: Final = "No server is being copied."
_PARENT: Final[dict[HeldWhat, str]] = {
    "refused": "Discord refused the list of its archived threads.",
    "not_readable": "the bot cannot read this channel now, so its archived threads cannot be "
    "checked. What was copied stays until the bot can read it again or Discord says it is "
    "gone.",
    "paging_stuck": "more than 100 of its threads were archived at the same moment, and "
    "Discord's paging cannot get past them. Its older archived threads are not copied.",
    "thread_gone": "Discord refused to say whether this deleted thread is gone. Its days stay "
    "hidden until it answers.",
    "thread": "Discord refused to read it. It is copied once Discord answers.",
    "room": "Discord refused to read the room again. Its days stay hidden until it answers.",
}
_CLOSED: Final[Mapping[Closed, str]] = {
    "retired": "Server {g} is retired: nobody can read it and it is not copying. "
    "Resume it: daimon sources resume --guild {g}",
    "purging": "Server {g} is being purged. Finish it: daimon sources purge --guild {g}",
    "purged": "Server {g} was purged. Its copy is gone for good and cannot be started again.",
}
_STATE: Final[dict[SourceState, str]] = {
    "off": OFF,
    "not_started": "Not copying.",
    "stopped": "Stopped.",
    "first_copy": "The first copy is running.",
    "waiting": "Not up to date.",
    "catching_up": "Catching up with recent changes.",
    "up_to_date": "Up to date.",
}


def turn_on(guild: str) -> str:
    return f"Turn it on: daimon features set demo_workspace on --guild {guild}"


def wrong_workspace(guild: str, own: uuid.UUID, named: str) -> str:
    """`--tenant` names a team that is not the server's own."""
    return (
        f"Server {guild} is copied only into its own team, {own}, not {named}. "
        "Leave out --tenant to use the server's own team."
    )


def _command(name: str, guild: str) -> str:
    return f"daimon sources {name} --guild {guild}"


def _first_lower(sentence: str) -> str:
    return sentence if sentence.startswith("Demo chat") else sentence[0].lower() + sentence[1:]


def held_line(held: HeldRoom) -> str:
    """One room Discord holds back, and why."""
    if held.what == "day" and held.day is not None:
        return f"{held.name}: Discord refused to read {held.day:%d %b %Y} again."
    return f"{held.name}: {_PARENT[held.what]}"


def hidden(days: int, rooms: int) -> str | None:
    """How many days and whole rooms the marks owed hide; None when none."""
    parts = [
        f"{n} {what}{'' if n == 1 else 's'}"
        for n, what in ((days, "day"), (rooms, "whole room"))
        if n
    ]
    if not parts:
        return None
    verb = "is" if days + rooms == 1 else "are"
    return f"{' and '.join(parts)} {verb} hidden until read again."


def credential_refused(since: datetime | None) -> str:
    """Discord refused the bot's token: nothing is copied until an operator puts a new one in
    place and clears the stop. The token is never named."""
    when = "" if since is None else f" on {since:%d %b %H:%M} UTC"
    return (
        f"Discord refused the bot's token{when}, so no server is copied. Put a new bot token "
        "in place, then: daimon sources clear-stop"
    )


def cleared_lines(done: str) -> list[str]:
    """What `clear-stop` says, by what it did (`daimon.data.copy.stop.Cleared`)."""
    match done:
        case "cleared":
            return [
                "Cleared the stop of the token that was refused. A copy worker still using "
                "that token stays stopped."
            ]
        case "in_use":
            return [
                "The token that was refused is still the one in use. Put a new bot token in "
                "place first, then run this again."
            ]
        case _:
            return ["No bot token was refused; nothing changed."]


def review_line(guild: str, n: int, limit: int, digest: str) -> str:
    """Held days beyond the delete limit: what to approve, and the command."""
    held = _days(n)
    verb = "is" if n == 1 else "are"
    return (
        f"{held} Discord no longer shows {verb} hidden and kept: more than the {limit} the "
        f"copy removes by itself. See them: {_command('review', guild)} "
        f"Remove them: {_command('approve-delete', guild)} --set {digest}"
    )


def review_removing(n: int) -> str:
    """Held days within the delete limit, which the copy removes at its next pass."""
    verb = "is" if n == 1 else "are"
    return f"{_days(n)} Discord no longer shows {verb} hidden, and removed at the next pass."


def paused_line(
    guild: str, name: str, kind: PausedKind, day: date, channel_id: str, *, lists: bool = False
) -> str:
    """What Discord refused too many times in a row, which waits for an operator: a day, a held
    day read again, or a whole room or thread (`kind`). `lists`: the room's threads are not
    listed meanwhile."""
    what = {
        "edit": f"to read {day:%d %b %Y}",
        "delete": f"to read {day:%d %b %Y}",
        "review": f"to read the hidden day {day:%d %b %Y} again",
        "room_edit": "to read the room again after a change",
        "room_delete": "to say whether the room still exists",
        "thread_gone": "to say whether the thread still exists",
    }[kind]
    threads = ", and lists none of its threads" if lists else ""
    return (
        f"{name}: Discord refused {what} too many times, so the copy stopped asking{threads}. "
        f"Try again: {_command('retry', guild)} --room {channel_id}"
    )


def review_lines(
    guild: str, days: Sequence[tuple[str, date, str]], digest: str, *, deletable: bool
) -> list[str]:
    """What `review` shows: each held room with its days, and the command to remove them, or,
    while held days are not `deletable`, that they are kept and how to remove the copy now.
    `days` is (room name, as `room_names` gives it, day, why) per held day."""
    if not days:
        return [f"Server {guild} has no days held for review."]
    out = [f"Server {guild}: {_days(len(days))} Discord no longer shows are hidden and kept."]
    rooms: dict[str, list[str]] = {}
    for name, day, why in days:
        rooms.setdefault(name, []).append(f"{day:%d %b %Y} ({_WHY[why]})")
    for name, held in rooms.items():
        out.append(f"  {name}: {', '.join(held)}")
    if not deletable:
        return [*out, *kept_lines(guild)]
    out.append(f"Remove them: {_command('approve-delete', guild)} --set {digest}")
    out.append("The copy reads each day once more first, and keeps any it finds.")
    return out


def kept_lines(guild: str) -> list[str]:
    """While held days are not removed: they are kept, and the one way to remove a copy now."""
    return [
        "This release keeps them: they stay hidden until a later release can delete them.",
        "To remove a room's copy now, leave the room out: "
        f"{_command('start', guild)} --exclude <room>",
    ]


def review_kept(guild: str, n: int, rooms: Sequence[str]) -> str:
    """Held days while none is removed: how many, that Discord no longer shows them, that they
    are kept, the `rooms` they are in, as `room_names` gives them (a room the bot lost by mistake
    shows here), and the command that lists them."""
    verb = "is" if n == 1 else "are"
    where = rooms[-1] if len(rooms) == 1 else f"{', '.join(rooms[:-1])} and {rooms[-1]}"
    return (
        f"{_days(n)} Discord no longer shows {verb} hidden and kept, in {where}. "
        f"See them: {_command('review', guild)}"
    )


def approve_lines(guild: str, done: str) -> list[str]:
    """What `approve-delete` says, by what it did (`daimon.data.copy.review.Approval`)."""
    match done:
        case "off":
            return [f"Server {guild}: nothing was deleted.", *kept_lines(guild)]
        case "approved":
            return [
                f"Server {guild}: the held days are removed at the copy's next pass, once it "
                "reads each again and Discord still does not show it."
            ]
        case "changed":
            return [
                f"Server {guild}: the held days changed since you looked. Nothing was approved.",
                f"See them again: {_command('review', guild)}",
            ]
        case "nothing":
            return [f"Server {guild} has no days held for review."]
        case _:
            return [f"Server {guild} is being purged or was purged. Nothing was approved."]


def retried(guild: str, n: int) -> list[str]:
    """What `retry` says: whether the room had anything the copy stopped asking about."""
    if not n:
        return [f"Server {guild}: the copy did not stop asking about anything in that room."]
    return [f"Server {guild}: the copy asks Discord about that room again at its next pass."]


_WHY: Final[Mapping[str, str]] = {
    "between": "no messages now",
    "after_last": "after the room's last message",
    "empty_day": "no messages now",
    "room_gone": "the room is gone",
}


def changes_now(n: int) -> str:
    return f"{n} change{'' if n == 1 else 's'} to read now."


def changes_waiting(n: int) -> str:
    """Changes Discord refused, waiting before the next try."""
    verb = "waits" if n == 1 else "wait"
    return f"{n} change{'' if n == 1 else 's'} Discord refused {verb} before the next try."


def new_overdue(due_at: datetime) -> str:
    return f"The pass for new messages was due {due_at:%d %b %H:%M} UTC."


def recheck_unfinished(began: date) -> str:
    return f"The daily re-check began {began:%d %b} and is not finished."


def recheck_overdue(due_at: datetime) -> str:
    return f"The daily re-check was due {due_at:%d %b %H:%M} UTC."


def worker_silent(last: datetime | None) -> str:
    """No copy worker has reported lately."""
    if last is None:
        return "No copy worker has reported. Check that it is running."
    return (
        f"The copy worker has not reported since {last:%d %b %H:%M} UTC. Check that it is running."
    )


def worker_stalled(since: datetime) -> str:
    """The copy worker reports, and has done no work while there is work to do."""
    return (
        f"The copy worker has done no work since {since:%d %b %H:%M} UTC. Look at its log, "
        "then restart it."
    )


def progress(rooms_read: int, rooms: int, days: int) -> str:
    """How far a first copy got: the rooms and threads read of those it will read, and the
    days stored."""
    room = "room or thread" if rooms == 1 else "rooms and threads"
    day = "day" if days == 1 else "days"
    return f"{rooms_read:,} of {rooms:,} {room} read. {days:,} {day} stored."


def worker_failing(steps: int) -> str:
    """The copy worker's steps that failed in a row."""
    if steps == 1:
        return "The copy worker's last step failed. Look at its log."
    return f"The copy worker's last {steps} steps failed. Look at its log."


def word_handling_left(handling: str, chunks: int) -> str:
    """A change of word handling under way, and how much of it is left."""
    return f"Word handling is changing to {handling}: {chunks} chunks are left to rewrite."


def head(
    guild: str,
    state: SourceState,
    readable: bool,
    *,
    held: bool,
    continue_at: datetime | None,
) -> str:
    """A source's first line: where it stands. A source an operator stopped says that alone
    (`closed`)."""
    if state in CLOSED:
        return _CLOSED[state].format(g=guild)
    out: list[str] = []
    if not readable and state not in ("off", "not_started"):
        out.append("Copying, not yet readable.")
    if state == "up_to_date" and not readable:
        out.append(f"Nothing is owed. Publish it: daimon sources publish --guild {guild}")
    else:
        out.append(_STATE[state])
        if state == "off":
            out.append(turn_on(guild))
        if state == "not_started":
            out.append(f"Start it: {_command('start', guild)}")
        if held and state in ("first_copy", "waiting", "catching_up"):
            out.append("Part of it is waiting on Discord.")
            if continue_at is not None:
                out.append(f"Tried again at {continue_at:%H:%M} UTC.")
    first, *rest = out
    return f"Server {guild}: {' '.join([_first_lower(first), *rest])}"


def no_internal_roles(guild: str) -> str:
    """Server ``guild``'s policy names no internal roles, so nobody can read its copy."""
    return (
        f"Nobody can read this copy yet: server {guild} has no internal roles named, so its "
        "room permissions are not worked out. Name them: daimon tenants access-policy set "
        f"discord {guild} --internal-role <role id>"
    )


def permissions_unusable(minutes: int) -> str:
    """Main's room facts have been unusable for ``minutes``, so nobody can read the copy."""
    return (
        f"Nobody can read this copy: room permissions have been unusable for {minutes} "
        "minutes. Check that the Discord bot runs. If its log has "
        "discord.audience.in_place_stopped, restart it; otherwise its last "
        "discord.audience.reconcile_failed line says why."
    )


def not_copying(guild: str) -> list[str]:
    return [f"Server {guild}: not copying. Start it: {_command('start', guild)}"]


def closed(guild: str, state: Closed) -> list[str]:
    """What `start`, `publish` and `status` say of a source an operator stopped."""
    return [_CLOSED[state].format(g=guild)]


def retired(guild: str) -> list[str]:
    return [
        f"Server {guild} is retired. Nobody can read its copy and it stops copying.",
        f"Bring it back: {_command('resume', guild)}",
    ]


def unchanged(guild: str, state: str) -> list[str]:
    return [f"Server {guild} is already {state}; nothing changed."]


def resume_will(guild: str) -> str:
    """What `resume` says before it changes anything."""
    return (
        f"Server {guild} will copy again from the start, as the first copy did. Nobody can "
        "read it until you publish it, and then each room only once its own copy is done. "
        "This takes as long as the first copy and uses Discord's request budget."
    )


def resumed(guild: str) -> list[str]:
    return [
        f"Server {guild} is copying again, and nobody can read it yet.",
        f"Let people read each room once its own copy is done: {_command('publish', guild)}",
    ]


def nothing_to_resume(guild: str, state: str) -> list[str]:
    return [f"Server {guild} is {state}; there is nothing to resume."]


def cannot_resume(guild: str) -> list[str]:
    return [f"Server {guild} is being purged or was purged; it cannot be resumed."]


def retire_first(guild: str, state: str) -> list[str]:
    return [f"Server {guild} is {state}. Retire it first: {_command('retire', guild)}"]


def purge_asks(guild: str, days: int, number: int) -> list[str]:
    """What `purge` says without the number: what it deletes, and the number to confirm."""
    return [
        f"Server {guild} is retired and holds {days} stored days.",
        "Purging DELETES every one of them and cannot be undone: the copy cannot be brought "
        "back, and this server cannot be started again.",
        f"To purge server {guild}: {_command('purge', guild)} --confirm {number}",
    ]


def changed(guild: str, command: str) -> list[str]:
    """A command whose server changed between its look and its write."""
    return [f"Server {guild} changed since you looked. Look again: {_command(command, guild)}"]


def purge_continues(guild: str) -> str:
    """What `purge` says before it continues a purge that stopped part way."""
    return f"Server {guild} is being purged; continuing. This cannot be undone."


def purged(guild: str, removed: int) -> list[str]:
    return [
        f"Server {guild} is purged: {removed} stored days deleted in this run. It cannot be undone."
    ]


def already_purged(guild: str) -> list[str]:
    return [f"Server {guild} was purged. Nothing is left to delete."]


#: What each word handling does to a search, in the operator's words.
_HANDLING: Final[Mapping[str, str]] = {
    "stemmed": "other forms of a word match it",
    "plain": "only the word as written matches",
}


def word_handling_will(guild: str, handling: str, chunks: int) -> str:
    """What `word-handling` says before it rewrites anything."""
    return (
        f"Server {guild} now matches words {handling}: {_HANDLING[handling]}. Rewriting "
        f"{chunks} stored chunks; search keeps working meanwhile."
    )


def word_handling_done(guild: str, handling: str, rewritten: int) -> list[str]:
    return [f"Server {guild} matches words {handling}: {rewritten} stored chunks rewritten."]


def word_handling_stopped(guild: str) -> str:
    """What `word-handling` says when a newer one took over while it ran."""
    return (
        f"Word handling for server {guild} was changed again by another command, so this one "
        "stopped. The newer choice is being applied."
    )


#: What a scrub covers, and what it does not: printed with every scrub.
SCRUB_COVERS: Final = (
    "Covered: the person's name and account wherever a copied day shows them as the author of a "
    "message or as a mention."
)
SCRUB_NOT_COVERED: Final = (
    "Not covered: a name typed as plain text in anyone's message (the copy knows only who "
    "wrote a message and whom it mentions), titles a person set by hand, room and thread names, "
    "attachment names, the directory of current members and the chat's name cache, answers "
    "Daimon already gave, logs, caches and backups."
)


def _days(n: int) -> str:
    return f"{n} day{'' if n == 1 else 's'}"


def _scrub_command(guild: str, user: str) -> str:
    return f"{_command('scrub', guild)} --user {user}"


def scrubbed(user: str, named: int, removed: int) -> list[str]:
    """What `scrub` did: the days that named the person, each hidden, and what it covers."""
    return [
        f"Took Discord user {user}'s name and account out of the copied days, for good. "
        'Their messages stay, shown under "name removed".',
        f"{_days(named)} named the person. Each is hidden until the copy reads it from Discord "
        f'again and stores it with "name removed". This run took the name out of {removed}.',
        SCRUB_COVERS,
        SCRUB_NOT_COVERED,
        "A day Discord will not give again stays hidden.",
    ]


def scrub_refused(guild: str, user: str, sources: Sequence[Unready]) -> list[str]:
    """`scrub` found stored days copied before the copy kept who each day names: for each
    server, the exact commands that rebuild or delete them, then the scrub again."""
    days = sum(s.days for s in sources)
    lines = [
        f"Nothing was scrubbed: {_days(days)} were copied before the copy kept who each day "
        "names, so the person cannot be found in them."
    ]
    lines += _unready_remedies(sources)
    lines.append(f"Then run the scrub again: {_scrub_command(guild, user)}")
    return lines


def _unready_remedies(sources: Sequence[Unready]) -> list[str]:
    """For each server with days copied before who a day names was kept, what deletes or
    rebuilds them: finish its purge, or copy it again."""
    lines: list[str] = []
    for s in sources:
        server = s.connection
        if s.purging:
            lines.append(
                f"Server {server} has {_days(s.days)} of a purge that stopped part way. "
                f"Finish the purge: {_command('purge', server)}"
            )
        else:
            lines.append(
                f"Server {server} has {_days(s.days)} to copy again. Run "
                f"{_command('retire', server)}, then {_command('resume', server)}, "
                "and let the copy finish."
            )
    return lines


def _erased(n: int) -> str:
    return f"{n} erased account{'' if n == 1 else 's'}"


def erasures_waiting(n: int) -> str:
    """Erased accounts the copy worker has still to take out of the copied days."""
    return (
        f"Taking the names of {_erased(n)} out of the copied days. The copy worker does it "
        "on its own."
    )


def erasures_old_copy(n: int, sources: Sequence[Unready]) -> str:
    """Erased accounts the scrub refuses to take out until the days copied before who a day
    names was kept are gone: the scrub's own remedy for each server that holds them."""
    return " ".join(
        [
            f"The names of {_erased(n)} can't be taken out yet: some days were copied before "
            "the copy kept who each day names. The copy worker takes the names out on its own "
            "once they are gone.",
            *_unready_remedies(sources),
        ]
    )


def erasures_unknown(n: int) -> str:
    """Days copied before who a day names was kept, hidden while an erased account waits."""
    return (
        f"{_days(n)} copied before the copy kept who each day names "
        f"{'is' if n == 1 else 'are'} hidden until the erased accounts' names are taken out."
    )


def scrub_busy(guild: str, user: str) -> list[str]:
    """`scrub` met a new copy each time it began, and wrote nothing."""
    return [
        "Nothing was scrubbed: new copies kept starting while the scrub began.",
        f"Run the scrub again: {_scrub_command(guild, user)}",
    ]


def batch_stopped(what: str, command: str) -> str:
    """What a command that works in batches says when Postgres kept aborting one of them."""
    return (
        f"The {what} stopped: Postgres kept stopping one of its steps to settle a clash with other "
        "work. Each step is saved whole or not at all, and the ones before it are kept. Run the "
        f"same command again: {command}"
    )


def purge_stopped(guild: str) -> str:
    return batch_stopped("purge", _command("purge", guild))


def word_handling_clashed(guild: str, handling: str) -> str:
    return batch_stopped(
        "word handling change", f"daimon sources word-handling {handling} --guild {guild}"
    )


def scrub_stopped(guild: str, user: str) -> str:
    return batch_stopped("scrub", _scrub_command(guild, user))


def off_lines(guild: str) -> list[str]:
    return [OFF, turn_on(guild)]


def _notes(channel: Channel, excluded: frozenset[str]) -> list[str]:
    notes: list[str] = []
    if channel.private:
        notes.append("private")
    if channel.kind == FORUM:
        notes.append("forum posts")
    if channel.kind == MEDIA:
        notes.append("media posts")
    if channel.id in excluded:
        notes.append("left out")
    elif not channel.bot_reads:
        notes.append("the bot cannot read it")
    return notes


def plan_lines(
    plan: SourcePlan, *, readable: bool, removed: Mapping[str, int] | None = None
) -> list[str]:
    """What `start` shows: each room, what happens next, and the stored days removed from each
    room newly left out (`removed`, by channel id)."""
    g = plan.guild_id
    name = plan.guild_name or "Server"
    out = [f"{name} ({g}): {len(plan.copied())} of {len(plan.channels)} rooms will be copied"]
    for channel in plan.channels:
        notes = _notes(channel, plan.excluded)
        out.append(f"  #{channel.name}" + (f"  ({', '.join(notes)})" if notes else ""))
    if not plan.members_listed:
        out.append(
            "People cannot read the copy until the bot has Server Members turned on in the "
            "Discord developer portal."
        )
    names = {c.id: c.name for c in plan.channels}
    for channel_id, n in sorted((removed or {}).items()):
        out.append(removed_line(names.get(channel_id, channel_id), n))
    if readable:
        out.append("People can read the copy as Discord lets each of them read the room.")
    else:
        out.append("Copying now. Nobody can read the copy until you publish it.")
    out.append(f"See how far it got: {_command('status', g)}")
    return out


def removed_line(room: str, n: int) -> str:
    """A room an operator left out, and the stored days that went with it."""
    return f"Removed {_days(n)} of #{room} from the copy."


def unknown_rooms(guild: str, names: Sequence[str]) -> list[str]:
    listed = ", ".join(names)
    return [
        f"Server {guild} has no room named {listed}. Nothing was started.",
        f"See its rooms: {_command('start', guild)}",
    ]


def published(guild: str) -> list[str]:
    return [
        f"Server {guild} is published. People can read each room once its copy has ended, "
        "as Discord lets each of them read the room."
    ]


def already_published(guild: str) -> list[str]:
    return [f"Server {guild} is already published."]


def not_published(status: SourceStatus) -> list[str]:
    """Why `publish` wrote nothing, and the next step."""
    g = status.guild_id
    head = f"Server {g} is not published yet:"
    match status.state:
        case "retired" | "purging" | "purged":
            return closed(g, status.state)
        case "off":
            return off_lines(g)
        case "not_started":
            return [f"{head} it is not copying. Start it: {_command('start', g)}"]
        case "stopped":
            cannot = [f"  {line}" for line in status.cannot_read]
            return [f"{head} {_first_lower(status.stop or '')}", *cannot]
        case "first_copy":
            return [
                f"{head} the first copy is still running.",
                f"See how far it got: {_command('status', g)}",
            ]
        case "waiting" if not status.held:
            return [
                f"{head} {_days(status.in_review)} Discord no longer shows are held.",
                f"See them: {_command('review', g)}",
            ]
        case "waiting":
            return [
                f"{head} part of it is waiting on Discord.",
                *(f"  {held_line(h)}" for h in status.held),
                "Publish once Discord answers, or leave those rooms out first: "
                f"{_command('start', g)} --exclude <room>",
            ]
        case "catching_up" | "up_to_date":
            return [
                f"{head} it is catching up with recent changes.",
                f"See how far it got: {_command('status', g)}",
            ]


def wait_lines(at: str) -> list[str]:
    return [f"Discord asked us to wait. Try again after {at} UTC."]


def not_in_server(guild: str) -> list[str]:
    return [f"The bot cannot see server {guild}. Check the server's id, and that the bot is in it."]
