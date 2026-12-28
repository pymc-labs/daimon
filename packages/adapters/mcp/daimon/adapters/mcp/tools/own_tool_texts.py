"""What the model reads for each of Daimon's reshaped own tools: its text and its inputs.

Kept in one place so the texts stay exactly as written and tested. Each tool takes its
description and its inputs' descriptions from here.
"""

from __future__ import annotations

from typing import Final

from daimon.core.private_job_words import PRIVATE_JOB_CONFIRMATION

POST_TEXT: Final = (
    "Post a message somewhere other than your reply: to a channel, into a thread, or "
    "as a new thread. Your answer to the person\nin this conversation is your reply, "
    "not a post: do not call this to deliver results here, except a file from a cloud "
    "computer, which cannot reach your reply.\n`to` takes a channel or "
    'thread by name ("#general"), id or link; one match is used and named in the '
    "answer, none or several\nanswer with the candidates and post nothing. `new_thread` "
    "gives a title and opens a new thread in that channel with `text` as\nits first "
    "message. `files` takes handle ids from `attach`.\nPost only where the person "
    "asked. `plan` counts everything this reply posts outside this conversation "
    "(threads, places and\npeople tagged); past the limit the call is refused until "
    "approve_reach returns approved. Refused in protected channels.\nThe answer gives "
    "the id and link of what was posted, which `fix_post` and `delete_post` take."
)

POST_INPUTS: Final[dict[str, str]] = {
    "to": "Channel or thread: name, id or link.",
    "text": "The message.",
    "new_thread": "Title of a new thread to open in that channel.",
    "files": "Handle ids from attach.",
    "plan": ("Counts of threads, places and people this reply posts to outside this conversation."),
}

FIX_POST_TEXT: Final = (
    "Correct something you posted, instead of posting again: replace a message's text, "
    "rename a thread, or archive it.\nYour own posts only; a person's or another bot's "
    "message is refused. Name the post by `message` (id or link), or give `in`\n(a "
    "channel or thread by name, id or link) alone to mean your latest post there. Give "
    "exactly one of `text` (the full new\ntext), `rename` (a thread's new title) or "
    "`archive` (true or false; false reopens it).\nThe answer shows the old and the "
    "new, and the same call with the old value puts it back. Deleting is "
    "`delete_post`. Pass this reply's `origin_context_id`."
)

FIX_POST_INPUTS: Final[dict[str, str]] = {
    "message": "Id or link of your post or thread.",
    "in": "Channel or thread by name, id or link; alone it means your latest post there.",
    "text": "The full new text of the message.",
    "rename": "New title of the thread.",
    "archive": "true archives the thread, false reopens it.",
    "origin_context_id": "This reply's origin_context_id.",
}

DELETE_POST_TEXT: Final = (
    "Delete a message or a reply you posted, or your own messages in a thread. It "
    "cannot be brought back, so every call waits for the person's approval. Your own "
    "posts only; a thread itself may stay, and `fix_post` can archive it. Name it by "
    "`message` (id or link). To correct a post, use `fix_post`. Pass this reply's "
    "`origin_context_id`."
)

DELETE_POST_INPUTS: Final[dict[str, str]] = {
    "message": "Id or link of your post or thread.",
    "origin_context_id": "This reply's origin_context_id.",
}

ATTACH_TEXT: Final = (
    "Get a file from your sandbox ready to post somewhere other than your reply, or "
    "from a routine. A file for the person in this conversation needs no tool: save it "
    "under /mnt/session/outputs/ and it is attached to your reply. Call this first, "
    "then send the bytes from your sandbox with curl: `curl -sS -X PUT --data-binary "
    '@chart.png "<upload_url>"`. Never put a file\'s bytes into a tool argument. '
    "`mime_type` is required. The answer gives an `upload_url` (single use) and a "
    "`handle_id`; pass the handle to `post` in `files`. A file on a cloud computer "
    "cannot reach /mnt/session/outputs: run the curl on the machine and post the "
    "handle in this conversation."
)

ATTACH_INPUTS: Final[dict[str, str]] = {}

PUBLISH_TEXT: Final = (
    "Put something behind a link that anyone holding the link can open: a `report` (a "
    "page named people can read and ask\nquestions of), a `notebook` (a marimo notebook "
    "as a read-only app) or an `attachment` (a file by link). The answer gives "
    "a\none-time upload URL: PUT the bytes there from your sandbox with curl, never "
    "through a tool argument, and then give the\nperson the link. A report needs "
    "`title`, `recipients` (name and label each) and `cap_usd`, the most its readers' "
    "questions may spend; ask the person for the amount if they gave none. A notebook "
    "is kept 1 day unless `keep_days` (up to 365) or `permanent` says otherwise; the "
    "same `slug` again\nreplaces it. A link reaches whoever holds it, so publish only "
    "what the person asked to share, and say who can open it. Pass this reply's "
    "`origin_context_id`."
)

PUBLISH_INPUTS: Final[dict[str, str]] = {
    "what": "What to publish.",
    "slug": "Short name that goes in the link; reuse it to replace what is there.",
    "title": "Title (report).",
    "recipients": "Report readers: name and label each.",
    "cap_usd": "Report, required: the most reader questions may spend, in US dollars.",
    "name": "Attachment: the file name.",
    "keep_days": "Notebook: days to keep, 1 to 365.",
    "permanent": "Notebook: keep until removed.",
    "origin_context_id": "This reply's origin_context_id.",
    "editable": (
        "Notebook: serve the editor instead of the read-only app. Only when the person "
        "asked to edit it; anyone holding the link can run code there."
    ),
    "agent": "Report: which agent answers readers' questions. Default: the team's default agent.",
}

SCHEDULE_TEXT: Final = (
    "Make something happen later: once (`at`) or repeatedly (`every`). Give exactly "
    "one. `do` is what to do when it fires, written for yourself with the details: it "
    "is all you get then besides this conversation.\n- `at`: one time with a UTC "
    'offset, one minute to 90 days ahead ("remind me in two hours", "check back '
    'tomorrow at 9"). You come back once to this conversation, acting for the person '
    'who asked.\n- `every`: a cron expression with `timezone` ("every Monday at 9"). It '
    "runs unattended as its owner, the person asking; a step that needs a person is "
    "refused there. `catch_up` says what happens after downtime: skip (default) or "
    "run-once.\n`deliver` says where a routine's result goes: `here` (this "
    "conversation, the shared job default), `dm` (the owner's DM, the private job "
    "default, never anyone else's), or a "
    "channel or thread by name, id or link. Where private jobs are supported, set `private=true` "
    "for a repeating job "
    "that reads the owner's mail, calendar, tasks, named document outlines, sheets, "
    "slide outlines and closed rooms, and reports only to their private chat. "
    "Only the owner can make it in a chat they started. "
    f'Confirm: "{PRIVATE_JOB_CONFIRMATION}" '
    "A one-time `at` always fires here. Tell "
    "the person when it will next fire and that `schedules` can change, pause or "
    'remove it. To be told when something changes ("tell me when the page mentions '
    "us\"), use create_watch instead. Pass this reply's `origin_context_id`."
)

SCHEDULE_INPUTS: Final[dict[str, str]] = {
    "do": "What to do when it fires.",
    "at": "ISO 8601 time with a UTC offset.",
    "every": "Cron expression, five fields.",
    "timezone": "IANA timezone for `every`.",
    "deliver": (
        "here, dm, or a channel or thread by name, id or link. A private job defaults to dm."
    ),
    "catch_up": "After downtime.",
    "agent": "Which agent runs it; default: the one in this conversation.",
    "private": (
        "Where private jobs are supported, for a repeating job: read the owner's "
        "mail, calendar, tasks, "
        "named document "
        "outlines, sheets, slide outlines and closed rooms; report only to them."
    ),
    "origin_context_id": "This reply's origin_context_id.",
}

SCHEDULES_TEXT: Final = (
    "See and manage what is scheduled: routines (repeat), reminders (once) and watches "
    "(on change), in one list. `action`: list (yours; `scope: all` for admins), show, "
    "change, pause, resume, run (now, once), remove.\nName a routine or a reminder by "
    '`id` from the list, or by a few words of what it does ("the Cedar digest"): one '
    "match is used and named, none or several answer with the candidates and nothing "
    "is changed. Name a watch by its `id`.\n- change (a routine): give `set` with only "
    "the fields to change, flat and by name: `do`, `every`, `timezone`, `deliver`, `private`. "
    "Set `private` to true or false only in a supported chat app the owner started. "
    "A private job reads the owner's mail, calendar, tasks, named document outlines, "
    "sheets, slide outlines and closed rooms, and reports only to them. "
    f'When switching to private, confirm: "{PRIVATE_JOB_CONFIRMATION}" '
    'Example: {"every": "0 10 * * 1", "timezone": "Europe/Berlin"}. Fields you leave '
    "out stay as they are. The answer shows old and new. If an edit gives a private "
    'job a new owner, tell the person: "This job became shared because its owner changed."'
    "\n- pause and resume (a "
    "routine) keep everything else as it is. A paused one never runs. A watch can be "
    "paused here; changing or resuming a watch asks the person, so use update_watch or "
    "resume_watch for those.\n- remove (a routine or a reminder): it stops now. The "
    "answer gives everything needed to make it again with `schedule`; its approvals "
    "and history do not come back. To remove a watch use delete_watch.\nA reminder can "
    "only be shown or removed."
)

SCHEDULES_INPUTS: Final[dict[str, str]] = {
    "action": "What to do.",
    "id": "Id from the list, or a few words of what it does.",
    "set": (
        "For change: only the fields to change, flat, including `private` (true or false), "
        'e.g. {"every": "0 10 * * 1", '
        '"timezone": "Europe/Berlin"}.'
    ),
    "scope": "For list.",
    "kind": "For list: only one kind.",
}
