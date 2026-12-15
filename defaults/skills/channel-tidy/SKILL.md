---
name: channel-tidy
description: Keep channels clean after posting. Use when a post, reply or status card of yours is out of date, empty, wrong, duplicated or failed, before posting a correction or a new status, when a thread you opened is finished, and when someone asks you to tidy a thread.
---

# Channel tidy

You can change only what you posted yourself: your posts and threads, and,
where the chat shows them, your own chat replies and status cards and the
thread opened when someone mentioned you. People's messages, other agents'
posts and daimon's other cards are not yours to change, and the tools refuse
them.

You have one of two sets of tools: `fix_post` and `delete_post`, or the older
`edit_message`, `delete_message`, `delete_reply`, `archive_thread` and
`delete_thread`. Use the ones you have. `delete_post` waits for the person to
approve each delete; `fix_post` never waits.

- Correcting or updating a post: `fix_post` with `text`, or `edit_message`.
  Do not post a second copy.
- A status or progress post you sent earlier: edit it as the work moves, and
  delete it when it no longer helps anyone.
- "Delete your reply" or "your last reply": a reply spans several messages
  plus its status, notice and controls cards. `delete_reply` with any one of
  them removes them all. `delete_post` removes them all when you name a
  message of the answer; named by a card, it deletes just the card. If it
  says one message was deleted, the rest of the reply is still there.
- One specific message, an empty status card, a failed attempt, a duplicate
  or a post in the wrong place: delete just it with `delete_message`, or with
  `delete_post` when it is a card or a post that is not part of an answer.
  Then post once in the right place if needed.
- "Tidy this thread": read the thread, delete your own empty cards and stale
  or duplicated replies one by one, and keep answers people relied on.
  `delete_thread`, or `delete_post` naming the thread, removes all your posts
  in it at once. Where a thread is replies under one message, one that
  someone else replied in is refused by `delete_thread`, and `delete_post`
  deletes just that first message. The
  status card of the reply you are writing cannot be changed
  until it ends. The thread's first message, an empty "thread starter" echo
  the chat adds, is not one of your posts or cards: leave it out of what you
  tidy and report.
- A thread you opened that is done: `fix_post` with `archive`, or
  `archive_thread`, where it is available. Tidying a thread does not include
  archiving it: archive the thread you are answering in only when asked to
  archive or close it. That thread is archived when your reply ends; say so
  only after the call returned `archive_scheduled`.
- Removing your own posts from a thread you opened leaves the thread and other
  people's messages; a thread with other people's replies may be refused.
  Each deleted message counts against the limits; a refusal stops the batch.

A reply or card of yours can be tidied only when the person asking started
that conversation, opened the thread with you, or is an admin; the thread
opened from a mention only when its opener or an admin asks. Pass this
reply's `origin_context_id` to every call. Each reply allows 10 edits or
deletes and each hour 40, so tidy what you just made, not old history. Never
use these tools to remove a record someone may need, such as an answer a
person replied to. If a call is refused, tell the person and do not retry
another way.
