# Delete stored agent memory

This operation cannot be undone. Start with one workspace. Turn off and lock
shared, channel and personal memory on every service. Confirm every service
runs a build that creates no store while memory is locked off. A conversation
that still has a deleted store attached goes on without it; nothing recreates
the store.
Finish erasure and workspace retirement work. Stop agent conversion and deletion
while the run proceeds.
Do not move to another provider workspace between locking memory off and
completing the deletion proof.

Record the date and time the three switches were locked on every service. The
longest locally bounded chat, workflow, scheduled and operator turn is 45
minutes. An MCP agent chat has a 45 minute watcher, but that watcher can stop
without ending the provider's turn; its running time has no proven upper limit.
Running MCP chats therefore cannot be excluded by elapsed time. Paused turns
are knowingly not hunted.

Measured on staging on 30 December 2026: a store was
deleted under a paused, an idle and a running conversation. The provider
accepted each delete, the turn finished normally, a later message was answered,
and reads and writes of the notes folder returned ordinary tool errors. So a
conversation that still holds a deleted store keeps working and loses only its
notes folder.

```bash
uv run daimon memory purge-inventory --workspace-id <workspace-uuid> --file memory-inventory.json
uv run daimon memory purge --workspace-id <workspace-uuid> --file memory-inventory.json
uv run daimon memory purge --workspace-id <workspace-uuid> --file memory-inventory.json --apply
uv run daimon memory purge-verify --workspace-id <workspace-uuid> --file memory-inventory.json
```

The inventory is an owner-only file of store IDs, own-memory file IDs, row
keys, fetch results and deletion classes. Printed output is counts per known
local workspace id; `unknown` is reserved for nonlocal ids. It carries no store
id, file id, name, path or content.
Each workspace and kind retains its original inventory counts, then shows how
many entries are not started, confirmed deleted, sent with an unknown outcome,
kept for review, or in use. Own-memory rows show the same progress. The known
conversation-kind count never blocks deletion. Review the counts before `--apply`.

Apply can resume from the file after interruption. It deletes Daimon's own memory
files before their store rows in the selected workspaces. File errors produce a
fixed refusal without a path. A failed checkpoint write leaves the previous
file intact: fix file storage and run apply again with that same file. If the
file cannot be loaded, make a new inventory; rows whose stores are already gone
will be listed for a person.

A provider-refused in-use store and its pointer remain for a later run. Before
each provider store, pointer row, own file or own store delete, the command
checks the three locked-off switches and pending erasure or retirement work.
It also checks that the inventory is at most 24 hours old. These checks are
the last step before each delete, after its pacing or lock wait. Provider
deletes are sent without automatic retries.
It cannot recheck a request already sent.

The outcome matrix covers every apply class against a successful delete, an
in-use refusal, not found, and an error with the store deleted or kept. Each
case covers a successful or failed next save: 30 cases. The count of confirmed
deletions never exceeds what the provider actually deleted. Unknown outcomes
remain visible until a later run resolves them.

If a check fails part-way, completed entries stay done and later deletions stop.
Rerun the saved file after restoring the preconditions; an expired file needs a
fresh inventory. Only an entry whose provider delete this command made after
passing the check can finish without these preconditions. A
different provider key is refused. Stores without ownership proof remain for a
person to review.

Verification fails while any inventoried store or pointer row remains,
including rows left for a person. It checks rows across the deployment, so a
one-workspace inventory can leave a nonzero result. Use `--all-workspaces` for
a deployment-wide run. A fresh listing checks for stores created after the
inventory.

A one-workspace verify reports stores that appeared after inventory when their
metadata names that workspace. A deployment-wide verify reports stores that
appeared after inventory when their metadata names a local workspace or their
ID appears in a move record. It also fails on stores with no owner evidence,
because their owner cannot be ruled out. A one-workspace verify counts those
stores without failing for that count alone. Verify prints counts and saves
appeared-store IDs in the owner-only inventory file's
`appeared_after_inventory_ids` field.

Run record: switches locked at [DATE AND TIME]; no provider workspace move until
the deletion proof: [CONFIRMED]; longest local turn limit 45
minutes; MCP provider turn upper limit **none proven**; deletion at [DATE AND
TIME]. After deletion, send one
message to an old chat thread, then list the provider's stores again and
confirm no Daimon store was recreated.
