# Delete stored agent memory

This operation cannot be undone. Start with one workspace. Turn off and lock
shared, channel and personal memory on every service. Confirm every service
runs a build that creates no store while memory is locked off. A conversation
that still has a deleted store attached goes on without it; nothing recreates
the store. Finish erasure and workspace retirement work. Stop agent conversion
and deletion while the run proceeds. Do not move to another provider workspace
between locking memory off and completing the deletion proof.

Record the date and time the three switches were locked on every service. The
longest locally bounded chat, workflow, scheduled and operator turn is 45
minutes. An MCP agent chat has a 45 minute watcher, but that watcher can stop
without ending the provider's turn; its running time has no proven upper limit.
Running MCP chats therefore cannot be excluded by elapsed time. Paused turns
are knowingly not hunted.

```bash
uv run daimon memory purge-inventory --workspace-id <workspace-uuid> --file memory-inventory.json
uv run daimon memory purge --workspace-id <workspace-uuid> --file memory-inventory.json
uv run daimon memory purge --workspace-id <workspace-uuid> --file memory-inventory.json --apply
uv run daimon memory purge-verify --workspace-id <workspace-uuid> --file memory-inventory.json
```

Use `--all-workspaces` instead of `--workspace-id` for a deployment-wide run.
The inventory file is owner-only and written only by this command. It records
the selected scope, approved store and pointer IDs with their workspaces,
counts of Daimon's own memory rows, and notes of what each run did. The file
only narrows work found again in the database and provider. Its notes never
authorize deletion or pointer clearing.

The dry run prints counts by workspace and kind. It also lists every item left
for a person by store ID, workspace ID, kind and reason. Inventory, apply and
verify show the same details. The file records them as observations that
authorize nothing. Output contains no file ID, name, path or content. Review
the counts and listed items before applying. Known kinds of active conversation
appear as counts only; they cannot prove that all use has stopped.

Apply derives the selected workspaces, pointer rows and move records from the
database and lists the provider's stores again under the same key. A pointer
store is deletable only when a fresh fetch returns the requested ID and names
the pointer row's workspace. An unbound store is deletable only when its ID is
the new memory-store ID in a move record. Metadata alone does not grant
ownership. A listed store outside a single selected workspace is kept. A deployment-wide
inventory lists unbound stores without ownership proof for review, including
those tagged with an unknown workspace.

Before each provider or own-memory deletion, apply checks that all three
switches remain off and locked, no erasure or retirement work is pending, and
the inventory is at most 24 hours old. Provider requests follow a fresh fetch
and a final database check of ownership and pending work. Every request the
command sends about a memory store is sent once and follows no redirect. A
reply it cannot read counts as unknown and authorizes no change. The command
waits for any retry delay the provider asks for before making another request.

Daimon's own memory files are deleted before their store rows. Under the store
lock, a file belonging to another workspace blocks deletion of the entire store.
The command lists that store for review. Work absent from the approved file
stays untouched and requires another inventory.

Apply clears the pointer only if it still names the requested store and the
provider confirms that store's deletion. If the reply is uncertain, an exact
fetch and a fresh full listing must both show the store is absent.

A rejected request or a store that still appears leaves the pointer in place.
The command reports failed checks and deletes and lists uncertain stores for
review. It continues with independent stores and exits with an error if work
failed. Other missing-store rows stay for a person to review, including any
row left by an interrupted run.

To clear one reviewed row, type the store ID printed by the dry run:

```bash
uv run daimon memory purge-clear-missing --workspace-id <workspace-uuid> --file memory-inventory.json --store-id <printed-store-id>
```

The command requires the store to be absent from an exact fetch and a fresh
full listing. A listing that includes the store conflicts with a not-found
fetch, so the pointer stays for review. The row must still name that ID.

An in-use provider refusal leaves the store and row for a later run.
For an interrupted run, fix
the cause and rerun apply with the same file. A file write failure before
replacement leaves the previous file intact. A failure after replacement
means the new file was saved, but durability was not confirmed. If the file
cannot load, take a new inventory and review any missing-store rows manually.

Verify reads the database again, fetches approved IDs, and makes a separate
full provider listing. That listing must exclude every approved store ID and
every inventoried pointer's store ID in scope, including manually cleared
pointers. Verification also fails while selected pointer rows, owned stores
or Daimon's own memory rows remain. Stores kept outside the selected workspace do
not fail a one-workspace verify. If the final listing fails after deletions,
apply reports confirmed deletions and what remains by category. If the recovery
listing also fails, apply reports the remaining counts as unknown.

The run record must give the date and time the switches were locked, confirm
that no provider workspace move occurred before proof, and give the deletion
time. It must include the 45-minute local turn limit, the unbounded MCP provider
turn, and the measured outcome of resuming a paused turn. After deletion, send
one message to an old chat thread. Then list the provider's stores again and
confirm no Daimon store was recreated.
