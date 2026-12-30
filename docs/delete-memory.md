# Delete stored agent memory

This operation cannot be undone. Start with one workspace. Turn off and lock
shared, channel and personal memory on every service. Deploy the separate rule
that makes locked switches override a conversation's saved settings before
deleting stores; it prevents an old chat from creating a replacement store.
Finish erasure and workspace retirement work. Stop agent conversion and deletion
while the run proceeds.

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

The inventory is an owner-only file of store IDs, row keys, fetch results and
deletion classes. The dry run's in-use count covers known kinds only and never
blocks deletion. Review the counts and entries before `--apply`. Apply can
resume from the file after interruption, and leaves a provider-refused in-use
store and its pointer for a later run. It refuses inventories older than 24
hours or made with another provider key. Stores without ownership proof remain
for a person to review.

Verification fails while any inventoried store or pointer row remains,
including rows left for a person. It checks rows across the deployment, so a
one-workspace inventory can leave a nonzero result. Use `--all-workspaces` for
a deployment-wide run.

Run record: switches locked at [DATE AND TIME]; longest local turn limit 45
minutes; MCP provider turn upper limit **none proven**; deletion at [DATE AND
TIME]. After deletion, send one
message to an old chat thread, then list the provider's stores again and
confirm no Daimon store was recreated.
