# Delete stored agent memory

This operation cannot be undone. Start with one inactive workspace. Turn off
and lock shared, channel and personal memory for the deployment, and finish
erasure and workspace retirement work before applying it. Stop agent
conversion and deletion while the run proceeds. Wait for active turns and
waiting workflows to finish.

```bash
uv run daimon memory purge-inventory --workspace-id <workspace-uuid> --file memory-inventory.json
uv run daimon memory purge --workspace-id <workspace-uuid> --file memory-inventory.json
uv run daimon memory purge --workspace-id <workspace-uuid> --file memory-inventory.json --apply
uv run daimon memory purge-verify --workspace-id <workspace-uuid> --file memory-inventory.json
```

The inventory is an owner-only file of store IDs, row keys, fetch results and
deletion classes. Review the counts and entries before `--apply`. Apply uses
that file and can resume after interruption. It refuses inventories older
than 24 hours or made with another provider key. Stores without proof of
ownership remain for a person to review; verification fails until every
inventoried deletion and remaining pointer row is accounted for. Use
`--all-workspaces` instead of `--workspace-id` for a deployment-wide run.
