# Back up and recover

Use managed Postgres with point-in-time recovery in production. Set a recovery
point objective (acceptable data loss) and recovery time objective (acceptable
outage), then schedule and rehearse backups to meet them. Keep encrypted,
off-host copies, and record the application release and migration revision
with each recovery set. A dump on the database's own disk does not survive
disk loss.

## What to back up

| State | Preserve | Recovery |
| --- | --- | --- |
| Postgres | The whole database, including the Alembic revision. | Logical snapshot from the backup service below, or provider point-in-time recovery. Restore into a fresh database on the same major Postgres version and application release. Roles and grants are excluded. |
| Keys and configuration | Every active and historical `DAIMON_CRYPTO__KEYS` entry, signing secrets, OAuth and API credentials, `.env`, Compose overrides. | Keep in a separate encrypted secret store. A lost key makes its ciphertext unrecoverable. Restore keys before starting services. |
| Report and notebook hosts | Their data directories. | Stop writers, copy the directories with permissions, restore to the same paths. The main Compose file does not mount these hosts. |
| Media and artifact stores | Media directories and any artifact bucket. | Snapshot media. Enable bucket versioning independent of link expiry. Reissue expired links. |
| Managed Agents objects | Agents, environments, custom skill versions, memory contents. | `daimon backup platform-export`. Database IDs stay valid only in the original, intact workspace. |
| Session transcripts and disks | Held by the provider. | Not covered. Keep important deliverables in backed-up stores and start fresh sessions after a platform loss. |

Quiesce the adapters, scheduler, webhook ingestion and file hosts before you
capture a coordinated set, and stop active turns. The backup service saves
only Postgres.

## Create a backup

```bash
mkdir -p backups
chmod 700 backups
docker compose --profile backup run --rm backup backup /backups/<timestamp>
uv run daimon backup platform-export backups/platform-<timestamp>.zip
```

Use a new timestamp each time; existing destinations are never overwritten.
Set `DAIMON_BACKUP_DIR` for another host directory. No backup daemon runs, so
schedule the one-shot command yourself. A complete backup directory holds
`database.dump` and `SHA256SUMS`. A failed run can leave an incomplete
directory, so never use one without its checksum file and a restore test. The
checksum detects corruption, not tampering.

The platform export reads the workspace behind `DAIMON_ANTHROPIC__API_KEY` and
runs no model turns. Its private ZIP holds definitions with original IDs,
skill ZIPs and memory contents for every tenant in the workspace. It can
contain secret-bearing definitions, so restrict it like a database dump. It is
not replayable by `daimon defaults apply`. Use it to rebuild tenant objects by
hand and remap IDs. It excludes vault secrets, historic versions and
transcripts.

## Restore a database

Keep adapters and the scheduler stopped. Create an empty database, then restore
with the Postgres 18 client image or matching local tools. Pass `PGHOST`,
`PGPORT`, `PGUSER`, `PGPASSWORD` and `PGDATABASE` through your secret store,
not as command arguments.

```bash
docker compose exec postgres sh -c 'createdb -U "$POSTGRES_USER" daimon_recovery'
docker compose --profile backup run --rm \
  -e PGDATABASE=daimon_recovery -e DAIMON_RESTORE_DATABASE=daimon_recovery \
  backup restore /backups/<timestamp>
```

With local client tools instead:

```bash
DAIMON_RESTORE_DATABASE="$PGDATABASE" sh scripts/backup/postgres.sh restore backups/<timestamp>
```

The command checks the checksum, requires the target name, refuses any database
that already has tables, and restores in one transaction. It never drops data.
Restore only trusted archives, because dumps contain executable SQL. On
failure, find the cause before retrying.

Then restore file stores and the original keys, point the application at the
recovered database and start the matching release. Check `alembic_version`,
row counts, and a sample of tenant, credential, routine and usage records.
Confirm decryption and platform IDs before enabling traffic. If the original
Managed Agents workspace survives, keep its mappings. If it was lost, do not
resume routines until you have rebuilt the objects and remapped IDs.

Run `sh scripts/backup/drill.sh` to rehearse the commands against a disposable
Postgres container. It does not prove your own recovery time or that your
external stores and keys are complete, so also rehearse a real recovery set.

## Move to another Anthropic workspace

Managed Agents resources belong to one Anthropic workspace and cannot be
transferred. `daimon deployment move-workspace` copies the deployment's
agents, environments, skills and memory stores into the target workspace,
keeping each agent's version number, then rewrites the IDs the database
stores. Sessions stay behind; a thread's next message starts a successor. Set
`DAIMON_ANTHROPIC__LEGACY_API_KEY` to the old key so successors can read old
transcripts and privacy deletions still reach old sessions.

```bash
uv run daimon deployment move-workspace plan       # read-only
export DAIMON_MOVE_TARGET_ANTHROPIC_KEY=...        # a key of the target workspace
uv run daimon deployment move-workspace copy       # re-runnable while serving traffic
# stop every writer, then:
uv run daimon deployment move-workspace copy
uv run daimon deployment move-workspace rewrite --dry-run
uv run daimon deployment move-workspace rewrite
uv run daimon deployment move-workspace check
uv run daimon deployment move-workspace external-ids --output ids.json  # read-only
# a server in DAIMON_MCP_IDENTITY__SERVERS knows agents by their old UUIDs:
# re-point each with ids.json (`external-ids --undo` after `rewrite --undo`)
# switch DAIMON_ANTHROPIC__API_KEY to the target key and start the release
```

`rewrite` runs in one transaction and commits only when no old ID is left.
`rewrite --undo` restores the old IDs while the old key is still in use;
after people use the new workspace, fix forward. `copy` refuses coordinator
agents and stops on any copy that misses its version. The old workspace is
never changed.

## Encrypt agent environment values

Agent environment values are encrypted with `DAIMON_CRYPTO__KEYS`. Without
keys the stack still starts and serves existing values, logs
`agent_env.encryption_keys_missing`, and refuses every agent key write.

```bash
docker compose run --rm init "daimon crypto verify"
docker compose run --rm init "daimon crypto encrypt-plaintext"
```

`verify` exits non-zero if keys are missing, any key is stored in plaintext,
or a stored key cannot be decrypted. It lists counts per tenant. After you add
keys to a deployment that stored values without them, restart every process
(MCP, Discord, Slack, Teams, scheduler), run `encrypt-plaintext`, then run
`verify` again. Setting keys alone does not rewrite existing values.

To rotate keys, put the new key first and keep the old ones. Retire an old key
only after `verify` shows nothing depends on it. Old backups can still hold
plaintext, so apply secret-retention controls to them.

Stop old application readers and writers before you upgrade through
`0028_agent_env_encryption`, because old readers cannot decode encrypted
values. The migration waits five seconds for a lock, so retry in a maintenance
window if a busy database fails it. To roll back, stop all processes and run
`alembic downgrade -1` with the original keys available.
