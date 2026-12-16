# Import people, conversations and scheduled work

Use the import commands to move selected data and schedules from another system. Review each dry run before applying it. Keep source exports and generated manifests outside the repository.

## People

The people commands import tag opt-outs, earlier private conversations, watches, reminders, pages and repository memory. They take a version 1 JSON file, check that its `guild_id` belongs to `--tenant`, and make the changes in Daimon. Repeating the opt-out or conversation import is safe.

### Import tag opt-outs

```bash
daimon tags import opt-outs.json --tenant TENANT_UUID
```

The file lists the Discord IDs of people who do not want to be tagged:

```json
{"version": 1, "guild_id": "123456789012345678", "discord_ids": ["111", "222"]}
```

Each person is recorded as opted out and gets an identity if they do not have one. The command reports new and already-recorded opt-outs.

### Import earlier private conversations

```bash
daimon dm import-history dms.json --tenant TENANT_UUID --agent AGENT_NAME
```

The file contains each person's earlier turns, with role `user` or `assistant`:

```json
{"version": 1, "guild_id": "123456789012345678", "source_name": "Helper",
 "exported_at": "2026-03-01T12:00:00Z",
 "users": [{"external_user_id": "111",
            "turns": [{"role": "user", "text": "Hi", "at": "2026-03-01T10:00:00Z"}]}]}
```

The named agent must belong to the tenant. A person's first private conversation with that agent starts from the imported history. If the person already has a different agent in the conversation, it stays waiting. Daimon uses up to the latest 12 turns, within 16,000 characters, as conversation history. Older turns, within 8,000 characters, are quoted as untrusted context. The waiting conversation has no expiry and is used once. A later conversation starts empty, and importing the same file again does not restore consumed history.

People who already have a private conversation receive the imported history at their next `/new`. If an export includes a person in several files, import all files from that export together so their turns can be merged. Conflicting histories fail rather than replacing one another. Erasing a person's data also erases history still waiting for them.

### Import watches and reminders

Import every file from one export in the same run. Each file can list up to 25 watches and its timers. Watches are committed individually; rerunning finishes an import that stopped partway through.

```bash
daimon watches import watches-1.json watches-2.json --tenant TENANT_UUID \
  --agent-id AGENT_ID --agent-name NAME --urls-out urls.json
daimon watches go-live --tenant TENANT_UUID --agent-id AGENT_ID --agent-name NAME
```

Set `DAIMON_WATCHES__CALLBACK_BASE_URL` before importing callback watches. Their original token is retained as a hash, and a new private callback link is written to `--urls-out` with file mode 0600. The output maps source IDs to links and is merged with any earlier output file. Links are never printed. Delete source files and the link file after use.

Each file must name the tenant's Discord server, and the agent must belong to it. Owners without an identity receive one. Imported watches start paused. Check each owner, channel and thread printed by the command, then run `go-live`. It verifies that the agent is not archived and belongs to a live Discord server. Page watches also need the owner's current signing key. An unmapped source or another failed check leaves the watch paused with a reason.

A callback watch keeps its original expiry. If it has no expiry, or its expiry exceeds `callback_watch_lifetime`, it uses that setting when brought live. Setting the lifetime to zero makes it permanent. An owner over the live-watch limit is skipped. Rerunning the import does not issue another callback link; watches that have not gone live can be updated from the source file.

Timers are held until `go-live`. It schedules each timer that is more than one minute away; an already-due timer is skipped. Timers marked paused stay paused. A timer that cannot be scheduled is listed for a later rerun. Private-message reminders fire in that person's private messages, thread reminders in their thread, and channel reminders in their channel. A channel reminder runs unattended as its owner and is sent only if the agent can still post there and the owner can still read it.

Private-message and plain-channel reminders require Managed Agents. A channel's backend setting takes precedence over the agent's setting. If a timer's backend does not support the reminder, `go-live` leaves it held and reports `not_scheduled`.

The import checks channel IDs, the number of pending timers an owner may hold, and note and instruction length. It prints counts by outcome. A settled timer keeps no text. A privacy purge removes a person's held rows, so importing the same files again restores them.

For callback watches and reminders, transient Discord failures are retried within bounded limits. Once a reminder's turn has run, Daimon retries its delivery without running the turn again. Other Discord errors settle the item. If the scheduler stops while an item is in flight, check its destination and run logs before reconciling it.

`--full` also cancels held timers omitted from the listed files. Use it only when the files represent the complete export. If an export is split across files and only one lists timers, `--full` refuses the run.

After import, use these commands to release paused items, extend a watch, or rotate callback links:

```bash
daimon watches unpause --tenant TENANT_UUID --all-timers
daimon watches renew WATCH_UUID --tenant TENANT_UUID
daimon watches rotate-link WATCH_UUID --tenant TENANT_UUID --urls-out link.json
```

`unpause` releases timers or watches brought in paused; run `go-live` again to schedule released timers. Rotating a link replaces all callback links for that watch. The new link is shown once or written with mode 0600.

<!-- knowledge: web -->
### Import pages

```bash
daimon artifacts import DIR --tenant TENANT_UUID --agent NAME          # dry run
daimon artifacts import DIR --tenant TENANT_UUID --agent NAME --apply
```

`DIR` holds one `.json` file per page, each at most 64 MiB, and `NAME` is the agent
the pages belong to. Artifacts must be [on for that agent](artifacts.md#before-you-start)
first, or the command refuses. Without `--apply` the whole run happens in a transaction that is
rolled back. It prints, per page, whether it would be created, replaced or refused, how many members and visitors it would hold, and what would not
work here. It never prints HTML, data or links. With `--apply` each page commits on
its own, and the command exits 1 if any page was refused.

A file is `{"version": 1, "guild_id", "exported_at", "page": {...}}`. Unknown fields are refused.
An export marked `"provisional": true` has ids that are not final: it previews, and `--apply`
refuses it.
In `page`:

- Required: `legacy_url`, `public_id` (10 characters, `a-z2-7`), `slug`, `title`, `created_at`,
  `updated_at`, `owner`, `access` (`workspace`, `people` or `public`), `current_version`, and
  `versions` (`version`, `html`, `created_at`, optional `published_by`).
- Optional: `editors`, `editors_can_share`, `people`, `link_secret`, `expires_at`, `data`
  (`off`, `read` or `write`), `events`, `data_scale`, `data_revision`.
- `documents`: `collection`, `doc_id`, `data`, `updated_by`, `updated_by_ref`, `created_at`,
  `updated_at`. The `_events` collection holds sent events; other `_` names are private
  collections such as `_feed`.
- `lock`: `readers` (`email`, `google_sub`, `discord_id`), `until` and `version`, as
  [Lock a page](#lock-a-page) sets them. `version` is `current_version`, `expires_at` is absent
  or `until`, and the owner, editors and people are readers.
- `notes`: `for` (`{"platform": "discord", "id"}`), `title` and `items` (`text`, an `https`
  `url`), at most one per person.
- `watches`: `legacy_id`, `instructions`, `owner`, `channel_id`, `thread_id`, `place_type`,
  `delivery`, `select`, `where`, `max_turns_per_day`, `expires_at`, `paused`.

A person is `{"discord_id"}` or `{"email"}`. An email may carry `google_sub`, the Google
account the visitor signs in with.

The page keeps its `public_id`, `slug` and `link_secret`, so existing links work. The
secret is stored encrypted like any page link; a public page without one gets a new link,
and a secret on any other page is ignored. Discord ids become people here, made when
missing. A person known by email becomes a visitor invited by the page's owner, and
`google_sub` pins their Google sign-in unless another person here holds it. Only the
newest versions the deployment keeps are imported, and a version larger than the HTML
limit refuses the page.

`legacy_url` is the page's address in the old system, and the page's `imported_from`.
A rerun finds the page by it and replaces its versions, data, people and imported
watches in place, so its threads and the settings made here stay. A page whose name or
`public_id` is taken by another page, or that was imported under another name, is refused,
as is one whose owner or editor is an [outsider](artifacts.md#who-can-open-a-page): only members edit a page.

A watch is imported as a page watch and ends any callback watch imported with the same
`legacy_id`. One in a thread with no live conversation reports in a new thread instead.
Watches in other places, on a page that sends no events, or past five on one page are
skipped with a warning, as is a daily limit above the workspace's. `where` is an
[event filter](watches.md#page-watches). A `select` that is not a projection path such as
`.data.item` imports the watch paused and without it.

An expired page stays expired.

The dry run also warns about what the page loads from hosts [this deployment blocks](artifacts.md#where-a-page-runs),
frames that need a content domain, browser storage without one, and links to
pages outside the import. To send old links to the new pages, make the old host the
[page site](artifacts.md#a-page-site).

### Lock a page

```bash
daimon artifacts lock SLUG --tenant TENANT_UUID --readers READERS.json --until 2027-03-01T00:00:00Z \
  [--writer WORKFLOW_UUID@VERSION|none]
daimon artifacts unlock SLUG --tenant TENANT_UUID
```

`READERS.json` is `[{"email", "google_sub", "discord_id"}]`. A locked people page opens only for
its readers, each signed in with that Google account, not admins, and expires at `--until`. Until
then nobody publishes, restores or transfers it; settings can only remove people or shorten the
expiry. Agent tools reach it only in a reader's own DM, in a turn that reader asked for (never a
routine or timer), or from a reader's live run of the pinned workflow version, which must be
`sealed` and `private` and owned by a reader who owns or edits the page. `--until` takes ISO 8601
with or without an offset (no offset means UTC), as the export bundle writes it. Without
`--writer` a new lock keeps the writer it had.

<!-- /knowledge -->

### Import repository memory

[`scripts/import_repo_memory.py`](https://github.com/pymc-labs/daimon/blob/main/scripts/import_repo_memory.py) imports repository memory from another system. Its docstring describes the input format and steps. The import is a dry run unless you add `--apply`:

```bash
docker cp scripts/import_repo_memory.py WORKER:/tmp/
docker exec WORKER python /tmp/import_repo_memory.py --snapshot /tmp/export.json \
  --repos /tmp/repos.json --tenant TENANT_UUID --manifest /tmp/manifest.json
```

With `--tenant`, a creator without an account in Daimon receives an identity in that tenant. The image does not include `scripts/`, so copy the script and its inputs into a worker container. Compare dry-run and applied manifests. Keep exports and manifests outside the repository.

## Routines

This procedure moves scheduled routines without running a slot twice or skipping one. Run each command with the scheduler's environment and database credentials. For the routine model and schedule settings, see [Routines](routines.md).

### Before moving routines

Stop the source scheduler and let its runs drain. For every routine, record the last attempted slot, including failed, timed-out and cancelled runs. Do not count slots skipped because another run was in progress. Leave routines that were disabled in the source disabled in Daimon.

### Move routines into Daimon

1. Create each routine paused so it has no next fire time:

   ```bash
   daimon routines create --tenant TENANT_UUID --owner DISCORD_USER_ID \
     --agent default --schedule '0 9 * * *' --timezone UTC \
     --trigger 'Summarize my tasks' --destination dm --paused --dry-run
   ```

   Review the dry run. It checks the owner, agent and optional `--source-channel`, and shows the recipient and budget source. Remove `--dry-run` to create the routine.

2. Link it to the source routine ID. Preview first; add `--apply` to save:

   ```bash
   daimon routines link-source --tenant TENANT_UUID \
     --routine DAIMON_ROUTINE_UUID --source-id SOURCE_UUID
   daimon routines link-source --tenant TENANT_UUID \
     --routine DAIMON_ROUTINE_UUID --source-id SOURCE_UUID --apply
   ```

3. Create a non-empty `seed.json` with one object per routine:

   ```json
   [
     {
       "source_routine_id": "00000000-0000-0000-0000-000000000001",
       "last_completed_slot": "2026-10-26T09:00:00+00:00",
       "source_next_run": "2026-10-27T09:00:00+00:00",
       "cron_expr": "0 9 * * *",
       "timezone": "UTC"
     }
   ]
   ```

4. Preview and then apply the first-run state:

   ```bash
   daimon routines seed-first-run --file seed.json --tenant TENANT_UUID
   daimon routines seed-first-run --file seed.json --tenant TENANT_UUID --apply
   ```

   The preview shows the last attempted slot, the first slot after it, and whether Daimon will wait, fire on the next tick or skip an unrun slot. Review skipped-slot warnings. The seed must be fresh within `DAIMON_SCHEDULER__MAX_AGE_S` ([configuration](configuration.md#daimon_scheduler__max_age_s)).

Linking refuses routines that are enabled, have fired or delivered, are already linked, or whose source ID belongs to another routine. Seeding validates the whole file before writing. Unknown or repeated IDs, IDs outside the tenant, and cron or timezone values that differ from the Daimon routine are refused. Daimon's first slot after the recorded last attempt must equal `source_next_run`. Timestamps need explicit UTC offsets and cannot be in the future.

Applying stores the last attempt and next fire time together. A normal resume schedules from the time of resuming, so use `seed-first-run` for the first move.

### Hand routines back

Stop the Daimon scheduler, pause the imported routines, drain their runs and deliveries, then export rollback data. `moved-ids.json` must be a non-empty JSON array of source IDs.

```bash
daimon routines pause-for-handback --tenant TENANT_UUID --ids-file moved-ids.json
daimon routines pause-for-handback --tenant TENANT_UUID --ids-file moved-ids.json --apply
daimon routines export-rollback --tenant TENANT_UUID \
  --ids-file moved-ids.json --output rollback.json
```

The pause records each routine's enabled state and next run. Repeating it preserves those first values; seeding or resuming clears them. Export does not write to the database.

For each routine, the export gives `enabled`, `resume_after` and `expected_next_run`. The source system must calculate its next slot strictly after `resume_after` and confirm it equals `expected_next_run` before restoring the enabled state. A routine paused for handback exports its original enabled state and next run. A routine paused by a person exports `enabled=false` and no next run. A claimed slot counts as run even if its run failed; never run it again in the source system.

Use only an export with `final=true`. The `not_final_reasons` field names any remaining issue, such as a selected routine still enabled or in flight, a pending delivery, a missing past slot, stale state, or a next-slot mismatch around a daylight-saving change. A routine left in flight after the scheduler stops already counts in `resume_after`. Check its logs and destination, reconcile the claim, then export again.
