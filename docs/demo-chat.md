# Demo chat

Demo chat lets an agent read what was said in your Discord server's rooms. Daimon keeps a copy
of the rooms in its data store, and an agent reads the copy as the person asking may read it.

## Turn it on

Demo chat needs the data store, which an operator sets up once with
[`DAIMON_DATA_STORE__URL`](configuration.md). Then a server admin turns Demo chat on for the
workspace and names the server's [internal roles](permissions.md#warn-about-outsiders). Until
they are named, nobody can read the copy, and turning Demo chat on says so. With it off,
nothing is copied for that workspace and no agent reads the copy.

The address names a database login that Demo chat reads and writes copied history as. Make it
once, after the migrations, as a superuser or the migration login. Use the name and password
from `DAIMON_DATA_STORE__URL` in place of `daimon_store` and the password below. Daimon refuses
to start if the login holds any other power or group.

```sql
CREATE ROLE daimon_store LOGIN PASSWORD 'the password'
  NOSUPERUSER NOBYPASSRLS NOCREATEROLE NOCREATEDB NOREPLICATION;
GRANT daimon_app TO daimon_store WITH INHERIT TRUE;
GRANT daimon_data_write TO daimon_store WITH INHERIT TRUE;
GRANT daimon_data_read TO daimon_store WITH INHERIT FALSE, SET TRUE;
```

## Who reads what

A person reads a copied day only when they can read its room in Discord, with its whole
history. The agent reads with the rights of the person who asked, never its own.

Each answer is checked once more just before the agent gets it. A change saved before that
check stops the answer: to room permissions, to a
[channel rule](permissions.md#channel-rules), turning Demo chat off, or a member deleting their
account. A change saved after
that check does not take back an answer already given. What the copy holds (a message deleted,
a day hidden, a room the copy lost) is as of the statement that read it. How soon a change
to room permissions takes effect is in [Permissions](permissions.md#channel-rules).

While permissions are still changing, the agent says to try again in a few seconds. A question
that takes more than 15 seconds returns nothing and asks for a shorter period.

A question in a public thread reads the same as in the room. A question in a private thread reads nothing.

## Search the copy

The agent searches the copy for the words the person gives. A word also finds its other forms,
so "deploy" finds "deployed". The agent can keep to a period, from a first day to a last day,
both included. It asks the person which days they mean when the period is unclear.

The agent can also keep to one room and its threads, such as "this channel" or a room the
person names, or to one thread. In a direct message it asks which room they mean. A room or
thread the person may not read here answers as a search that found nothing.

A server whose people write in another language may match only words as written:

```bash
daimon sources word-handling plain --guild <server id>
```

The days already copied change in batches, and search keeps working meanwhile. Run it again to
finish a change that stopped part way. `stemmed` puts back the default. When a second
`word-handling` command starts, the first one stops and the second one finishes.

## Copy a Discord server

An operator starts the copy, checks it, then publishes it. Nobody can read the copy until you
publish it.

1. Start copying the server. Add `--exclude` with a room's name for each room to leave out:

```bash
daimon sources start --guild <server id> --exclude random
```

2. See how far it got, what Discord holds back or refused, what the bot cannot read, what is
   overdue in UTC, and whether the copy worker is running. Problems come first, then what
   waits, then notes. Add `--json` for a list with each line's key and severity:

```bash
daimon sources status --guild <server id>
```

3. Let people read it once status says "Nothing is owed." Before that, a forum's older posts
   may still be unread, and the agent cannot always tell. Each room reads once its own copy
   has ended, and the agent says when part of the history is still being copied or missing:

```bash
daimon sources publish --guild <server id>
```

The copy checks for new messages every 15 minutes and reads the last 7 days again once a day.
It reads older days again slowly, with no set time: one after every four days of that re-check, otherwise at most one a minute.
A message deleted while the bot runs is hidden from later reads once the bot notes
it; an edit shows once its day is read again. People read a copied room as Discord lets each of them read it. Running `start` again with
another `--exclude` list deletes the copy of each room it adds to the list.

## Stop or delete a copy

Retire a copy to stop copying it and hide it from everything agents read after that. Its stored days stay:

```bash
daimon sources retire --guild <server id>
```

Resume copies a retired server again from the start, as the first copy did, and nobody reads
it until you publish it again. Purge deletes a retired copy's stored days for good. Run it once
to see how many days it deletes and the number to confirm with, then again with that number:

```bash
daimon sources resume --guild <server id>
daimon sources purge --guild <server id>
daimon sources purge --guild <server id> --confirm <number>
```

A purge that stops part way finishes when you run `purge` again. A purged server cannot be
copied again.

## Remove a person from a copy

Scrub a person to take their name and account out of a server's copied days, for good. Their
messages stay, shown under "name removed":

```bash
daimon sources scrub --guild <server id> --user <Discord user id>
```

Each day that names them, as the author of a message or as a mention, is hidden at once. The
copy then reads it from Discord again and stores it with "name removed" in place of the
person, also in days it copies later. A day Discord will not give again stays hidden.

A scrub does not reach a name typed as plain text, titles people set by hand, room names, file
names, the member directory, answers already given, logs or backups. Postgres keeps old
versions of changed rows until vacuum removes them, which autovacuum does on its own schedule.
A backup keeps the name until your backup retention deletes that backup.

When days were copied before this release, or a purge stopped part way, the scrub refuses and
prints the commands that fix it.

When a person deletes their Daimon account, the copy worker scrubs them from their
workspace's copy on its own. Until it does, no read or search shows a day that names them, or
a day copied before the copy kept who each day names. Readers are told some history is hidden.
`daimon sources status` counts what waits, and says what to run when a scrub refuses. A
workspace that starts its first copy after the deletion may store the name, so scrub that
person by hand.

## Run the copy worker

The copy worker keeps the copy current: it copies each started server, then reads new messages
every 15 minutes and the last 7 days again once a day. Run it beside the Discord bot, with the
same settings.

1. Set `DAIMON_DATA_STORE__URL` and the Discord bot's token, as for the bot.
2. Check that it can run. It prints `ready`, or one line for each problem and exits with 1:

```bash
daimon-data-worker --check
```

3. Start the worker:

```bash
daimon-data-worker
```

On a preview lane, start it with its profile:

```bash
docker compose --profile data-worker up -d data-worker
```

Each run logs a `data.copy.took` line when it takes a server and a `data.copy.run` line with how
it ended. The worker reports every 30 seconds, and `status` says when no worker has reported for
2 minutes, when it has done no work for 30 minutes while a server has work due, or when its steps
fail.

A worker starts no copy pass while the database is at another migration than the one it was
built for. It logs one `data.copy.wrong_database_version` line with both and waits, so finish
the deploy or the migration. A migration may land during the pass in flight, which expand and
contract keep safe; the check stops the out-of-date worker's next pass.

When a day the copy stored is gone from Discord, the day is hidden at once and kept. The copy
deletes no such day. `status` counts them, and `review` lists them by room:

```bash
daimon sources review --guild <server id>
```

If a room's history must go at once, leave the room out, which removes its stored days. To
remove the whole copy, retire the server and purge it.

```bash
daimon sources start --guild <server id> --exclude <room>
```

When Discord refuses a read 12 times in a row, the copy asks nothing
more about that room until you say so. `status` names the room with the command to try again:

```bash
daimon sources retry --guild <server id> --room <room id>
```

When Discord refuses the bot's token, every copy stops and makes no more requests, also after a
restart. A worker still using that token stays stopped. Put a new token in place, then clear
the stop of the token that was refused:

```bash
daimon sources clear-stop
```

Stopping the worker ends the run in flight and frees the server for another worker. A worker
killed before it frees the server holds it for at most 10 minutes; nothing it wrote is lost or
doubled. Turning Demo chat off stops a copy at its next request to Discord. Any number of
workers may run; each server is copied by one at a time.
