- **Lock a page, batch its data and keep private notes.** `daimon artifacts lock` holds a
  people page for named readers, each signed in with their own Google account, until a
  date: no new versions, no new people, and tools reach it only from a reader's own DM or
  one pinned, sealed and private workflow version, whose Actions may call
  `artifact_db_query` and `artifact_db_write`. `artifact_db_write` takes batches that
  save all or none, fenced by `if_revision`, and `sources` that every reader of a locked
  page must be able to read. Managers' agents keep private `_` collections, and `_notes`
  shows one person links above the page, written only by that person's own agent. Agents share by email, events carry the sender's
  email, the deployment's own pages open without a prompt, and imports keep locks, notes,
  private data and expired pages.
