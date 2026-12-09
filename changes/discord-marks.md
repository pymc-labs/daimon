- **A message deleted in Discord stops being read from Demo chat's copy.** When a message is
  deleted, messages are deleted in bulk, or a thread or channel is deleted, the Discord bot
  notes it in the data store, and agents no longer read that day or room from the moment it
  is saved. An edited message's day is copied again; until then agents read the old words.
  The Discord bot opens the data store when `DAIMON_DATA_STORE__URL` is set and refuses to
  start on a store that fails its check, as the other processes do.
