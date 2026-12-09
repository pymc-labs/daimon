- **Demo chat: the agent can read saved days of chat, only those the asker may.** A
  new feature, Demo chat, Off until a server admin turns it on and offered only
  once `DAIMON_DATA_STORE__URL` names the data store's login in Daimon's own
  database. In a Discord room the agent is shown only what everyone in the room
  may read; in a person's own DM, what they may read; anywhere else, nothing.
  The agent can also look for words, and is shown the matching days with the part
  that matched. Search by meaning needs pgvector in Postgres and an embedding model,
  which the default server does not have, so it searches by words. The MCP server
  checks the login at start and refuses one that reaches another database. The
  upgrade adds a column recording who started each turn, and a search function.
