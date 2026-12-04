- **Sessions left in a previous Anthropic workspace stay reachable.** After a deployment
  moves to another Anthropic workspace, its older sessions stay in the old one. An operator
  can set `DAIMON_ANTHROPIC__LEGACY_API_KEY` to the old workspace's key: a conversation whose
  session moved on is continued with its earlier messages quoted, its usage is still billed,
  and deleting a person's data or a retired install deletes those sessions too. The key is
  used only for sessions and files the current key cannot find, and never runs a turn.
