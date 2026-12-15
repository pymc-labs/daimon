- **No history store, copy worker or built-in integrations.** If you run the history
  copy worker, stop it before you check out this release, since the new Compose file does
  not name it: `docker compose --profile history stop history_sync` (or, after the
  upgrade, `docker compose up -d --remove-orphans` removes it). Upgrading drops the
  `history` schema an earlier upgrade from `main` may have built, with any copied chat
  in it, and the `vector` extension unless something else uses it; a database without
  that schema is left as it was. Downgrading builds an empty store: copied rows do not
  come back. A Space's `meetings`, `drive` and `integrations` settings are kept as
  stored and open nothing; a Spaces file may keep or remove them, but not add or change
  them.
