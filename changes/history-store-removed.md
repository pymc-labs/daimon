- **No history store, copy worker or built-in integrations.** Upgrading drops the
  `history` schema that an earlier upgrade from `main` may have built, with any
  copied chat in it, and the `vector` extension unless something else uses it.
  Stop any history copy worker before you upgrade. A Space's `meetings`, `drive`
  and `integrations` settings are kept as they are and open nothing; a Spaces
  file may keep or remove them, but not add or change them.
