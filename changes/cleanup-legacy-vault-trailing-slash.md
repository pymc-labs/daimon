- **`daimon github cleanup-legacy-vault` handles a trailing slash.** It deletes
  retired repo credentials recorded as `https://github.com/` as well as
  `https://github.com`, instead of stopping on them. Any other address still
  stops the cleanup.
