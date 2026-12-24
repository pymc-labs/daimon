- **The history store's settings start with a warning.** `DAIMON_FEATURES__HISTORY_SEARCH`,
  `DAIMON_FEATURES__BUILTIN_INTEGRATIONS` and every `DAIMON_HISTORY_SYNC__*` variable are
  ignored, each logged at startup as `settings.removed_variable_ignored`; delete them.
  A workspace's stored value for either switch is ignored too. The store's database roles
  (`definer`, `sync_writer`, `reader`, `replayer`) are no longer used and may be dropped.
