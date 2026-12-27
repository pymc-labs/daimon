- **Seven old feature names need replacing.** They still work with a warning
  in this release; in the release after this one, Daimon refuses to start
  while any is set and names its replacement:
  `DAIMON_THREAD_NAMING__ENABLED` → `DAIMON_FEATURES__THREAD_NAMING`,
  `DAIMON_PRIVATE_CHANNEL_MESSAGES__ENABLED` →
  `DAIMON_FEATURES__PRIVATE_CHANNEL_MESSAGES`,
  `DAIMON_OUTBOUND__REACH_BUDGET_ENABLED` →
  `DAIMON_FEATURES__REACH_BUDGET`,
  `DAIMON_MCP__REQUIRE_ROUTINE_DESTINATION` →
  `DAIMON_FEATURES__REQUIRE_ROUTINE_DESTINATION`,
  `DAIMON_PROGRESS_PLANS__MODE` → `DAIMON_FEATURES__PROGRESS_PLANS`,
  `DAIMON_THREAD_PARTICIPATION__MODE` →
  `DAIMON_FEATURES__PARTICIPATION`, and `DAIMON_MCP_CONTEXT__ENABLED` →
  `DAIMON_FEATURES__MCP_BRIEFING`. The new name behaves as the old one did
  when it takes the same meaning: write `on` for an old `true` or `on`, `off`
  for an old `false` or `off`, and `disabled` for an old `disabled` on the two
  mode settings, which keeps Off locked; keep these seven old names because
  code still reads them directly:
  `DAIMON_WATCHES__ENABLED`, `DAIMON_LONG_JOBS__MAX_USD`,
  `DAIMON_LONG_JOBS__MAX_DEADLINE_MINUTES`,
  `DAIMON_OUTBOUND__MAX_THREADS`, `DAIMON_OUTBOUND__MAX_PLACES`,
  `DAIMON_OUTBOUND__MAX_PEOPLE`, `DAIMON_OUTBOUND__MAX_LENGTH`;
  `DAIMON_FEATURES__TOOL_SAFETY` works now and
  `DAIMON_TOOL_SAFETY__ENABLED` is still accepted; `DAIMON_TURN__PATH=mux`
  (or empty) has no effect and can be deleted.
