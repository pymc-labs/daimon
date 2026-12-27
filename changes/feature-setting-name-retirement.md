- **Move seven old feature settings before upgrading.** They still work with
  warnings in this release; replace
  `DAIMON_THREAD_NAMING__ENABLED` with `DAIMON_FEATURES__THREAD_NAMING`,
  `DAIMON_PRIVATE_CHANNEL_MESSAGES__ENABLED` with
  `DAIMON_FEATURES__PRIVATE_CHANNEL_MESSAGES`,
  `DAIMON_OUTBOUND__REACH_BUDGET_ENABLED` with
  `DAIMON_FEATURES__REACH_BUDGET`,
  `DAIMON_MCP__REQUIRE_ROUTINE_DESTINATION` with
  `DAIMON_FEATURES__REQUIRE_ROUTINE_DESTINATION`,
  `DAIMON_PROGRESS_PLANS__MODE` with `DAIMON_FEATURES__PROGRESS_PLANS`,
  `DAIMON_THREAD_PARTICIPATION__MODE` with
  `DAIMON_FEATURES__PARTICIPATION`, and `DAIMON_MCP_CONTEXT__ENABLED` with
  `DAIMON_FEATURES__MCP_BRIEFING` (`on` or `off`, with `disabled` also accepted
  by the two mode settings). After removal, an old name left set has no effect,
  so an old `off` returns to the default, which is On for thread naming,
  private channel messages, reach budget, progress plans, and connected server
  briefing; `DAIMON_MCP__REQUIRE_ROUTINE_DESTINATION=true` becomes optional,
  while participation defaults Off; keep these eight old names:
  `DAIMON_WATCHES__ENABLED`, `DAIMON_LONG_JOBS__MAX_USD`,
  `DAIMON_LONG_JOBS__MAX_DEADLINE_MINUTES`,
  `DAIMON_OUTBOUND__MAX_THREADS`, `DAIMON_OUTBOUND__MAX_PLACES`,
  `DAIMON_OUTBOUND__MAX_PEOPLE`, `DAIMON_OUTBOUND__MAX_LENGTH`, and
  `DAIMON_TOOL_SAFETY__ENABLED`, because code still reads them directly and
  switching `DAIMON_WATCHES__ENABLED` to its feature name today would stop
  every watch; `DAIMON_TURN__PATH` has no effect and can be deleted.
