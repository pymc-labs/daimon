- **Seven old feature settings stop working in the release after this one.**
  Replace `DAIMON_THREAD_NAMING__ENABLED` with
  `DAIMON_FEATURES__THREAD_NAMING`,
  `DAIMON_PRIVATE_CHANNEL_MESSAGES__ENABLED` with
  `DAIMON_FEATURES__PRIVATE_CHANNEL_MESSAGES`,
  `DAIMON_OUTBOUND__REACH_BUDGET_ENABLED` with
  `DAIMON_FEATURES__REACH_BUDGET`,
  `DAIMON_MCP__REQUIRE_ROUTINE_DESTINATION` with
  `DAIMON_FEATURES__REQUIRE_ROUTINE_DESTINATION`,
  `DAIMON_PROGRESS_PLANS__MODE` with `DAIMON_FEATURES__PROGRESS_PLANS`,
  `DAIMON_THREAD_PARTICIPATION__MODE` with
  `DAIMON_FEATURES__PARTICIPATION`, and `DAIMON_MCP_CONTEXT__ENABLED` with
  `DAIMON_FEATURES__MCP_BRIEFING`. They still work with a warning in this
  release; use `on` or `off` for the new settings (the two mode settings also
  accept `disabled`); delete `DAIMON_TURN__PATH` because it has no effect;
  the watch gate, long-job hard ceilings, tool safety, and outbound fallback
  limits are unchanged; the old sign-in switches
  `DAIMON_MCP__ALLOW_LEGACY_TOKENS` and
  `DAIMON_MCP__LEGACY_TOKEN_CUTOFF` stop working in the same later release,
  so deployments using them must move to the current sign-in first (see
  [Operations](docs/operations.md)).
