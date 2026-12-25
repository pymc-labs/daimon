- **PostgreSQL connection limits.** Operators can enable
  `DAIMON_DATABASE__APPLY_ROLE_TIMEOUTS` to drop dead connections and limit how
  long stuck queries and abandoned transactions hold locks. The setting is off
  by default.
