- **Removed default agents and duplicates are kept while they answer for a Space.**
  Daimon reports and keeps them while they answer for a Space or access settings
  are unreadable. Each archived duplicate has its own report line.
  `daimon defaults verify` reports a duplicate that apply would archive as drift;
  a kept one is not drift.
