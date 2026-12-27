- **A removed workspace can stay removed.** Set `DAIMON_ALLOWED_WORKSPACES__DISCORD`,
  `DAIMON_ALLOWED_WORKSPACES__SLACK` or `DAIMON_ALLOWED_WORKSPACES__TEAMS` to list the
  workspaces an installation may set up or bring back. A workspace that is not listed is
  never set up, and an archived one is not brought back by a restart, a mention, a Slack
  reinstall or Teams activity. Live workspaces that are not listed keep working, and
  removal still archives every workspace. Nothing from an archived, retired or unknown
  workspace that is not listed is handled: no reply, card, reaction or saved name. With no list, the one change is that posts and runs for an archived workspace wait until it is restored. A list with no entry stops startup.
