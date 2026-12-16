- **Artifacts for some workspaces only.** `DAIMON_ARTIFACT_PAGES__WORKSPACES` lists the
  workspaces that have artifacts, or `*` for all; empty, the default, means none. Elsewhere the setting, the Artifacts section, pages,
  API, tools (the hub's too), page watches, page-data polls and seeded skill are gone, and `daimon artifacts import`
  refuses. Inside, `artifacts` is off until turned on for an agent (`daimon features set
  artifacts on --agent NAME`), and channels and threads can turn it off again. Only where it
  is on does a conversation get the page tools and the `artifacts` skill; elsewhere the watch
  tools never mention pages, and off Discord they stay absent.
  `DAIMON_WEB__ARTIFACT_CONTENT_SHARED_HOST` lets listed workspaces serve every page from a
  single content host, with the trade-offs in the artifacts docs. Over https the GitHub
  connect cookies now carry the `__Host-` prefix, so a GitHub connect or link started
  before the upgrade must be started again.
