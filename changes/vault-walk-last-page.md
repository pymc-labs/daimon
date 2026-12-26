- **Unused vaults are cleaned up again.** The scheduler stopped with
  "unreadable page" at the end of the session list, because Anthropic leaves
  `next_page` out of the last page. Vaults no session uses stayed in the
  workspace.
