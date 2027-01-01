- **Removing `isolated` from an agent's file takes effect.** For Managed Agents,
  keep `isolated: true` in the file to retain isolation. Omitting it lifts
  isolation, ends existing agent-chat conversations and prevents starts with
  uploaded bundles. Before, the agent kept its isolated mark after
  `daimon defaults apply` or `daimon agents update`, so its conversations still
  had only a few of Daimon's tools. An agent in the defaults that is stuck this
  way is put right the next time Daimon starts.
