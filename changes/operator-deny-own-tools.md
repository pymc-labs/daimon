- **The deny list stops Daimon's own tools.** A `daimon-mcp/<tool>` entry in
  `DAIMON_TOOL_SAFETY__DENIED` is refused for every caller, an operator token
  included, with tool safety on or off. Before, it stopped only the tools that
  ask on a card; publish tools and the rest still ran. A call that a person
  approved on a card does not run once the tool is denied; for another server
  that needs tool safety on, as its entry always has. A deployment with an
  empty deny list sees no change.
