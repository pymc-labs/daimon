- **Move a deployment to another Anthropic workspace.** `daimon deployment move-workspace`
  copies the deployment's agents, environments, skills and memory stores into another
  workspace, keeping names and agent version numbers, then rewrites every stored ID in one
  transaction that commits only when no old ID is left
  ([Move to another Anthropic workspace](docs/operations.md#move-to-another-anthropic-workspace)).
