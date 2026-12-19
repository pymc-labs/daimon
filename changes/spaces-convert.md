- **Convert old Space settings.** Run
  `daimon spaces convert old-spaces.yaml --server records -o spaces.yaml` to move
  settings into a signed receiver's block. Review the converted file with
  `daimon spaces check spaces.yaml` before applying it. Commands that read a
  Spaces file refuse duplicate settings inside YAML merges.
