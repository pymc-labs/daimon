- **`daimon agents create` and `update` say when a file's `always_ask` is not used.**
  Daimon sets every toolset to always allow and decides approvals itself, so an
  `always_ask` in an agent file never took effect and nothing said so. The
  command now names the toolsets and points to the Approvals setting and to
  `daimon agents tool-rules set`. What is enforced does not change.
