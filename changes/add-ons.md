- **Add-ons: read-only tool families an operator builds into the image, each result shown only to whom it belongs.**
  A package declares a family through `daimon.core.extend` and an entry point in
  the `daimon.addons` group; `daimon addons check` lists each family and each
  add-on refused with its reason, and a broken add-on never stops the server.
  `daimon addons bind`, `unbind` and `bindings` keep each workspace's binding of
  a family's connection, and `daimon identity link`, `unlink` and `list` record
  a person's account at an outside tool, which deleting the person's data
  removes. With the Add-on tools switch on and the family named in the workspace
  file, the agent can use its tools in a Discord room or DM: each result is
  decided after the outside tool answers and leaves a read receipt first, and a
  person not yet linked sees shared results only. OpenAI, Gemini and self-hosted
  turns are not offered add-on tools, and over MCP a tool a caller is not
  offered answers that it isn't available here. A call ends within 25 seconds.
  The product image carries no add-on. The upgrade adds the `addon_bindings` and
  `account_identities` tables.
