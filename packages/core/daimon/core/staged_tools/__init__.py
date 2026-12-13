"""The `daimon-mcp` tools of each staged switch, one module per feature key.

A staged switch (`history_search`, `spaces`, `builtin_integrations`, `github_user_access`)
goes Off, then Report only (`shadow`), then On. Its tools are offered only at On: Off and
Report only hide them from every session (`SessionToolset.hidden_daimon_tools`) and the server
refuses them (`CapabilityGateMiddleware`), as any capability's tools (`CAPABILITY_TOOLS`).

A tool registered on the server under one of these switches is named in that switch's own
module here, and nowhere else. A stored Gemini or OpenAI copy of an agent captured its Daimon
catalogue before the tool existed; hidden, the tool leaves that copy's credential check
(`TemplateMCPCredential.mint`) unchanged until the switch is On and the copies are captured again.
"""
