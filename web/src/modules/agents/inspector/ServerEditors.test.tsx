import { render, screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { describe, expect, it, vi } from "vitest"

import type { Agent, AgentConfig, McpServer } from "../types"
import { ServerEditor } from "./ServerEditors"

const server: McpServer = {
  key: "notes", name: "Notes", url: "https://notes.example.com/mcp", auth: "token", credential: "connected",
  tools: [{ name: "search", description: "Find notes", effect: "read", rule: "allow" }, { name: "save", description: "Save a note", effect: "write", rule: "ask" }],
}
const show = (details: boolean, ro = false) => {
  const update = vi.fn()
  const agent = { id: "ag_w", can_view_details: details, owner: { id: "p1", name: "Ada" }, nodes: [] } as unknown as Agent
  render(<ServerEditor node="mcp:notes" agent={agent} config={agent as unknown as AgentConfig} ro={ro} changed={new Set()} update={update} select={vi.fn()} server={server} />)
  return update
}

describe("ServerEditor", () => {
  it("shows the address and changes only the tools' rules", async () => {
    const update = show(true)
    expect(screen.getByText("https://notes.example.com/mcp")).toBeInTheDocument()
    expect(screen.queryByRole("textbox")).toBeNull()
    expect(screen.queryByText(/Remove|Token|Credential/)).toBeNull()
    await userEvent.click(screen.getAllByRole("radio", { name: "Deny" })[1]!)
    const draft = { mcp_servers: [structuredClone(server)] } as unknown as AgentConfig
    update.mock.calls[0]![0](draft)
    expect(draft.mcp_servers[0]!.tools.map((t) => t.rule)).toEqual(["allow", "deny"])
  })

  it("lets a viewer read the rules only", () => {
    show(true, true)
    for (const rule of screen.getAllByRole("radio")) expect(rule).toBeDisabled()
  })

  it("keeps the address from someone who may not see it", () => {
    show(false)
    expect(screen.queryByText("https://notes.example.com/mcp")).toBeNull()
    expect(screen.getByText("search")).toBeInTheDocument()
  })
})
