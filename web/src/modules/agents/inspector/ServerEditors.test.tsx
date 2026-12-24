import { render, screen } from "@testing-library/react"
import { describe, expect, it, vi } from "vitest"

import type { Agent, AgentConfig, McpServer } from "../types"
import { ServerEditor } from "./ServerEditors"

const server: McpServer = {
  key: "notes", name: "Notes", url: "https://notes.example.com/mcp", auth: "token", credential: "connected",
  tools: [{ name: "search", description: "Find notes", effect: "read", rule: "allow" }, { name: "save", description: "Save a note", effect: "write", rule: "ask" }],
}
const show = (details: boolean) => {
  const agent = { id: "ag_w", can_view_details: details, owner: { id: "p1", name: "Ada" }, nodes: [] } as unknown as Agent
  render(<ServerEditor node="mcp:notes" agent={agent} config={agent as unknown as AgentConfig} ro={false} changed={new Set()} update={vi.fn()} select={vi.fn()} server={server} />)
}

describe("ServerEditor", () => {
  it("reads out the address, tools and rules, with nothing to edit", () => {
    show(true)
    expect(screen.getByText("https://notes.example.com/mcp")).toBeInTheDocument()
    expect(screen.getByText("search")).toBeInTheDocument()
    expect(screen.getByText("Ask")).toBeInTheDocument()
    expect(screen.queryByRole("textbox")).toBeNull()
    expect(screen.queryByRole("button")).toBeNull()
    expect(screen.queryByText(/Remove|Token|Credential/)).toBeNull()
  })

  it("keeps the address from someone who may not see it", () => {
    show(false)
    expect(screen.queryByText("https://notes.example.com/mcp")).toBeNull()
    expect(screen.getByText("search")).toBeInTheDocument()
  })
})
