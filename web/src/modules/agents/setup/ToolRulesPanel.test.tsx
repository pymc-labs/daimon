import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { render, screen, waitFor } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { beforeEach, describe, expect, it, vi } from "vitest"

import { api } from "@/lib/api"
import type { Agent } from "../types"
import { ToolRulesPanel } from "./ToolRulesPanel"

vi.mock("@/lib/api", () => ({ api: { get: vi.fn(), put: vi.fn() } }))

const agent = {
  id: "ag_w", can_view_details: true,
  mcp_servers: [{ key: "notes", name: "Notes", tools: [{ name: "write" }] }],
} as unknown as Agent
const props = { node: "tools", agent, config: agent, ro: false, changed: new Set<string>(), update: () => {}, select: () => {} }

beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
  Element.prototype.scrollIntoView = () => {}
  Element.prototype.hasPointerCapture = () => false
})

describe("ToolRulesPanel", () => {
  it("changes a rule's scope with the revision it read", async () => {
    vi.mocked(api.get).mockResolvedValue({ active: true, connection_urls: [], rules: [{ tool: "notes/write", rule: "ask", scope: "chat", revision: 2, active: true }] } as never)
    vi.mocked(api.put).mockResolvedValue({} as never)
    render(<QueryClientProvider client={new QueryClient()}><ToolRulesPanel {...props} /></QueryClientProvider>)
    await userEvent.click((await screen.findAllByRole("combobox", { name: "Applies to" }))[0]!)
    await userEvent.click(await screen.findByRole("option", { name: "Chat and routines" }))
    await waitFor(() => expect(api.put).toHaveBeenCalledWith("/api/agents/ag_w/tool-rules", { tool: "notes/write", rule: "ask", scope: "chat_and_routines", expected_revision: 2 }))
  })

  it("only reads other servers' rules while tool safety is off", async () => {
    vi.mocked(api.get).mockResolvedValue({ active: false, connection_urls: [], rules: [{ tool: "notes/write", rule: "deny", scope: "chat", revision: 1, active: false }] } as never)
    render(<QueryClientProvider client={new QueryClient()}><ToolRulesPanel {...props} /></QueryClientProvider>)
    expect(await screen.findByText("Read only")).toBeInTheDocument()
    expect(screen.getByRole("button", { name: "Clear" })).toBeDisabled()
    expect(screen.queryByRole("button", { name: "Add" })).toBeNull()
  })

  it("still changes a connection's rule while tool safety is off, without offering allow", async () => {
    vi.mocked(api.get).mockResolvedValue({ active: false, connection_urls: ["https://notes.example.com/mcp"], choices: [{ tool: "notes/write", label: "Notes / write" }], rules: [{ tool: "notes/write", rule: "deny", scope: "chat", revision: 1, active: true }] } as never)
    vi.mocked(api.put).mockResolvedValue({} as never)
    render(<QueryClientProvider client={new QueryClient()}><ToolRulesPanel {...props} /></QueryClientProvider>)
    await userEvent.click(await screen.findByRole("button", { name: "Clear" }))
    await waitFor(() => expect(api.put).toHaveBeenCalledWith("/api/agents/ag_w/tool-rules", { tool: "notes/write", rule: null, scope: "chat", expected_revision: 1 }))
    const rules = screen.getAllByRole("combobox", { name: "Rule" })
    await userEvent.click(rules[rules.length - 1]!)
    expect(await screen.findByRole("option", { name: "Ask" })).toBeInTheDocument()
    expect(screen.queryByRole("option", { name: "Allow" })).toBeNull()
  })

  it("shows a stored allow on a connection's row while tool safety is off", async () => {
    vi.mocked(api.get).mockResolvedValue({ active: false, connection_urls: ["https://notes.example.com/mcp"], rules: [{ tool: "notes/write", rule: "allow", scope: "chat", revision: 1, active: true }] } as never)
    render(<QueryClientProvider client={new QueryClient()}><ToolRulesPanel {...props} /></QueryClientProvider>)
    await userEvent.click((await screen.findAllByRole("combobox", { name: "Rule" }))[0]!)
    expect(await screen.findByRole("option", { name: "Allow" })).toBeInTheDocument()
  })

  it("offers no allow on a row that has none while tool safety is off", async () => {
    vi.mocked(api.get).mockResolvedValue({ active: false, connection_urls: ["https://notes.example.com/mcp"], rules: [{ tool: "notes/write", rule: "deny", scope: "chat", revision: 1, active: true }] } as never)
    render(<QueryClientProvider client={new QueryClient()}><ToolRulesPanel {...props} /></QueryClientProvider>)
    await userEvent.click((await screen.findAllByRole("combobox", { name: "Rule" }))[0]!)
    expect(await screen.findByRole("option", { name: "Ask" })).toBeInTheDocument()
    expect(screen.queryByRole("option", { name: "Allow" })).toBeNull()
  })

  it("offers the tools of the workspace's connections, and Daimon's own, not the agent's other servers", async () => {
    vi.mocked(api.get).mockResolvedValue({ active: true, connection_urls: [], choices: [{ tool: "linear/get_issue", label: "Linear / get_issue" }], rules: [] } as never)
    const own = { ...agent, mcp_servers: [
      { key: "notes", name: "Notes", url: "https://notes.example.com/mcp", tools: [{ name: "write" }] },
      { key: "daimon-mcp", name: "Daimon", url: "https://daimon.example.com/mcp", tools: [{ name: "search" }] },
    ] } as unknown as Agent
    render(<QueryClientProvider client={new QueryClient()}><ToolRulesPanel {...props} agent={own} config={own} /></QueryClientProvider>)
    await userEvent.click(await screen.findByRole("combobox", { name: "Tool" }))
    expect(await screen.findByRole("option", { name: "Linear / get_issue" })).toBeInTheDocument()
    expect(screen.getByRole("option", { name: "All Daimon tools" })).toBeInTheDocument()
    expect(screen.getByRole("option", { name: "Daimon / search" })).toBeInTheDocument()
    expect(screen.queryByRole("option", { name: "Notes / write" })).toBeNull()
  })
})
