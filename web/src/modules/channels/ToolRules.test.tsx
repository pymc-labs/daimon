import { QueryClient, QueryClientProvider } from "@tanstack/react-query"
import { render, screen, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { MemoryRouter } from "react-router"
import { beforeEach, describe, expect, it, vi } from "vitest"

import { api } from "@/lib/api"
import { ToolRules } from "./ToolRules"
import type { ChannelDetail, ChannelSettings, ToolRule } from "./types"

vi.mock("@/lib/api", () => ({ api: { get: vi.fn(), put: vi.fn() } }))

const NOTES = "https://notes.example.com/mcp"
const helper = {
  id: "ag1", name: "helper",
  mcp_servers: [
    { key: "notes", name: "Notes", url: NOTES, tools: [{ name: "write" }] },
    { key: "plain", name: "Plain", url: "https://plain.example.com/mcp", tools: [{ name: "read" }] },
  ],
}
const rule = (tool: string, rule: ToolRule["rule"], active: boolean): ToolRule =>
  ({ agent: "helper", tool, tool_label: tool.split("/")[1]!, server_name: tool.split("/")[0]!, rule, scope: "chat", revision: 1, active })
const channel = { id: "c1", can_manage: true } as unknown as ChannelDetail

function show(toolRules: Partial<ChannelSettings["tool_rules"]>) {
  const s = { agents: { helper: { id: "ag1", name: "helper" } }, tool_rules: { editable: true, active: false, connection_urls: [], rules: [], ...toolRules } } as unknown as ChannelSettings
  render(<QueryClientProvider client={new QueryClient()}><MemoryRouter><ToolRules c={channel} s={s} /></MemoryRouter></QueryClientProvider>)
}

beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
  Element.prototype.scrollIntoView = () => {}
  Element.prototype.hasPointerCapture = () => false
  vi.mocked(api.get).mockImplementation(async (url: string) => ({ "/api/me": { capabilities: [] }, "/api/agents/ag1": helper, "/api/agents": [{ id: "ag1", name: "helper", avatar: null }] })[url] as never)
})

describe("ToolRules with tool safety off", () => {
  it("shows a stored allow on a row that counts", async () => {
    show({ connection_urls: [NOTES], rules: [rule("notes/write", "allow", true)] })
    await userEvent.click((await screen.findAllByRole("combobox", { name: "Rule" }))[0]!)
    expect(await screen.findByRole("option", { name: "Allow" })).toBeInTheDocument()
  })

  it("changes only the rows that count, offers only connections' tools and no allow", async () => {
    show({ connection_urls: [NOTES], rules: [rule("notes/write", "allow", true), rule("plain/read", "deny", false)] })
    expect(await screen.findByText("Read only")).toBeInTheDocument()
    expect(screen.getAllByRole("button", { name: "Clear" })).toHaveLength(1)
    expect(screen.getByText(/Deny, chat/)).toBeInTheDocument()

    await userEvent.click(await screen.findByRole("combobox", { name: "Agent" }))
    await userEvent.click(await screen.findByRole("option", { name: "helper" }))
    await userEvent.click(screen.getByRole("combobox", { name: "Tool" }))
    expect(await screen.findByRole("option", { name: "Notes: write" })).toBeInTheDocument()
    expect(screen.queryByRole("option", { name: "Plain: read" })).toBeNull()
    await userEvent.keyboard("{Escape}")

    const rules = screen.getAllByRole("combobox", { name: "Rule" })
    await userEvent.click(rules[rules.length - 1]!)
    const list = within(await screen.findByRole("listbox"))
    expect(list.getByRole("option", { name: "Ask" })).toBeInTheDocument()
    expect(list.queryByRole("option", { name: "Allow" })).toBeNull()
  })

  it("has no Add form when no connection exists", async () => {
    show({ rules: [rule("plain/read", "deny", false)] })
    expect(await screen.findByText("Read only")).toBeInTheDocument()
    expect(screen.queryByRole("combobox", { name: "Agent" })).toBeNull()
    expect(screen.queryByRole("button", { name: "Add" })).toBeNull()
  })
})
