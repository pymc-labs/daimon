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
  ({ agent: "helper", agent_id: "ag1", tool, tool_label: tool.split("/")[1]!, server_name: tool.split("/")[0]!, rule, scope: "chat", revision: 1, active })
const channel = { id: "c1", can_manage: true } as unknown as ChannelDetail

function show(toolRules: Partial<ChannelSettings["tool_rules"]>, agents: object = { agents: { helper: { id: "ag1", name: "helper" } }, agents_by_id: { ag1: { id: "ag1", name: "helper" } } }) {
  const s = { ...agents, tool_rules: { editable: true, active: false, connection_urls: [], rules: [], ...toolRules } } as unknown as ChannelSettings
  render(<QueryClientProvider client={new QueryClient()}><MemoryRouter><ToolRules c={channel} s={s} /></MemoryRouter></QueryClientProvider>)
}

beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
  Element.prototype.scrollIntoView = () => {}
  Element.prototype.hasPointerCapture = () => false
  vi.mocked(api.get).mockImplementation(async (url: string) => ({ "/api/me": { capabilities: [] }, "/api/agents/ag1": helper, "/api/agents": [{ id: "ag1", name: "helper", avatar: null }] })[url] as never)
})

it("writes each change to the agent it was shown for, though two have one name", async () => {
  const older = { ...helper, id: "ag_older" }
  vi.mocked(api.get).mockImplementation(async (url: string) => ({ "/api/me": { capabilities: [] }, "/api/agents/ag_older": older, "/api/agents": [helper, older] })[url] as never)
  vi.mocked(api.put).mockResolvedValue({ channel, notes: [] } as never)
  show({ active: true, rules: [rule("notes/write", "ask", true), { ...rule("notes/write", "deny", true), agent_id: "ag_older", revision: 4 }] }, {
    agents: { helper: { id: "ag1", name: "helper" }, ag_older: { id: "ag_b", name: "named like an ID" } },
    agents_by_id: { ag1: { id: "ag1", name: "helper" }, ag_older: { id: "ag_older", name: "helper" } },
  })
  expect(await screen.findAllByText("helper")).toHaveLength(2)
  expect(screen.queryByText("named like an ID")).toBeNull()
  await userEvent.click((await screen.findAllByRole("button", { name: "Clear" }))[1]!)
  expect(api.put).toHaveBeenLastCalledWith("/api/channels/c1/tool-rules", { agent_id: "ag_older", tool: "notes/write", rule: null, scope: "chat", expected_revision: 4 })

  await userEvent.click(await screen.findByRole("combobox", { name: "Agent" }))
  await userEvent.click((await screen.findAllByRole("option", { name: "helper" }))[1]!)
  await userEvent.click(screen.getByRole("combobox", { name: "Tool" }))
  await userEvent.click(await screen.findByRole("option", { name: "Plain: read" }))
  await userEvent.click(screen.getAllByRole("combobox", { name: "Rule" }).at(-1)!)
  await userEvent.click(await screen.findByRole("option", { name: "Deny" }))
  await userEvent.click(screen.getByRole("button", { name: "Add" }))
  expect(api.put).toHaveBeenLastCalledWith("/api/channels/c1/tool-rules", { agent_id: "ag_older", tool: "plain/read", rule: "deny", scope: "chat", expected_revision: 0 })
})

it("lets an admin who is shown no agent IDs change a rule, by the agent's name", async () => {
  vi.mocked(api.put).mockResolvedValue({ channel, notes: [] } as never)
  show({ active: true, rules: [{ ...rule("notes/write", "ask", true), agent_id: null }] }, { agents: { helper: { id: null, name: "Private agent" } }, agents_by_id: {} })
  expect(await screen.findByText("Private agent")).toBeInTheDocument()
  await userEvent.click(screen.getByRole("button", { name: "Clear" }))
  expect(api.put).toHaveBeenLastCalledWith("/api/channels/c1/tool-rules", { agent: "helper", tool: "notes/write", rule: null, scope: "chat", expected_revision: 1 })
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
