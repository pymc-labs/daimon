import { cleanup, screen, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { describe, expect, it, vi } from "vitest"

import { TooltipProvider } from "@/components/ui/tooltip"
import { api } from "@/lib/api"
import type { Capability } from "@/lib/types"
import { renderAt } from "@/test/render"
import { Integrations } from "./Integrations"
import type { AudienceOptions, Connection, ConnectionCall, Connections, ConnectionRow, ConnectionTool } from "./types"

vi.mock("@/lib/api", async (orig) => ({ ...(await orig<typeof import("@/lib/api")>()), api: { get: vi.fn(), post: vi.fn(), put: vi.fn() } }))

const row = (id: string, name: string): ConnectionRow => ({
  id, name, host: `${id}.example.com`, sign_in: "none", paused: false, status: "ready",
  shares: [], spaces_only: false, added_by: { id: "p1", name: "Ada" }, mine: true,
})
const list: Connections = { connections: [row("docs", "Docs search"), { ...row("wiki", "Team wiki"), mine: false }], pending: 1, hub_address: "https://daimon.example.com/discord/mcp" }
const request = { id: "r1", kind: "share", connection: { id: "docs", name: "Docs search", host: "docs.example.com" }, agent: null, requested_by: null, created_at: new Date().toISOString(), detail: "Everyone", first_share: false }

const open: Connection = {
  ...row("docs", "Docs search"), url: "https://docs.example.com/mcp", signed_server: null, skills: "review", created_at: new Date().toISOString(), has_key: false,
  signed_in: true, tools: [], skill_list: [], knowledge: [], can: { edit: false, resume: false, review: true }, note: null,
}

const people: AudienceOptions = { people: [{ id: "p1", name: "Ada" }, { id: "p2", name: "Bo" }], spaces: [] }

function show(capabilities: Capability[], requests: unknown[] = [request], data: Connections = list, at = "/integrations/mcp", one: Connection = open, calls: ConnectionCall[] = [], asked?: object) {
  Element.prototype.scrollIntoView = () => {}
  vi.mocked(api.get).mockImplementation(async (path: string) =>
    (path === "/api/me" ? { capabilities, workspace: { name: "Acme" } }
      : path.includes("/asked/") ? { ...asked } : path.endsWith("/requests") ? requests : path.includes("/calls") ? calls : path.includes("/audience") ? people : path === "/api/agents" ? []
        : path.endsWith("/connections/docs") ? one
          : path.endsWith("/connections") ? data : { servers: [] }) as never)
  renderAt(at, "/integrations/*", <TooltipProvider><Integrations /></TooltipProvider>)
}

describe("Connections", () => {
  it("shows admins the requests and members only their connections", async () => {
    show(["integrations.view", "integrations.manage", "connections.use"])
    expect(await screen.findByText("Docs search")).toBeInTheDocument()
    expect(await screen.findByText("Requests (1)")).toBeInTheDocument()
    expect(screen.getByRole("button", { name: "Add connection" })).toBeInTheDocument()
  })

  it("names the agent on a request to share one", async () => {
    show(["integrations.view", "integrations.manage", "connections.use"], [{ ...request, connection: null, agent: { id: "ag1", name: "Research agent" } }])
    expect(await screen.findByText("Research agent")).toBeInTheDocument()
  })

  it("lists connections for a member without the other tabs", async () => {
    show(["connections.use"])
    expect(await screen.findByText("Docs search")).toBeInTheDocument()
    expect(screen.queryByText(/Requests/)).not.toBeInTheDocument()
    expect(screen.queryByText("GitHub")).not.toBeInTheDocument()
  })

  it("says Not shared only on a connection the reader manages", async () => {
    show(["connections.use"])
    expect(await screen.findByText("Team wiki")).toBeInTheDocument()
    expect(screen.getAllByText("Not shared")).toHaveLength(1)
  })

  it("shows the address to add to a coding tool, and how to add it to Claude Code, only where there is one", async () => {
    show(["connections.use"])
    await userEvent.click(await screen.findByRole("button", { name: "Use from a coding tool" }))
    expect(await screen.findByText("https://daimon.example.com/discord/mcp")).toBeInTheDocument()
    expect(screen.getByText('claude mcp add --transport http daimon "https://daimon.example.com/discord/mcp"')).toBeInTheDocument()
    expect(screen.getByRole("button", { name: "Copy coding tool address" })).toBeInTheDocument()
  })

  it("offers no coding tool address where the hub is not set up", async () => {
    show(["connections.use"], [], { ...list, hub_address: null })
    expect(await screen.findByText("Docs search")).toBeInTheDocument()
    expect(screen.queryByRole("button", { name: "Use from a coding tool" })).not.toBeInTheDocument()
  })

  const answers = [{ label: "For everyone here", choice: "everyone" }, { label: "Only for me", choice: "me" }, { label: "Cancel", choice: "cancel" }]

  it("asks for the key after the answer, takes it once, and shows a refusal beside it", async () => {
    const asked = { headline: "Connect Bugs?", facts: ["bugs.example.com"], buttons: answers, needs: "key", chat: "c1" }
    const at = "/integrations/mcp?request=q1"
    show(["connections.use"], [], list, at, open, [], asked)
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByText("bugs.example.com")).toBeInTheDocument()
    expect(within(panel).queryByLabelText("Key")).not.toBeInTheDocument()
    await userEvent.click(within(panel).getByRole("button", { name: "Only for me" }))
    expect(api.post).not.toHaveBeenCalled()
    vi.mocked(api.post).mockRejectedValueOnce(new Error("The server did not take this key."))
    await userEvent.type(within(panel).getByLabelText("Key"), "k-1{Enter}")
    expect(await within(panel).findByRole("alert")).toHaveTextContent("The server did not take this key.")
    vi.mocked(api.post).mockImplementationOnce(async () => {
      Object.assign(asked, { headline: "Bugs is connected for you.", facts: [], buttons: [] })
      return { link: null } as never
    })
    await userEvent.click(within(panel).getByRole("button", { name: "Save key" }))
    expect(api.post).toHaveBeenLastCalledWith("/api/integrations/connections/asked/q1", { choice: "me", key: "k-1" })
    expect(await within(panel).findByRole("link", { name: "Back to chat" })).toHaveAttribute("href", "/chat/c1")
    expect(within(panel).queryByLabelText("Key")).not.toBeInTheDocument()
  })

  it("opens the sign-in for a request from a chat in its own tab", async () => {
    const tab = { opener: {}, location: { href: "" }, close: vi.fn() }
    vi.spyOn(window, "open").mockReturnValueOnce(tab as never)
    vi.mocked(api.post).mockResolvedValueOnce({ link: "https://daimon.example.com/sign-in" } as never)
    show(["connections.use"], [], list, "/integrations/mcp?request=q1", open, [], { headline: "Connect Bugs?", facts: [], buttons: answers, needs: "sign_in", chat: null })
    await userEvent.click(await screen.findByRole("button", { name: "For everyone here" }))
    expect(tab.location.href).toBe("https://daimon.example.com/sign-in")
    expect(api.post).toHaveBeenLastCalledWith("/api/integrations/connections/asked/q1", { choice: "everyone" })
  })

  it("asks for a key alone where there is one answer, and cancels with no key or tab", async () => {
    const tab = vi.spyOn(window, "open")
    vi.mocked(api.post).mockResolvedValue({ link: null } as never)
    const card = { headline: "The shared key for Bugs", facts: [], buttons: [{ label: "Enter it privately", choice: null }], needs: "key", chat: null }
    show(["connections.use"], [], list, "/integrations/mcp?request=q1", open, [], card)
    await userEvent.type(await screen.findByLabelText("Key"), "k-2{Enter}")
    expect(api.post).toHaveBeenLastCalledWith("/api/integrations/connections/asked/q1", { choice: null, key: "k-2" })
    cleanup()
    show(["connections.use"], [], list, "/integrations/mcp?request=q2", open, [], { ...card, buttons: answers })
    await userEvent.click(await screen.findByRole("button", { name: "Cancel" }))
    expect(api.post).toHaveBeenLastCalledWith("/api/integrations/connections/asked/q2", { choice: "cancel" })
    expect(tab).not.toHaveBeenCalled()
  })

  it("approves a request from the open connection", async () => {
    vi.mocked(api.post).mockResolvedValue(undefined as never)
    show(["integrations.view", "integrations.manage", "connections.use"], [request], list, "/integrations/mcp?connection=docs")
    const panel = await screen.findByRole("dialog")
    await userEvent.click(await within(panel).findByRole("button", { name: "Approve" }))
    expect(api.post).toHaveBeenCalledWith("/api/integrations/connections/requests/r1/decision", { approve: true })
  })

  it("approves a first share in one press, and takes the other skills choice from the menu", async () => {
    vi.mocked(api.post).mockResolvedValue(undefined as never)
    show(["integrations.view", "integrations.manage", "connections.use"], [{ ...request, first_share: true }], list, "/integrations/mcp?connection=docs")
    const panel = await screen.findByRole("dialog")
    await userEvent.click(await within(panel).findByRole("button", { name: "Approve" }))
    expect(api.post).toHaveBeenCalledWith("/api/integrations/connections/requests/r1/decision", { approve: true, skills: "review" })
    await userEvent.click(within(panel).getByRole("button", { name: "Skills" }))
    await userEvent.click(await screen.findByRole("menuitem", { name: "Flow freely" }))
    expect(api.post).toHaveBeenLastCalledWith("/api/integrations/connections/requests/r1/decision", { approve: true, skills: "free" })
  })

  const tool = (name: string, over: Partial<ConnectionTool>): ConnectionTool => ({ name, description: "", kind: "change", level: null, suggested: null, instructions: false, ...over })

  it("approves a waiting tool with the level it had, and sets the level of any other", async () => {
    vi.mocked(api.put).mockResolvedValue(undefined as never)
    const tools = [
      tool("delete_page", { suggested: "none" }), tool("get_page", { kind: "read", level: "full" }),
      tool("Server instructions", { kind: "read", level: "full", instructions: true }),
    ]
    show(["integrations.view", "integrations.manage", "connections.use"], [], list, "/integrations/mcp?connection=docs", { ...open, tools })
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByRole("combobox", { name: "delete_page level" })).toHaveTextContent("No access")
    await userEvent.click(within(panel).getByRole("button", { name: "Approve" }))
    expect(api.put).toHaveBeenLastCalledWith("/api/integrations/connections/docs/tools/delete_page", { level: "none" })
    const pick = (name: string) => { within(panel).getByRole("combobox", { name }).focus(); return userEvent.keyboard("{Enter}") }
    await pick("get_page level")
    await userEvent.click(await screen.findByRole("option", { name: "Ask first" }))
    expect(api.put).toHaveBeenLastCalledWith("/api/integrations/connections/docs/tools/get_page", { level: "ask" })
    await pick("Server instructions level")
    expect(await screen.findByRole("option", { name: "No access" })).toBeInTheDocument()
    expect(screen.queryByRole("option", { name: "Ask first" })).not.toBeInTheDocument()
  })

  it("only says a tool's level to someone who may not set it", async () => {
    show(["connections.use"], [], list, "/integrations/mcp?connection=docs", { ...open, can: { edit: true, resume: true, review: false }, tools: [tool("add_page", { level: "ask" })] })
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByText("Ask first")).toBeInTheDocument()
    expect(within(panel).getByText("Changes things")).toBeInTheDocument()
    expect(within(panel).queryByRole("combobox", { name: /level/ })).not.toBeInTheDocument()
  })

  it("does not offer a share to the person who added the connection", async () => {
    vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
    show(["connections.use"], [], list, "/integrations/mcp?connection=docs", { ...open, can: { edit: true, resume: true, review: false } })
    const panel = await screen.findByRole("dialog")
    await userEvent.click(await within(panel).findByRole("button", { name: "Share" }))
    expect(await screen.findByText("Bo")).toBeInTheDocument()
    expect(screen.queryByRole("option", { name: /Ada/ })).not.toBeInTheDocument()
  })

  it("offers only Spaces for a connection that is shared with Spaces alone", async () => {
    vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
    people.spaces = [{ id: "s1", name: "Finance" }]
    show(["integrations.view", "integrations.manage", "connections.use"], [], list, "/integrations/mcp?connection=docs", { ...open, spaces_only: true, can: { edit: true, resume: true, review: true } })
    const panel = await screen.findByRole("dialog")
    await userEvent.click(await within(panel).findByRole("button", { name: "Share" }))
    expect(await screen.findByText("Finance")).toBeInTheDocument()
    expect(screen.queryByText("Everyone")).not.toBeInTheDocument()
    expect(screen.queryByText("Bo")).not.toBeInTheDocument()
    people.spaces = []
  })

  it("names the agent beside the person in the record, and the agent alone where nobody asked", async () => {
    const at = new Date().toISOString()
    const call = (id: string, person: string | null, agent: string | null): ConnectionCall => ({
      id, at, tool: `tool_${id}`, outcome: "ran", reason: null,
      person: person ? { id: "p", name: person } : null, agent: agent ? { id: agent === "Deleted agent" ? "" : "ag1", name: agent, avatar: null } : null,
    })
    show(["integrations.view", "integrations.manage", "connections.use"], [], list, "/integrations/mcp?connection=docs", { ...open, can: { edit: true, resume: true, review: true } },
      [call("a", "Sam", "Analyst"), call("b", null, "Analyst"), call("c", "Sam", null), call("d", "Sam", "Deleted agent")])
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findAllByText("for")).toHaveLength(2)
    expect(within(panel).getAllByText("Analyst")).toHaveLength(2)
    expect(within(panel).getAllByText("Sam")).toHaveLength(3)
    expect(within(panel).getByText("Deleted agent")).toBeInTheDocument()
  })

  it("keeps the tab as Tool servers with the feature off", async () => {
    show(["integrations.view"])
    expect(await screen.findByRole("link", { name: "Tool servers" })).toBeInTheDocument()
    expect(screen.queryByText("Add connection")).not.toBeInTheDocument()
  })
})
