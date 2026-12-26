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
  shares: [], spaces_only: false, everyone: false, spaces: [], added_by: { id: "p1", name: "Ada" }, mine: true,
})
const list: Connections = { connections: [row("docs", "Docs search"), { ...row("wiki", "Team wiki"), mine: false }], pending: 1, hub_address: "https://daimon.example.com/discord/mcp" }
const request = { id: "r1", kind: "share", connection: { id: "docs", name: "Docs search", host: "docs.example.com" }, agent: null, requested_by: null, created_at: new Date().toISOString(), detail: "Everyone", first_share: false, digests: ["d_add", "d_get"] }

const open: Connection = {
  ...row("docs", "Docs search"), url: "https://docs.example.com/mcp", skills: "review", created_at: new Date().toISOString(), has_key: false,
  signed_in: true, outside: false, tools: [], skill_list: [], knowledge: [], can: { edit: false, resume: false, review: true, outside: false }, note: null,
}

const people: AudienceOptions = { people: [{ id: "p1", name: "Ada" }, { id: "p2", name: "Bo" }], spaces: [] }

function show(capabilities: Capability[], requests: unknown[] = [request], data: Connections = list, at = "/integrations/connections", one: Connection = open, calls: ConnectionCall[] = [], asked?: object) {
  Element.prototype.scrollIntoView = () => {}
  vi.mocked(api.get).mockImplementation(async (path: string) =>
    (path === "/api/me" ? { capabilities, workspace: { name: "Acme" } }
      : path.includes("/asked/") ? { ...asked } : path.endsWith("/requests") ? requests : path.includes("/calls") ? calls : path.includes("/audience") ? people : path.endsWith("/agents") ? []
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

  it("says a connection that needs a key and has none needs a key, in the list and the panel", async () => {
    const keyless = { ...row("docs", "Docs search"), sign_in: "key" as const, status: "needs_key" as const }
    show(["connections.use"], [], { ...list, connections: [keyless] }, "/integrations/connections?connection=docs", { ...open, ...keyless })
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByText("Needs a key")).toBeInTheDocument()
    expect(screen.getAllByText("Needs a key").length).toBeGreaterThan(1)
    expect(screen.queryByText("Ready")).not.toBeInTheDocument()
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
    const at = "/integrations/connections?request=q1"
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
    show(["connections.use"], [], list, "/integrations/connections?request=q1", open, [], { headline: "Connect Bugs?", facts: [], buttons: answers, needs: "sign_in", chat: null })
    await userEvent.click(await screen.findByRole("button", { name: "For everyone here" }))
    expect(tab.location.href).toBe("https://daimon.example.com/sign-in")
    expect(api.post).toHaveBeenLastCalledWith("/api/integrations/connections/asked/q1", { choice: "everyone" })
  })

  it("asks for a key alone where there is one answer, and cancels with no key or tab", async () => {
    const tab = vi.spyOn(window, "open")
    vi.mocked(api.post).mockResolvedValue({ link: null } as never)
    const card = { headline: "The shared key for Bugs", facts: [], buttons: [{ label: "Enter it privately", choice: null }], needs: "key", chat: null }
    show(["connections.use"], [], list, "/integrations/connections?request=q1", open, [], card)
    await userEvent.type(await screen.findByLabelText("Key"), "k-2{Enter}")
    expect(api.post).toHaveBeenLastCalledWith("/api/integrations/connections/asked/q1", { choice: null, key: "k-2" })
    cleanup()
    show(["connections.use"], [], list, "/integrations/connections?request=q2", open, [], { ...card, buttons: answers })
    await userEvent.click(await screen.findByRole("button", { name: "Cancel" }))
    expect(api.post).toHaveBeenLastCalledWith("/api/integrations/connections/asked/q2", { choice: "cancel" })
    expect(tab).not.toHaveBeenCalled()
  })

  it("approves a request from the open connection, as far as the panel showed it", async () => {
    vi.mocked(api.post).mockResolvedValue(undefined as never)
    // The list of requests was read later than the panel: it names a wording the panel never showed.
    const tools = [tool("add", { level: "ask" }), tool("get", { kind: "read", level: "full" })]
    show(["integrations.view", "integrations.manage", "connections.use"], [{ ...request, digests: ["d_add", "d_get", "d_new"] }], list, "/integrations/connections?connection=docs", { ...open, tools })
    const panel = await screen.findByRole("dialog")
    await userEvent.click(await within(panel).findByRole("button", { name: "Approve" }))
    expect(api.post).toHaveBeenCalledWith("/api/integrations/connections/requests/r1/decision", { approve: true, seen: ["d_add", "d_get"] })
  })

  it("approves a first share in one press, and takes the other skills choice from the menu", async () => {
    vi.mocked(api.post).mockResolvedValue(undefined as never)
    show(["integrations.view", "integrations.manage", "connections.use"], [{ ...request, first_share: true }], list, "/integrations/connections?connection=docs")
    const panel = await screen.findByRole("dialog")
    await userEvent.click(await within(panel).findByRole("button", { name: "Approve" }))
    const sent = { approve: true, seen: [], levels: {} }
    expect(api.post).toHaveBeenCalledWith("/api/integrations/connections/requests/r1/decision", { ...sent, skills: "review" })
    await userEvent.click(within(panel).getByRole("button", { name: "Skills" }))
    await userEvent.click(await screen.findByRole("menuitem", { name: "Flow freely" }))
    expect(api.post).toHaveBeenLastCalledWith("/api/integrations/connections/requests/r1/decision", { ...sent, skills: "free" })
  })

  it("shows one Approve while a first share waits, and sends the levels picked with it", async () => {
    vi.mocked(api.post).mockResolvedValue(undefined as never)
    const tools = [tool("add_page", { suggested: "ask" }), tool("get_page", { kind: "read", suggested: "full" })]
    show(manage, [{ ...request, first_share: true, digests: ["d_add_page", "d_get_page"] }], list, "/integrations/connections?connection=docs", { ...open, tools })
    const panel = await screen.findByRole("dialog")
    await within(panel).findByRole("combobox", { name: "add_page level" })
    await pick(panel, "add_page level")
    await userEvent.click(await screen.findByRole("option", { name: "No access" }))
    expect(within(panel).getAllByRole("button", { name: "Approve" })).toHaveLength(1)
    await userEvent.click(within(panel).getByRole("button", { name: "Approve" }))
    expect(api.post).toHaveBeenCalledWith("/api/integrations/connections/requests/r1/decision", {
      approve: true, skills: "review", seen: ["d_add_page", "d_get_page"], levels: { add_page: "none", get_page: "full" },
    })
  })

  const tool = (name: string, over: Partial<ConnectionTool>): ConnectionTool => ({ name, digest: `d_${name}`, description: "", kind: "change", level: null, suggested: null, instructions: false, highest: "full", chat_only: false, ...over })

  const manage: Capability[] = ["integrations.view", "integrations.manage", "connections.use"]
  const rights = { edit: true, resume: true, review: true, outside: false }
  const URL = "/api/integrations/connections/docs/tools"
  const pick = (panel: HTMLElement, name: string) => { within(panel).getByRole("combobox", { name }).focus(); return userEvent.keyboard("{Enter}") }

  it("approves every waiting tool with the level each had, in one press, and sets the level of any other", async () => {
    vi.mocked(api.put).mockResolvedValue(undefined as never)
    const tools = [
      tool("delete_page", { suggested: "none" }), tool("add_page", { suggested: "ask" }), tool("get_page", { kind: "read", level: "full" }),
      tool("Server instructions", { kind: "read", level: "full", instructions: true }),
    ]
    show(manage, [], list, "/integrations/connections?connection=docs", { ...open, tools })
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByRole("combobox", { name: "delete_page level" })).toHaveTextContent("No access")
    expect(within(panel).getByRole("combobox", { name: "add_page level" })).toHaveTextContent("Ask first")
    await userEvent.click(within(panel).getByRole("button", { name: "Approve" }))
    const seen = ["d_delete_page", "d_add_page", "d_get_page", "d_Server instructions"]
    expect(api.put).toHaveBeenLastCalledWith(URL, { levels: { delete_page: "none", add_page: "ask" }, seen })
    await pick(panel, "get_page level")
    await userEvent.click(await screen.findByRole("option", { name: "Ask first" }))
    expect(api.put).toHaveBeenLastCalledWith(URL, { levels: { get_page: "ask" }, seen })
    await pick(panel, "Server instructions level")
    expect(await screen.findByRole("option", { name: "No access" })).toBeInTheDocument()
    expect(screen.queryByRole("option", { name: "Ask first" })).not.toBeInTheDocument()
  })

  it("sets a whole group from its header, never above what a tool may have, and says when they differ", async () => {
    vi.mocked(api.put).mockResolvedValue(undefined as never)
    const tools = [
      tool("get_page", { kind: "read", level: "ask" }), tool("get_user", { kind: "read", level: "full" }),
      tool("send_mail", { level: "none", highest: "ask" }),
    ]
    show(manage, [], list, "/integrations/connections?connection=docs", { ...open, tools })
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByRole("combobox", { name: "Reads level" })).toHaveTextContent("Mixed")
    expect(within(panel).getByRole("combobox", { name: "Changes things level" })).toHaveTextContent("No access")
    await pick(panel, "Reads level")
    await userEvent.click(await screen.findByRole("option", { name: "No access" }))
    expect(api.put).toHaveBeenLastCalledWith(URL, { levels: { get_page: "none", get_user: "none" }, seen: ["d_get_page", "d_get_user", "d_send_mail"] })
    await pick(panel, "Changes things level")
    await userEvent.click(await screen.findByRole("option", { name: "Full access" }))
    expect(api.put).toHaveBeenLastCalledWith(URL, { levels: { send_mail: "ask" }, seen: ["d_get_page", "d_get_user", "d_send_mail"] })
  })

  it("leaves out a level a tool cannot have and says that it always asks a person, and where it works only in chat", async () => {
    const tools = [tool("send_mail", { level: "ask", highest: "ask" }), tool("read_inbox", { kind: "read", level: "full", chat_only: true })]
    show(manage, [], list, "/integrations/connections?connection=docs", { ...open, tools })
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByText("Always asks a person")).toBeInTheDocument()
    expect(within(panel).getAllByText("Always asks a person")).toHaveLength(1)
    expect(within(panel).getByText("Only in chat")).toBeInTheDocument()
    await pick(panel, "send_mail level")
    expect(await screen.findByRole("option", { name: "Ask first" })).toBeInTheDocument()
    expect(screen.queryByRole("option", { name: "Full access" })).not.toBeInTheDocument()
  })

  it("only says a tool's level to someone who may not set it", async () => {
    show(["connections.use"], [], list, "/integrations/connections?connection=docs", { ...open, can: { edit: true, resume: true, review: false, outside: false }, tools: [tool("add_page", { level: "ask" })] })
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByText("Ask first")).toBeInTheDocument()
    expect(within(panel).getByText("Changes things")).toBeInTheDocument()
    expect(within(panel).queryByRole("combobox", { name: /level/ })).not.toBeInTheDocument()
  })

  it("says a connection is not set up any more and offers nothing", async () => {
    show(manage, [], list, "/integrations/connections?connection=docs", { ...open, status: "withdrawn", can: rights, tools: [tool("add_page", { level: "ask" })] })
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByText("Docs search is not set up any more. Ask whoever runs Daimon.")).toBeInTheDocument()
    for (const name of ["Share", "Pause"]) expect(within(panel).queryByRole("button", { name })).not.toBeInTheDocument()
    expect(within(panel).queryByRole("combobox")).not.toBeInTheDocument()
    expect(within(panel).queryByText("add_page")).not.toBeInTheDocument()
    expect(within(panel).getByRole("button", { name: "More" })).toBeInTheDocument()
  })

  it("gives a connection kept to Spaces no line about the operator", async () => {
    show(manage, [], list, "/integrations/connections?connection=docs", { ...open, spaces_only: true, can: rights, spaces: [{ id: "s1", name: "Finance" }], shares: [{ id: "x", audience: "space", person: null, space: { id: "s1", name: "Finance" }, state: "approved" }] })
    expect(await screen.findByRole("dialog")).toBeInTheDocument()
    expect(await screen.findByText("Finance")).toBeInTheDocument()
    expect(screen.queryByText(/operator/)).not.toBeInTheDocument()
  })

  it("adds a connection from a name and an address alone", async () => {
    vi.mocked(api.post).mockResolvedValue({ ...open, id: "new" } as never)
    show(["connections.use"], [], list, "/integrations/connections?connection=new")
    const panel = await screen.findByRole("dialog")
    expect(within(panel).queryByLabelText("Sign-in")).not.toBeInTheDocument()
    expect(within(panel).queryByLabelText("Key")).not.toBeInTheDocument()
    await userEvent.type(within(panel).getByLabelText("Name"), "Docs")
    await userEvent.type(within(panel).getByLabelText("Address"), "https://docs.example.com/mcp{Enter}")
    expect(api.post).toHaveBeenCalledWith("/api/integrations/connections", { name: "Docs", url: "https://docs.example.com/mcp" })
    expect(api.put).not.toHaveBeenCalled()
  })

  it("asks for the key at once, in the panel of a connection that wants one and has none", async () => {
    show(["connections.use"], [], list, "/integrations/connections?connection=docs", { ...open, sign_in: "key", has_key: false, can: { edit: true, resume: true, review: false, outside: false } })
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByLabelText("Key")).toBeInTheDocument()
    cleanup()
    show(["connections.use"], [], list, "/integrations/connections?connection=docs", { ...open, sign_in: "key", has_key: true, can: { edit: true, resume: true, review: false, outside: false } })
    expect(await screen.findByRole("button", { name: "Replace" })).toBeInTheDocument()
    expect(screen.queryByLabelText("Key")).not.toBeInTheDocument()
  })

  it("titles the server's instructions once, whoever reads them", async () => {
    const notes = tool("Server instructions", { kind: "read", instructions: true, description: "Start here." })
    show(["connections.use"], [], list, "/integrations/connections?connection=docs", { ...open, tools: [notes], can: { edit: true, resume: true, review: false, outside: false } })
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByText("Start here.")).toBeInTheDocument()
    expect(within(panel).getAllByText("Server instructions")).toHaveLength(1)
    cleanup()
    show(manage, [], list, "/integrations/connections?connection=docs", { ...open, tools: [notes] })
    expect(await screen.findByText("Start here.")).toBeInTheDocument()
    expect(screen.getAllByText("Server instructions")).toHaveLength(1)
  })

  it("does not call a connection ready while its server does not answer", async () => {
    const down = "docs did not answer. Try again in a moment."
    show(manage, [], list, "/integrations/connections?connection=docs", { ...open, status: "ready", note: down })
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findByText(down)).toBeInTheDocument()
    expect(within(panel).queryByText("Ready")).not.toBeInTheDocument()
    cleanup()
    show(manage, [], list, "/integrations/connections?connection=docs", { ...open, status: "ready", note: null })
    expect(await within(await screen.findByRole("dialog")).findByText("Ready")).toBeInTheDocument()
  })

  it("approves a skill with the digest it showed", async () => {
    vi.mocked(api.put).mockResolvedValue(undefined as never)
    show(manage, [], list, "/integrations/connections?connection=docs", { ...open, skill_list: [{ uri: "skill://docs/style", name: "Style", digest: "d_style", state: "waiting" }] })
    const panel = await screen.findByRole("dialog")
    await userEvent.click(await within(panel).findByRole("button", { name: "Approve" }))
    expect(api.put).toHaveBeenCalledWith("/api/integrations/connections/docs/skills/skill%3A%2F%2Fdocs%2Fstyle", { state: "approved", digest: "d_style" })
  })

  it("lets an admin open a connection everyone has to people from outside, and nobody else", async () => {
    vi.mocked(api.put).mockResolvedValue({ outside: true } as never)
    show(manage, [], list, "/integrations/connections?connection=docs", { ...open, everyone: true, can: { ...rights, outside: true } })
    const panel = await screen.findByRole("dialog")
    await userEvent.click(await within(panel).findByRole("switch", { name: "People from outside" }))
    expect(api.put).toHaveBeenLastCalledWith("/api/integrations/connections/docs/outside", { outside: true })
    cleanup()
    show(manage, [], list, "/integrations/connections?connection=docs", { ...open, everyone: false, can: { ...rights, outside: true } })
    expect(await screen.findByRole("dialog")).toBeInTheDocument()
    expect(screen.queryByRole("switch")).not.toBeInTheDocument()
    cleanup()
    show(["connections.use"], [], list, "/integrations/connections?connection=docs", { ...open, everyone: true, can: { ...rights, outside: false } })
    expect(await screen.findByRole("dialog")).toBeInTheDocument()
    expect(screen.queryByRole("switch")).not.toBeInTheDocument()
  })

  it("shows what a Space has in one list, its own connections and the ones everyone has", async () => {
    const fin = { id: "s1", name: "Finance" }
    const data = { ...list, connections: [{ ...row("a", "Ledger"), spaces: [fin] }, { ...row("b", "Wiki"), everyone: true }, { ...row("c", "Mail"), spaces: [{ id: "s2", name: "Sales" }] }] }
    show(["connections.use"], [], data, "/integrations/connections?space=s1")
    expect(await screen.findByText("Ledger")).toBeInTheDocument()
    expect(screen.getByText("Wiki")).toBeInTheDocument()
    expect(screen.queryByText("Mail")).not.toBeInTheDocument()
  })

  it("does not offer a share to the person who added the connection", async () => {
    vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
    show(["connections.use"], [], list, "/integrations/connections?connection=docs", { ...open, can: { edit: true, resume: true, review: false, outside: false } })
    const panel = await screen.findByRole("dialog")
    await userEvent.click(await within(panel).findByRole("button", { name: "Share" }))
    expect(await screen.findByText("Bo")).toBeInTheDocument()
    expect(screen.queryByRole("option", { name: /Ada/ })).not.toBeInTheDocument()
  })

  it("offers only Spaces for a connection that is shared with Spaces alone", async () => {
    vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
    people.spaces = [{ id: "s1", name: "Finance" }]
    show(["integrations.view", "integrations.manage", "connections.use"], [], list, "/integrations/connections?connection=docs", { ...open, spaces_only: true, can: { edit: true, resume: true, review: true, outside: false } })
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
    show(["integrations.view", "integrations.manage", "connections.use"], [], list, "/integrations/connections?connection=docs", { ...open, can: { edit: true, resume: true, review: true, outside: false } },
      [call("a", "Sam", "Analyst"), call("b", null, "Analyst"), call("c", "Sam", null), call("d", "Sam", "Deleted agent")])
    const panel = await screen.findByRole("dialog")
    expect(await within(panel).findAllByText("for")).toHaveLength(2)
    expect(within(panel).getAllByText("Analyst")).toHaveLength(2)
    expect(within(panel).getAllByText("Sam")).toHaveLength(3)
    expect(within(panel).getByText("Deleted agent")).toBeInTheDocument()
  })

  it("leaves the tab out with the feature off", async () => {
    show(["integrations.view"], [], list, "/integrations")
    expect(await screen.findByRole("link", { name: "GitHub" })).toBeInTheDocument()
    expect(screen.queryByRole("link", { name: "Connections" })).not.toBeInTheDocument()
    expect(screen.queryByRole("link", { name: "Tool servers" })).not.toBeInTheDocument()
  })

  it("moves the old tool servers address to Connections and keeps what it opens", async () => {
    show(["connections.use"], [], list, "/integrations/mcp?connection=docs")
    expect(await screen.findByRole("dialog")).toBeInTheDocument()
    expect(api.get).toHaveBeenCalledWith("/api/integrations/connections/docs")
  })
})
