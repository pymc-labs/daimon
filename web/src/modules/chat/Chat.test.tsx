import { act, fireEvent, screen, waitFor, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { beforeEach, expect, it, vi } from "vitest"

import { api } from "@/lib/api"
import { events, json, newClient, renderAt } from "@/test/render"
import { ChatView } from "./Chat"
import { loadEarlier, reset } from "./turns"
import type { Msg } from "./types"

vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/api")>()),
  api: { get: vi.fn(), post: vi.fn(), page: vi.fn() },
}))
vi.mock("@/lib/theme-context", () => ({ useTheme: () => ({ theme: "light", setTheme: vi.fn() }) }))

const daimon = { id: "ag1", name: "Daimon", avatar: "", model: "", description: "" }
const analyst = { ...daimon, id: "ag2", name: "Pricing Analyst" }
const me = { id: "p1", name: "Maya", email: "", role: "owner", capabilities: ["chat.use"], modules: ["chat"], workspace: { id: "w1", name: "Fernhill" }, workspaces: [], identities: [], accounts: [], credit: null }
const at = "2026-12-01T00:00:00Z"
// The list still names the agent that answered last.
const listed = { id: "s1", title: "Old chat", agent: analyst, updated_at: at }

function open(agent: typeof daimon, messages: Msg[], more: Record<string, unknown> = {}) {
  vi.mocked(api.page).mockResolvedValue({ rows: [listed], next: null } as never)
  vi.mocked(api.get).mockImplementation(async (path: string) => (
    path === "/api/me" ? me : path === "/api/chat/agents" ? [analyst, daimon]
      : path.startsWith("/api/chat/sessions/") ? { session: { ...listed, agent }, messages, ...more } : []) as never)
  const client = newClient()
  renderAt("/chat/s1", "/chat/:id", <ChatView />, client)
  return client
}

beforeEach(() => {
  vi.clearAllMocks()
  reset()
  vi.stubGlobal("ResizeObserver", class { observe() {} unobserve() {} disconnect() {} })
  Element.prototype.scrollIntoView = vi.fn()
})

it("names the agent that wrote each reply and the one that answers now", async () => {
  open(daimon, [
    { id: "m1", role: "user", content: "one", created_at: at },
    { id: "m2", role: "assistant", content: "from the old agent", created_at: at, agent: "Pricing Analyst" },
    { id: "m3", role: "assistant", content: "from the new agent", created_at: at, agent: "Daimon" },
  ])
  expect(await screen.findByText("from the old agent")).toBeInTheDocument()
  expect(screen.getAllByText("Pricing Analyst"), "over its reply only").toHaveLength(1)
  expect(screen.getAllByText("Daimon"), "over its reply, in the header and by the message box").toHaveLength(3)
  expect(await screen.findByRole("textbox", { name: "Message" })).toHaveAttribute("placeholder", "Message Daimon")
})

it("names the chat's agent over a reply that names none", async () => {
  open(analyst, [
    { id: "m1", role: "user", content: "one", created_at: at },
    { id: "m2", role: "assistant", content: "an answer", created_at: at },
  ])
  expect((await screen.findAllByText("an answer")).length).toBeGreaterThan(0)
  expect(screen.getAllByText("Pricing Analyst"), "over the reply, in the header and by the message box").toHaveLength(3)
})

it("offers no switch on a saved refusal that names no agent, once another agent answers", async () => {
  const refusal = (title: string, agent_id?: string) => ({ id: title, kind: "refusal" as const, title, body: "No answer was given.", help: "Switch back to Claude.", action: "switch_back_to_claude" as const, agent_id })
  open(daimon, [
    { id: "m1", role: "user", content: "one", created_at: at },
    { id: "m2", role: "assistant", content: "", created_at: at, agent: "Pricing Analyst", card: refusal("An older refusal") },
    { id: "m3", role: "user", content: "two", created_at: at },
    { id: "m4", role: "assistant", content: "", created_at: at, agent: "Daimon", card: refusal("A newer refusal", "ag1") },
  ])
  expect(await screen.findByText("An older refusal")).toBeInTheDocument()
  expect(screen.getByText("A newer refusal")).toBeInTheDocument()
  const button = screen.getByRole("button", { name: "Switch back to Claude" })
  const card = (title: string) => {
    let el = screen.getByText(title)
    while (!el.textContent!.includes("No answer was given.")) el = el.parentElement!
    return el.parentElement!
  }
  expect(card("A newer refusal")).toContainElement(button)
  expect(card("An older refusal")).not.toContainElement(button)
})

/** The name over the reply that says `text`: the nearest one around it. */
function over(text: string) {
  let el: HTMLElement | null = screen.getAllByText(text)[0]!
  for (; el; el = el.parentElement) {
    const name = [analyst.name, daimon.name].find((n) => within(el!).queryAllByText(n).length > 0)
    if (name) return name
  }
  return undefined
}

it("keeps the writer of replies already loaded when another agent takes over the chat", async () => {
  const client = open(analyst, [{ id: "m3", role: "user", content: "three", created_at: at }, { id: "m4", role: "assistant", content: "a later answer", created_at: at }], { next: 3 })
  await screen.findAllByText("a later answer")
  vi.mocked(api.get).mockImplementation(async () => (
    { session: { ...listed, agent: analyst }, messages: [{ id: "m1", role: "user", content: "one", created_at: at }, { id: "m2", role: "assistant", content: "an early answer", created_at: at }] }) as never)
  await loadEarlier("s1")
  await screen.findByText("an early answer")
  // Every screen painted from here on names the early reply's own agent.
  const named: (string | undefined)[] = []
  const watch = new MutationObserver(() => named.push(over("an early answer")))
  watch.observe(document.body, { childList: true, subtree: true, characterData: true, attributes: true })
  client.setQueryData(["chat", "session", "s1"], {
    session: { ...listed, agent: daimon }, next: 3,
    messages: [{ id: "m3", role: "user", content: "three", created_at: at }, { id: "m4", role: "assistant", content: "a later answer", created_at: at, agent: "Pricing Analyst" }],
  })
  await waitFor(() => expect(screen.getByRole("textbox", { name: "Message" })).toHaveAttribute("placeholder", "Message Daimon"))
  await waitFor(() => expect(named.length).toBeGreaterThan(0))
  watch.disconnect()
  expect(new Set(named)).toEqual(new Set(["Pricing Analyst"]))
  expect(over("a later answer")).toBe("Pricing Analyst")
})

it("names the writer of a reply still running after a reload", async () => {
  let go!: (r: Response) => void
  vi.stubGlobal("fetch", vi.fn(() => new Promise<Response>((resolve) => { go = resolve })))
  open(daimon, [
    { id: "m1", role: "user", content: "one", created_at: at },
    { id: "m2", role: "assistant", content: "half", created_at: at, streaming: true, agent: "Pricing Analyst" },
  ], { resume_from: "4" })
  await screen.findAllByText("half")
  expect(over("half")).toBe("Pricing Analyst")
  // A browser that attaches anew hears the name again, before the text.
  go(events([{ type: "agent", name: "Pricing Analyst" }, { type: "text", text: "half more" }, { type: "done", message: { id: "m2", role: "assistant", content: "half more", created_at: at, agent: "Pricing Analyst" } }]))
  await screen.findAllByText("half more")
  expect(over("half more")).toBe("Pricing Analyst")
})

it("sends to the agent the box names, and then names the one that answers now", async () => {
  open(analyst, [{ id: "m1", role: "user", content: "one", created_at: at }])
  const box = await screen.findByRole("textbox", { name: "Message" })
  await waitFor(() => expect(box).toHaveAttribute("placeholder", "Message Pricing Analyst"))
  const card = { id: "c_1", kind: "refusal" as const, title: "Your message wasn't read.", body: "Daimon answers here now.", help: "Send it again to ask Daimon." }
  const posted: { id: string; agent_id?: string }[] = []
  vi.stubGlobal("fetch", vi.fn(async (_path: string, init?: RequestInit) => {
    posted.push(JSON.parse(String(init!.body)))
    const unread = { id: "m3", role: "assistant", content: "", created_at: at, card }
    vi.mocked(api.get).mockImplementation(async (path: string) => (path === "/api/me" ? me
      : path.startsWith("/api/chat/sessions/") ? { session: { ...listed, agent: daimon }, messages: [{ id: "m1", role: "user", content: "one", created_at: at }, { id: posted[0]!.id, role: "user", content: "the prices", created_at: at }, unread] } : []) as never)
    return events([{ type: "done", message: unread }])
  }))
  await userEvent.type(box, "the prices{Enter}")
  await waitFor(() => expect(box).toHaveAttribute("placeholder", "Message Daimon"))
  expect(box).toHaveValue("")
  expect(screen.getByText("the prices")).toBeInTheDocument()
  expect(screen.getByText("Daimon answers here now.")).toBeInTheDocument()
  expect(posted.map((p) => p.agent_id)).toEqual(["ag2"])
})

const typed = async (text: string) => { await userEvent.type(screen.getByRole("textbox", { name: "Message" }), text) }
const attached = () => {
  fireEvent.drop(screen.getByRole("textbox", { name: "Message" }), { dataTransfer: { files: [new File(["a"], "notes.txt")], types: ["Files"] } })
}

// The draft is begun while the analyst answers; then the chat is read again and another agent does.
it.each<[string, { begin: () => unknown; then?: () => unknown; next?: string; to: string }]>([
  ["a text stays for the agent it was begun for", { begin: () => typed("the prices"), to: "ag2" }],
  ["a file alone does too", { begin: attached, to: "ag2" }],
  ["so does one begun for an agent of the same name", { begin: () => typed("the prices"), next: "Pricing Analyst", to: "ag2" }],
  ["a text added to it goes along", { begin: attached, then: () => typed("the prices"), to: "ag2" }],
  ["a text cleared and typed anew is for the agent shown by then", {
    begin: () => typed("the prices"), then: async () => { await userEvent.clear(screen.getByRole("textbox", { name: "Message" })); await typed("the sales") }, to: "ag1",
  }],
  ["a file removed and a text typed is too", {
    begin: attached, then: async () => { await userEvent.click(screen.getByRole("button", { name: "Remove notes.txt" })); await typed("the sales") }, to: "ag1",
  }],
])("keeps a draft for the agent it was begun for: %s", async (_, { begin, then, next = "Daimon", to }) => {
  me.capabilities = ["chat.use", "files.attach"]
  const client = open(analyst, [{ id: "m1", role: "user", content: "one", created_at: at }])
  const posted: { agent_id?: string }[] = []
  vi.stubGlobal("fetch", vi.fn(async (path: string, init?: RequestInit) => {
    if (path.endsWith("/uploads")) return json({ id: "up_1" })
    posted.push(JSON.parse(String(init!.body)))
    return events([{ type: "done", message: { id: "m3", role: "assistant", content: "ok", created_at: at } }])
  }))
  await screen.findByRole("button", { name: "Attach files" })
  await waitFor(() => expect(screen.getByRole("textbox", { name: "Message" })).toHaveAttribute("placeholder", "Message Pricing Analyst"))
  await begin()
  const session = { ...listed, agent: { ...daimon, name: next, model: "claude-haiku-5-5" } }
  act(() => { client.setQueryData(["chat", "session", "s1"], { session, messages: [{ id: "m1", role: "user", content: "one", created_at: at }, { id: "m2", role: "assistant", content: "from the new agent", created_at: at }] }) })
  await screen.findAllByText("from the new agent")
  await then?.()
  await userEvent.click(screen.getByRole("button", { name: "Send" }))
  await waitFor(() => expect(posted.map((m) => m.agent_id)).toEqual([to]))
})
