// Integrations: chat installs, GitHub, connections and API tokens for Fernhill Labs.
import { http, HttpResponse, type HttpHandler } from "msw"

import type {
  AgentShares, ApiToken, Asked, Audience, AudienceOptions, Connection, ConnectionCall, ConnectionRow, Connections, ConnectionSkill, ConnectionStatus, ConnectionTool,
  Github, Level, MessageSettings, Minted, NewConnection, Ref, Share, ShareBody, SignIn, Tokens, Workspaces,
} from "@/modules/integrations/types"
import { forbidden, wait } from "./util"
import { AGENTS, connectionsMode, me, PEOPLE } from "./world"

const ago = (h: number) => new Date(Date.now() - h * 3_600_000).toISOString()
const ahead = (d: number) => new Date(Date.now() + d * 86_400_000).toISOString()

const workspaces: Workspaces = {
  workspaces: [
    { platform: "discord", name: "Fernhill Labs", status: "connected", problem: false, teams: [] },
    { platform: "slack", name: "Fernhill Labs", status: "disconnected", problem: true, teams: [] },
    { platform: "teams", name: "Fernhill Labs", status: "connected", problem: false, teams: [{ id: "t1", name: "Data science" }, { id: "t2", name: "Field sales" }] },
  ],
}

const github: Github = {
  configured: true,
  installations: [
    { id: "9", account: "fernhill-labs", selection: "selected", repos: 7, state: "active", refreshed_at: ago(3) },
    { id: "12", account: "fernhill-oss", selection: "all", repos: 2, state: "suspended", refreshed_at: ago(90) },
  ],
  agents: [
    { id: "ag_review", name: "Code Reviewer", repos: [
      { name: "fernhill-labs/mmm-core", access: "read", shared: true, status: "active", working: false },
      { name: "fernhill-labs/adstock", access: "write", shared: false, status: "active", working: true },
      { name: "fernhill-oss/docs", access: "read", shared: true, status: "suspended", working: false },
    ] },
    { id: "ag_mmm", name: "MMM Analyst", repos: [{ name: "fernhill-labs/mmm-core", access: "write", shared: true, status: "active", working: true }] },
  ],
  requests: [
    { id: "r1", agent: "Pricing Analyst", agent_id: "ag_pricing", requester_id: "p_priya", repos: ["fernhill-labs/pricing-models"], access: "write", requester: "Priya Raman", created_at: ago(5), expires_at: ahead(2), waiting_github: false },
    { id: "r2", agent: "Sales Desk", agent_id: "ag_sales", requester_id: "p_aiko", repos: ["fernhill-labs/crm-sync", "fernhill-labs/decks"], access: "read", requester: "Aiko Tanaka", created_at: ago(30), expires_at: ahead(1), waiting_github: true },
  ],
  trouble: [
    { kind: "push", subject: "fernhill-labs/mmm-core main", attempts: 3, error: "2 agents failed to sync", at: ago(2) },
    { kind: "installation", subject: "fernhill-oss", attempts: 5, error: "GitHub says the install is paused", at: ago(26) },
  ],
}

const SCOPES = [
  { id: "tenant:read", label: "Read the workspace summary" }, { id: "channels:write", label: "Change channel settings" },
  { id: "agents:archive", label: "Archive channel copies" }, { id: "promo:redeem", label: "Redeem promo codes" },
  { id: "issues:read", label: "Read failures and warnings" }, { id: "artifacts:data", label: "Read and write page data" },
  { id: "away:write", label: "Replace away statuses from a feed" },
  { id: "token:renew", label: "Renew itself before it expires" },
]
const tokens: ApiToken[] = [
  { id: "tk1", label: "Status dashboard", scopes: ["tenant:read"], created_at: ago(24 * 6), expires_at: ahead(24) },
  { id: "tk2", label: null, scopes: ["tenant:read", "channels:write"], created_at: ago(24 * 20), expires_at: ahead(10) },
]

const admin = () => me()?.capabilities.includes("integrations.view")
const writer = () => me()?.capabilities.includes("integrations.manage")
let n = 0

const tokenHandlers: HttpHandler[] = [
  http.get("/api/integrations/workspaces", async () => { await wait(); return admin() ? HttpResponse.json(workspaces) : forbidden() }),
  http.get("/api/integrations/github", async () => { await wait(); return admin() ? HttpResponse.json(github) : forbidden() }),
  http.get("/api/integrations/tokens", async () => {
    await wait()
    const body: Tokens = { configured: true, scopes: SCOPES, days: 30, tokens }
    return admin() ? HttpResponse.json(body) : forbidden()
  }),
  http.post("/api/integrations/tokens", async ({ request }) => {
    await wait(400)
    if (!writer()) return forbidden()
    const b = (await request.json()) as { scopes: string[]; label?: string }
    if (!b.scopes.length || b.scopes.some((s) => !SCOPES.some((x) => x.id === s))) {
      return HttpResponse.json({ detail: "Pick at least one permission from the list." }, { status: 422 })
    }
    const id = `tk${Date.now()}`
    const row: ApiToken = { id, label: b.label ?? null, scopes: b.scopes, created_at: new Date().toISOString(), expires_at: ahead(30) }
    tokens.unshift(row)
    const out: Minted = { token: `mock-token-${++n}-not-a-real-credential`, id, scopes: row.scopes, expires_at: row.expires_at! }
    return HttpResponse.json(out, { headers: { "Cache-Control": "no-store" } })
  }),
  http.delete("/api/integrations/tokens/:id", async ({ params }) => {
    await wait(200)
    if (!writer()) return forbidden()
    const i = tokens.findIndex((t) => t.id === params.id)
    if (i < 0) return HttpResponse.json({ detail: "This API token isn't here." }, { status: 404 })
    tokens.splice(i, 1)
    return new HttpResponse(null, { status: 204 })
  }),
]

// Connections ---------------------------------------------------------------------------------------------------

/** A tool as the server stores it: `level` is what an admin set for its name, null while it has the default. */
type Tool = Omit<ConnectionTool, "level" | "default"> & { level: Level | null }
type Rec = {
  id: string; name: string; url: string; sign_in: SignIn; signed_server: string | null
  paused: boolean; added_by: Ref | null; created_at: string; key: boolean; shares: Share[]; tools: Tool[]; skill_list: ConnectionSkill[]
  knowledge: { uri: string; name: string }[]; signed_in: Set<string>; calls: Omit<ConnectionCall, "id">[]
  /** Nobody is asked before using it. */
  preapproved?: boolean
  /** The people who said yes to it. */
  approved: Set<string>
  /** Kept to its Spaces; the operator's server also has to list them. */
  kept?: boolean
  withdrawn?: boolean
  outside?: boolean
  /** The channels it is kept to; absent is anywhere. */
  only_in?: Ref[]
}

const person = (id: string): Ref => ({ id, name: PEOPLE.find((p) => p.id === id)!.name })
const SPACES: Ref[] = [{ id: "sp_data", name: "Data science" }, { id: "sp_field", name: "Field sales" }]
/** The spaces each person is in. */
const IN_SPACE: Record<string, string[]> = { p_priya: ["sp_data"], p_jonas: ["sp_data", "sp_field"], p_maya: ["sp_data"] }
/** A tool at its default level unless an admin set one. */
const tool = (name: string, description: string, kind: Tool["kind"], level: Level | null = null, over: Partial<Tool> = {}): Tool =>
  ({ name, description, kind, level, instructions: false, highest: "full", chat_only: false, ...over })
const notes = (description: string, level: Level | null = null): Tool =>
  ({ ...tool("Server instructions", description, "read", level), instructions: true })
const levelOf = (t: Tool): Level => t.level ?? (t.kind === "read" ? "full" : "ask")
let seq = 0
const share = (audience: Audience, who?: Ref): Share => ({
  id: `sh_${++seq}`, audience, person: audience === "person" ? who! : null, space: audience === "space" ? who! : null,
})
/** `by` is who asked, if anyone; `agent` made the use, or "gone" for one that was deleted. */
const call = (h: number, by: string | null, name: string, outcome: "ran" | "refused" = "ran", reason: string | null = null, agent: string | null = null): Omit<ConnectionCall, "id"> => {
  const held = agent && agent !== "gone" ? AGENTS.find((a) => a.id === agent)! : null
  return {
    at: ago(h), person: by ? person(by) : null, tool: name, outcome, reason,
    agent: agent === "gone" ? { id: "", name: "Deleted agent", avatar: null } : held && { id: held.id, name: held.name, avatar: held.avatar ?? null },
  }
}

const recs: Rec[] = [
  {
    id: "cn_docs", name: "Docs search", url: "https://docs.example.com/mcp", sign_in: "none", signed_server: null, paused: false, outside: true,
    added_by: person("p_jonas"), created_at: ago(24 * 40), key: false, shares: [share("everyone")], approved: new Set(["p_maya"]),
    tools: [tool("search_docs", "Search every page of the handbook and return the best matches.", "read"), tool("get_page", "Fetch one page by its path.", "read"), tool("update_page", "Replace the text of one page.", "change", "none")],
    skill_list: [{ uri: "skill://docs/style-guide", name: "Style guide" }, { uri: "skill://docs/release-notes", name: "Release notes" }],
    knowledge: [{ uri: "docs://handbook", name: "Handbook" }, { uri: "docs://glossary", name: "Glossary" }], signed_in: new Set(),
    calls: [call(0.4, "p_priya", "search_docs", "ran", null, "ag_default"), call(1, null, "get_page", "ran", null, "ag_mmm"), call(2, "p_jonas", "get_page"), call(5, "p_maya", "search_docs", "ran", null, "gone"), call(30, "p_priya", "search_docs")],
  },
  {
    id: "cn_warehouse", name: "Warehouse", url: "https://warehouse.example.com/mcp", sign_in: "signed", signed_server: "warehouse", paused: false, preapproved: true,
    added_by: null, created_at: ago(24 * 18), key: false, shares: [share("space", SPACES[0])], kept: true, approved: new Set(),
    tools: [
      tool("list_tables", "List the tables the warehouse exposes.", "read"), tool("describe_table", "Columns, types and row counts for one table.", "read"),
      tool("run_query", "Run a read-only SQL query and return up to 1000 rows.", "read"), tool("refresh_view", "Rebuild a materialized view from its source tables.", "change", "full"),
      tool("export_csv", "Write a query result to a CSV file and return its link.", "change"), tool("drop_table", "Remove a table.", "change", "none"),
      tool("send_report", "Mail a saved report to a person.", "change", "ask", { highest: "ask" }), tool("chat_summary", "Summarize the numbers in the room's thread.", "read", "full", { chat_only: true }),
      tool("export_pdf", "Write a report to a PDF file and return its link.", "change"),
      notes("Start with list_tables, then describe_table before a query.\nQueries time out after 60 seconds; add a LIMIT to large tables.\nrefresh_view locks the view for a minute, so run it outside working hours.\nexport_csv links expire after a day."),
    ],
    skill_list: [{ uri: "skill://warehouse/dashboards", name: "Dashboards" }, { uri: "skill://warehouse/sql-style", name: "SQL style" }],
    knowledge: [{ uri: "wh://schema", name: "Schema reference" }], signed_in: new Set(),
    calls: [call(0.2, "p_priya", "run_query"), call(1, "p_priya", "refresh_view", "refused", "A change sent as a read"), call(3, "p_jonas", "describe_table"), call(26, "p_priya", "drop_table", "refused", "An admin gave this tool no access")],
  },
  {
    id: "cn_tickets", name: "Ticket tracker", url: "https://tickets.example.com/mcp", sign_in: "person", signed_server: null, paused: false,
    added_by: person("p_priya"), created_at: ago(24 * 9), key: false, shares: [share("space", SPACES[0]), share("person", person("p_jonas"))], approved: new Set(),
    tools: [tool("find_tickets", "Search tickets by text, owner or status.", "read"), tool("open_ticket", "Open a new ticket.", "change"), tool("comment", "Add a comment to a ticket.", "change")],
    skill_list: [{ uri: "skill://tickets/triage", name: "Triage" }], knowledge: [], signed_in: new Set(["p_priya", "p_maya"]),
    calls: [call(0.9, "p_priya", "find_tickets"), call(8, "p_jonas", "open_ticket")],
  },
  {
    id: "cn_pricing", name: "Pricing notes", url: "https://notes.example.com/mcp", sign_in: "key", signed_server: null, paused: false,
    added_by: person("p_priya"), created_at: ago(30), key: true, shares: [share("everyone")], approved: new Set(["p_jonas"]),
    tools: [tool("get_note", "Read one note by title.", "read"), tool("search_notes", "Search all notes.", "read"), tool("add_note", "Save a new note.", "change"), notes("Search before you add a note, so the same note is not saved twice.")],
    skill_list: [], knowledge: [{ uri: "notes://index", name: "Index" }], signed_in: new Set(), calls: [call(0.5, "p_priya", "search_notes")],
  },
  {
    id: "cn_calendar", name: "Team calendar", url: "https://calendar.example.com/mcp", sign_in: "person", signed_server: null, paused: true,
    added_by: person("p_jonas"), created_at: ago(24 * 60), key: false, shares: [share("everyone")], approved: new Set(),
    tools: [tool("list_events", "Events between two dates.", "read"), tool("find_free_time", "Slots when several people are free.", "read")],
    skill_list: [], knowledge: [], signed_in: new Set(), calls: [call(72, "p_priya", "list_events")],
  },
]
recs.push(
  {
    id: "cn_packs", name: "Sales packs", url: "https://packs.example.com/mcp", sign_in: "signed", signed_server: "packs", paused: false, preapproved: true,
    added_by: null, created_at: ago(24 * 12), key: false, shares: [share("space", SPACES[1]), share("space", SPACES[0])], kept: true, approved: new Set(),
    tools: [tool("list_packs", "List the packs this Space has.", "read"), tool("get_pack", "Fetch one pack with its skills.", "read"), tool("install_pack", "Add a pack to an agent.", "change", "ask", { highest: "ask" })],
    skill_list: [{ uri: "skill://packs/pitch", name: "Pitch deck" }], knowledge: [], signed_in: new Set(), calls: [call(6, "p_jonas", "get_pack")],
  },
  {
    id: "cn_reports", name: "Old reports", url: "https://reports.example.com/mcp", sign_in: "signed", signed_server: "reports", paused: false,
    added_by: null, created_at: ago(24 * 90), key: false, shares: [share("space", SPACES[0])], kept: true, withdrawn: true, approved: new Set(),
    tools: [tool("get_report", "Fetch one saved report.", "read")], skill_list: [], knowledge: [], signed_in: new Set(), calls: [],
  },
)

const find = (id: unknown) => recs.find((r) => r.id === id)
/** The connections a person has signed in to, as the profile lists them. */
export const signedInTo = (person: string) => recs.filter((r) => r.sign_in === "person" && r.signed_in.has(person)).map((r) => ({ kind: "connection" as const, label: r.name, key: r.id }))
const inSpace = (pid: string, sid: string | undefined) => !!sid && (IN_SPACE[pid] ?? []).includes(sid)
const reaches = (r: Rec, pid: string) => !r.withdrawn && r.shares.some((s) => s.audience === "everyone" || s.person?.id === pid || inSpace(pid, s.space?.id))
const visible = (r: Rec) => { const m = me()!; return writer() || r.added_by?.id === m.id || reaches(r, m.id) }
const entitled = () => me()?.capabilities.includes("connections.use")
/** Whether the reader has yet to say yes: not for what they added, what is pre-approved, what they signed in to or said yes to. */
const needsYes = (r: Rec, pid: string) => reaches(r, pid) && !(r.preapproved || r.added_by?.id === pid || r.approved.has(pid) || (r.sign_in === "person" && r.signed_in.has(pid)))

function status(r: Rec): ConnectionStatus {
  if (r.withdrawn) return "withdrawn"
  if (r.paused) return "paused"
  return r.sign_in === "key" && !r.key ? "needs_key" : "ready"
}
const row = (r: Rec): ConnectionRow => {
  const m = me()!
  const mine = r.added_by?.id === m.id
  const asks = needsYes(r, m.id)
  return {
    id: r.id, name: r.name, host: r.signed_server ?? new URL(r.url).hostname, sign_in: r.sign_in, paused: r.paused, preapproved: !!r.preapproved, status: status(r),
    shares: writer() || mine ? r.shares : [], spaces_only: !!r.kept, everyone: r.shares.some((s) => s.audience === "everyone"),
    spaces: r.shares.flatMap((s) => (s.space && (writer() || inSpace(m.id, s.space.id)) ? [s.space] : [])), added_by: r.added_by, mine,
    needs_yes: asks, shared_by: asks ? r.added_by?.name ?? "" : "",
  }
}
function detail(r: Rec): Connection {
  const m = me()!
  const mine = r.added_by?.id === m.id
  const manage = !!writer() || mine
  const asks = needsYes(r, m.id)
  const hidden = asks && !manage
  return {
    ...row(r), url: !r.signed_server && manage ? r.url : null, created_at: r.created_at, has_key: r.key, signed_in: r.signed_in.has(m.id),
    tools: (manage ? r.tools : hidden ? [] : r.tools.filter((t) => levelOf(t) !== "none" && !t.instructions)).map(({ level, ...t }) => ({ ...t, level: level ?? levelOf({ ...t, level }), default: level === null })),
    skill_list: hidden ? [] : r.skill_list, knowledge: hidden ? [] : r.knowledge, outside: !!r.outside, only_in: rules(r) ? r.only_in ?? null : null,
    can: {
      edit: manage, remove: manage && (!r.signed_server || !!r.withdrawn), resume: rules(r) || (mine && !r.paused), admin: rules(r),
      stop: reaches(r, m.id) && !(asks || r.preapproved || r.sign_in === "person") && !mine, outside: rules(r) && !r.kept && !r.withdrawn,
    },
    note: connectionsMode() === "down" ? `${r.name} did not answer. Try again in a moment.` : null,
  }
}
const invalid = (detail: string) => HttpResponse.json({ detail }, { status: 422 })

/** What a freshly added connection lists, so the adder can test it before anyone else sees it. */
const NEW_TOOLS = [tool("list_items", "List what the server holds.", "read", null), tool("update_item", "Change one item.", "change", null)]

const agentShares: Record<string, Share[]> = { ag_mmm: [share("space", SPACES[0])], ag_default: [share("everyone")] }
const refusal = (id: string) => {
  const name = AGENTS.find((a) => a.id === id)?.name
  if (id === "ag_review") return `${name} belongs to one channel and cannot be shared.`
  if (id === "ag_sales") return `${name} is limited to certain roles and cannot be shared.`
  return null
}

function addShare(into: Share[], b: ShareBody): Share | Response {
  const who = b.audience === "person" ? PEOPLE.find((p) => p.id === b.person_id) : b.audience === "space" ? SPACES.find((s) => s.id === b.space_id) : null
  if (b.audience !== "everyone" && !who) return invalid("Choose who to share with.")
  const ref = who ? { id: who.id, name: who.name } : undefined
  const held = into.find((s) => s.audience === b.audience && (s.person ?? s.space)?.id === ref?.id)
  if (held) return held
  const s = share(b.audience, ref)
  into.push(s)
  return s
}

const BASE = "/api/integrations/connections"
/** Core's own words for a refusal (`connections.model`). */
const GONE = "This connection is gone. Ask an admin."
const NOT_YOURS = "Only the person who added it or an admin can do this. Ask them."
const ADMIN_ONLY = "Only an admin can do this. Ask an admin."
/** Whoever added it has an admin's power over it. */
const rules = (r: Rec) => !!writer() || r.added_by?.id === me()?.id
const CHANNELS: Ref[] = [{ id: "c_general", name: "general" }, { id: "c_sales", name: "sales" }, { id: "c_client", name: "client-a" }]
const gone = () => HttpResponse.json({ detail: GONE }, { status: 404 })
const off = () => connectionsMode() === "off" || !entitled()

const ANSWERS = [{ label: "For everyone here", choice: "everyone" }, { label: "Only for me", choice: "me" }, { label: "Cancel", choice: "cancel" }]
/** A request the chat asked for: `new` wants nothing, `key` a key; one answer settles it. */
const asked: Record<string, Asked> = {
  new: { headline: "Connect Linear?", facts: ["mcp.linear.app"], buttons: ANSWERS, needs: null, chat: null },
  key: { headline: "Connect Notion?", facts: ["mcp.notion.com"], buttons: ANSWERS, needs: "key", chat: null },
}

/** The private messages: who admins picked for each admin kind, and who turned a kind off. */
const KINDS = [
  { kind: "ownerless", label: "Tasks with no owner" }, { kind: "publish", label: "Publish requests" }, { kind: "routines", label: "Your routines, watches and workflows" },
] as const
const picked: Record<string, string[]> = { ownerless: ["p_maya"], publish: [] }
const turnedOff = new Set(["p_jonas:ownerless"])
const admins = () => PEOPLE.filter((p) => p.role === "owner" || p.role === "admin")
const messageSettings = (): MessageSettings => {
  const id = me()!.id
  return {
    available: true,
    mine: KINDS.map((k) => {
      const shown = !picked[k.kind] || picked[k.kind]!.includes(id)
      return { ...k, on: shown && !turnedOff.has(`${id}:${k.kind}`), shown }
    }),
    who: writer() ? KINDS.filter((k) => picked[k.kind]).map((k) => ({
      ...k, people: picked[k.kind]!.map((p) => ({ id: p, name: PEOPLE.find((x) => x.id === p)!.name, off: turnedOff.has(`${p}:${k.kind}`) })),
    })) : null,
  }
}

export const connectionsHandlers: HttpHandler[] = [
  http.get(`${BASE}/messages`, async () => {
    await wait()
    return off() ? forbidden() : HttpResponse.json(messageSettings())
  }),
  http.put(`${BASE}/messages/:kind`, async ({ params, request }) => {
    await wait(200)
    if (off()) return forbidden()
    const { on } = (await request.json()) as { on: boolean }
    const key = `${me()!.id}:${String(params.kind)}`
    if (on) turnedOff.delete(key)
    else turnedOff.add(key)
    if (on && writer() && picked[String(params.kind)] && !picked[String(params.kind)]!.includes(me()!.id)) picked[String(params.kind)]!.push(me()!.id)
    return HttpResponse.json(messageSettings())
  }),
  http.get(`${BASE}/messages/:kind/admins`, async ({ params, request }) => {
    await wait(120)
    if (off() || !writer()) return forbidden(ADMIN_ONLY)
    const needle = (new URL(request.url).searchParams.get("q") ?? "").toLowerCase()
    return HttpResponse.json(admins().filter((p) => !picked[String(params.kind)]?.includes(p.id) && p.name.toLowerCase().includes(needle)).map((p) => ({ id: p.id, name: p.name })))
  }),
  http.put(`${BASE}/messages/:kind/people/:id`, async ({ params }) => {
    await wait(200)
    if (off() || !writer()) return forbidden(ADMIN_ONLY)
    const list = picked[String(params.kind)]
    if (list && !list.includes(String(params.id))) list.push(String(params.id))
    return HttpResponse.json(messageSettings())
  }),
  http.delete(`${BASE}/messages/:kind/people/:id`, async ({ params }) => {
    await wait(200)
    if (off() || !writer()) return forbidden(ADMIN_ONLY)
    const list = picked[String(params.kind)]
    if (list) picked[String(params.kind)] = list.filter((p) => p !== params.id)
    return HttpResponse.json(messageSettings())
  }),
  http.get(`${BASE}/asked/:id`, async ({ params }) => {
    await wait()
    const a = asked[String(params.id)]
    return a ? HttpResponse.json(a) : HttpResponse.json({ detail: "This request is no longer valid." }, { status: 404 })
  }),
  http.post(`${BASE}/asked/:id`, async ({ params, request }) => {
    await wait(350)
    const a = asked[String(params.id)]
    if (!a?.buttons.length) return invalid("This request is no longer valid.")
    const { choice } = (await request.json()) as { choice: string | null }
    const name = a.headline.slice("Connect ".length, -1)
    const [headline, facts] = choice === "cancel" ? [`${name} is not connected.`, []] : [`${name} is connected.`, [choice === "me" ? "Connected for you." : "Connected. An admin has to share it, in the web app or by asking Daimon."]]
    asked[String(params.id)] = { ...a, headline, facts, buttons: [] }
    return HttpResponse.json({ link: null })
  }),
  http.get(BASE, async () => {
    await wait()
    if (off()) return forbidden()
    if (connectionsMode() === "error") return HttpResponse.json({ detail: "Connections can't be reached right now." }, { status: 500 })
    const list = connectionsMode() === "empty" ? [] : recs.filter(visible)
    const body: Connections = { connections: list.map(row), hub_address: "https://daimon.example.com/discord/mcp" }
    return HttpResponse.json(body)
  }),
  http.post(BASE, async ({ request }) => {
    await wait(350)
    if (off()) return forbidden()
    const b = (await request.json()) as NewConnection
    if (!b.name.trim()) return invalid("Give the connection a name.")
    const url = b.url.trim()
    if (!/^https:\/\/[^\s/]+/.test(url)) return invalid("Use the public https address of the server, such as https://example.com/mcp.")
    if (recs.some((r) => r.url === url)) return invalid("This server is already added. Ask an admin to share the existing connection.")
    const host = new URL(url).hostname
    // The server says how people sign in: a host that says so here.
    if (host.startsWith("down.")) return invalid("The server could not be reached. Check the address, or try again later.")
    const m = me()!
    const r: Rec = {
      id: `cn_${Date.now()}`, name: b.name.trim(), url, sign_in: host.includes("key") ? "key" : /auth|login/.test(host) ? "person" : "none", signed_server: null, paused: false,
      added_by: { id: m.id, name: m.name }, created_at: new Date().toISOString(), key: false, shares: [], tools: NEW_TOOLS.map((t) => ({ ...t })), skill_list: [], knowledge: [], signed_in: new Set(), calls: [], approved: new Set(),
    }
    recs.unshift(r)
    return HttpResponse.json(detail(r), { status: 201 })
  }),
  http.get(`${BASE}/calls`, async ({ request }) => {
    await wait()
    const q = new URL(request.url).searchParams
    const asked = recs.find((r) => r.id === q.get("connection"))
    if (asked ? !rules(asked) : !writer()) return forbidden()
    const rows = recs.filter((r) => !q.get("connection") || r.id === q.get("connection")).flatMap((r) => r.calls.map((c, i) => ({ ...c, id: `${r.id}_${i}`, connection: r.name })))
    const body: ConnectionCall[] = rows.filter((c) => !q.get("person") || c.person?.id === q.get("person")).sort((a, b) => b.at.localeCompare(a.at)).slice(0, 50)
    return HttpResponse.json(body)
  }),
  http.get(`${BASE}/audience`, async ({ request }) => {
    await wait(120)
    if (off()) return forbidden()
    const needle = (new URL(request.url).searchParams.get("q") ?? "").toLowerCase()
    const body: AudienceOptions = {
      people: PEOPLE.filter((p) => p.role !== "visitor" && p.name.toLowerCase().includes(needle)).map((p) => ({ id: p.id, name: p.name })),
      spaces: SPACES.filter((s) => s.name.toLowerCase().includes(needle)),
      everyone: true,
    }
    return HttpResponse.json(body)
  }),
  http.get(`${BASE}/:id`, async ({ params }) => {
    await wait()
    const r = find(params.id)
    if (off()) return forbidden()
    return r && visible(r) ? HttpResponse.json(detail(r)) : gone()
  }),
  http.delete(`${BASE}/:id`, async ({ params }) => {
    await wait(250)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    if (!detail(r).can.edit) return forbidden(NOT_YOURS)
    recs.splice(recs.indexOf(r), 1)
    return new HttpResponse(null, { status: 204 })
  }),
  http.put(`${BASE}/:id/key`, async ({ params, request }) => {
    await wait(300)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    if (!detail(r).can.edit) return forbidden(NOT_YOURS)
    const b = (await request.json()) as { key: string }
    if (!b.key.trim()) return invalid("Enter the key, then save again.")
    if (b.key.trim() === "wrong") return invalid(`${r.name} did not accept this key. Check it and try again.`)
    r.key = true
    return new HttpResponse(null, { status: 204 })
  }),
  http.post(`${BASE}/:id/pause`, async ({ params }) => {
    await wait(200)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    if (!detail(r).can.edit) return forbidden(NOT_YOURS)
    r.paused = true
    return HttpResponse.json(detail(r))
  }),
  http.post(`${BASE}/:id/resume`, async ({ params }) => {
    await wait(200)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    if (!detail(r).can.resume) return forbidden(NOT_YOURS)
    r.paused = false
    return HttpResponse.json(detail(r))
  }),
  http.post(`${BASE}/:id/shares`, async ({ params, request }) => {
    await wait(250)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    const b = (await request.json()) as ShareBody
    if (b.audience === "person" && b.person_id === r.added_by?.id) return invalid(`The person who added ${r.name} already reaches it.`)
    const s = addShare(r.shares, b)
    if (s instanceof Response) return s
    return HttpResponse.json(s, { status: 201 })
  }),
  http.delete(`${BASE}/:id/shares/:share`, async ({ params }) => {
    await wait(200)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    const i = r.shares.findIndex((s) => s.id === params.share)
    if (i < 0) return HttpResponse.json({ detail: "This share is gone. Nothing changed." }, { status: 404 })
    r.shares.splice(i, 1)
    return new HttpResponse(null, { status: 204 })
  }),
  http.post(`${BASE}/:id/sign-in`, async ({ params }) => {
    await wait(300)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    r.signed_in.add(me()!.id)
    return HttpResponse.json({ link: `https://auth.example.com/sign-in/${r.id}` })
  }),
  http.delete(`${BASE}/:id/sign-in`, async ({ params }) => {
    await wait(200)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    r.signed_in.delete(me()!.id)
    return new HttpResponse(null, { status: 204 })
  }),
  http.post(`${BASE}/:id/approval`, async ({ params }) => {
    await wait(250)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    r.approved.add(me()!.id)
    return HttpResponse.json(detail(r))
  }),
  http.delete(`${BASE}/:id/approval`, async ({ params }) => {
    await wait(250)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    r.approved.delete(me()!.id)
    return HttpResponse.json(detail(r))
  }),
  http.put(`${BASE}/:id/preapproved`, async ({ params, request }) => {
    await wait(250)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    if (!rules(r)) return forbidden(NOT_YOURS)
    r.preapproved = ((await request.json()) as { preapproved: boolean }).preapproved
    return HttpResponse.json(detail(r))
  }),
  http.put(`${BASE}/:id/tools`, async ({ params, request }) => {
    await wait(300)
    const r = find(params.id)
    if (off() || !r) return off() ? forbidden() : gone()
    if (!rules(r)) return forbidden(NOT_YOURS)
    const { levels } = (await request.json()) as { levels: Record<string, Level> }
    const found = Object.keys(levels).map((n) => r.tools.find((x) => x.name === n))
    if (found.some((t) => !t)) return invalid("This connection does not list that tool. Check its tools again.")
    const over = found.find((t) => t!.highest === "ask" && levels[t!.name] === "full")
    if (over) return invalid(`${over.name} always asks a person first. Choose ask first or no access.`)
    for (const t of found) t!.level = levels[t!.name]!
    return HttpResponse.json(detail(r))
  }),
  http.put(`${BASE}/:id/outside`, async ({ params, request }) => {
    await wait(300)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    if (!rules(r)) return forbidden(NOT_YOURS)
    const { outside } = (await request.json()) as { outside: boolean }
    if (r.kept) return invalid("This connection can only be shared with a Space.")
    r.outside = outside
    return HttpResponse.json(detail(r))
  }),
  http.get(`${BASE}/channels`, async () => { await wait(120); return off() ? forbidden() : HttpResponse.json(CHANNELS) }),
  http.put(`${BASE}/:id/channels`, async ({ params, request }) => {
    await wait(300)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    if (!rules(r)) return forbidden(NOT_YOURS)
    const { channels } = (await request.json()) as { channels: string[] | null }
    r.only_in = channels === null ? undefined : channels.map((id) => CHANNELS.find((c) => c.id === id)!)
    return HttpResponse.json(detail(r))
  }),
  // Agent shares: who else may use an agent.
  http.get("/api/agents/:id/shares", async ({ params }) => {
    await wait()
    const id = String(params.id)
    if (off()) return forbidden()
    const body: AgentShares = { shares: agentShares[id] ?? [], refusal: refusal(id) }
    return HttpResponse.json(body)
  }),
  http.post("/api/agents/:id/shares", async ({ params, request }) => {
    await wait(250)
    const id = String(params.id)
    if (off()) return forbidden()
    const no = refusal(id)
    if (no) return invalid(no)
    const b = (await request.json()) as ShareBody
    if (writer() && b.person_id === me()!.id) return invalid("You already see every agent from your coding tool.")
    const s = addShare((agentShares[id] ??= []), b)
    if (s instanceof Response) return s
    return HttpResponse.json(s, { status: 201 })
  }),
  http.delete("/api/agents/:id/shares/:share", async ({ params }) => {
    await wait(200)
    const id = String(params.id)
    if (off()) return forbidden()
    agentShares[id] = (agentShares[id] ?? []).filter((s) => s.id !== params.share)
    return new HttpResponse(null, { status: 204 })
  }),
]

/** The tools an agent's rules may name: those of the workspace's connections that work at all. */
export const ruleChoices = () => recs.filter((r) => !r.withdrawn).flatMap((r) => r.tools.filter((t) => !t.instructions && (["ask", "full"].includes(levelOf(t)))).map((t) => ({ tool: `${r.id}/${t.name}`, label: `${r.name} / ${t.name}` })))

export const integrationsHandlers: HttpHandler[] = [...tokenHandlers, ...connectionsHandlers]
