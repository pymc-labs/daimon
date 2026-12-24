// Integrations: chat installs, GitHub, tool servers and API tokens for Fernhill Labs.
import { http, HttpResponse, type HttpHandler } from "msw"

import type {
  AgentShares, ApiToken, Asked, Audience, AudienceOptions, Changes, Connection, ConnectionCall, ConnectionRequest, ConnectionRow, Connections, ConnectionSkill, ConnectionStatus, ConnectionTool,
  Decision, Github, Mcp, McpExpiry, Minted, NewConnection, Ref, Share, ShareBody, SignIn, SkillsMode, Tokens, Workspaces,
} from "@/modules/integrations/types"
import { forbidden, notFound, wait } from "./util"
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

const mcp: Mcp = {
  servers: [
    { id: "a1b2c3d4e5f6", name: "Linear", url: "https://mcp.linear.app/sse", signed_in: 5, agents: [
      { id: "ag_default", name: "Daimon", shared: false, signed_in: 4 }, { id: "ag_sales", name: "Sales Desk", shared: false, signed_in: 1 },
    ] },
    { id: "b2c3d4e5f6a1", name: "Notion", url: "https://mcp.notion.com/mcp", signed_in: 3, agents: [{ id: "ag_default", name: "Daimon", shared: false, signed_in: 3 }] },
    { id: "c3d4e5f6a1b2", name: "Warehouse", url: "https://warehouse.fernhill.example/mcp", signed_in: 0, agents: [
      { id: "ag_mmm", name: "MMM Analyst", shared: true, signed_in: 0 }, { id: "ag_pricing", name: "Pricing Analyst", shared: true, signed_in: 0 },
    ] },
  ],
}
const expiry: McpExpiry = { complete: true, servers: [{ id: "a1b2c3d4e5f6", expired: 2, people: ["Tomás Okafor", "Owen Brooks"] }] }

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
  http.get("/api/integrations/mcp", async () => { await wait(); return admin() ? HttpResponse.json(mcp) : forbidden() }),
  http.get("/api/integrations/mcp/expiry", async () => { await wait(1400); return admin() ? HttpResponse.json(expiry) : forbidden() }),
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

type Rec = {
  id: string; name: string; url: string; sign_in: SignIn; signed_server: string | null; changes: Changes; requested_changes: Changes | null; skills: SkillsMode
  paused: boolean; added_by: Ref; created_at: string; key: boolean; shares: Share[]; tools: ConnectionTool[]; skill_list: ConnectionSkill[]
  knowledge: { uri: string; name: string }[]; agents: string[]; signed_in: Set<string>; calls: Omit<ConnectionCall, "id">[]
}
type Req = { id: string; kind: ConnectionRequest["kind"]; connection: string | null; agent?: Ref; by: Ref | null; created_at: string; detail: string; share?: string }

const person = (id: string): Ref => ({ id, name: PEOPLE.find((p) => p.id === id)!.name })
const SPACES: Ref[] = [{ id: "sp_data", name: "Data science" }, { id: "sp_field", name: "Field sales" }]
/** The spaces each person is in. */
const IN_SPACE: Record<string, string[]> = { p_priya: ["sp_data"], p_jonas: ["sp_data", "sp_field"], p_maya: ["sp_data"] }
const tool = (name: string, description: string, suggested: "read" | "change", state: ConnectionTool["state"] = "approved", kind: "read" | "change" | null = suggested): ConnectionTool =>
  ({ name, description, suggested, kind: state === "waiting" ? null : kind, state, instructions: false })
const notes = (description: string, state: ConnectionTool["state"] = "approved"): ConnectionTool =>
  ({ ...tool("Server instructions", description, "read", state), instructions: true })
let seq = 0
const share = (audience: Audience, who?: Ref, state: Share["state"] = "approved"): Share => ({
  id: `sh_${++seq}`, audience, person: audience === "person" ? who! : null, space: audience === "space" ? who! : null, state,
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
    id: "cn_docs", name: "Docs search", url: "https://docs.example.com/mcp", sign_in: "none", signed_server: null, changes: "reads", requested_changes: null, skills: "review", paused: false,
    added_by: person("p_jonas"), created_at: ago(24 * 40), key: false, shares: [share("everyone")],
    tools: [tool("search_docs", "Search every page of the handbook and return the best matches.", "read"), tool("get_page", "Fetch one page by its path.", "read")],
    skill_list: [{ uri: "skill://docs/style-guide", name: "Style guide", state: "approved" }, { uri: "skill://docs/release-notes", name: "Release notes", state: "approved" }],
    knowledge: [{ uri: "docs://handbook", name: "Handbook" }, { uri: "docs://glossary", name: "Glossary" }], agents: ["ag_default"], signed_in: new Set(),
    calls: [call(0.4, "p_priya", "search_docs", "ran", null, "ag_default"), call(1, null, "get_page", "ran", null, "ag_mmm"), call(2, "p_jonas", "get_page"), call(5, "p_maya", "search_docs", "ran", null, "gone"), call(30, "p_priya", "search_docs")],
  },
  {
    id: "cn_warehouse", name: "Warehouse", url: "https://warehouse.example.com/mcp", sign_in: "signed", signed_server: "warehouse", changes: "ask", requested_changes: null, skills: "review", paused: false,
    added_by: person("p_maya"), created_at: ago(24 * 18), key: false, shares: [share("space", SPACES[0])],
    tools: [
      tool("list_tables", "List the tables the warehouse exposes.", "read"), tool("describe_table", "Columns, types and row counts for one table.", "read"),
      tool("run_query", "Run a read-only SQL query and return up to 1000 rows.", "read"), tool("refresh_view", "Rebuild a materialized view from its source tables.", "change"),
      tool("export_csv", "Write a query result to a CSV file and return its link.", "change", "waiting"), tool("drop_table", "Remove a table.", "change", "off"),
      notes("Start with list_tables, then describe_table before a query.\nQueries time out after 60 seconds; add a LIMIT to large tables.\nrefresh_view locks the view for a minute, so run it outside working hours.\nexport_csv links expire after a day."),
    ],
    skill_list: [{ uri: "skill://warehouse/dashboards", name: "Dashboards", state: "waiting" }, { uri: "skill://warehouse/sql-style", name: "SQL style", state: "approved" }],
    knowledge: [{ uri: "wh://schema", name: "Schema reference" }], agents: ["ag_mmm"], signed_in: new Set(),
    calls: [call(0.2, "p_priya", "run_query"), call(1, "p_priya", "refresh_view", "refused", "Changes ask first"), call(3, "p_jonas", "describe_table"), call(26, "p_priya", "drop_table", "refused", "Switched off")],
  },
  {
    id: "cn_tickets", name: "Ticket tracker", url: "https://tickets.example.com/mcp", sign_in: "person", signed_server: null, changes: "ask", requested_changes: "allowed", skills: "free", paused: false,
    added_by: person("p_priya"), created_at: ago(24 * 9), key: false, shares: [share("space", SPACES[0]), share("person", person("p_jonas"))],
    tools: [tool("find_tickets", "Search tickets by text, owner or status.", "read"), tool("open_ticket", "Open a new ticket.", "change"), tool("comment", "Add a comment to a ticket.", "change")],
    skill_list: [{ uri: "skill://tickets/triage", name: "Triage", state: "approved" }], knowledge: [], agents: [], signed_in: new Set(["p_priya"]),
    calls: [call(0.9, "p_priya", "find_tickets"), call(8, "p_jonas", "open_ticket")],
  },
  {
    id: "cn_pricing", name: "Pricing notes", url: "https://notes.example.com/mcp", sign_in: "key", signed_server: null, changes: "reads", requested_changes: null, skills: "review", paused: false,
    added_by: person("p_priya"), created_at: ago(30), key: true, shares: [share("everyone", undefined, "pending")],
    tools: [tool("get_note", "Read one note by title.", "read", "waiting"), tool("search_notes", "Search all notes.", "read", "waiting"), tool("add_note", "Save a new note.", "change", "waiting"), notes("Search before you add a note, so the same note is not saved twice.", "waiting")],
    skill_list: [], knowledge: [{ uri: "notes://index", name: "Index" }], agents: [], signed_in: new Set(), calls: [call(0.5, "p_priya", "search_notes")],
  },
  {
    id: "cn_calendar", name: "Team calendar", url: "https://calendar.example.com/mcp", sign_in: "person", signed_server: null, changes: "reads", requested_changes: null, skills: "review", paused: true,
    added_by: person("p_jonas"), created_at: ago(24 * 60), key: false, shares: [share("everyone")],
    tools: [tool("list_events", "Events between two dates.", "read"), tool("find_free_time", "Slots when several people are free.", "read")],
    skill_list: [], knowledge: [], agents: [], signed_in: new Set(), calls: [call(72, "p_priya", "list_events")],
  },
]
const reqs: Req[] = [
  { id: "rq_1", kind: "share", connection: "cn_pricing", by: person("p_priya"), created_at: ago(4), detail: "Everyone\nTools it approves: add_note (change), get_note (read), search_notes (read), Server instructions", share: recs[3]!.shares[0]!.id },
  { id: "rq_2", kind: "changes", connection: "cn_tickets", by: person("p_priya"), created_at: ago(20), detail: "Changes allowed" },
  { id: "rq_3", kind: "tools", connection: "cn_warehouse", by: null, created_at: ago(30), detail: "export_csv (change)" },
  { id: "rq_4", kind: "skills", connection: "cn_warehouse", by: null, created_at: ago(31), detail: "Dashboards" },
]

const RANK: Record<Changes, number> = { reads: 0, ask: 1, allowed: 2 }
const AUDIENCE_NAME = (s: Share) => (s.audience === "everyone" ? "Everyone" : (s.person ?? s.space)!.name)
const find = (id: unknown) => recs.find((r) => r.id === id)
const approved = (r: Rec) => r.shares.some((s) => s.state === "approved")
const inSpace = (pid: string, sid: string | undefined) => !!sid && (IN_SPACE[pid] ?? []).includes(sid)
const reaches = (r: Rec, pid: string) => !r.paused && r.shares.some((s) => s.state === "approved" && (s.audience === "everyone" || s.person?.id === pid || inSpace(pid, s.space?.id)))
const visible = (r: Rec) => { const m = me()!; return writer() || r.added_by.id === m.id || reaches(r, m.id) }
const entitled = () => me()?.capabilities.includes("connections.use")
const openRequest = (r: Rec, kind: Req["kind"], detail: string, by: Ref | null, shareId?: string) =>
  reqs.unshift({ id: `rq_${++seq}`, kind, connection: r.id, by, created_at: new Date().toISOString(), detail, share: shareId })
const dropRequests = (r: Rec, kind: Req["kind"]) => { for (let i = reqs.length - 1; i >= 0; i--) if (reqs[i]!.connection === r.id && reqs[i]!.kind === kind) reqs.splice(i, 1) }

/** The first approved share settles the review: waiting tools take their suggested kind and the skills are in. */
function firstShare(r: Rec, skills?: SkillsMode) {
  if (skills) r.skills = skills
  for (const t of r.tools) if (t.state === "waiting") Object.assign(t, { state: "approved", kind: t.suggested })
  for (const k of r.skill_list) k.state = "approved"
  dropRequests(r, "tools"); dropRequests(r, "skills")
}
function approveShare(r: Rec, s: Share, skills?: SkillsMode) {
  const first = !approved(r)
  s.state = "approved"
  if (first) firstShare(r, skills)
}

function status(r: Rec): ConnectionStatus {
  if (r.paused) return "paused"
  if (approved(r) && (r.tools.some((t) => t.state === "waiting") || r.skill_list.some((k) => k.state === "waiting"))) return "review"
  return r.shares.some((s) => s.state === "pending") ? "waiting" : "ready"
}
const row = (r: Rec): ConnectionRow => {
  const mine = r.added_by.id === me()!.id
  return {
    id: r.id, name: r.name, host: r.signed_server ?? new URL(r.url).hostname, sign_in: r.sign_in, changes: r.changes, paused: r.paused, status: writer() || mine ? status(r) : r.paused ? "paused" : "ready",
    shares: writer() || mine ? r.shares : [], added_by: r.added_by, mine,
  }
}
function detail(r: Rec): Connection {
  const m = me()!
  const mine = r.added_by.id === m.id
  const all = writer() || (mine && !approved(r))
  return {
    ...row(r), url: !r.signed_server && (writer() || mine) ? r.url : null, signed_server: r.signed_server, skills: r.skills, created_at: r.created_at, requested_changes: r.requested_changes, has_key: r.key, signed_in: r.signed_in.has(m.id),
    tools: all ? r.tools : r.tools.filter((t) => t.state === "approved"), skill_list: all ? r.skill_list : r.skill_list.filter((k) => k.state === "approved"),
    knowledge: r.knowledge, agents: r.agents.map((id) => { const a = AGENTS.find((x) => x.id === id)!; return { id, name: a.name, avatar: a.avatar ?? null } }),
    can: { edit: !!writer() || mine, resume: !!writer() || (mine && !approved(r)), review: !!writer() },
    note: connectionsMode() === "down" ? `${r.name} did not answer. Try again in a moment.` : null,
  }
}
const invalid = (detail: string) => HttpResponse.json({ detail }, { status: 422 })
const SIGNED = ["warehouse", "finance"]

/** What a freshly added connection lists, so the adder can test it before anyone else sees it. */
const NEW_TOOLS = [tool("list_items", "List what the server holds.", "read", "waiting"), tool("update_item", "Change one item.", "change", "waiting")]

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
  const s = share(b.audience, ref, writer() ? "approved" : "pending")
  into.push(s)
  return s
}

const BASE = "/api/integrations/connections"
/** Core's own words for a refusal (`connections.model`, `connections.agents`). */
const GONE = "This connection is gone. Ask an admin."
const NOT_YOURS = "Only the person who added this connection, or an admin, can do this. Ask an admin."
const ADMIN_ONLY = "Only an admin can do this. Ask an admin."
const gone = () => HttpResponse.json({ detail: GONE }, { status: 404 })
const off = () => connectionsMode() === "off" || !entitled()

/** A request the chat asked for: `new` wants nothing, `key` a key; one press settles it. */
const asked: Record<string, Asked> = {
  new: { headline: "Connect Linear to Daimon", facts: ["Address: mcp.linear.app", "You can use it at once.", "An admin is asked to allow it for others."], button: "Connect", needs: null, chat: null },
  key: { headline: "Connect Notion to Daimon", facts: ["Address: mcp.notion.com", "You can use it at once."], button: "Connect", needs: "key", chat: null },
}

export const connectionsHandlers: HttpHandler[] = [
  http.get(`${BASE}/asked/:id`, async ({ params }) => {
    await wait()
    const a = asked[String(params.id)]
    return a ? HttpResponse.json(a) : HttpResponse.json({ detail: "This request is no longer valid." }, { status: 404 })
  }),
  http.post(`${BASE}/asked/:id`, async ({ params }) => {
    await wait(350)
    const a = asked[String(params.id)]
    if (!a?.button) return invalid("This request is no longer valid.")
    asked[String(params.id)] = { ...a, headline: `${a.headline.split(" ")[1]} is connected to Daimon.`, facts: [], button: null }
    return HttpResponse.json({ link: null })
  }),
  http.get(BASE, async () => {
    await wait()
    if (off()) return forbidden()
    if (connectionsMode() === "error") return HttpResponse.json({ detail: "Connections can't be reached right now." }, { status: 500 })
    const list = connectionsMode() === "empty" ? [] : recs.filter(visible)
    const body: Connections = { connections: list.map(row), pending: writer() ? reqs.length : 0, signed_servers: writer() ? SIGNED : [], hub_address: "https://daimon.example.com/discord/mcp" }
    return HttpResponse.json(body)
  }),
  http.post(BASE, async ({ request }) => {
    await wait(350)
    if (off()) return forbidden()
    const b = (await request.json()) as NewConnection
    if (b.sign_in === "signed" && !writer()) return forbidden("Only an admin can add this kind of connection. Ask an admin.")
    if (!b.name.trim()) return invalid("Give the connection a name.")
    const signed = b.sign_in === "signed"
    if (signed && !b.signed_server) return invalid("This server is not set up for connections. Ask whoever runs Daimon.")
    const url = signed ? `https://${b.signed_server}.example.com/mcp` : (b.url ?? "")
    if (!signed && !/^https:\/\/[^\s/]+/.test(url)) return invalid("Use the public https address of the server, such as https://example.com/mcp.")
    if (!signed && recs.some((r) => r.url === url)) return invalid("This server is already added. Ask an admin to share the existing connection.")
    const m = me()!
    const r: Rec = {
      id: `cn_${Date.now()}`, name: b.name.trim(), url, sign_in: b.sign_in, signed_server: b.signed_server ?? null, changes: "reads", requested_changes: null, skills: "review", paused: false,
      added_by: { id: m.id, name: m.name }, created_at: new Date().toISOString(), key: false, shares: [], tools: NEW_TOOLS.map((t) => ({ ...t })), skill_list: [], knowledge: [], agents: [], signed_in: new Set(), calls: [],
    }
    recs.unshift(r)
    return HttpResponse.json(detail(r), { status: 201 })
  }),
  http.get(`${BASE}/requests`, async () => {
    await wait()
    if (!writer()) return forbidden()
    const body: ConnectionRequest[] = reqs.map((q) => {
      const r = find(q.connection)
      return { id: q.id, kind: q.kind, connection: r ? { id: r.id, name: r.name, host: r.signed_server ?? new URL(r.url).hostname } : null, agent: q.agent ?? null, requested_by: q.by, created_at: q.created_at, detail: q.detail, first_share: !!r && q.kind === "share" && !approved(r) }
    })
    return HttpResponse.json(body)
  }),
  http.post(`${BASE}/requests/:id/decision`, async ({ params, request }) => {
    await wait(250)
    if (!writer()) return forbidden()
    const i = reqs.findIndex((q) => q.id === params.id)
    if (i < 0) return invalid("This request is gone. Nothing changed.")
    const q = reqs[i]!, r = find(q.connection)
    const d = (await request.json()) as Decision
    reqs.splice(i, 1)
    if (!r) {
      const held = agentShares[q.agent!.id] ?? []
      const s = held.find((x) => x.id === q.share)
      if (s && d.approve) s.state = "approved"
      else if (s) held.splice(held.indexOf(s), 1)
    } else if (q.kind === "share") {
      const s = r.shares.find((x) => x.id === q.share)
      if (s && d.approve) approveShare(r, s, d.skills)
      else if (s) r.shares.splice(r.shares.indexOf(s), 1)
    } else if (q.kind === "changes") {
      if (d.approve && r.requested_changes) r.changes = r.requested_changes
      r.requested_changes = null
    } else if (q.kind === "tools") {
      for (const t of r.tools) if (t.state === "waiting") Object.assign(t, d.approve ? { state: "approved", kind: t.suggested } : { state: "off" })
    } else {
      for (const k of r.skill_list) if (k.state === "waiting") k.state = "approved"
    }
    return new HttpResponse(null, { status: 204 })
  }),
  http.get(`${BASE}/calls`, async ({ request }) => {
    await wait()
    if (!writer()) return forbidden()
    const q = new URL(request.url).searchParams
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
    }
    return HttpResponse.json(body)
  }),
  http.get(`${BASE}/:id`, async ({ params }) => {
    await wait()
    const r = find(params.id)
    if (off()) return forbidden()
    return r && visible(r) ? HttpResponse.json(detail(r)) : gone()
  }),
  http.patch(`${BASE}/:id`, async ({ params, request }) => {
    await wait(250)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    if (!detail(r).can.edit) return forbidden(NOT_YOURS)
    const b = (await request.json()) as { changes?: Changes; skills?: SkillsMode }
    if (b.skills) {
      if (!writer()) return forbidden(ADMIN_ONLY)
      r.skills = b.skills
    }
    if (b.changes) {
      if (RANK[b.changes] > RANK[r.changes] && !writer()) {
        r.requested_changes = b.changes
        dropRequests(r, "changes")
        openRequest(r, "changes", { ask: "Changes ask first", allowed: "Changes allowed", reads: "Reads only" }[b.changes], person(me()!.id))
      } else {
        r.changes = b.changes
        r.requested_changes = null
        dropRequests(r, "changes")
      }
    }
    return HttpResponse.json(detail(r))
  }),
  http.delete(`${BASE}/:id`, async ({ params }) => {
    await wait(250)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    if (!detail(r).can.edit) return forbidden(NOT_YOURS)
    recs.splice(recs.indexOf(r), 1)
    for (let i = reqs.length - 1; i >= 0; i--) if (reqs[i]!.connection === r.id) reqs.splice(i, 1)
    return new HttpResponse(null, { status: 204 })
  }),
  http.put(`${BASE}/:id/key`, async ({ params, request }) => {
    await wait(300)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    if (!detail(r).can.edit) return forbidden(NOT_YOURS)
    const b = (await request.json()) as { key: string }
    if (!b.key.trim()) return invalid("Enter the key, then save again.")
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
    if (b.audience === "person" && b.person_id === r.added_by.id) return invalid(`The person who added ${r.name} already reaches it.`)
    const s = addShare(r.shares, b)
    if (s instanceof Response) return s
    if (s.state === "approved") { if (r.shares.filter((x) => x.state === "approved").length === 1) firstShare(r) }
    else openRequest(r, "share", AUDIENCE_NAME(s), person(me()!.id), s.id)
    return HttpResponse.json(s, { status: 201 })
  }),
  http.delete(`${BASE}/:id/shares/:share`, async ({ params }) => {
    await wait(200)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    const i = r.shares.findIndex((s) => s.id === params.share)
    if (i < 0) return HttpResponse.json({ detail: "This share is gone. Nothing changed." }, { status: 404 })
    r.shares.splice(i, 1)
    for (let j = reqs.length - 1; j >= 0; j--) if (reqs[j]!.share === params.share) reqs.splice(j, 1)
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
  http.put(`${BASE}/:id/tools/:name`, async ({ params, request }) => {
    await wait(200)
    const r = find(params.id)
    if (off() || !r) return off() ? forbidden() : gone()
    if (!writer()) return forbidden()
    const t = r.tools.find((x) => x.name === params.name)
    if (!t) return invalid("This connection does not list that tool. Check its tools again.")
    const b = (await request.json()) as { kind?: "read" | "change"; state: "approved" | "off" }
    Object.assign(t, { state: b.state, kind: b.kind ?? t.kind ?? t.suggested })
    if (!r.tools.some((x) => x.state === "waiting")) dropRequests(r, "tools")
    return HttpResponse.json(t)
  }),
  http.put(`${BASE}/:id/skills/:uri`, async ({ params }) => {
    await wait(200)
    const r = find(params.id)
    if (off() || !r) return off() ? forbidden() : gone()
    if (!writer()) return forbidden()
    const k = r.skill_list.find((x) => x.uri === decodeURIComponent(String(params.uri)))
    if (!k) return invalid("This connection does not list that skill.")
    k.state = "approved"
    if (!r.skill_list.some((x) => x.state === "waiting")) dropRequests(r, "skills")
    return HttpResponse.json(k)
  }),
  http.post(`${BASE}/:id/agents`, async ({ params, request }) => {
    await wait(250)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    const b = (await request.json()) as { agent_id: string }
    const a = AGENTS.find((x) => x.id === b.agent_id)
    if (!a) return notFound()
    if ((agentShares[a.id] ?? []).some((s) => s.state === "approved") && !writer()) return forbidden(NOT_YOURS)
    if (!r.agents.includes(a.id)) r.agents.push(a.id)
    return HttpResponse.json({ id: a.id, name: a.name, avatar: a.avatar ?? null }, { status: 201 })
  }),
  http.delete(`${BASE}/:id/agents/:agent`, async ({ params }) => {
    await wait(200)
    const r = find(params.id)
    if (off() || !r || !visible(r)) return off() ? forbidden() : gone()
    r.agents = r.agents.filter((a) => a !== params.agent)
    return new HttpResponse(null, { status: 204 })
  }),
  // Agent shares: who else may use an agent, approved by an admin like a connection's.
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
    if (s.state === "pending") reqs.unshift({ id: `rq_${++seq}`, kind: "share", connection: null, agent: { id, name: AGENTS.find((a) => a.id === id)!.name }, by: person(me()!.id), created_at: new Date().toISOString(), detail: AUDIENCE_NAME(s), share: s.id })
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

export const integrationsHandlers: HttpHandler[] = [...tokenHandlers, ...connectionsHandlers]
