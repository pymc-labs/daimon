// Admin: people, invites, agent web access, audit log and workspace settings.
import { http, HttpResponse, type HttpHandler } from "msw"

import type { AdminPerson, AgentAccess, AgentMonitoring, AuditEntry, AuditKind, AuditTarget, DmExplain, DmGrant, DmGrantChange, DmPerson, DmRule, DmRuleAdd, DmRuleChange, DmSettings, Feedback, Invite, SettingsPatch, WorkspaceSettings } from "@/modules/admin/types"
import { forbidden, notFound, paged, wait } from "./util"
import { agent, AGENTS, DOMAIN, me, visitorFiles } from "./world"
import { face } from "./face"
import { monitoringOn } from "./features"
import { conversationsOf, transcriptOf } from "./monitoring"

const ago = (h: number) => new Date(Date.now() - h * 3_600_000).toISOString()
const inDays = (d: number) => new Date(Date.now() + d * 86_400_000).toISOString()
const P = (id: string, name: string, role: AdminPerson["role"], groups: string[], seen: number | null, credit: [number, number] | null): AdminPerson => ({
  id, name, role, groups, status: "active", last_seen: seen == null ? null : ago(seen),
  email: role === "visitor" ? "jordan@brightwave.example" : `${name.toLowerCase().replace(/ /g, ".").normalize("NFD").replace(/[̀-ͯ]/g, "")}@${DOMAIN}`,
  identities: role === "visitor" ? [{ provider: "invite", provider_label: "Invite link", icon: "link", label: "jordan@brightwave.example" }] : [{ provider: "discord", provider_label: "Discord", label: name.split(" ")[0]!.toLowerCase() }],
  credit: credit && { left_usd: credit[0], total_usd: credit[1] },
  ...(role === "visitor" && { invite_id: "inv_demo", allow_files: false }),
})

const people: AdminPerson[] = [
  P("p_maya", "Maya Lindqvist", "owner", ["Leadership", "Platform"], 0.2, [63.2, 100]),
  P("p_jonas", "Jonas Weber", "admin", ["Platform"], 6, [81.75, 100]),
  P("p_viktor", "Viktor Petrov", "admin", ["Leadership", "Sales"], 7, [92.1, 100]),
  P("p_priya", "Priya Raman", "member", ["CLV"], 12, [12.4, 40]),
  P("p_aiko", "Aiko Tanaka", "member", ["Support", "MMM"], 3, [25.1, 40]),
  P("p_tomas", "Tomás Okafor", "member", ["MMM"], 1, [15.85, 40]),
  P("p_rafael", "Rafael Costa", "member", ["MMM"], 20, [30.6, 40]),
  P("p_owen", "Owen Brooks", "member", ["Pricing"], 0.9, [35.15, 40]),
  P("p_ines", "Inês Duarte", "member", ["CLV", "Pricing"], 1, [40, 40]),
  P("p_lena", "Lena Fischer", "member", ["Marketing"], 9, [38.2, 40]),
  P("p_jordan", "Jordan Ellis", "visitor", [], 1, [3.85, 5]),
]
people[9]!.status = "suspended"

const invites: Invite[] = [
  { id: "inv_demo", email: "jordan@brightwave.example", role: "visitor", agents: [agent("ag_pricing")], credit_usd: 5, allow_files: false, expires_at: inDays(14), status: "accepted", by: "Maya Lindqvist" },
  { id: "inv_2", email: "sam.ortiz@larkspur.example", role: "visitor", agents: [agent("ag_mmm")], credit_usd: 10, allow_files: false, expires_at: inDays(6), status: "pending", by: "Jonas Weber" },
  { id: "inv_3", email: "marco.bianchi@fernhill.example", role: "member", agents: [], credit_usd: 40, allow_files: false, expires_at: inDays(2), status: "pending", by: "Maya Lindqvist" },
  { id: "inv_4", email: "dana.ko@tidewater.example", role: "visitor", agents: [agent("ag_pricing"), agent("ag_sales")], credit_usd: 5, allow_files: false, expires_at: inDays(-3), status: "expired", by: "Viktor Petrov" },
]

// Direct messages: chat people and server roles by platform id, as the server stores them.
const chatId = (n: number) => `11000000000000001${String(n).padStart(2, "0")}`
const CHAT_PEOPLE: DmPerson[] = people.filter((p) => p.role !== "visitor").map((p, i) => ({ id: chatId(i), name: p.name }))
const ROLES = [{ id: "1300000000000000201", name: "Staff" }, { id: "1300000000000000202", name: "MMM team" }, { id: "1300000000000000203", name: "Clients" }]
const grant = (on: boolean, who: DmGrant["who"] = "members", users: DmPerson[] = [], groups: string[] = []): DmGrant => ({ on, who, users, groups })
const DM: Record<string, DmGrant> = {
  ag_default: grant(true),
  ag_mmm: grant(true, "listed", [CHAT_PEOPLE[3]!, CHAT_PEOPLE[5]!], [ROLES[1]!.id]),
  ag_pricing: grant(true, "excluded", [], [ROLES[2]!.id]),
  ag_review: grant(false),
  ag_sales: grant(true),
}
const dmSettings: DmSettings = {
  platform: "discord",
  default_agent: "Daimon",
  agents: AGENTS.map((a) => ({ id: a.id, name: a.name })),
  rules: [
    { position: 0, subject: "group", subject_id: ROLES[2]!.id, name: null, agent: "Sales Desk", locked: true },
    { position: 1, subject: "group", subject_id: ROLES[1]!.id, name: null, agent: "MMM Analyst", locked: false },
    { position: 2, subject: "user", subject_id: CHAT_PEOPLE[1]!.id, name: CHAT_PEOPLE[1]!.name, agent: null, locked: false },
  ],
}
const renumber = (rules: DmRule[]) => rules.forEach((r, i) => { r.position = i })
const subjectText = (r: Pick<DmRule, "subject" | "subject_id">) => r.subject === "everyone" ? "Everyone" : r.subject === "group" ? `Group ${r.subject_id}` : "A person"

const access: AgentAccess[] = [
  ...AGENTS.map((a): AgentAccess => ({ dm: DM[a.id] ?? null,
    agent: a, web: a.id !== "ag_review", fixed_to: null, fixed_name: null,
    who: a.id === "ag_pricing" ? "groups" : a.id === "ag_sales" ? "groups" : "everyone",
    groups: a.id === "ag_pricing" ? ["Pricing", "CLV"] : a.id === "ag_sales" ? ["Sales", "Leadership"] : [],
  })),
  { agent: { id: "ag_northwind", name: "Northwind Support", avatar: face(39), model: "Opus 5.5", description: "Northwind customer support" },
    web: false, who: "everyone", groups: [], fixed_to: "1100000000000000001", fixed_name: "northwind-support", dm: null },
]

type Raw = Omit<AuditEntry, "target" | "actor_id"> & { target: string }
/** The server resolves ids; here the people and invites above stand in for its tables. */
const entry = (r: Raw): AuditEntry => {
  const person = people.find((p) => p.name === r.target), invite = invites.find((i) => i.email === r.target)
  const target: AuditTarget = person ? { kind: "person", id: person.id, name: person.name }
    : invite ? { kind: "invite", id: invite.id, name: invite.email } : { kind: "other", id: null, name: r.target }
  return { ...r, actor_id: people.find((p) => p.name === r.who)?.id ?? null, target }
}

const audit: AuditEntry[] = ([
  { id: "s1", source: "security", at: ago(1), who: "Maya Lindqvist", action: "Panel: agent backend", target: "", detail: "Allowed",
    facts: [["Where", "Panel"], ["Tool", "Panel: agent backend"], ["Operation", "Agent backend"], ["Outcome", "Allowed"], ["Reason", "completed"], ["Platform", "discord"]],
    channel: { id: "1200000000000000009", name: "analytics" }, reference: "Message 1300000000000000004\nTurn 7f3a9c" },
  { id: "s2", source: "security", at: ago(7), who: "MMM Analyst", action: "Channel backend: clear pin", target: "", detail: "Refused",
    facts: [["Where", "Chat tool"], ["Tool", "Channel backend"], ["Operation", "Clear pin"], ["Outcome", "Refused"], ["Reason", "needs_admin"], ["Platform", "discord"], ["Agent", "MMM Analyst"]],
    channel: { id: "1200000000000000010", name: null } },
  { id: "a1", source: "web", at: ago(0.4), who: "Maya Lindqvist", action: "Changed agent", target: "MMM Analyst", detail: "Instructions, version 14" },
  { id: "a2", source: "web", at: ago(2), who: "Jonas Weber", action: "Created invite", target: "sam.ortiz@larkspur.example", detail: "Visitor, MMM Analyst, $10.00" },
  { id: "a3", source: "web", at: ago(5), who: "Maya Lindqvist", action: "Added allowance", target: "MMM group", detail: "$60.00 a month, MMM Analyst" },
  { id: "a4", source: "web", at: ago(9), who: "Jordan Ellis", action: "Accepted invite", target: "Pricing Analyst" },
  { id: "a5", source: "web", at: ago(26), who: "Viktor Petrov", action: "Suspended", target: "Lena Fischer" },
  { id: "a6", source: "web", at: ago(30), who: "Maya Lindqvist", action: "Topped up", target: "Balance", detail: "$500.00" },
  { id: "a7", source: "web", at: ago(51), who: "Jonas Weber", action: "Turned off web chat", target: "Code Reviewer" },
  { id: "a8", source: "web", at: ago(74), who: "Maya Lindqvist", action: "Changed role", target: "Jonas Weber", detail: "Member to Admin" },
  { id: "a9", source: "web", at: ago(98), who: "Jonas Weber", action: "Changed setting", target: "Web chat agent", detail: "Daimon" },
] satisfies Raw[]).map(entry)

const GATEWAY = [
  { id: "openrouter/mistralai/mistral-5-flash", label: "Mistral 5 Flash", group: "openrouter" },
  { id: "openrouter/openai/gpt-6.3-astra", label: "GPT-6.3 Astra", group: "openrouter" },
  { id: "local/qwen-coder", label: "Qwen Coder", group: "local" },
]

const settings: Required<WorkspaceSettings> = {
  revision: { rev: 0, digest: "none" },
  default_agent: "ag_default",
  access: { people: null, others: 0 },
  selfhosted_models: { models: GATEWAY, allowed: null },
}

const admin = () => me()?.capabilities.includes("people.manage")
const log = (action: string, target: string, detail?: string) =>
  audit.unshift(entry({ id: `a${Date.now()}`, source: "web", at: new Date().toISOString(), who: me()!.name, action, target, detail }))

/** The admins' picks for direct messages (a name) and web chat (an id), as they stand. */
export const chosen = { dm: () => dmSettings.default_agent, web: () => settings.default_agent }
/** Whether the signed-in member may use an agent on the web; one with no row is on for everyone. */
export function onWebForMe(agentId: string): boolean {
  const a = access.find((x) => x.agent.id === agentId)
  const mine = people.find((p) => p.id === me()?.id)?.groups ?? []
  return !a || (a.web && (a.who === "everyone" || (a.who === "groups" && a.groups.some((g) => mine.includes(g)))))
}

export const adminHandlers: HttpHandler[] = [
  http.get("/api/admin/*", async () => { await wait(); if (!admin()) return forbidden() }),
  // The list leaves credit out; the person has it.
  http.get("/api/admin/people", ({ request }) => {
    const q = (new URL(request.url).searchParams.get("q") ?? "").trim().toLowerCase()
    const found = people.filter((p) => !q || p.name.toLowerCase().includes(q) || p.email.toLowerCase().includes(q))
    return paged(request, found.map((p) => ({ ...p, credit: null })), 200)
  }),
  // Everyone first, then each group the people carry. Visitors are in no group.
  http.get("/api/admin/groups", () => {
    const counts = new Map<string, number>()
    for (const p of people) for (const g of p.groups) counts.set(g, (counts.get(g) ?? 0) + 1)
    const members = people.filter((p) => p.role !== "visitor").length
    return HttpResponse.json([{ id: "everyone", name: "Everyone", members }, ...[...counts].sort(([a], [b]) => a.localeCompare(b)).map(([name, n]) => ({ id: name, name, members: n }))])
  }),
  http.get("/api/admin/people/:id", ({ params }) => {
    const p = people.find((x) => x.id === params.id)
    return p ? HttpResponse.json(p) : notFound()
  }),
  http.patch("/api/admin/people/:id", async ({ params, request }) => {
    const p = people.find((x) => x.id === params.id)
    if (!p) return notFound()
    const body = (await request.json()) as Partial<AdminPerson>
    if (body.role && body.role !== p.role) log("Changed role", p.name, `${p.role} to ${body.role}`)
    if (body.status && body.status !== p.status) log(body.status === "suspended" ? "Suspended" : "Restored", p.name)
    Object.assign(p, body)
    return HttpResponse.json(p)
  }),
  http.get("/api/admin/invites", ({ request }) => paged(request, invites)),
  http.post("/api/admin/invites", async ({ request }) => {
    await wait(400)
    const b = (await request.json()) as { email: string; role: Invite["role"]; agents: string[]; credit_usd: number; days: number; allow_files?: boolean }
    const inv: Invite = {
      id: `inv_${Date.now().toString(36)}`, email: b.email, role: b.role, agents: b.agents.map(agent), credit_usd: b.credit_usd, allow_files: b.role === "visitor" && !!b.allow_files,
      expires_at: inDays(b.days), status: "pending", by: me()!.name,
    }
    inv.link = `${location.origin}/invite/inv_demo`
    invites.unshift(inv)
    log("Created invite", b.email)
    return HttpResponse.json(inv)
  }),
  http.patch("/api/admin/invites/:id", async ({ params, request }) => {
    const i = invites.find((x) => x.id === params.id)
    if (!i || i.role !== "visitor") return notFound()
    const { allow_files: on } = (await request.json()) as { allow_files: boolean }
    if (on !== i.allow_files) log(on ? "Turned files on" : "Turned files off", i.email)
    i.allow_files = on
    const holder = people.find((p) => p.invite_id === i.id)
    if (holder) { holder.allow_files = on; visitorFiles[holder.id] = on }
    return HttpResponse.json(i)
  }),
  http.delete("/api/admin/invites/:id", ({ params }) => {
    const i = invites.findIndex((x) => x.id === params.id)
    if (i >= 0) { log("Revoked invite", invites[i]!.email); invites.splice(i, 1) }
    return HttpResponse.json({ ok: true })
  }),
  http.get("/api/admin/agent-access", () => HttpResponse.json(access)),
  http.patch("/api/admin/agent-access/:id", async ({ params, request }) => {
    const a = access.find((x) => x.agent.id === params.id)
    if (!a || a.fixed_to) return forbidden()
    const { dm, ...b } = (await request.json()) as Partial<Omit<AgentAccess, "dm">> & { dm?: DmGrantChange }
    if (b.web !== undefined && b.web !== a.web) log(b.web ? "Turned on web chat" : "Turned off web chat", a.agent.name)
    Object.assign(a, b)
    if (dm && a.dm) {
      const listed = dm.who !== "members"
      a.dm = { ...a.dm, who: dm.who, users: listed ? dm.user_ids.map((id) => CHAT_PEOPLE.find((p) => p.id === id) ?? { id, name: null }) : [], groups: listed ? dm.group_ids : [] }
      log("Changed DM access", a.agent.name, dm.who === "members" ? "Everyone" : `${dm.who === "listed" ? "Listed" : "Everyone except listed"}: ${a.dm.users.length} people, ${a.dm.groups.length} groups`)
    }
    return HttpResponse.json(a)
  }),
  http.post("/api/admin/people/:id/link", async ({ params }) => {
    await wait(300)
    const p = people.find((x) => x.id === params.id)
    if (!p || p.role !== "visitor") return notFound()
    log("Created sign-in link", p.name)
    return HttpResponse.json({ link: `${location.origin}/invite/inv_${Math.random().toString(36).slice(2, 10)}` })
  }),
  http.get("/api/admin/audit", ({ request }) => {
    const q = new URL(request.url).searchParams
    const { source, actor, kind, from, to } = Object.fromEntries(q)
    const day = (iso: string) => iso.slice(0, 10)
    const who = actor && people.find((p) => p.id === actor)?.name
    return paged(request, audit.filter((e) =>
      (!source || e.source === source) && (!actor || e.who === who) && (!kind || e.action === kind)
      && (!from || day(e.at) >= from) && (!to || day(e.at) <= to)))
  }),
  http.get("/api/admin/audit/kinds", () =>
    HttpResponse.json([...new Map(audit.map((e) => [e.action, { source: e.source, value: e.action, label: e.action } satisfies AuditKind])).values()])),
  http.get("/api/admin/feedback", async ({ request }) => {
    await wait()
    const days = Number(new URL(request.url).searchParams.get("days")) || 30
    const k = days / 30
    const n = (x: number) => Math.round(x * k)
    const few = (x: number) => (x > 0 && x < 3 ? null : x)
    const raw: Feedback = {
      days,
      agents: [
        { id: "ag_default", name: "Daimon", up: n(86), down: n(9), reasons: [{ code: "inaccurate", label: "Wrong or inaccurate", count: n(4) }, { code: "incomplete", label: "Incomplete or cut off", count: n(3) }, { code: "too_slow", label: "Too slow", count: n(2) }] },
        { id: "ag_mmm", name: "MMM Analyst", up: n(41), down: n(6), reasons: [{ code: "inaccurate", label: "Wrong or inaccurate", count: n(3) }, { code: "ignored_request", label: "Didn't do what I asked", count: n(2) }] },
        { id: "ag_review", name: "Code Reviewer", up: n(23), down: n(1), reasons: [{ code: "other", label: "Something else", count: n(1) }] },
        { id: null, name: "Unknown agent", up: n(2), down: 0, reasons: [] },
      ],
    }
    const body: Feedback = {
      ...raw,
      agents: raw.agents.map((x) => ({ ...x, up: few(x.up!), down: few(x.down!), reasons: x.reasons.map((r) => ({ ...r, count: few(r.count!) })) })),
    }
    return me()?.capabilities.includes("audit.view") ? HttpResponse.json(body) : forbidden()
  }),
  http.get("/api/admin/dm", () => HttpResponse.json(dmSettings)),
  http.patch("/api/admin/dm", async ({ request }) => {
    const b = (await request.json()) as { default_agent: string | null }
    dmSettings.default_agent = b.default_agent
    log("Changed DM default agent", "Direct messages", b.default_agent ?? "None")
    return HttpResponse.json(dmSettings)
  }),
  http.post("/api/admin/dm/rules", async ({ request }) => {
    const b = (await request.json()) as DmRuleAdd
    const name = b.subject === "user" ? CHAT_PEOPLE.find((p) => p.id === b.subject_id)?.name ?? null : null
    dmSettings.rules.push({ ...b, position: dmSettings.rules.length, name })
    log("Added DM rule", "Direct messages", `${subjectText(b)} to ${b.agent ?? "the default agent"}${b.locked ? ", locked" : ""}`)
    return HttpResponse.json(dmSettings)
  }),
  http.patch("/api/admin/dm/rules/:position", async ({ params, request }) => {
    const at = Number(params.position), r = dmSettings.rules[at]
    if (!r) return notFound()
    const b = (await request.json()) as DmRuleChange
    if (b.agent !== undefined) r.agent = b.agent
    if (b.locked !== undefined) r.locked = b.locked
    if (b.to !== undefined) { dmSettings.rules.splice(at, 1); dmSettings.rules.splice(b.to, 0, r) }
    renumber(dmSettings.rules)
    log(b.to !== undefined ? "Moved DM rule" : "Changed DM rule", "Direct messages", subjectText(r))
    return HttpResponse.json(dmSettings)
  }),
  http.delete("/api/admin/dm/rules/:position", ({ params }) => {
    const [gone] = dmSettings.rules.splice(Number(params.position), 1)
    if (!gone) return notFound()
    renumber(dmSettings.rules)
    log("Removed DM rule", "Direct messages", subjectText(gone))
    return HttpResponse.json(dmSettings)
  }),
  http.get("/api/admin/dm/explain", ({ request }) => {
    const user = new URL(request.url).searchParams.get("user")
    const named = new Set([...dmSettings.rules.filter((r) => r.subject === "group").map((r) => r.subject_id!), ...Object.values(DM).flatMap((g) => g.groups)])
    const groups = (user === CHAT_PEOPLE[3]!.id ? [ROLES[1]!.id] : []).filter((g) => named.has(g))
    const allowed = Object.entries(DM).filter(([, g]) => g.on).map(([id]) => AGENTS.find((a) => a.id === id)!.name)
    const rule = dmSettings.rules.findIndex((r) => r.subject === "everyone" || (r.subject === "user" ? r.subject_id === user : groups.includes(r.subject_id!)))
    const r = dmSettings.rules[rule]
    const agent = r?.agent ?? dmSettings.default_agent
    const body: DmExplain = agent
      ? { route: "start", agent, reason: r ? (r.locked ? "locked" : "rule") : "default", agents: [], allowed, rule: r ? rule : null, groups }
      : { route: "choose", agent: null, reason: null, agents: allowed, allowed, rule: null, groups }
    return HttpResponse.json(body)
  }),
  http.get("/api/admin/dm/people", ({ request }) => {
    const q = (new URL(request.url).searchParams.get("q") ?? "").trim().toLowerCase()
    return HttpResponse.json(q ? CHAT_PEOPLE.filter((p) => p.name!.toLowerCase().includes(q)).slice(0, 8) : [])
  }),
  http.get("/api/admin/platform-groups", () => HttpResponse.json({ platform: "discord", groups: ROLES, problem: null })),
  http.get("/api/admin/monitoring/agents/:agent", ({ params }) => {
    const a = AGENTS.find((x) => x.id === params.agent)
    if (!a) return notFound()
    const since = (on: boolean) => ({ on, since: on ? ago(24 * 9) : null })
    return HttpResponse.json<AgentMonitoring>({
      id: a.id, name: a.name, direct_messages: since(monitoringOn(a.id, "monitor_direct_messages")), coding_tools: since(monitoringOn(a.id, "monitor_mcp")),
    })
  }),
  http.get("/api/admin/monitoring/agents/:agent/conversations", ({ params, request }) => {
    const a = AGENTS.find((x) => x.id === params.agent)
    if (!a) return notFound()
    const { person, where, from, to } = Object.fromEntries(new URL(request.url).searchParams)
    const day = (iso: string) => iso.slice(0, 10)
    if (!from && !person && !where) log("Viewed monitored activity", a.name)
    return paged(request, conversationsOf(a.id).filter((c) =>
      (!person || c.person.id === person) && (!where || c.where === where) && (!from || day(c.last_at) >= from) && (!to || day(c.last_at) <= to)))
  }),
  http.get("/api/admin/monitoring/agents/:agent/conversations/:id", ({ params, request }) => {
    const events = transcriptOf(String(params.agent), String(params.id))
    if (!events) return notFound()
    log("Opened monitored conversation", agent(String(params.agent)).name)
    return paged(request, events)
  }),
  http.get("/api/admin/settings", () => HttpResponse.json(settings)),
  http.patch("/api/admin/settings", async ({ request }) => {
    const b = (await request.json()) as SettingsPatch & Partial<WorkspaceSettings>
    if (b.revision?.rev !== settings.revision.rev) return HttpResponse.json({ detail: "Settings are being changed. Try again." }, { status: 409 })
    if (b.default_agent) { settings.default_agent = b.default_agent; log("Changed setting", "Web chat agent") }
    if (b.invokers) {
      if (b.invokers.everyone) settings.access.people = null
      else if (!b.invokers.people.length && !settings.access.others) return HttpResponse.json({ detail: "Pick at least one person, or let everyone. Nothing changed." }, { status: 422 })
      else settings.access.people = b.invokers.people.map((id) => ({ id, name: people.find((p) => p.id === id)?.name ?? "Unknown person" }))
      settings.revision = { ...settings.revision, rev: settings.revision.rev + 1 }
      log("Changed setting", "Who can use the agents")
    }
    if (b.selfhosted_models && settings.selfhosted_models) {
      if (!b.selfhosted_models.length) return HttpResponse.json({ detail: "Choose at least one model." }, { status: 422 })
      settings.selfhosted_models.allowed = b.selfhosted_models === "all" ? null : b.selfhosted_models
      settings.revision = { ...settings.revision, rev: settings.revision.rev + 1 }
      log("Changed setting", "Self-hosted models")
    }
    return HttpResponse.json(settings)
  }),
]
