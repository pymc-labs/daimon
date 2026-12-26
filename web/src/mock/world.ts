// The fictional org every mock handler draws from. Invented names.
import type { AgentRef, Capability, ChatSession, ConnectedAccount, Me, ModuleKey, Person, Role, Workspace } from "@/lib/types"
import { face } from "./face"

export const DOMAIN = "fernhill.example"

export const PEOPLE: (Person & { identities: Me["identities"] })[] = [
  { id: "p_maya", name: "Maya Lindqvist", email: `maya.lindqvist@${DOMAIN}`, role: "owner", title: "Head of AI Platform",
    identities: [{ provider: "discord", provider_label: "Discord", label: "maya.l" }] },
  { id: "p_jonas", name: "Jonas Weber", email: `jonas.weber@${DOMAIN}`, role: "admin", title: "ML Engineer",
    identities: [{ provider: "discord", provider_label: "Discord", label: "jonasw" }] },
  { id: "p_priya", name: "Priya Raman", email: `priya.raman@${DOMAIN}`, role: "member", title: "Senior Data Scientist",
    identities: [{ provider: "discord", provider_label: "Discord", label: "priya.r" }] },
  { id: "p_jordan", name: "Jordan Ellis", email: "jordan@brightwave.example", role: "visitor", title: "Brightwave Telecom",
    identities: [{ provider: "invite", provider_label: "Invite link", icon: "link", label: "jordan@brightwave.example" }] },
]

export const WORKSPACES: Workspace[] = [
  { id: "ws_fernhill", name: "Fernhill Labs", platform: "discord", role: "owner", members: 16 },
  { id: "ws_northwind", name: "Northwind Retail", platform: "slack", role: "member", members: 42 },
  { id: "ws_cobalt", name: "Cobalt Studio", platform: "teams", role: "member", members: 9 },
]
const PROVIDER_OF: Record<string, { label: string; account: string }> = {
  slack: { label: "Slack", account: "maya@northwind" },
  microsoft: { label: "Microsoft", account: "maya.lindqvist@cobalt.example" },
}
const PLATFORM_PROVIDER = { slack: "slack", teams: "microsoft" } as const


/** Agents reachable on the web. Northwind Support is fixed to a confidential channel, so it is absent here. */
export const AGENTS: AgentRef[] = [
  { id: "ag_default", name: "Daimon", avatar: face(11), model: "Sonnet 5.5", description: "General assistant",
    starters: ["What changed in Almanac this week?", "Email the readout to the team", "Draft a client update"] },
  { id: "ag_mmm", name: "MMM Analyst", avatar: face(4), model: "Opus 5.5", description: "Media mix models with PyMC-Marketing",
    starters: ["Summarize the Q3 readout for Larkspur", "Which channels have the widest intervals?"] },
  { id: "ag_pricing", name: "Pricing Analyst", avatar: face(24), model: "Sonnet 5.5", description: "Price elasticity and promo lift",
    starters: ["Summarize the latest price test", "Does the result hold on mobile?"] },
  { id: "ag_review", name: "Code Reviewer", avatar: face(33), model: "Sonnet 5.5", description: "Reviews pull requests",
    starters: ["Review PR #418", "What changed in adstock.py this week?"] },
  { id: "ag_sales", name: "Sales Desk", avatar: face(14), model: "Haiku 5.5", description: "Account briefs from the CRM",
    starters: ["Brief me on Brightwave", "Connect HubSpot", "Open deals over $50k"] },
]
export const agent = (id: string) => AGENTS.find((a) => a.id === id)!

const hoursAgo = (h: number) => new Date(Date.now() - h * 3_600_000).toISOString()

export const SESSIONS: Record<string, ChatSession[]> = {
  p_maya: [
    { id: "s_ask_runsheet", title: "Content run sheet", agent: agent("ag_default"), updated_at: hoursAgo(0.1), artifact: { id: "k4rm7q2xdn", title: "Content run sheet" } },
    { id: "s_watch_req", title: "Watch report: New run requests", agent: agent("ag_default"), updated_at: hoursAgo(0.07) },
    { id: "s_runsheet", title: "Build a run sheet for the content team", agent: agent("ag_default"), updated_at: hoursAgo(2.5) },
    { id: "s_q3", title: "Q3 media mix readout for Larkspur", agent: agent("ag_mmm"), updated_at: hoursAgo(0.3) },
    { id: "s_churn", title: "Cobalt churn model priors", agent: agent("ag_default"), updated_at: hoursAgo(3) },
    { id: "s_pr", title: "Review PR #412 adstock refactor", agent: agent("ag_review"), updated_at: hoursAgo(26) },
    { id: "s_tide", title: "Tidewater promo elasticity", agent: agent("ag_pricing"), updated_at: hoursAgo(50) },
    { id: "s_brief", title: "Brightwave account brief", agent: agent("ag_sales"), updated_at: hoursAgo(80) },
    { id: "s_onboard", title: "Onboarding checklist for Marco", agent: agent("ag_default"), updated_at: hoursAgo(200) },
    { id: "s_hiring", title: "Draft data scientist job post", agent: agent("ag_default"), updated_at: hoursAgo(260) },
  ],
  p_jordan: [
    { id: "s_vis1", title: "Price test for the unlimited plan", agent: agent("ag_pricing"), updated_at: hoursAgo(1) },
  ],
}

const ALL: Capability[] = [
  "chat.use", "files.attach", "agents.view", "agents.edit", "agents.create", "channels.view", "channels.manage", "routines.view", "routines.manage",
  "workflows.view", "workflows.run", "workflows.manage", "artifacts.view", "artifacts.manage", "evals.use", "credits.view_own", "credits.manage", "integrations.view", "integrations.manage", "people.manage", "audit.view", "workspace.manage",
]
const CAPS: Record<Role, Capability[]> = {
  owner: ALL, admin: ALL,
  member: ["chat.use", "files.attach", "agents.view", "agents.edit", "agents.create", "channels.view", "routines.view", "routines.manage", "workflows.view", "workflows.run", "artifacts.view", "evals.use", "credits.view_own"],
  visitor: ["chat.use", "credits.view_own"],
}
/** Visitors the demo lets attach files, by person; the default visitor has them off. */
export const visitorFiles: Record<string, boolean> = { p_jordan: false }
const MODULES: Record<Role, ModuleKey[]> = {
  owner: ["chat", "agents", "channels", "routines", "workflows", "artifacts", "evals", "credits", "integrations", "admin"],
  admin: ["chat", "agents", "channels", "routines", "workflows", "artifacts", "evals", "credits", "integrations", "admin"],
  member: ["chat", "agents", "channels", "routines", "workflows", "artifacts", "evals", "credits"], visitor: ["chat"],
}
const CREDIT: Record<Role, Me["credit"]> = {
  owner: { left_usd: 63.2, total_usd: 100, window: "month", resets_at: "2026-11-01T00:00:00Z" },
  admin: { left_usd: 81.75, total_usd: 100, window: "month", resets_at: "2026-11-01T00:00:00Z" },
  member: { left_usd: 12.4, total_usd: 40, window: "month", resets_at: "2026-11-01T00:00:00Z" },
  visitor: { left_usd: 3.85, total_usd: 5, window: "total", resets_at: null },
}

// Mock session state lives in localStorage so screenshots can sign in as anyone.
const K_USER = "daimon:mock:user"
const K_WS = "daimon:mock:ws"

export const session = {
  user: () => PEOPLE.find((p) => p.email === localStorage.getItem(K_USER)) ?? null,
  signIn: (email: string) => localStorage.setItem(K_USER, email),
  signOut: () => localStorage.removeItem(K_USER),
  workspace: () => localStorage.getItem(K_WS) ?? "ws_fernhill",
  setWorkspace: (id: string) => localStorage.setItem(K_WS, id),
}

// Accounts connected to the sign-in. The one that signed in is always first; Slack starts connected.
const K_ACCOUNTS = "daimon:mock:accounts"
const connected = (): string[] => {
  try { return JSON.parse(localStorage.getItem(K_ACCOUNTS) ?? '["slack"]') as string[] } catch { return ["slack"] }
}
export const connectAccount = (provider: string) => {
  if (!connected().includes(provider)) localStorage.setItem(K_ACCOUNTS, JSON.stringify([...connected(), provider]))
}
export const disconnectAccount = (provider: string) => localStorage.setItem(K_ACCOUNTS, JSON.stringify(connected().filter((p) => p !== provider)))
export function accounts(): ConnectedAccount[] {
  const p = session.user()
  if (!p || p.role === "visitor") return []
  const own = p.identities[0]!
  const rest = connected().filter((c) => c in PROVIDER_OF).map((c, n) => ({
    id: `acc_${c}`, provider: c, provider_label: PROVIDER_OF[c]!.label, label: PROVIDER_OF[c]!.account,
    last_used: new Date(Date.now() - (n + 1) * 2 * 86_400_000).toISOString(), current: false,
  }))
  return [{ id: `acc_${own.provider}`, provider: own.provider, provider_label: own.provider_label, label: own.label, last_used: new Date().toISOString(), current: true }, ...rest]
}

// Credit spent by turns in this tab. `?credit=out` (or `?credit=0.5`) at load sets everyone's left amount; `?credit=none` leaves nobody governed.
const K_CREDIT = "daimon:mock:credit"
try {
  const flag = new URLSearchParams(location.search).get("credit")
  if (flag !== null) localStorage.setItem(K_CREDIT, flag === "out" ? "0" : flag)
} catch { /* no storage */ }
const spent: Record<string, number> = {}
export const spend = (pid: string, usd: number) => { spent[pid] = (spent[pid] ?? 0) + usd }
function live(pid: string, c: Me["credit"]): Me["credit"] {
  if (!c || localStorage.getItem(K_CREDIT) === "none") return null
  const o = Number(localStorage.getItem(K_CREDIT) ?? NaN)
  const base = Number.isNaN(o) ? c.left_usd : o
  return { ...c, left_usd: Math.max(0, +(base - (spent[pid] ?? 0)).toFixed(2)) }
}

// `?connections=off|error|empty` at load picks the Connections demo: off removes the feature, error fails its list, empty has none.
const K_CONNECTIONS = "daimon:mock:connections"
try {
  const flag = new URLSearchParams(location.search).get("connections")
  if (flag !== null) localStorage.setItem(K_CONNECTIONS, flag)
} catch { /* no storage */ }
export const connectionsMode = () => localStorage.getItem(K_CONNECTIONS) ?? "on"

export function me(): Me | null {
  const p = session.user()
  if (!p) return null
  const wss = p.role === "visitor" ? [{ ...WORKSPACES[0]!, role: "visitor" as Role }] : WORKSPACES.filter((w) => w.platform === "discord" || connected().includes(PLATFORM_PROVIDER[w.platform as "slack" | "teams"])).map((w) => (
    w.id === "ws_fernhill" ? { ...w, role: p.role } : w
  ))
  const ws = wss.find((w) => w.id === session.workspace()) ?? wss[0]!
  const role = ws.role
  // Connections reach every signed-in member while the feature is on, and bring the Integrations page for members.
  const shared = role !== "visitor" && connectionsMode() !== "off"
  const caps = role === "visitor" && visitorFiles[p.id] ? [...CAPS.visitor, "files.attach" as const] : CAPS[role]
  return {
    id: p.id, name: p.name, email: p.email, workspace: ws, workspaces: wss, role,
    modules: shared && !MODULES[role].includes("integrations") ? [...MODULES[role], "integrations"] : MODULES[role],
    capabilities: shared ? [...caps, "connections.use"] : caps, identities: p.identities, accounts: accounts(), credit: live(p.id, CREDIT[role]),
    invited_by: role === "visitor" ? "Maya Lindqvist" : undefined,
  }
}
