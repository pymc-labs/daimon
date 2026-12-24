// Features: the schema and a place's features, kept in memory. The real keys come from the server's registry.
import { http, HttpResponse, type HttpHandler } from "msw"

import type { FeaturesDoc, FeatureSchema, FeatureView, Tier } from "@/modules/features/types"
import { wait } from "./util"
import { connectionsMode, me } from "./world"

const ON_OFF = [{ value: "on", label: "On" }, { value: "off", label: "Off" }]
const ALL: Tier[] = ["deployment", "workspace", "agent", "channel", "thread"]
const schema = (key: string, name: string, tiers: Tier[] = ALL, fallback = "on", more: Partial<FeatureSchema> = {}): FeatureSchema => ({
  key, name, category: "chat", categoryName: "Chat", values: ON_OFF, default: fallback, tiers, lockable: tiers.filter((t) => t === "workspace" || t === "channel"),
  platforms: ["discord", "slack", "teams"], threadAnyone: false, native: false, doc: "", ...more,
})
const DYNAMIC = [{ value: "on", label: "On" }, { value: "dynamic", label: "Dynamic" }, { value: "off", label: "Off" }]
const SKILLS = { category: "model_input", categoryName: "What the agent sees", values: DYNAMIC }
const GUARDRAILS = { category: "guardrails", categoryName: "Guardrails", default: "off" }
/** The agent on a non-Claude model, which cannot load skills on demand, so its Dynamic runs as On. */
const FALLBACK_AGENT = "ag_support"
const KEPT: Tier[] = ["deployment", "workspace", "agent"]
const SCHEMA = [
  schema("progress_plans", "Progress plans"), schema("participation", "Thread participation"),
  schema("support_escalation", "Ask a person", ["deployment", "workspace", "agent", "channel"], "off"), schema("support_feedback", "Thumbs-down feedback", ["deployment", "workspace", "agent", "channel"], "off"),
  schema("support_own_channel", "Own request channel", ["deployment"]),
  schema("guidance", "Setup guidance", ["deployment", "workspace", "agent"]),
  schema("direct_messages", "Direct messages", ["deployment", "workspace", "agent"]), schema("tool.bash", "Built-in tool: bash"), schema("cost_footer", "Cost footer"),
  schema("platform_skills", "Platform skills", ALL, "on", SKILLS), schema("agent_skills", "Agent skills", ALL, "on", SKILLS), schema("channel_skills", "Channel skills", ALL, "on", SKILLS),
  schema("artifacts", "Artifacts", ALL, "off", { category: "capabilities", categoryName: "Capabilities", values: DYNAMIC }),
  schema("agent_connections", "Connections for this agent", ["agent"], "ask", {
    category: "capabilities", categoryName: "Capabilities", platforms: ["discord"],
    values: [{ value: "on", label: "On" }, { value: "ask", label: "Ask first" }, { value: "off", label: "Blocked" }],
  }),
  schema("monitor_direct_messages", "Monitor direct messages", KEPT, "off", GUARDRAILS), schema("monitor_mcp", "Monitor coding tools", KEPT, "off", GUARDRAILS),
]
/** Locked at the workspace, so every level below reads it as locked; `value` is what the lock holds. */
const locks = new Map<string, string>([["cost_footer", "off"]])
/** The one channel where the bash tool is unavailable (it has no sandbox), with a value of its own so the row shows. */
const NO_SANDBOX = "c_general"
const REASON = "Needs a sandbox. Ask an admin."
/** `place|tier|key` to the value set there. */
const own = new Map<string, string>([["ag_review//|agent|direct_messages", "off"], ["//|workspace|support_escalation", "on"], [`/${NO_SANDBOX}/|channel|tool.bash`, "off"], [`/${NO_SANDBOX}/t_launch|thread|tool.bash`, "off"]])
/** Set `?support=unmet` to see Ask a person without a request channel. */
const flag = () => (typeof location === "undefined" ? "" : new URLSearchParams(location.search).get("support") ?? "")
/** Dynamic skills: a Claude agent where it takes effect, and `FALLBACK_AGENT` (another model provider) where it runs as On. */
own.set("ag_review//|agent|agent_skills", "dynamic")
own.set("ag_review//|agent|artifacts", "dynamic")
own.set(`${FALLBACK_AGENT}//|agent|agent_skills`, "dynamic")
/** Monitoring on an agent's own tier: seeded for two agents so the admin pages have something to show. */
const SEEDED: [string, string, string][] = [
  ["ag_pricing", "monitor_direct_messages", "on"], ["ag_pricing", "monitor_mcp", "on"], ["ag_mmm", "monitor_direct_messages", "on"],
]
for (const [agent, key, value] of SEEDED) own.set(`${agent}//|agent|${key}`, value)
/** Whether a monitoring key is on for an agent, as the features set it. */
export const monitoringOn = (agent: string, key: "monitor_direct_messages" | "monitor_mcp") => (own.get(`${agent}//|agent|${key}`) ?? "off") === "on"
/** Who may pick a value only a server admin may. */
const serverAdmin = () => !!me()?.capabilities.includes("workspace.manage")
const place = (url: URL) => ["agent", "channel", "thread"].map((k) => url.searchParams.get(k) ?? "").join("/")
/** The workspace tier is set once for the whole workspace; the others per place. */
const at = (url: URL, tier: Tier) => (tier === "workspace" ? "//" : place(url))
const tiersOf = (url: URL): Tier[] => ["workspace", ...(url.searchParams.get("agent") ? ["agent"] : []), ...(url.searchParams.get("channel") ? ["channel"] : []), ...(url.searchParams.get("thread") ? ["thread"] : [])] as Tier[]

function viewOf(url: URL, s: FeatureSchema): FeatureView {
  const lock = locks.get(s.key)
  const tiers = tiersOf(url).filter((t) => s.tiers.includes(t)).map((tier) => {
    if (tier === "workspace" && lock) return { tier, value: lock, locked: true, text: `${lock}:locked` }
    const text = own.get(`${at(url, tier)}|${tier}|${s.key}`) ?? "default"
    return { tier, value: text.split(":")[0]!, locked: text.endsWith(":locked"), text }
  })
  const locked = tiers.find((t) => t.locked)
  const set = locked ?? [...tiers].reverse().find((t) => t.value !== "default")
  const value = set?.value ?? s.default
  const unavailable = s.key === "agent_connections" && connectionsMode() === "off" ? "Connections are off. Ask a server admin." : s.key === "tool.bash" && url.searchParams.get("channel") === NO_SANDBOX ? REASON : s.key === "support_escalation" && flag() === "unmet" ? "Pick a support channel." : null
  // An unmet requirement resolves to off, as the server does.
  const shown = unavailable && s.key === "support_escalation" ? "off" : value
  // Dynamic on an agent whose model provider can't load skills on demand runs as On, as the server reports it.
  const fallback = shown === "dynamic" && url.searchParams.get("agent") === FALLBACK_AGENT
  const label = s.values.find((o) => o.value === shown)?.label ?? shown
  return {
    key: s.key, tiers, value: fallback ? "on" : shown, source: set?.tier ?? "default", locked: !!locked, unavailable,
    summary: fallback ? `${label}, set for this agent; runs as On, since this agent's model provider can't load skills on demand` : label,
    ...(fallback ? { fallback: "backend" as const } : {}),
  }
}

/** The agents and channels that have a value of their own for `key`, as `{ scope, id }`. */
export const overridden = (key: string) => [...own].flatMap(([k, v]) => {
  const [at, tier, name] = k.split("|")
  const [agent, channel] = at!.split("/")
  return name === key && v !== "default" && (tier === "agent" || tier === "channel") ? [{ scope: tier, id: (tier === "agent" ? agent : channel)! }] : []
})
/** What `?support=` asks the mock to show: `locked` (the deployment keeps its own request channel), `unmet`, `blocked` (Daimon can't post in the channel) or `unverified` (the check failed). */
export const supportFlag = flag

export const featuresHandlers: HttpHandler[] = [
  http.get("/api/features/schema", async () => { await wait(); return HttpResponse.json(SCHEMA) }),
  http.get("/api/features", async ({ request }) => {
    await wait()
    const url = new URL(request.url)
    return HttpResponse.json<FeaturesDoc>({ platform: "discord", features: SCHEMA.map((s) => viewOf(url, s)), server_admin: serverAdmin() })
  }),
  http.put("/api/features", async ({ request }) => {
    await wait()
    const url = new URL(request.url)
    const b = (await request.json()) as { key: string; tier: Tier; value: string; locked?: boolean }
    const s = SCHEMA.find((x) => x.key === b.key)
    if (!s) return HttpResponse.json({ detail: "No such feature." }, { status: 404 })
    if (b.key === "agent_connections" && b.value === "on" && !serverAdmin()) {
      return HttpResponse.json({ detail: "Only a server admin can set Connections for this agent to On. Ask a server admin." }, { status: 403 })
    }
    if (b.tier === "workspace" && (b.locked || locks.has(b.key))) {
      if (b.locked) locks.set(b.key, b.value)
      else locks.delete(b.key)
    }
    own.set(`${at(url, b.tier)}|${b.tier}|${b.key}`, b.locked ? `${b.value}:locked` : b.value)
    return HttpResponse.json(viewOf(url, s))
  }),
]
