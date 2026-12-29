import {
  AtSign, Bot, CircleCheck, CircleDashed, CircleDot, CircleHelp, CircleMinus, CircleSlash, CircleX, Clock, Code, Flag, Hand, Hourglass, LoaderCircle, RefreshCw, Repeat, Send, Shuffle, Split, TimerOff, UserCheck, Webhook,
  Minus, MessageSquare, Pencil, Plus, Workflow as WorkflowIcon, Wrench, Zap, type LucideIcon,
} from "lucide-react"

import { absolute } from "@/lib/format"
import { finishDeliver } from "./spec"
import type { Effect } from "./review"
import type { Catalog, Deliver, GrantKind, Kind, Node, RunStatus, Spec, StepAnswer, StepStatus, Trigger, TriggerKind } from "./types"

/** Each step kind: its icon, name and color (a strip on the card, the icon tint). */
export const KIND: Record<Kind, { icon: LucideIcon; label: string; strip: string; text: string }> = {
  agent: { icon: Bot, label: "Agent", strip: "bg-chart-1", text: "text-chart-1" },
  branch: { icon: Split, label: "Branch", strip: "bg-chart-2", text: "text-chart-2" },
  action: { icon: Wrench, label: "Action", strip: "bg-chart-3", text: "text-chart-3" },
  approval: { icon: UserCheck, label: "Approval", strip: "bg-chart-4", text: "text-chart-4" },
  transform: { icon: Shuffle, label: "Transform", strip: "bg-chart-5", text: "text-chart-5" },
  code: { icon: Code, label: "Code", strip: "bg-chart-5", text: "text-chart-5" },
  wait: { icon: Hourglass, label: "Wait", strip: "bg-warning", text: "text-warning" },
  for_each: { icon: Repeat, label: "For each", strip: "bg-chart-2", text: "text-chart-2" },
  workflow: { icon: WorkflowIcon, label: "Workflow", strip: "bg-faint", text: "text-muted-foreground" },
  post: { icon: Send, label: "Post", strip: "bg-chart-3", text: "text-chart-3" },
  finish: { icon: Flag, label: "Finish", strip: "bg-success", text: "text-success" },
}

export const TRIGGER: Record<TriggerKind, { icon: LucideIcon; label: string }> = {
  manual: { icon: Hand, label: "Manual" }, schedule: { icon: Clock, label: "Schedule" }, webhook: { icon: Webhook, label: "Webhook" },
  event: { icon: Zap, label: "Event" }, call: { icon: WorkflowIcon, label: "Called" },
  mention: { icon: AtSign, label: "Mention" }, message: { icon: MessageSquare, label: "Message" }, poll: { icon: RefreshCw, label: "Poll" },
}

const DAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]
/** "Mon 09:00", "Weekdays 08:30", "Day 1 07:00", or the cron itself. */
export function cronLabel(cron = "") {
  const [m, h, dom, , dow] = cron.split(" ")
  if (!m || !h || !/^\d+$/.test(m) || !/^\d+$/.test(h)) return cron
  const at = `${h.padStart(2, "0")}:${m.padStart(2, "0")}`
  if (dow === "1-5") return `Weekdays ${at}`
  if (dow && /^\d$/.test(dow)) return `${DAYS[Number(dow)]} ${at}`
  if (dom && /^\d+$/.test(dom)) return `Day ${dom} ${at}`
  return `Daily ${at}`
}
const scheduleText = (t: Trigger) =>
  t.at ? `Once ${absolute(t.at)}` : t.every_weeks ? `${cronLabel(t.cron)}, every ${t.every_weeks} weeks` : cronLabel(t.cron)
export const triggerText = (t: Trigger) =>
  t.kind === "schedule" ? scheduleText(t) : t.kind === "webhook" ? "Webhook" : t.kind === "event" ? t.source ?? "Event" : TRIGGER[t.kind].label

export const RUN: Record<RunStatus, { icon: LucideIcon; label: string; cls: string }> = {
  queued: { icon: CircleDashed, label: "Queued", cls: "text-muted-foreground" },
  running: { icon: LoaderCircle, label: "Running", cls: "text-link [&_svg]:animate-spin" },
  waiting: { icon: Hourglass, label: "Waiting", cls: "text-warning" },
  succeeded: { icon: CircleCheck, label: "Succeeded", cls: "text-success" },
  failed: { icon: CircleX, label: "Failed", cls: "text-destructive" },
  cancelled: { icon: CircleSlash, label: "Cancelled", cls: "text-muted-foreground" },
  timed_out: { icon: TimerOff, label: "Timed out", cls: "text-destructive" },
}

export const STEP: Record<StepStatus, { icon: LucideIcon; label: string; cls: string }> = {
  pending: { icon: CircleDashed, label: "Pending", cls: "text-faint" },
  ready: { icon: CircleDashed, label: "Ready", cls: "text-muted-foreground" },
  running: RUN.running,
  waiting: RUN.waiting,
  succeeded: RUN.succeeded,
  failed: RUN.failed,
  skipped: { icon: CircleMinus, label: "Skipped", cls: "text-faint" },
  cancelled: RUN.cancelled,
  unknown: { icon: CircleHelp, label: "Unknown", cls: "text-destructive" },
}

/** An item that succeeded by its ask's answer: not a green check unless it was approved. */
export const ANSWER: Record<StepAnswer["kind"], { icon: LucideIcon; cls: string }> = {
  approved: { icon: CircleCheck, cls: "text-success" },
  declined: { icon: CircleX, cls: "text-destructive" },
  timed_out: { icon: Clock, cls: "text-warning" },
  chose: { icon: CircleDot, cls: "text-link" },
  answered: { icon: CircleDot, cls: "text-link" },
}

/** An approver as the person sees it: a name, a role, or who the ask reaches. */
export function approverLabel(a: string, catalog?: Catalog) {
  if (a === "thread") return "Anyone in the thread"
  if (a === "triggered_by") return "Whoever started it"
  if (a.startsWith("role:")) return `${a.charAt(5).toUpperCase()}${a.slice(6)}s`
  const id = a.startsWith("person:") ? a.slice(7) : a
  return catalog?.people.find((x) => x.id === id)?.name ?? id.charAt(0).toUpperCase() + id.slice(1)
}

/** What a step is called: an approval that takes anything but approve or reject is a question. */
export const kindLabel = (n: Node) => (n.kind === "approval" && n.answer && n.answer !== "approve" ? "Question" : KIND[n.kind].label)

/** Where a post or a Finish result lands, in a card's words. */
function landing(d: Partial<Deliver> | null, spec: Spec, catalog?: Catalog) {
  if (d?.react !== undefined) return "Reaction"
  const to = d?.to === "home" ? spec.home?.channel : d?.to
  const channel = catalog?.channels.find((c) => c.id === to)?.name
  return channel ? `#${channel}` : to === "origin" ? "Where it started" : to
}

/** The facts on the line under a card's title: what the step does, in a few words. */
export function factsOf(n: Node, spec: Spec, catalog?: Catalog): string[] {
  switch (n.kind) {
    case "agent": {
      const key = n.agent ?? spec.defaults?.agent ?? "daimon"
      const fields = typeof n.output === "object" ? Object.keys(n.output).length : 0
      const at = n.at === "home" ? spec.home?.channel : n.at
      const place = catalog?.channels.find((c) => c.id === at)?.name
      return [catalog?.agents.find((a) => a.key === key)?.name ?? key, ...(n.memory ? ["Personal"] : []), ...(at ? [place ? `#${place}` : n.at === "origin" ? "Where it started" : at] : []), ...(fields ? [`${fields} ${fields === 1 ? "field" : "fields"}`] : [])]
    }
    case "action": return [catalog?.tools.find((t) => t.id === n.tool)?.label ?? (n.tool || "No tool")]
    case "approval": return [[n.approvers ?? []].flat().map((p) => approverLabel(p, catalog)).join(", ")]
    case "branch": return [`${n.cases?.length ?? 0} ${n.cases?.length === 1 ? "case" : "cases"}`, ...(n.else ? ["else"] : [])]
    case "wait": return [n.event ? `Until ${n.event.source}` : n.until ? "Until a time" : `For ${n.for ?? "?"}`]
    case "for_each": {
      // An ask per item says so, and how long each person has to answer.
      const d = n.do, after = typeof d?.timeout === "string" ? d.timeout : d?.timeout?.after
      if (d?.kind !== "approval") return [...(d ? [`${kindLabel(d)} per item`] : []), `${n.concurrency ?? 1} at a time`]
      return [`${kindLabel(d)} per item`, ...(after ? [`Within ${after}`] : [])]
    }
    case "transform": { const k = Object.keys(n.set ?? {}).length; return [`${k} ${k === 1 ? "field" : "fields"}`] }
    case "code": return ["Python", `Network ${n.network ?? "off"}`]
    case "workflow": return [n.workflow || "No workflow"]
    case "post": return [landing(n, spec, catalog) || "No target"]
    case "finish": {
      const at = landing(finishDeliver(n), spec, catalog)
      return [n.outcome === "failed" ? "Fail" : "Succeed", ...(at ? [at] : [])]
    }
  }
}

export const GRANT: Record<GrantKind, string> = {
  unattended_write: "Changes with nobody asked", builtins: "Built-in tools", code_network: "Code that can reach the network", unverified_webhook: "Unsigned webhook",
  budget_over_default: "Budget over the default", untrusted_waiver: "Outside input can steer changes", scoped_write: "Changes within limits",
  sealed: "Sealed runs",
}
export const EFFECT: Record<Effect, { icon: typeof Plus; cls: string; label: string }> = {
  added: { icon: Plus, cls: "text-success", label: "Added" }, changed: { icon: Pencil, cls: "text-muted-foreground", label: "Changed" }, removed: { icon: Minus, cls: "text-destructive", label: "Removed" },
}
