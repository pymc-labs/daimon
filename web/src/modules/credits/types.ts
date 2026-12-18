import type { AgentRef } from "@/lib/types"

type SubjectKind = "person" | "group" | "invite"
export type Subject = { kind: SubjectKind; id: string; name: string }
export type Window = "month" | "total"

export type Allowance = {
  id: string
  subject: Subject
  agent: AgentRef | null
  amount_usd: number
  used_usd: number
  used_estimated?: boolean
  /** Group allowances apply to each member. */
  members?: number
  window: Window
  expires_at: string | null
  /** A monthly ceiling on top of the allowance that governs, for everyone or one person. */
  cap: boolean
}

export type LedgerEntry = { id: string; at: string; kind: "topup" | "promo" | "adjustment"; amount_usd: number; by: string; note: string }

export type Period = "30d" | "this" | "last"

export type Overview = {
  balance_usd: number
  /** The last 30 days. */
  spent_usd: number
  turns: number
  spent_month_usd: number
  projected_month_usd: number
  daily: { day: string; usd: number; estimated?: boolean }[]
  ledger: LedgerEntry[]
  /** How admins add credit: card checkout, a recorded grant, or not at all. */
  topup: "checkout" | "manual" | null
  /** Who pays for replies: the workspace's own credit, or the operator. */
  funding: "prepaid" | "operator_funded"
  /** Whether the 30 days' spend, and this month's spend and projection, hold an estimate. */
  spent_estimated?: boolean
  month_estimated?: boolean
}

export type Redeemed = { balance_usd: number; amount_usd: number; starts_at: string | null }

export type SpendRow = { id: string; name: string; avatar?: string; kind?: string; turns: number; usd: number; estimated?: boolean }
export type SpendBy = "person" | "agent" | "channel"

export type Turn = { id: string; at: string; agent: AgentRef; title: string; platform: string; usd: number; estimated?: boolean }
export type Mine = { by_agent: SpendRow[]; turns: Turn[]; spent_usd: number; turn_count: number; spent_estimated?: boolean }
