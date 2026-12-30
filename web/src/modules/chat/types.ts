// Chat module shapes: the JSON the mock `/api/chat` serves.
import type { ChatSession } from "@/lib/types"

export type Step = {
  id: string
  label: string
  detail?: string
  status: "running" | "done" | "error"
  ms?: number
  /** The tool behind the step, when the client reacts to it. */
  tool?: string
}

/** A helper the agent asked, as its line shows it: only while the turn runs. */
export type HelperRow = { name: string; title?: string | null; status: "queued" | "running" | "done" | "failed" | "stopped" }

export type FileOut = { id: string; name: string; size: number; kind: "csv" | "xlsx" | "pdf" | "png" }

export type Card =
  | { id: string; kind: "approval"; state: "pending" | "approved" | "always" | "denied"; title: string; consequence?: string; details: string[]; fold_details?: boolean; footer?: string | null; always_allowed: boolean; buttons?: [string, string] | null; note?: string | null }
  | { id: string; kind: "credential"; state: "pending" | "saved" | "skipped"; headline: string; fact: string; key: string }
  | { id: string; kind: "refusal"; title: string; body: string; help?: string; action?: "switch_back_to_claude" | null }

export type CardAnswer = { answer: "approve" | "always" | "deny" | "save" | "skip"; value?: string }

export type Msg = {
  id: string
  role: "user" | "assistant"
  content: string
  created_at: string
  steps?: Step[]
  /** The helpers the agent asked while the reply streams, and how many more than these there are. */
  helpers?: HelperRow[]
  more_helpers?: number
  files?: FileOut[]
  /** What the reply could not send, each a line of Markdown. */
  notices?: string[]
  attachments?: { name: string; size: number }[]
  card?: Card
  /** Pages this reply published. */
  artifacts?: { id: string; title: string; url: string; version: number; access: "workspace" | "people" | "public" }[]
  cost_usd?: number
  /** Whether `cost_usd` holds a request billed at an estimate. */
  cost_estimated?: boolean
  ms?: number
  feedback?: "up" | "down" | null
  stopped?: boolean
  streaming?: boolean
}

/**
 * The newest messages, oldest first. `next` is the `before` of the page of earlier ones, absent when none.
 * While a turn runs, the last message is its live reply as of event `resume_from`; re-attach from there.
 */
export type SessionDetail = { session: ChatSession; messages: Msg[]; next?: number; resume_from?: string }

export type StreamEvent =
  | { type: "step"; step: Step }
  | { type: "drop"; ids: string[] }
  | { type: "helpers"; helpers: HelperRow[]; more: number }
  | { type: "delta"; text: string }
  | { type: "text"; text: string }
  | { type: "card"; card: Card }
  | { type: "done"; message: Msg }
  | { type: "settled"; message: Msg | null }

/** What a chat can pick its model from; `current` is the pick it runs on, null for the agent's own. */
export type ThreadModels = { current: string | null; choices: { value: string; label: string; price: string; provider: string; group: string }[] }
