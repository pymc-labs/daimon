import { Ban, ChevronRight, CircleX, Hourglass, Wrench } from "lucide-react"
import { useState } from "react"

import { Mono } from "@/components/common"
import { cn } from "@/lib/utils"
import type { ActivityLine, ApprovedHow, CallOutcome } from "../types"
import { clock } from "./lib"

/** More calls than this fold behind a button, so a step that made dozens stays a short list. */
const SHOWN = 5

const OUTCOME: Record<CallOutcome, { icon: typeof Wrench; label: string; cls: string }> = {
  done: { icon: Wrench, label: "Done", cls: "text-muted-foreground" },
  failed: { icon: CircleX, label: "Failed", cls: "text-destructive" },
  refused: { icon: Ban, label: "Refused", cls: "text-warning" },
  waiting: { icon: Hourglass, label: "Waiting for an answer", cls: "text-warning" },
  not_sent: { icon: Ban, label: "Not sent", cls: "text-muted-foreground" },
}
const HOW: Record<ApprovedHow, string> = { publish: "Approved at publish", once: "Allowed once", always: "Always allowed" }

/** The arguments as the run kept them: JSON text, cut off when long, so it may not parse. */
const pretty = (text: string) => {
  try { return JSON.stringify(JSON.parse(text), null, 2) } catch { return text }
}

function Call({ l }: { l: ActivityLine }) {
  const [open, setOpen] = useState(false)
  const O = OUTCOME[l.outcome ?? "done"]
  const by = l.approved_how && [HOW[l.approved_how], l.approved_by?.name].filter(Boolean).join(" by ")
  const meta = [l.outcome && <span key="o" className={O.cls}>{O.label}</span>, by && <span key="b">{by}</span>].filter(Boolean)
  return (
    <div className="grid grid-cols-[64px_16px_1fr] items-start gap-2 py-1 text-sm">
      <span className="text-xs text-muted-foreground tabular">{clock(l.at)}</span>
      <O.icon className={cn("mt-0.5 size-3.5", O.cls)} aria-hidden />
      <div className="min-w-0 space-y-0.5">
        <div className="flex flex-wrap items-baseline justify-between gap-x-3">
          <span className="min-w-0">
            <Mono className="break-all text-xs">{l.tool}</Mono>
            {l.text && !l.tool?.endsWith(`/${l.text}`) && <span className="ml-2 text-xs text-muted-foreground">{l.text}</span>}
          </span>
          {l.arguments && (
            <button type="button" aria-expanded={open} onClick={() => setOpen(!open)} className="ml-auto inline-flex shrink-0 items-center gap-0.5 text-xs text-link hover:underline">
              What was sent<ChevronRight className={cn("size-3 transition-transform", open && "rotate-90")} />
            </button>
          )}
        </div>
        {meta.length > 0 && <div className="text-xs text-muted-foreground">{meta.map((m, i) => <span key={i}>{i > 0 && " · "}{m}</span>)}</div>}
        {open && l.arguments && <pre className="max-h-64 overflow-auto whitespace-pre-wrap break-words rounded-md border bg-muted/40 px-2.5 py-2 font-mono text-xs">{pretty(l.arguments)}</pre>}
      </div>
    </div>
  )
}

/** A run of tool calls in a row: the first few, the rest one click away. */
export function Calls({ lines }: { lines: ActivityLine[] }) {
  const [all, setAll] = useState(false)
  const shown = all ? lines : lines.slice(0, SHOWN)
  return (
    <>
      {shown.map((l, i) => <Call key={i} l={l} />)}
      {lines.length > SHOWN && (
        <button type="button" onClick={() => setAll(!all)} className="ml-[96px] py-1 text-xs text-link hover:underline">
          {all ? "Show fewer calls" : `Show ${lines.length - SHOWN} more calls`}
        </button>
      )}
    </>
  )
}
