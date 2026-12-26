import { ChevronDown, ChevronUp } from "lucide-react"
import { useState } from "react"
import { toast } from "sonner"

import { Button } from "@/components/ui/button"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { api } from "@/lib/api"
import { cn } from "@/lib/utils"
import { Pill } from "../agents/bits"
import { BASE, KIND, LEVEL, cap, proposedLevels, seenTools, useWrite, type Picked } from "./connection-words"
import { Block, WaitingPill } from "./connection-bits"
import type { Connection, ConnectionTool, Level, ToolKind } from "./types"

const LEVELS = Object.keys(LEVEL) as Level[]
/** What a tool may be set to: never above what it may have, and a server's instructions run nothing, so they never ask first. */
const offered = (t: ConnectionTool) => LEVELS.filter((k) => !(t.instructions && k === "ask") && !(t.highest === "ask" && k === "full"))

/** The tools of one connection: those waiting for an admin on top with one Approve (none while a first share waits, whose Approve takes them), then Reads and Changes, each with a level for the whole group. */
export function ConnectionTools({ c, picked, onPick, sharing }: { c: Connection; picked: Picked; onPick: (name: string, k: Level) => void; sharing: boolean }) {
  const seen = seenTools(c)
  const save = useWrite((levels: Picked) => api.put(`${BASE}/${c.id}/tools`, { levels, seen }), () => toast("Saved"))
  const approve = useWrite((levels: Picked) => api.put(`${BASE}/${c.id}/tools`, { levels, seen }), () => toast("Approved"))
  const review = c.can.review
  const waiting = review ? c.tools.filter((t) => t.level === null) : []
  const settled = c.tools.filter((t) => !t.instructions && !waiting.includes(t))
  const notes = c.tools.filter((t) => t.instructions && !waiting.includes(t))
  const level = (t: ConnectionTool) => save.variables?.[t.name] && save.isPending ? save.variables[t.name] : t.level
  const proposed = (t: ConnectionTool) => proposedLevels(c, picked)[t.name]!
  const groups = (Object.keys(KIND) as ToolKind[]).map((k) => [k, settled.filter((t) => t.kind === k)] as const).filter(([, ts]) => ts.length)
  return (
    <>
      {waiting.length > 0 && (
        <Block title="Waiting for approval">
          <div className="-mx-2 divide-y">{waiting.map((t, i) => <Tool key={`${t.name}-${i}`} t={t} level={proposed(t)} onPick={(k) => onPick(t.name, k)} disabled={approve.isPending} titled />)}</div>
          {!sharing && (
            <div className="mt-3 flex justify-end max-sm:[&>button]:w-full">
              <Button size="sm" disabled={approve.isPending} onClick={() => approve.mutate(proposedLevels(c, picked))}>{approve.isPending ? "Approving" : "Approve"}</Button>
            </div>
          )}
        </Block>
      )}
      {(settled.length > 0 || !waiting.length) && (
        <Block title="Tools">
          {!groups.length && !waiting.length ? <div className="text-sm text-faint">None yet</div> : groups.map(([kind, ts]) => {
            const levels = new Set(ts.map((t) => level(t)))
            return (
              <div key={kind} className="mb-3 last:mb-0">
                <div className="-mx-2 flex min-h-8 items-center gap-2 border-b px-2 pb-1">
                  <span className="text-sm font-medium">{KIND[kind]}</span>
                  <span className="text-xs text-muted-foreground">{ts.length}</span>
                  {review && (
                    <Select value={levels.size === 1 ? [...levels][0] ?? "" : ""} disabled={save.isPending} onValueChange={(v) => save.mutate(Object.fromEntries(ts.map((t) => [t.name, cap(t, v as Level)])))}>
                      <SelectTrigger size="sm" aria-label={`${KIND[kind]} level`} className="ml-auto w-32"><SelectValue placeholder="Mixed" /></SelectTrigger>
                      <SelectContent>{LEVELS.map((k) => <SelectItem key={k} value={k}>{LEVEL[k]}</SelectItem>)}</SelectContent>
                    </Select>
                  )}
                </div>
                <div className="-mx-2 divide-y">
                  {ts.map((t, i) => <Tool key={`${t.name}-${i}`} t={t} level={level(t)} onPick={review ? (k) => save.mutate({ [t.name]: k }) : undefined} disabled={save.isPending} waiting={t.level === null && (c.shares.length > 0)} />)}
                </div>
              </div>
            )
          })}
        </Block>
      )}
      {notes.length > 0 && <Block title="Server instructions"><div className="-mx-2 divide-y">{notes.map((t, i) => <Tool key={`${t.name}-${i}`} t={t} level={level(t)} onPick={review ? (k) => save.mutate({ [t.name]: k }) : undefined} disabled={save.isPending} />)}</div></Block>}
    </>
  )
}

/** One tool and what it may do. Without `onPick` the level is only read. */
function Tool({ t, level, onPick, disabled, waiting, titled }: { t: ConnectionTool; level: Level | null; onPick?: (k: Level) => void; disabled?: boolean; waiting?: boolean; titled?: boolean }) {
  return (
    <div className={cn("flex flex-wrap gap-x-3 gap-y-1.5 px-2 py-2", t.instructions ? "items-start" : "items-center", t.level === "none" && "opacity-60")}>
      {t.instructions ? <Notes title={titled ? t.name : undefined} text={t.description} /> : (
        <div className="min-w-0 flex-1 basis-40">
          <div className="truncate font-mono text-[12.5px] font-medium">{t.name}</div>
          <div className="truncate text-xs text-muted-foreground" title={t.description}>{t.description}</div>
        </div>
      )}
      <div className="ml-auto flex flex-wrap items-center justify-end gap-x-3 gap-y-1.5">
        {waiting && <WaitingPill />}
        {t.chat_only && <Pill>Only in chat</Pill>}
        {onPick && !t.instructions && t.highest === "ask" && <span className="text-xs text-muted-foreground">Always asks a person</span>}
        {onPick ? (
          <Select value={level ?? ""} onValueChange={(v) => onPick(v as Level)} disabled={disabled}>
            <SelectTrigger size="sm" aria-label={`${t.name} level`} className="w-32"><SelectValue /></SelectTrigger>
            <SelectContent>{offered(t).map((k) => <SelectItem key={k} value={k}>{LEVEL[k]}</SelectItem>)}</SelectContent>
          </Select>
        ) : !t.instructions && t.level && <span className="text-xs text-muted-foreground">{LEVEL[t.level]}</span>}
      </div>
    </div>
  )
}

/** A server's instructions: the first lines, and the rest behind Show more. Among the waiting tools they carry a title; elsewhere their block does. */
function Notes({ title, text }: { title?: string; text: string }) {
  const [all, setAll] = useState(false)
  const long = text.length > 240 || text.split("\n").length > 3
  return (
    <div className="min-w-0 flex-1 basis-60">
      {title && <div className="text-sm font-medium">{title}</div>}
      <div className={cn("text-sm break-words whitespace-pre-line", long && !all && "line-clamp-3")}>{text}</div>
      {long && <Button variant="ghost" size="xs" className="-ml-2 text-muted-foreground" onClick={() => setAll(!all)}>{all ? <>Show less<ChevronUp /></> : <>Show more<ChevronDown /></>}</Button>}
    </div>
  )
}
