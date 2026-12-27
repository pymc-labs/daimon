import { ChevronDown, ChevronUp } from "lucide-react"
import { useState } from "react"
import { toast } from "sonner"

import { Button } from "@/components/ui/button"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { api } from "@/lib/api"
import { cn } from "@/lib/utils"
import { Pill } from "../agents/bits"
import { BASE, KIND, LEVEL, cap, useWrite } from "./connection-words"
import { Block } from "./connection-bits"
import type { Connection, ConnectionTool, Level, ToolKind } from "./types"

const LEVELS = Object.keys(LEVEL) as Level[]
/** What a tool may be set to: never above what it may have, and a server's instructions run nothing, so they never ask first. */
const offered = (t: ConnectionTool) => LEVELS.filter((k) => !(t.instructions && k === "ask") && !(t.highest === "ask" && k === "full"))

/** The tools of one connection, Reads and Changes, each with a level for the whole group, then the server's instructions. An admin sets the levels by name; everyone else reads them. */
export function ConnectionTools({ c }: { c: Connection }) {
  const save = useWrite((levels: Record<string, Level>) => api.put(`${BASE}/${c.id}/tools`, { levels }), () => toast("Saved"))
  const admin = c.can.admin
  const tools = c.tools.filter((t) => !t.instructions)
  const notes = c.tools.filter((t) => t.instructions)
  const level = (t: ConnectionTool) => (save.isPending && save.variables?.[t.name]) || t.level
  const groups = (Object.keys(KIND) as ToolKind[]).map((k) => [k, tools.filter((t) => t.kind === k)] as const).filter(([, ts]) => ts.length)
  return (
    <>
      {(groups.length > 0 || !notes.length) && (
        <Block title="Tools">
          {!groups.length ? <div className="text-sm text-faint">None yet</div> : groups.map(([kind, ts]) => {
            const levels = new Set(ts.map(level))
            return (
              <div key={kind} className="mb-3 last:mb-0">
                <div className="-mx-2 flex min-h-8 items-center gap-2 border-b px-2 pb-1">
                  <span className="text-sm font-medium">{KIND[kind]}</span>
                  <span className="text-xs text-muted-foreground">{ts.length}</span>
                  {admin && (
                    <Select value={levels.size === 1 ? [...levels][0] ?? "" : ""} disabled={save.isPending} onValueChange={(v) => save.mutate(Object.fromEntries(ts.map((t) => [t.name, cap(t, v as Level)])))}>
                      <SelectTrigger size="sm" aria-label={`${KIND[kind]} level`} className="ml-auto w-32"><SelectValue placeholder="Mixed" /></SelectTrigger>
                      <SelectContent>{LEVELS.map((k) => <SelectItem key={k} value={k}>{LEVEL[k]}</SelectItem>)}</SelectContent>
                    </Select>
                  )}
                </div>
                <div className="-mx-2 divide-y">
                  {ts.map((t) => <Tool key={t.name} t={t} level={level(t)} onPick={admin ? (k) => save.mutate({ [t.name]: k }) : undefined} disabled={save.isPending} />)}
                </div>
              </div>
            )
          })}
        </Block>
      )}
      {notes.length > 0 && <Block title="Server instructions"><div className="-mx-2 divide-y">{notes.map((t) => <Tool key={t.name} t={t} level={level(t)} onPick={admin ? (k) => save.mutate({ [t.name]: k }) : undefined} disabled={save.isPending} />)}</div></Block>}
    </>
  )
}

/** One tool and what it may do. Without `onPick` the level is only read. */
function Tool({ t, level, onPick, disabled }: { t: ConnectionTool; level: Level; onPick?: (k: Level) => void; disabled?: boolean }) {
  return (
    <div className={cn("flex flex-wrap gap-x-3 gap-y-1.5 px-2 py-2", t.instructions ? "items-start" : "items-center", level === "none" && "opacity-60")}>
      {t.instructions ? <Notes text={t.description} /> : (
        <div className="min-w-0 flex-1 basis-40">
          <div className="truncate font-mono text-[12.5px] font-medium">{t.name}</div>
          <div className="truncate text-xs text-muted-foreground" title={t.description}>{t.description}</div>
        </div>
      )}
      <div className="ml-auto flex flex-wrap items-center justify-end gap-x-3 gap-y-1.5">
        {t.chat_only && <Pill>Only in chat</Pill>}
        {onPick && !t.instructions && t.highest === "ask" && <span className="text-xs text-muted-foreground">Always asks a person</span>}
        {t.default && !t.instructions && <span className="text-xs text-faint">Default</span>}
        {onPick ? (
          <Select value={level} onValueChange={(v) => onPick(v as Level)} disabled={disabled}>
            <SelectTrigger size="sm" aria-label={`${t.name} level`} className="w-32"><SelectValue /></SelectTrigger>
            <SelectContent>{offered(t).map((k) => <SelectItem key={k} value={k}>{LEVEL[k]}</SelectItem>)}</SelectContent>
          </Select>
        ) : !t.instructions && <span className="text-xs text-muted-foreground">{LEVEL[level]}</span>}
      </div>
    </div>
  )
}

/** A server's instructions: the first lines, and the rest behind Show more. */
function Notes({ text }: { text: string }) {
  const [all, setAll] = useState(false)
  const long = text.length > 240 || text.split("\n").length > 3
  return (
    <div className="min-w-0 flex-1 basis-60">
      <div className={cn("text-sm break-words whitespace-pre-line", long && !all && "line-clamp-3")}>{text}</div>
      {long && <Button variant="ghost" size="xs" className="-ml-2 text-muted-foreground" onClick={() => setAll(!all)}>{all ? <>Show less<ChevronUp /></> : <>Show more<ChevronDown /></>}</Button>}
    </div>
  )
}
