import { useQuery } from "@tanstack/react-query"
import { Globe, User, Users } from "lucide-react"
import { useState } from "react"

import { PanelSection } from "@/components/panel"
import { MultiPicker, type PickItem } from "@/components/picker"
import { api } from "@/lib/api"
import { cn } from "@/lib/utils"
import { Pill } from "../agents/bits"
import { BASE, KEY, STATUS, who } from "./connection-words"
import type { AudienceOptions, ConnectionStatus, Share, ShareBody } from "./types"

/** Every waiting state, from a connection to one tool, wears this tone. */
const WAIT = "bg-warning/10 text-warning"
const TONE: Record<ConnectionStatus, string> = { ready: "bg-success/10 text-success", needs_key: WAIT, waiting: WAIT, review: WAIT, paused: "bg-muted text-muted-foreground", withdrawn: "bg-muted text-muted-foreground" }
export const WaitingPill = ({ children = "Waiting" }: { children?: React.ReactNode }) => <Pill className={cn("border-transparent", WAIT)}>{children}</Pill>
export const StatusPill = ({ status }: { status: ConnectionStatus }) => <Pill className={cn("border-transparent", TONE[status])}>{STATUS[status]}</Pill>

const shareKey = (s: Share) => (s.audience === "everyone" ? "everyone" : `${s.audience}:${(s.person ?? s.space)!.id}`)
const ICON = { everyone: <Globe className="size-3.5" />, space: <Users className="size-3.5" />, person: <User className="size-3.5" /> }

/** Chips for who something is shared with, and a searchable list to add Everyone, a Space or a person. A waiting share says so. `leaveOut` are people who reach it already; `spacesOnly` offers Spaces alone. */
export function ShareEditor({ shares, onAdd, onRemove, disabled, leaveOut = [], spacesOnly }: { shares: Share[]; onAdd: (b: ShareBody) => void; onRemove: (s: Share) => void; disabled?: boolean; leaveOut?: (string | undefined)[]; spacesOnly?: boolean }) {
  const [text, setText] = useState("")
  const found = useQuery({
    queryKey: [...KEY, "audience", text], queryFn: () => api.get<AudienceOptions>(`${BASE}/audience?q=${encodeURIComponent(text)}`), placeholderData: (p) => p,
  })
  const items = new Map<string, PickItem>()
  for (const s of shares) {
    items.set(shareKey(s), {
      id: shareKey(s), label: who(s), icon: ICON[s.audience],
      node: <>{ICON[s.audience]}<span className="truncate">{who(s)}</span>{s.state === "pending" && <span className="text-warning">Waiting</span>}</>,
    })
  }
  const options: PickItem[] = [
    ...(!spacesOnly && "everyone".includes(text.toLowerCase()) ? [{ id: "everyone", label: "Everyone", icon: ICON.everyone }] : []),
    ...(found.data?.spaces ?? []).map((x) => ({ id: `space:${x.id}`, label: x.name, icon: ICON.space })),
    ...(spacesOnly ? [] : found.data?.people ?? []).filter((x) => !leaveOut.includes(x.id)).map((x) => ({ id: `person:${x.id}`, label: x.name, icon: ICON.person })),
  ]
  for (const o of options) if (!items.has(o.id)) items.set(o.id, o)
  const byKey = new Map(shares.map((s) => [shareKey(s), s]))
  return (
    <MultiPicker
      items={[...items.values()]} value={shares.map(shareKey)} disabled={disabled} placeholder={spacesOnly ? "Search Spaces" : "Search people and Spaces"} addLabel="Share" onSearch={setText}
      onAdd={(id) => {
        const [audience, ref] = id.split(":") as [ShareBody["audience"], string | undefined]
        onAdd(audience === "everyone" ? { audience } : { audience, [audience === "person" ? "person_id" : "space_id"]: ref })
      }}
      onRemove={(id) => { const s = byKey.get(id); if (s) onRemove(s) }}
    />
  )
}

/** A titled block of the drawer with room for one control at the title's right. */
export function Block({ title, action, children }: { title: string; action?: React.ReactNode; children: React.ReactNode }) {
  return (
    <PanelSection>
      <div className={cn("mb-2 flex items-center gap-2", action && "min-h-7")}>
        <h3 className="text-xs font-medium text-muted-foreground">{title}</h3>
        <div className="ml-auto">{action}</div>
      </div>
      {children}
    </PanelSection>
  )
}
