import { Bell, User } from "lucide-react"
import { useState } from "react"
import { useQuery, useQueryClient } from "@tanstack/react-query"

import { PanelHead } from "@/components/panel"
import { MultiPicker, type PickItem } from "@/components/picker"
import { QueryState, Rows } from "@/components/QueryState"
import { Switch } from "@/components/ui/switch"
import { api } from "@/lib/api"
import { Block } from "./connection-bits"
import { BASE, KEY, useMessages, useWrite } from "./connection-words"
import type { MessageKind, MessageSettings } from "./types"

const path = (kind: MessageKind, rest = "") => `${BASE}/messages/${kind}${rest}`

/** A change here answers with the settings as they stand, shown at once. */
function useChange<V>(fn: (v: V) => Promise<MessageSettings>, inline?: boolean) {
  const qc = useQueryClient()
  return useWrite(fn, (r) => qc.setQueryData([...KEY, "messages"], r), inline)
}

/** The drawer of Messages: what the person gets, and for an admin who gets what is sent to admins. */
export function ConnectionMessages() {
  const q = useMessages()
  return (
    <QueryState query={q} className="p-5" skeleton={<div className="p-5"><Rows n={3} /></div>}>
      {(d) => (
        <div className="flex flex-1 flex-col">
          <PanelHead icon={<Bell className="size-5" />} title="Messages" />
          <Mine d={d} />
          {d.who && <Who d={d} />}
        </div>
      )}
    </QueryState>
  )
}

function Mine({ d }: { d: MessageSettings }) {
  const set = useChange(({ kind, on }: { kind: MessageKind; on: boolean }) => api.put<MessageSettings>(path(kind), { on }))
  return (
    <Block title="Sent to you">
      <ul className="-mx-2 divide-y">
        {d.mine.filter((m) => m.shown).map((m) => {
          const on = set.isPending && set.variables?.kind === m.kind ? set.variables.on : m.on
          return (
            <li key={m.kind}>
              <label className="flex min-h-10 items-center justify-between gap-3 px-2 py-1 text-sm">
                <span className="min-w-0">{m.label}</span>
                <Switch checked={on} disabled={set.isPending} onCheckedChange={(v) => set.mutate({ kind: m.kind, on: v })} aria-label={m.label} />
              </label>
            </li>
          )
        })}
      </ul>
    </Block>
  )
}

function Who({ d }: { d: MessageSettings }) {
  return (
    <Block title="Sent to admins">
      <ul className="-mx-2 divide-y">
        {d.who?.map((row) => <Row key={row.kind} row={row} />)}
      </ul>
    </Block>
  )
}

function Row({ row }: { row: NonNullable<MessageSettings["who"]>[number] }) {
  const [text, setText] = useState("")
  const found = useQuery({
    queryKey: [...KEY, "messages", row.kind, "admins", text], queryFn: () => api.get<{ id: string; name: string }[]>(path(row.kind, `/admins?q=${encodeURIComponent(text)}`)), placeholderData: (p) => p,
  })
  const set = useChange(({ id, on }: { id: string; on: boolean }) => {
    const person = path(row.kind, `/people/${id}`)
    return on ? api.put<MessageSettings>(person, {}) : api.del<MessageSettings>(person)
  }, true)
  const icon = <User className="size-3.5" />
  const items = new Map<string, PickItem>(row.people.map((p) => [p.id, { id: p.id, label: p.name, icon, node: <>{icon}<span className="truncate">{p.name}</span>{p.off && <span className="text-muted-foreground">Off</span>}</> }]))
  for (const a of found.data ?? []) if (!items.has(a.id)) items.set(a.id, { id: a.id, label: a.name, icon })
  return (
    <li className="space-y-1.5 px-2 py-2.5 text-sm">
      <div>{row.label}</div>
      <div className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1.5">
        {row.people.length === 0 && <span className="text-faint">Nobody</span>}
        <MultiPicker
          items={[...items.values()]} value={row.people.map((p) => p.id)} disabled={set.isPending} placeholder="Search admins" onSearch={setText}
          onAdd={(id) => set.mutate({ id, on: true })} onRemove={(id) => set.mutate({ id, on: false })}
        />
      </div>
      {set.error && <p role="alert" className="text-xs text-destructive">{set.error.message}</p>}
    </li>
  )
}
