import { useQuery } from "@tanstack/react-query"
import { Plug } from "lucide-react"
import { useState } from "react"
import { Link } from "react-router"

import { Empty } from "@/components/filters"
import { PanelHead, PanelSection } from "@/components/panel"
import { QueryState, Rows } from "@/components/QueryState"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { ApiError, api } from "@/lib/api"
import { BASE, KEY, linkTab, useRefresh, useWrite } from "./connection-words"
import type { Asked } from "./types"

/** The reader's own request from a web chat, which shows no card: one press, and the chat goes on. */
export function RequestPanel({ id }: { id: string }) {
  const path = `${BASE}/asked/${id}`
  const q = useQuery({ queryKey: [...KEY, "asked", id], queryFn: () => api.get<Asked>(path), refetchOnWindowFocus: true })
  if (q.error instanceof ApiError && q.error.status === 404) return <Empty className="p-5">{q.error.message}</Empty>
  return <QueryState query={q} className="p-5" skeleton={<div className="p-5"><Rows n={3} /></div>}>{(asked) => <Body path={path} asked={asked} />}</QueryState>
}

function Body({ path, asked: a }: { path: string; asked: Asked }) {
  const [key, setKey] = useState("")
  const refresh = useRefresh()
  const press = useWrite((body: { key?: string }) => api.post<{ link: string | null }>(path, body), undefined, true)
  const wantsKey = a.needs === "key"
  const submit = (e: React.FormEvent) => {
    e.preventDefault()
    const go = a.needs === "sign_in" ? linkTab() : undefined
    // A refusal may have changed the request too: show it as it stands.
    press.mutate(wantsKey ? { key: key.trim() } : {}, { onSuccess: ({ link }) => { setKey(""); go?.(link) }, onError: () => { go?.(null); void refresh() } })
  }
  return (
    <>
      <PanelHead icon={<Plug className="size-4.5" />} title={a.headline} />
      <PanelSection>
        <ul className="space-y-1 text-sm break-words">{a.facts.map((f, i) => <li key={i}>{f}</li>)}</ul>
        {a.button && (
          <form className="mt-4 space-y-1.5" onSubmit={submit}>
            {wantsKey && <Input type="password" autoComplete="off" autoFocus aria-label="Key" placeholder="Key" value={key} onChange={(e) => setKey(e.target.value)} />}
            <div className="flex justify-end"><Button type="submit" disabled={press.isPending || (wantsKey && !key.trim())}>{wantsKey ? "Save key" : a.button}</Button></div>
          </form>
        )}
        {press.error && <p role="alert" className="mt-2 text-xs text-destructive">{press.error.message}</p>}
        {!a.button && a.chat && <div className="mt-4 flex justify-end"><Button variant="outline" asChild><Link to={`/chat/${a.chat}`}>Back to chat</Link></Button></div>}
      </PanelSection>
    </>
  )
}
