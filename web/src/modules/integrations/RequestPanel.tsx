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
import type { Asked, AskedButton } from "./types"

/** The reader's own request from a web chat, which shows no card: one press, or a press and a key, and the chat goes on. */
export function RequestPanel({ id }: { id: string }) {
  const path = `${BASE}/asked/${id}`
  const q = useQuery({ queryKey: [...KEY, "asked", id], queryFn: () => api.get<Asked>(path), refetchOnWindowFocus: true })
  if (q.error instanceof ApiError && q.error.status === 404) return <Empty className="p-5">{q.error.message}</Empty>
  return <QueryState query={q} className="p-5" skeleton={<div className="p-5"><Rows n={3} /></div>}>{(asked) => <Body path={path} asked={asked} />}</QueryState>
}

function Body({ path, asked: a }: { path: string; asked: Asked }) {
  const [key, setKey] = useState("")
  const [picked, setPicked] = useState<AskedButton>()
  const refresh = useRefresh()
  const press = useWrite((body: { choice: string | null; key?: string }) => api.post<{ link: string | null }>(path, body), undefined, true)
  const [only] = a.buttons.length === 1 ? a.buttons : []
  // The key is asked for after the answer it goes with; one answer needs no press of its own.
  const keyFor = a.needs === "key" ? (picked ?? only) : undefined
  const send = (button: AskedButton, value?: string) => {
    const go = a.needs === "sign_in" && button.choice !== "cancel" ? linkTab() : undefined
    // A refusal may have changed the request too: show it as it stands.
    press.mutate({ choice: button.choice, key: value }, { onSuccess: ({ link }) => { setKey(""); go?.(link) }, onError: () => { go?.(null); void refresh() } })
  }
  const answer = (button: AskedButton) => (a.needs === "key" && button.choice !== "cancel" ? setPicked(button) : send(button))
  return (
    <>
      <PanelHead icon={<Plug className="size-4.5" />} title={a.headline} />
      <PanelSection>
        <ul className="space-y-1 text-sm break-words">{a.facts.map((f, i) => <li key={i}>{f}</li>)}</ul>
        {a.buttons.length > 0 && (keyFor ? (
          <form className="mt-4 space-y-1.5" onSubmit={(e) => { e.preventDefault(); send(keyFor, key.trim()) }}>
            <Input type="password" autoComplete="off" autoFocus aria-label="Key" placeholder="Key" value={key} onChange={(e) => setKey(e.target.value)} />
            <div className="flex justify-end gap-2">
              {!only && <Button type="button" variant="ghost" disabled={press.isPending} onClick={() => setPicked(undefined)}>Back</Button>}
              <Button type="submit" disabled={press.isPending || !key.trim()}>Save key</Button>
            </div>
          </form>
        ) : (
          <div className="mt-4 flex flex-wrap justify-end gap-2">
            {a.buttons.map((b, i) => <Button key={b.label} variant={i === 0 ? "default" : b.choice === "cancel" ? "ghost" : "outline"} disabled={press.isPending} onClick={() => answer(b)}>{b.label}</Button>).reverse()}
          </div>
        ))}
        {press.error && <p role="alert" className="mt-2 text-xs text-destructive">{press.error.message}</p>}
        {!a.buttons.length && a.chat && <div className="mt-4 flex justify-end"><Button variant="outline" asChild><Link to={`/chat/${a.chat}`}>Back to chat</Link></Button></div>}
      </PanelSection>
    </>
  )
}
