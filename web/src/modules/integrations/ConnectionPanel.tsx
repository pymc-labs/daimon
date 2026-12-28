import { useQuery } from "@tanstack/react-query"
import { Pause, Play, Plug, Trash2, TriangleAlert } from "lucide-react"
import { useState } from "react"
import { toast } from "sonner"

import { Ago, CopyButton } from "@/components/common"
import { AgentLink } from "@/components/links"
import { PanelHead, PanelSection } from "@/components/panel"
import { Empty } from "@/components/filters"
import { QueryState, Rows } from "@/components/QueryState"
import { MultiPicker } from "@/components/picker"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Switch } from "@/components/ui/switch"
import { ApiError, api } from "@/lib/api"
import { useConfirm } from "@/lib/confirm"
import { useParam } from "@/lib/filters"
import { cn } from "@/lib/utils"
import { Pill } from "../agents/bits"
import { BASE, KEY, SIGN_IN, linkTab, useWrite } from "./connection-words"
import { Block, ShareEditor, StatusPill } from "./connection-bits"
import { ConnectionTools } from "./ConnectionTools"
import type { Connection, ConnectionCall, Ref, Share, ShareBody } from "./types"

const path = (c: Pick<Connection, "id">, rest = "") => `${BASE}/${c.id}${rest}`

const None = ({ children }: { children: React.ReactNode }) => <div className="text-sm text-faint">{children}</div>

export function ConnectionPanel({ id }: { id: string }) {
  const q = useQuery({ queryKey: [...KEY, id], queryFn: () => api.get<Connection>(`${BASE}/${id}`), refetchOnWindowFocus: true })
  // A connection that is gone cannot come back: say so, with no Retry.
  if (q.error instanceof ApiError && q.error.status === 404) return <Empty className="p-5">{q.error.message}</Empty>
  return <QueryState query={q} className="p-5" skeleton={<div className="p-5"><Rows n={3} /></div>}>{(c) => <Body c={c} />}</QueryState>
}

function Body({ c }: { c: Connection }) {
  const confirm = useConfirm()
  const [, open] = useParam("connection")
  const pause = useWrite(() => api.post(path(c, c.paused ? "/resume" : "/pause")), () => toast(c.paused ? "Resumed" : "Paused"))
  const remove = useWrite(() => api.del(path(c)), () => { open(null); toast("Connection removed") })
  const gone = c.status === "withdrawn"
  const note = c.sign_in === "person" && !c.signed_in ? null : c.note
  return (
    <div className="flex flex-1 flex-col">
      <PanelHead
        icon={<Plug className="size-5" />} title={c.name} subtitle={c.host} tags={note && c.status === "ready" ? undefined : <StatusPill status={c.status} />}
        actions={!gone && (c.paused ? c.can.resume : c.can.edit) && (
          <Button variant="outline" size="sm" disabled={pause.isPending} onClick={() => pause.mutate()}>
            {c.paused ? <><Play />Resume</> : <><Pause />Pause</>}
          </Button>
        )}
        menu={c.can.remove ? [{
          label: "Remove", icon: <Trash2 />, destructive: true, disabled: remove.isPending,
          onSelect: async () => { if (await confirm({ title: `Remove ${c.name}?`, body: "People and agents can no longer use it.", action: "Remove", destructive: true })) remove.mutate() },
        }] : undefined}
      />
      {note && (
        <div role="status" className="flex items-center gap-2 border-t bg-warning/5 px-5 py-2.5 text-sm text-warning"><TriangleAlert className="size-4 shrink-0" />{note}</div>
      )}
      {gone ? (
        <div role="status" className="flex items-center gap-2 border-t px-5 py-2.5 text-sm text-muted-foreground">{c.name} is not set up any more. Ask whoever runs Daimon.</div>
      ) : <Open c={c} />}
      {!gone && <Yes c={c} />}
    </div>
  )
}

/** The reader's own yes, bottom right: "Use it" before it, "You allowed it" with Stop after. A sign-in is its own yes. */
function Yes({ c }: { c: Connection }) {
  const use = useWrite(() => api.post(path(c, "/approval")), () => toast("You can use it now"))
  const stop = useWrite(() => api.del(path(c, "/approval")), () => toast("Stopped"))
  const ask = c.needs_yes && c.sign_in !== "person"
  if (!ask && !c.can.stop) return null
  return (
    <div className="sticky bottom-0 mt-auto flex items-center justify-end gap-3 border-t bg-popover px-5 py-3 max-sm:[&>button]:flex-1">
      <span className="mr-auto min-w-0 truncate text-sm text-muted-foreground">{ask ? (c.shared_by ? `Shared by ${c.shared_by}` : "Shared with you") : "You allowed it"}</span>
      {ask ? <Button disabled={use.isPending} onClick={() => use.mutate()}>Use it</Button> : <Button variant="outline" disabled={stop.isPending} onClick={() => stop.mutate()}>Stop</Button>}
    </div>
  )
}

/** Everything a connection that still exists offers; a reader who has not said yes sees none of its tools or skills. */
function Open({ c }: { c: Connection }) {
  const before = c.needs_yes && !c.can.edit
  return (
    <>
      <PanelSection><Details c={c} /></PanelSection>
      {c.can.edit && <Block title="Who can use it"><Shares c={c} /></Block>}
      {c.can.admin && <Preapproved c={c} />}
      {c.can.outside && <Outside c={c} />}
      {c.can.outside && <Where c={c} />}
      {!before && <ConnectionTools c={c} />}
      {c.skill_list.length > 0 && (
        <Block title="Skills"><ul className="space-y-1.5 text-sm">{c.skill_list.map((s) => <li key={s.uri} className="truncate">{s.name}</li>)}</ul></Block>
      )}
      {c.knowledge.length > 0 && (
        <Block title="Knowledge">
          <ul className="space-y-1.5 text-sm">
            {c.knowledge.map((k) => <li key={k.uri} className="flex items-baseline gap-2"><span>{k.name}</span><span className="truncate font-mono text-xs text-faint">{k.uri}</span></li>)}
          </ul>
        </Block>
      )}
      {c.can.admin && <Calls c={c} />}
    </>
  )
}

function Details({ c }: { c: Connection }) {
  return (
    <div className="space-y-1 max-sm:space-y-3">
      {c.url && (
        <Row label="Address">
          <span className="flex min-w-0 items-center gap-1"><span className="min-w-0 break-all font-mono text-xs leading-5">{c.url}</span><CopyButton text={c.url} label="Copy address" className="size-6" /></span>
        </Row>
      )}
      <Row label="Sign-in">{SIGN_IN[c.sign_in]}</Row>
      {c.sign_in === "person" && <Row label="Your sign-in"><SignInRow c={c} /></Row>}
      {c.sign_in === "key" && c.can.edit && <Row label="Key"><KeyRow c={c} /></Row>}
      {c.added_by && !c.needs_yes && <Row label="Added by">{c.mine ? "You" : c.added_by.name}</Row>}
    </div>
  )
}
const Row = ({ label, children }: { label: string; children: React.ReactNode }) => (
  <div className="grid min-h-8 grid-cols-[112px_1fr] items-center gap-3 text-sm max-sm:grid-cols-1 max-sm:gap-1">
    <span className="text-muted-foreground">{label}</span><div className="min-w-0 break-words">{children}</div>
  </div>
)

/** The shared key is write-only: it shows whether one is saved, and takes a new one. */
function KeyRow({ c }: { c: Connection }) {
  // A key is asked for right after the connection is added, in this panel.
  const [adding, setAdding] = useState(!c.has_key)
  const [key, setKey] = useState("")
  const save = useWrite(() => api.put(path(c, "/key"), { key: key.trim() }), () => { setAdding(false); setKey(""); toast("Key saved") }, true)
  if (!adding) {
    return (
      <span className="flex items-center gap-2">
        {c.has_key ? "Saved" : <span className="text-destructive">Missing</span>}
        <Button variant="ghost" size="xs" onClick={() => setAdding(true)}>{c.has_key ? "Replace" : "Add key"}</Button>
      </span>
    )
  }
  return (
    <form className="space-y-1.5" onSubmit={(e) => { e.preventDefault(); if (key.trim()) save.mutate() }}>
      <div className="flex gap-1.5">
        <Input type="password" autoComplete="off" autoFocus aria-label="Key" className="h-8" value={key} onChange={(e) => setKey(e.target.value)} />
        <Button type="button" variant="ghost" onClick={() => { setAdding(false); setKey("") }}>Cancel</Button>
        <Button type="submit" disabled={!key.trim() || save.isPending}>Save</Button>
      </div>
      {save.error && <p role="alert" className="text-xs text-destructive">{save.error.message}</p>}
    </form>
  )
}

/** One switch for people from outside the team, who read in a room they share with it. */
function Outside({ c }: { c: Connection }) {
  const set = useWrite((outside: boolean) => api.put<Connection>(path(c, "/outside"), { outside }), (d) => toast(d.outside ? "Opened to people from outside" : "Closed to people from outside"))
  const on = set.isPending ? (set.variables ?? c.outside) : c.outside
  return (
    <Block title="People from outside">
      <label className="flex min-h-8 items-center justify-between gap-3 text-sm">
        <span className="min-w-0">Anyone who has it can use it in channels people from outside read</span>
        <Switch checked={on} disabled={set.isPending} onCheckedChange={(v) => set.mutate(v)} aria-label="People from outside" />
      </label>
      {c.outside && c.everyone && <p className="text-xs text-muted-foreground">It is shared with everyone, so people from outside can use it too.</p>}
    </Block>
  )
}

/** Anywhere, or only in the channels picked (and their threads). Taking off the last one leaves no channel; only "Anywhere" widens it. */
function Where({ c }: { c: Connection }) {
  const options = useQuery({ queryKey: [...KEY, "channels"], queryFn: () => api.get<Ref[]>(`${BASE}/channels`) })
  const set = useWrite((channels: string[] | null) => api.put<Connection>(path(c, "/channels"), { channels }), (d) => toast(d.only_in === null ? "Works anywhere" : "Kept to the channels you chose"))
  const [picking, setPicking] = useState(false)
  const kept = c.only_in !== null
  const chosen = c.only_in ?? []
  const items = [...(options.data ?? []), ...chosen].filter((ch, i, all) => all.findIndex((x) => x.id === ch.id) === i).map((ch) => ({ id: ch.id, label: ch.name }))
  const ids = chosen.map((ch) => ch.id)
  return (
    <Block title="Where it works">
      <div className="space-y-2 text-sm">
        <div className="flex gap-1.5">
          <Button variant={kept || picking ? "outline" : "secondary"} size="sm" disabled={set.isPending} aria-pressed={!kept && !picking} onClick={() => { setPicking(false); if (kept) set.mutate(null) }}>Anywhere</Button>
          <Button variant={kept || picking ? "secondary" : "outline"} size="sm" disabled={set.isPending} aria-pressed={kept || picking} onClick={() => setPicking(true)}>Only in these channels</Button>
        </div>
        {(kept || picking) && (
          <>
            <MultiPicker items={items} value={ids} disabled={set.isPending} placeholder="Search channels" unknown="Deleted channel" addLabel="Add channel" onAdd={(id) => set.mutate([...ids, id])} onRemove={(id) => set.mutate(ids.filter((x) => x !== id))} />
            {kept && chosen.length === 0 && <p className="text-xs text-muted-foreground">No channel: it works in no channel until you add one or choose Anywhere. Private chats and the web app are not channels.</p>}
          </>
        )}
      </div>
    </Block>
  )
}

/** One switch for an admin: everyone who has it uses it without being asked first. */
function Preapproved({ c }: { c: Connection }) {
  const set = useWrite((preapproved: boolean) => api.put<Connection>(path(c, "/preapproved"), { preapproved }), (d) => toast(d.preapproved ? "Nobody is asked first" : "Each person is asked first"))
  const on = set.isPending ? (set.variables ?? c.preapproved) : c.preapproved
  return (
    <Block title="First use">
      <label className="flex min-h-8 items-center justify-between gap-3 text-sm">
        <span className="min-w-0">Everyone can use it without being asked</span>
        <Switch checked={on} disabled={set.isPending} onCheckedChange={(v) => set.mutate(v)} aria-label="Use without asking" />
      </label>
    </Block>
  )
}

function Shares({ c }: { c: Connection }) {
  const add = useWrite((b: ShareBody) => api.post<Share>(path(c, "/shares"), b), () => toast("Shared"))
  const drop = useWrite((shareId: string) => api.del(path(c, `/shares/${shareId}`)))
  return <ShareEditor shares={c.shares} leaveOut={[c.added_by?.id]} spacesOnly={c.spaces_only} disabled={add.isPending || drop.isPending} onAdd={(b) => add.mutate(b)} onRemove={(s) => drop.mutate(s.id)} />
}

function SignInRow({ c }: { c: Connection }) {
  const start = useWrite(() => api.post<{ link: string }>(path(c, "/sign-in")))
  const out = useWrite(() => api.del(path(c, "/sign-in")), () => toast("Signed out"))
  const signIn = () => {
    const go = linkTab()
    start.mutate(undefined, { onSuccess: ({ link }) => go(link), onError: () => go(null) })
  }
  return c.signed_in ? (
    <span className="flex items-center gap-2">Signed in<Button variant="ghost" size="xs" disabled={out.isPending} onClick={() => out.mutate()}>Sign out</Button></span>
  ) : (
    <span className="flex items-center gap-2"><span className="text-muted-foreground">Not signed in</span><Button size="sm" disabled={start.isPending} onClick={signIn}>Sign in</Button></span>
  )
}

/** Who called what and whether it ran; never what was sent or returned. */
function Calls({ c }: { c: Connection }) {
  const q = useQuery({ queryKey: [...KEY, c.id, "calls"], queryFn: () => api.get<ConnectionCall[]>(`${BASE}/calls?connection=${c.id}`) })
  return (
    <Block title="Calls">
      <QueryState query={q} className="py-2" skeleton={<Rows n={2} />}>
        {(rows) => !rows.length ? <None>None yet</None> : (
          <ul className="-mx-2 divide-y">
            {rows.slice(0, 8).map((x) => (
              <li key={x.id} className="flex items-start gap-x-3 px-2 py-2 text-sm">
                <span className="min-w-0 flex-1">
                  <span className="block truncate font-mono text-[12.5px] font-medium">{x.tool}</span>
                  <span className="flex h-5 min-w-0 items-center gap-1 text-xs text-muted-foreground">
                    {x.agent && <AgentLink id={x.agent.id || null} name={x.agent.name} avatar={x.agent.avatar} className="shrink" />}
                    {x.agent && x.person && <span className="shrink-0">for</span>}
                    {x.person && <span className="truncate">{x.person.name}</span>}
                  </span>
                </span>
                <span className="flex shrink-0 flex-col items-end gap-1">
                  <span className="flex items-center gap-2">
                    <span className="w-16 text-right text-xs text-muted-foreground max-sm:hidden"><Ago iso={x.at} /></span>
                    <span className="flex w-16 justify-end"><Pill className={cn(x.outcome === "refused" && "border-transparent bg-destructive/10 text-destructive")}>{x.outcome === "ran" ? "Ran" : "Refused"}</Pill></span>
                  </span>
                  {x.outcome === "refused" && x.reason && <span className="max-w-44 text-right text-xs text-muted-foreground">{x.reason}</span>}
                </span>
              </li>
            ))}
          </ul>
        )}
      </QueryState>
    </Block>
  )
}
