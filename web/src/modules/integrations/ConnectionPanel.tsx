import { useQuery } from "@tanstack/react-query"
import { Pause, Play, Plug, Trash2, TriangleAlert } from "lucide-react"
import { useState } from "react"
import { toast } from "sonner"

import { Ago, CopyButton } from "@/components/common"
import { AgentLink } from "@/components/links"
import { PanelHead, PanelSection } from "@/components/panel"
import { Empty } from "@/components/filters"
import { QueryState, Rows } from "@/components/QueryState"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Switch } from "@/components/ui/switch"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { ApiError, api } from "@/lib/api"
import { useConfirm } from "@/lib/confirm"
import { useParam } from "@/lib/filters"
import { cn } from "@/lib/utils"
import { Pill } from "../agents/bits"
import { BASE, KEY, REQUEST_KIND, SIGN_IN, SKILLS, linkTab, proposedLevels, seenPanel, seenTools, useRequests, useWrite, type Picked } from "./connection-words"
import { Block, ShareEditor, StatusPill, WaitingPill } from "./connection-bits"
import { ConnectionAgents } from "./ConnectionAgents"
import { ConnectionTools } from "./ConnectionTools"
import { RequestActions } from "./Requests"
import type { Connection, ConnectionCall, ConnectionRequest, ConnectionSkill, Level, Share, ShareBody, SkillsMode } from "./types"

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
        menu={c.can.edit ? [{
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
    </div>
  )
}

/** Everything a connection that still exists offers. */
function Open({ c }: { c: Connection }) {
  const reviewing = c.tools.some((t) => t.level === null) || c.skill_list.some((s) => s.state === "waiting")
  // The levels picked for waiting tools go with whichever Approve is shown: the share's while a first share waits, else the tools'.
  const [picked, setPicked] = useState<Picked>({})
  const shares = (useRequests(c.can.review).data ?? []).filter((r) => r.connection?.id === c.id && r.kind === "share")
  return (
    <>
      {shares.length > 0 && <PanelRequests shares={shares} levels={proposedLevels(c, picked)} seen={seenPanel(c)} />}
      <PanelSection><Details c={c} /></PanelSection>
      {c.can.edit && <Block title="Shared with"><Shares c={c} /></Block>}
      {c.can.outside && c.everyone && <Outside c={c} />}
      <ConnectionAgents id={c.id} />
      <ConnectionTools c={c} picked={picked} onPick={(name: string, k: Level) => setPicked({ ...picked, [name]: k })} sharing={shares.some((r) => r.first_share)} />
      {(c.skill_list.length > 0 || reviewing) && (
        <Block title="Skills">{c.skill_list.length ? <div className="-mx-2 divide-y">{c.skill_list.map((s) => <Skill key={s.uri} c={c} s={s} />)}</div> : <None>None yet</None>}</Block>
      )}
      {c.knowledge.length > 0 && (
        <Block title="Knowledge">
          <ul className="space-y-1.5 text-sm">
            {c.knowledge.map((k) => <li key={k.uri} className="flex items-baseline gap-2"><span>{k.name}</span><span className="truncate font-mono text-xs text-faint">{k.uri}</span></li>)}
          </ul>
        </Block>
      )}
      {c.can.review && <Calls c={c} />}
    </>
  )
}

function Details({ c }: { c: Connection }) {
  const change = useWrite((skills: SkillsMode) => api.patch(path(c), { skills }), () => toast("Saved"))
  return (
    <div className="space-y-1 max-sm:space-y-3">
      {c.url && (
        <Row label="Address">
          <span className="flex min-w-0 items-center gap-1"><span className="min-w-0 break-all font-mono text-xs leading-5">{c.url}</span><CopyButton text={c.url} label="Copy address" className="size-6" /></span>
        </Row>
      )}
      <Row label="Sign-in">{SIGN_IN[c.sign_in]}</Row>
      {c.sign_in === "person" && <Row label="Your sign-in"><SignInRow c={c} /></Row>}
      {c.can.review && (
        <Row label="Skills">
          <Select value={c.skills} onValueChange={(v) => change.mutate(v as SkillsMode)} disabled={change.isPending}>
            <SelectTrigger size="sm" aria-label="Skills" className="w-44"><SelectValue /></SelectTrigger>
            <SelectContent>{(Object.keys(SKILLS) as SkillsMode[]).map((k) => <SelectItem key={k} value={k}>{SKILLS[k]}</SelectItem>)}</SelectContent>
          </Select>
        </Row>
      )}
      {c.sign_in === "key" && c.can.edit && <Row label="Key"><KeyRow c={c} /></Row>}
      {c.added_by && <Row label="Added by">{c.mine ? "You" : c.added_by.name}</Row>}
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
        <span className="min-w-0">Anyone can use it in rooms people from outside read</span>
        <Switch checked={on} disabled={set.isPending} onCheckedChange={(v) => set.mutate(v)} aria-label="People from outside" />
      </label>
    </Block>
  )
}

function Shares({ c }: { c: Connection }) {
  const add = useWrite((b: ShareBody) => api.post<Share>(path(c, "/shares"), { ...b, seen: seenTools(c) }), (s) => toast(s.state === "pending" ? "Waiting for an admin" : "Shared"))
  const drop = useWrite((shareId: string) => api.del(path(c, `/shares/${shareId}`)))
  return <ShareEditor shares={c.shares} leaveOut={[c.added_by?.id]} spacesOnly={c.spaces_only} disabled={add.isPending || drop.isPending} onAdd={(b) => add.mutate(b)} onRemove={(s) => drop.mutate(s.id)} />
}

function Skill({ c, s }: { c: Connection; s: ConnectionSkill }) {
  const approve = useWrite(() => api.put(path(c, `/skills/${encodeURIComponent(s.uri)}`), { state: "approved", digest: s.digest }))
  return (
    <div className="flex min-h-10 flex-wrap items-center gap-x-3 gap-y-1.5 px-2 py-1 text-sm">
      <span className="min-w-0 flex-1 basis-40 truncate">{s.name}</span>
      {s.state === "waiting" && <WaitingPill />}
      {s.state === "waiting" && c.can.review && <Button size="sm" variant="outline" disabled={approve.isPending} onClick={() => approve.mutate()}>Approve</Button>}
    </div>
  )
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

/** Requests to share this connection, decided without leaving the drawer. New tools and skills are approved where they are listed. */
function PanelRequests({ shares: mine, levels, seen }: { shares: ConnectionRequest[]; levels: Picked; seen: string[] }) {
  return (
    <Block title="Requests">
      <div className="-mx-2 divide-y">
        {mine.map((r) => {
          const [first, ...more] = r.detail.split("\n")
          return (
            <div key={r.id} className="flex flex-wrap items-center gap-x-3 gap-y-2 px-2 py-2">
              <div className="min-w-0 flex-1 basis-40 space-y-1">
                <div className="flex items-center gap-2 text-sm"><Pill>{REQUEST_KIND[r.kind]}</Pill><span className="min-w-0 break-words">{first}</span></div>
                {more.map((line) => <div key={line} className="text-xs break-words text-muted-foreground">{line}</div>)}
              </div>
              <div className="ml-auto max-sm:w-full"><RequestActions r={r} levels={levels} seen={seen} /></div>
            </div>
          )
        })}
      </div>
    </Block>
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
