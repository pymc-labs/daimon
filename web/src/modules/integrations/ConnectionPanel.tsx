import { useQuery } from "@tanstack/react-query"
import { ChevronDown, ChevronUp, Pause, Play, Plug, Trash2, TriangleAlert, X } from "lucide-react"
import { useState } from "react"
import { toast } from "sonner"

import { Ago, CopyButton } from "@/components/common"
import { AgentLink } from "@/components/links"
import { PanelHead, PanelSection } from "@/components/panel"
import { Empty } from "@/components/filters"
import { QueryState, Rows } from "@/components/QueryState"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { Switch } from "@/components/ui/switch"
import { ApiError, api } from "@/lib/api"
import { useConfirm } from "@/lib/confirm"
import { useParam } from "@/lib/filters"
import { ENTITY_FALLBACK } from "@/lib/format"
import { cn } from "@/lib/utils"
import { useAgents } from "../agents/api"
import { Pill } from "../agents/bits"
import { BASE, CHANGES, KEY, REQUEST_KIND, SIGN_IN, SKILLS, useRequests, useWrite } from "./connection-words"
import { ShareEditor, StatusPill, WaitingPill } from "./connection-bits"
import { RequestActions } from "./Requests"
import type { Changes, Connection, ConnectionCall, ConnectionSkill, ConnectionTool, Share, ShareBody, SkillsMode, ToolKind } from "./types"

const path = (c: Pick<Connection, "id">, rest = "") => `${BASE}/${c.id}${rest}`
const KIND: Record<ToolKind, string> = { read: "Read", change: "Change" }

/** A titled block of the drawer with room for one control at the title's right. */
function Block({ title, action, children }: { title: string; action?: React.ReactNode; children: React.ReactNode }) {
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
  const reviewing = c.tools.some((t) => t.state === "waiting") || c.skill_list.some((s) => s.state === "waiting")
  const tools = c.tools.filter((t) => !t.instructions)
  const notes = c.tools.filter((t) => t.instructions)
  return (
    <div className="flex flex-1 flex-col">
      <PanelHead
        icon={<Plug className="size-5" />} title={c.name} subtitle={c.host} tags={<StatusPill status={c.status} />}
        actions={(c.paused ? c.can.resume : c.can.edit) && (
          <Button variant="outline" size="sm" disabled={pause.isPending} onClick={() => pause.mutate()}>
            {c.paused ? <><Play />Resume</> : <><Pause />Pause</>}
          </Button>
        )}
        menu={c.can.edit ? [{
          label: "Remove", icon: <Trash2 />, destructive: true, disabled: remove.isPending,
          onSelect: async () => { if (await confirm({ title: `Remove ${c.name}?`, body: "Agents lose it and people stop seeing it.", action: "Remove", destructive: true })) remove.mutate() },
        }] : undefined}
      />
      {c.note && !(c.sign_in === "person" && !c.signed_in) && (
        <div role="status" className="flex items-center gap-2 border-t bg-warning/5 px-5 py-2.5 text-sm text-warning"><TriangleAlert className="size-4 shrink-0" />{c.note}</div>
      )}
      {c.can.review && <PanelRequests c={c} />}
      <PanelSection><Details c={c} /></PanelSection>
      {c.can.edit && <Block title="Shared with"><Shares c={c} /></Block>}
      <Block title="Tools">{tools.length ? <div className="-mx-2 divide-y">{tools.map((t, i) => <Tool key={`${t.name}-${i}`} c={c} t={t} />)}</div> : <None>None yet</None>}</Block>
      {notes.length > 0 && <Block title="Server instructions"><div className="-mx-2 divide-y">{notes.map((t, i) => <Tool key={i} c={c} t={t} />)}</div></Block>}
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
      {c.can.edit && <Agents c={c} />}
      {c.can.review && <Calls c={c} />}
    </div>
  )
}

function Details({ c }: { c: Connection }) {
  const change = useWrite((b: { changes?: Changes; skills?: SkillsMode }) => api.patch(path(c), b))
  const save = (b: { changes?: Changes; skills?: SkillsMode }) => change.mutate(b, {
    onSuccess: () => toast(b.changes && !c.can.review && RANK[b.changes] > RANK[c.changes] ? "Waiting for an admin" : "Saved"),
  })
  return (
    <div className="space-y-1 max-sm:space-y-3">
      {c.url && (
        <Row label="Address">
          <span className="flex min-w-0 items-center gap-1"><span className="min-w-0 break-all font-mono text-xs leading-5">{c.url}</span><CopyButton text={c.url} label="Copy address" className="size-6" /></span>
        </Row>
      )}
      <Row label="Sign-in">{SIGN_IN[c.sign_in]}</Row>
      {c.sign_in === "person" && <Row label="Your sign-in"><SignInRow c={c} /></Row>}
      {c.signed_server && <Row label="Server">{c.signed_server}</Row>}
      <Row label="Changes">
        {c.can.edit ? (
          <span className="flex flex-wrap items-center gap-2">
            <Select value={c.changes} onValueChange={(v) => save({ changes: v as Changes })} disabled={change.isPending}>
              <SelectTrigger size="sm" aria-label="Changes" className="w-44"><SelectValue /></SelectTrigger>
              <SelectContent>{(Object.keys(CHANGES) as Changes[]).map((k) => <SelectItem key={k} value={k}>{CHANGES[k]}</SelectItem>)}</SelectContent>
            </Select>
            {c.requested_changes && <WaitingPill>Waiting: {CHANGES[c.requested_changes]}</WaitingPill>}
          </span>
        ) : CHANGES[c.changes]}
      </Row>
      {c.can.review && (
        <Row label="Skills">
          <Select value={c.skills} onValueChange={(v) => save({ skills: v as SkillsMode })} disabled={change.isPending}>
            <SelectTrigger size="sm" aria-label="Skills" className="w-44"><SelectValue /></SelectTrigger>
            <SelectContent>{(Object.keys(SKILLS) as SkillsMode[]).map((k) => <SelectItem key={k} value={k}>{SKILLS[k]}</SelectItem>)}</SelectContent>
          </Select>
        </Row>
      )}
      {c.sign_in === "key" && c.can.edit && <Row label="Key"><KeyRow c={c} /></Row>}
      <Row label="Added by">{c.mine ? "You" : c.added_by?.name ?? ENTITY_FALLBACK.person}</Row>
    </div>
  )
}
const Row = ({ label, children }: { label: string; children: React.ReactNode }) => (
  <div className="grid min-h-8 grid-cols-[112px_1fr] items-center gap-3 text-sm max-sm:grid-cols-1 max-sm:gap-1">
    <span className="text-muted-foreground">{label}</span><div className="min-w-0 break-words">{children}</div>
  </div>
)
const RANK: Record<Changes, number> = { reads: 0, ask: 1, allowed: 2 }

/** The shared key is write-only: it shows whether one is saved, and takes a new one. */
function KeyRow({ c }: { c: Connection }) {
  const [adding, setAdding] = useState(false)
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

function Shares({ c }: { c: Connection }) {
  const add = useWrite((b: ShareBody) => api.post<Share>(path(c, "/shares"), b), (s) => toast(s.state === "pending" ? "Waiting for an admin" : "Shared"))
  const drop = useWrite((shareId: string) => api.del(path(c, `/shares/${shareId}`)))
  return <ShareEditor shares={c.shares} leaveOut={[c.added_by?.id]} disabled={add.isPending || drop.isPending} onAdd={(b) => add.mutate(b)} onRemove={(s) => drop.mutate(s.id)} />
}

function Tool({ c, t }: { c: Connection; t: ConnectionTool }) {
  const [kind, setKind] = useState<ToolKind>(t.kind ?? t.suggested ?? "read")
  const set = useWrite((b: { kind?: ToolKind; state: "approved" | "off" }) => api.put(path(c, `/tools/${encodeURIComponent(t.name)}`), b))
  const waiting = t.state === "waiting"
  const choose = c.can.review && !t.instructions && (
    <Select value={kind} onValueChange={(v) => { setKind(v as ToolKind); if (!waiting) set.mutate({ kind: v as ToolKind, state: "approved" }) }} disabled={t.state === "off" || set.isPending}>
      <SelectTrigger size="sm" aria-label={`${t.name} kind`} className="w-24"><SelectValue /></SelectTrigger>
      <SelectContent>{(Object.keys(KIND) as ToolKind[]).map((k) => <SelectItem key={k} value={k}>{KIND[k]}</SelectItem>)}</SelectContent>
    </Select>
  )
  return (
    <div className={cn("flex flex-wrap gap-x-3 gap-y-1.5 px-2 py-2", t.instructions ? "items-start" : "items-center", t.state === "off" && "opacity-60")}>
      {t.instructions ? <Notes text={t.description} /> : (
        <div className="min-w-0 flex-1 basis-40">
          <div className="truncate font-mono text-[12.5px] font-medium">{t.name}</div>
          <div className="truncate text-xs text-muted-foreground" title={t.description}>{t.description}</div>
        </div>
      )}
      <div className="ml-auto flex flex-wrap items-center justify-end gap-x-3 gap-y-1.5">
        {waiting && (c.can.review || c.shares.length > 0) && <WaitingPill />}
        {c.can.review ? (
          <>
            {choose}
            {waiting
              ? <Button size="sm" variant="outline" disabled={set.isPending} onClick={() => set.mutate({ kind, state: "approved" })}>Approve</Button>
              : <Switch checked={t.state === "approved"} disabled={set.isPending} aria-label={`${t.name} on`} onCheckedChange={(on) => set.mutate({ kind, state: on ? "approved" : "off" })} />}
          </>
        ) : !t.instructions && (t.kind ?? t.suggested) && <Pill>{KIND[(t.kind ?? t.suggested)!]}</Pill>}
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

function Skill({ c, s }: { c: Connection; s: ConnectionSkill }) {
  const approve = useWrite(() => api.put(path(c, `/skills/${encodeURIComponent(s.uri)}`), { state: "approved" }))
  return (
    <div className="flex min-h-10 flex-wrap items-center gap-x-3 gap-y-1.5 px-2 py-1 text-sm">
      <span className="min-w-0 flex-1 basis-40 truncate">{s.name}</span>
      {s.state === "waiting" && <WaitingPill />}
      {s.state === "waiting" && c.can.review && <Button size="sm" variant="outline" disabled={approve.isPending} onClick={() => approve.mutate()}>Approve</Button>}
    </div>
  )
}

function Agents({ c }: { c: Connection }) {
  const agents = useAgents()
  const give = useWrite((agent_id: string) => api.post(path(c, "/agents"), { agent_id }), () => toast("Given to the agent"))
  const take = useWrite((id: string) => api.del(path(c, `/agents/${id}`)))
  const free = (agents.data ?? []).filter((a) => !c.agents.some((x) => x.id === a.id))
  return (
    <Block
      title="Agents"
      action={!c.paused && free.length > 0 && (
        <Select value="" onValueChange={(v) => give.mutate(v)} disabled={give.isPending}>
          <SelectTrigger size="sm" className="h-7 text-xs" aria-label="Give to an agent"><SelectValue placeholder="Give to an agent" /></SelectTrigger>
          <SelectContent>{free.map((a) => <SelectItem key={a.id} value={a.id}>{a.name}</SelectItem>)}</SelectContent>
        </Select>
      )}
    >
      {!c.agents.length ? <None>None</None> : (
        <ul className="-my-1">
          {c.agents.map((a) => (
            <li key={a.id} className="flex h-9 items-center gap-2 text-sm">
              <AgentLink id={a.id} name={a.name} avatar={a.avatar} />
              <Button variant="ghost" size="icon-sm" className="ml-auto" aria-label={`Take from ${a.name}`} disabled={take.isPending} onClick={() => take.mutate(a.id)}><X /></Button>
            </li>
          ))}
        </ul>
      )}
    </Block>
  )
}

/** The tab opens inside the click, so a pop-up blocker allows it; the link is put in once it is known. */
function SignInRow({ c }: { c: Connection }) {
  const start = useWrite(() => api.post<{ link: string }>(path(c, "/sign-in")))
  const out = useWrite(() => api.del(path(c, "/sign-in")), () => toast("Signed out"))
  const signIn = () => {
    const tab = window.open("", "_blank")
    start.mutate(undefined, {
      onSuccess: ({ link }) => { if (tab) { tab.opener = null; tab.location.href = link } else window.location.assign(link) },
      onError: () => tab?.close(),
    })
  }
  return c.signed_in ? (
    <span className="flex items-center gap-2">Signed in<Button variant="ghost" size="xs" disabled={out.isPending} onClick={() => out.mutate()}>Sign out</Button></span>
  ) : (
    <span className="flex items-center gap-2"><span className="text-muted-foreground">Not signed in</span><Button size="sm" disabled={start.isPending} onClick={signIn}>Sign in</Button></span>
  )
}

/** Requests about this connection, decided without leaving the drawer. */
function PanelRequests({ c }: { c: Connection }) {
  const mine = (useRequests().data ?? []).filter((r) => r.connection?.id === c.id)
  if (!mine.length) return null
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
              <div className="ml-auto max-sm:w-full"><RequestActions r={r} /></div>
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
