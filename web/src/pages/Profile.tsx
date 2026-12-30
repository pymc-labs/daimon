import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query"
import { useId, useState } from "react"
import { useNavigate } from "react-router"
import { toast } from "sonner"

import { Ago } from "@/components/common"
import { BrandIcon } from "@/components/brand"
import { AgentLink } from "@/components/links"
import { QueryState } from "@/components/QueryState"
import { Page } from "@/components/shell/Page"
import { Button } from "@/components/ui/button"
import { Select, SelectContent, SelectGroup, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { useAgents } from "@/modules/agents/api"
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { ApiError, api } from "@/lib/api"
import { useConfirm } from "@/lib/confirm"
import { plural, shortDate } from "@/lib/format"
import { useMe } from "@/lib/hooks"
import { Pill } from "@/modules/agents/bits"
import { clientName } from "@/modules/agents/setup/clients"
import { Notice } from "@/modules/channels/shared"
import { reset } from "@/modules/chat/turns"

type AgentRef = { id: string; name: string }
export type Profile = {
  name: string
  connections: { kind: "microsoft" | "slack" | "connection"; label: string; key: string }[]
  sign_ins: { id: string; provider: string; label: string }[]
  chat_accounts: { platform: string; name: string | null }[]
  keys: { id: string; agent: AgentRef | null; client: string | null; created_at: string; expires_at: string | null; bound: boolean }[]
}
export type DeletePreview = {
  enabled: boolean
  scope: string[]
  held: string[]
  kept: string[]
  account_id: string
  workspace_name: string
  place_label: string
  display_name: string
}

export type DeleteReceipt = { ok: true; receiver_cleanup_queued: boolean; warnings: string[] }

async function readDeletePreview(): Promise<DeletePreview> {
  const p = await api.get<DeletePreview>("/api/profile/delete")
  if (
    !p ||
    typeof p.enabled !== "boolean" ||
    ![p.account_id, p.workspace_name, p.place_label, p.display_name].every(
      (value) => typeof value === "string" && value.trim().length > 0,
    ) ||
    !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(p.account_id) ||
    ![p.scope, p.held, p.kept].every(
      (lines) => Array.isArray(lines) && lines.every((line) => typeof line === "string"),
    )
  ) {
    throw new Error("Incomplete deletion preview")
  }
  return p
}

const KEY = ["profile"]

export function ProfilePage() {
  const q = useQuery({ queryKey: KEY, queryFn: () => api.get<Profile>("/api/profile") })
  return (
    <Page crumbs={[{ label: "Profile" }]}>
      <div className="mx-auto max-w-[760px] space-y-8">
        <QueryState query={q}>{(d) => <Body d={d} />}</QueryState>
      </div>
    </Page>
  )
}

function Section({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <section aria-label={title}>
      <h2 className="mb-3 text-sm font-semibold">{title}</h2>
      <div className="divide-y rounded-lg border">{children}</div>
    </section>
  )
}

const Empty = ({ children }: { children: React.ReactNode }) => <div className="px-4 py-6 text-center text-sm text-muted-foreground">{children}</div>
const Row = ({ children }: { children: React.ReactNode }) => <div className="flex min-h-14 items-center gap-3 px-4 py-3 text-sm">{children}</div>

function Body({ d }: { d: Profile }) {
  const qc = useQueryClient()
  const confirm = useConfirm()
  const agents = useAgents()
  const [forgetAgent, setForgetAgent] = useState("")
  const done = (msg: string) => { void qc.invalidateQueries({ queryKey: KEY }); toast(msg) }
  const forget = useMutation({
    mutationFn: (id: string) => api.post<{ removed: number }>(`/api/profile/memory/${id}/forget`),
    onSuccess: (r) => done(`Forgot ${plural(r.removed, "file")}`),
  })
  const disconnect = useMutation({
    // A sign-in to a connection ends where the connection is managed; a chat account here.
    mutationFn: (c: Profile["connections"][number]) =>
      c.kind === "connection" ? api.del(`/api/integrations/connections/${encodeURIComponent(c.key)}/sign-in`) : api.post("/api/profile/connections/disconnect", { kind: c.kind }),
    onSuccess: () => done("Disconnected"),
  })
  const me = useMe()
  const accounts = me.data?.accounts ?? []
  const platforms = new Set(accounts.map((a) => (a.provider === "microsoft" ? "teams" : a.provider)))
  const chatAccounts = d.chat_accounts.filter((a) => !platforms.has(a.platform))
  const signIns = d.sign_ins.filter((s) => !accounts.some((a) => a.provider === s.provider && a.label === s.label))
  const detach = useMutation({
    mutationFn: (id: string) => api.del(`/api/me/accounts/${id}`),
    onSuccess: () => { void qc.invalidateQueries({ queryKey: ["me"] }); done("Disconnected") },
  })
  const unlink = useMutation({ mutationFn: (id: string) => api.del(`/api/profile/sign-ins/${id}`), onSuccess: () => done("Sign-in removed") })
  const revoke = useMutation({ mutationFn: (id: string) => api.del(`/api/profile/keys/${id}`), onSuccess: () => done("Key revoked") })
  const [deleting, setDeleting] = useState(false)
  const [commitUncertain, setCommitUncertain] = useState(false)
  return (
    <>
      <Section title="Forget notes">
        <Row>
          <span className="min-w-0 flex-1">Clear all your notes with an agent</span>
          <Select value={forgetAgent} onValueChange={setForgetAgent}>
            <SelectTrigger aria-label="Agent"><SelectValue placeholder="Choose agent" /></SelectTrigger>
            <SelectContent><SelectGroup>{agents.data?.map((a) => <SelectItem key={a.id} value={a.id}>{a.name}</SelectItem>)}</SelectGroup></SelectContent>
          </Select>
          <Button variant="ghost" size="sm" disabled={!forgetAgent || forget.isPending} onClick={async () => {
            const agent = agents.data?.find((a) => a.id === forgetAgent)
            if (agent && await confirm({ title: `Forget all your notes with ${agent.name}?`, body: "All of your notes with this agent are deleted.", action: "Forget", destructive: true })) forget.mutate(agent.id)
          }}>Forget</Button>
        </Row>
      </Section>

      {!!(accounts.length || chatAccounts.length || signIns.length) && <Section title="Sign-ins">
        {accounts.map((a) => (
          <Row key={a.id}>
            <BrandIcon brand={a.provider} />
            <span className="min-w-0 flex-1 truncate">{a.provider_label}{a.label && <span className="text-muted-foreground"> {a.label}</span>}</span>
            <span className={`text-xs text-muted-foreground ${a.current ? "" : "hidden sm:inline"}`}>{a.current ? "Signed in" : <>Used <Ago iso={a.last_used} /></>}</span>
            {!a.current && (
              <Button variant="ghost" size="sm" disabled={detach.isPending} aria-label={`Disconnect ${a.provider_label} ${a.label}`} onClick={async () => {
                if (await confirm({ title: `Disconnect ${a.provider_label}?`, action: "Disconnect", destructive: true })) detach.mutate(a.id)
              }}>Disconnect</Button>
            )}
          </Row>
        ))}
        {chatAccounts.map((a) => (
          <Row key={a.platform}>
            <BrandIcon brand={a.platform} />
            <span className="min-w-0 flex-1 truncate">{a.platform[0]!.toUpperCase() + a.platform.slice(1)}{a.name && <span className="text-muted-foreground"> {a.name}</span>}</span>
          </Row>
        ))}
        {signIns.map((s) => (
          <Row key={s.id}>
            <BrandIcon brand={s.provider} />
            <span className="min-w-0 flex-1 truncate">{s.label || s.provider}</span>
            <Pill>Sign-in</Pill>
            <Button variant="ghost" size="sm" disabled={d.sign_ins.length < 2 || unlink.isPending} aria-label={`Remove ${s.label || s.provider}`} onClick={async () => {
              if (await confirm({ title: "Remove this sign-in?", action: "Remove", destructive: true })) unlink.mutate(s.id)
            }}>Remove</Button>
          </Row>
        ))}
      </Section>}

      <Section title="Connected accounts">
        {d.connections.map((c) => (
          <Row key={`${c.kind}:${c.key}`}>
            <span className="min-w-0 flex-1 truncate">{c.label}</span>
            <Button variant="ghost" size="sm" disabled={disconnect.isPending} aria-label={`Disconnect ${c.label}`} onClick={async () => {
              if (await confirm({ title: `Disconnect ${c.label}?`, action: "Disconnect", destructive: true })) disconnect.mutate(c)
            }}>Disconnect</Button>
          </Row>
        ))}
        {!d.connections.length && <Empty>Nothing is connected</Empty>}
      </Section>

      <Section title="Access via MCP">
        {!d.keys.length ? <Empty>No keys</Empty> : d.keys.map((k) => (
          <Row key={k.id}>
            <div className="min-w-0 flex-1">
              <div className="font-medium"><AgentLink id={k.agent?.id ?? null} name={k.agent?.name ?? null} /></div>
              <dl className="mt-0.5 grid grid-cols-[48px_1fr] gap-x-3 text-xs text-muted-foreground">
                <dt>Tool</dt><dd className="text-foreground">{clientName(k.client) ?? "Unknown"}</dd>
                <dt>Made</dt><dd><Ago iso={k.created_at} /></dd>
                {k.expires_at && <><dt>Ends</dt><dd>{shortDate(k.expires_at)}</dd></>}
                {k.bound && <><dt>Kept</dt><dd>To a channel</dd></>}
              </dl>
            </div>
            <Button variant="ghost" size="sm" disabled={revoke.isPending} aria-label={`Revoke key for ${k.agent?.name ?? "agent"}`} onClick={async () => {
              if (await confirm({ title: "Revoke this key?", body: "Anything using it stops working.", action: "Revoke", destructive: true })) revoke.mutate(k.id)
            }}>Revoke</Button>
          </Row>
        ))}
      </Section>

      <Section title="Delete my data">
        <Row>
          <span className="flex-1">Review what will be deleted and what will stay.</span>
          <Button variant="destructive" size="sm" onClick={() => setDeleting(true)}>Delete my data</Button>
        </Row>
        {commitUncertain && (
          <Notice out={{
            error: "I couldn't confirm whether your account was deleted. Please check with the person who runs this service before trying again.",
            notes: [],
          }} />
        )}
      </Section>
      {deleting && <DeleteDialog
        onClose={() => setDeleting(false)}
        onUncertain={() => {
          setCommitUncertain(true)
          setDeleting(false)
        }}
      />}
    </>
  )
}

function DeleteDialog({ onClose, onUncertain }: { onClose: () => void; onUncertain: () => void }) {
  const qc = useQueryClient()
  const navigate = useNavigate()
  const [typed, setTyped] = useState("")
  const opening = useId()
  const preview = useQuery({
    queryKey: ["delete-preview", opening],
    queryFn: readDeletePreview,
    staleTime: "static",
    gcTime: 0,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
  })
  const erase = useMutation({
    mutationFn: (body: { confirm: string; account_id: string }) =>
      api.post<DeleteReceipt>("/api/profile/delete", body),
    onSuccess: ({ receiver_cleanup_queued, warnings }) => {
      qc.clear()
      reset()
      void navigate("/signed-out", { replace: true, state: { receiver_cleanup_queued, warnings } })
    },
    onError: (error) => {
      if (error instanceof ApiError && error.status === 503 && error.code === "delete_commit_uncertain") {
        onUncertain()
        return
      }
      if (
        error instanceof ApiError &&
        error.status === 403 &&
        (error.code === "stale_delete_preview" || error.code === "stale_delete_confirmation")
      ) {
        onClose()
        void qc.resetQueries({ queryKey: KEY, exact: true })
        void qc.invalidateQueries({ queryKey: ["me"], exact: true })
        toast.error(error.code === "stale_delete_confirmation"
          ? "I couldn't verify that this is still your account. Nothing was deleted by this request. Open Delete my data again."
          : "Your workspace or account changed. Nothing was deleted. " +
            "Check your workspace and open Delete my data again.")
        return
      }
      toast.error(error.message)
    },
  })
  const p = preview.data
  const canDelete =
    !!p?.enabled &&
    !preview.isError &&
    !preview.isFetching &&
    !erase.isPending &&
    typed.trim().toLowerCase() === p.display_name.trim().toLowerCase()
  return (
    <Dialog open onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="max-h-[90dvh] overflow-y-auto sm:max-w-md">
        <DialogHeader><DialogTitle>Delete my data</DialogTitle></DialogHeader>
        <QueryState query={preview}>{(d) => (
          <div className="flex min-w-0 flex-col gap-4 text-sm">
            {d.scope.map((line) => <p key={line}>{line}</p>)}
            <div>
              <div className="mb-1 font-medium">Deleted</div>
              <ul className="list-disc space-y-0.5 pl-5">{d.held.length ? d.held.map((h) => <li key={h}>{h}</li>) : <li>Nothing listed</li>}</ul>
            </div>
            {d.kept.length > 0 && (
              <div>
                <div className="mb-1 font-medium">Kept</div>
                <ul className="list-disc space-y-0.5 pl-5">{d.kept.map((h) => <li key={h}>{h}</li>)}</ul>
              </div>
            )}
            <div className="flex min-w-0 flex-col gap-1.5">
              <p id="delete-account" className="font-semibold [overflow-wrap:anywhere]">
                Your account in {d.workspace_name} ({d.place_label})
              </p>
              {d.enabled ? (
                <>
                  <Label htmlFor="confirm-name" className="[overflow-wrap:anywhere]">
                    Type {d.display_name} to confirm
                  </Label>
                  <Input
                    id="confirm-name"
                    aria-describedby="delete-account"
                    autoComplete="off"
                    value={typed}
                    onChange={(e) => setTyped(e.target.value)}
                  />
                </>
              ) : <p className="text-muted-foreground">Deleting is paused. Ask an admin.</p>}
            </div>
          </div>
        )}</QueryState>
        <DialogFooter>
          <Button variant="outline" onClick={onClose}>Cancel</Button>
          <Button
            variant="destructive"
            disabled={!canDelete}
            onClick={() => {
              if (canDelete && p) {
                erase.mutate({ confirm: typed, account_id: p.account_id })
              }
            }}
          >Delete</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
