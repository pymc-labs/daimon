import { useQuery } from "@tanstack/react-query"
import { ChevronDown } from "lucide-react"
import { toast } from "sonner"

import { Ago } from "@/components/common"
import { Button } from "@/components/ui/button"
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from "@/components/ui/dropdown-menu"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { api } from "@/lib/api"
import { rowProps, useParam } from "@/lib/filters"
import { Pill } from "../agents/bits"
import { BASE, KEY, SKILLS, useWrite } from "./connection-words"
import { Section } from "./shared"
import type { ConnectionRequest, Decision, RequestKind, SkillsMode } from "./types"

/** Both Approve buttons share one width, so Decline lines up down the column. */
const APPROVE = "w-28"
export const KIND: Record<RequestKind, string> = { share: "Share", changes: "Looser changes", tools: "New tools", skills: "New skills" }

export const useRequests = () => useQuery({ queryKey: [...KEY, "requests"], queryFn: () => api.get<ConnectionRequest[]>(`${BASE}/requests`) })

/** Decline and Approve for one request; the first share offers what happens to skills. */
export function RequestActions({ r }: { r: ConnectionRequest }) {
  // The row goes once the screen refreshes, so the toast comes from the write, not the click.
  const decide = useWrite(
    async (body: Decision) => { await api.post(`${BASE}/requests/${r.id}/decision`, body); return body },
    (body) => toast(body.approve ? "Approved" : "Declined"),
  )
  const send = (body: Decision) => decide.mutate(body)
  return (
    <span className="flex justify-end gap-1.5">
      <Button variant="outline" size="sm" className="w-20" disabled={decide.isPending} onClick={() => send({ approve: false })}>Decline</Button>
      {r.first_share ? <ApproveFirst onApprove={(skills) => send({ approve: true, skills })} disabled={decide.isPending} /> : (
        <Button size="sm" className={APPROVE} disabled={decide.isPending} onClick={() => send({ approve: true })}>Approve</Button>
      )}
    </span>
  )
}

/** What admins decide: shares, looser changes, and the tools and skills Daimon found waiting. */
export function Requests() {
  const [, open] = useParam("connection")
  const rows = useRequests().data ?? []
  if (!rows.length) return null
  return (
    <Section title={`Requests (${rows.length})`}>
      <Table>
        <TableHeader>
          <TableRow className="hover:bg-transparent">
            <TableHead>Request</TableHead><TableHead className="max-sm:hidden">Asked by</TableHead><TableHead className="max-md:hidden">When</TableHead><TableHead className="w-px" />
          </TableRow>
        </TableHeader>
        <TableBody>
          {rows.map((r) => (
            <TableRow key={r.id} {...(r.connection ? rowProps(() => open(r.connection!.id)) : {})}>
              <TableCell>
                <span className="flex flex-col items-start gap-1 sm:flex-row sm:items-center sm:gap-2"><span className="max-w-full truncate font-medium">{(r.connection ?? r.agent)?.name}</span><Pill>{KIND[r.kind]}</Pill></span>
                {r.detail.split("\n").map((line) => <span key={line} className="block max-w-36 text-xs break-words whitespace-normal text-muted-foreground sm:max-w-xl">{line}</span>)}
              </TableCell>
              <TableCell className="text-muted-foreground max-sm:hidden">{r.requested_by?.name ?? "Daimon"}</TableCell>
              <TableCell className="text-muted-foreground max-md:hidden"><Ago iso={r.created_at} /></TableCell>
              <TableCell onClick={(e) => e.stopPropagation()}><RequestActions r={r} /></TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </Section>
  )
}

/** The first share also settles what happens to skills, so Approve offers both. */
function ApproveFirst({ onApprove, disabled }: { onApprove: (skills: SkillsMode) => void; disabled: boolean }) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild><Button size="sm" className={APPROVE} disabled={disabled}>Approve<ChevronDown /></Button></DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="min-w-56">
        {(Object.keys(SKILLS) as SkillsMode[]).map((m) => <DropdownMenuItem key={m} onSelect={() => onApprove(m)}>Skills: {SKILLS[m].toLowerCase()}</DropdownMenuItem>)}
      </DropdownMenuContent>
    </DropdownMenu>
  )
}
