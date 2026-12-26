import { ChevronDown } from "lucide-react"
import { toast } from "sonner"

import { Ago } from "@/components/common"
import { Button } from "@/components/ui/button"
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuLabel, DropdownMenuTrigger } from "@/components/ui/dropdown-menu"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { api } from "@/lib/api"
import { rowProps, useParam } from "@/lib/filters"
import { cn } from "@/lib/utils"
import { Pill } from "../agents/bits"
import { BASE, REQUEST_KIND, SKILLS, useRequests, useWrite } from "./connection-words"
import { Section } from "./shared"
import type { ConnectionRequest, Decision, Level, SkillsMode } from "./types"

/** Both Approve buttons share one width, so Decline lines up down the column. */
const APPROVE = "w-28"

/** Decline and Approve for one request; the first share offers what happens to skills. */
export function RequestActions({ r, levels, seen, className }: { r: ConnectionRequest; levels?: Record<string, Level>; seen?: string[]; className?: string }) {
  // The row goes once the screen refreshes, so the toast comes from the write, not the click.
  const decide = useWrite(
    async (body: Decision) => { await api.post(`${BASE}/requests/${r.id}/decision`, body); return body },
    (body) => toast(body.approve ? "Approved" : "Declined"),
  )
  // What the admin saw goes with the answer: anything that changed since waits for another look. Where the request sits in a panel, that is what the panel shows.
  const send = (body: Decision) => decide.mutate({ ...body, ...(body.approve && { seen: seen ?? r.digests, ...(levels && r.first_share && { levels }) }) })
  return (
    <span className={cn("flex justify-end gap-1.5 max-sm:grid max-sm:grid-cols-2 max-sm:[&>*]:w-auto", className)}>
      <Button variant="outline" size="sm" className="w-20" disabled={decide.isPending} onClick={() => send({ approve: false })}>Decline</Button>
      {r.first_share ? <ApproveFirst onApprove={(skills) => send({ approve: true, skills })} disabled={decide.isPending} /> : (
        <Button size="sm" className={APPROVE} disabled={decide.isPending} onClick={() => send({ approve: true })}>Approve</Button>
      )}
    </span>
  )
}

/** What admins decide: shares, and the tools and skills Daimon found waiting. */
export function Requests() {
  const [, open] = useParam("connection")
  const rows = useRequests().data ?? []
  if (!rows.length) return null
  return (
    <Section title={`Requests (${rows.length})`}>
      <Table>
        <TableHeader>
          <TableRow className="hover:bg-transparent">
            <TableHead>Request</TableHead><TableHead className="max-sm:hidden">Asked by</TableHead><TableHead className="max-md:hidden">When</TableHead><TableHead className="w-px max-sm:hidden" />
          </TableRow>
        </TableHeader>
        <TableBody>
          {rows.map((r) => (
            <TableRow key={r.id} {...(r.connection ? rowProps(() => open(r.connection!.id)) : {})}>
              <TableCell>
                <span className="flex flex-wrap items-center gap-x-2 gap-y-1"><span className="max-w-full truncate font-medium">{(r.connection ?? r.agent)?.name}</span><Pill>{REQUEST_KIND[r.kind]}</Pill></span>
                {r.detail.split("\n").map((line) => <span key={line} className="block max-w-xl text-xs break-words whitespace-normal text-muted-foreground">{line}</span>)}
                <div className="mt-2 sm:hidden" onClick={(e) => e.stopPropagation()}><RequestActions r={r} /></div>
              </TableCell>
              <TableCell className="text-muted-foreground max-sm:hidden">{r.requested_by?.name ?? "Daimon"}</TableCell>
              <TableCell className="text-muted-foreground max-md:hidden"><Ago iso={r.created_at} /></TableCell>
              <TableCell onClick={(e) => e.stopPropagation()} className="max-sm:hidden"><RequestActions r={r} /></TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </Section>
  )
}

/** The first share also settles what happens to skills: Approve takes the default, the chevron picks. */
function ApproveFirst({ onApprove, disabled }: { onApprove: (skills: SkillsMode) => void; disabled: boolean }) {
  return (
    <span className={cn("flex", APPROVE)}>
      <Button size="sm" className="min-w-0 flex-1 rounded-r-none" disabled={disabled} onClick={() => onApprove("review")}>Approve</Button>
      <DropdownMenu>
        <DropdownMenuTrigger asChild>
          <Button size="icon-sm" className="rounded-l-none border-l-primary-foreground/25" aria-label="Skills" disabled={disabled}><ChevronDown /></Button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end" className="min-w-40">
          <DropdownMenuLabel>Skills</DropdownMenuLabel>
          {(Object.keys(SKILLS) as SkillsMode[]).map((m) => <DropdownMenuItem key={m} onSelect={() => onApprove(m)}>{SKILLS[m]}</DropdownMenuItem>)}
        </DropdownMenuContent>
      </DropdownMenu>
    </span>
  )
}
