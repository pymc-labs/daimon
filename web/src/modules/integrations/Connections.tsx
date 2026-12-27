import { useQuery } from "@tanstack/react-query"
import { Bell, Terminal } from "lucide-react"
import { Fragment } from "react"

import { CopyButton, Mono } from "@/components/common"
import { Button } from "@/components/ui/button"
import { Drawer } from "@/components/Drawer"
import { Empty, Facet, FilterBar, SearchInput } from "@/components/filters"
import { QueryState } from "@/components/QueryState"
import { Popover, PopoverContent, PopoverTrigger } from "@/components/ui/popover"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { api } from "@/lib/api"
import { rowProps, useListParam, useParam } from "@/lib/filters"
import { plural } from "@/lib/format"
import { useCan } from "@/lib/hooks"
import { AddConnection } from "./AddConnection"
import { ConnectionMessages } from "./ConnectionMessages"
import { ConnectionPanel } from "./ConnectionPanel"
import { BASE, KEY, sharedWith, SIGN_IN, STATUS, useMessages } from "./connection-words"
import { StatusPill } from "./connection-bits"
import { RequestPanel } from "./RequestPanel"
import { Requests } from "./Requests"
import { Section } from "./shared"
import type { ConnectionRow, Connections as Data } from "./types"

/** Outside servers of tools, skills and knowledge linked to the workspace. */
export function Connections() {
  const can = useCan()
  const q = useQuery({ queryKey: KEY, queryFn: () => api.get<Data>(BASE) })
  const messages = useMessages().data?.available
  const [, openMessages] = useParam("messages")
  const aside = (q.data?.hub_address || messages) && (
    <span className="flex flex-wrap items-center gap-1.5">
      {messages && <Button variant="outline" size="sm" onClick={() => openMessages("open")}><Bell />Messages</Button>}
      {q.data?.hub_address && <CodingToolAddress address={q.data.hub_address} />}
    </span>
  )
  return (
    <>
      {can("integrations.manage") && q.data && q.data.pending > 0 && <Requests />}
      <Section title="Connections" aside={aside}>
        <QueryState query={q}>{(d) => <List d={d} />}</QueryState>
      </Section>
      <Drawer param="messages" title="Messages">{() => <ConnectionMessages />}</Drawer>
      <Drawer param="request" title="Connection">{(id) => <RequestPanel key={id} id={id} />}</Drawer>
    </>
  )
}

/** What a person adds to their coding tool to use their connections there. */
function CodingToolAddress({ address }: { address: string }) {
  const rows = [
    { label: "Coding tool address", copy: "Copy coding tool address", text: address },
    { label: "Claude Code", copy: "Copy Claude Code command", text: `claude mcp add --transport http daimon "${address}"` },
  ]
  return (
    <Popover>
      <PopoverTrigger asChild><Button variant="outline" size="sm"><Terminal />Use from a coding tool</Button></PopoverTrigger>
      <PopoverContent align="end" className="w-[26rem] max-w-[calc(100vw-2rem)] space-y-3">
        {rows.map((r) => (
          <div key={r.label} className="space-y-1">
            <div className="text-xs text-muted-foreground">{r.label}</div>
            <div className="flex items-center gap-1 rounded-md border bg-muted py-1 pr-1 pl-3">
              <Mono className="min-w-0 flex-1 break-words">{r.text.split("/").map((part, i) => <Fragment key={i}>{i > 0 && <>/<wbr /></>}{part}</Fragment>)}</Mono>
              <CopyButton text={r.text} label={r.copy} className="shrink-0" />
            </div>
          </div>
        ))}
      </PopoverContent>
    </Popover>
  )
}

function List({ d }: { d: Data }) {
  const [search, setSearch] = useParam("find")
  const [status, setStatus] = useListParam("status")
  const [space, setSpace] = useListParam("space")
  const [, open] = useParam("connection")
  const needle = (search ?? "").toLowerCase()
  // A Space's view: what its members reach, the connections kept to it and the ones everyone here has.
  const spaces = [...new Map(d.connections.flatMap((c) => c.spaces).map((s) => [s.id, s])).values()]
  const shown = d.connections.filter((c) => (!needle || `${c.name} ${c.host}`.toLowerCase().includes(needle)) && (!status.length || status.includes(c.status)) && (!space.length || c.everyone || c.spaces.some((s) => space.includes(s.id))))
  return (
    <>
      {d.connections.length > 0 && (
        <FilterBar className="px-0 pt-0">
          <SearchInput value={search} onChange={(v) => setSearch(v || null)} className="w-48" />
          <Facet label="Status" value={status} onChange={setStatus} options={Object.entries(STATUS).map(([value, label]) => ({ value, label }))} />
          {spaces.length > 0 && <Facet single label="Space" value={space} onChange={setSpace} options={spaces.map((s) => ({ value: s.id, label: s.name }))} />}
          <span className="ml-auto text-xs text-muted-foreground tabular max-sm:hidden">{status.length || space.length || needle ? `${shown.length} of ${d.connections.length}` : plural(shown.length, "connection")}</span>
        </FilterBar>
      )}
      {!d.connections.length ? (
        <Empty className="flex flex-col items-center gap-3">No connections yet<Button variant="outline" size="sm" onClick={() => open("new")}>Add connection</Button></Empty>
      ) : !shown.length ? <Empty>Nothing matches</Empty> : <Rows rows={shown} onOpen={open} />}
      <Drawer param="connection" title="Connection" ids={d.connections.map((c) => c.id)} unlinked="new">
        {(id) => (id === "new" ? <AddConnection /> : <ConnectionPanel key={id} id={id} />)}
      </Drawer>
    </>
  )
}

function Rows({ rows, onOpen }: { rows: ConnectionRow[]; onOpen: (id: string) => void }) {
  const can = useCan()
  // Shares are sent only to whoever manages a connection: the person who added it, or an admin.
  const manages = (c: ConnectionRow) => c.mine || can("integrations.manage")
  const shares = rows.some(manages)
  return (
    <Table>
      <TableHeader>
        <TableRow className="hover:bg-transparent">
          <TableHead>Name</TableHead><TableHead className="max-md:hidden">Sign-in</TableHead>{shares && <TableHead className="max-sm:hidden">Shared with</TableHead>}
          <TableHead className="text-right">Status</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {rows.map((c) => (
          <TableRow key={c.id} {...rowProps(() => onOpen(c.id))}>
            <TableCell className="align-top">
              <div className="max-w-44 truncate font-medium sm:max-w-[320px]">{c.name}</div>
              <div className="max-w-44 truncate font-mono text-[12px] text-muted-foreground sm:max-w-[320px]">{c.host}</div>
            </TableCell>
            <TableCell className="max-md:hidden">{SIGN_IN[c.sign_in]}</TableCell>
            {shares && <TableCell className="max-w-52 truncate max-sm:hidden">{sharedWith(c.shares) ?? (manages(c) && <span className="text-faint">Not shared</span>)}</TableCell>}
            <TableCell className="text-right"><StatusPill status={c.status} /></TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  )
}
