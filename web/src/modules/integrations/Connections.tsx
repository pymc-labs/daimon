import { useQuery } from "@tanstack/react-query"

import { CopyButton, Mono } from "@/components/common"
import { Button } from "@/components/ui/button"
import { Drawer } from "@/components/Drawer"
import { Empty, Facet, FilterBar, SearchInput } from "@/components/filters"
import { QueryState } from "@/components/QueryState"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { api } from "@/lib/api"
import { rowProps, useListParam, useParam } from "@/lib/filters"
import { plural } from "@/lib/format"
import { useCan } from "@/lib/hooks"
import { AddConnection } from "./AddConnection"
import { ConnectionPanel } from "./ConnectionPanel"
import { BASE, CHANGES, KEY, sharedWith, SIGN_IN, STATUS } from "./connection-words"
import { StatusPill } from "./connection-bits"
import { Mcp } from "./Mcp"
import { Requests } from "./Requests"
import { Section } from "./shared"
import type { ConnectionRow, Connections as Data } from "./types"

/** Outside servers of tools, skills and knowledge linked to the workspace, then the servers behind each agent. */
export function Connections() {
  const can = useCan()
  const q = useQuery({ queryKey: KEY, queryFn: () => api.get<Data>(BASE) })
  return (
    <>
      {can("integrations.manage") && q.data && q.data.pending > 0 && <Requests />}
      <Section title="Connections" aside={q.data?.hub_address && <CodingToolAddress address={q.data.hub_address} />}>
        <QueryState query={q}>{(d) => <List d={d} />}</QueryState>
      </Section>
      {can("integrations.view") && <Section title="Agent servers"><Mcp /></Section>}
    </>
  )
}

/** What a person adds to their coding tool to use their connections there. */
function CodingToolAddress({ address }: { address: string }) {
  return <span className="flex items-center gap-1"><span className="shrink-0">Coding tool address</span><Mono className="min-w-0 truncate">{address}</Mono><CopyButton text={address} label="Copy coding tool address" className="size-6 shrink-0" /></span>
}

function List({ d }: { d: Data }) {
  const [search, setSearch] = useParam("find")
  const [status, setStatus] = useListParam("status")
  const [, open] = useParam("connection")
  const needle = (search ?? "").toLowerCase()
  const shown = d.connections.filter((c) => (!needle || `${c.name} ${c.host}`.toLowerCase().includes(needle)) && (!status.length || status.includes(c.status)))
  return (
    <>
      {d.connections.length > 0 && (
        <FilterBar className="px-0 pt-0">
          <SearchInput value={search} onChange={(v) => setSearch(v || null)} className="w-48" />
          <Facet label="Status" value={status} onChange={setStatus} options={Object.entries(STATUS).map(([value, label]) => ({ value, label }))} />
          <span className="ml-auto text-xs text-muted-foreground tabular">{status.length || needle ? `${shown.length} of ${d.connections.length}` : plural(shown.length, "connection")}</span>
        </FilterBar>
      )}
      {!d.connections.length ? (
        <Empty className="flex flex-col items-center gap-3">No connections yet<Button variant="outline" size="sm" onClick={() => open("new")}>Add connection</Button></Empty>
      ) : !shown.length ? <Empty>Nothing matches</Empty> : <Rows rows={shown} onOpen={open} />}
      <Drawer param="connection" title="Connection" ids={d.connections.map((c) => c.id)} unlinked="new">
        {(id) => (id === "new" ? <AddConnection signedServers={d.signed_servers} door={d.door} /> : <ConnectionPanel key={id} id={id} />)}
      </Drawer>
    </>
  )
}

function Rows({ rows, onOpen }: { rows: ConnectionRow[]; onOpen: (id: string) => void }) {
  const can = useCan()
  // Shares are sent only to whoever manages a connection: the person who added it, or an admin.
  const manages = (c: ConnectionRow) => c.mine || can("integrations.manage")
  return (
    <Table>
      <TableHeader>
        <TableRow className="hover:bg-transparent">
          <TableHead>Name</TableHead><TableHead className="max-md:hidden">Sign-in</TableHead><TableHead className="max-sm:hidden">Shared with</TableHead>
          <TableHead className="max-lg:hidden">Changes</TableHead><TableHead className="text-right">Status</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {rows.map((c) => (
          <TableRow key={c.id} {...rowProps(() => onOpen(c.id))}>
            <TableCell className="align-top">
              <div className="font-medium">{c.name}</div>
              <div className="max-w-44 truncate font-mono text-[12px] text-muted-foreground sm:max-w-[320px]">{c.host}</div>
            </TableCell>
            <TableCell className="max-md:hidden">{SIGN_IN[c.sign_in]}</TableCell>
            <TableCell className="max-w-52 truncate max-sm:hidden">{sharedWith(c.shares) ?? (manages(c) && <span className="text-faint">Not shared</span>)}</TableCell>
            <TableCell className="max-lg:hidden">{CHANGES[c.changes]}</TableCell>
            <TableCell className="text-right"><StatusPill status={c.status} /></TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  )
}
