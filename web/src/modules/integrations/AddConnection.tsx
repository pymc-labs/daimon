import { Plug } from "lucide-react"
import { useState } from "react"
import { toast } from "sonner"

import { PanelHead, PanelSection, SettingRow } from "@/components/panel"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { api } from "@/lib/api"
import { useParam } from "@/lib/filters"
import { BASE, useWrite } from "./connection-words"
import type { Connection, NewConnection } from "./types"

/** Add a connection; the adder is the only one who can use it until a share is approved. The server says how people sign in, and a key is asked for in the panel that opens. */
export function AddConnection() {
  const [, open] = useParam("connection")
  const [name, setName] = useState("")
  const [url, setUrl] = useState("")
  const ready = !!name.trim() && !!url.trim()
  const add = useWrite(() => api.post<Connection>(BASE, { name: name.trim(), url: url.trim() } satisfies NewConnection), (c) => { open(c.id); toast("Connection added") }, true)
  return (
    <div className="flex flex-1 flex-col">
      <PanelHead icon={<Plug className="size-5" />} title="New connection" />
      <form className="flex flex-1 flex-col" onSubmit={(e) => { e.preventDefault(); if (ready && !add.isPending) add.mutate() }}>
        <PanelSection>
          <div className="space-y-2.5">
            <SettingRow label="Name"><Input aria-label="Name" className="h-8" maxLength={60} autoFocus value={name} onChange={(e) => setName(e.target.value)} /></SettingRow>
            <SettingRow label="Address"><Input aria-label="Address" type="url" className="h-8 font-mono text-xs" placeholder="https://example.com/mcp" value={url} onChange={(e) => setUrl(e.target.value)} /></SettingRow>
          </div>
        </PanelSection>
        <div className="sticky bottom-0 mt-auto flex flex-col items-end gap-2 border-t bg-popover px-5 py-3">
          <div className="flex gap-2 max-sm:w-full">
            <Button type="button" variant="ghost" className="max-sm:flex-1" disabled={add.isPending} onClick={() => open(null)}>Cancel</Button>
            <Button type="submit" className="max-sm:flex-1" disabled={!ready || add.isPending}>Add connection</Button>
          </div>
          {add.error && <p role="alert" className="text-xs text-destructive">{add.error.message}</p>}
        </div>
      </form>
    </div>
  )
}
