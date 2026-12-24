import { Plug } from "lucide-react"
import { useState } from "react"
import { toast } from "sonner"

import { PanelHead, PanelSection, SettingRow } from "@/components/panel"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { api } from "@/lib/api"
import { useParam } from "@/lib/filters"
import { BASE, SIGN_IN, useWrite } from "./connection-words"
import type { Connection, NewConnection } from "./types"

type Kind = NewConnection["sign_in"]
const KINDS = (Object.keys(SIGN_IN) as (keyof typeof SIGN_IN)[]).filter((k): k is Kind => k !== "signed")

/** Add a connection; the adder is the only one who can use it until a share is approved. */
export function AddConnection() {
  const [, open] = useParam("connection")
  const [name, setName] = useState("")
  const [url, setUrl] = useState("")
  const [signIn, setSignIn] = useState<Kind>("none")
  const [key, setKey] = useState("")
  const ready = !!name.trim() && !!url.trim() && (signIn !== "key" || !!key.trim())
  const add = useWrite(async () => {
    const body: NewConnection = { name: name.trim(), sign_in: signIn, url: url.trim() }
    const c = await api.post<Connection>(BASE, body)
    if (signIn === "key") await api.put(`${BASE}/${c.id}/key`, { key: key.trim() }).catch(() => toast.error("Added, but the key wasn't saved. Add it again."))
    return c
  }, (c) => { open(c.id); toast("Connection added") }, true)
  return (
    <div className="flex flex-1 flex-col">
      <PanelHead icon={<Plug className="size-5" />} title="New connection" />
      <form className="flex flex-1 flex-col" onSubmit={(e) => { e.preventDefault(); if (ready && !add.isPending) add.mutate() }}>
        <PanelSection>
          <div className="space-y-2.5">
            <SettingRow label="Name"><Input aria-label="Name" className="h-8" maxLength={60} autoFocus value={name} onChange={(e) => setName(e.target.value)} /></SettingRow>
            <SettingRow label="Address"><Input aria-label="Address" type="url" className="h-8 font-mono text-xs" placeholder="https://example.com/mcp" value={url} onChange={(e) => setUrl(e.target.value)} /></SettingRow>
            <SettingRow label="Sign-in">
              <Select value={signIn} onValueChange={(v) => setSignIn(v as Kind)}>
                <SelectTrigger aria-label="Sign-in" className="h-8 w-full"><SelectValue /></SelectTrigger>
                <SelectContent>{KINDS.map((k) => <SelectItem key={k} value={k}>{SIGN_IN[k]}</SelectItem>)}</SelectContent>
              </Select>
            </SettingRow>
            {signIn === "key" && (
              <SettingRow label="Key"><Input aria-label="Key" type="password" autoComplete="off" className="h-8" value={key} onChange={(e) => setKey(e.target.value)} /></SettingRow>
            )}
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
