import { Trash2 } from "lucide-react"
import { useState } from "react"

import { Ago, Mono } from "@/components/common"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { useConfirm } from "@/lib/confirm"
import { NotSupported } from "../bits"
import { Section, type Props } from "../inspector/parts"
import { NOTHING } from "../unsupported"
import { useAgentKeys, useAgentKeyWrites, useKeySpaces } from "./api"

const WHO = "Who can use this key"

/** The names of the agent's stored keys, and a form that only writes. With Spaces on, a person in two or more Spaces chooses who can use a key, with no default, and sees which Space holds each copy; a replace names the copy it replaces. */
export function KeysPanel({ agent, unsupported = NOTHING }: Props) {
  const lost = unsupported.capabilities.has("vaults")
  const confirm = useConfirm()
  const keys = useAgentKeys(agent.id, agent.can_view_details)
  const spaces = useKeySpaces(agent.id, agent.can_view_details)
  const writes = useAgentKeyWrites(agent.id)
  const [name, setName] = useState("")
  const [value, setValue] = useState("")
  const [space, setSpace] = useState("")
  const choices = spaces.data ?? []
  const choose = choices.length > 1
  const current = (keys.data ?? []).find((k) => k.key === name.trim() && (!choose || k.space === space))
  const held = current !== undefined
  const locked = current?.can_change === false
  const ready = name.trim() !== "" && value.trim() !== "" && (!choose || space !== "") && !locked

  const submit = async () => {
    const key = name.trim()
    const ok = await confirm({ title: `${held ? "Replace" : "Add"} ${key}?`, action: held ? "Replace" : "Add", destructive: held })
    if (!ok) return
    writes.save.mutate({ key, value, space: choose ? space : undefined, version: current?.version }, { onSuccess: () => { setName(""); setValue(""); setSpace("") } })
  }
  const remove = async (key: string, version?: string) => {
    if (await confirm({ title: `Remove ${key}?`, action: "Remove", destructive: true })) writes.remove.mutate({ key, version })
  }

  return (
    <>
      <Section title="Keys">
        {keys.isError ? <div className="text-sm text-muted-foreground">{keys.error.message}</div> : !keys.data?.length ? (
          <div className="text-sm text-muted-foreground">{keys.isPending ? "Loading" : "None"}</div>
        ) : (
          <div className="-my-1">
            {keys.data.map((k) => (
              <div key={`${k.key}@${k.version ?? ""}`} className="py-1 text-sm">
                <div className="flex h-7 items-center gap-2">
                  <Mono className="truncate">{k.key}</Mono>
                  {choose && k.space_label && <span className="truncate text-xs text-muted-foreground">{k.space_label}</span>}
                  <Ago iso={k.updated_at} className="ml-auto text-xs text-muted-foreground" />
                  {k.can_change !== false && (
                    <Button variant="ghost" size="icon-sm" aria-label={choose && k.space_label ? `Remove ${k.key}, ${k.space_label}` : `Remove ${k.key}`} disabled={writes.remove.isPending} onClick={() => void remove(k.key, k.version)}>
                      <Trash2 />
                    </Button>
                  )}
                </div>
                {k.note && <div className="text-xs text-muted-foreground">{k.note}</div>}
              </div>
            ))}
          </div>
        )}
      </Section>
      <Section title="Add a key" action={lost && <NotSupported />}>
        <form className="space-y-2" autoComplete="off" onSubmit={(e) => { e.preventDefault(); if (ready) void submit() }}>
          <Input aria-label="Name" placeholder="Name" value={name} onChange={(e) => setName(e.target.value)} spellCheck={false} autoCapitalize="characters" className="h-8 font-mono text-[12.5px]" />
          <Input aria-label="Value" placeholder="Value" type="password" value={value} onChange={(e) => setValue(e.target.value)} autoComplete="new-password" spellCheck={false} className="h-8 font-mono text-[12.5px]" />
          {choose && (
            <Select value={space} onValueChange={setSpace}>
              <SelectTrigger size="sm" className="w-full" aria-label={WHO}><SelectValue placeholder={WHO} /></SelectTrigger>
              <SelectContent>{choices.map((c) => <SelectItem key={c.id} value={c.id}>{c.label}</SelectItem>)}</SelectContent>
            </Select>
          )}
          <Button type="submit" variant="outline" size="sm" disabled={!ready || lost || writes.save.isPending}>{held ? "Replace" : "Add"}</Button>
        </form>
      </Section>
    </>
  )
}
