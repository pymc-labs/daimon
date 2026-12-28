import { useState } from "react"

import { Checkbox } from "@/components/ui/checkbox"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { held, hostName } from "../lib"
import type { HostRule, ModelHost } from "../types"
import { Field } from "./parts"

type Mode = "any" | "no_data" | "chosen"

/** Who may run a self-hosted model. Hidden where it can't be chosen, unless a rule is set. */
export function HostsField({ rule, hosts, ro, onChange }: { rule?: HostRule; hosts: ModelHost[]; ro: boolean; onChange: (rule: HostRule) => void }) {
  const only = rule?.only ?? []
  const noData = rule?.no_retention ?? false
  const [choosing, setChoosing] = useState(false)
  if (!hosts.length && !held(rule)) return null
  const mode: Mode = only.length || choosing ? "chosen" : noData ? "no_data" : "any"
  const pick = (next: Mode) => {
    setChoosing(next === "chosen")
    if (next !== "chosen") onChange({ no_retention: next === "no_data", only: [] })
  }
  const missing = only.filter((slug) => !hosts.some((h) => h.slug === slug))
  const rows: ModelHost[] = [...hosts, ...missing.map((slug) => ({ slug, name: hostName(slug), no_retention: false }))]
  const toggle = (slug: string, on: boolean) => {
    const next = on ? [...only, slug] : only.filter((x) => x !== slug)
    // Unticking the last name must not quietly let every host in.
    if (next.length) onChange({ no_retention: noData, only: next })
  }
  return (
    <Field label="Who may run it">
      <div className="space-y-2">
        <Select value={mode} disabled={ro} onValueChange={(v) => pick(v as Mode)}>
          <SelectTrigger size="sm" aria-label="Who may run it"><SelectValue /></SelectTrigger>
          <SelectContent>
            <SelectItem value="any">Any host</SelectItem>
            <SelectItem value="no_data" disabled={!hosts.some((h) => h.no_retention)}>Only hosts that keep no data</SelectItem>
            <SelectItem value="chosen">Choose hosts</SelectItem>
          </SelectContent>
        </Select>
        {mode === "chosen" && (
          <div role="group" aria-label="Hosts" className="max-h-56 space-y-1 overflow-y-auto rounded-lg border p-2">
            {rows.map((h) => (
              <label key={h.slug} className="flex min-h-7 items-center gap-2 text-sm">
                <Checkbox checked={only.includes(h.slug)} disabled={ro || (only.length === 1 && only[0] === h.slug)} onCheckedChange={(v) => toggle(h.slug, v === true)} />
                <span>{h.name}</span>
                <span className="ml-auto text-xs text-muted-foreground">{missing.includes(h.slug) ? "doesn't run this model" : h.no_retention && "keeps no data"}</span>
              </label>
            ))}
          </div>
        )}
        {mode === "chosen" && !only.length && <p className="text-xs text-muted-foreground">Pick at least one</p>}
        {only.length > 0 && (
          <label className="flex items-center gap-2 text-sm">
            <Checkbox checked={noData} disabled={ro} onCheckedChange={(v) => onChange({ no_retention: v === true, only })} />
            Only while they keep no data
          </label>
        )}
      </div>
    </Field>
  )
}
