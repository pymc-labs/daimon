import { useState } from "react"
import { Users } from "lucide-react"
import { MultiPicker } from "@/components/picker"
import { SettingsList, type SettingsRow } from "@/components/settings"
import { Switch } from "@/components/ui/switch"
import { useDebounced, usePeopleSearch } from "@/lib/hooks"
import type { Access as AccessState, SelfHostedModels as ModelsState, SettingsPatch } from "./types"

type Save = (patch: SettingsPatch) => void

const EVERYONE = "everyone"

/** Who may start turns. */
export function Access({ access, save, disabled }: { access: AccessState; save: Save; disabled?: boolean }) {
  const listed = access.people
  const ids = (listed ?? []).map((p) => p.id)
  const [text, setText] = useState("")
  const term = useDebounced(text.trim(), 200)
  const found = usePeopleSearch(term)
  const known = new Map([...(found.data ?? []), ...(listed ?? [])].map((p) => [p.id, p.name]))
  const items = [{ id: EVERYONE, label: "Everyone", icon: <Users className="size-3.5 text-muted-foreground" /> }, ...[...known].map(([id, label]) => ({ id, label }))]
  const lastOne = listed?.length === 1 && access.others === 0
  const rows: SettingsRow[] = [{
    key: "invokers", label: "Who can use the agents",
    control: (
      <>
        <MultiPicker
          items={items} value={listed ? ids : [EVERYONE]} onSearch={setText} locked={listed ? (lastOne ? ids : []) : [EVERYONE]} placeholder="Find a person" unknown="Unknown person" disabled={disabled}
          onAdd={(id) => save({ invokers: id === EVERYONE ? { everyone: true, people: [] } : { everyone: false, people: [...ids, id] } })}
          onRemove={(id) => save({ invokers: { everyone: false, people: ids.filter((i) => i !== id) } })}
        />
        {listed && access.others > 0 && <span className="text-muted-foreground">{access.others} more from chat</span>}
      </>
    ),
  }]
  return <SettingsList title="Access" rows={rows} />
}

/** Which of the harness's models the workspace offers: all of them, or a searchable pick.
 * The list is the admin's own: a `*` pattern set elsewhere stays one entry. */
export function SelfHostedModels({ models, save, disabled }: { models: ModelsState; save: Save; disabled?: boolean }) {
  const { allowed } = models
  const ids = allowed ?? []
  const listed = new Set(models.models.map((m) => m.id))
  const patterns = ids.filter((id) => !listed.has(id)).map((id) => ({ id, label: id }))
  const rows: SettingsRow[] = [{
    key: "all", label: "All models",
    control: <Switch aria-label="All models" disabled={disabled} checked={allowed === null} onCheckedChange={(v) => save({ selfhosted_models: v ? "all" : models.models.map((m) => m.id) })} />,
  }]
  if (allowed) rows.push({
    key: "picked", label: "Models to offer",
    control: (
      <MultiPicker
        items={[...models.models.map((m) => ({ id: m.id, label: m.label, icon: <span className="text-xs text-faint">{m.group}</span> })), ...patterns]}
        value={ids} locked={ids.length === 1 ? ids : []} placeholder="Search models" unknown="Unknown model" addLabel="Add model" disabled={disabled}
        onAdd={(id) => save({ selfhosted_models: [...ids, id] })}
        onRemove={(id) => save({ selfhosted_models: ids.filter((i) => i !== id) })}
      />
    ),
  })
  return <SettingsList title="Self-hosted models" rows={rows} />
}
