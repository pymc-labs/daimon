import { useState } from "react"
import { Lock, Users } from "lucide-react"
import { MultiPicker } from "@/components/picker"
import { SettingsList, type SettingsRow } from "@/components/settings"
import { Switch } from "@/components/ui/switch"
import { useDebounced, usePeopleSearch } from "@/lib/hooks"
import type { Access as AccessState, Providers as ProvidersState, SettingsPatch } from "./types"

type Save = (patch: SettingsPatch) => void

const EVERYONE = "everyone"
const sw = (label: string, checked: boolean, on: (v: boolean) => void, extra?: { disabled?: boolean }) => (
  <Switch aria-label={label} checked={checked} onCheckedChange={on} {...extra} />
)

/** Who may start turns. */
export function Access({ access, save }: { access: AccessState; save: Save }) {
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
          items={items} value={listed ? ids : [EVERYONE]} onSearch={setText} locked={listed ? (lastOne ? ids : []) : [EVERYONE]} placeholder="Find a person" unknown="Unknown person"
          onAdd={(id) => save({ invokers: id === EVERYONE ? { everyone: true, people: [] } : { everyone: false, people: [...ids, id] } })}
          onRemove={(id) => save({ invokers: { everyone: false, people: ids.filter((i) => i !== id) } })}
        />
        {listed && access.others > 0 && <span className="text-muted-foreground">{access.others} more from chat</span>}
      </>
    ),
  }]
  return <SettingsList title="Access" rows={rows} />
}

/** Which providers this workspace may use. Anthropic is always on. */
export function Providers({ providers, save }: { providers: ProvidersState; save: Save }) {
  const toggle = (id: string, on: boolean) =>
    save({ providers: on ? [...providers.allowed, id] : providers.allowed.filter((p) => p !== id) })
  return (
    <SettingsList title="Providers" rows={[
      { key: "default", label: "Use the default providers", control: sw("Use the default providers", providers.followed, (v) => save({ providers: v ? "default" : providers.allowed })) },
      ...providers.offered.map((p) => ({
        key: p.id, label: p.label,
        control: p.id === "anthropic"
          ? <Lock className="size-4 text-faint" aria-label="Always on" />
          : sw(p.label, providers.allowed.includes(p.id), (v) => toggle(p.id, v), { disabled: providers.followed }),
      })),
      ...(providers.selfhosted ? [{ key: "selfhosted-models", label: "Self-hosted models", control: <SelfHostedModels models={providers.selfhosted} save={save} /> }] : []),
    ]} />
  )
}

/** Which of the harness's models the workspace offers: all of them, or a searchable pick.
 * The list is the admin's own: a `*` pattern set elsewhere stays one entry. */
function SelfHostedModels({ models, save }: { models: NonNullable<ProvidersState["selfhosted"]>; save: Save }) {
  const { allowed } = models
  const ids = allowed ?? []
  const listed = new Set(models.models.map((m) => m.id))
  const patterns = ids.filter((id) => !listed.has(id)).map((id) => ({ id, label: id }))
  return (
    <>
      <label className="flex items-center gap-2 text-sm">
        {sw("All models", allowed === null, (v) => save({ selfhosted_models: v ? "all" : models.models.map((m) => m.id) }))}
        All models
      </label>
      {allowed && (
        <MultiPicker
          items={[...models.models.map((m) => ({ id: m.id, label: m.label, icon: <span className="text-xs text-faint">{m.group}</span> })), ...patterns]}
          value={ids} locked={ids.length === 1 ? ids : []} placeholder="Search models" unknown="Unknown model" addLabel="Add model"
          onAdd={(id) => save({ selfhosted_models: [...ids, id] })}
          onRemove={(id) => save({ selfhosted_models: ids.filter((i) => i !== id) })}
        />
      )}
    </>
  )
}
