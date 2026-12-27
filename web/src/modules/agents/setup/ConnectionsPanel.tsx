import { useState } from "react"
import { Link } from "react-router"

import { QueryState } from "@/components/QueryState"
import { Button } from "@/components/ui/button"
import { Switch } from "@/components/ui/switch"
import { useCan } from "@/lib/hooks"
import { useFeatureSave, useFeatures, useFeatureSchema } from "@/modules/features/api"
import { Locked, Unavailable } from "@/modules/features/Settings"
import { Section, type Props } from "../inspector/parts"
import { CONNECTIONS_KEY } from "../lib"

/** One switch: the agent can use what the person asking can use. */
export function ConnectionsPanel({ agent, ro, select }: Props) {
  const can = useCan()
  const place = { agent: agent.id }
  const schema = useFeatureSchema()
  const doc = useFeatures(place)
  const save = useFeatureSave(place)
  const [error, setError] = useState<string>()
  const spec = schema.data?.find((s) => s.key === CONNECTIONS_KEY)
  const view = doc.data?.features.find((f) => f.key === CONNECTIONS_KEY)
  const label = (v: string) => spec?.values.find((o) => o.value === v)?.label ?? v
  const choose = async (on: boolean) => {
    if (!view) return
    setError(undefined)
    const own = view.tiers.find((t) => t.tier === "agent")
    setError(await save.run({ key: CONNECTIONS_KEY, tier: "agent", value: on ? "on" : "off", locked: false, expected: own?.text ?? "default" }) ?? undefined)
  }
  const body = () => {
    if (!spec || !view) return null
    if (view.unavailable) return <Unavailable reason={view.unavailable} />
    if (view.locked && view.source !== "agent") return <Locked label={label(view.value)} by="Workspace" />
    if (ro) return <span className="text-sm">{label(view.value)}</span>
    return (
      <div className="space-y-2">
        <label className="flex min-h-8 items-center justify-between gap-3 text-sm">
          <span>Use connections</span>
          <Switch checked={view.value === "on"} disabled={save.pending} onCheckedChange={(v) => void choose(v)} aria-label="Connections" />
        </label>
        <p className="text-xs text-muted-foreground">The agent can use what the person asking can use.</p>
        {error && <p role="alert" className="text-xs text-destructive">{error}</p>}
      </div>
    )
  }
  return (
    <>
      <Section>
        <QueryState query={schema.data ? doc : schema}>{body}</QueryState>
      </Section>
      <div className="mt-auto flex justify-end gap-2 border-t px-5 py-3 max-sm:[&>*]:flex-1">
        {can("workspace.manage") && <Button variant="outline" size="sm" onClick={() => select("tools")}>Tool rules</Button>}
        {can("connections.use") && <Button variant="outline" size="sm" asChild><Link to="/integrations/connections">Connections page</Link></Button>}
      </div>
    </>
  )
}
