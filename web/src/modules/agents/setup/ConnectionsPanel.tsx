import { Check, Loader2 } from "lucide-react"
import { useState } from "react"
import { Link } from "react-router"

import { QueryState } from "@/components/QueryState"
import { Button } from "@/components/ui/button"
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group"
import { useCan } from "@/lib/hooks"
import { useFeatureSave, useFeatures, useFeatureSchema } from "@/modules/features/api"
import { Locked, Unavailable } from "@/modules/features/Settings"
import { Section, type Props } from "../inspector/parts"
import { CONNECTIONS_KEY } from "../lib"

/** How the agent uses the workspace's connections: On, Ask first or Blocked. On is offered only to a server admin. */
export function ConnectionsPanel({ agent, ro, select }: Props) {
  const can = useCan()
  const place = { agent: agent.id }
  const schema = useFeatureSchema()
  const doc = useFeatures(place)
  const save = useFeatureSave(place)
  const [state, setState] = useState<{ saved?: string; error?: string }>({})
  const spec = schema.data?.find((s) => s.key === CONNECTIONS_KEY)
  const view = doc.data?.features.find((f) => f.key === CONNECTIONS_KEY)
  const label = (v: string) => spec?.values.find((o) => o.value === v)?.label ?? v
  const choose = async (value: string) => {
    if (!view || value === view.value) return
    setState({})
    const own = view.tiers.find((t) => t.tier === "agent")
    const error = await save.run({ key: CONNECTIONS_KEY, tier: "agent", value, locked: false, expected: own?.text ?? "default" })
    setState(error ? { error } : { saved: label(value) })
  }
  const body = () => {
    if (!spec || !view) return null
    if (view.unavailable) return <Unavailable reason={view.unavailable} />
    if (view.locked && view.source !== "agent") return <Locked label={label(view.value)} by="Workspace" />
    // A value the person may not pick is not offered; one already set stays shown.
    const offered = spec.values.filter((o) => o.value !== "on" || doc.data?.server_admin || view.value === "on")
    if (ro) return <span className="text-sm">{label(view.value)}</span>
    return (
      <div className="space-y-2">
        <ToggleGroup type="single" variant="segmented" size="sm" aria-label="Connections" value={view.value} disabled={save.pending} onValueChange={(v) => v && void choose(v)}>
          {offered.map((o) => <ToggleGroupItem key={o.value} value={o.value} disabled={o.value === "on" && !doc.data?.server_admin} className="px-3">{o.label}</ToggleGroupItem>)}
        </ToggleGroup>
        <p role={state.error ? "alert" : "status"} className={state.error ? "text-xs text-destructive" : "flex h-4 items-center gap-1 text-xs text-muted-foreground"}>
          {save.pending ? <><Loader2 className="size-3 animate-spin" />Saving</> : state.error ?? (state.saved && <><Check className="size-3" />Saved as {state.saved}</>)}
        </p>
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
