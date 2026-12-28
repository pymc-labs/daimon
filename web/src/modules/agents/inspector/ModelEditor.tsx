import { useState } from "react"

import { Input } from "@/components/ui/input"
import { Switch } from "@/components/ui/switch"
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group"
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip"
import { byProvider } from "@/lib/providers"
import { cn } from "@/lib/utils"
import { EFFORT_LABEL, priceLine } from "../lib"
import { ModelPreviewPanel } from "../ModelPreviewPanel"
import type { Backend, CatalogModel, Effort } from "../types"
import { HostsField } from "./HostsField"
import { usePendingPreview } from "../usePendingPreview"
import { Field, Section, type Props } from "./parts"

const CLAUDE_EFFORTS: Effort[] = ["low", "medium", "high", "xhigh", "max"]

/** The efforts a model carries: every level on Claude, the profile's own elsewhere. */
const effortsOf = (x: CatalogModel | undefined, backend: Backend): Effort[] =>
  backend === "anthropic" ? CLAUDE_EFFORTS : (x?.efforts ?? [])

/**
 * The effort a model pick keeps. Unset stays unset off Claude, and so does any level on a
 * model with none; Claude's top levels become the provider's highest; another missing
 * level falls to the middle one.
 */
const carriedEffort = (effort: Effort | null, carried: Effort[], backend: Backend): Effort | null => {
  if (effort === null) return backend === "anthropic" ? "high" : null
  if (carried.length === 0) return null
  if (carried.includes(effort)) return effort
  if (effort === "xhigh" || effort === "max") return carried.at(-1)!
  return carried.includes("medium") ? "medium" : carried[0]!
}

export function ModelEditor({ agent, config, catalog, ro, update }: Props) {
  const m = config.model
  const cur = catalog?.models.find((x) => x.id === m.id && x.backend === m.backend)
  const preview = usePendingPreview(agent, m).data
  const efforts = effortsOf(cur, m.backend)
  const noEffort = efforts.length === 0 && "This model has no effort setting"
  const [text, setText] = useState("")
  const q = text.trim().toLowerCase()
  const shown = (catalog?.models ?? []).filter((x) => !q || `${x.label} ${x.id}`.toLowerCase().includes(q))
  const noFast = !cur?.fast && (m.backend === "anthropic" ? "This model has no fast mode" : "Fast mode is Claude only")
  return (
    <>
      <Section title="Model">
        <div className="space-y-4">
          <Input value={text} onChange={(e) => setText(e.target.value)} placeholder="Search models" aria-label="Search models" className="h-8" />
          {q && shown.length === 0 && <p className="text-sm text-muted-foreground">No match</p>}
          {byProvider(shown, (x) => x.group).map((g) => (
            <div key={g.provider} role="group" aria-labelledby={`model-${g.provider}`} className="space-y-2">
              <h4 id={`model-${g.provider}`} className="text-xs text-faint">{g.name}</h4>
              {g.models.map((x) => {
                const on = m.id === x.id && m.backend === x.backend
                return (
                  <button
                    key={`${x.backend}:${x.id}`}
                    disabled={ro}
                    onClick={() => update((c) => {
                      const effort = carriedEffort(c.model.effort, effortsOf(x, x.backend), x.backend)
                      c.model = { ...c.model, id: x.id, backend: x.backend, speed: x.fast ? c.model.speed : "standard", effort }
                    }, 0)}
                    className={cn("flex min-h-12 w-full items-center gap-3 rounded-lg border px-3 py-2 text-left text-sm enabled:hover:bg-accent", on && "border-primary bg-accent")}
                  >
                    <span className={cn("flex size-4 shrink-0 items-center justify-center rounded-full border", on && "border-primary")}>
                      {on && <span className="size-2 rounded-full bg-primary" />}
                    </span>
                    <span className="font-medium">{x.label}</span>
                    <span className="ml-auto text-xs text-muted-foreground tabular">{priceLine(x)}</span>
                  </button>
                )
              })}
            </div>
          ))}
        </div>
        {preview && <ModelPreviewPanel preview={preview} className="mt-3" />}
      </Section>
      <Section title="Settings">
        <div className="space-y-3">
          <Field label="Effort">
            <Reason reason={noEffort}>
              <ToggleGroup type="single" value={m.effort ?? ""} disabled={ro || !!noEffort} onValueChange={(v) => v && update((c) => { c.model.effort = v as Effort }, 0)} variant="segmented" size="sm">
                {(efforts.length ? efforts : CLAUDE_EFFORTS).map((e) => <ToggleGroupItem key={e} value={e} className="px-2.5 text-xs">{EFFORT_LABEL[e]}</ToggleGroupItem>)}
              </ToggleGroup>
            </Reason>
          </Field>
          <HostsField rule={m.hosts} hosts={cur?.hosts ?? []} ro={ro} onChange={(rule) => update((c) => { c.model.hosts = rule }, 0)} />
          <Field label="Fast mode">
            <Reason reason={noFast}>
              <span className="flex items-center gap-3">
                <Switch checked={m.speed === "fast"} disabled={ro || !!noFast} onCheckedChange={(v) => update((c) => { c.model.speed = v ? "fast" : "standard" }, 0)} />
                {!noFast && <span className="text-xs text-muted-foreground">2x price</span>}
              </span>
            </Reason>
          </Field>
        </div>
      </Section>
    </>
  )
}

/** Wraps a disabled control so hovering it says why. */
function Reason({ reason, children }: { reason: string | false; children: React.ReactNode }) {
  if (!reason) return <>{children}</>
  return (
    <Tooltip>
      <TooltipTrigger asChild><span className="inline-flex w-fit opacity-60">{children}</span></TooltipTrigger>
      <TooltipContent>{reason}</TooltipContent>
    </Tooltip>
  )
}
