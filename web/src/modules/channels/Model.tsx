import { useState } from "react"

import { PanelSection, SettingRow } from "@/components/panel"
import { Button } from "@/components/ui/button"
import { ChevronDown } from "lucide-react"

import { ModelPicker } from "@/components/ModelPicker"
import { useConfirm } from "@/lib/confirm"
import { modelLabel } from "@/lib/format"
import { useSave, type Outcome } from "./api"
import { Notice } from "./shared"
import type { ChannelDetail, ChannelSettings } from "./types"

export function Model({ c, s }: { c: ChannelDetail; s: ChannelSettings }) {
  const save = useSave(c.id)
  const confirm = useConfirm()
  const [out, setOut] = useState<Outcome | null>(null)
  const pin = s.provider_pin
  const choices = c.can_manage ? s.pin_choices : []
  if (!pin && !choices.length) return null
  const text = pin ? modelLabel(pin.model ?? pin.backend, pin.model_label) : "Default"

  const clear = async () => {
    if (!pin || !(await confirm({ title: "Clear the model?", body: `${text} stops being used here.`, action: "Clear", destructive: true }))) return
    setOut(await save.run("post", "provider-pin/clear", { expected_local: pin.local }))
  }
  const set = async (value: string) => {
    const next = choices.find((x) => x.value === value)
    if (!next || !(await confirm({ title: `Use ${next.label} here?`, body: `Threads in this channel switch to ${next.label} on their next message.`, action: "Use" }))) return
    setOut(await save.run("post", "provider-pin", { value, expected_local: pin?.local ?? null }))
  }
  return (
    <PanelSection title="Model">
      <SettingRow label="Model" overridden={!!pin}>
        <span className="flex min-w-0 items-center gap-2">
          {choices.length ? (
            <ModelPicker
              disabled={save.pending}
              options={choices.map((x) => ({ value: x.value, label: x.label, group: x.group, hint: x.price }))}
              onPick={(v) => void set(v)}
              trigger={<Button type="button" variant="outline" className="h-8 min-w-40 justify-between font-normal">{text}<ChevronDown /></Button>}
            />
          ) : (
            <span className="truncate">{text}</span>
          )}
          {pin && c.can_manage && <Button size="xs" variant="outline" disabled={save.pending} onClick={() => void clear()}>Clear</Button>}
        </span>
      </SettingRow>
      <Notice out={out} />
    </PanelSection>
  )
}
