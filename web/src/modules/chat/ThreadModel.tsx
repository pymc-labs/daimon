import { useQuery, useQueryClient } from "@tanstack/react-query"
import { ChevronDown } from "lucide-react"
import { useState } from "react"
import { toast } from "sonner"

import { ModelPicker } from "@/components/ModelPicker"
import { Button } from "@/components/ui/button"
import { api } from "@/lib/api"
import type { ThreadModels } from "./types"

const DEFAULT = "default"

/** The chat's model: a pick applies to this chat at once; its note says what is off on the new provider. */
export function ThreadModel({ sid, model }: { sid: string; model: string }) {
  const qc = useQueryClient()
  const [open, setOpen] = useState(false)
  const models = useQuery({
    queryKey: ["chat", "session", sid, "models"],
    queryFn: () => api.get<ThreadModels>(`/api/chat/sessions/${sid}/models`),
    enabled: open,
    retry: false,
  })

  const pick = async (value: string) => {
    try {
      const done = await api.put<{ note: string }>(`/api/chat/sessions/${sid}/model`, { value })
      // The header reads the model from the thread list first, so both refetch.
      void qc.invalidateQueries({ queryKey: ["chat", "session", sid] })
      void qc.invalidateQueries({ queryKey: ["chat", "sessions"] })
      toast.success(done.note)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "Couldn't change the model.")
    }
  }

  return (
    <ModelPicker
      align="end"
      onOpenChange={setOpen}
      current={models.data?.current ?? DEFAULT}
      onPick={(v) => void pick(v)}
      options={[
        { value: DEFAULT, label: "Agent default" },
        ...(models.data?.choices ?? []).map((c) => ({ value: c.value, label: c.label, group: c.group, hint: c.price })),
      ]}
      trigger={
        <Button variant="ghost" size="xs" className="max-w-28 shrink-0 text-faint" aria-label="Chat model">
          <span className="truncate">{model || "Model"}</span><ChevronDown />
        </Button>
      }
    />
  )
}
