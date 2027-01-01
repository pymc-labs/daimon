import { useQuery, useQueryClient } from "@tanstack/react-query"
import { ChevronDown, Loader2 } from "lucide-react"
import { useState } from "react"
import { toast } from "sonner"

import { ModelPicker } from "@/components/ModelPicker"
import { Button } from "@/components/ui/button"
import { api } from "@/lib/api"
import type { ThreadModels } from "./types"

const DEFAULT = "default"

/**
 * The chat's model: a pick applies to this chat at once; its note says what is off on the new provider.
 * `agent` is the id of the agent that answers now. Its choices are shown only once they are read for it.
 */
export function ThreadModel({ sid, agent, model }: { sid: string; agent: string; model: string }) {
  const qc = useQueryClient()
  const [open, setOpen] = useState(false)
  const models = useQuery({
    queryKey: ["chat", "session", sid, "models", agent],
    queryFn: () => api.get<ThreadModels>(`/api/chat/sessions/${sid}/models?agent_id=${encodeURIComponent(agent)}`).catch((e: unknown) => {
      void qc.invalidateQueries({ queryKey: ["chat", "session", sid], exact: true })   // another agent may answer by now
      throw e
    }),
    enabled: open,
    retry: false,
    staleTime: 0,
  })
  const ready = models.isSuccess && !models.isFetching

  const pick = async (value: string) => {
    try {
      const done = await api.put<{ note: string }>(`/api/chat/sessions/${sid}/model`, { value, agent_id: agent })
      // The header reads the model from the thread list first, so both refetch.
      void qc.invalidateQueries({ queryKey: ["chat", "session", sid] })
      void qc.invalidateQueries({ queryKey: ["chat", "sessions"] })
      toast.success(done.note)
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "Couldn't change the model.")
      void qc.invalidateQueries({ queryKey: ["chat", "session", sid] })   // another agent may answer by now
    }
  }

  return (
    <ModelPicker
      align="end"
      onOpenChange={setOpen}
      current={models.data?.current ?? DEFAULT}
      onPick={(v) => void pick(v)}
      empty={models.isFetching ? <Loader2 className="mx-auto size-4 animate-spin" role="status" aria-label="Loading" /> : models.error?.message}
      options={!ready ? [] : [
        { value: DEFAULT, label: "Agent default" },
        ...models.data.choices.map((c) => ({ value: c.value, label: c.label, group: c.group, hint: c.price })),
      ]}
      trigger={
        <Button variant="ghost" size="xs" className="max-w-28 shrink-0 text-faint" aria-label="Chat model">
          <span className="truncate">{model || "Model"}</span><ChevronDown />
        </Button>
      }
    />
  )
}
