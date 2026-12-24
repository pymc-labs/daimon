import { useMutation, useQueryClient } from "@tanstack/react-query"
import { toast } from "sonner"

import { PanelSection } from "@/components/panel"
import { Button } from "@/components/ui/button"
import { api } from "@/lib/api"
import type { Routine, Use } from "./types"

const LABEL: Record<Use["state"], (name: string) => string> = {
  allowed: (n) => `Uses your ${n}`,
  waiting: (n) => `${n}: waiting for your answer`,
  declined: (n) => `${n}: not allowed`,
  lost: (n) => `${n}: cannot be used any more`,
}

/** The connections a routine uses with its owner's yes, and where each stands. */
export function Uses({ routine: r }: { routine: Routine }) {
  const qc = useQueryClient()
  const stop = useMutation({
    mutationFn: (id: string) => api.post<Routine>(`/api/routines/${r.id}/uses/${id}/stop`),
    onSuccess: () => { void qc.invalidateQueries({ queryKey: ["routines"] }); toast("Stopped") },
  })
  if (!r.uses.length) return null
  return (
    <PanelSection title="Connections">
      <ul className="flex flex-col gap-2">
        {r.uses.map((u) => (
          <li key={u.id} className="flex items-center justify-between gap-3 text-sm">
            <span>{LABEL[u.state](u.name)}</span>
            {u.state === "allowed" && <Button variant="outline" size="sm" disabled={stop.isPending} onClick={() => stop.mutate(u.id)}>Stop</Button>}
          </li>
        ))}
      </ul>
    </PanelSection>
  )
}
