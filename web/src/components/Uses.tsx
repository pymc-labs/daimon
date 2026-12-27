import { useMutation, useQueryClient, type QueryKey } from "@tanstack/react-query"
import { toast } from "sonner"

import { Button } from "@/components/ui/button"
import { api } from "@/lib/api"

/** A connection a routine or workflow uses with its owner's yes, and where that stands. */
export type Use = { id: string; name: string; state: "allowed" | "waiting" | "declined" | "lost" }

const LABEL: Record<Use["state"], (name: string) => string> = {
  allowed: (n) => `Uses your ${n}`,
  waiting: (n) => `${n}: waiting for your answer`,
  declined: (n) => `${n}: not allowed`,
  lost: (n) => `${n}: cannot be used any more`,
}

/** The connections a routine or workflow uses with the viewer's yes, each with a Stop where it is allowed. `base` is the page's `/uses` route and `refresh` the query to reload after a stop. */
export function Uses({ uses, base, refresh }: { uses: Use[]; base: string; refresh: QueryKey }) {
  const qc = useQueryClient()
  const stop = useMutation({
    mutationFn: (id: string) => api.post(`${base}/${id}/stop`),
    onSuccess: () => { void qc.invalidateQueries({ queryKey: refresh }); toast("Stopped") },
  })
  if (!uses.length) return null
  return (
    <ul className="flex flex-col gap-2">
      {uses.map((u) => (
        <li key={u.id} className="flex items-center justify-between gap-3 text-sm">
          <span>{LABEL[u.state](u.name)}</span>
          {u.state === "allowed" && <Button variant="outline" size="sm" disabled={stop.isPending} onClick={() => stop.mutate(u.id)}>Stop</Button>}
        </li>
      ))}
    </ul>
  )
}
