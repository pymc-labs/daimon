import { useQuery } from "@tanstack/react-query"
import { toast } from "sonner"

import { api } from "@/lib/api"
import { useCan, useMe } from "@/lib/hooks"
import { Section } from "../agents/inspector/parts"
import { KEY, useWrite } from "./connection-words"
import { ShareEditor } from "./connection-bits"
import type { AgentShares as Data, Share, ShareBody } from "./types"

/** Who an agent is shared with. An agent that cannot be shared says why instead. */
export function AgentShares({ id, ro }: { id: string; ro?: boolean }) {
  const can = useCan()
  // An admin already sees every shareable agent from their coding tool.
  const me = useMe().data
  // Nobody signs in from a coding tool on Teams, so there is nothing to share.
  const on = can("connections.use") && me?.workspace.platform !== "teams"
  const path = `/api/agents/${id}/shares`
  const q = useQuery({ queryKey: [...KEY, "agent", id], queryFn: () => api.get<Data>(path), enabled: on, retry: false })
  const add = useWrite((b: ShareBody) => api.post<Share>(path, b), (s) => toast(s.state === "pending" ? "Waiting for an admin" : "Shared"))
  const drop = useWrite((shareId: string) => api.del(`${path}/${shareId}`))
  if (!on || !q.data) return null
  const { shares, refusal } = q.data
  return (
    <Section title="Use from a coding tool">
      {refusal ? <div className="text-sm text-muted-foreground">{refusal}</div> : (
        <ShareEditor shares={shares} leaveOut={can("integrations.manage") ? [me?.id] : []} disabled={ro || add.isPending || drop.isPending} onAdd={(b) => add.mutate(b)} onRemove={(s) => drop.mutate(s.id)} />
      )}
    </Section>
  )
}
