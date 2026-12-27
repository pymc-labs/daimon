import { useQuery } from "@tanstack/react-query"
import { toast } from "sonner"

import { AgentLink } from "@/components/links"
import { Button } from "@/components/ui/button"
import { api } from "@/lib/api"
import { BASE, KEY, useWrite } from "./connection-words"
import { Block } from "./connection-bits"
import type { ConnectionCall } from "./types"

type Agent = NonNullable<ConnectionCall["agent"]>

/** The agents the viewer let use the connection in their private chats, each with a Stop. */
export function ConnectionAgents({ id }: { id: string }) {
  const agents = useQuery({ queryKey: [...KEY, id, "agents"], queryFn: () => api.get<Agent[]>(`${BASE}/${id}/agents`) }).data
  const stop = useWrite((agent: string) => api.del(`${BASE}/${id}/agents/${encodeURIComponent(agent)}`), () => toast("Stopped"))
  if (!agents?.length) return null
  return (
    <Block title="Agents in your private chats">
      <ul className="-mx-2 divide-y">
        {agents.map((a) => (
          <li key={a.id} className="flex min-h-10 items-center justify-between gap-3 px-2 py-1 text-sm">
            <AgentLink id={a.id} name={a.name} avatar={a.avatar} className="min-w-0" />
            <Button variant="outline" size="sm" aria-label={`Stop ${a.name}`} disabled={stop.isPending} onClick={() => stop.mutate(a.id)}>Stop</Button>
          </li>
        ))}
      </ul>
    </Block>
  )
}
