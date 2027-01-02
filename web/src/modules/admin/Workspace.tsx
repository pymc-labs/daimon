import { useMutation, useMutationState, useQuery, useQueryClient, type UseQueryResult } from "@tanstack/react-query"
import { toast } from "sonner"
import { AgentAvatar } from "@/components/common"
import { SettingsList } from "@/components/settings"
import { ErrorState, QueryState } from "@/components/QueryState"
import { Button } from "@/components/ui/button"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { ApiError, api } from "@/lib/api"
import { useChatAgents } from "@/lib/hooks"
import { Access, SelfHostedModels } from "./Access"
import { WorkspaceDm } from "./DirectMessages"
import type { SettingsPatch, WorkspaceSettings } from "./types"

// Workspace

const KEY = ["admin", "settings"]

export function Workspace() {
  const q = useQuery({ queryKey: KEY, queryFn: () => api.get<WorkspaceSettings>("/api/admin/settings") })
  return <QueryState query={q}>{(s) => <Settings s={s} q={q} />}</QueryState>
}

/** A save sends whole lists made from the settings on screen, with the revision they were read at: the server refuses
 * it when they changed since. So the screen shows only what the server said, and nothing is put back after a refusal.
 * A server from before revisions could not refuse: its settings are shown and not changed. */
function Settings({ s, q }: { s: WorkspaceSettings; q: UseQueryResult<WorkspaceSettings> }) {
  const { data: agents } = useChatAgents()
  const qc = useQueryClient()
  const save = useMutation({
    mutationKey: KEY,
    mutationFn: (b: SettingsPatch & Required<Pick<WorkspaceSettings, "revision">>) => api.patch<WorkspaceSettings>("/api/admin/settings", b),
    onError: (e) => {
      if (!(e instanceof ApiError && e.status === 409)) toast.error(e.message)
      void qc.invalidateQueries({ queryKey: KEY })
    },
    onSuccess: async (saved) => {
      toast("Saved")
      if ((saved.revision?.rev ?? 0) < (qc.getQueryData<WorkspaceSettings>(KEY)?.revision?.rev ?? 0)) return // newer settings are here already
      await qc.cancelQueries({ queryKey: KEY })
      qc.setQueryData(KEY, saved)
    },
    onSettled: () => {
      void qc.invalidateQueries({ queryKey: ["me"] })
      void qc.invalidateQueries({ queryKey: ["chat", "agents"] })
    },
  })
  // Asked of the client, so a save still counts after leaving the page and coming back.
  const last = useMutationState({ filters: { mutationKey: KEY }, select: (m) => m.state.status }).at(-1)
  const { isFetching, isError } = q // both read on each render, or the query does not report their changes
  const { revision } = s
  const off = last === "pending" || isFetching || isError || !revision
  const change = (b: SettingsPatch) => { if (revision) save.mutate({ ...b, revision }) }
  return (
    <div className="mx-auto max-w-3xl space-y-8">
      {isError && !isFetching
        ? <ErrorState error={q.error} onRetry={() => void q.refetch()} className="py-4" />
        : !revision ? (
          <div role="status" className="flex items-center gap-3 text-sm">
            Daimon was updated. Reload the page to change these settings.
            <Button variant="outline" size="sm" onClick={() => location.reload()}>Reload</Button>
          </div>
        ) : last === "error" && <div role="status" className="text-sm">{isFetching ? "Couldn't save. Reloading settings." : "Settings reloaded. Check them and try again."}</div>}
      <SettingsList title="Web chat" rows={[{
        label: "Web chat agent",
        control: (
          <Select value={(save.isPending && save.variables.default_agent) || s.default_agent} disabled={off} onValueChange={(v) => change({ default_agent: v })}>
            <SelectTrigger size="sm" className="w-48"><SelectValue /></SelectTrigger>
            <SelectContent>
              {agents?.map((a) => <SelectItem key={a.id} value={a.id}><AgentAvatar src={a.avatar} name={a.name} className="size-4 rounded" />{a.name}</SelectItem>)}
            </SelectContent>
          </Select>
        ),
      }]} />
      <Access access={s.access} save={change} disabled={off} />
      {s.selfhosted_models && <SelfHostedModels models={s.selfhosted_models} save={change} disabled={off} />}
      <WorkspaceDm />
    </div>
  )
}
