import { useMutation, useQueryClient } from "@tanstack/react-query"

import type { Changes, ConnectionStatus, Share, SignIn, SkillsMode } from "./types"

export const BASE = "/api/integrations/connections"
export const KEY = ["integrations", "connections"]

export const SIGN_IN: Record<SignIn, string> = {
  none: "None", key: "Shared key", person: "Each person signs in", signed: "Signed by Daimon", door: "Signed by Daimon, with Spaces",
}
export const CHANGES: Record<Changes, string> = { reads: "Reads only", ask: "Changes ask first", allowed: "Changes allowed" }
export const SKILLS: Record<SkillsMode, string> = { review: "Wait for review", free: "Flow freely" }
export const STATUS: Record<ConnectionStatus, string> = { ready: "Ready", waiting: "Waiting", review: "Needs review", paused: "Paused" }

/** Who a share is for, in words. */
export const who = (s: Share) => (s.audience === "everyone" ? "Everyone" : (s.person ?? s.space)!.name)
/** Who an approved share reaches, in a few words. */
export const sharedWith = (shares: Share[]) => shares.filter((s) => s.state === "approved").map(who).join(", ") || null

/** Refetch the list, the open connection and the requests after a write. */
export function useRefresh() {
  const qc = useQueryClient()
  return () => qc.invalidateQueries({ queryKey: KEY })
}

/** A write that refreshes the screen; `done` says what happened. `inline` keeps a failure out of the toasts, for a form that shows it. */
export function useWrite<V = void, R = unknown>(fn: (v: V) => Promise<R>, done?: (r: R) => void, inline?: boolean) {
  const refresh = useRefresh()
  return useMutation({ mutationFn: fn, onSuccess: (r) => { void refresh(); done?.(r) }, meta: { inline } })
}
