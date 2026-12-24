import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query"

import { api } from "@/lib/api"

import type { ConnectionRequest, ConnectionStatus, Level, RequestKind, Share, SignIn, SkillsMode, ToolKind } from "./types"

export const BASE = "/api/integrations/connections"
export const KEY = ["integrations", "connections"]

export const SIGN_IN: Record<SignIn, string> = {
  none: "None", key: "Shared key", person: "Each person signs in", signed: "Signed by Daimon",
}
export const LEVEL: Record<Level, string> = { none: "No access", ask: "Ask first", full: "Full access" }
export const KIND: Record<ToolKind, string> = { read: "Reads", change: "Changes things" }
export const SKILLS: Record<SkillsMode, string> = { review: "Wait for review", free: "Flow freely" }
export const STATUS: Record<ConnectionStatus, string> = { ready: "Ready", waiting: "Waiting", review: "Needs review", paused: "Paused", withdrawn: "Not set up any more" }
export const REQUEST_KIND: Record<RequestKind, string> = { share: "Share", tools: "New tools", skills: "New skills" }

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

/** Opens a tab for a link that is still being made: inside the click, so a pop-up blocker allows it. */
export function linkTab() {
  const tab = window.open("", "_blank")
  return (link: string | null) => {
    if (!link) tab?.close()
    else if (tab) { tab.opener = null; tab.location.href = link } else window.location.assign(link)
  }
}

/** The requests waiting for an admin. */
export const useRequests = () => useQuery({ queryKey: [...KEY, "requests"], queryFn: () => api.get<ConnectionRequest[]>(`${BASE}/requests`) })
