import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query"

import { api } from "@/lib/api"

import type { ConnectionStatus, ConnectionTool, Level, MessageSettings, Share, SignIn, ToolKind } from "./types"

export const BASE = "/api/integrations/connections"
export const KEY = ["integrations", "connections"]

export const SIGN_IN: Record<SignIn, string> = {
  none: "None", key: "Shared key", person: "Each person signs in", signed: "Automatic",
}
export const LEVEL: Record<Level, string> = { none: "No access", ask: "Ask first", full: "Full access" }
export const KIND: Record<ToolKind, string> = { read: "Reads", change: "Changes things" }
export const STATUS: Record<ConnectionStatus, string> = { ready: "Ready", needs_key: "Needs a key", paused: "Paused", withdrawn: "Not set up any more" }

/** A level never goes above what a tool may have: one that always asks a person stops at ask. */
export const cap = (t: ConnectionTool, k: Level): Level => (t.highest === "ask" && k === "full" ? "ask" : k)
/** Who a share is for, in words. */
export const who = (s: Share) => (s.audience === "everyone" ? "Everyone" : (s.person ?? s.space)!.name)
/** Who the shares reach, in a few words. */
export const sharedWith = (shares: Share[]) => shares.map(who).join(", ") || null

/** Refetch the list and the open connection after a write. */
export function useRefresh() {
  const qc = useQueryClient()
  return () => qc.invalidateQueries({ queryKey: KEY })
}

/** A write that refreshes the screen, also when it fails: a list that changed shows as it stands. `done` says what happened. `inline` keeps a failure out of the toasts, for a form that shows it. */
export function useWrite<V = void, R = unknown>(fn: (v: V) => Promise<R>, done?: (r: R) => void, inline?: boolean) {
  const refresh = useRefresh()
  return useMutation({ mutationFn: fn, onSuccess: (r) => { void refresh(); done?.(r) }, onError: () => { void refresh() }, meta: { inline } })
}

/** Opens a tab for a link that is still being made: inside the click, so a pop-up blocker allows it. */
export function linkTab() {
  const tab = window.open("", "_blank")
  return (link: string | null) => {
    if (!link) tab?.close()
    else if (tab) { tab.opener = null; tab.location.href = link } else window.location.assign(link)
  }
}

/** The private messages a person gets, and for an admin who gets the rest. */
export const useMessages = () => useQuery({ queryKey: [...KEY, "messages"], queryFn: () => api.get<MessageSettings>(`${BASE}/messages`), retry: false })
